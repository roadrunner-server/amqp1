// Package amqp1jobs implements the OASIS AMQP 1.0 driver for RoadRunner jobs.
package amqp1jobs

import (
	"context"
	stderrors "errors"
	"log/slog"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Azure/go-amqp"
	"github.com/roadrunner-server/api-plugins/v6/jobs"
	"github.com/roadrunner-server/api-plugins/v6/status"
	"github.com/roadrunner-server/errors"
	"github.com/roadrunner-server/events"
	jprop "go.opentelemetry.io/contrib/propagators/jaeger"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"
)

const closeTimeout = 5 * time.Second

var _ jobs.Driver = (*Driver)(nil)

type deliveryQueue interface {
	jobs.Queue
	InsertContext(context.Context, jobs.Job) error
}

// Driver implements RoadRunner jobs.Driver over OASIS AMQP 1.0 links.
type Driver struct {
	mu         sync.RWMutex
	consumerMu sync.Mutex
	log        *slog.Logger
	pq         jobs.Queue
	pqCtx      deliveryQueue
	pipeline   atomic.Pointer[jobs.Pipeline]
	config     atomic.Pointer[config]
	tracer     trace.TracerProvider
	prop       propagation.TextMapPropagator

	eventBus *events.Bus
	id       string

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	conn         *amqp.Conn
	pubSession   *amqp.Session
	sender       *amqp.Sender
	subSession   *amqp.Session
	receiver     *amqp.Receiver
	listenCancel context.CancelFunc
	listenDone   chan struct{}

	redialCh  chan struct{}
	connected atomic.Bool
	consuming atomic.Bool
	listeners atomic.Int32
	active    atomic.Int64
	delayed   atomic.Int64
	stopped   atomic.Bool
}

// FromConfig creates an AMQP 1.0 driver from a named YAML configuration section.
func FromConfig(ctx context.Context, tracer *sdktrace.TracerProvider, configKey string, log *slog.Logger, cfg Configurer, pipeline jobs.Pipeline, pq jobs.Queue) (*Driver, error) {
	const op = errors.Op("new_amqp1_consumer")

	if !cfg.Has(configKey) {
		return nil, errors.E(op, errors.Errorf("no configuration by provided key: %s", configKey))
	}

	if !cfg.Has(pluginName) {
		return nil, errors.E(op, errors.Str("no global amqp1 configuration, global configuration should contain amqp1 connections"))
	}

	var conf config
	if err := cfg.UnmarshalKey(configKey, &conf); err != nil {
		return nil, errors.E(op, err)
	}

	return newDriver(ctx, op, tracer, &conf, pipeline, log, cfg, pq)
}

// FromPipeline creates an AMQP 1.0 driver from dynamic pipeline options.
func FromPipeline(ctx context.Context, tracer *sdktrace.TracerProvider, pipeline jobs.Pipeline, log *slog.Logger, cfg Configurer, pq jobs.Queue) (*Driver, error) {
	const op = errors.Op("new_amqp1_consumer_from_pipeline")

	if !cfg.Has(pluginName) {
		return nil, errors.E(op, errors.Str("no global amqp1 configuration, global configuration should contain amqp1 connections"))
	}

	conf, err := configFromPipeline(pipeline)
	if err != nil {
		return nil, errors.E(op, err)
	}

	return newDriver(ctx, op, tracer, conf, pipeline, log, cfg, pq)
}

func newDriver(
	ctx context.Context,
	op errors.Op,
	tracer *sdktrace.TracerProvider,
	conf *config,
	pipeline jobs.Pipeline,
	log *slog.Logger,
	cfg Configurer,
	pq jobs.Queue,
) (*Driver, error) {
	var tp trace.TracerProvider = noop.NewTracerProvider()
	if tracer != nil {
		tp = tracer
	}

	prop := propagation.NewCompositeTextMapPropagator(propagation.TraceContext{}, propagation.Baggage{}, jprop.Jaeger{})

	if err := conf.loadConnection(cfg); err != nil {
		return nil, errors.E(op, err)
	}

	if err := conf.initDefaults(); err != nil {
		return nil, errors.E(op, err)
	}

	conn, pubSess, sender, err := openPublishClient(ctx, conf)
	if err != nil {
		return nil, errors.E(op, err)
	}

	drvCtx, cancel := context.WithCancel(context.Background())
	eventBus, id := events.NewEventBus()

	var pqCtx deliveryQueue
	if dq, ok := pq.(deliveryQueue); ok {
		pqCtx = dq
	}

	d := &Driver{
		log:        log,
		pq:         pq,
		pqCtx:      pqCtx,
		tracer:     tp,
		prop:       prop,
		eventBus:   eventBus,
		id:         id,
		ctx:        drvCtx,
		cancel:     cancel,
		conn:       conn,
		pubSession: pubSess,
		sender:     sender,
		redialCh:   make(chan struct{}, 1),
	}
	d.connected.Store(true)
	d.config.Store(conf)
	d.pipeline.Store(&pipeline)

	d.wg.Go(d.redialLoop)
	return d, nil
}

// Push sends a job to the configured AMQP 1.0 sender link.
func (d *Driver) Push(ctx context.Context, job jobs.Message) error {
	const op = errors.Op("amqp1_driver_push")

	ctx, span := d.tracer.Tracer(tracerName).Start(ctx, "amqp1_push")
	defer span.End()

	pipe := *d.pipeline.Load()
	if pipe.Name() != job.GroupID() {
		return errors.E(op, errors.Errorf("no such pipeline: %s, actual: %s", job.GroupID(), pipe.Name()))
	}

	if err := d.handleItem(ctx, fromJob(job)); err != nil {
		return errors.E(op, err)
	}

	return nil
}

// Run starts consuming messages from the configured AMQP 1.0 receiver address.
func (d *Driver) Run(ctx context.Context, p jobs.Pipeline) error {
	const op = errors.Op("amqp1_driver_run")

	_, span := d.tracer.Tracer(tracerName).Start(ctx, "amqp1_run")
	defer span.End()

	return d.startConsumer(ctx, op, p.Name(), "pipeline was started")
}

// Resume restarts message consumption on a paused pipeline.
func (d *Driver) Resume(ctx context.Context, p string) error {
	const op = errors.Op("amqp1_driver_resume")

	_, span := d.tracer.Tracer(tracerName).Start(ctx, "amqp1_resume")
	defer span.End()

	return d.startConsumer(ctx, op, p, "pipeline was resumed")
}

func (d *Driver) startConsumer(ctx context.Context, op errors.Op, pipeName, logMsg string) error {
	start := time.Now().UTC()

	pipe := *d.pipeline.Load()
	if pipe.Name() != pipeName {
		return errors.E(op, errors.Errorf("no such pipeline registered: %s", pipe.Name()))
	}

	conf := d.config.Load()
	if !conf.hasReceiver() {
		return errors.E(op, errors.Str("empty receiver address, consider adding an address to the amqp1 configuration"))
	}

	d.consumerMu.Lock()
	defer d.consumerMu.Unlock()

	d.mu.Lock()
	defer d.mu.Unlock()

	if d.stopped.Load() {
		return errors.E(op, errors.Str("driver is stopped"))
	}
	if d.consuming.Load() {
		return errors.E(op, errors.Str("amqp1 listener is already in the active state"))
	}
	if !d.connected.Load() || d.conn == nil {
		return errors.E(op, errors.Str("connection is closed"))
	}

	subSess, rcv, err := openReceiver(ctx, d.conn, conf)
	if err != nil {
		if isAMQPConnectionOrLinkErr(err) {
			d.triggerRedial()
		}
		return errors.E(op, err)
	}

	d.consuming.Store(true)
	d.attachListenerLocked(subSess, rcv)

	d.log.Debug(logMsg,
		"driver", pipe.Driver(),
		"pipeline", pipe.Name(),
		"start", start,
		"elapsed", time.Since(start).Milliseconds(),
	)
	return nil
}

func (d *Driver) attachListenerLocked(subSess *amqp.Session, rcv *amqp.Receiver) {
	listenCtx, listenCancel := context.WithCancel(d.ctx)
	done := make(chan struct{})

	d.subSession = subSess
	d.receiver = rcv
	d.listenCancel = listenCancel
	d.listenDone = done

	d.wg.Go(func() {
		defer listenCancel()
		d.listener(listenCtx, rcv, done)
	})
}

// Pause stops consuming new messages while keeping the connection and sender active.
func (d *Driver) Pause(ctx context.Context, p string) error {
	const op = errors.Op("amqp1_driver_pause")
	start := time.Now().UTC()

	_, span := d.tracer.Tracer(tracerName).Start(ctx, "amqp1_pause")
	defer span.End()

	pipe := *d.pipeline.Load()
	if pipe.Name() != p {
		return errors.E(op, errors.Errorf("no such pipeline: %s", pipe.Name()))
	}

	conf := d.config.Load()
	if !conf.hasReceiver() {
		return errors.E(op, errors.Str("empty receiver address, consider adding an address to the amqp1 configuration"))
	}

	d.consumerMu.Lock()
	defer d.consumerMu.Unlock()

	d.mu.Lock()
	if !d.consuming.CompareAndSwap(true, false) {
		d.mu.Unlock()
		return errors.E(op, errors.Str("no active listeners, nothing to pause"))
	}

	listenCancel, listenDone, subSess, rcv := d.detachConsumerLocked()
	d.mu.Unlock()

	if listenCancel != nil {
		listenCancel()
	}

	var waitErr error
	if listenDone != nil {
		select {
		case <-listenDone:
		case <-ctx.Done():
			waitErr = ctx.Err()
		}
	}

	releaseCtx, releaseCancel := boundedContext(ctx, closeTimeout)
	d.releaseQueuedJobsOnPause(releaseCtx, pipe.Name())
	releaseCancel()

	closeCtx, closeCancel := boundedContext(ctx, closeTimeout)
	drainAndCloseReceiver(closeCtx, rcv, subSess, d.log)
	closeCancel()

	if waitErr != nil {
		return errors.E(op, waitErr)
	}

	d.log.Debug("pipeline was paused",
		"driver", pipe.Driver(),
		"pipeline", pipe.Name(),
		"start", start,
		"elapsed", time.Since(start).Milliseconds(),
	)
	return nil
}

// State reports current driver counts and readiness.
func (d *Driver) State(ctx context.Context) (*jobs.State, error) {
	const op = errors.Op("amqp1_driver_state")

	_, span := d.tracer.Tracer(tracerName).Start(ctx, "amqp1_state")
	defer span.End()

	if d.stopped.Load() || !d.connected.Load() {
		return nil, errors.E(op, errors.Str("connection is closed, can't get the state"))
	}

	conf := d.config.Load()
	pipe := *d.pipeline.Load()

	return &jobs.State{
		Priority: uint64(max(pipe.Priority(), 0)),
		Pipeline: pipe.Name(),
		Driver:   pipe.Driver(),
		Queue:    conf.queueLabel(),
		Active:   d.active.Load(),
		Delayed:  d.delayed.Load(),
		Ready:    d.consuming.Load() && d.listeners.Load() > 0,
	}, nil
}

// Status reports driver health for RoadRunner health and readiness probes.
func (d *Driver) Status() (*status.Status, error) {
	if d.stopped.Load() || !d.connected.Load() {
		return &status.Status{Code: http.StatusServiceUnavailable}, errors.Str("amqp1 driver is disconnected")
	}
	return &status.Status{Code: http.StatusOK}, nil
}

// Stop stops consumption, releases queued jobs, and closes AMQP 1.0 links and connection.
func (d *Driver) Stop(ctx context.Context) error {
	start := time.Now().UTC()

	_, span := d.tracer.Tracer(tracerName).Start(ctx, "amqp1_stop")
	defer span.End()

	if !d.stopped.CompareAndSwap(false, true) {
		return nil
	}

	d.consuming.Store(false)
	d.connected.Store(false)
	d.eventBus.Unsubscribe(d.id)
	d.cancel()

	pipe := *d.pipeline.Load()

	waitDone := make(chan struct{})
	go func() {
		defer close(waitDone)
		d.wg.Wait()
	}()

	select {
	case <-waitDone:
	case <-ctx.Done():
	}

	d.mu.Lock()
	_, _, subSess, rcv := d.detachConsumerLocked()
	sender, pubSess, conn := d.detachConnectionLocked()
	d.mu.Unlock()

	releaseCtx, releaseCancel := boundedContext(ctx, closeTimeout)
	d.releaseQueuedJobsOnStop(releaseCtx, pipe.Name())
	releaseCancel()

	closeCtx, closeCancel := boundedContext(ctx, closeTimeout)
	drainAndCloseReceiver(closeCtx, rcv, subSess, d.log)
	closeSenderAndConn(closeCtx, sender, pubSess, conn, d.log)
	closeCancel()

	d.log.Debug("pipeline was stopped",
		"driver", pipe.Driver(),
		"pipeline", pipe.Name(),
		"start", start,
		"elapsed", time.Since(start).Milliseconds(),
	)
	return nil
}

func (d *Driver) handleItem(ctx context.Context, item *Item) error {
	const op = errors.Op("amqp1_driver_handle_item")

	if d.stopped.Load() {
		return errors.E(op, errors.Str("driver is stopped"))
	}

	if trace.SpanFromContext(ctx).IsRecording() {
		if item.headers == nil {
			item.headers = make(map[string][]string, 2)
		}
		d.prop.Inject(ctx, headerCarrier(item.headers))
	}

	conf := d.config.Load()
	amqpMsg, err := pack(item.ID(), item, conf)
	if err != nil {
		return errors.E(op, err)
	}

	d.mu.RLock()
	sender := d.sender
	d.mu.RUnlock()

	if sender == nil {
		if !d.connected.Load() {
			return errors.E(op, errors.Str("connection is closed"))
		}
		return errors.E(op, errors.Str("sender link is not configured for this pipeline"))
	}

	isDelayed := item.Options.DelayDuration() > 0
	if isDelayed {
		d.delayed.Add(1)
	}

	if err := sender.Send(ctx, amqpMsg, nil); err != nil {
		if isDelayed {
			decFloor(&d.delayed)
		}
		if isAMQPConnectionOrLinkErr(err) {
			d.mu.RLock()
			stillCurrent := d.sender == sender
			d.mu.RUnlock()
			if stillCurrent {
				d.triggerRedial()
			}
		}
		return errors.E(op, err)
	}

	return nil
}

func (d *Driver) releaseQueuedJobsOnPause(ctx context.Context, pipeName string) {
	d.drainQueuedJobs(pipeName, func(item *Item) {
		if item.Options.AutoAck {
			// AutoAck deliveries were already accepted on the broker, so keep them in RoadRunner's queue.
			_ = d.insertJob(ctx, item)
			return
		}
		item.releaseUnstarted(ctx)
	})
}

func (d *Driver) releaseQueuedJobsOnStop(ctx context.Context, pipeName string) {
	d.drainQueuedJobs(pipeName, func(item *Item) {
		item.releaseUnstarted(ctx)
	})
}

func (d *Driver) dropStaleQueuedJobsOnRedial(ctx context.Context, pipeName string) {
	d.drainQueuedJobs(pipeName, func(item *Item) {
		if item.Options.AutoAck {
			_ = d.insertJob(ctx, item)
			return
		}
		// Unsettled items bound to the closed link are redelivered by the broker after reconnect.
		item.Options.markSettled(false)
	})
}

func (d *Driver) drainQueuedJobs(pipeName string, handle func(*Item)) {
	if d.pq == nil {
		return
	}
	for _, jb := range d.pq.Remove(pipeName) {
		if item, ok := jb.(*Item); ok {
			handle(item)
		}
	}
}

func (d *Driver) detachConsumerLocked() (context.CancelFunc, chan struct{}, *amqp.Session, *amqp.Receiver) {
	listenCancel := d.listenCancel
	listenDone := d.listenDone
	subSess := d.subSession
	rcv := d.receiver
	d.listenCancel = nil
	d.listenDone = nil
	d.subSession = nil
	d.receiver = nil
	return listenCancel, listenDone, subSess, rcv
}

func (d *Driver) detachConnectionLocked() (*amqp.Sender, *amqp.Session, *amqp.Conn) {
	sender := d.sender
	pubSess := d.pubSession
	conn := d.conn
	d.sender = nil
	d.pubSession = nil
	d.conn = nil
	return sender, pubSess, conn
}

func openPublishClient(ctx context.Context, conf *config) (*amqp.Conn, *amqp.Session, *amqp.Sender, error) {
	connOpts, err := conf.connOptions()
	if err != nil {
		return nil, nil, nil, err
	}

	conn, err := amqp.Dial(ctx, conf.conn.Addr, connOpts)
	if err != nil {
		return nil, nil, nil, err
	}

	if !conf.hasSender() {
		return conn, nil, nil, nil
	}

	pubSess, err := conn.NewSession(ctx, nil)
	if err != nil {
		_ = conn.Close()
		return nil, nil, nil, err
	}

	target := conf.senderAddress()
	if conf.Sender.Anonymous {
		target = ""
	}

	sender, err := pubSess.NewSender(ctx, target, conf.senderOptions())
	if err != nil {
		closeCtx, cancel := boundedContext(ctx, closeTimeout)
		_ = pubSess.Close(closeCtx)
		cancel()
		_ = conn.Close()
		return nil, nil, nil, err
	}

	return conn, pubSess, sender, nil
}

func openReceiver(ctx context.Context, conn *amqp.Conn, conf *config) (*amqp.Session, *amqp.Receiver, error) {
	subSess, err := conn.NewSession(ctx, nil)
	if err != nil {
		return nil, nil, err
	}

	rcv, err := subSess.NewReceiver(ctx, conf.receiverAddress(), conf.receiverOptions())
	if err != nil {
		closeCtx, cancel := boundedContext(ctx, closeTimeout)
		_ = subSess.Close(closeCtx)
		cancel()
		return nil, nil, err
	}

	return subSess, rcv, nil
}

func drainAndCloseReceiver(ctx context.Context, rcv *amqp.Receiver, subSess *amqp.Session, log *slog.Logger) {
	if rcv != nil {
		for {
			msg := rcv.Prefetched()
			if msg == nil {
				break
			}
			_ = rcv.ReleaseMessage(ctx, msg)
		}
		if err := rcv.Close(ctx); err != nil && !isBenignCloseErr(err) {
			log.Error("amqp1 receiver close", "error", err)
		}
	}
	if subSess != nil {
		if err := subSess.Close(ctx); err != nil && !isBenignCloseErr(err) {
			log.Error("amqp1 receiver session close", "error", err)
		}
	}
}

func closeSenderAndConn(ctx context.Context, sender *amqp.Sender, pubSess *amqp.Session, conn *amqp.Conn, log *slog.Logger) {
	if sender != nil {
		if err := sender.Close(ctx); err != nil && !isBenignCloseErr(err) {
			log.Error("amqp1 sender close", "error", err)
		}
	}
	if pubSess != nil {
		if err := pubSess.Close(ctx); err != nil && !isBenignCloseErr(err) {
			log.Error("amqp1 sender session close", "error", err)
		}
	}
	if conn != nil {
		if err := conn.Close(); err != nil && !isBenignCloseErr(err) {
			log.Error("amqp1 connection close", "error", err)
		}
	}
}

func boundedContext(parent context.Context, d time.Duration) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(parent), d)
}

func isAMQPConnectionOrLinkErr(err error) bool {
	if _, ok := stderrors.AsType[*amqp.ConnError](err); ok {
		return true
	}
	if _, ok := stderrors.AsType[*amqp.SessionError](err); ok {
		return true
	}
	if _, ok := stderrors.AsType[*amqp.LinkError](err); ok {
		return true
	}
	return false
}

func isBenignCloseErr(err error) bool {
	if stderrors.Is(err, context.Canceled) || stderrors.Is(err, context.DeadlineExceeded) {
		return true
	}
	if connErr, ok := stderrors.AsType[*amqp.ConnError](err); ok && connErr.RemoteErr == nil {
		return true
	}
	if sessErr, ok := stderrors.AsType[*amqp.SessionError](err); ok && sessErr.RemoteErr == nil {
		return true
	}
	if linkErr, ok := stderrors.AsType[*amqp.LinkError](err); ok && linkErr.RemoteErr == nil {
		return true
	}
	return false
}
