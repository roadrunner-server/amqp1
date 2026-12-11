package amqp1jobs

import (
	"bytes"
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	stderr "errors"
	"maps"
	"math"
	"strconv"
	"sync/atomic"
	"time"
	"uuid"

	"github.com/Azure/go-amqp"
	"github.com/roadrunner-server/api-plugins/v6/jobs"
	"github.com/roadrunner-server/errors"
)

var _ jobs.Job = (*Item)(nil)

const (
	auto                string = "deduced_by_rr"
	contentType         string = "application/octet-stream"
	xToHeader           string = "x-to"
	defaultAMQPPriority uint8  = 4
	settleTimeout              = 30 * time.Second
)

// Item represents an AMQP 1.0 job in the RoadRunner priority queue.
type Item struct {
	// Job names the job handler class or identifier.
	Job string `json:"job"`
	// Ident uniquely identifies the job.
	Ident string `json:"id"`
	// Payload holds the job payload bytes.
	Payload []byte `json:"payload"`
	headers map[string][]string
	// Options holds job execution settings and delivery state.
	Options *Options `json:"options,omitzero"`
}

// Options holds scheduling metadata and settlement callbacks for a job.
type Options struct {
	// Priority controls scheduling in the RoadRunner priority queue.
	Priority int64 `json:"priority"`
	// Pipeline names the RoadRunner pipeline.
	Pipeline string `json:"pipeline,omitempty"`
	// Delay specifies the job delay in seconds.
	Delay int `json:"delay,omitzero"`
	// AutoAck indicates the broker delivery was settled before queueing.
	AutoAck bool `json:"auto_ack,omitzero"`
	// Queue names the broker address associated with the job.
	Queue string `json:"queue,omitempty"`

	stopped       *atomic.Bool
	settled       atomic.Bool
	active        *atomic.Int64
	delayed       *atomic.Int64
	wasDelayed    bool
	requeueOnFail bool
	requeueFn     func(context.Context, *Item) error
	acceptFn      func(context.Context) error
	rejectFn      func(context.Context) error
	modifyFn      func(context.Context, bool, bool) error
	releaseFn     func(context.Context) error
}

// DelayDuration returns the configured delay as a time.Duration.
func (o *Options) DelayDuration() time.Duration {
	if o.Delay <= 0 {
		return 0
	}
	return time.Second * time.Duration(o.Delay)
}

func (o *Options) markSettled(decDelayed bool) bool {
	if !o.settled.CompareAndSwap(false, true) {
		return false
	}
	if o.active != nil {
		decFloor(o.active)
	}
	if decDelayed && o.wasDelayed && o.delayed != nil {
		decFloor(o.delayed)
	}
	return true
}

func decFloor(counter *atomic.Int64) {
	for {
		cur := counter.Load()
		if cur <= 0 {
			return
		}
		if counter.CompareAndSwap(cur, cur-1) {
			return
		}
	}
}

// ID returns the unique job identifier.
func (i *Item) ID() string {
	return i.Ident
}

// GroupID returns the pipeline name that owns this job.
func (i *Item) GroupID() string {
	return i.Options.Pipeline
}

// Priority returns the RoadRunner queue priority for this job.
func (i *Item) Priority() int64 {
	return i.Options.Priority
}

// Body returns the job payload bytes.
func (i *Item) Body() []byte {
	return i.Payload
}

// Headers returns the job metadata headers.
func (i *Item) Headers() map[string][]string {
	return i.headers
}

// Context encodes job metadata as JSON for the PHP worker.
func (i *Item) Context() ([]byte, error) {
	return json.Marshal(
		struct {
			ID       string              `json:"id"`
			Job      string              `json:"job"`
			Driver   string              `json:"driver"`
			Queue    string              `json:"queue"`
			Headers  map[string][]string `json:"headers"`
			Pipeline string              `json:"pipeline"`
		}{
			ID:       i.Ident,
			Job:      i.Job,
			Driver:   pluginName,
			Headers:  i.headers,
			Queue:    i.Options.Queue,
			Pipeline: i.Options.Pipeline,
		},
		// AMQP properties and job fields can contain invalid UTF-8 bytes.
		jsontext.AllowInvalidUTF8(true),
	)
}

// Ack accepts the AMQP 1.0 delivery on the broker.
func (i *Item) Ack() error {
	if i.Options.stopped != nil && i.Options.stopped.Load() {
		return errors.Str("failed to acknowledge the JOB, the pipeline is probably stopped")
	}
	if !i.Options.markSettled(true) {
		return nil
	}
	if i.Options.AutoAck || i.Options.acceptFn == nil {
		return nil
	}

	ctx, cancel := context.WithTimeout(context.Background(), settleTimeout)
	defer cancel()
	return i.Options.acceptFn(ctx)
}

// Nack settles a failed job using Modified (when requeue_on_fail is enabled) or Rejected.
func (i *Item) Nack() error {
	return i.NackWithOptions(i.Options.requeueOnFail, 0)
}

// NackWithOptions rejects or requeues the job according to worker options.
func (i *Item) NackWithOptions(requeue bool, delay int) error {
	if i.Options.stopped != nil && i.Options.stopped.Load() {
		return errors.Str("failed to acknowledge the JOB, the pipeline is probably stopped")
	}
	if requeue && delay > 0 {
		return i.Requeue(nil, delay)
	}
	if !i.Options.markSettled(true) {
		return nil
	}
	if i.Options.AutoAck {
		return nil
	}

	ctx, cancel := context.WithTimeout(context.Background(), settleTimeout)
	defer cancel()

	if requeue && i.Options.modifyFn != nil {
		return i.Options.modifyFn(ctx, true, false)
	}
	if i.Options.rejectFn != nil {
		return i.Options.rejectFn(ctx)
	}
	return nil
}

// Requeue republishes the job with updated headers and optional delay, then settles the original delivery.
func (i *Item) Requeue(headers map[string][]string, delay int) error {
	if i.Options.stopped != nil && i.Options.stopped.Load() {
		return errors.Str("failed to acknowledge the JOB, the pipeline is probably stopped")
	}

	if len(headers) > 0 {
		if i.headers == nil {
			i.headers = make(map[string][]string, len(headers))
		}
		maps.Copy(i.headers, headers)
	}
	i.Options.Delay = delay

	ctx, cancel := context.WithTimeout(context.Background(), settleTimeout)
	defer cancel()

	if err := i.Options.requeueFn(ctx, i); err != nil {
		if i.Options.markSettled(true) && !i.Options.AutoAck && i.Options.modifyFn != nil {
			if modErr := i.Options.modifyFn(ctx, true, false); modErr != nil {
				return stderr.Join(err, modErr)
			}
		}
		return err
	}

	if !i.Options.markSettled(true) {
		return nil
	}
	if i.Options.AutoAck || i.Options.acceptFn == nil {
		return nil
	}
	return i.Options.acceptFn(ctx)
}

func (i *Item) releaseUnstarted(ctx context.Context) {
	if !i.Options.markSettled(false) || i.Options.AutoAck || i.Options.releaseFn == nil {
		return
	}
	_ = i.Options.releaseFn(ctx)
}

func fromJob(job jobs.Message) *Item {
	return &Item{
		Job:     job.Name(),
		Ident:   job.ID(),
		Payload: job.Payload(),
		headers: job.Headers(),
		Options: &Options{
			Priority: job.Priority(),
			Pipeline: job.GroupID(),
			Delay:    int(job.Delay()),
			AutoAck:  job.AutoAck(),
		},
	}
}

func pack(id string, j *Item, conf *config) (*amqp.Message, error) {
	const op = errors.Op("amqp1_pack")

	var target string
	if conf.Sender.Anonymous {
		target = extractTargetAddress(j.headers, conf.senderAddress())
		if target == "" {
			return nil, errors.E(op, errors.Str("anonymous sender requires x-to header or fallback sender address"))
		}
	}

	hdrBytes, err := json.Marshal(j.headers, jsontext.AllowInvalidUTF8(true))
	if err != nil {
		return nil, errors.E(op, err)
	}

	msg := amqp.NewMessage(bytes.Clone(j.Payload))
	msg.Header = &amqp.MessageHeader{
		Durable:  conf.senderDurable(),
		Priority: defaultAMQPPriority,
		TTL:      conf.Sender.TTL,
	}
	msg.Properties = &amqp.MessageProperties{
		MessageID:    id,
		ContentType:  new(contentType),
		CreationTime: new(time.Now().UTC()),
	}
	if target != "" {
		msg.Properties.To = new(target)
	}

	msg.ApplicationProperties = map[string]any{
		jobs.RRID:       id,
		jobs.RRJob:      j.Job,
		jobs.RRPipeline: j.Options.Pipeline,
		jobs.RRHeaders:  hdrBytes,
		jobs.RRDelay:    int64(j.Options.Delay),
		jobs.RRPriority: j.Options.Priority,
		jobs.RRAutoAck:  j.Options.AutoAck,
	}

	if delay := j.Options.DelayDuration(); delay > 0 {
		if err := applyDelayAnnotation(msg, conf.Sender.DelayAnnotation, delay); err != nil {
			return nil, errors.E(op, err)
		}
	}

	return msg, nil
}

func extractTargetAddress(headers map[string][]string, fallback string) string {
	val, ok := headers[xToHeader]
	if !ok {
		return fallback
	}
	delete(headers, xToHeader)
	if len(val) == 1 && val[0] != "" {
		return val[0]
	}
	return fallback
}

func applyDelayAnnotation(msg *amqp.Message, mode string, delay time.Duration) error {
	switch mode {
	case delayAnnotationDeliveryTime:
		msg.Annotations = amqp.Annotations{
			delayAnnotationDeliveryTime: time.Now().UTC().Add(delay).UnixMilli(),
		}
	case delayAnnotationDeliveryDelay:
		msg.Annotations = amqp.Annotations{
			delayAnnotationDeliveryDelay: delay.Milliseconds(),
		}
	case delayAnnotationScheduledEnqueue:
		msg.Annotations = amqp.Annotations{
			delayAnnotationScheduledEnqueue: time.Now().UTC().Add(delay),
		}
	case delayAnnotationNone:
		return errors.Str("delayed jobs are disabled when delay_annotation is none")
	default:
		return errors.Errorf("invalid delay_annotation %q", mode)
	}
	return nil
}

func (d *Driver) fromDelivery(receiver *amqp.Receiver, msg *amqp.Message) *Item {
	item := d.unpack(msg)
	item.Options.stopped = &d.stopped
	item.Options.active = &d.active
	item.Options.delayed = &d.delayed
	item.Options.wasDelayed = item.Options.Delay > 0
	item.Options.requeueFn = d.handleItem

	if item.Options.AutoAck {
		d.log.Debug("using auto acknowledge for the job")
		return item
	}

	d.log.Debug("using driver's ack for the job")
	item.Options.acceptFn = func(ctx context.Context) error {
		return receiver.AcceptMessage(ctx, msg)
	}
	item.Options.rejectFn = func(ctx context.Context) error {
		return receiver.RejectMessage(ctx, msg, nil)
	}
	item.Options.modifyFn = func(ctx context.Context, failed, undeliverable bool) error {
		return receiver.ModifyMessage(ctx, msg, &amqp.ModifyMessageOptions{
			DeliveryFailed:    failed,
			UndeliverableHere: undeliverable,
		})
	}
	item.Options.releaseFn = func(ctx context.Context) error {
		return receiver.ReleaseMessage(ctx, msg)
	}
	return item
}

func (d *Driver) unpack(msg *amqp.Message) *Item {
	conf := d.config.Load()
	pipe := *d.pipeline.Load()

	item := &Item{
		headers: convApplicationProperties(msg.ApplicationProperties, d.log),
		Payload: extractBody(msg),
		Options: &Options{
			Pipeline:      pipe.Name(),
			Queue:         conf.queueLabel(),
			requeueOnFail: conf.Receiver.RequeueOnFail,
		},
	}

	props := msg.ApplicationProperties
	if v, ok := props[jobs.RRID].(string); ok && v != "" {
		item.Ident = v
	} else {
		if msg.Properties != nil && msg.Properties.MessageID != nil {
			item.Ident = formatMessageID(msg.Properties.MessageID)
		}
		if item.Ident == "" {
			item.Ident = uuid.New().String()
			d.log.Debug("missing header rr_id, generating new one", "assigned ID", item.Ident)
		}
	}

	if v, ok := props[jobs.RRJob].(string); ok && v != "" {
		item.Job = v
	} else {
		item.Job = auto
		d.log.Debug("missing header rr_job, using the standard one", "assigned ID", item.Job)
	}

	if v, ok := props[jobs.RRPipeline].(string); ok && v != "" {
		item.Options.Pipeline = v
	}

	d.unpackHeaders(props, item)

	if t, ok := props[jobs.RRDelay]; ok && t != nil {
		if v, okInt := toInt64(t); okInt {
			item.Options.Delay = int(v)
		} else {
			d.log.Warn("unknown delay type", "want", []string{"int, int16, int32, int64"}, "actual", t)
		}
	}

	if t, ok := props[jobs.RRPriority]; !ok || t == nil {
		item.Options.Priority = conf.Priority
	} else if v, okInt := toInt64(t); okInt {
		item.Options.Priority = v
	} else {
		d.log.Warn("unknown priority type", "want", []string{"int, int16, int32, int64"}, "actual", t)
	}

	if aa, ok := props[jobs.RRAutoAck].(bool); ok {
		item.Options.AutoAck = aa
	}

	return item
}

func (d *Driver) unpackHeaders(props map[string]any, item *Item) {
	raw, ok := props[jobs.RRHeaders]
	if !ok || raw == nil {
		return
	}

	var data []byte
	switch v := raw.(type) {
	case []byte:
		data = v
	case string:
		data = []byte(v)
	default:
		d.log.Warn("unknown rr_headers type", "actual", raw)
		return
	}

	var rrHeaders map[string][]string
	if err := json.Unmarshal(data, &rrHeaders, jsontext.AllowInvalidUTF8(true)); err != nil {
		d.log.Warn("failed to unmarshal headers (should be JSON), continuing execution", "headers", item.headers, "error", err)
		return
	}

	if len(rrHeaders) == 0 {
		return
	}
	if item.headers == nil {
		item.headers = make(map[string][]string, len(rrHeaders))
	}
	maps.Copy(item.headers, rrHeaders)
}

func extractBody(msg *amqp.Message) []byte {
	if len(msg.Data) == 1 {
		return msg.Data[0]
	}
	if len(msg.Data) > 1 {
		return bytes.Join(msg.Data, nil)
	}
	switch v := msg.Value.(type) {
	case []byte:
		return v
	case string:
		return []byte(v)
	default:
		return nil
	}
}

func formatMessageID(id any) string {
	switch v := id.(type) {
	case string:
		return v
	case amqp.UUID:
		return v.String()
	case []byte:
		return string(v)
	case uint64:
		return strconv.FormatUint(v, 10)
	case int64:
		return strconv.FormatInt(v, 10)
	default:
		return ""
	}
}

func toInt64(v any) (int64, bool) {
	switch n := v.(type) {
	case int:
		return int64(n), true
	case int8:
		return int64(n), true
	case int16:
		return int64(n), true
	case int32:
		return int64(n), true
	case int64:
		return n, true
	case uint:
		if uint64(n) > math.MaxInt64 {
			return 0, false
		}
		return int64(n), true
	case uint8:
		return int64(n), true
	case uint16:
		return int64(n), true
	case uint32:
		return int64(n), true
	case uint64:
		if n > math.MaxInt64 {
			return 0, false
		}
		return int64(n), true
	default:
		return 0, false
	}
}
