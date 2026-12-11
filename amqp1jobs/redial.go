package amqp1jobs

import (
	"context"
	"time"

	"github.com/Azure/go-amqp"
	"github.com/cenkalti/backoff/v4"
	"github.com/roadrunner-server/errors"
	"github.com/roadrunner-server/events"
)

const (
	restartStr        string = "restart"
	maxAttemptTimeout        = 10 * time.Second
)

func (d *Driver) triggerRedial() {
	if d.stopped.Load() {
		return
	}
	select {
	case d.redialCh <- struct{}{}:
	default:
	}
}

func (d *Driver) currentConnDone() <-chan struct{} {
	d.mu.RLock()
	conn := d.conn
	d.mu.RUnlock()
	if conn == nil {
		return nil
	}
	return conn.Done()
}

func (d *Driver) redialLoop() {
	for {
		connDone := d.currentConnDone()
		select {
		case <-d.ctx.Done():
			return
		case <-connDone:
			if d.stopped.Load() {
				return
			}
		case <-d.redialCh:
			if d.stopped.Load() {
				return
			}
		}

		if !d.redial() {
			return
		}
	}
}

func (d *Driver) redial() bool {
	const op = errors.Op("amqp1_driver_redial")

	ok, connErr := d.resetConnection()
	if !ok {
		return false
	}

	start := time.Now().UTC()
	pipe := *d.pipeline.Load()
	conf := d.config.Load()

	d.log.Error("pipeline connection was closed, redialing",
		"error", connErr,
		"pipeline", pipe.Name(),
		"driver", pipe.Driver(),
		"start", start,
	)

	expb := backoff.NewExponentialBackOff()
	expb.MaxElapsedTime = time.Duration(conf.RedialTimeout) * time.Second

	if err := backoff.Retry(func() error { return d.reconnectAttempt(op, conf) }, backoff.WithContext(expb, d.ctx)); err != nil {
		if d.stopped.Load() || d.ctx.Err() != nil {
			return false
		}
		d.log.Error("backoff operation failed, pipeline will be recreated", "error", err)
		d.eventBus.Send(events.NewEvent(events.EventJOBSDriverCommand, pipe.Name(), restartStr))
		return false
	}

	d.log.Info("connection was successfully restored",
		"pipeline", pipe.Name(),
		"driver", pipe.Driver(),
		"start", start,
		"elapsed", time.Since(start).Milliseconds(),
	)
	return true
}

func (d *Driver) resetConnection() (bool, error) {
	d.connected.Store(false)

	d.mu.Lock()
	listenCancel, listenDone, subSess, rcv := d.detachConsumerLocked()
	sender, pubSess, conn := d.detachConnectionLocked()
	var connErr error
	if conn != nil {
		connErr = conn.Err()
	}
	d.mu.Unlock()

	if listenCancel != nil {
		listenCancel()
	}
	if listenDone != nil {
		select {
		case <-listenDone:
		case <-d.ctx.Done():
			return false, connErr
		}
	}

	closeCtx, cancel := boundedContext(d.ctx, closeTimeout)
	drainAndCloseReceiver(closeCtx, rcv, subSess, d.log)
	closeSenderAndConn(closeCtx, sender, pubSess, conn, d.log)
	cancel()

	pipe := *d.pipeline.Load()
	d.dropStaleQueuedJobsOnRedial(d.ctx, pipe.Name())

	// Drain coalesced wakeups produced while tearing down the dead connection.
	select {
	case <-d.redialCh:
	default:
	}

	if d.stopped.Load() || d.ctx.Err() != nil {
		return false, connErr
	}
	return true, connErr
}

func (d *Driver) reconnectAttempt(op errors.Op, conf *config) error {
	if d.stopped.Load() || d.ctx.Err() != nil {
		return backoff.Permanent(d.ctx.Err())
	}

	attemptTimeout := min(maxAttemptTimeout, time.Duration(conf.RedialTimeout)*time.Second)
	attemptCtx, attemptCancel := context.WithTimeout(d.ctx, attemptTimeout)
	defer attemptCancel()

	newConn, newPubSess, newSender, err := openPublishClient(attemptCtx, conf)
	if err != nil {
		return errors.E(op, err)
	}

	var newSubSess *amqp.Session
	var newRcv *amqp.Receiver
	if d.shouldRestoreConsumer() {
		newSubSess, newRcv, err = openReceiver(attemptCtx, newConn, conf)
		if err != nil {
			closeCtx, cancel := boundedContext(d.ctx, closeTimeout)
			closeSenderAndConn(closeCtx, newSender, newPubSess, newConn, d.log)
			cancel()
			return errors.E(op, err)
		}
	}

	dropSubSess, dropRcv, ok := d.installReconnected(newConn, newPubSess, newSender, newSubSess, newRcv)
	if !ok {
		abortCtx, cancel := boundedContext(d.ctx, closeTimeout)
		drainAndCloseReceiver(abortCtx, newRcv, newSubSess, d.log)
		closeSenderAndConn(abortCtx, newSender, newPubSess, newConn, d.log)
		cancel()
		return backoff.Permanent(d.ctx.Err())
	}

	if dropRcv != nil || dropSubSess != nil {
		dropCtx, dropCancel := boundedContext(d.ctx, closeTimeout)
		drainAndCloseReceiver(dropCtx, dropRcv, dropSubSess, d.log)
		dropCancel()
	}

	return nil
}

func (d *Driver) installReconnected(
	newConn *amqp.Conn,
	newPubSess *amqp.Session,
	newSender *amqp.Sender,
	newSubSess *amqp.Session,
	newRcv *amqp.Receiver,
) (*amqp.Session, *amqp.Receiver, bool) {
	d.mu.Lock()
	defer d.mu.Unlock()

	if d.stopped.Load() || d.ctx.Err() != nil {
		return nil, nil, false
	}

	d.conn = newConn
	d.pubSession = newPubSess
	d.sender = newSender
	d.connected.Store(true)

	if d.shouldRestoreConsumer() && newRcv != nil {
		d.attachListenerLocked(newSubSess, newRcv)
		return nil, nil, true
	}

	return newSubSess, newRcv, true
}

func (d *Driver) shouldRestoreConsumer() bool {
	return d.consuming.Load() && !d.stopped.Load()
}
