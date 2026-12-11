package amqp1jobs

import (
	"context"

	"github.com/Azure/go-amqp"
	"go.opentelemetry.io/otel/trace"
)

func (d *Driver) listener(ctx context.Context, rcv *amqp.Receiver, done chan struct{}) {
	defer close(done)
	d.listeners.Add(1)
	defer func() {
		d.listeners.Add(-1)
		d.log.Debug("number of listeners", "listeners", d.listeners.Load())
	}()

	for {
		msg, err := rcv.Receive(ctx, nil)
		if err != nil {
			if ctx.Err() == nil && !d.stopped.Load() {
				d.log.Error("amqp1 receive failed", "error", err)
				d.triggerRedial()
			}
			d.log.Debug("receiver closed, leaving the AMQP 1.0 listener")
			return
		}

		del := d.fromDelivery(rcv, msg)
		d.active.Add(1)

		span := d.startDeliverySpan(del)

		if del.Options.AutoAck {
			// AutoAck jobs enter the queue even if settlement fails.
			settleCtx, cancel := boundedContext(ctx, settleTimeout)
			_ = rcv.AcceptMessage(settleCtx, msg)
			cancel()
		}

		if err := d.insertJob(ctx, del); err != nil {
			if d.stopped.Load() {
				del.Options.markSettled(false)
			} else {
				releaseCtx, cancel := boundedContext(ctx, closeTimeout)
				del.releaseUnstarted(releaseCtx)
				cancel()
			}
			span.End()
			d.log.Debug("receiver closed, leaving the AMQP 1.0 listener")
			return
		}
		span.End()
	}
}

func (d *Driver) startDeliverySpan(del *Item) trace.Span {
	traceCtx := d.prop.Extract(context.Background(), headerCarrier(del.headers))
	traceCtx, span := d.tracer.Tracer(tracerName).Start(traceCtx, "amqp1_listener")

	if span.IsRecording() {
		if del.headers == nil {
			del.headers = make(map[string][]string, 2)
		}
		d.prop.Inject(traceCtx, headerCarrier(del.headers))
	}

	return span
}

func (d *Driver) insertJob(ctx context.Context, item *Item) error {
	if d.pqCtx != nil {
		return d.pqCtx.InsertContext(ctx, item)
	}
	d.pq.Insert(item)
	return nil
}
