package amqp1jobs

import (
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	stderr "errors"
	"io"
	"log/slog"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Azure/go-amqp"
	"github.com/roadrunner-server/api-plugins/v6/jobs"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace/noop"
)

func testDriver(t *testing.T, cfg *config) *Driver {
	t.Helper()

	if cfg == nil {
		cfg = &config{Address: "tasks"}
	}
	require.NoError(t, cfg.initDefaults())

	d := &Driver{
		log:    slog.New(slog.NewTextHandler(io.Discard, nil)),
		tracer: noop.NewTracerProvider(),
		prop:   propagation.NewCompositeTextMapPropagator(propagation.TraceContext{}, propagation.Baggage{}),
	}
	d.connected.Store(true)
	d.config.Store(cfg)

	d.pipeline.Store(new(jobs.Pipeline(mapPipeline{"name": "test-pipe", "priority": int64(10)})))
	return d
}

type fakeMsg struct {
	id, group, name string
	prio, delay     int64
	payload         []byte
	autoAck         bool
	headers         map[string][]string
}

func (f *fakeMsg) ID() string                   { return f.id }
func (f *fakeMsg) GroupID() string              { return f.group }
func (f *fakeMsg) Priority() int64              { return f.prio }
func (f *fakeMsg) Name() string                 { return f.name }
func (f *fakeMsg) Payload() []byte              { return f.payload }
func (f *fakeMsg) Delay() int64                 { return f.delay }
func (f *fakeMsg) AutoAck() bool                { return f.autoAck }
func (f *fakeMsg) UpdatePriority(p int64)       { f.prio = p }
func (f *fakeMsg) Headers() map[string][]string { return f.headers }
func (f *fakeMsg) Offset() int64                { return 0 }
func (f *fakeMsg) Partition() int32             { return 0 }
func (f *fakeMsg) Topic() string                { return "" }
func (f *fakeMsg) Metadata() string             { return "" }

func TestPackAndUnpack(t *testing.T) {
	msgUUID := amqp.UUID{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}

	tests := []struct {
		name        string
		cfg         *config
		src         *Item
		rawMsg      *amqp.Message
		wantErrPart string
		checkPacked func(t *testing.T, msg *amqp.Message)
		checkItem   func(t *testing.T, item *Item)
	}{
		{
			name: "round trip roadrunner metadata sets OASIS default priority 4 and durable",
			cfg:  &config{Address: "tasks"},
			src: &Item{
				Job:     "App\\Job",
				Ident:   "id-1",
				Payload: []byte("hello"),
				headers: map[string][]string{"traceparent": {"00-abc-def-01"}},
				Options: &Options{Pipeline: "p1", Delay: 0, Priority: 7, AutoAck: true},
			},
			checkPacked: func(t *testing.T, msg *amqp.Message) {
				require.NotNil(t, msg.Header)
				require.True(t, msg.Header.Durable)
				require.Equal(t, uint8(4), msg.Header.Priority)
				require.Equal(t, "id-1", msg.Properties.MessageID)
				require.Equal(t, contentType, *msg.Properties.ContentType)
				require.NotNil(t, msg.Properties.CreationTime)
				require.Nil(t, msg.Properties.To)
			},
			checkItem: func(t *testing.T, item *Item) {
				require.Equal(t, "id-1", item.Ident)
				require.Equal(t, "App\\Job", item.Job)
				require.Equal(t, "p1", item.Options.Pipeline)
				require.Equal(t, int64(7), item.Options.Priority)
				require.True(t, item.Options.AutoAck)
				require.Equal(t, []byte("hello"), item.Payload)
				require.Equal(t, []string{"00-abc-def-01"}, item.headers["traceparent"])
			},
		},
		{
			name: "anonymous sender routes via x-to and strips routing header",
			cfg:  &config{Sender: &senderConfig{Anonymous: true}},
			src: &Item{
				Job:     "route.job",
				Ident:   "id-anon",
				Payload: []byte("x"),
				headers: map[string][]string{"x-to": {"target-q"}, "keep": {"1"}},
				Options: &Options{Pipeline: "p1", Priority: 10},
			},
			checkPacked: func(t *testing.T, msg *amqp.Message) {
				require.NotNil(t, msg.Properties.To)
				require.Equal(t, "target-q", *msg.Properties.To)
			},
			checkItem: func(t *testing.T, item *Item) {
				require.NotContains(t, item.headers, xToHeader)
				require.Equal(t, []string{"1"}, item.headers["keep"])
			},
		},
		{
			name: "anonymous sender without x-to and fallback errors",
			cfg:  &config{Sender: &senderConfig{Anonymous: true}},
			src: &Item{
				Job:     "route.job",
				Ident:   "id-anon-missing",
				Options: &Options{Pipeline: "p1"},
			},
			wantErrPart: "anonymous sender requires x-to header or fallback sender address",
		},
		{
			name: "delay annotation x-opt-delivery-time uses int64 epoch ms",
			cfg:  &config{Address: "tasks", Sender: &senderConfig{DelayAnnotation: delayAnnotationDeliveryTime}},
			src: &Item{
				Job:     "delayed",
				Ident:   "d-1",
				Options: &Options{Pipeline: "p1", Delay: 5, Priority: 10},
			},
			checkPacked: func(t *testing.T, msg *amqp.Message) {
				val, ok := msg.Annotations[delayAnnotationDeliveryTime].(int64)
				require.True(t, ok, "expected int64 unix ms timestamp, got %T", msg.Annotations[delayAnnotationDeliveryTime])
				require.Greater(t, val, time.Now().UnixMilli())
			},
		},
		{
			name: "delay annotation x-opt-delivery-delay uses int64 ms",
			cfg:  &config{Address: "tasks", Sender: &senderConfig{DelayAnnotation: delayAnnotationDeliveryDelay}},
			src: &Item{
				Job:     "delayed",
				Ident:   "d-2",
				Options: &Options{Pipeline: "p1", Delay: 5, Priority: 10},
			},
			checkPacked: func(t *testing.T, msg *amqp.Message) {
				require.Equal(t, int64(5000), msg.Annotations[delayAnnotationDeliveryDelay])
			},
		},
		{
			name: "delay annotation x-opt-scheduled-enqueue-time uses time.Time",
			cfg:  &config{Address: "tasks", Sender: &senderConfig{DelayAnnotation: delayAnnotationScheduledEnqueue}},
			src: &Item{
				Job:     "delayed",
				Ident:   "d-3",
				Options: &Options{Pipeline: "p1", Delay: 5, Priority: 10},
			},
			checkPacked: func(t *testing.T, msg *amqp.Message) {
				ts, ok := msg.Annotations[delayAnnotationScheduledEnqueue].(time.Time)
				require.True(t, ok)
				require.True(t, ts.After(time.Now().UTC()))
			},
		},
		{
			name: "delay annotation none rejects delayed job",
			cfg:  &config{Address: "tasks", Sender: &senderConfig{DelayAnnotation: delayAnnotationNone}},
			src: &Item{
				Job:     "delayed",
				Ident:   "d-4",
				Options: &Options{Pipeline: "p1", Delay: 5, Priority: 10},
			},
			wantErrPart: "delayed jobs are disabled",
		},
		{
			name: "raw message falls back to Message.Value MessageID UUID and pipeline priority",
			cfg:  &config{Address: "tasks", Priority: 17},
			rawMsg: &amqp.Message{
				Properties:            &amqp.MessageProperties{MessageID: msgUUID},
				ApplicationProperties: map[string]any{"custom": "val"},
				Value:                 "jms-text-body",
			},
			checkItem: func(t *testing.T, item *Item) {
				require.Equal(t, msgUUID.String(), item.Ident)
				require.Equal(t, auto, item.Job)
				require.Equal(t, "test-pipe", item.Options.Pipeline)
				require.Equal(t, int64(17), item.Options.Priority)
				require.Equal(t, []byte("jms-text-body"), item.Payload)
				require.Equal(t, []string{"val"}, item.headers["custom"])
			},
		},
		{
			name: "multi-chunk Data joined and unsigned ints decoded with malformed rr_headers tolerance",
			cfg:  &config{Address: "tasks", Priority: 12},
			rawMsg: &amqp.Message{
				Data: [][]byte{[]byte("part1-"), []byte("part2")},
				ApplicationProperties: map[string]any{
					jobs.RRHeaders:  []byte("{broken"),
					jobs.RRDelay:    uint16(9),
					jobs.RRPriority: uint8(3),
				},
			},
			checkItem: func(t *testing.T, item *Item) {
				require.NotEmpty(t, item.Ident)
				require.Equal(t, auto, item.Job)
				require.Equal(t, []byte("part1-part2"), item.Payload)
				require.Equal(t, 9, item.Options.Delay)
				require.Equal(t, int64(3), item.Options.Priority)
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			d := testDriver(t, tc.cfg)
			msg := tc.rawMsg
			if msg == nil {
				var err error
				msg, err = pack(tc.src.Ident, tc.src, d.config.Load())
				if tc.wantErrPart != "" {
					require.ErrorContains(t, err, tc.wantErrPart)
					return
				}
				require.NoError(t, err)
				if tc.checkPacked != nil {
					tc.checkPacked(t, msg)
				}
			}

			if tc.checkItem != nil {
				item := d.unpack(msg)
				tc.checkItem(t, item)
			}
		})
	}
}

func TestItemContext(t *testing.T) {
	tests := []struct {
		name        string
		job         string
		headers     map[string][]string
		wantJob     string
		wantHeaders string
	}{
		{name: "nil headers", job: "Job", wantJob: `"Job"`, wantHeaders: `{}`},
		{name: "nil header values", job: "Job", headers: map[string][]string{"values": nil}, wantJob: `"Job"`, wantHeaders: `{"values":[]}`},
		{name: "invalid job text", job: "\xff", wantJob: "\"\ufffd\"", wantHeaders: `{}`},
		{name: "invalid header text", job: "Job", headers: map[string][]string{"values": {"\xff"}}, wantJob: `"Job"`, wantHeaders: "{\"values\":[\"\ufffd\"]}"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			item := &Item{
				Ident:   "ctx-id",
				Job:     tc.job,
				headers: tc.headers,
				Options: &Options{Pipeline: "test", Queue: "q1"},
			}
			data, err := item.Context()
			require.NoError(t, err)
			require.True(t, jsontext.Value(data).IsValid())
			require.Contains(t, string(data), `"driver":"amqp1"`)
			require.Contains(t, string(data), `"job":`+tc.wantJob)
			require.Contains(t, string(data), `"headers":`+tc.wantHeaders)

			var parsed map[string]any
			require.NoError(t, json.Unmarshal(data, &parsed))
			require.Equal(t, "q1", parsed["queue"])
		})
	}
}

func TestItemSettlement(t *testing.T) {
	tests := []struct {
		name           string
		autoAck        bool
		stopped        bool
		wasDelayed     bool
		requeueOnFail  bool
		requeueErr     error
		modifyErr      error
		act            func(it *Item) error
		wantErr        string
		wantAccepted   int
		wantRejected   int
		wantModified   int
		wantReleased   int
		wantModFailed  bool
		wantActive     int64
		wantDelayed    int64
		wantRequeuedTo int
	}{
		{
			name:         "ack settles once and decrements active and delayed",
			wasDelayed:   true,
			wantAccepted: 1,
			wantActive:   0,
			wantDelayed:  0,
			act: func(it *Item) error {
				if err := it.Ack(); err != nil {
					return err
				}
				return it.Ack()
			},
		},
		{
			name:        "auto ack skips broker disposition yet decrements counters",
			autoAck:     true,
			wasDelayed:  true,
			wantActive:  0,
			wantDelayed: 0,
			act:         func(it *Item) error { return it.Ack() },
		},
		{
			name:          "nack with requeue_on_fail true uses modify delivery failed",
			requeueOnFail: true,
			wantModified:  1,
			wantModFailed: true,
			wantActive:    0,
			act:           func(it *Item) error { return it.Nack() },
		},
		{
			name:          "nack with requeue_on_fail false uses reject",
			requeueOnFail: false,
			wantRejected:  1,
			wantActive:    0,
			act:           func(it *Item) error { return it.Nack() },
		},
		{
			name:         "nack with options requeue false rejects",
			wantRejected: 1,
			wantActive:   0,
			act:          func(it *Item) error { return it.NackWithOptions(false, 0) },
		},
		{
			name:          "nack with options requeue true zero delay modifies",
			wantModified:  1,
			wantModFailed: true,
			wantActive:    0,
			act:           func(it *Item) error { return it.NackWithOptions(true, 0) },
		},
		{
			name:           "nack with options positive delay republishes and accepts original",
			wantAccepted:   1,
			wantActive:     0,
			wantRequeuedTo: 4,
			act:            func(it *Item) error { return it.NackWithOptions(true, 4) },
		},
		{
			name:          "requeue failure falls back to modify delivery failed",
			requeueErr:    stderr.New("send failed"),
			wantErr:       "send failed",
			wantModified:  1,
			wantModFailed: true,
			wantActive:    0,
			act:           func(it *Item) error { return it.Requeue(map[string][]string{"retry": {"1"}}, 2) },
		},
		{
			name:          "requeue failure plus modify failure joins errors",
			requeueErr:    stderr.New("send failed"),
			modifyErr:     stderr.New("modify failed"),
			wantErr:       "modify failed",
			wantModified:  1,
			wantModFailed: true,
			wantActive:    0,
			act:           func(it *Item) error { return it.Requeue(nil, 2) },
		},
		{
			name:        "auto ack requeue send failure still decrements active and delayed",
			autoAck:     true,
			wasDelayed:  true,
			requeueErr:  stderr.New("send failed"),
			wantErr:     "send failed",
			wantActive:  0,
			wantDelayed: 0,
			act:         func(it *Item) error { return it.Requeue(nil, 2) },
		},
		{
			name:         "releaseUnstarted releases once and preserves delayed count",
			wasDelayed:   true,
			wantReleased: 1,
			wantActive:   0,
			wantDelayed:  1,
			act: func(it *Item) error {
				it.releaseUnstarted(t.Context())
				it.releaseUnstarted(t.Context())
				return nil
			},
		},
		{
			name:       "stopped driver rejects ack",
			stopped:    true,
			wantErr:    "pipeline is probably stopped",
			wantActive: 1,
			act:        func(it *Item) error { return it.Ack() },
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var stopped atomic.Bool
			stopped.Store(tc.stopped)
			var active atomic.Int64
			active.Store(1)
			var delayed atomic.Int64
			if tc.wasDelayed {
				delayed.Store(1)
			}

			var accepted, rejected, modified, released, requeueDelay int
			var modFailed bool

			opts := &Options{
				Pipeline:      "p1",
				AutoAck:       tc.autoAck,
				stopped:       &stopped,
				active:        &active,
				delayed:       &delayed,
				wasDelayed:    tc.wasDelayed,
				requeueOnFail: tc.requeueOnFail,
				requeueFn: func(_ context.Context, it *Item) error {
					requeueDelay = it.Options.Delay
					return tc.requeueErr
				},
				acceptFn: func(context.Context) error { accepted++; return nil },
				rejectFn: func(context.Context) error { rejected++; return nil },
				modifyFn: func(_ context.Context, failed, _ bool) error {
					modified++
					modFailed = failed
					return tc.modifyErr
				},
				releaseFn: func(context.Context) error { released++; return nil },
			}

			it := &Item{Ident: "1", Job: "j", Options: opts}
			err := tc.act(it)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
			} else {
				require.NoError(t, err)
			}

			require.Equal(t, tc.wantAccepted, accepted)
			require.Equal(t, tc.wantRejected, rejected)
			require.Equal(t, tc.wantModified, modified)
			require.Equal(t, tc.wantReleased, released)
			require.Equal(t, tc.wantModFailed, modFailed)
			require.Equal(t, tc.wantActive, active.Load())
			require.Equal(t, tc.wantDelayed, delayed.Load())
			if tc.wantRequeuedTo > 0 {
				require.Equal(t, tc.wantRequeuedTo, requeueDelay)
			}
		})
	}
}

func TestDriverStateStatusAndPushGuards(t *testing.T) {
	t.Run("status and state follow connected and stopped flags", func(t *testing.T) {
		d := testDriver(t, nil)
		st, err := d.Status()
		require.NoError(t, err)
		require.Equal(t, http.StatusOK, st.Code)

		state, err := d.State(t.Context())
		require.NoError(t, err)
		require.Equal(t, "test-pipe", state.Pipeline)
		require.Equal(t, pluginName, state.Driver)
		require.Equal(t, "tasks", state.Queue)
		require.False(t, state.Ready)

		d.connected.Store(false)
		st, err = d.Status()
		require.Error(t, err)
		require.Equal(t, http.StatusServiceUnavailable, st.Code)

		_, err = d.State(t.Context())
		require.ErrorContains(t, err, "connection is closed")
	})

	t.Run("push validates pipeline and stopped state", func(t *testing.T) {
		d := testDriver(t, nil)
		err := d.Push(t.Context(), &fakeMsg{id: "1", group: "other", name: "j"})
		require.ErrorContains(t, err, "no such pipeline")

		d.stopped.Store(true)
		err = d.Push(t.Context(), &fakeMsg{id: "1", group: "test-pipe", name: "j"})
		require.ErrorContains(t, err, "driver is stopped")
	})
}

type stubQueue struct {
	items []jobs.Job
}

func (q *stubQueue) Insert(it jobs.Job)   { q.items = append(q.items, it) }
func (q *stubQueue) ExtractMin() jobs.Job { return nil }
func (q *stubQueue) Len() uint64          { return uint64(len(q.items)) }
func (q *stubQueue) Remove(id string) []jobs.Job {
	var removed, kept []jobs.Job
	for _, it := range q.items {
		if it.GroupID() == id {
			removed = append(removed, it)
		} else {
			kept = append(kept, it)
		}
	}
	q.items = kept
	return removed
}

func TestDriverQueuedJobDrainModes(t *testing.T) {
	tests := []struct {
		name           string
		drain          func(d *Driver)
		wantKeptIDs    []string
		wantReleased   int
		wantActiveLeft int64
	}{
		{
			name: "pause keeps AutoAck item and releases manual item",
			drain: func(d *Driver) {
				d.releaseQueuedJobsOnPause(t.Context(), "test-pipe")
			},
			wantKeptIDs:    []string{"auto-1", "other-1"},
			wantReleased:   1,
			wantActiveLeft: 1,
		},
		{
			name: "redial keeps AutoAck item and clears manual item locally without release",
			drain: func(d *Driver) {
				d.dropStaleQueuedJobsOnRedial(t.Context(), "test-pipe")
			},
			wantKeptIDs:    []string{"auto-1", "other-1"},
			wantReleased:   0,
			wantActiveLeft: 1,
		},
		{
			name: "stop drops both items and releases only manual item",
			drain: func(d *Driver) {
				d.releaseQueuedJobsOnStop(t.Context(), "test-pipe")
			},
			wantKeptIDs:    []string{"other-1"},
			wantReleased:   1,
			wantActiveLeft: 0,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			d := testDriver(t, nil)
			q := &stubQueue{}
			d.pq = q
			d.active.Store(2)

			released := 0
			autoItem := &Item{
				Ident: "auto-1",
				Options: &Options{
					Pipeline: "test-pipe",
					AutoAck:  true,
					active:   &d.active,
					releaseFn: func(context.Context) error {
						released++
						return nil
					},
				},
			}
			manualItem := &Item{
				Ident: "manual-1",
				Options: &Options{
					Pipeline: "test-pipe",
					AutoAck:  false,
					active:   &d.active,
					releaseFn: func(context.Context) error {
						released++
						return nil
					},
				},
			}
			otherItem := &Item{
				Ident:   "other-1",
				Options: &Options{Pipeline: "other-pipe"},
			}
			q.Insert(autoItem)
			q.Insert(manualItem)
			q.Insert(otherItem)

			tc.drain(d)

			gotIDs := make([]string, 0, len(q.items))
			for _, it := range q.items {
				gotIDs = append(gotIDs, it.ID())
			}
			require.ElementsMatch(t, tc.wantKeptIDs, gotIDs)
			require.Equal(t, tc.wantReleased, released)
			require.Equal(t, tc.wantActiveLeft, d.active.Load())
		})
	}
}
