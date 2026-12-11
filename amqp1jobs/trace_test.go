package amqp1jobs

import (
	"context"
	"encoding/json/v2"
	"testing"

	"github.com/Azure/go-amqp"
	"github.com/roadrunner-server/api-plugins/v6/jobs"
	"github.com/stretchr/testify/require"
	jprop "go.opentelemetry.io/contrib/propagators/jaeger"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"
)

func TestTracePropagationListenerActiveOTEL(t *testing.T) {
	const (
		traceIDHex   = "4bf92f3577b34da6a3ce929d0e0e4736"
		parentSpanID = "00f067aa0ba902b7"
		staleSpanID  = "1111111111111111"
	)

	parentTID, err := trace.TraceIDFromHex(traceIDHex)
	require.NoError(t, err)
	parentSID, err := trace.SpanIDFromHex(parentSpanID)
	require.NoError(t, err)

	tests := []struct {
		name           string
		rawHeaders     []byte
		wantParentSpan trace.SpanID
		wantTraceID    trace.TraceID
		wantHeaders    map[string][]string
		absentKeys     []string
	}{
		{
			name:           "W3C lowercase traceparent extracted and normalized",
			rawHeaders:     []byte(`{"traceparent":["00-` + traceIDHex + `-` + parentSpanID + `-01"],"x-custom":["v"]}`),
			wantParentSpan: parentSID,
			wantTraceID:    parentTID,
			wantHeaders:    map[string][]string{"x-custom": {"v"}},
		},
		{
			name:           "canonical MIME header takes precedence over lowercase variant",
			rawHeaders:     []byte(`{"traceparent":["00-` + traceIDHex + `-` + staleSpanID + `-01"],"Traceparent":["00-` + traceIDHex + `-` + parentSpanID + `-01"]}`),
			wantParentSpan: parentSID,
			wantTraceID:    parentTID,
			absentKeys:     []string{"Traceparent"},
		},
		{
			name:        "Jaeger uber-trace-id header extracted and normalized",
			rawHeaders:  []byte(`{"Uber-Trace-Id":["` + traceIDHex + `:` + parentSpanID + `:0:1"]}`),
			wantTraceID: parentTID,
			absentKeys:  []string{"Uber-Trace-Id"},
		},
		{
			name:       "null rr_headers starts root span and allocates header map",
			rawHeaders: []byte(`null`),
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			exp := tracetest.NewInMemoryExporter()
			tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exp))
			defer func() { _ = tp.Shutdown(context.Background()) }()

			d := testDriver(t, nil)
			d.tracer = tp
			d.prop = propagation.NewCompositeTextMapPropagator(propagation.TraceContext{}, propagation.Baggage{}, jprop.Jaeger{})

			del := d.fromDelivery(nil, &amqp.Message{
				ApplicationProperties: map[string]any{
					jobs.RRID:      "trace-1",
					jobs.RRJob:     "test.job",
					jobs.RRHeaders: tc.rawHeaders,
				},
			})

			span := d.startDeliverySpan(del)
			span.End()

			spans := exp.GetSpans()
			require.Len(t, spans, 1)
			require.Equal(t, "amqp1_listener", spans[0].Name)

			if tc.wantTraceID.IsValid() {
				require.Equal(t, tc.wantTraceID, spans[0].SpanContext.TraceID())
			}
			if tc.wantParentSpan.IsValid() {
				require.Equal(t, tc.wantParentSpan, spans[0].Parent.SpanID())
			}
			for _, absent := range tc.absentKeys {
				require.NotContains(t, del.headers, absent)
			}
			for k, v := range tc.wantHeaders {
				require.Equal(t, v, del.headers[k])
			}

			rawCtx, err := del.Context()
			require.NoError(t, err)
			var parsed struct {
				Headers map[string][]string `json:"headers"`
			}
			require.NoError(t, json.Unmarshal(rawCtx, &parsed))
			require.Equal(t, del.headers, parsed.Headers)
		})
	}
}

func TestTracePropagationNonRecordingOTEL(t *testing.T) {
	tests := []struct {
		name string
		tp   trace.TracerProvider
	}{
		{name: "noop tracer provider", tp: noop.NewTracerProvider()},
		{name: "never sample tracer provider", tp: sdktrace.NewTracerProvider(sdktrace.WithSampler(sdktrace.NeverSample()))},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			d := testDriver(t, nil)
			d.tracer = tc.tp
			d.prop = propagation.NewCompositeTextMapPropagator(propagation.TraceContext{}, propagation.Baggage{}, jprop.Jaeger{})

			del := d.fromDelivery(nil, &amqp.Message{
				ApplicationProperties: map[string]any{
					jobs.RRID:      "non-rec",
					jobs.RRJob:     "test.job",
					jobs.RRHeaders: []byte(`null`),
				},
			})

			span := d.startDeliverySpan(del)
			span.End()

			require.Nil(t, del.headers)
		})
	}
}

func TestTracePropagationPushStartsDriverSpan(t *testing.T) {
	exp := tracetest.NewInMemoryExporter()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exp))
	defer func() { _ = tp.Shutdown(context.Background()) }()

	d := testDriver(t, nil)
	d.tracer = tp
	d.prop = propagation.NewCompositeTextMapPropagator(propagation.TraceContext{}, propagation.Baggage{}, jprop.Jaeger{})

	parentSC := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    trace.TraceID{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16},
		SpanID:     trace.SpanID{1, 2, 3, 4, 5, 6, 7, 8},
		TraceFlags: trace.FlagsSampled,
		Remote:     true,
	})
	ctx := trace.ContextWithSpanContext(t.Context(), parentSC)

	// Push fails on nil sender while still recording the driver span linked to parentSC.
	err := d.Push(ctx, &fakeMsg{id: "p1", group: "test-pipe", name: "test.job"})
	require.ErrorContains(t, err, "sender link is not configured")

	spans := exp.GetSpans()
	require.Len(t, spans, 1)
	require.Equal(t, "amqp1_push", spans[0].Name)
	require.Equal(t, parentSC.TraceID(), spans[0].SpanContext.TraceID())
	require.Equal(t, parentSC.SpanID(), spans[0].Parent.SpanID())
}
