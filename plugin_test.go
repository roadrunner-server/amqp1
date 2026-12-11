package amqp1

import (
	"io"
	"log/slog"
	"testing"

	"github.com/roadrunner-server/api-plugins/v6/jobs"
	"github.com/roadrunner-server/errors"
	"github.com/stretchr/testify/require"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

type stubConfig struct {
	has bool
}

func (s stubConfig) Has(name string) bool {
	return s.has && name == pluginName
}

func (s stubConfig) UnmarshalKey(string, any) error {
	return nil
}

type stubLogger struct{}

func (stubLogger) NamedLogger(string) *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

type stubTracer struct {
	tp *sdktrace.TracerProvider
}

func (s stubTracer) Tracer() *sdktrace.TracerProvider {
	return s.tp
}

type stubPipeline struct {
	name string
}

func (stubPipeline) With(string, any)                    {}
func (s stubPipeline) Name() string                      { return s.name }
func (stubPipeline) Driver() string                      { return pluginName }
func (stubPipeline) Has(string) bool                     { return false }
func (stubPipeline) String(_ string, d string) string    { return d }
func (stubPipeline) Int(_ string, d int) int             { return d }
func (stubPipeline) Bool(_ string, d bool) bool          { return d }
func (stubPipeline) Map(string, map[string]string) error { return nil }
func (stubPipeline) Priority() int64                     { return 10 }
func (stubPipeline) Get(string) any                      { return nil }

var _ jobs.Pipeline = stubPipeline{}

func TestPluginInitAndCollects(t *testing.T) {
	tests := []struct {
		name        string
		hasSection  bool
		tracerIn    *sdktrace.TracerProvider
		wantErrKind bool
		wantTracer  bool
	}{
		{
			name:        "missing amqp1 section disables plugin",
			hasSection:  false,
			wantErrKind: true,
		},
		{
			name:       "present amqp1 section ignores nil tracer provider",
			hasSection: true,
			tracerIn:   nil,
			wantTracer: false,
		},
		{
			name:       "present amqp1 section collects non-nil tracer provider",
			hasSection: true,
			tracerIn:   sdktrace.NewTracerProvider(),
			wantTracer: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			p := &Plugin{}
			require.Equal(t, pluginName, p.Name())

			err := p.Init(stubLogger{}, stubConfig{has: tc.hasSection})
			if tc.wantErrKind {
				require.Error(t, err)
				require.True(t, errors.Is(errors.Disabled, err))
				return
			}
			require.NoError(t, err)

			for _, depIn := range p.Collects() {
				depIn.Callback(stubTracer{tp: tc.tracerIn})
			}

			if tc.wantTracer {
				require.Same(t, tc.tracerIn, p.tracer)
			} else {
				require.Nil(t, p.tracer)
			}
		})
	}
}

func TestPluginDriverConstructorsRequireConfig(t *testing.T) {
	t.Run("DriverFromConfig requires pipeline key", func(t *testing.T) {
		p := &Plugin{}
		require.NoError(t, p.Init(stubLogger{}, stubConfig{has: true}))

		_, err := p.DriverFromConfig(t.Context(), "jobs.pipelines.p1.config", nil, stubPipeline{name: "p1"})
		require.ErrorContains(t, err, "no configuration")
	})

	t.Run("DriverFromPipeline requires global amqp1 section", func(t *testing.T) {
		p := &Plugin{log: stubLogger{}.NamedLogger(pluginName), cfg: stubConfig{has: false}}

		_, err := p.DriverFromPipeline(t.Context(), stubPipeline{name: "p1"}, nil)
		require.ErrorContains(t, err, "no global amqp1 configuration")
	})
}
