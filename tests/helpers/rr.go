package helpers

import (
	"context"
	"log/slog"
	"net"
	"sync"
	"testing"
	"time"

	mocklogger "tests/mock"

	jobState "github.com/roadrunner-server/api-plugins/v6/jobs"
	"github.com/roadrunner-server/config/v6"
	"github.com/roadrunner-server/endure/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	defaultConfigVersion = "v2024.2.0"
	probeTimeout         = time.Second * 30
	probeTick            = time.Millisecond * 20
	probeDial            = time.Second
	logTimeout           = time.Second * 60
	logTick              = time.Millisecond * 50
	statsTimeout         = time.Second * 60
	statsTick            = time.Millisecond * 100
	negativeWindow       = time.Second * 3
	shutdownTimeout      = time.Second * 60
)

type bootCfg struct {
	logLevel slog.Level
	probe    func(ctx context.Context) bool
	extra    []any
}

// Option customizes the container built by Start.
type Option func(*bootCfg)

// WithLogLevel sets the container log level.
func WithLogLevel(l slog.Level) Option {
	return func(b *bootCfg) { b.logLevel = l }
}

// WithPlugin registers an additional plugin.
func WithPlugin(p any) Option {
	return func(b *bootCfg) { b.extra = append(b.extra, p) }
}

// WithTCPProbe makes Start wait until addr accepts a TCP connection.
func WithTCPProbe(addr string) Option {
	return func(b *bootCfg) {
		b.probe = func(ctx context.Context) bool {
			d := net.Dialer{Timeout: probeDial}
			conn, err := d.DialContext(ctx, "tcp", addr)
			if err != nil {
				return false
			}
			_ = conn.Close()
			return true
		}
	}
}

// RR represents a running Endure test container.
type RR struct {
	Logs *mocklogger.ObservedLogs
}

// CountLog returns the number of captured records containing snippet.
func (rr *RR) CountLog(snippet string) int {
	return rr.Logs.FilterMessageSnippet(snippet).Len()
}

// WaitLog waits until at least want records contain snippet.
func (rr *RR) WaitLog(t *testing.T, snippet string, want int) {
	t.Helper()
	rr.WaitLogWithin(t, snippet, want, logTimeout)
}

// WaitLogWithin waits until at least want records contain snippet within timeout.
func (rr *RR) WaitLogWithin(t *testing.T, snippet string, want int, timeout time.Duration) {
	t.Helper()

	require.Eventually(t, func() bool {
		return rr.CountLog(snippet) >= want
	}, timeout, logTick, "expected at least %d records matching %q, saw %d",
		want, snippet, rr.CountLog(snippet))
}

// RequireLogCount waits for want matching records and checks the exact count.
func (rr *RR) RequireLogCount(t *testing.T, snippet string, want int) {
	t.Helper()

	rr.WaitLog(t, snippet, want)
	require.Equal(t, want, rr.CountLog(snippet), "records matching %q", snippet)
}

// NeverLog checks that no record contains snippet during negativeWindow.
func (rr *RR) NeverLog(t *testing.T, snippet string) {
	t.Helper()

	require.Never(t, func() bool {
		return rr.CountLog(snippet) > 0
	}, negativeWindow, logTick, "unexpected record matching %q", snippet)
}

// Start initializes and starts the plugins and waits for the optional TCP probe.
func Start(t *testing.T, cfgPath string, plugins []any, opts ...Option) *RR {
	t.Helper()

	cont, rr, bc := newContainer(t, cfgPath, plugins, opts)
	require.NoError(t, cont.Init())

	if bc.probe != nil {
		require.Eventually(t, func() bool {
			return !bc.probe(t.Context())
		}, probeTimeout, probeTick, "the rpc port is still taken by a previous container")
	}

	ch, err := cont.Serve()
	require.NoError(t, err)

	stopCont := sync.OnceValue(cont.Stop)
	done := make(chan struct{})
	wg := &sync.WaitGroup{}

	wg.Go(func() {
		for {
			select {
			case res := <-ch:
				if res == nil {
					return
				}
				t.Errorf("plugin %s reported an error: %v", res.VertexID, res.Error)
				if errS := stopCont(); errS != nil {
					t.Errorf("container stop: %v", errS)
				}
			case <-done:
				if errS := stopCont(); errS != nil {
					t.Errorf("container stop: %v", errS)
				}
				return
			}
		}
	})

	stop := sync.OnceFunc(func() {
		close(done)
		wg.Wait()
	})
	t.Cleanup(stop)

	if bc.probe != nil {
		require.Eventually(t, func() bool { return bc.probe(t.Context()) }, probeTimeout, probeTick, "rpc listener did not become ready")
	}

	return rr
}

func newContainer(t *testing.T, cfgPath string, plugins []any, opts []Option) (*endure.Endure, *RR, *bootCfg) {
	t.Helper()

	bc := &bootCfg{logLevel: slog.LevelDebug}
	for _, o := range opts {
		o(bc)
	}

	l, obs := mocklogger.SlogTestLogger(bc.logLevel)
	rr := &RR{Logs: obs}

	all := make([]any, 0, 2+len(plugins)+len(bc.extra))
	all = append(all, &config.Plugin{Version: defaultConfigVersion, Path: cfgPath}, l)
	all = append(all, bc.extra...)

	cont := endure.New(bc.logLevel, endure.GracefulShutdownTimeout(shutdownTimeout))
	require.NoError(t, cont.RegisterAll(append(all, plugins...)...))

	return cont, rr, bc
}

// WaitStats waits until the pipeline state satisfies want, then returns that state.
func WaitStats(t *testing.T, address, pipeline string, want func(*jobState.State) bool) *jobState.State {
	t.Helper()

	var state *jobState.State
	if !assert.Eventually(t, func() bool {
		state = StatsFor(t, address, pipeline)
		return want(state)
	}, statsTimeout, statsTick) {
		require.FailNowf(t, "pipeline state timeout", "pipeline never reached expected state, last: %+v", state)
	}

	return state
}
