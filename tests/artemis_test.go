package tests

import (
	"context"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"testing"
	"time"

	"tests/helpers"

	"github.com/Azure/go-amqp"
	amqp1Plugin "github.com/roadrunner-server/amqp1/v6"
	jobsProto "github.com/roadrunner-server/api-go/v6/jobs/v1"
	apiJobs "github.com/roadrunner-server/api-plugins/v6/jobs"
	"github.com/roadrunner-server/informer/v6"
	"github.com/roadrunner-server/jobs/v6"
	"github.com/roadrunner-server/resetter/v6"
	rpcPlugin "github.com/roadrunner-server/rpc/v6"
	"github.com/roadrunner-server/server/v6"
	"github.com/stretchr/testify/require"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

const (
	artemisBrokerAddr = "amqp://127.0.0.1:5672"
	artemisRPC        = "127.0.0.1:6011"
	pqRPC             = "127.0.0.1:6611"
	otelRPC           = "127.0.0.1:6110"
)

func jobsPlugins() []any {
	return []any{
		&server.Plugin{},
		&rpcPlugin.Plugin{},
		&jobs.Plugin{},
		&resetter.Plugin{},
		&informer.Plugin{},
		&amqp1Plugin.Plugin{},
	}
}

func boot(t *testing.T, cfgPath, addr string, opts ...helpers.Option) *helpers.RR {
	t.Helper()
	return helpers.Start(t, cfgPath, jobsPlugins(),
		append([]helpers.Option{
			helpers.WithTCPProbe(addr),
		}, opts...)...)
}

func pushAndDrain(t *testing.T, rr *helpers.RR, addr string, pipes ...string) {
	t.Helper()

	for _, p := range pipes {
		helpers.PushToPipe(p, false, addr)(t)
	}

	rr.WaitLog(t, "job was processed successfully", len(pipes))
	helpers.DestroyPipes(addr, pipes...)(t)

	rr.RequireLogCount(t, "job was pushed successfully", len(pipes))
	rr.RequireLogCount(t, "job was processed successfully", len(pipes))
	rr.RequireLogCount(t, "pipeline was stopped", len(pipes))
	rr.RequireLogCount(t, "receiver closed, leaving the AMQP 1.0 listener", len(pipes))
}

func publishAMQP1(t *testing.T, target string, msg *amqp.Message) {
	t.Helper()

	conn, err := amqp.Dial(t.Context(), artemisBrokerAddr, &amqp.ConnOptions{
		SASLType: amqp.SASLTypePlain("artemis", "artemis"),
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })

	sess, err := conn.NewSession(t.Context(), nil)
	require.NoError(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = sess.Close(ctx)
	})

	sender, err := sess.NewSender(t.Context(), target, &amqp.SenderOptions{
		TargetCapabilities: []string{"queue"},
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = sender.Close(ctx)
	})

	require.NoError(t, sender.Send(t.Context(), msg, nil))
}

func TestArtemisBootsAndDrain(t *testing.T) {
	rr := boot(t, "configs/.rr-amqp1-artemis.yaml", artemisRPC)
	rr.RequireLogCount(t, "pipeline was started", 2)
	pushAndDrain(t, rr, artemisRPC, "test-1", "test-2")
}

func TestArtemisReset(t *testing.T) {
	rr := boot(t, "configs/.rr-amqp1-artemis.yaml", artemisRPC)

	helpers.PushToPipe("test-1", false, artemisRPC)(t)
	helpers.PushToPipe("test-2", false, artemisRPC)(t)
	rr.WaitLog(t, "job was processed successfully", 2)

	helpers.Reset(t, artemisRPC)

	helpers.PushToPipe("test-1", false, artemisRPC)(t)
	helpers.PushToPipe("test-2", false, artemisRPC)(t)
	rr.WaitLog(t, "job was processed successfully", 4)

	helpers.DestroyPipes(artemisRPC, "test-1", "test-2")(t)
	rr.RequireLogCount(t, "job was pushed successfully", 4)
	rr.RequireLogCount(t, "job was processed successfully", 4)
}

func TestArtemisPriorityQueueBacklog(t *testing.T) {
	const rounds = 20

	rr := boot(t, "configs/.rr-amqp1-artemis-pq.yaml", pqRPC)

	for range rounds {
		helpers.PushToPipe("test-1-pq", false, pqRPC)(t)
		helpers.PushToPipe("test-2-pq", false, pqRPC)(t)
	}

	rr.RequireLogCount(t, "job was pushed successfully", 2*rounds)
	rr.WaitLog(t, "job processing was started", 2)

	helpers.DestroyPipes(pqRPC, "test-1-pq", "test-2-pq")(t)
	rr.RequireLogCount(t, "pipeline was started", 2)
	rr.RequireLogCount(t, "pipeline was stopped", 2)
}

func TestArtemisTwentyPipelines(t *testing.T) {
	const count = 20

	rr := boot(t, "configs/.rr-amqp1-artemis-parallel.yaml", artemisRPC)
	rr.RequireLogCount(t, "pipeline was started", count)

	names := make([]string, 0, count)
	for i := 1; i <= count; i++ {
		names = append(names, fmt.Sprintf("test-%d", i))
	}

	for _, name := range names {
		helpers.PushToPipe(name, false, artemisRPC)(t)
	}

	rr.WaitLog(t, "job was processed successfully", count)
	helpers.DestroyPipes(artemisRPC, names...)(t)

	rr.RequireLogCount(t, "job was pushed successfully", count)
	rr.RequireLogCount(t, "pipeline was stopped", count)
}

func TestArtemisDelayedDelivery(t *testing.T) {
	rr := boot(t, "configs/.rr-amqp1-artemis-delay.yaml", artemisRPC)
	rr.RequireLogCount(t, "pipeline was started", 2)

	start := time.Now()
	helpers.PushToPipeDelayed(artemisRPC, "delay-time", 2)(t)
	helpers.PushToPipeDelayed(artemisRPC, "delay-rel", 2)(t)

	rr.WaitLog(t, "job was processed successfully", 2)
	require.GreaterOrEqual(t, time.Since(start), 1500*time.Millisecond)

	helpers.DestroyPipes(artemisRPC, "delay-time", "delay-rel")(t)
}

func TestArtemisDeclarePauseResumeAndStats(t *testing.T) {
	rr := boot(t, "configs/.rr-amqp1-artemis-declare.yaml", artemisRPC)

	helpers.DeclarePipe(artemisRPC, "artemis", "test-dyn", nil)(t)
	helpers.ResumePipes(artemisRPC, "test-dyn")(t)
	rr.WaitLog(t, "pipeline was resumed", 1)

	helpers.ResumePipesErr(artemisRPC, "already in the active state", "test-dyn")(t)

	helpers.PushToPipe("test-dyn", false, artemisRPC)(t)
	rr.WaitLog(t, "job was processed successfully", 1)

	helpers.PausePipes(artemisRPC, "test-dyn")(t)
	rr.WaitLog(t, "pipeline was paused", 1)
	helpers.PausePipesErr(artemisRPC, "no active listeners", "test-dyn")(t)

	helpers.PushToPipe("test-dyn", false, artemisRPC)(t)
	helpers.PushToPipeDelayed(artemisRPC, "test-dyn", 3)(t)

	paused := helpers.WaitStats(t, artemisRPC, "test-dyn", func(s *apiJobs.State) bool {
		return s.Delayed == 1 && !s.Ready
	})
	require.Equal(t, "amqp1", paused.Driver)
	require.Equal(t, "test-dyn", paused.Queue)

	helpers.ResumePipes(artemisRPC, "test-dyn")(t)

	drained := helpers.WaitStats(t, artemisRPC, "test-dyn", func(s *apiJobs.State) bool {
		return s.Delayed == 0 && s.Active == 0 && s.Ready
	})
	require.True(t, drained.Ready)

	rr.WaitLog(t, "job was processed successfully", 3)
	helpers.DestroyPipes(artemisRPC, "test-dyn")(t)
	rr.RequireLogCount(t, "pipeline was stopped", 1)
}

func TestArtemisRequeueRetriesUntilAck(t *testing.T) {
	rr := boot(t, "configs/.rr-amqp1-artemis-err.yaml", artemisRPC)

	helpers.DeclarePipe(artemisRPC, "artemis", "test-retry", nil)(t)
	helpers.ResumePipes(artemisRPC, "test-retry")(t)
	helpers.PushToPipe("test-retry", false, artemisRPC)(t)

	rr.WaitLog(t, "job was processed successfully", 1)
	helpers.PausePipes(artemisRPC, "test-retry")(t)
	helpers.DestroyPipes(artemisRPC, "test-retry")(t)

	rr.RequireLogCount(t, "job processing was started", 4)
	rr.RequireLogCount(t, "job was re-queued", 3)
	rr.RequireLogCount(t, "job was pushed successfully", 1)
	rr.RequireLogCount(t, "job was processed successfully", 1)
}

func TestArtemisNackAndReject(t *testing.T) {
	rr := boot(t, "configs/.rr-amqp1-artemis-nack.yaml", artemisRPC)
	rr.RequireLogCount(t, "pipeline was started", 1)

	client := helpers.NewJobsClient(t, artemisRPC)
	// First delivery triggers NACK with redelivery=true (ModifyMessage), second delivery acks.
	require.NoError(t, client.Call("jobs.Push", &jobsProto.PushRequest{Job: &jobsProto.Job{
		Job:     "nack.requeue",
		Id:      "artemis-nack-requeue-1",
		Payload: []byte(`{"nack":"requeue"}`),
		Headers: map[string]*jobsProto.HeaderValue{"mode": {Value: []string{"requeue"}}},
		Options: &jobsProto.Options{Pipeline: "test-nack", Priority: 1},
	}}, &jobsProto.Empty{}))

	rr.WaitLog(t, "job was processed successfully", 1)
	rr.RequireLogCount(t, "job processing was started", 2)

	// Rejects with redelivery=false (RejectMessage) and never redelivers.
	require.NoError(t, client.Call("jobs.Push", &jobsProto.PushRequest{Job: &jobsProto.Job{
		Job:     "nack.drop",
		Id:      "artemis-nack-drop-1",
		Payload: []byte(`{"nack":"drop"}`),
		Headers: map[string]*jobsProto.HeaderValue{"mode": {Value: []string{"drop"}}},
		Options: &jobsProto.Options{Pipeline: "test-nack", Priority: 1},
	}}, &jobsProto.Empty{}))

	rr.WaitLog(t, "job processing was started", 3)
	rr.NeverLog(t, "response handler error")
	rr.RequireLogCount(t, "job was processed successfully", 1)

	helpers.DestroyPipes(artemisRPC, "test-nack")(t)
}

func TestArtemisAnonymousSender(t *testing.T) {
	rr := boot(t, "configs/.rr-amqp1-artemis-anon.yaml", artemisRPC)
	rr.RequireLogCount(t, "pipeline was started", 2)

	client := helpers.NewJobsClient(t, artemisRPC)
	for i, target := range []string{"rr-anon-1", "rr-anon-2"} {
		require.NoError(t, client.Call("jobs.Push", &jobsProto.PushRequest{Job: &jobsProto.Job{
			Job:     "anon.route",
			Id:      fmt.Sprintf("anon-%d", i+1),
			Payload: []byte(`{"target":"` + target + `"}`),
			Headers: map[string]*jobsProto.HeaderValue{"x-to": {Value: []string{target}}},
			Options: &jobsProto.Options{Pipeline: "anon-pub", Priority: 1},
		}}, &jobsProto.Empty{}))
	}

	rr.WaitLog(t, "job was processed successfully", 2)
	helpers.DestroyPipes(artemisRPC, "anon-pub", "anon-target-1", "anon-target-2")(t)
}

func TestArtemisSelectorFilter(t *testing.T) {
	rr := boot(t, "configs/.rr-amqp1-artemis-selector.yaml", artemisRPC)
	rr.RequireLogCount(t, "pipeline was started", 1)

	red := amqp.NewMessage([]byte(`{"color":"red"}`))
	red.ApplicationProperties = map[string]any{
		apiJobs.RRID: "sel-red",
		"color":      "red",
	}
	publishAMQP1(t, "rr-selector-q", red)

	blue := amqp.NewMessage([]byte(`{"color":"blue"}`))
	blue.ApplicationProperties = map[string]any{
		apiJobs.RRID: "sel-blue",
		"color":      "blue",
	}
	publishAMQP1(t, "rr-selector-q", blue)

	rr.WaitLog(t, "job was processed successfully", 1)
	rr.NeverLog(t, "response handler error")
	require.Equal(t, 1, rr.Logs.FilterMessage("job was processed successfully").FilterAttr("ID", "sel-blue").Len())
	require.Zero(t, rr.Logs.FilterMessage("job processing was started").FilterAttr("ID", "sel-red").Len())

	helpers.DestroyPipes(artemisRPC, "sel-sub")(t)
}

func TestArtemisRawAndJMSTextMessage(t *testing.T) {
	rr := boot(t, "configs/.rr-amqp1-artemis-raw.yaml", artemisRPC)
	rr.WaitLog(t, "pipeline was started", 1)

	m1 := amqp.NewMessage([]byte("raw-binary"))
	m1.ApplicationProperties = map[string]any{"foo": 2.3}
	publishAMQP1(t, "rr-raw", m1)

	m2 := amqp.NewMessage([]byte("broken-props"))
	m2.ApplicationProperties = map[string]any{
		apiJobs.RRHeaders:  []byte(`{"broken"`),
		apiJobs.RRDelay:    "bad-delay",
		apiJobs.RRPriority: true,
	}
	publishAMQP1(t, "rr-raw", m2)

	m3 := &amqp.Message{
		Properties: &amqp.MessageProperties{MessageID: "jms-text-id"},
		Value:      "jms-text-payload",
	}
	publishAMQP1(t, "rr-raw", m3)

	rr.WaitLog(t, "job was processed successfully", 3)
	helpers.DestroyPipes(artemisRPC, "test-raw")(t)

	rr.RequireLogCount(t, "job processing was started", 3)
	rr.RequireLogCount(t, "missing header rr_job, using the standard one", 3)
	rr.RequireLogCount(t, "failed to unmarshal headers (should be JSON), continuing execution", 1)
	rr.RequireLogCount(t, "unknown delay type", 1)
	rr.RequireLogCount(t, "unknown priority type", 1)
}

func TestArtemisBadResponse(t *testing.T) {
	rr := boot(t, "configs/.rr-amqp1-artemis-br.yaml", artemisRPC)

	helpers.PushToPipe("test-1", false, artemisRPC)(t)
	helpers.PushToPipe("test-2", false, artemisRPC)(t)
	rr.WaitLog(t, "response handler error", 2)

	helpers.DestroyPipes(artemisRPC, "test-1", "test-2")(t)
	rr.RequireLogCount(t, "response handler error", 2)
	rr.RequireLogCount(t, "pipeline was stopped", 2)
}

func TestArtemisNoGlobalSection(t *testing.T) {
	boot(t, "configs/.rr-amqp1-no-global.yaml", artemisRPC, helpers.WithLogLevel(slog.LevelError))

	client := helpers.NewJobsClient(t, artemisRPC)
	var list jobsProto.Pipelines
	require.NoError(t, client.Call("jobs.List", &jobsProto.Empty{}, &list))
	require.Empty(t, list.GetPipelines())

	err := client.Call("jobs.Declare", &jobsProto.DeclareRequest{
		Pipeline: map[string]string{
			"driver":     "amqp1",
			"connection": "artemis",
			"name":       "missing-driver",
			"address":    "missing-driver",
		},
	}, &jobsProto.Empty{})
	require.ErrorContains(t, err, "no constructor registered for driver: amqp1")
}

func TestArtemisOTELSpans(t *testing.T) {
	tracer := newInMemoryTracer(t)
	rr := boot(t, "configs/.rr-amqp1-artemis-otel.yaml", otelRPC, helpers.WithPlugin(tracer))

	helpers.PushToPipe("test-1", false, otelRPC)(t)
	rr.WaitLog(t, "job was processed successfully", 1)

	helpers.DestroyPipes(otelRPC, "test-1")(t)
	rr.RequireLogCount(t, "pipeline was stopped", 1)

	names := make(map[string]struct{})
	for _, s := range tracer.exp.GetSpans() {
		names[s.Name] = struct{}{}
	}

	got := slices.Sorted(maps.Keys(names))

	for _, want := range []string{
		"destroy_pipeline",
		"jobs_listener",
		"amqp1_listener",
		"amqp1_push",
		"amqp1_run",
		"amqp1_stop",
		"push",
	} {
		require.Contains(t, got, want, "collected spans: %v", got)
	}
}

type inMemoryTracer struct {
	tp  *sdktrace.TracerProvider
	exp *tracetest.InMemoryExporter
}

func newInMemoryTracer(t *testing.T) *inMemoryTracer {
	t.Helper()

	exp := tracetest.NewInMemoryExporter()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exp))
	t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })

	return &inMemoryTracer{tp: tp, exp: exp}
}

func (*inMemoryTracer) Init() error                        { return nil }
func (*inMemoryTracer) Name() string                       { return "inMemoryTracer" }
func (m *inMemoryTracer) Tracer() *sdktrace.TracerProvider { return m.tp }
