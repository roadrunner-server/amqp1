package tests

import (
	"net/http"
	"testing"
	"time"

	"tests/helpers"

	"github.com/Azure/go-amqp"
	jobsProto "github.com/roadrunner-server/api-go/v6/jobs/v1"
	apiJobs "github.com/roadrunner-server/api-plugins/v6/jobs"
	"github.com/roadrunner-server/jobs/v6"
	"github.com/stretchr/testify/require"
)

const (
	durabilityAddr = "127.0.0.1:6013"
	proxyName      = "redial"
	proxyListen    = "0.0.0.0:23679"
	proxyUpstream  = "artemis:5672"
)

// TestRedialAfterOutage checks broker recovery, status probes, and isolation from healthy connections.
func TestRedialAfterOutage(t *testing.T) {
	helpers.CreateProxy(t, proxyName, proxyListen, proxyUpstream)

	jobsPlugin := &jobs.Plugin{}
	base := jobsPlugins()
	for i, p := range base {
		if _, ok := p.(*jobs.Plugin); ok {
			base[i] = jobsPlugin
		}
	}

	rr := helpers.Start(t, "configs/.rr-amqp1-durability.yaml", base,
		helpers.WithTCPProbe(durabilityAddr),
	)

	rr.WaitLog(t, "pipeline was started", 2)

	st, err := jobsPlugin.Status()
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, st.Code)

	helpers.SetProxyEnabled(t, proxyName, false)

	helpers.PushExpectError(durabilityAddr, "test-1")(t)

	require.Eventually(t, func() bool {
		stDown, stErr := jobsPlugin.Status()
		return stErr != nil && stDown != nil && stDown.Code == http.StatusServiceUnavailable
	}, 15*time.Second, 100*time.Millisecond)

	client := helpers.NewJobsClient(t, durabilityAddr)
	require.NoError(t, client.Call("jobs.Push", &jobsProto.PushRequest{Job: &jobsProto.Job{
		Job:     "redial.healthy",
		Id:      "redial-healthy-broker",
		Payload: []byte("during outage"),
		Options: &jobsProto.Options{Pipeline: "test-2"},
	}}, &jobsProto.Empty{}))
	require.Eventually(t, func() bool {
		return rr.Logs.FilterMessage("job was processed successfully").FilterAttr("ID", "redial-healthy-broker").Len() == 1
	}, time.Minute, 50*time.Millisecond)

	helpers.SetProxyEnabled(t, proxyName, true)
	rr.WaitLog(t, "connection was successfully restored", 1)

	require.Eventually(t, func() bool {
		stUp, stErr := jobsPlugin.Status()
		return stErr == nil && stUp != nil && stUp.Code == http.StatusOK
	}, 15*time.Second, 100*time.Millisecond)

	helpers.PushEventually(t, durabilityAddr, "test-1")

	msg := amqp.NewMessage([]byte("after redial"))
	msg.ApplicationProperties = map[string]any{apiJobs.RRID: "redial-original-broker"}
	publishAMQP1(t, "rr-durability-1", msg)

	require.Eventually(t, func() bool {
		return rr.Logs.FilterMessage("job was processed successfully").FilterAttr("ID", "redial-original-broker").Len() == 1
	}, time.Minute, 50*time.Millisecond)

	helpers.DestroyPipes(durabilityAddr, "test-1", "test-2")(t)
	rr.RequireLogCount(t, "pipeline was stopped", 2)
}

// TestRedialPublishOnly checks recovery for a pipeline with no receiver link.
func TestRedialPublishOnly(t *testing.T) {
	helpers.CreateProxy(t, proxyName, proxyListen, proxyUpstream)

	rr := helpers.Start(t, "configs/.rr-amqp1-durability-no-receiver.yaml", jobsPlugins(),
		helpers.WithTCPProbe(durabilityAddr),
	)

	state := helpers.StatsFor(t, durabilityAddr, "push_pipeline")
	require.Equal(t, "amqp1", state.Driver)
	require.Equal(t, "rr-durability-push-only", state.Queue)
	require.False(t, state.Ready)

	helpers.PushToPipe("push_pipeline", false, durabilityAddr)(t)
	rr.WaitLog(t, "job was pushed successfully", 1)

	helpers.ResumePipesErr(durabilityAddr, "empty receiver address", "push_pipeline")(t)
	helpers.PausePipesErr(durabilityAddr, "empty receiver address", "push_pipeline")(t)

	helpers.SetProxyEnabled(t, proxyName, false)
	helpers.SetProxyEnabled(t, proxyName, true)

	rr.WaitLog(t, "connection was successfully restored", 1)
	helpers.PushEventually(t, durabilityAddr, "push_pipeline")

	helpers.DestroyPipes(durabilityAddr, "push_pipeline")(t)
	rr.RequireLogCount(t, "pipeline was stopped", 1)
}
