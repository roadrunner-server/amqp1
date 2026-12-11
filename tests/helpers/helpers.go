package helpers

import (
	"bytes"
	"context"
	"fmt"
	"maps"
	"net"
	"net/http"
	"net/rpc"
	"slices"
	"testing"
	"time"
	"uuid"

	jobsProto "github.com/roadrunner-server/api-go/v6/jobs/v1"
	jobState "github.com/roadrunner-server/api-plugins/v6/jobs"
	goridgeRpc "github.com/roadrunner-server/goridge/v4/pkg/rpc"
	"github.com/stretchr/testify/require"
)

const (
	toxiproxyAddr = "127.0.0.1:8474"
	redialTimeout = time.Second * 120
	redialTick    = time.Second
)

// NewJobsClient connects a Goridge RPC client to the RoadRunner RPC address.
func NewJobsClient(t *testing.T, address string) *rpc.Client {
	t.Helper()

	conn, err := (&net.Dialer{}).DialContext(t.Context(), "tcp", address)
	require.NoError(t, err)

	client := rpc.NewClientWithCodec(goridgeRpc.NewClientCodec(conn))
	t.Cleanup(func() { _ = client.Close() })

	return client
}

// ResumePipes calls jobs.Resume on each pipeline.
func ResumePipes(address string, pipes ...string) func(t *testing.T) {
	return callPipelines(address, "jobs.Resume", "", pipes...)
}

// ResumePipesErr asserts that jobs.Resume returns an error containing errContains.
func ResumePipesErr(address, errContains string, pipes ...string) func(t *testing.T) {
	return callPipelines(address, "jobs.Resume", errContains, pipes...)
}

// PausePipes calls jobs.Pause on each pipeline.
func PausePipes(address string, pipes ...string) func(t *testing.T) {
	return callPipelines(address, "jobs.Pause", "", pipes...)
}

// PausePipesErr asserts that jobs.Pause returns an error containing errContains.
func PausePipesErr(address, errContains string, pipes ...string) func(t *testing.T) {
	return callPipelines(address, "jobs.Pause", errContains, pipes...)
}

func callPipelines(address, method, errContains string, pipes ...string) func(t *testing.T) {
	return func(t *testing.T) {
		client := NewJobsClient(t, address)
		err := client.Call(method,
			&jobsProto.Pipelines{Pipelines: slices.Clone(pipes)},
			&jobsProto.Empty{})

		if errContains != "" {
			require.ErrorContains(t, err, errContains)
			return
		}
		require.NoError(t, err)
	}
}

// DestroyPipes calls jobs.Destroy on each pipeline.
func DestroyPipes(address string, pipes ...string) func(t *testing.T) {
	return func(t *testing.T) {
		client := NewJobsClient(t, address)
		require.NoError(t, client.Call("jobs.Destroy",
			&jobsProto.Pipelines{Pipelines: slices.Clone(pipes)},
			&jobsProto.Pipelines{}))
	}
}

// PushToPipe pushes a job to pipeline with the given autoAck flag.
func PushToPipe(pipeline string, autoAck bool, address string) func(t *testing.T) {
	return func(t *testing.T) {
		client := NewJobsClient(t, address)
		require.NoError(t, client.Call("jobs.Push",
			&jobsProto.PushRequest{Job: dummyJob(pipeline, autoAck, 0)},
			&jobsProto.Empty{}))
	}
}

// PushToPipeDelayed pushes a delayed job to pipeline.
func PushToPipeDelayed(address, pipeline string, delay int64) func(t *testing.T) {
	return func(t *testing.T) {
		client := NewJobsClient(t, address)
		require.NoError(t, client.Call("jobs.Push",
			&jobsProto.PushRequest{Job: dummyJob(pipeline, false, delay)},
			&jobsProto.Empty{}))
	}
}

// PushExpectError requires a push to fail during a broker outage.
func PushExpectError(address, pipeline string) func(t *testing.T) {
	return func(t *testing.T) {
		client := NewJobsClient(t, address)
		require.Error(t, client.Call("jobs.Push",
			&jobsProto.PushRequest{Job: dummyJob(pipeline, false, 0)},
			&jobsProto.Empty{}))
	}
}

// PushEventually retries failed pushes after a broker outage until one succeeds.
func PushEventually(t *testing.T, address, pipeline string) {
	t.Helper()

	require.Eventually(t, func() bool {
		client := NewJobsClient(t, address)

		return client.Call("jobs.Push",
			&jobsProto.PushRequest{Job: dummyJob(pipeline, false, 0)},
			&jobsProto.Empty{}) == nil
	}, redialTimeout, redialTick, "the driver never recovered after the outage")
}

func dummyJob(pipeline string, autoAck bool, delay int64) *jobsProto.Job {
	return &jobsProto.Job{
		Job:     "some/php/namespace",
		Id:      uuid.New().String(),
		Payload: []byte(`{"hello":"world"}`),
		Headers: map[string]*jobsProto.HeaderValue{"test": {Value: []string{"test2"}}},
		Options: &jobsProto.Options{
			AutoAck:  autoAck,
			Priority: 1,
			Pipeline: pipeline,
			Delay:    delay,
		},
	}
}

// DeclarePipe declares a dynamic AMQP 1.0 pipeline.
func DeclarePipe(address, connection, name string, opts map[string]string) func(t *testing.T) {
	return func(t *testing.T) {
		pipeline := map[string]string{
			"driver":     "amqp1",
			"connection": connection,
			"name":       name,
			"address":    name,
			"prefetch":   "100",
			"priority":   "3",
		}
		maps.Copy(pipeline, opts)

		require.NoError(t, NewJobsClient(t, address).Call("jobs.Declare",
			&jobsProto.DeclareRequest{Pipeline: pipeline},
			&jobsProto.Empty{}))
	}
}

// StatsFor returns the state of the named pipeline.
func StatsFor(t *testing.T, address, pipeline string) *jobState.State {
	t.Helper()

	resp := &jobsProto.Stats{}
	require.NoError(t, NewJobsClient(t, address).Call("jobs.Stat", &jobsProto.Empty{}, resp))

	for _, st := range resp.GetStats() {
		if st.GetPipeline() != pipeline {
			continue
		}

		return &jobState.State{
			Queue:    st.GetQueue(),
			Pipeline: st.GetPipeline(),
			Driver:   st.GetDriver(),
			Active:   st.GetActive(),
			Delayed:  st.GetDelayed(),
			Reserved: st.GetReserved(),
			Ready:    st.GetReady(),
			Priority: st.GetPriority(),
		}
	}

	require.FailNowf(t, "pipeline not reported", "no stats for %q", pipeline)
	return nil
}

// Reset restarts the jobs plugin workers through the resetter RPC.
func Reset(t *testing.T, address string) {
	t.Helper()

	client := NewJobsClient(t, address)
	var done bool
	require.NoError(t, client.Call("resetter.Reset", "jobs", &done))
	require.True(t, done)
}

// CreateProxy creates a Toxiproxy TCP proxy for broker outage tests.
func CreateProxy(t *testing.T, name, listen, upstream string) {
	t.Helper()

	deleteProxy(t, name)

	body := fmt.Appendf(nil, `{"name":%q,"listen":%q,"upstream":%q,"enabled":true}`, name, listen, upstream)
	post(t, "http://"+toxiproxyAddr+"/proxies", body, http.StatusCreated)
	t.Cleanup(func() { deleteProxy(t, name) })
}

// SetProxyEnabled enables or disables the named Toxiproxy proxy.
func SetProxyEnabled(t *testing.T, name string, enabled bool) {
	t.Helper()

	post(t, "http://"+toxiproxyAddr+"/proxies/"+name, fmt.Appendf(nil, `{"enabled":%t}`, enabled), http.StatusOK)
}

func deleteProxy(t *testing.T, name string) {
	t.Helper()

	req, err := http.NewRequestWithContext(context.Background(), http.MethodDelete, "http://"+toxiproxyAddr+"/proxies/"+name, nil)
	require.NoError(t, err)

	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()

	require.Contains(t, []int{http.StatusNoContent, http.StatusNotFound}, resp.StatusCode)
}

func post(t *testing.T, addr string, body []byte, wantStatus int) {
	t.Helper()

	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, addr, bytes.NewReader(body))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/json")

	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()

	require.Equal(t, wantStatus, resp.StatusCode, "POST %s", addr)
}
