package tests

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"io"
	"net/http"
	"net/url"
	"testing"
	"time"

	"tests/helpers"

	"github.com/Azure/go-amqp"
	jobsProto "github.com/roadrunner-server/api-go/v6/jobs/v1"
	"github.com/stretchr/testify/require"
)

const (
	rabbitMgmtAddr    = "http://127.0.0.1:15672"
	rabbitTLSMgmtAddr = "http://127.0.0.1:15673"
	rabbitRPC         = "127.0.0.1:6012"
	rabbitTLSRPC      = "127.0.0.1:6112"
)

func doRabbitAPI(t *testing.T, method, baseURL, path string, body any) {
	t.Helper()

	raw, err := json.Marshal(body)
	require.NoError(t, err)

	req, err := http.NewRequestWithContext(t.Context(), method, baseURL+path, bytes.NewReader(raw))
	require.NoError(t, err)
	req.SetBasicAuth("guest", "guest")
	req.Header.Set("Content-Type", "application/json")

	resp, err := (&http.Client{Timeout: 10 * time.Second}).Do(req)
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()

	respBody, _ := io.ReadAll(resp.Body)
	require.Contains(t, []int{http.StatusCreated, http.StatusNoContent}, resp.StatusCode, "%s %s: %s", method, path, string(respBody))
}

func declareRabbitQueue(t *testing.T, baseURL, queue string, args map[string]any) {
	t.Helper()
	doRabbitAPI(t, http.MethodPut, baseURL, "/api/queues/%2F/"+url.PathEscape(queue), map[string]any{
		"durable":     true,
		"auto_delete": false,
		"arguments":   args,
	})
}

func declareRabbitExchange(t *testing.T, baseURL, exchange, typ string) {
	t.Helper()
	doRabbitAPI(t, http.MethodPut, baseURL, "/api/exchanges/%2F/"+url.PathEscape(exchange), map[string]any{
		"type":        typ,
		"durable":     true,
		"auto_delete": false,
	})
}

func bindRabbitQueue(t *testing.T, baseURL, exchange, queue, routingKey string) {
	t.Helper()
	doRabbitAPI(t, http.MethodPost, baseURL, "/api/bindings/%2F/e/"+url.PathEscape(exchange)+"/q/"+url.PathEscape(queue), map[string]any{
		"routing_key": routingKey,
	})
}

func TestRabbitMQAddressFormatV2AndQuorumDelay(t *testing.T) {
	declareRabbitQueue(t, rabbitMgmtAddr, "rr-amqp1-direct", map[string]any{"x-queue-type": "quorum"})
	declareRabbitExchange(t, rabbitMgmtAddr, "rr-amqp1-ex", "direct")
	declareRabbitQueue(t, rabbitMgmtAddr, "rr-amqp1-bound", map[string]any{"x-queue-type": "quorum"})
	bindRabbitQueue(t, rabbitMgmtAddr, "rr-amqp1-ex", "rr-amqp1-bound", "route")
	declareRabbitQueue(t, rabbitMgmtAddr, "rr-amqp1-quorum", map[string]any{"x-queue-type": "quorum"})

	rr := boot(t, "configs/.rr-amqp1-rabbitmq.yaml", rabbitRPC)
	rr.RequireLogCount(t, "pipeline was started", 3)

	helpers.PushToPipe("rmq-direct", false, rabbitRPC)(t)
	helpers.PushToPipe("rmq-exchange", false, rabbitRPC)(t)

	start := time.Now()
	helpers.PushToPipeDelayed(rabbitRPC, "rmq-quorum-delay", 2)(t)

	rr.WaitLog(t, "job was processed successfully", 3)
	require.GreaterOrEqual(t, time.Since(start), 1500*time.Millisecond)

	helpers.DestroyPipes(rabbitRPC, "rmq-direct", "rmq-exchange", "rmq-quorum-delay")(t)
	rr.RequireLogCount(t, "pipeline was stopped", 3)
}

func TestRabbitMQNackRequeueAndDLX(t *testing.T) {
	declareRabbitExchange(t, rabbitMgmtAddr, "rr-amqp1-dlx", "fanout")
	declareRabbitQueue(t, rabbitMgmtAddr, "rr-amqp1-dlq", map[string]any{"x-queue-type": "quorum"})
	bindRabbitQueue(t, rabbitMgmtAddr, "rr-amqp1-dlx", "rr-amqp1-dlq", "")
	declareRabbitQueue(t, rabbitMgmtAddr, "rr-amqp1-nack", map[string]any{
		"x-queue-type":           "quorum",
		"x-dead-letter-exchange": "rr-amqp1-dlx",
	})

	rr := boot(t, "configs/.rr-amqp1-rabbitmq-nack.yaml", rabbitRPC)
	rr.RequireLogCount(t, "pipeline was started", 1)

	client := helpers.NewJobsClient(t, rabbitRPC)
	require.NoError(t, client.Call("jobs.Push", &jobsProto.PushRequest{Job: &jobsProto.Job{
		Job:     "rmq.nack.requeue",
		Id:      "rmq-nack-requeue-1",
		Payload: []byte(`{"nack":"requeue"}`),
		Headers: map[string]*jobsProto.HeaderValue{"mode": {Value: []string{"requeue"}}},
		Options: &jobsProto.Options{Pipeline: "rmq-nack", Priority: 1},
	}}, &jobsProto.Empty{}))

	rr.WaitLog(t, "job was processed successfully", 1)
	rr.RequireLogCount(t, "job processing was started", 2)

	require.NoError(t, client.Call("jobs.Push", &jobsProto.PushRequest{Job: &jobsProto.Job{
		Job:     "rmq.nack.drop",
		Id:      "rmq-nack-drop-1",
		Payload: []byte(`{"nack":"drop"}`),
		Headers: map[string]*jobsProto.HeaderValue{"mode": {Value: []string{"drop"}}},
		Options: &jobsProto.Options{Pipeline: "rmq-nack", Priority: 1},
	}}, &jobsProto.Empty{}))

	// Rejected message must land on the dead-letter queue.
	conn, err := amqp.Dial(t.Context(), "amqp://guest:guest@127.0.0.1:5673", &amqp.ConnOptions{HostName: "vhost:/"})
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })

	sess, err := conn.NewSession(t.Context(), nil)
	require.NoError(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = sess.Close(ctx)
	})

	rcv, err := sess.NewReceiver(t.Context(), "/queues/rr-amqp1-dlq", nil)
	require.NoError(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = rcv.Close(ctx)
	})

	dlqCtx, dlqCancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer dlqCancel()
	dlqMsg, err := rcv.Receive(dlqCtx, nil)
	require.NoError(t, err)
	require.Equal(t, "rmq-nack-drop-1", dlqMsg.ApplicationProperties["rr_id"])
	require.NoError(t, rcv.AcceptMessage(t.Context(), dlqMsg))

	helpers.DestroyPipes(rabbitRPC, "rmq-nack")(t)
}

func TestRabbitMQTLS(t *testing.T) {
	declareRabbitQueue(t, rabbitTLSMgmtAddr, "rr-amqp1-tls", map[string]any{"x-queue-type": "quorum"})

	rr := boot(t, "configs/.rr-amqp1-rabbitmq-tls.yaml", rabbitTLSRPC)
	rr.RequireLogCount(t, "pipeline was started", 1)

	pushAndDrain(t, rr, rabbitTLSRPC, "rmq-tls")
}
