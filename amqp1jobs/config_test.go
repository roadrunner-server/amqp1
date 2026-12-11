package amqp1jobs

import (
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Azure/go-amqp"
	"github.com/roadrunner-server/errors"
	"github.com/stretchr/testify/require"
)

type mapConfigurer struct {
	sections map[string]any
}

func (m *mapConfigurer) Has(name string) bool {
	_, ok := m.sections[name]
	return ok
}

func (m *mapConfigurer) UnmarshalKey(name string, out any) error {
	val, ok := m.sections[name]
	if !ok {
		return errors.Errorf("missing key %s", name)
	}

	switch dst := out.(type) {
	case *connectionConfig:
		src := val.(connectionConfig)
		*dst = src
	case *config:
		src := val.(config)
		*dst = src
	default:
		return errors.Errorf("unexpected target type %T", out)
	}
	return nil
}

type mapPipeline map[string]any

func (p mapPipeline) With(name string, value any) { p[name] = value }
func (p mapPipeline) Name() string {
	v, _ := p["name"].(string)
	return v
}
func (p mapPipeline) Driver() string       { return pluginName }
func (p mapPipeline) Has(name string) bool { _, ok := p[name]; return ok }
func (p mapPipeline) String(name, d string) string {
	v, ok := p[name].(string)
	if !ok || v == "" {
		return d
	}
	return v
}
func (p mapPipeline) Int(name string, d int) int {
	if v, ok := p[name].(int); ok {
		return v
	}
	return d
}
func (p mapPipeline) Bool(name string, d bool) bool {
	if v, ok := p[name].(string); ok {
		return v == "true"
	}
	return d
}
func (p mapPipeline) Map(string, map[string]string) error { return nil }
func (p mapPipeline) Priority() int64 {
	if v, ok := p["priority"].(int64); ok {
		return v
	}
	return defaultPriority
}
func (p mapPipeline) Get(key string) any { return p[key] }

func TestLoadConnectionValidation(t *testing.T) {
	certDir := t.TempDir()
	realKey := filepath.Join(certDir, "key.pem")
	realCert := filepath.Join(certDir, "cert.pem")
	realCA := filepath.Join(certDir, "ca.pem")
	for _, path := range []string{realKey, realCert, realCA} {
		require.NoError(t, os.WriteFile(path, []byte("pem"), 0o600))
	}

	tests := []struct {
		name        string
		connection  string
		sections    map[string]any
		wantErrPart string
		wantTLS     bool
		wantIdle    time.Duration
	}{
		{
			name:        "missing connection name",
			connection:  "",
			sections:    map[string]any{},
			wantErrPart: "connection is required",
		},
		{
			name:        "unknown connection key",
			connection:  "missing",
			sections:    map[string]any{},
			wantErrPart: `unknown AMQP 1.0 connection "missing"`,
		},
		{
			name:       "missing addr",
			connection: "main",
			sections: map[string]any{
				"amqp1.main": connectionConfig{},
			},
			wantErrPart: "addr is required",
		},
		{
			name:       "unsupported scheme",
			connection: "main",
			sections: map[string]any{
				"amqp1.main": connectionConfig{Addr: "http://localhost:5672"},
			},
			wantErrPart: "unsupported addr scheme",
		},
		{
			name:       "missing host",
			connection: "main",
			sections: map[string]any{
				"amqp1.main": connectionConfig{Addr: "amqp://:5672"},
			},
			wantErrPart: "addr host is required",
		},
		{
			name:       "negative idle timeout",
			connection: "main",
			sections: map[string]any{
				"amqp1.main": connectionConfig{Addr: "amqp://localhost:5672", IdleTimeout: -time.Second},
			},
			wantErrPart: "idle_timeout must not be negative",
		},
		{
			name:       "frame size below 512",
			connection: "main",
			sections: map[string]any{
				"amqp1.main": connectionConfig{Addr: "amqp://localhost:5672", MaxFrameSize: 256},
			},
			wantErrPart: "max_frame_size must be at least 512",
		},
		{
			name:       "userinfo and sasl conflict",
			connection: "main",
			sections: map[string]any{
				"amqp1.main": connectionConfig{
					Addr: "amqp://alice@localhost:5672",
					SASL: &SASL{Mechanism: saslAnonymous},
				},
			},
			wantErrPart: "cannot both be set",
		},
		{
			name:       "plain sasl missing username",
			connection: "main",
			sections: map[string]any{
				"amqp1.main": connectionConfig{
					Addr: "amqp://localhost:5672",
					SASL: &SASL{Mechanism: saslPlain, Password: "secret"},
				},
			},
			wantErrPart: "sasl plain mechanism requires username",
		},
		{
			name:       "xoauth2 sasl missing token",
			connection: "main",
			sections: map[string]any{
				"amqp1.main": connectionConfig{
					Addr: "amqp://localhost:5672",
					SASL: &SASL{Mechanism: saslXOAUTH2, Username: "alice"},
				},
			},
			wantErrPart: "sasl xoauth2 mechanism requires username and token",
		},
		{
			name:       "invalid sasl mechanism",
			connection: "main",
			sections: map[string]any{
				"amqp1.main": connectionConfig{
					Addr: "amqp://localhost:5672",
					SASL: &SASL{Mechanism: "scram"},
				},
			},
			wantErrPart: "invalid sasl mechanism",
		},
		{
			name:       "tls requires amqps or amqp+ssl",
			connection: "main",
			sections: map[string]any{
				"amqp1.main": connectionConfig{
					Addr: "amqp://localhost:5672",
					TLS:  &TLS{RootCA: realCA},
				},
			},
			wantErrPart: "requires an amqps or amqp+ssl address",
		},
		{
			name:       "cert without key",
			connection: "main",
			sections: map[string]any{
				"amqp1.main": connectionConfig{
					Addr: "amqps://localhost:5671",
					TLS:  &TLS{Cert: realCert},
				},
			},
			wantErrPart: "cert and key must both be set",
		},
		{
			name:       "missing root_ca file",
			connection: "main",
			sections: map[string]any{
				"amqp1.main": connectionConfig{
					Addr: "amqps://localhost:5671",
					TLS:  &TLS{RootCA: "/no/such/ca.pem"},
				},
			},
			wantErrPart: "does not exist",
		},
		{
			name:       "valid root_ca only with amqp+ssl",
			connection: "main",
			sections: map[string]any{
				"amqp1.main": connectionConfig{
					Addr: "amqp+ssl://broker.internal:5671",
					TLS:  &TLS{RootCA: realCA},
					SASL: &SASL{Mechanism: saslExternal, Identity: "worker"},
				},
			},
			wantTLS:  true,
			wantIdle: time.Minute,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c := &config{Connection: tc.connection}
			err := c.loadConnection(&mapConfigurer{sections: tc.sections})
			if tc.wantErrPart != "" {
				require.ErrorContains(t, err, tc.wantErrPart)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.wantTLS, c.conn.isTLS)
			require.Equal(t, tc.wantIdle, c.conn.IdleTimeout)
		})
	}
}

func TestConfigInitDefaultsAndPrecedence(t *testing.T) {
	tests := []struct {
		name             string
		cfg              *config
		wantErrPart      string
		wantSender       string
		wantReceiver     string
		wantDelayAnno    string
		wantDurable      bool
		wantSenderCaps   []string
		wantReceiverCaps []string
	}{
		{
			name:        "requires address sender or receiver",
			cfg:         &config{},
			wantErrPart: "address, sender, or receiver configuration is required",
		},
		{
			name:        "negative priority rejected",
			cfg:         &config{Address: "tasks", Priority: -1},
			wantErrPart: "priority must not be negative",
		},
		{
			name:        "negative prefetch rejected",
			cfg:         &config{Address: "tasks", Prefetch: -1},
			wantErrPart: "prefetch must be between",
		},
		{
			name:        "prefetch exceeding int32 rejected",
			cfg:         &config{Address: "tasks", Prefetch: math.MaxInt32 + 1},
			wantErrPart: "prefetch must be between",
		},
		{
			name:        "negative redial timeout rejected",
			cfg:         &config{Address: "tasks", RedialTimeout: -1},
			wantErrPart: "redial_timeout must not be negative",
		},
		{
			name:        "negative sender ttl rejected",
			cfg:         &config{Address: "tasks", Sender: &senderConfig{TTL: -time.Millisecond}},
			wantErrPart: "sender.ttl must not be negative",
		},
		{
			name:        "invalid delay annotation rejected",
			cfg:         &config{Address: "tasks", Sender: &senderConfig{DelayAnnotation: "bad"}},
			wantErrPart: "invalid delay_annotation",
		},
		{
			name:        "invalid durability rejected",
			cfg:         &config{Address: "tasks", Receiver: &receiverConfig{Durability: "forever"}},
			wantErrPart: "invalid durability",
		},
		{
			name:        "invalid expiry policy rejected",
			cfg:         &config{Address: "tasks", Receiver: &receiverConfig{ExpiryPolicy: "tomorrow"}},
			wantErrPart: "invalid expiry_policy",
		},
		{
			name: "shorthand address applies defaults",
			cfg: &config{
				Address: "artemis-tasks",
			},
			wantSender:       "artemis-tasks",
			wantReceiver:     "artemis-tasks",
			wantDelayAnno:    delayAnnotationDeliveryTime,
			wantDurable:      true,
			wantSenderCaps:   []string{"queue"},
			wantReceiverCaps: []string{"queue"},
		},
		{
			name: "sender and receiver addresses override shorthand and preserve explicit empty capabilities",
			cfg: &config{
				Address:  "fallback",
				Sender:   &senderConfig{Address: "/exchanges/app/tasks", Capabilities: []string{}, Durable: new(false), DelayAnnotation: delayAnnotationNone},
				Receiver: &receiverConfig{Address: "/queues/tasks", Capabilities: []string{"topic"}, Durability: durabilityUnsettledState, ExpiryPolicy: expiryNever},
			},
			wantSender:       "/exchanges/app/tasks",
			wantReceiver:     "/queues/tasks",
			wantDelayAnno:    delayAnnotationNone,
			wantDurable:      false,
			wantSenderCaps:   []string{},
			wantReceiverCaps: []string{"topic"},
		},
		{
			name: "anonymous sender without receiver keeps sender capabilities nil",
			cfg: &config{
				Sender: &senderConfig{Anonymous: true},
			},
			wantSender:       "",
			wantReceiver:     "",
			wantDelayAnno:    delayAnnotationDeliveryTime,
			wantDurable:      true,
			wantSenderCaps:   nil,
			wantReceiverCaps: []string{"queue"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.cfg.initDefaults()
			if tc.wantErrPart != "" {
				require.ErrorContains(t, err, tc.wantErrPart)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.wantSender, tc.cfg.senderAddress())
			require.Equal(t, tc.wantReceiver, tc.cfg.receiverAddress())
			require.Equal(t, tc.wantDelayAnno, tc.cfg.Sender.DelayAnnotation)
			require.Equal(t, tc.wantDurable, tc.cfg.senderDurable())
			require.Equal(t, tc.wantSenderCaps, tc.cfg.Sender.Capabilities)
			require.Equal(t, tc.wantReceiverCaps, tc.cfg.Receiver.Capabilities)
			require.True(t, strings.HasPrefix(tc.cfg.Receiver.LinkName, "roadrunner-"))
			require.Equal(t, defaultPrefetch, tc.cfg.Prefetch)
			require.Equal(t, defaultPriority, tc.cfg.Priority)
			require.Equal(t, defaultRedialSec, tc.cfg.RedialTimeout)
		})
	}
}

func TestConfigFromPipeline(t *testing.T) {
	tests := []struct {
		name        string
		pipe        mapPipeline
		wantErrPart string
		check       func(t *testing.T, c *config)
	}{
		{
			name: "full pipeline options parsed",
			pipe: mapPipeline{
				"name":                   "p1",
				"connection":             "artemis",
				"address":                "tasks",
				"priority":               int64(5),
				"prefetch":               "25",
				"redial_timeout":         "120",
				"sender_address":         "tasks-in",
				"sender_anonymous":       "true",
				"sender_capabilities":    "queue, topic",
				"sender_durability":      "configuration",
				"sender_durable":         "false",
				"sender_ttl":             "10s",
				"delay_annotation":       delayAnnotationDeliveryDelay,
				"receiver_address":       "tasks-out",
				"receiver_capabilities":  "queue, shared",
				"receiver_durability":    "unsettled_state",
				"receiver_expiry_policy": "never",
				"link_name":              "custom-link",
				"selector":               "priority > 4",
				"requeue_on_fail":        "true",
			},
			check: func(t *testing.T, c *config) {
				require.NoError(t, c.initDefaults())
				require.Equal(t, "artemis", c.Connection)
				require.Equal(t, int64(5), c.Priority)
				require.Equal(t, 25, c.Prefetch)
				require.Equal(t, 120, c.RedialTimeout)
				require.Equal(t, "tasks-in", c.senderAddress())
				require.True(t, c.Sender.Anonymous)
				require.Equal(t, []string{"queue", "topic"}, c.Sender.Capabilities)
				require.False(t, c.senderDurable())
				require.Equal(t, 10*time.Second, c.Sender.TTL)
				require.Equal(t, delayAnnotationDeliveryDelay, c.Sender.DelayAnnotation)
				require.Equal(t, "tasks-out", c.receiverAddress())
				require.Equal(t, []string{"queue", "shared"}, c.Receiver.Capabilities)
				require.Equal(t, "custom-link", c.Receiver.LinkName)
				require.Equal(t, "priority > 4", c.Receiver.Selector)
				require.True(t, c.Receiver.RequeueOnFail)

				ro := c.receiverOptions()
				require.Equal(t, int32(25), ro.Credit)
				require.Equal(t, amqp.DurabilityUnsettledState, ro.SourceDurability)
				require.Equal(t, amqp.ExpiryPolicyNever, ro.SourceExpiryPolicy)
				require.Len(t, ro.Filters, 1)
			},
		},
		{
			name: "sender_durable omitted defaults to true and omitted capabilities default to queue",
			pipe: mapPipeline{
				"connection": "artemis",
				"address":    "tasks",
			},
			check: func(t *testing.T, c *config) {
				require.NoError(t, c.initDefaults())
				require.True(t, c.senderDurable())
				require.Equal(t, []string{"queue"}, c.Sender.Capabilities)
				require.Equal(t, []string{"queue"}, c.Receiver.Capabilities)
			},
		},
		{
			name: "explicit empty capabilities string stays empty",
			pipe: mapPipeline{
				"connection":            "artemis",
				"address":               "tasks",
				"sender_capabilities":   "",
				"receiver_capabilities": "",
			},
			check: func(t *testing.T, c *config) {
				require.NoError(t, c.initDefaults())
				require.Empty(t, c.Sender.Capabilities)
				require.NotNil(t, c.Sender.Capabilities)
				require.Empty(t, c.Receiver.Capabilities)
				require.NotNil(t, c.Receiver.Capabilities)
			},
		},
		{
			name:        "invalid prefetch string",
			pipe:        mapPipeline{"prefetch": "not-an-int"},
			wantErrPart: "invalid prefetch",
		},
		{
			name:        "invalid sender_ttl duration",
			pipe:        mapPipeline{"sender_ttl": "soon"},
			wantErrPart: "invalid sender_ttl",
		},
		{
			name:        "invalid requeue_on_fail bool",
			pipe:        mapPipeline{"requeue_on_fail": "maybe"},
			wantErrPart: "invalid requeue_on_fail",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c, err := configFromPipeline(tc.pipe)
			if tc.wantErrPart != "" {
				require.ErrorContains(t, err, tc.wantErrPart)
				return
			}
			require.NoError(t, err)
			tc.check(t, c)
		})
	}
}
