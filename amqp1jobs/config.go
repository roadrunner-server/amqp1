package amqp1jobs

import (
	"cmp"
	"crypto/tls"
	"fmt"
	"io/fs"
	"math"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
	"uuid"

	stderrors "errors"

	"github.com/Azure/go-amqp"
	"github.com/roadrunner-server/api-plugins/v6/jobs"
	"github.com/roadrunner-server/errors"
)

const (
	pluginName         string = "amqp1"
	tracerName         string = "jobs"
	defaultPriority    int64  = 10
	defaultPrefetch    int    = 10
	defaultRedialSec   int    = 60
	defaultIdleTimeout        = time.Minute
	minFrameSize       uint32 = 512

	// Delay annotation modes.
	delayAnnotationDeliveryTime     = "x-opt-delivery-time"
	delayAnnotationDeliveryDelay    = "x-opt-delivery-delay"
	delayAnnotationScheduledEnqueue = "x-opt-scheduled-enqueue-time"
	delayAnnotationNone             = "none"

	// SASL mechanism names.
	saslAnonymous = "anonymous"
	saslPlain     = "plain"
	saslExternal  = "external"
	saslXOAUTH2   = "xoauth2"

	// Link durability names.
	durabilityNone           = "none"
	durabilityConfiguration  = "configuration"
	durabilityUnsettledState = "unsettled_state"

	// Link expiry policy names.
	expiryLinkDetach      = "link_detach"
	expirySessionEnd      = "session_end"
	expiryConnectionClose = "connection_close"
	expiryNever           = "never"

	// Pipeline keys for dynamic jobs.Declare.
	keyConnection         = "connection"
	keyAddress            = "address"
	keyPriority           = "priority"
	keyPrefetch           = "prefetch"
	keyRedialTimeout      = "redial_timeout"
	keySenderAddress      = "sender_address"
	keySenderAnonymous    = "sender_anonymous"
	keySenderCapabilities = "sender_capabilities"
	keySenderDurability   = "sender_durability"
	keySenderDurable      = "sender_durable"
	keySenderTTL          = "sender_ttl"
	keyDelayAnnotation    = "delay_annotation"
	keyReceiverAddress    = "receiver_address"
	keyReceiverCaps       = "receiver_capabilities"
	keyReceiverDurability = "receiver_durability"
	keyReceiverExpiry     = "receiver_expiry_policy"
	keyLinkName           = "link_name"
	keySelector           = "selector"
	keyRequeueOnFail      = "requeue_on_fail"
)

// Configurer reads plugin configuration sections.
type Configurer interface {
	// UnmarshalKey decodes the named configuration section into out.
	UnmarshalKey(name string, out any) error
	// Has reports whether the named configuration section exists.
	Has(name string) bool
}

// SASL configures AMQP 1.0 SASL authentication. See https://docs.oasis-open.org/amqp/core/v1.0/os/amqp-core-security-v1.0-os.html#section-sasl.
type SASL struct {
	Mechanism    string `mapstructure:"mechanism"`
	Username     string `mapstructure:"username"`
	Password     string `mapstructure:"password"`
	Identity     string `mapstructure:"identity"`
	Token        string `mapstructure:"token"`
	MaxFrameSize uint32 `mapstructure:"max_frame_size"`
}

// TLS configures client TLS verification and certificates.
type TLS struct {
	RootCA             string `mapstructure:"root_ca"`
	Cert               string `mapstructure:"cert"`
	Key                string `mapstructure:"key"`
	ServerName         string `mapstructure:"server_name"`
	InsecureSkipVerify bool   `mapstructure:"insecure_skip_verify"`
}

type connectionConfig struct {
	Addr         string        `mapstructure:"addr"`
	HostName     string        `mapstructure:"hostname"`
	ContainerID  string        `mapstructure:"container_id"`
	IdleTimeout  time.Duration `mapstructure:"idle_timeout"`
	MaxFrameSize uint32        `mapstructure:"max_frame_size"`
	SASL         *SASL         `mapstructure:"sasl"`
	TLS          *TLS          `mapstructure:"tls"`

	urlHost string
	isTLS   bool
}

type senderConfig struct {
	Address         string        `mapstructure:"address"`
	Anonymous       bool          `mapstructure:"anonymous"`
	Capabilities    []string      `mapstructure:"capabilities"`
	Durability      string        `mapstructure:"durability"`
	Durable         *bool         `mapstructure:"durable"`
	TTL             time.Duration `mapstructure:"ttl"`
	DelayAnnotation string        `mapstructure:"delay_annotation"`
}

type receiverConfig struct {
	Address       string   `mapstructure:"address"`
	Capabilities  []string `mapstructure:"capabilities"`
	Durability    string   `mapstructure:"durability"`
	ExpiryPolicy  string   `mapstructure:"expiry_policy"`
	LinkName      string   `mapstructure:"link_name"`
	Selector      string   `mapstructure:"selector"`
	RequeueOnFail bool     `mapstructure:"requeue_on_fail"`
}

type config struct {
	conn connectionConfig

	Connection    string          `mapstructure:"connection"`
	Address       string          `mapstructure:"address"`
	Priority      int64           `mapstructure:"priority"`
	Prefetch      int             `mapstructure:"prefetch"`
	RedialTimeout int             `mapstructure:"redial_timeout"`
	Sender        *senderConfig   `mapstructure:"sender"`
	Receiver      *receiverConfig `mapstructure:"receiver"`
}

func configFromPipeline(pipe jobs.Pipeline) (*config, error) {
	const op = errors.Op("amqp1_config_from_pipeline")

	conf := &config{
		Connection: pipe.String(keyConnection, ""),
		Address:    pipe.String(keyAddress, ""),
		Priority:   pipe.Priority(),
		Sender: &senderConfig{
			Address:         pipe.String(keySenderAddress, ""),
			Durability:      pipe.String(keySenderDurability, ""),
			DelayAnnotation: pipe.String(keyDelayAnnotation, ""),
		},
		Receiver: &receiverConfig{
			Address:      pipe.String(keyReceiverAddress, ""),
			Durability:   pipe.String(keyReceiverDurability, ""),
			ExpiryPolicy: pipe.String(keyReceiverExpiry, ""),
			LinkName:     pipe.String(keyLinkName, ""),
			Selector:     pipe.String(keySelector, ""),
		},
	}

	var err error
	if conf.Prefetch, err = parsePipelineInt(pipe, keyPrefetch, defaultPrefetch); err != nil {
		return nil, errors.E(op, err)
	}
	if conf.RedialTimeout, err = parsePipelineInt(pipe, keyRedialTimeout, defaultRedialSec); err != nil {
		return nil, errors.E(op, err)
	}
	if conf.Sender.Anonymous, err = parsePipelineBool(pipe, keySenderAnonymous, false); err != nil {
		return nil, errors.E(op, err)
	}
	if pipe.Has(keySenderDurable) {
		b, parseErr := parsePipelineBool(pipe, keySenderDurable, true)
		if parseErr != nil {
			return nil, errors.E(op, parseErr)
		}
		conf.Sender.Durable = new(b)
	}
	if pipe.Has(keySenderTTL) {
		ttlRaw := pipe.String(keySenderTTL, "")
		ttl, parseErr := time.ParseDuration(ttlRaw)
		if parseErr != nil {
			return nil, errors.E(op, fmt.Errorf("invalid %s %q: %w", keySenderTTL, ttlRaw, parseErr))
		}
		conf.Sender.TTL = ttl
	}
	if pipe.Has(keySenderCapabilities) {
		conf.Sender.Capabilities = splitCSV(pipe.String(keySenderCapabilities, ""))
	}
	if pipe.Has(keyReceiverCaps) {
		conf.Receiver.Capabilities = splitCSV(pipe.String(keyReceiverCaps, ""))
	}
	if conf.Receiver.RequeueOnFail, err = parsePipelineBool(pipe, keyRequeueOnFail, false); err != nil {
		return nil, errors.E(op, err)
	}

	return conf, nil
}

func parsePipelineInt(pipe jobs.Pipeline, key string, fallback int) (int, error) {
	if !pipe.Has(key) {
		return fallback, nil
	}
	raw := pipe.String(key, "")
	if raw == "" {
		return pipe.Int(key, fallback), nil
	}
	v, err := strconv.Atoi(raw)
	if err != nil {
		return 0, fmt.Errorf("invalid %s %q: %w", key, raw, err)
	}
	return v, nil
}

func parsePipelineBool(pipe jobs.Pipeline, key string, fallback bool) (bool, error) {
	if !pipe.Has(key) {
		return fallback, nil
	}
	switch v := pipe.Get(key).(type) {
	case bool:
		return v, nil
	case string:
		b, err := strconv.ParseBool(v)
		if err != nil {
			return false, fmt.Errorf("invalid %s %q: %w", key, v, err)
		}
		return b, nil
	default:
		return pipe.Bool(key, fallback), nil
	}
}

func splitCSV(raw string) []string {
	out := make([]string, 0)
	for part := range strings.SplitSeq(raw, ",") {
		trimmed := strings.TrimSpace(part)
		if trimmed != "" {
			out = append(out, trimmed)
		}
	}
	return out
}

func (c *config) loadConnection(cfg Configurer) error {
	const op = errors.Op("amqp1_load_connection")

	if c.Connection == "" {
		return errors.E(op, errors.Str("connection is required"))
	}

	key := pluginName + "." + c.Connection
	if !cfg.Has(key) {
		return errors.E(op, errors.Errorf("unknown AMQP 1.0 connection %q", c.Connection))
	}

	var conn connectionConfig
	if err := cfg.UnmarshalKey(key, &conn); err != nil {
		return errors.E(op, fmt.Errorf("connection %q: %w", c.Connection, err))
	}

	if err := conn.validate(op); err != nil {
		return err
	}

	c.conn = conn
	return nil
}

func (c *connectionConfig) validate(op errors.Op) error {
	if c.Addr == "" {
		return errors.E(op, errors.Str("addr is required"))
	}

	u, err := url.Parse(c.Addr)
	if err != nil {
		if urlErr, ok := stderrors.AsType[*url.Error](err); ok {
			return errors.E(op, fmt.Errorf("invalid addr: %w", urlErr.Err))
		}
		return errors.E(op, fmt.Errorf("invalid addr: %w", err))
	}

	scheme := strings.ToLower(u.Scheme)
	switch scheme {
	case "amqp":
		c.isTLS = false
	case "amqps", "amqp+ssl":
		c.isTLS = true
	default:
		return errors.E(op, errors.Errorf("unsupported addr scheme %q, must be amqp, amqps, or amqp+ssl", u.Scheme))
	}

	host := u.Hostname()
	if host == "" {
		return errors.E(op, errors.Str("addr host is required"))
	}
	c.urlHost = host

	if c.IdleTimeout < 0 {
		return errors.E(op, errors.Str("idle_timeout must not be negative"))
	}
	c.IdleTimeout = cmp.Or(c.IdleTimeout, defaultIdleTimeout)

	if c.MaxFrameSize != 0 && c.MaxFrameSize < minFrameSize {
		return errors.E(op, errors.Errorf("max_frame_size must be at least %d", minFrameSize))
	}

	if u.User != nil && c.SASL != nil {
		return errors.E(op, errors.Str("addr userinfo and sasl block cannot both be set"))
	}

	if c.SASL != nil {
		if err := c.SASL.validate(op); err != nil {
			return err
		}
	}

	if c.TLS != nil {
		if !c.isTLS {
			return errors.E(op, errors.Errorf("tls configuration requires an amqps or amqp+ssl address, got %q", u.Scheme))
		}
		if err := c.TLS.validate(op); err != nil {
			return err
		}
	}

	return nil
}

func (s *SASL) validate(op errors.Op) error {
	switch s.Mechanism {
	case saslAnonymous, saslExternal:
		return nil
	case saslPlain:
		if s.Username == "" {
			return errors.E(op, errors.Str("sasl plain mechanism requires username"))
		}
		return nil
	case saslXOAUTH2:
		if s.Username == "" || s.Token == "" {
			return errors.E(op, errors.Str("sasl xoauth2 mechanism requires username and token"))
		}
		return nil
	default:
		return errors.E(op, errors.Errorf("invalid sasl mechanism %q, must be one of: anonymous, plain, external, xoauth2", s.Mechanism))
	}
}

func (s *SASL) toAMQP() amqp.SASLType {
	if s == nil {
		return nil
	}
	switch s.Mechanism {
	case saslAnonymous:
		return amqp.SASLTypeAnonymous()
	case saslPlain:
		return amqp.SASLTypePlain(s.Username, s.Password)
	case saslExternal:
		return amqp.SASLTypeExternal(s.Identity)
	case saslXOAUTH2:
		return amqp.SASLTypeXOAUTH2(s.Username, s.Token, s.MaxFrameSize)
	default:
		return nil
	}
}

func (t *TLS) validate(op errors.Op) error {
	hasCert := t.Cert != ""
	hasKey := t.Key != ""
	if hasCert != hasKey {
		return errors.E(op, errors.Str("tls cert and key must both be set when configuring a client certificate"))
	}

	if hasKey {
		if err := statFile(op, "key", t.Key); err != nil {
			return err
		}
		if err := statFile(op, "cert", t.Cert); err != nil {
			return err
		}
	}

	if t.RootCA != "" {
		if err := statFile(op, "root_ca", t.RootCA); err != nil {
			return err
		}
	}

	return nil
}

func statFile(op errors.Op, label, path string) error {
	if _, err := os.Stat(path); err != nil {
		if stderrors.Is(err, fs.ErrNotExist) {
			return errors.E(op, errors.Errorf("%s file %q does not exist", label, path))
		}
		return errors.E(op, err)
	}
	return nil
}

func (c *config) initDefaults() error {
	const op = errors.Op("amqp1_config_init_defaults")

	if c.Priority < 0 {
		return errors.E(op, errors.Str("priority must not be negative"))
	}
	c.Priority = cmp.Or(c.Priority, defaultPriority)

	if c.Prefetch < 0 || c.Prefetch > math.MaxInt32 {
		return errors.E(op, errors.Errorf("prefetch must be between 0 and %d", math.MaxInt32))
	}
	c.Prefetch = cmp.Or(c.Prefetch, defaultPrefetch)

	if c.RedialTimeout < 0 {
		return errors.E(op, errors.Str("redial_timeout must not be negative"))
	}
	c.RedialTimeout = cmp.Or(c.RedialTimeout, defaultRedialSec)

	if c.Sender == nil {
		c.Sender = &senderConfig{}
	}
	if c.Receiver == nil {
		c.Receiver = &receiverConfig{}
	}

	if c.Sender.TTL < 0 {
		return errors.E(op, errors.Str("sender.ttl must not be negative"))
	}
	if c.Sender.Capabilities == nil && !c.Sender.Anonymous {
		c.Sender.Capabilities = []string{"queue"}
	}
	if c.Receiver.Capabilities == nil {
		c.Receiver.Capabilities = []string{"queue"}
	}
	if c.Sender.Durable == nil {
		c.Sender.Durable = new(true)
	}
	c.Sender.DelayAnnotation = cmp.Or(c.Sender.DelayAnnotation, delayAnnotationDeliveryTime)
	if err := validateDelayAnnotation(op, c.Sender.DelayAnnotation); err != nil {
		return err
	}
	if _, err := parseDurability(c.Sender.Durability); err != nil {
		return errors.E(op, err)
	}
	if _, err := parseDurability(c.Receiver.Durability); err != nil {
		return errors.E(op, err)
	}
	if _, err := parseExpiryPolicy(c.Receiver.ExpiryPolicy); err != nil {
		return errors.E(op, err)
	}

	if c.Receiver.LinkName == "" {
		c.Receiver.LinkName = "roadrunner-" + uuid.New().String()
	}

	if !c.hasSender() && !c.hasReceiver() {
		return errors.E(op, errors.Str("address, sender, or receiver configuration is required"))
	}

	return nil
}

func validateDelayAnnotation(op errors.Op, mode string) error {
	switch mode {
	case delayAnnotationDeliveryTime, delayAnnotationDeliveryDelay, delayAnnotationScheduledEnqueue, delayAnnotationNone:
		return nil
	default:
		return errors.E(op, errors.Errorf("invalid delay_annotation %q", mode))
	}
}

func parseDurability(raw string) (amqp.Durability, error) {
	switch raw {
	case "", durabilityNone:
		return amqp.DurabilityNone, nil
	case durabilityConfiguration:
		return amqp.DurabilityConfiguration, nil
	case durabilityUnsettledState:
		return amqp.DurabilityUnsettledState, nil
	default:
		return 0, errors.Errorf("invalid durability %q, must be one of: none, configuration, unsettled_state", raw)
	}
}

func parseExpiryPolicy(raw string) (amqp.ExpiryPolicy, error) {
	switch raw {
	case "":
		return amqp.ExpiryPolicySessionEnd, nil
	case expiryLinkDetach:
		return amqp.ExpiryPolicyLinkDetach, nil
	case expirySessionEnd:
		return amqp.ExpiryPolicySessionEnd, nil
	case expiryConnectionClose:
		return amqp.ExpiryPolicyConnectionClose, nil
	case expiryNever:
		return amqp.ExpiryPolicyNever, nil
	default:
		return "", errors.Errorf("invalid expiry_policy %q, must be one of: link_detach, session_end, connection_close, never", raw)
	}
}

func (c *config) senderAddress() string {
	return cmp.Or(c.Sender.Address, c.Address)
}

func (c *config) receiverAddress() string {
	return cmp.Or(c.Receiver.Address, c.Address)
}

func (c *config) hasSender() bool {
	return c.Sender.Anonymous || c.senderAddress() != ""
}

func (c *config) hasReceiver() bool {
	return c.receiverAddress() != ""
}

func (c *config) senderDurable() bool {
	return c.Sender != nil && c.Sender.Durable != nil && *c.Sender.Durable
}

func (c *config) queueLabel() string {
	return cmp.Or(c.receiverAddress(), c.senderAddress())
}

func (c *config) connOptions() (*amqp.ConnOptions, error) {
	tlsCfg, err := buildTLSConfig(c.conn.TLS, c.conn.isTLS, c.conn.HostName, c.conn.urlHost)
	if err != nil {
		return nil, err
	}

	return &amqp.ConnOptions{
		ContainerID:  c.conn.ContainerID,
		HostName:     c.conn.HostName,
		IdleTimeout:  c.conn.IdleTimeout,
		MaxFrameSize: c.conn.MaxFrameSize,
		SASLType:     c.conn.SASL.toAMQP(),
		TLSConfig:    tlsCfg,
	}, nil
}

func (c *config) senderOptions() *amqp.SenderOptions {
	durability, _ := parseDurability(c.Sender.Durability)
	return &amqp.SenderOptions{
		TargetCapabilities: c.Sender.Capabilities,
		TargetDurability:   durability,
	}
}

func (c *config) receiverOptions() *amqp.ReceiverOptions {
	durability, _ := parseDurability(c.Receiver.Durability)
	expiry, _ := parseExpiryPolicy(c.Receiver.ExpiryPolicy)
	opts := &amqp.ReceiverOptions{
		Credit:             int32(c.Prefetch), //nolint:gosec // Validated in initDefaults.
		Name:               c.Receiver.LinkName,
		SourceCapabilities: c.Receiver.Capabilities,
		SourceDurability:   durability,
		SourceExpiryPolicy: expiry,
	}
	if c.Receiver.Selector != "" {
		opts.Filters = []amqp.LinkFilter{amqp.NewSelectorFilter(c.Receiver.Selector)}
	}
	return opts
}

func buildTLSConfig(cfg *TLS, isTLS bool, amqpHostName, urlHost string) (*tls.Config, error) {
	if cfg == nil && (!isTLS || amqpHostName == "") {
		return nil, nil
	}

	tlsCfg := &tls.Config{
		MinVersion: tls.VersionTLS12,
	}

	if cfg != nil {
		if err := initTLS(cfg, tlsCfg); err != nil {
			return nil, err
		}
	}

	// go-amqp defaults TLS ServerName to ConnOptions.HostName; keep the dial host when AMQP hostname is overridden (e.g. RabbitMQ "vhost:/").
	if cfg != nil && cfg.ServerName != "" {
		tlsCfg.ServerName = cfg.ServerName
	} else if amqpHostName != "" {
		tlsCfg.ServerName = urlHost
	}

	return tlsCfg, nil
}
