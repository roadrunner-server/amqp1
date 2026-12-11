// Package amqp1 provides an OASIS AMQP 1.0 plugin for RoadRunner jobs. See https://docs.oasis-open.org/amqp/core/v1.0/amqp-core-overview-v1.0.html.
package amqp1

import (
	"context"
	"log/slog"

	"github.com/roadrunner-server/amqp1/v6/amqp1jobs"
	"github.com/roadrunner-server/api-plugins/v6/jobs"
	"github.com/roadrunner-server/endure/v2/dep"
	"github.com/roadrunner-server/errors"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

var _ jobs.Constructor = (*Plugin)(nil)

const pluginName string = "amqp1"

// Configurer reads plugin configuration sections.
type Configurer interface {
	// UnmarshalKey decodes the named configuration section into out.
	UnmarshalKey(name string, out any) error
	// Has reports whether the named configuration section exists.
	Has(name string) bool
}

// Logger creates named structured loggers.
type Logger interface {
	// NamedLogger returns a logger tagged with the plugin name.
	NamedLogger(name string) *slog.Logger
}

// Tracer provides an optional OpenTelemetry tracer provider.
type Tracer interface {
	// Tracer returns the configured OpenTelemetry tracer provider.
	Tracer() *sdktrace.TracerProvider
}

// Plugin registers the AMQP 1.0 driver constructor with RoadRunner jobs.
type Plugin struct {
	log    *slog.Logger
	cfg    Configurer
	tracer *sdktrace.TracerProvider
}

// Init initializes the plugin when the amqp1 configuration section exists.
func (p *Plugin) Init(log Logger, cfg Configurer) error {
	if !cfg.Has(pluginName) {
		return errors.E(errors.Disabled)
	}

	p.log = log.NamedLogger(pluginName)
	p.cfg = cfg
	return nil
}

// Name returns the plugin identifier.
func (p *Plugin) Name() string {
	return pluginName
}

// Collects declares optional plugin dependencies for Endure.
func (p *Plugin) Collects() []*dep.In {
	return []*dep.In{
		dep.Fits(func(pp any) {
			if tp := pp.(Tracer).Tracer(); tp != nil {
				p.tracer = tp
			}
		}, (*Tracer)(nil)),
	}
}

// DriverFromConfig constructs an AMQP 1.0 driver from a YAML configuration key.
func (p *Plugin) DriverFromConfig(ctx context.Context, configKey string, pq jobs.Queue, pipeline jobs.Pipeline) (jobs.Driver, error) {
	return amqp1jobs.FromConfig(ctx, p.tracer, configKey, p.log, p.cfg, pipeline, pq)
}

// DriverFromPipeline constructs an AMQP 1.0 driver from dynamic pipeline options.
func (p *Plugin) DriverFromPipeline(ctx context.Context, pipe jobs.Pipeline, pq jobs.Queue) (jobs.Driver, error) {
	return amqp1jobs.FromPipeline(ctx, p.tracer, pipe, p.log, p.cfg, pq)
}
