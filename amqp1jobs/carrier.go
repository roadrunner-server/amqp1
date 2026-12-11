package amqp1jobs

import (
	"maps"
	"net/textproto"
	"slices"
	"strings"

	"go.opentelemetry.io/otel/propagation"
)

var (
	_ propagation.TextMapCarrier = headerCarrier(nil)
	_ propagation.ValuesGetter   = headerCarrier(nil)
)

// headerCarrier adapts job header maps for case-insensitive OpenTelemetry propagation.
type headerCarrier map[string][]string

// Get returns the first value associated with key, matching keys case-insensitively.
func (c headerCarrier) Get(key string) string {
	if v := c.Values(key); len(v) > 0 {
		return v[0]
	}
	return ""
}

// Values returns all values associated with key, matching keys case-insensitively.
func (c headerCarrier) Values(key string) []string {
	if len(c) == 0 {
		return nil
	}

	// Prefer canonical MIME keys over lowercase variants when both exist from mixed producers.
	if v := c[textproto.CanonicalMIMEHeaderKey(key)]; len(v) > 0 {
		return v
	}

	if v := c[key]; len(v) > 0 {
		return v
	}

	for k, v := range c {
		if strings.EqualFold(k, key) && len(v) > 0 {
			return v
		}
	}

	return nil
}

// Set replaces all case variants of key with a single canonical entry.
func (c headerCarrier) Set(key, value string) {
	if c == nil {
		return
	}

	maps.DeleteFunc(c, func(k string, _ []string) bool {
		return strings.EqualFold(k, key)
	})
	c[key] = []string{value}
}

// Keys returns all header keys stored in the carrier.
func (c headerCarrier) Keys() []string {
	return slices.Collect(maps.Keys(c))
}
