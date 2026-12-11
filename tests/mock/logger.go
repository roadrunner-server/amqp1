package mocklogger

import (
	"log/slog"

	"github.com/roadrunner-server/endure/v2/dep"
)

// SlogLoggerMock provides an in-memory slog logger plugin for Endure integration tests.
type SlogLoggerMock struct {
	l *slog.Logger
}

// Logger matches the RoadRunner logger interface.
type Logger interface {
	// NamedLogger returns a named logger instance.
	NamedLogger(string) *slog.Logger
}

// SlogTestLogger builds a mock Endure logger plugin and returns its captured log store.
func SlogTestLogger(level slog.Level) (*SlogLoggerMock, *ObservedLogs) {
	handler, logs := NewObserverHandler(level)
	obsLog := slog.New(handler)

	return &SlogLoggerMock{
		l: obsLog,
	}, logs
}

// Init initializes the mock logger plugin.
func (z *SlogLoggerMock) Init() error {
	return nil
}

// Serve satisfies Endure lifecycle.
func (z *SlogLoggerMock) Serve() chan error {
	return make(chan error, 1)
}

// Stop satisfies Endure lifecycle.
func (z *SlogLoggerMock) Stop() error {
	return nil
}

// Provides registers the Logger dependency in Endure.
func (z *SlogLoggerMock) Provides() []*dep.Out {
	return []*dep.Out{
		dep.Bind((*Logger)(nil), z.ProvideLogger),
	}
}

// Weight sets plugin startup priority so logger initializes first.
func (z *SlogLoggerMock) Weight() uint {
	return 100
}

// ProvideLogger constructs the Logger wrapper.
func (z *SlogLoggerMock) ProvideLogger() *Log {
	return NewLogger(z.l)
}

// Log implements Logger using a fixed slog.Logger.
type Log struct {
	base *slog.Logger
}

// NewLogger wraps a slog.Logger.
func NewLogger(log *slog.Logger) *Log {
	return &Log{
		base: log,
	}
}

// NamedLogger returns the underlying test logger.
func (l *Log) NamedLogger(string) *slog.Logger {
	return l.base
}
