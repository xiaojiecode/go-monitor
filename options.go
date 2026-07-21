package monitor

import (
	"context"
	"log/slog"
)

// Logger is the minimal structured logger used by background monitoring tasks.
type Logger interface {
	ErrorContext(ctx context.Context, msg string, args ...any)
}

// IDExtractor obtains a request or trace identifier from a context.
type IDExtractor func(context.Context) string

type managerOptions struct {
	logger        Logger
	requestID     IDExtractor
	traceID       IDExtractor
	storageOpener storageOpener
}

// Option customizes a Manager without coupling it to a host framework.
type Option func(*managerOptions)

// WithLogger injects the logger used for recoverable background failures.
func WithLogger(logger Logger) Option {
	return func(options *managerOptions) {
		if logger != nil {
			options.logger = logger
		}
	}
}

// WithRequestIDExtractor injects host-specific request ID extraction.
func WithRequestIDExtractor(extractor IDExtractor) Option {
	return func(options *managerOptions) { options.requestID = extractor }
}

// WithTraceIDExtractor injects host-specific trace ID extraction.
func WithTraceIDExtractor(extractor IDExtractor) Option {
	return func(options *managerOptions) { options.traceID = extractor }
}

func defaultManagerOptions() managerOptions {
	return managerOptions{
		logger:        slog.Default(),
		requestID:     func(context.Context) string { return "" },
		traceID:       func(context.Context) string { return "" },
		storageOpener: openStore,
	}
}
