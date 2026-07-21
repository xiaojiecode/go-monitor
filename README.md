# go-monitor

Embeddable Go process, host, GORM database, HTTP, and gRPC monitoring with a framework-neutral query service and an optional Gin API.

The collector is designed to stay out of the business path: HTTP and gRPC middleware enqueue metadata without reading request or response bodies, queues are bounded, and an unavailable monitor store does not prevent the host process from starting. PostgreSQL, MySQL, and SQLite are supported as monitor stores.

## Install

```bash
go get github.com/xiaojiecode/go-monitor
```

## Collect metrics

```go
cfg := monitor.Config{
    Enabled:     true,
    ServiceKey:  "orders_api",
    DisplayName: "Orders API",
    Migration:   monitor.MigrationConfig{Enabled: true},
}

manager, err := monitor.NewWithPrimary(cfg, monitor.DatabaseConfig{
    Driver: "postgres",
    DSN:    os.Getenv("DATABASE_DSN"),
})
if err != nil {
    return err
}
manager.RegisterGORM("primary", businessDB)
manager.Start(ctx)
defer manager.Close(shutdownCtx)

router.Use(manager.GinMiddleware())
grpcServer := grpc.NewServer(
    grpc.ChainUnaryInterceptor(manager.UnaryServerInterceptor()),
)
```

Set `Config.Storage` to use a dedicated monitor database. When `driver`, `dsn`, or the entire pool block is empty, `NewWithPrimary` inherits that value from `DatabaseConfig`. Runtime DSNs should come from the host's secret/configuration system; the example configuration intentionally contains no credentials.

For net/http, wrap a handler with `manager.WrapHTTP(handler)`. For outbound unary gRPC calls, add `manager.UnaryClientInterceptor()` to the client chain.

## Host integration

The package does not depend on a host logging, tracing, or request context package. Integrations are injected with options:

```go
manager, err := monitor.New(cfg,
    monitor.WithLogger(logger),
    monitor.WithRequestIDExtractor(requestIDFromContext),
    monitor.WithTraceIDExtractor(traceIDFromContext),
)
```

`Logger` only requires `ErrorContext`; `log/slog.Logger` satisfies it directly.

## Query service

`manager.QueryService()` returns a Gin-independent service with these methods:

- `DiscoverServices`
- `ListInstances`
- `QueryResources`
- `QueryDB`
- `QueryCallSeries`
- `ListCalls`

The public DTOs are `ServiceInfo`, `Instance`, `TimeRange`, `MetricQuery`, `MetricSeries`, `CallQuery`, `CallSeries`, and `CallRecord`. Queries select raw points for ranges up to six hours, minute rollups up to seven days, and hourly rollups for longer ranges. `maxQueryRangeDays` limits every request.

## Optional Gin API

```go
err := monitor.RegisterGin(router, manager.QueryService(),
    monitor.WithRoutePrefix("/api/admin/v1/monitor"),
    monitor.WithHostMiddleware(requireAdmin, requireMonitorView),
)
```

Registered GET routes:

| Route | Purpose |
| --- | --- |
| `/services` | Discover compatible monitor table groups |
| `/services/:service/instances` | List process sessions |
| `/services/:service/resources` | Query host and process metrics |
| `/services/:service/databases` | Query registered GORM database metrics |
| `/services/:service/calls/series` | Query HTTP/gRPC call trends |
| `/services/:service/calls` | Query raw call metadata |

All query routes accept `service`, `start`, and `end`; times may be RFC3339 or Unix seconds. Filters use `sessionId`, `dimension`, `metric`, `direction`, `protocol`, `route`, `method`, `grpcCode`, and `statusCode` as applicable. Call details also accept `limit` (maximum 500) and `offset`.

Success responses use `{ "data": ... }`. Errors use an HTTP status code and `{ "error": { "code": "...", "message": "..." } }`. Offline storage returns `503 store_unavailable`; invalid requests return 400; undiscovered services return 404.

## Storage behavior

The manager creates seven service-scoped tables when migration is enabled: registry, raw and rollup resource metrics, raw and rollup database metrics, and raw and rollup call metrics. Service keys and table prefixes are validated identifiers.

Storage connection runs in the background with bounded exponential retry. Collection, pending call data, and write queues remain bounded by `queue.capacity`; overflow increments `Manager.DroppedEvents()`. Retention removes raw, minute, and hourly data according to their configured day limits.

SQLite enables WAL and a five-second busy timeout. PostgreSQL-specific collection only queries standard statistics views and never stores SQL text.

## Development

```bash
go test ./...
go test -race ./...
go vet ./...
```

## License

[MIT](LICENSE)
