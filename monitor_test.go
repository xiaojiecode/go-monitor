package monitor

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/wrapperspb"
	"gorm.io/gorm"
)

func testConfig(name string) Config {
	return Config{Enabled: true, ServiceKey: name, DisplayName: "Test", Storage: StorageConfig{Driver: "sqlite", DSN: "file:" + name + "?mode=memory&cache=shared"}, IntervalSeconds: 1, Queue: QueueConfig{Capacity: 32, BatchSize: 8, FlushIntervalSeconds: 1}, Migration: MigrationConfig{Enabled: true}, Retention: RetentionConfig{RawDays: 1, MinuteDays: 1, HourDays: 1}}
}

func TestStorageInheritanceAndOverride(t *testing.T) {
	primary := DatabaseConfig{Driver: "postgres", DSN: "primary", Pool: PoolConfig{MaxOpenConns: 12}}
	inherited := ResolveStorage(StorageConfig{}, primary)
	if inherited.Driver != "postgres" || inherited.DSN != "primary" || inherited.Pool.MaxOpenConns != 12 {
		t.Fatalf("inherited = %+v", inherited)
	}
	override := ResolveStorage(StorageConfig{Driver: "sqlite", DSN: ":memory:", Pool: PoolConfig{MaxOpenConns: 1}}, primary)
	if override.Driver != "sqlite" || override.DSN != ":memory:" || override.Pool.MaxOpenConns != 1 {
		t.Fatalf("override = %+v", override)
	}
}

func TestNewValidatesConfiguration(t *testing.T) {
	if _, err := New(Config{Enabled: true, ServiceKey: "Bad-Key", Storage: StorageConfig{Driver: "sqlite", DSN: ":memory:"}}); err == nil {
		t.Fatal("invalid service key should fail")
	}
	if _, err := New(Config{Enabled: true, ServiceKey: "valid", Storage: StorageConfig{Driver: "oracle", DSN: "demo"}}); err == nil {
		t.Fatal("invalid driver should fail")
	}
	if _, err := New(Config{}); err != nil {
		t.Fatalf("disabled monitor should be valid: %v", err)
	}
}

func TestManagerCollectsAndQueriesSQLite(t *testing.T) {
	manager, err := New(testConfig("collect_test"))
	if err != nil {
		t.Fatal(err)
	}
	manager.Start(context.Background())
	t.Cleanup(func() { _ = manager.Close(context.Background()) })
	waitForStore(t, manager)
	manager.RegisterGORM("primary", manager.currentDB())
	rows := manager.collectDB(context.Background(), time.Now(), false)
	found := false
	for _, row := range rows {
		found = found || row.Name == "primary" && row.Metric == "ping_ok" && row.Success
	}
	if !found {
		t.Fatalf("database collection missing ping_ok: %+v", rows)
	}
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		series, queryErr := manager.QueryService().QueryResources(context.Background(), MetricQuery{ServiceKey: "collect_test", TimeRange: TimeRange{Start: time.Now().Add(-time.Minute), End: time.Now().Add(time.Minute)}, Dimension: "process"})
		if queryErr == nil && len(series) > 0 {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatal("resource collector produced no queryable series")
}

func TestMiddlewareRecordsMetadataAndInjectedIDs(t *testing.T) {
	type contextKey string
	manager, err := New(testConfig("middleware_test"),
		WithRequestIDExtractor(func(ctx context.Context) string { value, _ := ctx.Value(contextKey("request")).(string); return value }),
		WithTraceIDExtractor(func(ctx context.Context) string { value, _ := ctx.Value(contextKey("trace")).(string); return value }),
	)
	if err != nil {
		t.Fatal(err)
	}
	body := &countingBody{Reader: strings.NewReader("secret")}
	request := httptest.NewRequest(http.MethodPost, "/safe?token=secret", body).WithContext(context.WithValue(context.WithValue(context.Background(), contextKey("request"), "req-1"), contextKey("trace"), "trace-1"))
	response := httptest.NewRecorder()
	manager.WrapHTTP(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusCreated) })).ServeHTTP(response, request)
	if body.reads.Load() != 0 {
		t.Fatal("middleware read request body")
	}
	event := <-manager.events
	if event.call.Route != "<unmatched>" || event.call.RequestID != "req-1" || event.call.TraceID != "trace-1" || strings.Contains(event.call.Route, "token") {
		t.Fatalf("event = %+v", event.call)
	}
	wantErr := status.Error(codes.Unavailable, "offline")
	gotErr := manager.UnaryClientInterceptor()(request.Context(), "/demo.Service/Check", wrapperspb.String("in"), wrapperspb.String("out"), nil, func(context.Context, string, any, any, *grpc.ClientConn, ...grpc.CallOption) error { return wantErr })
	if !errors.Is(gotErr, wantErr) {
		t.Fatalf("interceptor changed error: %v", gotErr)
	}
}

func TestAggregationRangeRetentionAndQueueOverflow(t *testing.T) {
	agg := newAggregator()
	at := time.Date(2026, 7, 20, 10, 2, 3, 0, time.UTC)
	agg.addMetric("s", "process", "cpu_percent", "percent", 10, at)
	agg.addMetric("s", "process", "cpu_percent", "percent", 30, at.Add(10*time.Second))
	metrics, _ := agg.snapshots(at.Add(time.Minute))
	if len(metrics) != 2 || metrics[0].SampleCount != 2 {
		t.Fatalf("metrics = %+v", metrics)
	}
	agg.markPersisted()
	if changed, _ := agg.snapshots(at.Add(2 * time.Minute)); len(changed) != 0 {
		t.Fatal("unchanged buckets should not be persisted again")
	}
	if !errors.Is(validateRange(TimeRange{Start: at, End: at.Add(32 * 24 * time.Hour)}, 31*24*time.Hour), ErrInvalidQuery) {
		t.Fatal("oversized query range should be invalid")
	}
	cfg := testConfig("overflow_test")
	cfg.Queue.Capacity = 2
	manager, _ := New(cfg)
	var calls []callRawRow
	for range 3 {
		calls = manager.appendPendingCall(calls, queuedEvent{call: &callRawRow{CalledAt: time.Now()}}, newAggregator())
	}
	if len(calls) != 2 || manager.DroppedEvents() != 1 {
		t.Fatalf("calls=%d dropped=%d", len(calls), manager.DroppedEvents())
	}

	db, err := openStore(context.Background(), manager.cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = closeStore(db) })
	if err := migrateStore(context.Background(), db, manager.tables); err != nil {
		t.Fatal(err)
	}
	old := time.Now().Add(-48 * time.Hour)
	if err := db.Table(manager.tables.resourceRaw).Create(&resourceRawRow{SessionID: "s", Scope: "host", Metric: "m", Unit: "n", SampledAt: old, CreatedAt: old}).Error; err != nil {
		t.Fatal(err)
	}
	manager.mu.Lock()
	manager.db = db
	manager.mu.Unlock()
	manager.cleanup(context.Background(), time.Now())
	var count int64
	if err := db.Table(manager.tables.resourceRaw).Count(&count).Error; err != nil || count != 0 {
		t.Fatalf("retention count=%d err=%v", count, err)
	}
}

func TestGinRegistrationAndOfflineDegradation(t *testing.T) {
	gin.SetMode(gin.TestMode)
	manager, err := New(testConfig("gin_test"))
	if err != nil {
		t.Fatal(err)
	}
	router := gin.New()
	var authenticated atomic.Bool
	err = RegisterGin(router, manager.QueryService(), WithRoutePrefix("/api/monitor"), WithHostMiddleware(func(c *gin.Context) { authenticated.Store(true); c.Next() }))
	if err != nil {
		t.Fatal(err)
	}
	response := httptest.NewRecorder()
	router.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/monitor/services", nil))
	if response.Code != http.StatusServiceUnavailable || !authenticated.Load() || !strings.Contains(response.Body.String(), "store_unavailable") {
		t.Fatalf("status=%d auth=%v body=%s", response.Code, authenticated.Load(), response.Body.String())
	}
	response = httptest.NewRecorder()
	router.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/monitor/services/x/resources?start=bad&end=bad", nil))
	if response.Code != http.StatusBadRequest {
		t.Fatalf("status=%d body=%s", response.Code, response.Body.String())
	}
	manager.Start(context.Background())
	t.Cleanup(func() { _ = manager.Close(context.Background()) })
	waitForStore(t, manager)
	response = httptest.NewRecorder()
	path := "/api/monitor/services/gin_test/calls?start=" + strconv.FormatInt(time.Now().Add(-time.Minute).Unix(), 10) + "&end=" + strconv.FormatInt(time.Now().Add(time.Minute).Unix(), 10) + "&limit=1000&offset=-3"
	router.ServeHTTP(response, httptest.NewRequest(http.MethodGet, path, nil))
	if response.Code != http.StatusOK || !strings.Contains(response.Body.String(), `"items":[]`) || !strings.Contains(response.Body.String(), `"hasMore":false`) || !strings.Contains(response.Body.String(), `"limit":500`) || !strings.Contains(response.Body.String(), `"offset":0`) {
		t.Fatalf("status=%d body=%s", response.Code, response.Body.String())
	}
}

func TestOfflineStorageDoesNotBlockHost(t *testing.T) {
	manager, err := New(testConfig("offline_test"), WithLogger(discardLogger{}))
	if err != nil {
		t.Fatal(err)
	}
	manager.options.storageOpener = func(context.Context, Config) (*gorm.DB, error) {
		return nil, errors.New("offline")
	}
	manager.Start(context.Background())
	// Middleware remains usable while monitor storage retries in the background.
	response := httptest.NewRecorder()
	manager.WrapHTTP(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })).ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/health", nil))
	if response.Code != http.StatusNoContent {
		t.Fatalf("host response changed while monitor is offline: %d", response.Code)
	}
	if err := manager.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
}

type countingBody struct {
	io.Reader
	reads atomic.Int32
}

func (b *countingBody) Read(value []byte) (int, error) {
	b.reads.Add(1)
	return b.Reader.Read(value)
}

func waitForStore(t *testing.T, manager *Manager) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if manager.currentDB() != nil {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatal("monitor store did not become available")
}

type discardLogger struct{}

func (discardLogger) ErrorContext(context.Context, string, ...any) {}
