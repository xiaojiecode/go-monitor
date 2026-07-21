package monitor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"gorm.io/gorm"
)

// ErrStoreUnavailable 表示监控数据库当前离线或 Manager 尚未完成连接。
var (
	ErrStoreUnavailable = errors.New("monitor store unavailable")
	// ErrInvalidQuery identifies malformed time windows or pagination input.
	ErrInvalidQuery = errors.New("invalid monitor query")
	// ErrServiceNotFound identifies a service that has not been discovered.
	ErrServiceNotFound = errors.New("monitor service not found")
)

// QueryService 提供不依赖 HTTP 框架的标准监控查询接口。
type QueryService struct {
	manager  *Manager
	cfg      Config
	cacheTTL time.Duration
	mu       sync.Mutex
	cachedAt time.Time
	cached   []ServiceInfo
}

// ServiceInfo 描述通过固定注册表主动发现的兼容服务。
type ServiceInfo struct {
	ServiceKey    string    `json:"serviceKey"`    // 固定表名中的安全服务标识。
	DisplayName   string    `json:"displayName"`   // 服务注册时声明的展示名称。
	SchemaVersion int       `json:"schemaVersion"` // 表组 schema 版本。
	LastSeenAt    time.Time `json:"lastSeenAt"`    // 最近资源采样时间；无样本时为零值。
}

// Instance 描述一次进程启动会话，Online 由最近采样时间推导。
type Instance struct {
	SessionID             string    `json:"sessionId"`             // 单次进程启动的唯一会话 ID。
	InstanceName          string    `json:"instanceName"`          // 配置的实例名称或 hostname-pid。
	Hostname              string    `json:"hostname"`              // 采集进程所在主机名。
	PID                   int       `json:"pid"`                   // 注册时的进程 ID。
	Version               string    `json:"version"`               // 业务版本，可为空。
	StartedAt             time.Time `json:"startedAt"`             // 进程监控启动时间。
	SampleIntervalSeconds int       `json:"sampleIntervalSeconds"` // 该实例声明的资源采样周期。
	LastSeenAt            time.Time `json:"lastSeenAt"`            // 最近资源采样时间。
	Online                bool      `json:"online"`                // 最近三个采样周期内有数据时为 true。
}

// TimeRange 是闭区间查询范围，最大长度由监控配置决定。
type TimeRange struct {
	Start time.Time `json:"start"` // 查询起始时间，必须早于 End。
	End   time.Time `json:"end"`   // 查询结束时间。
}

// MetricQuery 是资源或数据库指标的通用筛选条件。
type MetricQuery struct {
	ServiceKey string `json:"serviceKey"` // 主动发现的服务标识。
	TimeRange
	SessionIDs []string `json:"sessionIds"` // 可选实例会话过滤。
	Dimension  string   `json:"dimension"`  // 资源为 host/process，DB 为注册名称。
	Metric     string   `json:"metric"`     // 可选指标名过滤。
}

// MetricPoint 表示原始点或聚合桶；聚合点的 Value 是平均值。
type MetricPoint struct {
	Time    time.Time `json:"time"`    // 原始采样时间或聚合桶起点。
	Value   float64   `json:"value"`   // 原始值或聚合平均值。
	Min     float64   `json:"min"`     // 桶内最小值。
	Max     float64   `json:"max"`     // 桶内最大值。
	Last    float64   `json:"last"`    // 桶内最后值。
	Samples int64     `json:"samples"` // 桶内样本数，原始点固定为 1。
}

// MetricSeries 按会话、维度和指标组织曲线点。
type MetricSeries struct {
	SessionID string        `json:"sessionId"` // 实例会话 ID。
	Dimension string        `json:"dimension"` // 指标维度。
	Metric    string        `json:"metric"`    // 指标名。
	Unit      string        `json:"unit"`      // 指标单位。
	Grain     string        `json:"grain"`     // raw、minute 或 hour。
	Points    []MetricPoint `json:"points"`    // 按时间升序排列的曲线点。
}

// CallQuery 是调用曲线和调用明细的筛选、分页条件。
type CallQuery struct {
	ServiceKey string `json:"serviceKey"` // 主动发现的服务标识。
	TimeRange
	SessionIDs []string `json:"sessionIds"` // 可选实例会话过滤。
	Direction  string   `json:"direction"`  // client 或 server。
	Protocol   string   `json:"protocol"`   // http 或 grpc。
	Route      string   `json:"route"`      // 归一化 HTTP 路由或 gRPC 完整方法。
	Method     string   `json:"method"`     // HTTP 方法；gRPC 时为空。
	GRPCCode   string   `json:"grpcCode"`   // 可选 gRPC code 过滤。
	StatusCode int      `json:"statusCode"` // 可选 HTTP 状态码过滤，0 表示不限。
	Limit      int      `json:"limit"`      // 明细页大小，默认 100、最大 500。
	Offset     int      `json:"offset"`     // 明细偏移量，不得为负。
}

// CallPoint 表示一个预聚合调用时间桶。
type CallPoint struct {
	Time       time.Time `json:"time"`       // 聚合桶起点。
	Count      int64     `json:"count"`      // 调用总数。
	ErrorCount int64     `json:"errorCount"` // HTTP 5xx 或非 OK gRPC 调用数。
	AverageMs  float64   `json:"averageMs"`  // 平均耗时毫秒。
	P95Ms      float64   `json:"p95Ms"`      // 固定直方图估算的 P95 毫秒。
}

// CallSeries 返回调用曲线及实际使用的聚合粒度。
type CallSeries struct {
	Grain  string      `json:"grain"`
	Points []CallPoint `json:"points"`
}

// CallRecord 是不包含正文、查询参数和凭据的调用元数据。
type CallRecord struct {
	ID            uint64    `json:"id"`            // 追加式记录 ID。
	SessionID     string    `json:"sessionId"`     // 实例会话 ID。
	Direction     string    `json:"direction"`     // client 或 server。
	Protocol      string    `json:"protocol"`      // http 或 grpc。
	Route         string    `json:"route"`         // 归一化路由或 RPC 方法。
	Method        string    `json:"method"`        // HTTP 方法。
	GRPCCode      string    `json:"grpcCode"`      // gRPC 状态码名称。
	RequestID     string    `json:"requestId"`     // 项目请求 ID，可为空。
	TraceID       string    `json:"traceId"`       // trace ID，可为空。
	StatusCode    int       `json:"statusCode"`    // HTTP 状态码。
	DurationMs    float64   `json:"durationMs"`    // 调用耗时毫秒。
	RequestBytes  int64     `json:"requestBytes"`  // Content-Length 或 protobuf 大小。
	ResponseBytes int64     `json:"responseBytes"` // 写出字节数或 protobuf 大小。
	CalledAt      time.Time `json:"calledAt"`      // 调用完成时间。
}

// DiscoverServices 扫描固定格式注册表，并仅返回 schema 版本兼容的服务。
func (q *QueryService) DiscoverServices(ctx context.Context) ([]ServiceInfo, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if time.Since(q.cachedAt) < q.cacheTTL {
		return append([]ServiceInfo(nil), q.cached...), nil
	}
	db, err := q.store()
	if err != nil {
		return nil, err
	}
	tables, err := discoverRegistryTables(ctx, db, q.cfg.Storage.Driver, q.cfg.TablePrefix)
	if err != nil {
		return nil, err
	}
	services := make([]ServiceInfo, 0, len(tables))
	for _, table := range tables {
		serviceKey, ok := serviceFromRegistryTable(q.cfg.TablePrefix, table)
		if !ok {
			continue
		}
		var row registryRow
		if err := db.WithContext(ctx).Table(table).Order("started_at DESC").Limit(1).Scan(&row).Error; err != nil || row.SchemaVersion != SchemaVersion || row.ServiceKey != serviceKey {
			continue
		}
		tables := namesFor(withService(q.cfg, serviceKey))
		if !hasTableGroup(db, tables) {
			continue
		}
		lastSeen, err := latestSample(ctx, db, tables)
		if err != nil {
			continue
		}
		services = append(services, ServiceInfo{ServiceKey: serviceKey, DisplayName: row.DisplayName, SchemaVersion: row.SchemaVersion, LastSeenAt: lastSeen})
	}
	sort.Slice(services, func(i, j int) bool { return services[i].ServiceKey < services[j].ServiceKey })
	q.cachedAt, q.cached = time.Now(), append([]ServiceInfo(nil), services...)
	return services, nil
}

// ListInstances 返回服务注册会话及根据最近采样时间推导的在线状态。
func (q *QueryService) ListInstances(ctx context.Context, serviceKey string) ([]Instance, error) {
	db, tables, err := q.serviceStore(ctx, serviceKey)
	if err != nil {
		return nil, err
	}
	var registrations []registryRow
	if err := db.WithContext(ctx).Table(tables.registry).Order("started_at DESC").Find(&registrations).Error; err != nil {
		return nil, err
	}
	instances := make([]Instance, 0, len(registrations))
	now := time.Now()
	for _, registration := range registrations {
		lastSeen, err := latestSessionSample(ctx, db, tables, registration.SessionID)
		if err != nil {
			return nil, err
		}
		interval := registration.SampleIntervalSeconds
		if interval <= 0 {
			interval = 15
		}
		instances = append(instances, Instance{SessionID: registration.SessionID, InstanceName: registration.InstanceName, Hostname: registration.Hostname, PID: registration.PID, Version: registration.Version, StartedAt: registration.StartedAt, SampleIntervalSeconds: interval, LastSeenAt: lastSeen, Online: !lastSeen.IsZero() && now.Sub(lastSeen) <= 3*time.Duration(interval)*time.Second})
	}
	return instances, nil
}

// QueryResources 查询主机或进程资源曲线，并按时间范围自动选择原始、分钟或小时粒度。
func (q *QueryService) QueryResources(ctx context.Context, query MetricQuery) ([]MetricSeries, error) {
	db, tables, err := q.serviceStore(ctx, query.ServiceKey)
	if err != nil {
		return nil, err
	}
	if err := validateRange(query.TimeRange, q.cfg.maxQueryRange()); err != nil {
		return nil, err
	}
	return queryMetrics(ctx, db, tables.resourceRaw, tables.resourceRollup, query)
}

// QueryDB 查询已注册业务数据库的健康、连接池和 PostgreSQL 扩展指标。
func (q *QueryService) QueryDB(ctx context.Context, query MetricQuery) ([]MetricSeries, error) {
	db, tables, err := q.serviceStore(ctx, query.ServiceKey)
	if err != nil {
		return nil, err
	}
	if err := validateRange(query.TimeRange, q.cfg.maxQueryRange()); err != nil {
		return nil, err
	}
	return queryDBMetrics(ctx, db, tables.dbRaw, tables.dbRollup, query)
}

// QueryCallSeries 从预聚合表合并调用次数、错误数、平均耗时和 P95。
func (q *QueryService) QueryCallSeries(ctx context.Context, query CallQuery) (CallSeries, error) {
	db, tables, err := q.serviceStore(ctx, query.ServiceKey)
	if err != nil {
		return CallSeries{}, err
	}
	if err := validateRange(query.TimeRange, q.cfg.maxQueryRange()); err != nil {
		return CallSeries{}, err
	}
	grain := "minute"
	if query.End.Sub(query.Start) > 7*24*time.Hour {
		grain = "hour"
	}
	statement := db.WithContext(ctx).Table(tables.callRollup).Where("grain = ? AND bucket_start >= ? AND bucket_start <= ?", grain, query.Start, query.End)
	statement = applyCallFilters(statement, query)
	var rows []callRollupRow
	if err := statement.Order("bucket_start ASC, sequence ASC").Find(&rows).Error; err != nil {
		return CallSeries{}, err
	}
	latest := make(map[string]callRollupRow)
	for _, row := range rows {
		key := callRollupIdentity(row)
		if current, ok := latest[key]; !ok || row.Sequence > current.Sequence {
			latest[key] = row
		}
	}
	type combined struct {
		count, errors int64
		sum           float64
		histogram     [len(histogramBounds) + 1]int64
	}
	buckets := make(map[time.Time]*combined)
	for _, row := range latest {
		value := buckets[row.BucketStart]
		if value == nil {
			value = &combined{}
			buckets[row.BucketStart] = value
		}
		value.count += row.Count
		value.errors += row.ErrorCount
		value.sum += row.DurationSum
		var histogram [len(histogramBounds) + 1]int64
		if json.Unmarshal([]byte(row.Histogram), &histogram) == nil {
			for i := range histogram {
				value.histogram[i] += histogram[i]
			}
		}
	}
	times := make([]time.Time, 0, len(buckets))
	for at := range buckets {
		times = append(times, at)
	}
	sort.Slice(times, func(i, j int) bool { return times[i].Before(times[j]) })
	result := CallSeries{Grain: grain, Points: make([]CallPoint, 0, len(times))}
	for _, at := range times {
		value := buckets[at]
		average := float64(0)
		if value.count > 0 {
			average = value.sum / float64(value.count)
		}
		result.Points = append(result.Points, CallPoint{Time: at, Count: value.count, ErrorCount: value.errors, AverageMs: average, P95Ms: percentile(value.histogram, .95)})
	}
	return result, nil
}

// ListCalls 分页返回原始调用元数据，Limit 最大为 500。
func (q *QueryService) ListCalls(ctx context.Context, query CallQuery) ([]CallRecord, error) {
	db, tables, err := q.serviceStore(ctx, query.ServiceKey)
	if err != nil {
		return nil, err
	}
	if err := validateRange(query.TimeRange, q.cfg.maxQueryRange()); err != nil {
		return nil, err
	}
	if query.Limit <= 0 {
		query.Limit = 100
	}
	if query.Limit > 500 {
		query.Limit = 500
	}
	if query.Offset < 0 {
		query.Offset = 0
	}
	statement := db.WithContext(ctx).Table(tables.callRaw).Where("called_at >= ? AND called_at <= ?", query.Start, query.End)
	statement = applyCallFilters(statement, query)
	var rows []callRawRow
	if err := statement.Order("called_at DESC").Limit(query.Limit).Offset(query.Offset).Find(&rows).Error; err != nil {
		return nil, err
	}
	result := make([]CallRecord, 0, len(rows))
	for _, row := range rows {
		result = append(result, CallRecord{ID: row.ID, SessionID: row.SessionID, Direction: row.Direction, Protocol: row.Protocol, Route: row.Route, Method: row.Method, StatusCode: row.StatusCode, GRPCCode: row.GRPCCode, DurationMs: row.DurationMs, RequestBytes: row.RequestBytes, ResponseBytes: row.ResponseBytes, RequestID: row.RequestID, TraceID: row.TraceID, CalledAt: row.CalledAt})
	}
	return result, nil
}

func (q *QueryService) store() (*gorm.DB, error) {
	db := q.manager.currentDB()
	if db == nil {
		return nil, ErrStoreUnavailable
	}
	return db, nil
}

// MaxQueryRange 返回此监控库配置允许的单次查询最大时间窗口。
func (q *QueryService) MaxQueryRange() time.Duration { return q.cfg.maxQueryRange() }
func (q *QueryService) serviceStore(ctx context.Context, serviceKey string) (*gorm.DB, tableNames, error) {
	services, err := q.DiscoverServices(ctx)
	if err != nil {
		return nil, tableNames{}, err
	}
	for _, service := range services {
		if service.ServiceKey == serviceKey {
			db := q.manager.currentDB()
			if db == nil {
				return nil, tableNames{}, ErrStoreUnavailable
			}
			return db, namesFor(withService(q.cfg, serviceKey)), nil
		}
	}
	return nil, tableNames{}, fmt.Errorf("%w: %s", ErrServiceNotFound, serviceKey)
}
func withService(cfg Config, service string) Config { cfg.ServiceKey = service; return cfg }

func discoverRegistryTables(ctx context.Context, db *gorm.DB, driver, prefix string) ([]string, error) {
	pattern := prefix + "%_registry"
	var rows []struct {
		TableName string `gorm:"column:table_name"`
	}
	var result *gorm.DB
	switch driver {
	case "sqlite":
		result = db.WithContext(ctx).Raw("SELECT name AS table_name FROM sqlite_master WHERE type='table' AND name LIKE ?", pattern).Scan(&rows)
	case "postgres":
		result = db.WithContext(ctx).Raw("SELECT table_name FROM information_schema.tables WHERE table_schema=current_schema() AND table_name LIKE ?", pattern).Scan(&rows)
	case "mysql":
		result = db.WithContext(ctx).Raw("SELECT table_name FROM information_schema.tables WHERE table_schema=DATABASE() AND table_name LIKE ?", pattern).Scan(&rows)
	default:
		return nil, fmt.Errorf("unsupported monitor driver %q", driver)
	}
	if result.Error != nil {
		return nil, result.Error
	}
	names := make([]string, 0, len(rows))
	for _, row := range rows {
		names = append(names, row.TableName)
	}
	return names, nil
}

func serviceFromRegistryTable(prefix, table string) (string, bool) {
	if !strings.HasPrefix(table, prefix) || !strings.HasSuffix(table, "_registry") {
		return "", false
	}
	service := strings.TrimSuffix(strings.TrimPrefix(table, prefix), "_registry")
	return service, identifierPattern.MatchString(service)
}
func hasTableGroup(db *gorm.DB, tables tableNames) bool {
	for _, table := range []string{tables.registry, tables.resourceRaw, tables.resourceRollup, tables.dbRaw, tables.dbRollup, tables.callRaw, tables.callRollup} {
		if !db.Migrator().HasTable(table) {
			return false
		}
	}
	return true
}

func latestSample(ctx context.Context, db *gorm.DB, tables tableNames) (time.Time, error) {
	var at time.Time
	err := db.WithContext(ctx).Table(tables.resourceRaw).Select("sampled_at").Order("sampled_at DESC").Limit(1).Scan(&at).Error
	return at, err
}
func latestSessionSample(ctx context.Context, db *gorm.DB, tables tableNames, session string) (time.Time, error) {
	var at time.Time
	err := db.WithContext(ctx).Table(tables.resourceRaw).Where("session_id = ?", session).Select("sampled_at").Order("sampled_at DESC").Limit(1).Scan(&at).Error
	return at, err
}
func validateRange(value TimeRange, maxRange time.Duration) error {
	if value.Start.IsZero() || value.End.IsZero() || !value.Start.Before(value.End) {
		return fmt.Errorf("%w: start must be before end", ErrInvalidQuery)
	}
	if maxRange <= 0 || value.End.Sub(value.Start) > maxRange {
		return fmt.Errorf("%w: range exceeds configured limit", ErrInvalidQuery)
	}
	return nil
}

func queryMetrics(ctx context.Context, db *gorm.DB, rawTable, rollupTable string, query MetricQuery) ([]MetricSeries, error) {
	if query.End.Sub(query.Start) <= 6*time.Hour {
		statement := db.WithContext(ctx).Table(rawTable).Where("sampled_at >= ? AND sampled_at <= ?", query.Start, query.End)
		statement = applyMetricFilters(statement, query, "scope")
		var rows []resourceRawRow
		if err := statement.Order("sampled_at ASC").Find(&rows).Error; err != nil {
			return nil, err
		}
		return rawResourceSeries(rows), nil
	}
	return queryMetricRollups(ctx, db, rollupTable, query)
}
func queryDBMetrics(ctx context.Context, db *gorm.DB, rawTable, rollupTable string, query MetricQuery) ([]MetricSeries, error) {
	if query.End.Sub(query.Start) <= 6*time.Hour {
		statement := db.WithContext(ctx).Table(rawTable).Where("sampled_at >= ? AND sampled_at <= ?", query.Start, query.End)
		statement = applyMetricFilters(statement, query, "name")
		var rows []dbRawRow
		if err := statement.Order("sampled_at ASC").Find(&rows).Error; err != nil {
			return nil, err
		}
		series := make(map[string]*MetricSeries)
		for _, row := range rows {
			appendSeriesPoint(series, row.SessionID, row.Name, row.Metric, row.Unit, "raw", MetricPoint{Time: row.SampledAt, Value: row.Value, Min: row.Value, Max: row.Value, Last: row.Value, Samples: 1})
		}
		return sortedSeries(series), nil
	}
	return queryMetricRollups(ctx, db, rollupTable, query)
}
func queryMetricRollups(ctx context.Context, db *gorm.DB, table string, query MetricQuery) ([]MetricSeries, error) {
	grain := "minute"
	if query.End.Sub(query.Start) > 7*24*time.Hour {
		grain = "hour"
	}
	statement := db.WithContext(ctx).Table(table).Where("grain = ? AND bucket_start >= ? AND bucket_start <= ?", grain, query.Start, query.End)
	statement = applyMetricFilters(statement, query, "dimension")
	var rows []metricRollupRow
	if err := statement.Order("bucket_start ASC, sequence ASC").Find(&rows).Error; err != nil {
		return nil, err
	}
	latest := make(map[string]metricRollupRow)
	for _, row := range rows {
		key := fmt.Sprintf("%s\x00%s\x00%s\x00%d", row.SessionID, row.Dimension, row.Metric, row.BucketStart.Unix())
		if current, ok := latest[key]; !ok || row.Sequence > current.Sequence {
			latest[key] = row
		}
	}
	series := make(map[string]*MetricSeries)
	for _, row := range latest {
		average := float64(0)
		if row.SampleCount > 0 {
			average = row.Sum / float64(row.SampleCount)
		}
		appendSeriesPoint(series, row.SessionID, row.Dimension, row.Metric, row.Unit, grain, MetricPoint{Time: row.BucketStart, Value: average, Min: row.Min, Max: row.Max, Last: row.Last, Samples: row.SampleCount})
	}
	return sortedSeries(series), nil
}
func applyMetricFilters(db *gorm.DB, query MetricQuery, dimensionColumn string) *gorm.DB {
	if len(query.SessionIDs) > 0 {
		db = db.Where("session_id IN ?", query.SessionIDs)
	}
	if query.Dimension != "" {
		db = db.Where(dimensionColumn+" = ?", query.Dimension)
	}
	if query.Metric != "" {
		db = db.Where("metric = ?", query.Metric)
	}
	return db
}
func rawResourceSeries(rows []resourceRawRow) []MetricSeries {
	series := make(map[string]*MetricSeries)
	for _, row := range rows {
		appendSeriesPoint(series, row.SessionID, row.Scope, row.Metric, row.Unit, "raw", MetricPoint{Time: row.SampledAt, Value: row.Value, Min: row.Value, Max: row.Value, Last: row.Value, Samples: 1})
	}
	return sortedSeries(series)
}
func appendSeriesPoint(series map[string]*MetricSeries, session, dimension, metric, unit, grain string, point MetricPoint) {
	key := session + "\x00" + dimension + "\x00" + metric
	value := series[key]
	if value == nil {
		value = &MetricSeries{SessionID: session, Dimension: dimension, Metric: metric, Unit: unit, Grain: grain}
		series[key] = value
	}
	value.Points = append(value.Points, point)
}
func sortedSeries(values map[string]*MetricSeries) []MetricSeries {
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	rows := make([]MetricSeries, 0, len(keys))
	for _, key := range keys {
		sort.Slice(values[key].Points, func(i, j int) bool { return values[key].Points[i].Time.Before(values[key].Points[j].Time) })
		rows = append(rows, *values[key])
	}
	return rows
}
func applyCallFilters(db *gorm.DB, query CallQuery) *gorm.DB {
	if len(query.SessionIDs) > 0 {
		db = db.Where("session_id IN ?", query.SessionIDs)
	}
	for column, value := range map[string]string{"direction": query.Direction, "protocol": query.Protocol, "route": query.Route, "method": query.Method, "grpc_code": query.GRPCCode} {
		if value != "" {
			db = db.Where(column+" = ?", value)
		}
	}
	if query.StatusCode != 0 {
		db = db.Where("status_code = ?", query.StatusCode)
	}
	return db
}
func callRollupIdentity(row callRollupRow) string {
	return fmt.Sprintf("%s\x00%s\x00%s\x00%s\x00%s\x00%d\x00%s\x00%d", row.SessionID, row.Direction, row.Protocol, row.Route, row.Method, row.StatusCode, row.GRPCCode, row.BucketStart.Unix())
}
func percentile(histogram [len(histogramBounds) + 1]int64, percentile float64) float64 {
	var total int64
	for _, count := range histogram {
		total += count
	}
	if total == 0 {
		return 0
	}
	target := int64(float64(total) * percentile)
	if target < 1 {
		target = 1
	}
	var seen int64
	for i, count := range histogram {
		seen += count
		if seen >= target {
			if i < len(histogramBounds) {
				return histogramBounds[i]
			}
			return histogramBounds[len(histogramBounds)-1]
		}
	}
	return 0
}
