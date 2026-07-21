package monitor

import (
	"context"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rs/xid"
	"github.com/shirou/gopsutil/v4/process"
	"gorm.io/gorm"
)

type queuedEvent struct{ call *callRawRow }
type registeredDB struct {
	name string
	db   *gorm.DB
}

// Manager 管理监控存储、采集器和非阻塞调用事件队列。
type Manager struct {
	cfg       Config
	tables    tableNames
	sessionID string
	startedAt time.Time
	hostname  string
	process   *process.Process
	events    chan queuedEvent
	dropped   atomic.Uint64
	options   managerOptions

	mu                  sync.RWMutex
	db                  *gorm.DB
	businessDBs         map[string]*gorm.DB
	registrationWritten bool
	sampleMu            sync.Mutex
	previous            sampleCounters
	started             bool
	cancel              context.CancelFunc
	done                chan struct{}
}

// New 校验配置并创建 Manager；数据库连接在 Start 后后台建立，存储离线不会阻止业务启动。
func New(cfg Config, options ...Option) (*Manager, error) {
	normalized, err := normalizeConfig(cfg)
	if err != nil {
		return nil, err
	}
	hostname, _ := os.Hostname()
	instance := normalized.InstanceName
	if instance == "" && normalized.Enabled {
		instance = fmt.Sprintf("%s-%d", hostname, os.Getpid())
	}
	normalized.InstanceName = instance
	proc, _ := process.NewProcess(int32(os.Getpid()))
	capacity := 1
	if normalized.Enabled {
		capacity = normalized.Queue.Capacity
	}
	managerOptions := defaultManagerOptions()
	for _, option := range options {
		if option != nil {
			option(&managerOptions)
		}
	}
	return &Manager{cfg: normalized, tables: namesFor(normalized), sessionID: xid.New().String(), startedAt: time.Now(), hostname: hostname, process: proc, events: make(chan queuedEvent, capacity), businessDBs: make(map[string]*gorm.DB), done: make(chan struct{}), options: managerOptions}, nil
}

// NewWithPrimary creates a Manager after resolving empty monitor storage fields
// against the host application's primary database configuration.
func NewWithPrimary(cfg Config, primary DatabaseConfig, options ...Option) (*Manager, error) {
	return New(cfg.WithPrimaryStorage(primary), options...)
}

// Start 启动后台监控；重复调用不会创建第二套任务。
func (m *Manager) Start(ctx context.Context) {
	if !m.cfg.Enabled {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	m.mu.Lock()
	if m.started {
		m.mu.Unlock()
		return
	}
	m.started = true
	runCtx, cancel := context.WithCancel(ctx)
	m.cancel = cancel
	m.mu.Unlock()
	go m.runSafely(runCtx)
}

func (m *Manager) runSafely(ctx context.Context) {
	defer func() {
		if recovered := recover(); recovered != nil {
			m.options.logger.ErrorContext(ctx, "monitor manager panicked", "service", m.cfg.ServiceKey, "panic", recovered)
		}
	}()
	m.run(ctx)
}

// Close 停止后台任务并在调用方 deadline 内刷新已入队事件。
func (m *Manager) Close(ctx context.Context) error {
	if !m.cfg.Enabled {
		return nil
	}
	m.mu.RLock()
	cancel, started := m.cancel, m.started
	done := m.done
	m.mu.RUnlock()
	if !started {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if cancel != nil {
		cancel()
	}
	select {
	case <-done:
		m.mu.Lock()
		db := m.db
		m.db = nil
		m.mu.Unlock()
		return closeStore(db)
	case <-ctx.Done():
		return ctx.Err()
	}
}

// RegisterGORM 注册需要采集连接池和健康状态的业务数据库。同名注册会替换旧值。
func (m *Manager) RegisterGORM(name string, db *gorm.DB) {
	if db == nil {
		return
	}
	if !identifierPattern.MatchString(name) || len(name) > 64 {
		m.options.logger.ErrorContext(context.Background(), "monitor ignored invalid database registration", "name", name, "service", m.cfg.ServiceKey)
		return
	}
	m.mu.Lock()
	m.businessDBs[name] = db
	m.mu.Unlock()
}

// QueryService 返回读取独立监控库的查询服务，查询期间会读取 Manager 当前连接。
func (m *Manager) QueryService() *QueryService {
	return &QueryService{manager: m, cfg: m.cfg, cacheTTL: time.Minute}
}

// DroppedEvents returns the total number of samples and call events discarded
// because storage was offline or the bounded queue was full.
func (m *Manager) DroppedEvents() uint64 { return m.dropped.Load() }

func (m *Manager) run(ctx context.Context) {
	defer func() {
		m.mu.Lock()
		db := m.db
		m.db = nil
		m.mu.Unlock()
		_ = closeStore(db)
		close(m.done)
	}()
	resourceTicker := time.NewTicker(m.cfg.interval())
	defer resourceTicker.Stop()
	flushTicker := time.NewTicker(m.cfg.flushInterval())
	defer flushTicker.Stop()
	retentionTicker := time.NewTicker(24 * time.Hour)
	defer retentionTicker.Stop()
	pgTicker := time.NewTicker(time.Duration(m.cfg.PostgreSQL.IntervalSeconds) * time.Second)
	defer pgTicker.Stop()
	agg := newAggregator()
	var calls []callRawRow
	nextConnect := time.Time{}
	backoff := time.Second
	connect := func() {
		if m.currentDB() != nil || time.Now().Before(nextConnect) {
			return
		}
		if err := m.connect(ctx); err != nil {
			m.options.logger.ErrorContext(ctx, "monitor storage unavailable", "service", m.cfg.ServiceKey, "err", err)
			nextConnect = time.Now().Add(backoff)
			if backoff < time.Minute {
				backoff *= 2
				if backoff > time.Minute {
					backoff = time.Minute
				}
			}
			return
		}
		backoff = time.Second
	}
	connect()
	for {
		select {
		case <-ctx.Done():
			for {
				select {
				case event := <-m.events:
					calls = m.appendPendingCall(calls, event, agg)
				default:
					m.flush(context.Background(), calls, agg)
					return
				}
			}
		case event := <-m.events:
			calls = m.appendPendingCall(calls, event, agg)
			if len(calls) >= m.cfg.Queue.BatchSize {
				connect()
				if m.flush(ctx, calls, agg) {
					calls = calls[:0]
				}
			}
		case now := <-resourceTicker.C:
			connect()
			resources := m.collectResources(now)
			dbs := m.collectDB(ctx, now, false)
			m.persistSamples(ctx, resources, dbs, agg)
		case now := <-pgTicker.C:
			if m.cfg.PostgreSQL.Enabled {
				m.persistSamples(ctx, nil, m.collectDB(ctx, now, true), agg)
			}
		case <-flushTicker.C:
			connect()
			if m.flush(ctx, calls, agg) {
				calls = calls[:0]
			}
		case now := <-retentionTicker.C:
			m.cleanup(ctx, now)
		}
	}
}

func appendCall(calls []callRawRow, event queuedEvent, agg *aggregator) []callRawRow {
	if event.call == nil {
		return calls
	}
	calls = append(calls, *event.call)
	agg.addCall(*event.call)
	return calls
}

// appendPendingCall 将等待写入的调用事件限制在配置容量内，避免监控库离线时影响业务进程内存。
func (m *Manager) appendPendingCall(calls []callRawRow, event queuedEvent, agg *aggregator) []callRawRow {
	if event.call == nil {
		return calls
	}
	if len(calls) >= m.cfg.Queue.Capacity {
		m.dropped.Add(1)
		return calls
	}
	return appendCall(calls, event, agg)
}

func (m *Manager) connect(ctx context.Context) error {
	db, err := m.options.storageOpener(ctx, m.cfg)
	if err != nil {
		return err
	}
	if m.cfg.Migration.Enabled {
		if err := migrateStore(ctx, db, m.tables); err != nil {
			_ = closeStore(db)
			return err
		}
	}
	if !db.Migrator().HasTable(m.tables.registry) {
		_ = closeStore(db)
		return fmt.Errorf("monitor tables are missing and migration is disabled")
	}
	m.mu.RLock()
	registered := m.registrationWritten
	m.mu.RUnlock()
	if !registered {
		row := registryRow{SessionID: m.sessionID, ServiceKey: m.cfg.ServiceKey, DisplayName: m.cfg.DisplayName, InstanceName: m.cfg.InstanceName, Hostname: m.hostname, PID: os.Getpid(), Version: m.cfg.Version, SchemaVersion: SchemaVersion, SampleIntervalSeconds: m.cfg.IntervalSeconds, StartedAt: m.startedAt, CreatedAt: time.Now()}
		if err := db.WithContext(ctx).Table(m.tables.registry).Create(&row).Error; err != nil {
			_ = closeStore(db)
			return fmt.Errorf("register monitor instance: %w", err)
		}
	}
	m.mu.Lock()
	m.registrationWritten = true
	old := m.db
	m.db = db
	m.mu.Unlock()
	_ = closeStore(old)
	return nil
}

func (m *Manager) currentDB() *gorm.DB { m.mu.RLock(); defer m.mu.RUnlock(); return m.db }

func (m *Manager) enqueue(call callRawRow) {
	if !m.cfg.Enabled {
		return
	}
	call.SessionID = m.sessionID
	call.CreatedAt = time.Now()
	select {
	case m.events <- queuedEvent{call: &call}:
	default:
		m.dropped.Add(1)
	}
}

func (m *Manager) persistSamples(ctx context.Context, resources []resourceRawRow, dbRows []dbRawRow, agg *aggregator) {
	db := m.currentDB()
	if db == nil {
		m.dropped.Add(uint64(len(resources) + len(dbRows)))
		return
	}
	now := time.Now()
	for i := range resources {
		resources[i].SessionID = m.sessionID
		resources[i].CreatedAt = now
		agg.addMetric(m.sessionID, resources[i].Scope, resources[i].Metric, resources[i].Unit, resources[i].Value, resources[i].SampledAt)
	}
	for i := range dbRows {
		dbRows[i].SessionID = m.sessionID
		dbRows[i].CreatedAt = now
		agg.addMetric(m.sessionID, dbRows[i].Name, dbRows[i].Metric, dbRows[i].Unit, dbRows[i].Value, dbRows[i].SampledAt)
	}
	if len(resources) > 0 && db.WithContext(ctx).Table(m.tables.resourceRaw).CreateInBatches(resources, m.cfg.Queue.BatchSize).Error != nil {
		m.invalidateDB(db)
		m.dropped.Add(uint64(len(resources)))
		return
	}
	if len(dbRows) > 0 && db.WithContext(ctx).Table(m.tables.dbRaw).CreateInBatches(dbRows, m.cfg.Queue.BatchSize).Error != nil {
		m.invalidateDB(db)
		m.dropped.Add(uint64(len(dbRows)))
	}
}

func (m *Manager) flush(ctx context.Context, calls []callRawRow, agg *aggregator) bool {
	db := m.currentDB()
	if db == nil {
		return false
	}
	writeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	metrics, callRollups := agg.snapshots(time.Now())
	resourceRollups, dbRollups := splitRollups(metrics)
	err := db.WithContext(writeCtx).Transaction(func(tx *gorm.DB) error {
		if len(calls) > 0 {
			if err := tx.Table(m.tables.callRaw).CreateInBatches(calls, m.cfg.Queue.BatchSize).Error; err != nil {
				return err
			}
		}
		for _, batch := range []struct {
			table string
			value any
			size  int
		}{{m.tables.resourceRollup, resourceRollups, len(resourceRollups)}, {m.tables.dbRollup, dbRollups, len(dbRollups)}, {m.tables.callRollup, callRollups, len(callRollups)}} {
			if batch.size > 0 {
				if err := tx.Table(batch.table).CreateInBatches(batch.value, m.cfg.Queue.BatchSize).Error; err != nil {
					return err
				}
			}
		}
		return nil
	})
	if err != nil {
		m.invalidateDB(db)
		return false
	}
	agg.markPersisted()
	agg.discardClosed(time.Now())
	return true
}

func splitRollups(rows []metricRollupRow) (resources, dbRows []metricRollupRow) {
	for _, row := range rows {
		if row.Dimension == "host" || row.Dimension == "process" {
			resources = append(resources, row)
		} else {
			dbRows = append(dbRows, row)
		}
	}
	return
}

func (m *Manager) invalidateDB(db *gorm.DB) {
	m.mu.Lock()
	if m.db == db {
		m.db = nil
	}
	m.mu.Unlock()
	_ = closeStore(db)
}

func (m *Manager) cleanup(ctx context.Context, now time.Time) {
	db := m.currentDB()
	if db == nil {
		return
	}
	targets := []struct {
		table, column string
		before        time.Time
	}{
		{m.tables.resourceRaw, "sampled_at", now.AddDate(0, 0, -m.cfg.Retention.RawDays)}, {m.tables.dbRaw, "sampled_at", now.AddDate(0, 0, -m.cfg.Retention.RawDays)}, {m.tables.callRaw, "called_at", now.AddDate(0, 0, -m.cfg.Retention.RawDays)},
	}
	for _, table := range []string{m.tables.resourceRollup, m.tables.dbRollup, m.tables.callRollup} {
		if err := db.WithContext(ctx).Table(table).Where("(grain = ? AND bucket_start < ?) OR (grain = ? AND bucket_start < ?)", "minute", now.AddDate(0, 0, -m.cfg.Retention.MinuteDays), "hour", now.AddDate(0, 0, -m.cfg.Retention.HourDays)).Delete(&metricRollupRow{}).Error; err != nil {
			m.options.logger.ErrorContext(ctx, "monitor retention cleanup failed", "table", table, "err", err)
		}
	}
	for _, target := range targets {
		if err := db.WithContext(ctx).Table(target.table).Where(target.column+" < ?", target.before).Delete(&resourceRawRow{}).Error; err != nil {
			m.options.logger.ErrorContext(ctx, "monitor retention cleanup failed", "table", target.table, "err", err)
		}
	}
}

func (m *Manager) registeredDBSnapshot() []registeredDB {
	m.mu.RLock()
	defer m.mu.RUnlock()
	rows := make([]registeredDB, 0, len(m.businessDBs))
	for name, db := range m.businessDBs {
		rows = append(rows, registeredDB{name, db})
	}
	return rows
}
