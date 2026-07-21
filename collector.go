package monitor

import (
	"context"
	"runtime"
	"strings"
	"time"

	"github.com/shirou/gopsutil/v4/cpu"
	"github.com/shirou/gopsutil/v4/disk"
	"github.com/shirou/gopsutil/v4/load"
	"github.com/shirou/gopsutil/v4/mem"
	gnet "github.com/shirou/gopsutil/v4/net"
)

type sampleCounters struct {
	at                                                       time.Time
	diskReadBytes, diskWriteBytes, diskReadOps, diskWriteOps uint64
	netRecvBytes, netSentBytes                               uint64
	processReadBytes, processWriteBytes                      uint64
	gcPauseNs                                                uint64
}

type metricValue struct {
	metric, unit string
	value        float64
}

func (m *Manager) collectResources(now time.Time) []resourceRawRow {
	rows := make([]resourceRawRow, 0, 24)
	add := func(scope string, values ...metricValue) {
		for _, value := range values {
			rows = append(rows, resourceRawRow{Scope: scope, Metric: value.metric, Value: value.value, Unit: value.unit, SampledAt: now})
		}
	}
	if percentages, err := cpu.Percent(0, false); err == nil && len(percentages) > 0 {
		add("host", metricValue{"cpu_percent", "percent", percentages[0]})
	}
	if memory, err := mem.VirtualMemory(); err == nil {
		add("host", metricValue{"memory_used_bytes", "bytes", float64(memory.Used)}, metricValue{"memory_total_bytes", "bytes", float64(memory.Total)}, metricValue{"memory_percent", "percent", memory.UsedPercent})
	}
	if swap, err := mem.SwapMemory(); err == nil {
		add("host", metricValue{"swap_used_bytes", "bytes", float64(swap.Used)}, metricValue{"swap_percent", "percent", swap.UsedPercent})
	}
	if average, err := load.Avg(); err == nil {
		add("host", metricValue{"load1", "count", average.Load1}, metricValue{"load5", "count", average.Load5}, metricValue{"load15", "count", average.Load15})
	}

	current := sampleCounters{at: now}
	if counters, err := disk.IOCounters(); err == nil {
		for _, counter := range counters {
			current.diskReadBytes += counter.ReadBytes
			current.diskWriteBytes += counter.WriteBytes
			current.diskReadOps += counter.ReadCount
			current.diskWriteOps += counter.WriteCount
		}
	}
	if counters, err := gnet.IOCounters(false); err == nil && len(counters) > 0 {
		current.netRecvBytes = counters[0].BytesRecv
		current.netSentBytes = counters[0].BytesSent
	}
	if m.process != nil {
		if percentage, err := m.process.Percent(0); err == nil {
			add("process", metricValue{"cpu_percent", "percent", percentage})
		}
		if memory, err := m.process.MemoryInfo(); err == nil {
			add("process", metricValue{"rss_bytes", "bytes", float64(memory.RSS)}, metricValue{"vms_bytes", "bytes", float64(memory.VMS)})
		}
		if threads, err := m.process.NumThreads(); err == nil {
			add("process", metricValue{"threads", "count", float64(threads)})
		}
		if io, err := m.process.IOCounters(); err == nil {
			current.processReadBytes = io.ReadBytes
			current.processWriteBytes = io.WriteBytes
		}
	}
	var memory runtime.MemStats
	runtime.ReadMemStats(&memory)
	current.gcPauseNs = memory.PauseTotalNs
	add("process", metricValue{"goroutines", "count", float64(runtime.NumGoroutine())}, metricValue{"go_heap_bytes", "bytes", float64(memory.HeapAlloc)}, metricValue{"go_heap_objects", "count", float64(memory.HeapObjects)})

	m.sampleMu.Lock()
	previous := m.previous
	m.previous = current
	m.sampleMu.Unlock()
	seconds := current.at.Sub(previous.at).Seconds()
	if !previous.at.IsZero() && seconds > 0 {
		add("host", rateMetrics(current.diskReadBytes, previous.diskReadBytes, current.diskWriteBytes, previous.diskWriteBytes, seconds, "disk_read_bytes_per_sec", "disk_write_bytes_per_sec", "bytes_per_sec")...)
		add("host", rateMetrics(current.diskReadOps, previous.diskReadOps, current.diskWriteOps, previous.diskWriteOps, seconds, "disk_read_ops_per_sec", "disk_write_ops_per_sec", "ops_per_sec")...)
		add("host", rateMetrics(current.netRecvBytes, previous.netRecvBytes, current.netSentBytes, previous.netSentBytes, seconds, "net_recv_bytes_per_sec", "net_sent_bytes_per_sec", "bytes_per_sec")...)
		add("process", rateMetrics(current.processReadBytes, previous.processReadBytes, current.processWriteBytes, previous.processWriteBytes, seconds, "io_read_bytes_per_sec", "io_write_bytes_per_sec", "bytes_per_sec")...)
		add("process", metricValue{"gc_pause_ms_per_sec", "ms_per_sec", counterRate(current.gcPauseNs, previous.gcPauseNs, seconds) / float64(time.Millisecond)})
	}
	add("process", metricValue{"monitor_dropped_total", "count", float64(m.dropped.Load())})
	return rows
}

func rateMetrics(a, previousA, b, previousB uint64, seconds float64, metricA, metricB, unit string) []metricValue {
	return []metricValue{{metricA, unit, counterRate(a, previousA, seconds)}, {metricB, unit, counterRate(b, previousB, seconds)}}
}

func counterRate(current, previous uint64, seconds float64) float64 {
	if current < previous || seconds <= 0 {
		return 0
	}
	return float64(current-previous) / seconds
}

func (m *Manager) collectDB(parent context.Context, now time.Time, postgresOnly bool) []dbRawRow {
	rows := make([]dbRawRow, 0, 32)
	for _, registered := range m.registeredDBSnapshot() {
		if postgresOnly && !isPostgreSQL(registered.db) {
			continue
		}
		sqlDB, err := registered.db.DB()
		if err != nil {
			rows = append(rows, failedDBRow(registered.name, "connection", now, err))
			continue
		}
		if !postgresOnly {
			ctx, cancel := context.WithTimeout(parent, time.Duration(m.cfg.PostgreSQL.QueryTimeoutMs)*time.Millisecond)
			started := time.Now()
			pingErr := sqlDB.PingContext(ctx)
			cancel()
			success := pingErr == nil
			rows = append(rows, dbRawRow{Name: registered.name, Metric: "ping_ms", Value: float64(time.Since(started).Microseconds()) / 1000, Unit: "ms", Success: success, Error: errorText(pingErr), SampledAt: now})
			pingOK := float64(0)
			if success {
				pingOK = 1
			}
			rows = append(rows, dbRawRow{Name: registered.name, Metric: "ping_ok", Value: pingOK, Unit: "bool", Success: success, Error: errorText(pingErr), SampledAt: now})
			stats := sqlDB.Stats()
			for _, value := range []metricValue{{"open_connections", "count", float64(stats.OpenConnections)}, {"in_use_connections", "count", float64(stats.InUse)}, {"idle_connections", "count", float64(stats.Idle)}, {"wait_count", "count", float64(stats.WaitCount)}, {"wait_duration_ms", "ms", float64(stats.WaitDuration.Microseconds()) / 1000}, {"max_idle_closed", "count", float64(stats.MaxIdleClosed)}, {"max_lifetime_closed", "count", float64(stats.MaxLifetimeClosed)}} {
				rows = append(rows, dbRawRow{Name: registered.name, Metric: value.metric, Value: value.value, Unit: value.unit, Success: success, Error: errorText(pingErr), SampledAt: now})
			}
		}
		if postgresOnly && isPostgreSQL(registered.db) {
			rows = append(rows, collectPostgresMetrics(parent, registered, now, m.cfg.PostgreSQL.QueryTimeoutMs)...)
		}
	}
	return rows
}

func collectPostgresMetrics(parent context.Context, registered registeredDB, now time.Time, timeoutMs int) []dbRawRow {
	ctx, cancel := context.WithTimeout(parent, time.Duration(timeoutMs)*time.Millisecond)
	defer cancel()
	var stats struct{ XactCommit, XactRollback, BlksRead, BlksHit, TupReturned, TupFetched, TupInserted, TupUpdated, TupDeleted, TempFiles, TempBytes, Conflicts, Deadlocks, DatabaseBytes, ActiveSessions, IdleSessions, WaitingSessions, WaitingLocks float64 }
	query := `SELECT COALESCE(d.xact_commit,0) xact_commit, COALESCE(d.xact_rollback,0) xact_rollback, COALESCE(d.blks_read,0) blks_read, COALESCE(d.blks_hit,0) blks_hit, COALESCE(d.tup_returned,0) tup_returned, COALESCE(d.tup_fetched,0) tup_fetched, COALESCE(d.tup_inserted,0) tup_inserted, COALESCE(d.tup_updated,0) tup_updated, COALESCE(d.tup_deleted,0) tup_deleted, COALESCE(d.temp_files,0) temp_files, COALESCE(d.temp_bytes,0) temp_bytes, COALESCE(d.conflicts,0) conflicts, COALESCE(d.deadlocks,0) deadlocks, pg_database_size(current_database()) database_bytes, (SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND state='active') active_sessions, (SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND state='idle') idle_sessions, (SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND wait_event IS NOT NULL) waiting_sessions, (SELECT count(*) FROM pg_locks WHERE NOT granted) waiting_locks FROM pg_stat_database d WHERE d.datname=current_database()`
	if err := registered.db.WithContext(ctx).Raw(query).Scan(&stats).Error; err != nil {
		return []dbRawRow{failedDBRow(registered.name, "postgres_stats", now, err)}
	}
	values := []metricValue{{"pg_xact_commit", "count", stats.XactCommit}, {"pg_xact_rollback", "count", stats.XactRollback}, {"pg_blks_read", "count", stats.BlksRead}, {"pg_blks_hit", "count", stats.BlksHit}, {"pg_tup_returned", "count", stats.TupReturned}, {"pg_tup_fetched", "count", stats.TupFetched}, {"pg_tup_inserted", "count", stats.TupInserted}, {"pg_tup_updated", "count", stats.TupUpdated}, {"pg_tup_deleted", "count", stats.TupDeleted}, {"pg_temp_files", "count", stats.TempFiles}, {"pg_temp_bytes", "bytes", stats.TempBytes}, {"pg_conflicts", "count", stats.Conflicts}, {"pg_deadlocks", "count", stats.Deadlocks}, {"pg_database_bytes", "bytes", stats.DatabaseBytes}, {"pg_active_sessions", "count", stats.ActiveSessions}, {"pg_idle_sessions", "count", stats.IdleSessions}, {"pg_waiting_sessions", "count", stats.WaitingSessions}, {"pg_waiting_locks", "count", stats.WaitingLocks}}
	rows := make([]dbRawRow, 0, len(values))
	for _, value := range values {
		rows = append(rows, dbRawRow{Name: registered.name, Metric: value.metric, Value: value.value, Unit: value.unit, Success: true, SampledAt: now})
	}
	return rows
}

func failedDBRow(name, metric string, now time.Time, err error) dbRawRow {
	return dbRawRow{Name: name, Metric: metric, Unit: "status", Success: false, Error: errorText(err), SampledAt: now}
}
func errorText(err error) string {
	if err == nil {
		return ""
	}
	value := strings.TrimSpace(err.Error())
	return truncate(value, 255)
}
