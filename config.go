// Package monitor 提供可嵌入业务进程的低开销系统、数据库和调用指标采集能力。
package monitor

import (
	"fmt"
	"regexp"
	"strings"
	"time"
)

const (
	// SchemaVersion 是固定表组的当前兼容版本，查询发现会跳过其他版本。
	SchemaVersion            = 1
	defaultTablePrefix       = "monitor_"
	defaultMaxQueryRangeDays = 31
)

var identifierPattern = regexp.MustCompile(`^[a-z][a-z0-9_]*$`)

// Config 是监控组件的统一配置。Enabled=false 时其余字段均可为空。
type Config struct {
	Enabled           bool             `json:",optional" yaml:"enabled"`      // 是否启用监控；关闭时其余字段不校验。
	ServiceKey        string           `json:",optional" yaml:"serviceKey"`   // 稳定服务标识，只允许小写字母、数字和下划线。
	DisplayName       string           `json:",optional" yaml:"displayName"`  // 管理后台展示名称；空值回退为 ServiceKey。
	InstanceName      string           `json:",optional" yaml:"instanceName"` // 实例展示名；空值回退为 hostname-pid。
	Version           string           `json:",optional" yaml:"version"`      // 业务进程版本，可为空。
	TablePrefix       string           `json:",optional" yaml:"tablePrefix"`  // 表名前缀，默认 monitor_。
	Storage           StorageConfig    `json:",optional" yaml:"storage"`
	IntervalSeconds   int              `json:",optional" yaml:"intervalSeconds"`   // 资源采样周期，默认 15 秒。
	MaxQueryRangeDays int              `json:",optional" yaml:"maxQueryRangeDays"` // 单次查询的最大时间窗口天数，默认 31 天。
	Queue             QueueConfig      `json:",optional" yaml:"queue"`
	Migration         MigrationConfig  `json:",optional" yaml:"migration"`
	Retention         RetentionConfig  `json:",optional" yaml:"retention"`
	PostgreSQL        PostgreSQLConfig `json:",optional" yaml:"postgresql"`
	Exclude           ExcludeConfig    `json:",optional" yaml:"exclude"`
}

// StorageConfig 描述独立监控数据库；Driver 支持 sqlite、postgres、mysql。
type StorageConfig struct {
	Driver string     `json:",optional" yaml:"driver"` // sqlite、postgres 或 mysql。
	DSN    string     `json:",optional" yaml:"dsn"`    // 独立监控数据库 DSN，不应包含在日志中。
	Pool   PoolConfig `json:",optional" yaml:"pool"`   // 独立连接池配置。
}

// DatabaseConfig describes a host database that monitor storage may inherit.
// Credentials remain runtime values and should never be committed to source control.
type DatabaseConfig struct {
	Driver string     `json:",optional" yaml:"driver"`
	DSN    string     `json:",optional" yaml:"dsn"`
	Pool   PoolConfig `json:",optional" yaml:"pool"`
}

// ResolveStorage makes an explicit monitor storage configuration inherit missing
// driver, DSN and pool values from the host database configuration.
func ResolveStorage(storage StorageConfig, primary DatabaseConfig) StorageConfig {
	if strings.TrimSpace(storage.Driver) == "" {
		storage.Driver = primary.Driver
	}
	if strings.TrimSpace(storage.DSN) == "" {
		storage.DSN = primary.DSN
	}
	if storage.Pool == (PoolConfig{}) {
		storage.Pool = primary.Pool
	}
	return storage
}

// WithPrimaryStorage resolves monitor storage against the host's primary DB.
func (c Config) WithPrimaryStorage(primary DatabaseConfig) Config {
	c.Storage = ResolveStorage(c.Storage, primary)
	return c
}

// PoolConfig 控制独立监控数据库的 database/sql 连接池，0 表示沿用驱动默认值。
type PoolConfig struct {
	MaxOpenConns           int `json:",optional" yaml:"maxOpenConns"`           // 最大打开连接数。
	MaxIdleConns           int `json:",optional" yaml:"maxIdleConns"`           // 最大空闲连接数。
	ConnMaxLifetimeSeconds int `json:",optional" yaml:"connMaxLifetimeSeconds"` // 单连接最长生命周期秒数。
	ConnMaxIdleTimeSeconds int `json:",optional" yaml:"connMaxIdleTimeSeconds"` // 单连接最长空闲秒数。
	PingTimeoutSeconds     int `json:",optional" yaml:"pingTimeoutSeconds"`     // 监控库连接探活超时，默认 2 秒。
}

// QueueConfig 控制调用事件的有界队列和批量刷新行为。
type QueueConfig struct {
	Capacity             int `json:",optional" yaml:"capacity"`             // 有界事件队列容量，默认 4096。
	BatchSize            int `json:",optional" yaml:"batchSize"`            // 单次批量写入上限，默认 200。
	FlushIntervalSeconds int `json:",optional" yaml:"flushIntervalSeconds"` // 批量刷新周期，默认 2 秒。
}

// MigrationConfig 控制固定表组的幂等迁移。
type MigrationConfig struct {
	Enabled bool `json:",optional" yaml:"enabled"` // 是否在连接成功后幂等创建固定表组。
}

// RetentionConfig 定义三种存储粒度的保留天数。
type RetentionConfig struct {
	RawDays    int `json:",optional" yaml:"rawDays"`    // 原始数据保留天数，默认 7 天。
	MinuteDays int `json:",optional" yaml:"minuteDays"` // 分钟聚合保留天数，默认 90 天。
	HourDays   int `json:",optional" yaml:"hourDays"`   // 小时聚合保留天数，默认 730 天。
}

// PostgreSQLConfig 控制业务 PostgreSQL 统计视图的扩展采集。
type PostgreSQLConfig struct {
	Enabled         bool `json:",optional" yaml:"enabled"`         // 对已注册 PostgreSQL 业务库采集只读统计视图。
	IntervalSeconds int  `json:",optional" yaml:"intervalSeconds"` // 扩展统计采样周期，默认 60 秒。
	QueryTimeoutMs  int  `json:",optional" yaml:"queryTimeoutMs"`  // 单次只读统计查询超时，默认 500ms。
}

// ExcludeConfig 定义无需记录的 HTTP 路由和 gRPC 方法。
type ExcludeConfig struct {
	HTTPPaths   []string `json:",optional" yaml:"httpPaths"`   // 精确路径或以 * 结尾的路径前缀。
	GRPCMethods []string `json:",optional" yaml:"grpcMethods"` // 精确方法或以 * 结尾的方法前缀。
}

func normalizeConfig(cfg Config) (Config, error) {
	if !cfg.Enabled {
		return cfg, nil
	}
	cfg.ServiceKey = strings.TrimSpace(cfg.ServiceKey)
	cfg.TablePrefix = strings.TrimSpace(cfg.TablePrefix)
	if cfg.TablePrefix == "" {
		cfg.TablePrefix = defaultTablePrefix
	}
	if !identifierPattern.MatchString(cfg.ServiceKey) {
		return Config{}, fmt.Errorf("monitor serviceKey %q must match %s", cfg.ServiceKey, identifierPattern.String())
	}
	if !identifierPattern.MatchString(cfg.TablePrefix) {
		return Config{}, fmt.Errorf("monitor tablePrefix %q must match %s", cfg.TablePrefix, identifierPattern.String())
	}
	if len(cfg.TablePrefix+cfg.ServiceKey+"_resource_rollup") > 63 {
		return Config{}, fmt.Errorf("monitor generated table name exceeds PostgreSQL 63-byte identifier limit")
	}
	cfg.Storage.Driver = normalizeDriver(cfg.Storage.Driver)
	if cfg.Storage.Driver == "" {
		return Config{}, fmt.Errorf("monitor storage driver must be sqlite, postgres, or mysql")
	}
	if strings.TrimSpace(cfg.Storage.DSN) == "" {
		return Config{}, fmt.Errorf("monitor storage dsn is required")
	}
	if err := validateNonNegative(cfg); err != nil {
		return Config{}, err
	}
	if len(cfg.DisplayName) > 128 || len(cfg.InstanceName) > 128 || len(cfg.Version) > 128 {
		return Config{}, fmt.Errorf("monitor displayName, instanceName, and version must not exceed 128 bytes")
	}
	if cfg.DisplayName == "" {
		cfg.DisplayName = cfg.ServiceKey
	}
	if cfg.IntervalSeconds == 0 {
		cfg.IntervalSeconds = 15
	}
	if cfg.MaxQueryRangeDays == 0 {
		cfg.MaxQueryRangeDays = defaultMaxQueryRangeDays
	}
	if cfg.Queue.Capacity == 0 {
		cfg.Queue.Capacity = 4096
	}
	if cfg.Queue.BatchSize == 0 {
		cfg.Queue.BatchSize = 200
	}
	if cfg.Queue.FlushIntervalSeconds == 0 {
		cfg.Queue.FlushIntervalSeconds = 2
	}
	if cfg.Retention.RawDays == 0 {
		cfg.Retention.RawDays = 7
	}
	if cfg.Retention.MinuteDays == 0 {
		cfg.Retention.MinuteDays = 90
	}
	if cfg.Retention.HourDays == 0 {
		cfg.Retention.HourDays = 730
	}
	if cfg.PostgreSQL.IntervalSeconds == 0 {
		cfg.PostgreSQL.IntervalSeconds = 60
	}
	if cfg.PostgreSQL.QueryTimeoutMs == 0 {
		cfg.PostgreSQL.QueryTimeoutMs = 500
	}
	if cfg.Storage.Pool.PingTimeoutSeconds == 0 {
		cfg.Storage.Pool.PingTimeoutSeconds = 2
	}
	if cfg.Queue.BatchSize > cfg.Queue.Capacity {
		cfg.Queue.BatchSize = cfg.Queue.Capacity
	}
	return cfg, nil
}

func validateNonNegative(cfg Config) error {
	values := map[string]int{
		"intervalSeconds":             cfg.IntervalSeconds,
		"maxQueryRangeDays":           cfg.MaxQueryRangeDays,
		"queue.capacity":              cfg.Queue.Capacity,
		"queue.batchSize":             cfg.Queue.BatchSize,
		"queue.flushIntervalSeconds":  cfg.Queue.FlushIntervalSeconds,
		"retention.rawDays":           cfg.Retention.RawDays,
		"retention.minuteDays":        cfg.Retention.MinuteDays,
		"retention.hourDays":          cfg.Retention.HourDays,
		"postgresql.intervalSeconds":  cfg.PostgreSQL.IntervalSeconds,
		"postgresql.queryTimeoutMs":   cfg.PostgreSQL.QueryTimeoutMs,
		"pool.maxOpenConns":           cfg.Storage.Pool.MaxOpenConns,
		"pool.maxIdleConns":           cfg.Storage.Pool.MaxIdleConns,
		"pool.connMaxLifetimeSeconds": cfg.Storage.Pool.ConnMaxLifetimeSeconds,
		"pool.connMaxIdleTimeSeconds": cfg.Storage.Pool.ConnMaxIdleTimeSeconds,
		"pool.pingTimeoutSeconds":     cfg.Storage.Pool.PingTimeoutSeconds,
	}
	for name, value := range values {
		if value < 0 {
			return fmt.Errorf("monitor %s must be >= 0", name)
		}
	}
	if cfg.Storage.Pool.MaxOpenConns > 0 && cfg.Storage.Pool.MaxIdleConns > cfg.Storage.Pool.MaxOpenConns {
		return fmt.Errorf("monitor pool.maxIdleConns must be <= pool.maxOpenConns")
	}
	return nil
}

func normalizeDriver(value string) string {
	switch strings.ToLower(strings.TrimSpace(value)) {
	case "sqlite", "sqlite3":
		return "sqlite"
	case "postgres", "postgresql", "pgsql":
		return "postgres"
	case "mysql":
		return "mysql"
	default:
		return ""
	}
}

func (c Config) table(suffix string) string { return c.TablePrefix + c.ServiceKey + "_" + suffix }
func (c Config) interval() time.Duration    { return time.Duration(c.IntervalSeconds) * time.Second }

// maxQueryRange 返回已校验配置对应的单次查询最大时间窗口。
func (c Config) maxQueryRange() time.Duration {
	return time.Duration(c.MaxQueryRangeDays) * 24 * time.Hour
}
func (c Config) flushInterval() time.Duration {
	return time.Duration(c.Queue.FlushIntervalSeconds) * time.Second
}
