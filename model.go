package monitor

import "time"

type registryRow struct {
	ID                    uint64    `gorm:"primaryKey;autoIncrement"`
	SessionID             string    `gorm:"size:32;not null;index"`
	ServiceKey            string    `gorm:"size:48;not null"`
	DisplayName           string    `gorm:"size:128;not null"`
	InstanceName          string    `gorm:"size:128;not null"`
	Hostname              string    `gorm:"size:255;not null"`
	PID                   int       `gorm:"not null"`
	Version               string    `gorm:"size:128"`
	SchemaVersion         int       `gorm:"not null"`
	SampleIntervalSeconds int       `gorm:"not null"`
	StartedAt             time.Time `gorm:"not null;index"`
	CreatedAt             time.Time `gorm:"not null"`
}

type resourceRawRow struct {
	ID        uint64    `gorm:"primaryKey;autoIncrement"`
	SessionID string    `gorm:"size:32;not null;index"`
	Scope     string    `gorm:"size:16;not null;index"`
	Metric    string    `gorm:"size:64;not null;index"`
	Value     float64   `gorm:"not null"`
	Unit      string    `gorm:"size:16;not null"`
	SampledAt time.Time `gorm:"not null;index"`
	CreatedAt time.Time `gorm:"not null"`
}

type dbRawRow struct {
	ID        uint64    `gorm:"primaryKey;autoIncrement"`
	SessionID string    `gorm:"size:32;not null;index"`
	Name      string    `gorm:"size:64;not null;index"`
	Metric    string    `gorm:"size:64;not null;index"`
	Value     float64   `gorm:"not null"`
	Unit      string    `gorm:"size:16;not null"`
	Success   bool      `gorm:"not null"`
	Error     string    `gorm:"size:255"`
	SampledAt time.Time `gorm:"not null;index"`
	CreatedAt time.Time `gorm:"not null"`
}

type callRawRow struct {
	ID            uint64    `gorm:"primaryKey;autoIncrement"`
	SessionID     string    `gorm:"size:32;not null;index"`
	Direction     string    `gorm:"size:8;not null;index"`
	Protocol      string    `gorm:"size:8;not null;index"`
	Route         string    `gorm:"size:255;not null;index"`
	Method        string    `gorm:"size:16;not null;index"`
	StatusCode    int       `gorm:"not null;index"`
	GRPCCode      string    `gorm:"size:32;index"`
	DurationMs    float64   `gorm:"not null"`
	RequestBytes  int64     `gorm:"not null"`
	ResponseBytes int64     `gorm:"not null"`
	RequestID     string    `gorm:"size:64;index"`
	TraceID       string    `gorm:"size:128;index"`
	CalledAt      time.Time `gorm:"not null;index"`
	CreatedAt     time.Time `gorm:"not null"`
}

type metricRollupRow struct {
	ID          uint64    `gorm:"primaryKey;autoIncrement"`
	SessionID   string    `gorm:"size:32;not null;index"`
	Dimension   string    `gorm:"size:64;not null;index"`
	Metric      string    `gorm:"size:64;not null;index"`
	Unit        string    `gorm:"size:16;not null"`
	Grain       string    `gorm:"size:8;not null;index"`
	BucketStart time.Time `gorm:"not null;index"`
	Sequence    uint64    `gorm:"not null"`
	SampleCount int64     `gorm:"not null"`
	Sum         float64   `gorm:"not null"`
	Min         float64   `gorm:"not null"`
	Max         float64   `gorm:"not null"`
	Last        float64   `gorm:"not null"`
	CreatedAt   time.Time `gorm:"not null"`
}

type callRollupRow struct {
	ID            uint64    `gorm:"primaryKey;autoIncrement"`
	SessionID     string    `gorm:"size:32;not null;index"`
	Direction     string    `gorm:"size:8;not null;index"`
	Protocol      string    `gorm:"size:8;not null;index"`
	Route         string    `gorm:"size:255;not null;index"`
	Method        string    `gorm:"size:16;not null;index"`
	StatusCode    int       `gorm:"not null;index"`
	GRPCCode      string    `gorm:"size:32;index"`
	Grain         string    `gorm:"size:8;not null;index"`
	BucketStart   time.Time `gorm:"not null;index"`
	Sequence      uint64    `gorm:"not null"`
	Count         int64     `gorm:"not null"`
	ErrorCount    int64     `gorm:"not null"`
	DurationSum   float64   `gorm:"not null"`
	DurationMin   float64   `gorm:"not null"`
	DurationMax   float64   `gorm:"not null"`
	RequestBytes  int64     `gorm:"not null"`
	ResponseBytes int64     `gorm:"not null"`
	Histogram     string    `gorm:"type:text;not null"`
	CreatedAt     time.Time `gorm:"not null"`
}

type tableNames struct{ registry, resourceRaw, resourceRollup, dbRaw, dbRollup, callRaw, callRollup string }

func namesFor(cfg Config) tableNames {
	return tableNames{
		registry: cfg.table("registry"), resourceRaw: cfg.table("resource_raw"),
		resourceRollup: cfg.table("resource_rollup"), dbRaw: cfg.table("db_raw"),
		dbRollup: cfg.table("db_rollup"), callRaw: cfg.table("call_raw"),
		callRollup: cfg.table("call_rollup"),
	}
}
