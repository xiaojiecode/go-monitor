package monitor

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"

	"gorm.io/driver/mysql"
	"gorm.io/driver/postgres"
	"gorm.io/driver/sqlite"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

type storageOpener func(context.Context, Config) (*gorm.DB, error)

func openStore(ctx context.Context, cfg Config) (*gorm.DB, error) {
	var dialector gorm.Dialector
	switch cfg.Storage.Driver {
	case "sqlite":
		dialector = sqlite.Open(cfg.Storage.DSN)
	case "postgres":
		dialector = postgres.Open(cfg.Storage.DSN)
	case "mysql":
		dialector = mysql.Open(cfg.Storage.DSN)
	default:
		return nil, fmt.Errorf("unsupported monitor driver %q", cfg.Storage.Driver)
	}
	db, err := gorm.Open(dialector, &gorm.Config{
		Logger: logger.Default.LogMode(logger.Silent), DisableAutomaticPing: true,
		SkipDefaultTransaction: true, CreateBatchSize: cfg.Queue.BatchSize,
	})
	if err != nil {
		return nil, err
	}
	sqlDB, err := db.DB()
	if err != nil {
		return nil, err
	}
	configurePool(sqlDB, cfg.Storage.Pool)
	pingCtx, cancel := context.WithTimeout(ctx, time.Duration(cfg.Storage.Pool.PingTimeoutSeconds)*time.Second)
	defer cancel()
	if err := sqlDB.PingContext(pingCtx); err != nil {
		_ = sqlDB.Close()
		return nil, err
	}
	if cfg.Storage.Driver == "sqlite" {
		for _, statement := range []string{"PRAGMA journal_mode=WAL", "PRAGMA busy_timeout=5000"} {
			if err := db.WithContext(ctx).Exec(statement).Error; err != nil {
				_ = sqlDB.Close()
				return nil, fmt.Errorf("configure sqlite: %w", err)
			}
		}
	}
	return db, nil
}

func configurePool(db *sql.DB, cfg PoolConfig) {
	if cfg.MaxOpenConns > 0 {
		db.SetMaxOpenConns(cfg.MaxOpenConns)
	}
	if cfg.MaxIdleConns > 0 {
		db.SetMaxIdleConns(cfg.MaxIdleConns)
	}
	if cfg.ConnMaxLifetimeSeconds > 0 {
		db.SetConnMaxLifetime(time.Duration(cfg.ConnMaxLifetimeSeconds) * time.Second)
	}
	if cfg.ConnMaxIdleTimeSeconds > 0 {
		db.SetConnMaxIdleTime(time.Duration(cfg.ConnMaxIdleTimeSeconds) * time.Second)
	}
}

func migrateStore(ctx context.Context, db *gorm.DB, tables tableNames) error {
	models := []struct {
		table string
		value any
	}{
		{tables.registry, &registryRow{}}, {tables.resourceRaw, &resourceRawRow{}},
		{tables.resourceRollup, &metricRollupRow{}}, {tables.dbRaw, &dbRawRow{}},
		{tables.dbRollup, &metricRollupRow{}}, {tables.callRaw, &callRawRow{}},
		{tables.callRollup, &callRollupRow{}},
	}
	for _, model := range models {
		if err := db.WithContext(ctx).Table(model.table).AutoMigrate(model.value); err != nil {
			return fmt.Errorf("migrate monitor table %s: %w", model.table, err)
		}
	}
	return nil
}

func closeStore(db *gorm.DB) error {
	if db == nil {
		return nil
	}
	sqlDB, err := db.DB()
	if err != nil {
		return err
	}
	return sqlDB.Close()
}

func isPostgreSQL(db *gorm.DB) bool {
	return db != nil && strings.EqualFold(db.Dialector.Name(), "postgres")
}
