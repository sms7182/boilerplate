// Package database holds the GORM MySQL connection and the repositories.
package database

import (
	"context"
	"errors"
	"fmt"
	"time"

	mysqldriver "github.com/go-sql-driver/mysql"
	"go.uber.org/zap"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	gormlogger "gorm.io/gorm/logger"

	"github.com/your-org/go-boilerplate/internal/config"
)

const (
	connectAttempts = 10
	connectBackoff  = 2 * time.Second
)

// NewMySQL opens a pooled GORM connection, retrying while MySQL starts up
// (useful with docker-compose). GORM's own logs are routed through zap, so
// slow queries and errors also end up in Elasticsearch.
// It stops immediately on Ctrl+C (ctx cancelled) and on errors that a retry
// can't fix, such as a wrong password or a missing database.
func NewMySQL(ctx context.Context, cfg config.MySQLConfig, log *zap.Logger) (*gorm.DB, error) {
	gormLog := gormlogger.New(
		zap.NewStdLog(log.Named("gorm")),
		gormlogger.Config{
			SlowThreshold:             200 * time.Millisecond,
			LogLevel:                  gormlogger.Warn,
			IgnoreRecordNotFoundError: true,
		},
	)

	var lastErr error
	for attempt := 1; attempt <= connectAttempts; attempt++ {
		db, err := gorm.Open(mysql.Open(cfg.DSN()), &gorm.Config{
			Logger:         gormLog,
			TranslateError: true, // maps duplicate-key etc. to gorm.ErrDuplicatedKey
		})
		if err == nil {
			sqlDB, dbErr := db.DB()
			if dbErr == nil {
				sqlDB.SetMaxOpenConns(cfg.MaxOpenConns)
				sqlDB.SetMaxIdleConns(cfg.MaxIdleConns)
				sqlDB.SetConnMaxLifetime(cfg.ConnMaxLifetime)

				pingCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
				dbErr = sqlDB.PingContext(pingCtx)
				cancel()
				if dbErr == nil {
					log.Info("connected to mysql", zap.String("host", cfg.Host), zap.String("db", cfg.Name))
					return db, nil
				}
				_ = sqlDB.Close()
			}
			err = dbErr
		}
		lastErr = err
		if isPermanent(err) {
			return nil, fmt.Errorf("connect mysql %s@%s:%s/%s: %w (check MYSQL_* in .env)",
				cfg.User, cfg.Host, cfg.Port, cfg.Name, err)
		}
		log.Warn("mysql not ready, retrying", zap.Int("attempt", attempt), zap.Error(err))
		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("connect mysql: %w", ctx.Err())
		case <-time.After(connectBackoff):
		}
	}
	return nil, fmt.Errorf("connect mysql after %d attempts: %w", connectAttempts, lastErr)
}

// isPermanent reports MySQL errors that retrying won't fix.
func isPermanent(err error) bool {
	var me *mysqldriver.MySQLError
	if !errors.As(err, &me) {
		return false
	}
	switch me.Number {
	case 1044, // access denied to database
		1045, // access denied (wrong user/password)
		1049: // unknown database
		return true
	}
	return false
}

// Close closes the underlying sql.DB.
func Close(db *gorm.DB) error {
	sqlDB, err := db.DB()
	if err != nil {
		return err
	}
	return sqlDB.Close()
}
