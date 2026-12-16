// Package logger builds a zap logger that writes to stdout and, when enabled,
// ships every log line to Elasticsearch through an async bulk indexer.
package logger

import (
	"fmt"
	"os"
	"time"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"

	"github.com/your-org/go-boilerplate/internal/config"
)

// New returns the logger and a cleanup func that flushes pending logs.
// If Elasticsearch is enabled but unreachable, the app keeps running with
// stdout logging only — logging should never take the service down.
func New(app config.AppConfig, es config.ElasticConfig) (*zap.Logger, func()) {
	level, err := zapcore.ParseLevel(app.LogLevel)
	if err != nil {
		level = zapcore.InfoLevel
	}

	encCfg := zap.NewProductionEncoderConfig()
	encCfg.TimeKey = "@timestamp" // what Kibana / Grafana expect
	encCfg.MessageKey = "message"
	encCfg.EncodeTime = func(t time.Time, enc zapcore.PrimitiveArrayEncoder) {
		enc.AppendString(t.UTC().Format(time.RFC3339Nano))
	}

	var stdoutEnc zapcore.Encoder
	if app.IsProduction() {
		stdoutEnc = zapcore.NewJSONEncoder(encCfg)
	} else {
		devCfg := encCfg
		devCfg.EncodeLevel = zapcore.CapitalColorLevelEncoder
		stdoutEnc = zapcore.NewConsoleEncoder(devCfg)
	}

	cores := []zapcore.Core{zapcore.NewCore(stdoutEnc, zapcore.Lock(os.Stdout), level)}
	closeES := func() {}

	if es.Enabled {
		w, err := newElasticWriter(es)
		if err != nil {
			fmt.Fprintf(os.Stderr, "elastic logging disabled: %v\n", err)
		} else {
			cores = append(cores, zapcore.NewCore(zapcore.NewJSONEncoder(encCfg), w, level))
			closeES = w.Close
		}
	}

	log := zap.New(
		zapcore.NewTee(cores...),
		zap.AddCaller(),
		zap.AddStacktrace(zapcore.ErrorLevel),
	).With(zap.String("service", app.Name), zap.String("env", app.Env))

	return log, func() {
		_ = log.Sync()
		closeES()
	}
}
