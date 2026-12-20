// Package config loads application configuration from environment variables
// (optionally seeded from a .env file).
package config

import (
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/joho/godotenv"
)

type Config struct {
	App     AppConfig
	MySQL   MySQLConfig
	Redis   RedisConfig
	Kafka   KafkaConfig
	Elastic ElasticConfig
	Neo4j   Neo4jConfig
}

type AppConfig struct {
	Name            string
	Env             string // development | staging | production
	Port            string
	LogLevel        string // debug | info | warn | error
	ShutdownTimeout time.Duration
}

func (a AppConfig) IsProduction() bool { return a.Env == "production" }

type MySQLConfig struct {
	Host            string
	Port            string
	User            string
	Password        string
	Name            string
	MaxOpenConns    int
	MaxIdleConns    int
	ConnMaxLifetime time.Duration
	AutoMigrate     bool
}

func (c MySQLConfig) DSN() string {
	return fmt.Sprintf("%s:%s@tcp(%s:%s)/%s?charset=utf8mb4&parseTime=True&loc=UTC",
		c.User, c.Password, c.Host, c.Port, c.Name)
}

// RedisConfig — set REDIS_ENABLED=false to run without Redis.
type RedisConfig struct {
	Enabled  bool
	Addr     string
	Password string
	DB       int
}

// KafkaConfig — set KAFKA_ENABLED=false to run without Kafka entirely,
// or KAFKA_CONSUMER_ENABLED=false to keep only the producer.
type KafkaConfig struct {
	Enabled          bool
	ConsumerEnabled  bool
	Brokers          []string
	ClientID         string
	ConsumerGroup    string
	TopicPartitions  int
	TopicReplication int
	UserEventsTopic  string
	ConsumerMaxRetry int
}

// ElasticConfig — set ELASTIC_ENABLED=false to log to stdout only.
type ElasticConfig struct {
	Enabled     bool
	Addresses   []string
	Username    string
	Password    string
	IndexPrefix string
}

// Neo4jConfig — set NEO4J_ENABLED=true to connect to Neo4j.
type Neo4jConfig struct {
	Enabled                      bool
	URI                          string // neo4j://host:7687 (routing) or bolt://host:7687 (direct)
	Username                     string
	Password                     string
	Database                     string
	MaxConnectionPoolSize        int
	ConnectionAcquisitionTimeout time.Duration
	MaxConnectionLifetime        time.Duration
}

// Load reads .env (if present) and then the process environment.
// Real environment variables always win over .env values.
func Load() (*Config, error) {
	_ = godotenv.Load()

	cfg := &Config{
		App: AppConfig{
			Name:            getEnv("APP_NAME", "go-boilerplate"),
			Env:             getEnv("APP_ENV", "development"),
			Port:            getEnv("APP_PORT", "8080"),
			LogLevel:        getEnv("LOG_LEVEL", "info"),
			ShutdownTimeout: getDuration("APP_SHUTDOWN_TIMEOUT", 15*time.Second),
		},
		MySQL: MySQLConfig{
			Host:            getEnv("MYSQL_HOST", "localhost"),
			Port:            getEnv("MYSQL_PORT", "3306"),
			User:            getEnv("MYSQL_USER", "app"),
			Password:        getEnv("MYSQL_PASSWORD", "app"),
			Name:            getEnv("MYSQL_DATABASE", "app"),
			MaxOpenConns:    getInt("MYSQL_MAX_OPEN_CONNS", 25),
			MaxIdleConns:    getInt("MYSQL_MAX_IDLE_CONNS", 10),
			ConnMaxLifetime: getDuration("MYSQL_CONN_MAX_LIFETIME", 30*time.Minute),
			AutoMigrate:     getBool("MYSQL_AUTO_MIGRATE", true),
		},
		Redis: RedisConfig{
			Enabled:  getBool("REDIS_ENABLED", true),
			Addr:     getEnv("REDIS_ADDR", "localhost:6379"),
			Password: getEnv("REDIS_PASSWORD", ""),
			DB:       getInt("REDIS_DB", 0),
		},
		Kafka: KafkaConfig{
			Enabled:          getBool("KAFKA_ENABLED", true),
			ConsumerEnabled:  getBool("KAFKA_CONSUMER_ENABLED", true),
			Brokers:          getSlice("KAFKA_BROKERS", []string{"localhost:9092"}),
			ClientID:         getEnv("KAFKA_CLIENT_ID", "go-boilerplate"),
			ConsumerGroup:    getEnv("KAFKA_CONSUMER_GROUP", "go-boilerplate"),
			TopicPartitions:  getInt("KAFKA_TOPIC_PARTITIONS", 3),
			TopicReplication: getInt("KAFKA_TOPIC_REPLICATION", 1),
			UserEventsTopic:  getEnv("KAFKA_TOPIC_USER_EVENTS", "user.events"),
			ConsumerMaxRetry: getInt("KAFKA_CONSUMER_MAX_RETRY", 3),
		},
		Elastic: ElasticConfig{
			Enabled:     getBool("ELASTIC_ENABLED", true),
			Addresses:   getSlice("ELASTIC_ADDRESSES", []string{"http://localhost:9200"}),
			Username:    getEnv("ELASTIC_USERNAME", ""),
			Password:    getEnv("ELASTIC_PASSWORD", ""),
			IndexPrefix: getEnv("ELASTIC_INDEX_PREFIX", "app-logs"),
		},
		Neo4j: Neo4jConfig{
			Enabled:                      getBool("NEO4J_ENABLED", false),
			URI:                          getEnv("NEO4J_URI", "neo4j://localhost:7687"),
			Username:                     getEnv("NEO4J_USERNAME", "neo4j"),
			Password:                     getEnv("NEO4J_PASSWORD", ""),
			Database:                     getEnv("NEO4J_DATABASE", "neo4j"),
			MaxConnectionPoolSize:        getInt("NEO4J_MAX_POOL_SIZE", 50),
			ConnectionAcquisitionTimeout: getDuration("NEO4J_ACQUISITION_TIMEOUT", 30*time.Second),
			MaxConnectionLifetime:        getDuration("NEO4J_MAX_CONN_LIFETIME", time.Hour),
		},
	}

	if err := cfg.validate(); err != nil {
		return nil, err
	}
	return cfg, nil
}

func (c *Config) validate() error {
	var errs []error
	if c.MySQL.Host == "" || c.MySQL.Name == "" {
		errs = append(errs, errors.New("MYSQL_HOST and MYSQL_DATABASE are required"))
	}
	if c.Redis.Enabled && c.Redis.Addr == "" {
		errs = append(errs, errors.New("REDIS_ADDR is required when REDIS_ENABLED=true"))
	}
	if c.Kafka.Enabled && len(c.Kafka.Brokers) == 0 {
		errs = append(errs, errors.New("KAFKA_BROKERS is required when KAFKA_ENABLED=true"))
	}
	if c.Elastic.Enabled && len(c.Elastic.Addresses) == 0 {
		errs = append(errs, errors.New("ELASTIC_ADDRESSES is required when ELASTIC_ENABLED=true"))
	}
	if c.Neo4j.Enabled && (c.Neo4j.URI == "" || c.Neo4j.Password == "") {
		errs = append(errs, errors.New("NEO4J_URI and NEO4J_PASSWORD are required when NEO4J_ENABLED=true"))
	}
	return errors.Join(errs...)
}

// ---- helpers ----

func getEnv(key, def string) string {
	if v, ok := os.LookupEnv(key); ok && strings.TrimSpace(v) != "" {
		return strings.TrimSpace(v)
	}
	return def
}

func getInt(key string, def int) int {
	if v, err := strconv.Atoi(getEnv(key, "")); err == nil {
		return v
	}
	return def
}

func getBool(key string, def bool) bool {
	if v, err := strconv.ParseBool(getEnv(key, "")); err == nil {
		return v
	}
	return def
}

func getDuration(key string, def time.Duration) time.Duration {
	if v, err := time.ParseDuration(getEnv(key, "")); err == nil {
		return v
	}
	return def
}

func getSlice(key string, def []string) []string {
	raw := getEnv(key, "")
	if raw == "" {
		return def
	}
	var out []string
	for _, p := range strings.Split(raw, ",") {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}
