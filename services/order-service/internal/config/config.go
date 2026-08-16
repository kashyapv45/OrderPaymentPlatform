// Package config loads and validates all configuration for the Order Service
// from environment variables using viper.
package config

import (
	"fmt"
	"time"

	"github.com/spf13/viper"
)

// Config holds all runtime configuration for the Order Service.
type Config struct {
	// Server
	HTTPPort int
	GRPCPort int
	AppEnv   string
	LogLevel string

	// Database
	DBDsn          string
	DBMaxOpenConns int
	DBMaxIdleConns int
	DBConnLifetime time.Duration

	// Redis
	RedisNodes    []string
	RedisPassword string

	// Kafka
	KafkaBrokers       []string
	KafkaConsumerGroup string

	// Idempotency
	IdempotencyTTL time.Duration

	// Observability
	OTELEndpoint string
}

// Load reads configuration from environment variables.
// All required variables must be set; defaults are applied for optional ones.
func Load() (*Config, error) {
	v := viper.New()
	v.AutomaticEnv()

	// Set defaults
	v.SetDefault("ORDER_SERVICE_PORT", 8080)
	v.SetDefault("ORDER_SERVICE_GRPC_PORT", 9090)
	v.SetDefault("APP_ENV", "development")
	v.SetDefault("LOG_LEVEL", "info")
	v.SetDefault("ORDER_DB_MAX_OPEN_CONNS", 25)
	v.SetDefault("ORDER_DB_MAX_IDLE_CONNS", 5)
	v.SetDefault("ORDER_DB_CONN_LIFETIME", "5m")
	v.SetDefault("IDEMPOTENCY_KEY_TTL_HOURS", 24)
	v.SetDefault("KAFKA_CONSUMER_GROUP_ORDER", "order-service-cg")
	v.SetDefault("OTEL_EXPORTER_OTLP_ENDPOINT", "localhost:4317")

	dsn := v.GetString("ORDER_DB_DSN")
	if dsn == "" {
		return nil, fmt.Errorf("ORDER_DB_DSN is required")
	}

	connLifetime, err := time.ParseDuration(v.GetString("ORDER_DB_CONN_LIFETIME"))
	if err != nil {
		connLifetime = 5 * time.Minute
	}

	idempotencyTTL := time.Duration(v.GetInt("IDEMPOTENCY_KEY_TTL_HOURS")) * time.Hour

	return &Config{
		HTTPPort:           v.GetInt("ORDER_SERVICE_PORT"),
		GRPCPort:           v.GetInt("ORDER_SERVICE_GRPC_PORT"),
		AppEnv:             v.GetString("APP_ENV"),
		LogLevel:           v.GetString("LOG_LEVEL"),
		DBDsn:              dsn,
		DBMaxOpenConns:     v.GetInt("ORDER_DB_MAX_OPEN_CONNS"),
		DBMaxIdleConns:     v.GetInt("ORDER_DB_MAX_IDLE_CONNS"),
		DBConnLifetime:     connLifetime,
		RedisNodes:         v.GetStringSlice("REDIS_CLUSTER_NODES"),
		RedisPassword:      v.GetString("REDIS_PASSWORD"),
		KafkaBrokers:       v.GetStringSlice("KAFKA_BROKERS"),
		KafkaConsumerGroup: v.GetString("KAFKA_CONSUMER_GROUP_ORDER"),
		IdempotencyTTL:     idempotencyTTL,
		OTELEndpoint:       v.GetString("OTEL_EXPORTER_OTLP_ENDPOINT"),
	}, nil
}
