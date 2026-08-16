module github.com/org/platform/services/payment-service

go 1.22

require (
	github.com/go-chi/chi/v5              v5.1.0
	github.com/go-redsync/redsync/v4      v4.13.0
	github.com/google/uuid                v1.6.0
	github.com/redis/go-redis/v9          v9.5.1
	github.com/twmb/franz-go              v1.16.1
	go.opentelemetry.io/otel              v1.25.0
	go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc v1.25.0
	go.opentelemetry.io/otel/sdk          v1.25.0
	go.opentelemetry.io/otel/trace        v1.25.0
	go.uber.org/zap                       v1.27.0
	google.golang.org/grpc                v1.63.0
	google.golang.org/protobuf            v1.34.0
	github.com/lib/pq                     v1.10.9
	github.com/pressly/goose/v3           v3.20.0
	github.com/spf13/viper                v1.18.2
	github.com/prometheus/client_golang   v1.19.0
)
