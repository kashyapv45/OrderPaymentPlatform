module github.com/org/platform/services/order-service

go 1.22

require (
    // ── Web / gRPC ────────────────────────────────────────────
    github.com/go-chi/chi/v5         v5.1.0
    google.golang.org/grpc           v1.63.0
    google.golang.org/protobuf       v1.34.0

    // ── Database ──────────────────────────────────────────────
    github.com/lib/pq                v1.10.9
    github.com/pressly/goose/v3      v3.20.0

    // ── Cache / Redis ─────────────────────────────────────────
    github.com/redis/go-redis/v9     v9.5.1

    // ── Kafka ─────────────────────────────────────────────────
    github.com/twmb/franz-go         v1.16.1   // High-performance Go Kafka client

    // ── Observability ─────────────────────────────────────────
    go.opentelemetry.io/otel                     v1.25.0
    go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc v1.25.0
    go.opentelemetry.io/otel/sdk                 v1.25.0
    go.opentelemetry.io/otel/trace               v1.25.0
    go.uber.org/zap                              v1.27.0
    github.com/prometheus/client_golang          v1.19.0

    // ── Utilities ─────────────────────────────────────────────
    github.com/google/uuid           v1.6.0
    github.com/spf13/viper           v1.18.2   // Config loading
    github.com/go-playground/validator/v10 v10.20.0
)

require (
    // Indirect dependencies (selected)
    go.opentelemetry.io/otel/metric v1.25.0 // indirect
    golang.org/x/net                v0.24.0 // indirect
    golang.org/x/sys                v0.19.0 // indirect
)
