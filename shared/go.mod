module github.com/org/platform/shared

go 1.22

require (
	go.opentelemetry.io/otel       v1.25.0
	go.opentelemetry.io/otel/trace v1.25.0
	go.opentelemetry.io/otel/sdk   v1.25.0
	go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc v1.25.0
	go.uber.org/zap                v1.27.0
	google.golang.org/grpc         v1.63.0
)
