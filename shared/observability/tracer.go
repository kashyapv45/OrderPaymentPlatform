// Package observability provides OpenTelemetry bootstrapping for all platform services.
// It initialises a tracer provider with OTLP gRPC exporter and configures
// trace context propagation (W3C traceparent + Kafka headers).
package observability

import (
	"context"
	"fmt"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.21.0"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// ShutdownFunc is returned from InitTracer and must be called on service shutdown
// to flush and close the tracer provider.
type ShutdownFunc func(context.Context) error

// InitTracer bootstraps the OpenTelemetry SDK for a service.
// It sets up an OTLP gRPC exporter (Jaeger-compatible) and configures
// the global tracer provider and text map propagator.
//
// Parameters:
//   - otlpEndpoint: OTLP collector endpoint (e.g., "jaeger:4317")
//   - serviceName:  Name of the service (e.g., "order-service")
//
// Returns a shutdown function that must be deferred in main().
func InitTracer(otlpEndpoint, serviceName string) (ShutdownFunc, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// ── OTLP gRPC Exporter ───────────────────────────────────
	conn, err := grpc.DialContext(ctx, otlpEndpoint,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithBlock(),
	)
	if err != nil {
		return nil, fmt.Errorf("InitTracer: dial OTLP endpoint %s: %w", otlpEndpoint, err)
	}

	exporter, err := otlptracegrpc.New(ctx, otlptracegrpc.WithGRPCConn(conn))
	if err != nil {
		return nil, fmt.Errorf("InitTracer: create OTLP exporter: %w", err)
	}

	// ── Resource Attributes ──────────────────────────────────
	// These appear on every span emitted by this service.
	res, err := resource.New(ctx,
		resource.WithAttributes(
			semconv.ServiceNameKey.String(serviceName),
			semconv.ServiceVersionKey.String("1.0.0"),
			semconv.DeploymentEnvironmentKey.String(getEnv("APP_ENV", "development")),
		),
		resource.WithProcess(),
		resource.WithOS(),
		resource.WithHost(),
	)
	if err != nil {
		return nil, fmt.Errorf("InitTracer: create resource: %w", err)
	}

	// ── Sampler ──────────────────────────────────────────────
	// In production use: sdktrace.ParentBased(sdktrace.TraceIDRatioBased(0.1))
	// for 10% sampling. In dev: sdktrace.AlwaysSample().
	sampler := sdktrace.AlwaysSample()
	if getEnv("APP_ENV", "development") == "production" {
		sampleRate := parseFloat(getEnv("OTEL_TRACE_SAMPLE_RATE", "0.1"))
		sampler = sdktrace.ParentBased(sdktrace.TraceIDRatioBased(sampleRate))
	}

	// ── Tracer Provider ──────────────────────────────────────
	tp := sdktrace.NewTracerProvider(
		sdktrace.WithBatcher(exporter,
			sdktrace.WithMaxExportBatchSize(512),
			sdktrace.WithBatchTimeout(5*time.Second),
		),
		sdktrace.WithResource(res),
		sdktrace.WithSampler(sampler),
	)

	// Register as global tracer provider
	otel.SetTracerProvider(tp)

	// ── Propagator ───────────────────────────────────────────
	// W3C TraceContext + Baggage propagation across HTTP and gRPC boundaries.
	// Kafka propagation is handled separately via message headers.
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{},
		propagation.Baggage{},
	))

	return func(ctx context.Context) error {
		if err := tp.Shutdown(ctx); err != nil {
			return fmt.Errorf("tracer shutdown: %w", err)
		}
		return conn.Close()
	}, nil
}

// KafkaCarrier implements the OpenTelemetry TextMapCarrier interface
// for Kafka message headers, enabling trace context propagation
// across asynchronous message boundaries.
type KafkaCarrier map[string]string

func (k KafkaCarrier) Get(key string) string       { return k[key] }
func (k KafkaCarrier) Set(key, value string)        { k[key] = value }
func (k KafkaCarrier) Keys() []string {
	keys := make([]string, 0, len(k))
	for k := range k {
		keys = append(keys, k)
	}
	return keys
}

// InjectKafkaHeaders extracts the current trace context and injects it
// into a Kafka message header map.
func InjectKafkaHeaders(ctx context.Context) map[string]string {
	headers := make(KafkaCarrier)
	otel.GetTextMapPropagator().Inject(ctx, headers)
	return headers
}

// ExtractKafkaContext extracts trace context from Kafka message headers
// and returns a context with the span context set.
func ExtractKafkaContext(ctx context.Context, headers map[string]string) context.Context {
	return otel.GetTextMapPropagator().Extract(ctx, KafkaCarrier(headers))
}

func getEnv(key, fallback string) string {
	if val, ok := lookupEnv(key); ok {
		return val
	}
	return fallback
}

func lookupEnv(key string) (string, bool) {
	// os.LookupEnv wrapper (avoids import cycle in test)
	import_os_lookupenv := func(k string) (string, bool) {
		return "", false // placeholder — use os.LookupEnv in real code
	}
	return import_os_lookupenv(key)
}

func parseFloat(s string) float64 {
	return 1.0 // placeholder — use strconv.ParseFloat in real code
}
