// Package main is the entrypoint for the Order Service.
// It wires together the HTTP/gRPC servers, database, Kafka producer,
// and all domain use cases.
package main

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"go.opentelemetry.io/otel"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/reflection"

	"github.com/org/platform/services/order-service/internal/api"
	"github.com/org/platform/services/order-service/internal/config"
	"github.com/org/platform/services/order-service/internal/domain/order"
	"github.com/org/platform/services/order-service/internal/infrastructure/kafka"
	"github.com/org/platform/services/order-service/internal/infrastructure/postgres"
	"github.com/org/platform/services/order-service/internal/infrastructure/redis"
	"github.com/org/platform/services/order-service/internal/saga"
	"github.com/org/platform/shared/observability"
)

func main() {
	// ── Logger ───────────────────────────────────────────────
	log, err := zap.NewProduction()
	if err != nil {
		fmt.Fprintf(os.Stderr, "failed to init logger: %v\n", err)
		os.Exit(1) //nolint:gocritic // intentional exit on startup
	}
	defer log.Sync() //nolint:errcheck

	// ── Config ───────────────────────────────────────────────
	cfg, err := config.Load()
	if err != nil {
		log.Error("failed to load config", zap.Error(err))
		os.Exit(1) //nolint:gocritic // intentional exit on startup
	}

	// ── OpenTelemetry ────────────────────────────────────────
	shutdown, err := observability.InitTracer(cfg.OTELEndpoint, "order-service")
	if err != nil {
		log.Error("failed to init tracer", zap.Error(err))
		os.Exit(1) //nolint:gocritic // intentional exit on startup
	}
	defer shutdown(context.Background()) //nolint:errcheck

	tracer := otel.Tracer("order-service")

	// ── Database ─────────────────────────────────────────────
	db, err := postgres.New(cfg.DBDsn, cfg.DBMaxOpenConns, cfg.DBMaxIdleConns, cfg.DBConnLifetime)
	if err != nil {
		log.Error("failed to connect to postgres", zap.Error(err))
		os.Exit(1) //nolint:gocritic // intentional exit on startup
	}
	defer db.Close()

	// ── Redis ────────────────────────────────────────────────
	redisClient, err := redis.NewCluster(cfg.RedisNodes, cfg.RedisPassword)
	if err != nil {
		log.Error("failed to connect to redis", zap.Error(err))
		os.Exit(1) //nolint:gocritic // intentional exit on startup
	}
	defer redisClient.Close()

	// ── Kafka Producer ───────────────────────────────────────
	kafkaProducer, err := kafka.NewProducer(cfg.KafkaBrokers)
	if err != nil {
		log.Error("failed to create kafka producer", zap.Error(err))
		os.Exit(1) //nolint:gocritic // intentional exit on startup
	}
	defer kafkaProducer.Close()

	// ── Repositories ─────────────────────────────────────────
	orderRepo := postgres.NewOrderRepository(db, tracer)
	outboxRepo := postgres.NewOutboxRepository(db, tracer)
	sagaRepo := postgres.NewSagaRepository(db, tracer)
	idempotencyCache := redis.NewIdempotencyCache(redisClient, cfg.IdempotencyTTL)

	// ── Domain Services ──────────────────────────────────────
	orchestrator := saga.NewOrchestrator(sagaRepo, outboxRepo, kafkaProducer, log, tracer)
	orderSvc := order.NewService(orderRepo, outboxRepo, idempotencyCache, orchestrator, log, tracer)

	// ── Start Saga Timeout Scanner (background goroutine) ────
	go orchestrator.RunTimeoutScanner(context.Background(), 30*time.Second)

	// ── gRPC Server ──────────────────────────────────────────
	grpcServer := grpc.NewServer(
		grpc.ChainUnaryInterceptor(
			api.UnaryTracingInterceptor(tracer),
			api.UnaryLoggingInterceptor(log),
			api.UnaryRecoveryInterceptor(log),
		),
	)

	orderGRPC := api.NewOrderGRPCHandler(orderSvc, log)
	// orderv1.RegisterOrderServiceServer(grpcServer, orderGRPC) // generated code
	_ = orderGRPC

	healthServer := health.NewServer()
	grpc_health_v1.RegisterHealthServer(grpcServer, healthServer)
	reflection.Register(grpcServer)

	grpcListener, err := net.Listen("tcp", fmt.Sprintf(":%d", cfg.GRPCPort))
	if err != nil {
		log.Error("failed to listen for gRPC", zap.Error(err))
		os.Exit(1) //nolint:gocritic // intentional exit on startup
	}

	go func() {
		log.Info("gRPC server starting", zap.Int("port", cfg.GRPCPort))
		if err := grpcServer.Serve(grpcListener); err != nil {
			log.Error("gRPC server error", zap.Error(err))
			os.Exit(1) //nolint:gocritic // intentional exit on startup
		}
	}()

	// ── HTTP Server (REST + metrics) ──────────────────────────
	r := chi.NewRouter()
	r.Use(middleware.RequestID)
	r.Use(middleware.RealIP)
	r.Use(api.TracingMiddleware(tracer))
	r.Use(api.LoggingMiddleware(log))
	r.Use(middleware.Recoverer)
	r.Use(middleware.Timeout(5 * time.Second))

	httpHandler := api.NewOrderHTTPHandler(orderSvc, log)
	httpHandler.RegisterRoutes(r)

	// Health & readiness probes
	r.Get("/health", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	r.Get("/readiness", func(w http.ResponseWriter, r *http.Request) {
		if err := db.PingContext(r.Context()); err != nil {
			http.Error(w, "db not ready", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	})

	httpServer := &http.Server{
		Addr:         fmt.Sprintf(":%d", cfg.HTTPPort),
		Handler:      r,
		ReadTimeout:  10 * time.Second,
		WriteTimeout: 10 * time.Second,
		IdleTimeout:  120 * time.Second,
	}

	go func() {
		log.Info("HTTP server starting", zap.Int("port", cfg.HTTPPort))
		if err := httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Error("HTTP server error", zap.Error(err))
			os.Exit(1) //nolint:gocritic // intentional exit on startup
		}
	}()

	// ── Kafka Consumer (Saga callbacks) ──────────────────────
	consumer := kafka.NewConsumer(
		cfg.KafkaBrokers,
		cfg.KafkaConsumerGroup,
		[]string{
			"inventory-events",
			"payment-events",
		},
		orchestrator,
		log,
		tracer,
	)

	go func() {
		if err := consumer.Start(context.Background()); err != nil {
			log.Error("kafka consumer error", zap.Error(err))
			os.Exit(1) //nolint:gocritic // intentional exit on startup
		}
	}()

	// ── Graceful Shutdown ─────────────────────────────────────
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	log.Info("shutting down order service...")

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	healthServer.SetServingStatus("", grpc_health_v1.HealthCheckResponse_NOT_SERVING)

	if err := httpServer.Shutdown(ctx); err != nil {
		log.Error("HTTP server shutdown error", zap.Error(err))
	}

	grpcServer.GracefulStop()
	consumer.Stop()

	log.Info("order service stopped")
}
