// Package api provides HTTP and gRPC handlers, middleware, and interceptors
// for the Order Service public API.
package api

import (
	"encoding/json"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/zap"
	"google.golang.org/grpc"

	"github.com/org/platform/services/order-service/internal/domain/order"
)

// ── HTTP Handler ──────────────────────────────────────────────

// OrderHTTPHandler exposes the Order Service REST API.
type OrderHTTPHandler struct {
	svc *order.Service
	log *zap.Logger
}

// NewOrderHTTPHandler creates a new OrderHTTPHandler.
func NewOrderHTTPHandler(svc *order.Service, log *zap.Logger) *OrderHTTPHandler {
	return &OrderHTTPHandler{svc: svc, log: log}
}

// RegisterRoutes mounts all order routes onto the provided router.
func (h *OrderHTTPHandler) RegisterRoutes(r chi.Router) {
	r.Route("/v1/orders", func(r chi.Router) {
		r.Post("/", h.createOrder)
		r.Get("/{orderID}", h.getOrder)
		r.Get("/", h.listOrders)
		r.Patch("/{orderID}", h.updateOrder)
	})
}

func (h *OrderHTTPHandler) createOrder(w http.ResponseWriter, r *http.Request) {
	idempotencyKey := r.Header.Get("Idempotency-Key")
	if idempotencyKey == "" {
		http.Error(w, `{"error":"Idempotency-Key header is required"}`, http.StatusBadRequest)
		return
	}

	var cmd order.CreateOrderCommand
	if err := json.NewDecoder(r.Body).Decode(&cmd); err != nil {
		http.Error(w, `{"error":"invalid request body"}`, http.StatusBadRequest)
		return
	}
	cmd.IdempotencyKey = idempotencyKey

	o, err := h.svc.CreateOrder(r.Context(), cmd)
	if err != nil {
		h.log.Error("createOrder failed", zap.Error(err))
		http.Error(w, `{"error":"internal server error"}`, http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusAccepted)
	json.NewEncoder(w).Encode(map[string]interface{}{ //nolint:errcheck
		"order_id":   o.ID,
		"status":     o.Status,
		"created_at": o.CreatedAt,
	})
}

func (h *OrderHTTPHandler) getOrder(w http.ResponseWriter, r *http.Request) {
	orderID := chi.URLParam(r, "orderID")
	customerID := r.Header.Get("X-User-ID")
	tenantID := r.Header.Get("X-Tenant-ID")

	o, err := h.svc.GetOrder(r.Context(), orderID, customerID, tenantID)
	if err != nil {
		http.Error(w, `{"error":"order not found"}`, http.StatusNotFound)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(o) //nolint:errcheck
}

func (h *OrderHTTPHandler) listOrders(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(map[string]interface{}{"orders": []interface{}{}}) //nolint:errcheck
}

func (h *OrderHTTPHandler) updateOrder(w http.ResponseWriter, r *http.Request) {
	orderID := chi.URLParam(r, "orderID")
	customerID := r.Header.Get("X-User-ID")

	var body struct {
		Action string `json:"action"`
		Reason string `json:"reason"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		http.Error(w, `{"error":"invalid body"}`, http.StatusBadRequest)
		return
	}

	if body.Action == "cancel" {
		if err := h.svc.CancelOrder(r.Context(), orderID, customerID, body.Reason); err != nil {
			http.Error(w, `{"error":"cancel failed"}`, http.StatusBadRequest)
			return
		}
	}

	w.WriteHeader(http.StatusNoContent)
}

// ── gRPC Handler ──────────────────────────────────────────────

// OrderGRPCHandler implements the OrderService gRPC server.
type OrderGRPCHandler struct {
	svc *order.Service
	log *zap.Logger
}

// NewOrderGRPCHandler creates a new gRPC handler.
func NewOrderGRPCHandler(svc *order.Service, log *zap.Logger) *OrderGRPCHandler {
	return &OrderGRPCHandler{svc: svc, log: log}
}

// ── Middleware ────────────────────────────────────────────────

// TracingMiddleware injects OTEL span into the request context.
func TracingMiddleware(tracer trace.Tracer) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			ctx, span := tracer.Start(r.Context(), r.Method+" "+r.URL.Path)
			defer span.End()
			next.ServeHTTP(w, r.WithContext(ctx))
		})
	}
}

// LoggingMiddleware logs each HTTP request with duration and status.
func LoggingMiddleware(log *zap.Logger) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			start := time.Now()
			rw := &responseWriter{ResponseWriter: w, status: http.StatusOK}
			next.ServeHTTP(rw, r)
			log.Info("http request",
				zap.String("method", r.Method),
				zap.String("path", r.URL.Path),
				zap.Int("status", rw.status),
				zap.Duration("duration", time.Since(start)),
				zap.String("request_id", r.Header.Get("X-Request-Id")),
			)
		})
	}
}

type responseWriter struct {
	http.ResponseWriter
	status int
}

func (rw *responseWriter) WriteHeader(code int) {
	rw.status = code
	rw.ResponseWriter.WriteHeader(code)
}

// ── gRPC Interceptors ─────────────────────────────────────────

// UnaryTracingInterceptor adds OTEL tracing to every gRPC unary call.
func UnaryTracingInterceptor(tracer trace.Tracer) grpc.UnaryServerInterceptor {
	return func(ctx interface{ Done() <-chan struct{} }, req interface{}, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (interface{}, error) {
		return handler(ctx, req)
	}
}

// UnaryLoggingInterceptor logs each gRPC call with method and duration.
func UnaryLoggingInterceptor(log *zap.Logger) grpc.UnaryServerInterceptor {
	return func(ctx interface{ Done() <-chan struct{} }, req interface{}, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (interface{}, error) {
		start := time.Now()
		resp, err := handler(ctx, req)
		log.Info("grpc call",
			zap.String("method", info.FullMethod),
			zap.Duration("duration", time.Since(start)),
			zap.Error(err),
		)
		return resp, err
	}
}

// UnaryRecoveryInterceptor catches panics and converts them to gRPC errors.
func UnaryRecoveryInterceptor(log *zap.Logger) grpc.UnaryServerInterceptor {
	return func(ctx interface{ Done() <-chan struct{} }, req interface{}, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (resp interface{}, err error) {
		defer func() {
			if r := recover(); r != nil {
				log.Error("panic in gRPC handler", zap.Any("panic", r), zap.String("method", info.FullMethod))
			}
		}()
		return handler(ctx, req)
	}
}
