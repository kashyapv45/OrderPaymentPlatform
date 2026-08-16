// Package idempotency provides Redis-backed idempotency key enforcement
// for the Payment Service. It uses Redlock (distributed lock over Redis Cluster)
// to guarantee exactly-once payment processing even under concurrent retries.
package idempotency

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/go-redsync/redsync/v4"
	"github.com/go-redsync/redsync/v4/redis/goredis/v9"
	goredislib "github.com/redis/go-redis/v9"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/zap"
)

// ErrDuplicateKey is returned when a request is a duplicate and the
// cached response should be returned to the caller.
var ErrDuplicateKey = errors.New("idempotency: duplicate request")

// CachedResponse stores the result of a previously processed payment request.
type CachedResponse struct {
	PaymentID        string    `json:"paymentId"`
	Status           string    `json:"status"`
	Amount           float64   `json:"amount"`
	Currency         string    `json:"currency"`
	GatewayPaymentID string    `json:"gatewayPaymentId"`
	FailureCode      string    `json:"failureCode,omitempty"`
	FailureMessage   string    `json:"failureMessage,omitempty"`
	ProcessedAt      time.Time `json:"processedAt"`
}

const (
	// keyPrefix is the Redis key namespace for idempotency locks.
	keyPrefix = "idem:payment:"
	// lockPrefix is the Redlock mutex namespace.
	lockPrefix = "lock:payment:"
	// defaultTTL is how long idempotency keys are retained.
	defaultTTL = 24 * time.Hour
	// lockExpiry is how long a Redlock mutex is held before auto-expiry.
	lockExpiry = 30 * time.Second
)

// Manager enforces idempotency for payment mutations.
type Manager struct {
	redis  *goredislib.ClusterClient
	rs     *redsync.Redsync
	ttl    time.Duration
	log    *zap.Logger
	tracer trace.Tracer
}

// NewManager creates a new idempotency Manager backed by Redis Cluster.
func NewManager(
	nodes []string,
	password string,
	ttl time.Duration,
	log *zap.Logger,
	tracer trace.Tracer,
) (*Manager, error) {
	client := goredislib.NewClusterClient(&goredislib.ClusterOptions{
		Addrs:    nodes,
		Password: password,
		PoolSize: 20,
	})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := client.Ping(ctx).Err(); err != nil {
		return nil, fmt.Errorf("idempotency.NewManager: redis ping: %w", err)
	}

	pool := goredis.NewPool(client)
	rs := redsync.New(pool)

	return &Manager{
		redis:  client,
		rs:     rs,
		ttl:    ttl,
		log:    log,
		tracer: tracer,
	}, nil
}

// CheckOrLock checks whether an idempotency key has been seen before.
// If a cached response exists → returns it with ErrDuplicateKey.
// If not → acquires a Redlock mutex and returns nil, nil (caller should process).
// The caller MUST call Unlock() after processing.
func (m *Manager) CheckOrLock(ctx context.Context, idempotencyKey string) (*CachedResponse, *redsync.Mutex, error) {
	ctx, span := m.tracer.Start(ctx, "idempotency.Manager.CheckOrLock",
		trace.WithAttributes(attribute.String("idempotency_key", idempotencyKey)),
	)
	defer span.End()

	redisKey := keyPrefix + idempotencyKey

	// ── Check for existing cached response ───────────────────
	val, err := m.redis.Get(ctx, redisKey).Bytes()
	if err == nil {
		// Key exists — return cached response
		var cached CachedResponse
		if jsonErr := json.Unmarshal(val, &cached); jsonErr != nil {
			return nil, nil, fmt.Errorf("CheckOrLock: unmarshal cached response: %w", jsonErr)
		}
		m.log.Info("idempotency hit", zap.String("key", idempotencyKey), zap.String("payment_id", cached.PaymentID))
		return &cached, nil, ErrDuplicateKey
	}

	// Key missing — try to acquire distributed lock
	mutex := m.rs.NewMutex(
		lockPrefix+idempotencyKey,
		redsync.WithExpiry(lockExpiry),
		redsync.WithTries(5),
		redsync.WithRetryDelay(100*time.Millisecond),
	)

	if err := mutex.LockContext(ctx); err != nil {
		// Lock contention: another instance is processing this key right now.
		// Retry after a brief delay to allow the other instance to complete.
		return nil, nil, fmt.Errorf("CheckOrLock: acquire lock: %w", err)
	}

	// Re-check after acquiring lock (TOCTOU guard)
	val, err = m.redis.Get(ctx, redisKey).Bytes()
	if err == nil {
		_, _ = mutex.Unlock()
		var cached CachedResponse
		_ = json.Unmarshal(val, &cached)
		return &cached, nil, ErrDuplicateKey
	}

	m.log.Debug("idempotency lock acquired", zap.String("key", idempotencyKey))
	return nil, mutex, nil
}

// StoreResponse caches the payment result and releases the Redlock mutex.
// Must be called after successful payment processing.
func (m *Manager) StoreResponse(ctx context.Context, idempotencyKey string, resp *CachedResponse, mutex *redsync.Mutex) error {
	ctx, span := m.tracer.Start(ctx, "idempotency.Manager.StoreResponse",
		trace.WithAttributes(attribute.String("idempotency_key", idempotencyKey)),
	)
	defer span.End()

	data, err := json.Marshal(resp)
	if err != nil {
		return fmt.Errorf("StoreResponse: marshal: %w", err)
	}

	redisKey := keyPrefix + idempotencyKey
	if err := m.redis.Set(ctx, redisKey, data, m.ttl).Err(); err != nil {
		return fmt.Errorf("StoreResponse: redis set: %w", err)
	}

	if mutex != nil {
		if ok, err := mutex.Unlock(); !ok || err != nil {
			m.log.Warn("StoreResponse: failed to release Redlock", zap.String("key", idempotencyKey), zap.Error(err))
		}
	}

	m.log.Debug("idempotency response cached", zap.String("key", idempotencyKey))
	return nil
}

// Close releases the Redis connection pool.
func (m *Manager) Close() error {
	return m.redis.Close()
}
