// Package redis provides Redis Cluster client and idempotency cache
// implementations for the Order Service.
package redis

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"github.com/org/platform/services/order-service/internal/domain/order"
)

// NewCluster creates a connected Redis Cluster client.
func NewCluster(nodes []string, password string) (*goredis.ClusterClient, error) {
	client := goredis.NewClusterClient(&goredis.ClusterOptions{
		Addrs:    nodes,
		Password: password,
		PoolSize: 20,
		// Read-only commands go to replicas — improves throughput
		RouteRandomly: false,
	})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := client.Ping(ctx).Err(); err != nil {
		return nil, fmt.Errorf("redis.NewCluster: ping failed: %w", err)
	}

	return client, nil
}

// ── Idempotency Cache ─────────────────────────────────────────

const idempotencyKeyPrefix = "idem:order:"

// IdempotencyCache stores and retrieves order idempotency responses in Redis.
type IdempotencyCache struct {
	client *goredis.ClusterClient
	ttl    time.Duration
}

// NewIdempotencyCache creates a new IdempotencyCache.
func NewIdempotencyCache(client *goredis.ClusterClient, ttl time.Duration) *IdempotencyCache {
	return &IdempotencyCache{client: client, ttl: ttl}
}

// Get retrieves a cached response for the given idempotency key.
// Returns nil, nil if the key does not exist.
func (c *IdempotencyCache) Get(ctx context.Context, key string) (*order.CachedResponse, error) {
	val, err := c.client.Get(ctx, idempotencyKeyPrefix+key).Bytes()
	if err == goredis.Nil {
		return nil, nil // cache miss
	}
	if err != nil {
		return nil, fmt.Errorf("IdempotencyCache.Get: %w", err)
	}

	var resp order.CachedResponse
	if err := json.Unmarshal(val, &resp); err != nil {
		return nil, fmt.Errorf("IdempotencyCache.Get: unmarshal: %w", err)
	}
	return &resp, nil
}

// Set stores a response under the given idempotency key with configured TTL.
func (c *IdempotencyCache) Set(ctx context.Context, key string, resp *order.CachedResponse) error {
	data, err := json.Marshal(resp)
	if err != nil {
		return fmt.Errorf("IdempotencyCache.Set: marshal: %w", err)
	}

	if err := c.client.Set(ctx, idempotencyKeyPrefix+key, data, c.ttl).Err(); err != nil {
		return fmt.Errorf("IdempotencyCache.Set: %w", err)
	}
	return nil
}
