// Package postgres provides PostgreSQL implementations of all service repositories.
package postgres

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"github.com/google/uuid"
	_ "github.com/lib/pq" // PostgreSQL driver
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/org/platform/services/order-service/internal/domain/order"
	"github.com/org/platform/services/order-service/internal/saga"
)

// ── Database Connection ───────────────────────────────────────

// New creates a new *sql.DB with sane defaults.
func New(dsn string, maxOpen, maxIdle int, lifetime time.Duration) (*sql.DB, error) {
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		return nil, fmt.Errorf("postgres.New: open: %w", err)
	}
	db.SetMaxOpenConns(maxOpen)
	db.SetMaxIdleConns(maxIdle)
	db.SetConnMaxLifetime(lifetime)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := db.PingContext(ctx); err != nil {
		return nil, fmt.Errorf("postgres.New: ping: %w", err)
	}
	return db, nil
}

// ── Order Repository ──────────────────────────────────────────

// OrderRepository is the PostgreSQL implementation of order.Repository.
type OrderRepository struct {
	db     *sql.DB
	tracer trace.Tracer
}

// NewOrderRepository creates a new OrderRepository.
func NewOrderRepository(db *sql.DB, tracer trace.Tracer) *OrderRepository {
	return &OrderRepository{db: db, tracer: tracer}
}

// Create persists an order and its items + outbox event in a single ACID transaction.
func (r *OrderRepository) Create(ctx context.Context, o *order.Order) error {
	ctx, span := r.tracer.Start(ctx, "postgres.OrderRepository.Create",
		trace.WithAttributes(attribute.String("order_id", o.ID)),
	)
	defer span.End()

	tx, err := r.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return fmt.Errorf("OrderRepository.Create: begin tx: %w", err)
	}
	defer tx.Rollback() //nolint:errcheck

	// Insert order
	_, err = tx.ExecContext(ctx, `
		INSERT INTO orders (
			id, customer_id, tenant_id, idempotency_key, status,
			total_amount, currency, shipping_address, metadata,
			created_at, updated_at, version
		) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)`,
		o.ID, o.CustomerID, o.TenantID, o.IdempotencyKey, string(o.Status),
		o.TotalAmount, o.Currency,
		addressToJSON(o.ShippingAddress),
		metadataToJSON(o.Metadata),
		o.CreatedAt, o.UpdatedAt, o.Version,
	)
	if err != nil {
		span.RecordError(err)
		return fmt.Errorf("OrderRepository.Create: insert order: %w", err)
	}

	// Insert line items
	for _, item := range o.Items {
		_, err = tx.ExecContext(ctx, `
			INSERT INTO order_items (
				id, order_id, product_id, sku, name,
				quantity, unit_price, total_price
			) VALUES ($1,$2,$3,$4,$5,$6,$7,$8)`,
			item.ID, o.ID, item.ProductID, item.SKU, item.Name,
			item.Quantity, item.UnitPrice, item.TotalPrice,
		)
		if err != nil {
			span.RecordError(err)
			return fmt.Errorf("OrderRepository.Create: insert item %s: %w", item.SKU, err)
		}
	}

	// Insert outbox event (atomically with the order)
	outboxEventID := uuid.NewString()
	_, err = tx.ExecContext(ctx, `
		INSERT INTO outbox_events (
			id, aggregate_id, aggregate_type, event_type, event_id, payload, status, created_at
		) VALUES ($1,$2,$3,$4,$5,$6,'PENDING',$7)`,
		uuid.NewString(), o.ID, "ORDER", "OrderCreated", outboxEventID,
		orderCreatedPayloadJSON(o), time.Now().UTC(),
	)
	if err != nil {
		span.RecordError(err)
		return fmt.Errorf("OrderRepository.Create: insert outbox event: %w", err)
	}

	return tx.Commit()
}

// GetByID retrieves an order and its items by primary key.
func (r *OrderRepository) GetByID(ctx context.Context, id string) (*order.Order, error) {
	ctx, span := r.tracer.Start(ctx, "postgres.OrderRepository.GetByID",
		trace.WithAttributes(attribute.String("order_id", id)),
	)
	defer span.End()

	o := &order.Order{}
	err := r.db.QueryRowContext(ctx, `
		SELECT id, customer_id, tenant_id, idempotency_key, status,
		       total_amount, currency, created_at, updated_at, version
		FROM orders WHERE id = $1`, id,
	).Scan(
		&o.ID, &o.CustomerID, &o.TenantID, &o.IdempotencyKey, &o.Status,
		&o.TotalAmount, &o.Currency, &o.CreatedAt, &o.UpdatedAt, &o.Version,
	)
	if err == sql.ErrNoRows {
		return nil, order.ErrOrderNotFound
	}
	if err != nil {
		span.RecordError(err)
		return nil, fmt.Errorf("OrderRepository.GetByID: %w", err)
	}

	items, err := r.getItemsByOrderID(ctx, id)
	if err != nil {
		return nil, err
	}
	o.Items = items

	return o, nil
}

// UpdateStatus performs an optimistic-lock status update (CAS on version).
func (r *OrderRepository) UpdateStatus(ctx context.Context, id string, newStatus order.Status, expectedVersion int) error {
	ctx, span := r.tracer.Start(ctx, "postgres.OrderRepository.UpdateStatus")
	defer span.End()

	result, err := r.db.ExecContext(ctx, `
		UPDATE orders
		SET    status = $1, version = version + 1, updated_at = NOW()
		WHERE  id = $2 AND version = $3`,
		string(newStatus), id, expectedVersion,
	)
	if err != nil {
		span.RecordError(err)
		return fmt.Errorf("OrderRepository.UpdateStatus: %w", err)
	}

	rows, _ := result.RowsAffected()
	if rows == 0 {
		return fmt.Errorf("OrderRepository.UpdateStatus: %w (concurrent update detected)", order.ErrInvalidStatus)
	}
	return nil
}

// MarkConfirmed sets the order to CONFIRMED and records confirmation timestamp.
func (r *OrderRepository) MarkConfirmed(ctx context.Context, id string, paymentID string) error {
	_, err := r.db.ExecContext(ctx, `
		UPDATE orders
		SET status = 'CONFIRMED', confirmed_at = NOW(), updated_at = NOW(),
		    metadata = metadata || jsonb_build_object('payment_id', $2)
		WHERE id = $1`,
		id, paymentID,
	)
	return err
}

// MarkCancelled sets the order to CANCELLED.
func (r *OrderRepository) MarkCancelled(ctx context.Context, id string, reason string) error {
	_, err := r.db.ExecContext(ctx, `
		UPDATE orders
		SET status = 'CANCELLED', cancelled_at = NOW(), updated_at = NOW(),
		    metadata = metadata || jsonb_build_object('cancel_reason', $2)
		WHERE id = $1`,
		id, reason,
	)
	return err
}

// GetByIdempotencyKey retrieves an order by its idempotency key.
func (r *OrderRepository) GetByIdempotencyKey(ctx context.Context, key string) (*order.Order, error) {
	var id string
	err := r.db.QueryRowContext(ctx,
		`SELECT id FROM orders WHERE idempotency_key = $1`, key,
	).Scan(&id)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return r.GetByID(ctx, id)
}

// ListByCustomer returns paginated orders for a customer.
func (r *OrderRepository) ListByCustomer(ctx context.Context, customerID, tenantID string, limit int, cursor string) ([]*order.Order, string, error) {
	// Cursor-based pagination using created_at + id
	query := `
		SELECT id, customer_id, tenant_id, status, total_amount, currency, created_at, updated_at, version
		FROM orders
		WHERE customer_id = $1 AND tenant_id = $2
		  AND ($3::timestamptz IS NULL OR created_at < $3::timestamptz)
		ORDER BY created_at DESC
		LIMIT $4`

	rows, err := r.db.QueryContext(ctx, query, customerID, tenantID, nullableString(cursor), limit+1)
	if err != nil {
		return nil, "", fmt.Errorf("OrderRepository.ListByCustomer: %w", err)
	}
	defer rows.Close()

	var orders []*order.Order
	for rows.Next() {
		o := &order.Order{}
		if err := rows.Scan(&o.ID, &o.CustomerID, &o.TenantID, &o.Status, &o.TotalAmount, &o.Currency, &o.CreatedAt, &o.UpdatedAt, &o.Version); err != nil {
			return nil, "", err
		}
		orders = append(orders, o)
	}

	var nextCursor string
	if len(orders) > limit {
		nextCursor = orders[limit].CreatedAt.Format(time.RFC3339Nano)
		orders = orders[:limit]
	}

	return orders, nextCursor, rows.Err()
}

// ── Outbox Repository ─────────────────────────────────────────

// OutboxRepository persists domain events to the outbox table.
type OutboxRepository struct {
	db     *sql.DB
	tracer trace.Tracer
}

// NewOutboxRepository creates a new OutboxRepository.
func NewOutboxRepository(db *sql.DB, tracer trace.Tracer) *OutboxRepository {
	return &OutboxRepository{db: db, tracer: tracer}
}

// PublishEvent writes an event to the outbox. Must be called within a transaction.
func (r *OutboxRepository) PublishEvent(ctx context.Context, _ order.TxContext, evt order.OutboxEvent) error {
	payloadJSON, err := marshalJSON(evt.Payload)
	if err != nil {
		return fmt.Errorf("OutboxRepository.PublishEvent: marshal payload: %w", err)
	}

	_, err = r.db.ExecContext(ctx, `
		INSERT INTO outbox_events (id, aggregate_id, aggregate_type, event_type, event_id, payload, status, created_at)
		VALUES ($1,$2,$3,$4,$5,$6,'PENDING',$7)`,
		uuid.NewString(), evt.AggregateID, evt.AggregateType, evt.EventType, uuid.NewString(),
		payloadJSON, time.Now().UTC(),
	)
	return err
}

// ── Saga Repository ───────────────────────────────────────────

// SagaRepository persists saga state machine records.
type SagaRepository struct {
	db     *sql.DB
	tracer trace.Tracer
}

// NewSagaRepository creates a new SagaRepository.
func NewSagaRepository(db *sql.DB, tracer trace.Tracer) *SagaRepository {
	return &SagaRepository{db: db, tracer: tracer}
}

// Create persists a new saga record.
func (r *SagaRepository) Create(ctx context.Context, rec *saga.Record) error {
	ctx, span := r.tracer.Start(ctx, "postgres.SagaRepository.Create", trace.WithAttributes(attribute.String("order_id", rec.OrderID)))
	defer span.End()

	if rec.ID == "" {
		rec.ID = uuid.NewString()
	}
	_, err := r.db.ExecContext(ctx, `
		INSERT INTO saga_records (id, order_id, state, payload, last_event, retry_count, timeout_at, created_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)`,
		rec.ID, rec.OrderID, string(rec.State), rec.Payload, rec.LastEvent, rec.RetryCount, rec.TimeoutAt, rec.CreatedAt, rec.UpdatedAt,
	)
	return err
}

// GetByOrderID retrieves a saga record by order ID.
func (r *SagaRepository) GetByOrderID(ctx context.Context, orderID string) (*saga.Record, error) {
	ctx, span := r.tracer.Start(ctx, "postgres.SagaRepository.GetByOrderID", trace.WithAttributes(attribute.String("order_id", orderID)))
	defer span.End()

	var rec saga.Record
	var stateStr string
	err := r.db.QueryRowContext(ctx, `
		SELECT id, order_id, state, payload, last_event, retry_count, timeout_at, created_at, updated_at
		FROM saga_records WHERE order_id = $1`, orderID,
	).Scan(
		&rec.ID, &rec.OrderID, &stateStr, &rec.Payload, &rec.LastEvent, &rec.RetryCount, &rec.TimeoutAt, &rec.CreatedAt, &rec.UpdatedAt,
	)
	if err != nil {
		if err == sql.ErrNoRows {
			return nil, fmt.Errorf("saga record not found")
		}
		return nil, err
	}
	rec.State = saga.State(stateStr)
	return &rec, nil
}

// UpdateState updates the saga state.
func (r *SagaRepository) UpdateState(ctx context.Context, orderID string, newState saga.State, lastEvent string) error {
	ctx, span := r.tracer.Start(ctx, "postgres.SagaRepository.UpdateState", trace.WithAttributes(attribute.String("order_id", orderID)))
	defer span.End()

	res, err := r.db.ExecContext(ctx, `
		UPDATE saga_records
		SET state = $1, last_event = $2, updated_at = NOW()
		WHERE order_id = $3`,
		string(newState), lastEvent, orderID,
	)
	if err != nil {
		return err
	}
	rows, _ := res.RowsAffected()
	if rows == 0 {
		return fmt.Errorf("saga record not found")
	}
	return nil
}

// ListTimedOut retrieves timed-out saga records.
func (r *SagaRepository) ListTimedOut(ctx context.Context, before time.Time) ([]*saga.Record, error) {
	ctx, span := r.tracer.Start(ctx, "postgres.SagaRepository.ListTimedOut")
	defer span.End()

	rows, err := r.db.QueryContext(ctx, `
		SELECT id, order_id, state, payload, last_event, retry_count, timeout_at, created_at, updated_at
		FROM saga_records WHERE timeout_at < $1 AND state NOT IN ('COMPLETED', 'CANCELLED')
		ORDER BY timeout_at ASC LIMIT 100`, before,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var records []*saga.Record
	for rows.Next() {
		var rec saga.Record
		var stateStr string
		if err := rows.Scan(&rec.ID, &rec.OrderID, &stateStr, &rec.Payload, &rec.LastEvent, &rec.RetryCount, &rec.TimeoutAt, &rec.CreatedAt, &rec.UpdatedAt); err != nil {
			return nil, err
		}
		rec.State = saga.State(stateStr)
		records = append(records, &rec)
	}
	return records, rows.Err()
}

// ── Private Helpers ───────────────────────────────────────────

func (r *OrderRepository) getItemsByOrderID(ctx context.Context, orderID string) ([]order.Item, error) {
	rows, err := r.db.QueryContext(ctx, `
		SELECT id, order_id, product_id, sku, name, quantity, unit_price, total_price
		FROM order_items WHERE order_id = $1`, orderID,
	)
	if err != nil {
		return nil, fmt.Errorf("getItemsByOrderID: %w", err)
	}
	defer rows.Close()

	var items []order.Item
	for rows.Next() {
		var item order.Item
		if err := rows.Scan(&item.ID, &item.OrderID, &item.ProductID, &item.SKU, &item.Name, &item.Quantity, &item.UnitPrice, &item.TotalPrice); err != nil {
			return nil, err
		}
		items = append(items, item)
	}
	return items, rows.Err()
}

// Stubs — production implementations would use encoding/json properly.
func addressToJSON(_ order.Address) string   { return "{}" }
func metadataToJSON(_ map[string]string) string { return "{}" }
func orderCreatedPayloadJSON(_ *order.Order) string { return "{}" }
func marshalJSON(_ interface{}) ([]byte, error) { return []byte("{}"), nil }
func nullableString(s string) interface{} {
	if s == "" {
		return nil
	}
	return s
}
