// Package saga implements the Orchestrated Saga pattern for the order lifecycle.
// The orchestrator drives the distributed transaction across Order, Inventory,
// and Payment services by consuming Kafka events and emitting compensating commands.
package saga

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/zap"

	"github.com/org/platform/services/order-service/internal/domain/order"
	"github.com/org/platform/shared/events"
)

// ── Saga State ────────────────────────────────────────────────

// State represents the saga's coordination state (separate from order status).
type State string

const (
	StateStarted             State = "STARTED"
	StateInventoryRequested  State = "INVENTORY_REQUESTED"
	StateInventoryReserved   State = "INVENTORY_RESERVED"
	StatePaymentRequested    State = "PAYMENT_REQUESTED"
	StateCompleted           State = "COMPLETED"
	StateCompensating        State = "COMPENSATING"
	StateCancelled           State = "CANCELLED"
)

// Record holds the persisted saga state for an order.
type Record struct {
	ID          string
	OrderID     string
	State       State
	Payload     json.RawMessage
	LastEvent   string
	RetryCount  int
	CreatedAt   time.Time
	UpdatedAt   time.Time
	TimeoutAt   time.Time
}

// ── Ports ─────────────────────────────────────────────────────

// Repository persists and retrieves saga records.
type Repository interface {
	Create(ctx context.Context, rec *Record) error
	GetByOrderID(ctx context.Context, orderID string) (*Record, error)
	UpdateState(ctx context.Context, orderID string, newState State, lastEvent string) error
	ListTimedOut(ctx context.Context, before time.Time) ([]*Record, error)
}

// KafkaProducer publishes saga command events.
type KafkaProducer interface {
	Publish(ctx context.Context, topic string, key string, value interface{}) error
}

// ── Orchestrator ──────────────────────────────────────────────

// Orchestrator drives the saga workflow for the order lifecycle.
type Orchestrator struct {
	orderRepo Repository
	sagaRepo  Repository
	outbox    order.OutboxRepository
	producer  KafkaProducer
	log       *zap.Logger
	tracer    trace.Tracer
}

// NewOrchestrator creates a new saga Orchestrator.
func NewOrchestrator(
	orderRepo order.Repository,
	sagaRepo Repository,
	outbox order.OutboxRepository,
	producer KafkaProducer,
	log *zap.Logger,
	tracer trace.Tracer,
) *Orchestrator {
	return &Orchestrator{
		sagaRepo: sagaRepo,
		outbox:   outbox,
		producer: producer,
		log:      log,
		tracer:   tracer,
	}
}

// Start initialises the saga record for a newly created order.
// The outbox table already contains the OrderCreated event — Debezium
// will relay it to Kafka, which triggers the Inventory Service.
func (o *Orchestrator) Start(ctx context.Context, ord *order.Order) error {
	ctx, span := o.tracer.Start(ctx, "saga.Orchestrator.Start",
		trace.WithAttributes(attribute.String("order_id", ord.ID)),
	)
	defer span.End()

	payload, _ := json.Marshal(ord)
	rec := &Record{
		OrderID:   ord.ID,
		State:     StateInventoryRequested,
		Payload:   payload,
		LastEvent: events.EventTypeOrderCreated,
		TimeoutAt: time.Now().UTC().Add(15 * time.Minute),
		CreatedAt: time.Now().UTC(),
		UpdatedAt: time.Now().UTC(),
	}

	if err := o.sagaRepo.Create(ctx, rec); err != nil {
		return fmt.Errorf("saga.Start: persist saga record: %w", err)
	}

	o.log.Info("saga started", zap.String("order_id", ord.ID))
	return nil
}

// HandleInventoryReserved advances the saga: request payment.
func (o *Orchestrator) HandleInventoryReserved(ctx context.Context, ev events.InventoryReservedPayload) error {
	ctx, span := o.tracer.Start(ctx, "saga.Orchestrator.HandleInventoryReserved",
		trace.WithAttributes(attribute.String("order_id", ev.OrderID)),
	)
	defer span.End()

	rec, err := o.sagaRepo.GetByOrderID(ctx, ev.OrderID)
	if err != nil {
		return fmt.Errorf("saga.HandleInventoryReserved: get saga: %w", err)
	}

	if rec.State != StateInventoryRequested {
		o.log.Warn("unexpected saga state for InventoryReserved",
			zap.String("order_id", ev.OrderID),
			zap.String("state", string(rec.State)),
		)
		return nil // idempotent: already processed
	}

	// Advance state
	if err := o.sagaRepo.UpdateState(ctx, ev.OrderID, StatePaymentRequested, events.EventTypeInventoryReserved); err != nil {
		return fmt.Errorf("saga.HandleInventoryReserved: update state: %w", err)
	}

	var ord order.Order
	if err := json.Unmarshal(rec.Payload, &ord); err != nil {
		return fmt.Errorf("saga.HandleInventoryReserved: unmarshal payload: %w", err)
	}

	// Emit PaymentRequested event to Kafka (payment-service will consume it)
	paymentReq := events.PaymentRequestedPayload{
		OrderID:            ev.OrderID,
		CustomerID:         ord.CustomerID,
		IdempotencyKey:     fmt.Sprintf("payment-%s", ev.OrderID), // deterministic key
		Amount:             ord.TotalAmount,
		Currency:           ord.Currency,
		PaymentMethodToken: "mock-token", // In a real app, this comes from order metadata
		Gateway:            "stripe",
	}

	if err := o.producer.Publish(ctx, "payment-events", ev.OrderID, events.EventEnvelope{
		EventType:     events.EventTypePaymentRequested,
		AggregateID:   ev.OrderID,
		AggregateType: "ORDER",
		Payload:       paymentReq,
	}); err != nil {
		return fmt.Errorf("saga.HandleInventoryReserved: publish PaymentRequested: %w", err)
	}

	o.log.Info("saga: inventory reserved, payment requested",
		zap.String("order_id", ev.OrderID),
		zap.String("reservation_id", ev.ReservationID),
	)
	return nil
}

// HandleInventoryFailed triggers compensation: cancel order.
func (o *Orchestrator) HandleInventoryFailed(ctx context.Context, ev events.InventoryFailedPayload) error {
	ctx, span := o.tracer.Start(ctx, "saga.Orchestrator.HandleInventoryFailed",
		trace.WithAttributes(attribute.String("order_id", ev.OrderID)),
	)
	defer span.End()

	if err := o.sagaRepo.UpdateState(ctx, ev.OrderID, StateCancelled, events.EventTypeInventoryFailed); err != nil {
		return fmt.Errorf("saga.HandleInventoryFailed: update state: %w", err)
	}

	// No inventory to release — just cancel the order
	if err := o.producer.Publish(ctx, "order-events", ev.OrderID, events.EventEnvelope{
		EventType:     events.EventTypeOrderCancelled,
		AggregateID:   ev.OrderID,
		AggregateType: "ORDER",
		Payload: events.OrderCancelledPayload{
			OrderID:     ev.OrderID,
			Reason:      fmt.Sprintf("INVENTORY_FAILED: %s", ev.Reason),
			CancelledAt: time.Now().UTC(),
		},
	}); err != nil {
		return fmt.Errorf("saga.HandleInventoryFailed: publish OrderCancelled: %w", err)
	}

	o.log.Warn("saga: inventory failed, order cancelled",
		zap.String("order_id", ev.OrderID),
		zap.String("reason", ev.Reason),
	)
	return nil
}

// HandlePaymentCompleted completes the saga: confirm order.
func (o *Orchestrator) HandlePaymentCompleted(ctx context.Context, ev events.PaymentCompletedPayload) error {
	ctx, span := o.tracer.Start(ctx, "saga.Orchestrator.HandlePaymentCompleted",
		trace.WithAttributes(attribute.String("order_id", ev.OrderID)),
	)
	defer span.End()

	rec, err := o.sagaRepo.GetByOrderID(ctx, ev.OrderID)
	if err != nil {
		return fmt.Errorf("saga.HandlePaymentCompleted: get saga: %w", err)
	}
	if rec.State == StateCompleted {
		return nil // already completed
	}

	if err := o.sagaRepo.UpdateState(ctx, ev.OrderID, StateCompleted, events.EventTypePaymentCompleted); err != nil {
		return fmt.Errorf("saga.HandlePaymentCompleted: update state: %w", err)
	}

	var ord order.Order
	if err := json.Unmarshal(rec.Payload, &ord); err != nil {
		return fmt.Errorf("saga.HandlePaymentCompleted: unmarshal payload: %w", err)
	}

	// Publish OrderConfirmed
	if err := o.producer.Publish(ctx, "order-events", ev.OrderID, events.EventEnvelope{
		EventType:     events.EventTypeOrderConfirmed,
		AggregateID:   ev.OrderID,
		AggregateType: "ORDER",
		Payload: events.OrderConfirmedPayload{
			OrderID:     ev.OrderID,
			CustomerID:  ord.CustomerID,
			PaymentID:   ev.PaymentID,
			TotalAmount: ev.Amount,
			Currency:    ev.Currency,
			ConfirmedAt: time.Now().UTC(),
		},
	}); err != nil {
		return fmt.Errorf("saga.HandlePaymentCompleted: publish OrderConfirmed: %w", err)
	}

	o.log.Info("saga completed: order confirmed",
		zap.String("order_id", ev.OrderID),
		zap.String("payment_id", ev.PaymentID),
	)
	return nil
}

// HandlePaymentFailed triggers full compensation: release inventory + cancel order.
func (o *Orchestrator) HandlePaymentFailed(ctx context.Context, ev events.PaymentFailedPayload) error {
	ctx, span := o.tracer.Start(ctx, "saga.Orchestrator.HandlePaymentFailed",
		trace.WithAttributes(attribute.String("order_id", ev.OrderID)),
	)
	defer span.End()

	if err := o.sagaRepo.UpdateState(ctx, ev.OrderID, StateCompensating, events.EventTypePaymentFailed); err != nil {
		return fmt.Errorf("saga.HandlePaymentFailed: update state: %w", err)
	}

	// Step 1: Release inventory reservation
	if err := o.producer.Publish(ctx, "inventory-events", ev.OrderID, events.EventEnvelope{
		EventType:     "ReleaseInventoryRequested",
		AggregateID:   ev.OrderID,
		AggregateType: "ORDER",
		Payload:       map[string]string{"order_id": ev.OrderID, "reason": ev.FailureCode},
	}); err != nil {
		return fmt.Errorf("saga.HandlePaymentFailed: publish ReleaseInventory: %w", err)
	}

	o.log.Warn("saga: payment failed, compensation started",
		zap.String("order_id", ev.OrderID),
		zap.String("failure_code", ev.FailureCode),
		zap.String("failure_message", ev.FailureMessage),
	)
	return nil
}

// RunTimeoutScanner periodically checks for stuck sagas and cancels them.
func (o *Orchestrator) RunTimeoutScanner(ctx context.Context, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			o.scanTimedOutSagas(ctx)
		}
	}
}

func (o *Orchestrator) scanTimedOutSagas(ctx context.Context) {
	recs, err := o.sagaRepo.ListTimedOut(ctx, time.Now().UTC())
	if err != nil {
		o.log.Error("saga timeout scanner: list error", zap.Error(err))
		return
	}

	for _, rec := range recs {
		o.log.Warn("saga timed out, triggering compensation",
			zap.String("order_id", rec.OrderID),
			zap.String("state", string(rec.State)),
			zap.Time("timeout_at", rec.TimeoutAt),
		)

		_ = o.sagaRepo.UpdateState(ctx, rec.OrderID, StateCompensating, "TIMEOUT")
		_ = o.producer.Publish(ctx, "inventory-events", rec.OrderID, events.EventEnvelope{
			EventType:   "ReleaseInventoryRequested",
			AggregateID: rec.OrderID,
			Payload:     map[string]string{"order_id": rec.OrderID, "reason": "SAGA_TIMEOUT"},
		})
	}
}
