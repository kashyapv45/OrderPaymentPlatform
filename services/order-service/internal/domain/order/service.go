// Package order contains the core domain logic for order management.
package order

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/zap"

	"github.com/org/platform/shared/events"
)

// ── Domain Errors ─────────────────────────────────────────────

var (
	ErrOrderNotFound       = errors.New("order not found")
	ErrDuplicateRequest    = errors.New("duplicate request: idempotency key already used")
	ErrInvalidStatus       = errors.New("order status transition not allowed")
	ErrInsufficientItems   = errors.New("order must have at least one item")
	ErrInvalidAmount       = errors.New("order total amount must be positive")
	ErrUnauthorized        = errors.New("unauthorized: user does not own this order")
)

// ── Domain Types ──────────────────────────────────────────────

// Status represents the order lifecycle state.
type Status string

const (
	StatusPending              Status = "PENDING"
	StatusInventoryReserving   Status = "INVENTORY_RESERVING"
	StatusInventoryReserved    Status = "INVENTORY_RESERVED"
	StatusPaymentProcessing    Status = "PAYMENT_PROCESSING"
	StatusConfirmed            Status = "CONFIRMED"
	StatusCompensating         Status = "COMPENSATING"
	StatusCancelled            Status = "CANCELLED"
)

// AllowedTransitions defines valid state machine transitions.
var AllowedTransitions = map[Status][]Status{
	StatusPending:            {StatusInventoryReserving, StatusCancelled},
	StatusInventoryReserving: {StatusInventoryReserved, StatusCompensating},
	StatusInventoryReserved:  {StatusPaymentProcessing, StatusCompensating},
	StatusPaymentProcessing:  {StatusConfirmed, StatusCompensating},
	StatusCompensating:       {StatusCancelled},
	StatusConfirmed:          {}, // terminal
	StatusCancelled:          {}, // terminal
}

// Order is the central aggregate of this bounded context.
type Order struct {
	ID              string
	CustomerID      string
	TenantID        string
	IdempotencyKey  string
	Status          Status
	Items           []Item
	TotalAmount     float64
	Currency        string
	ShippingAddress Address
	Metadata        map[string]string
	Version         int
	CreatedAt       time.Time
	UpdatedAt       time.Time
	ConfirmedAt     *time.Time
	CancelledAt     *time.Time
}

// Item represents a single line item within an order.
type Item struct {
	ID         string
	OrderID    string
	ProductID  string
	SKU        string
	Name       string
	Quantity   int
	UnitPrice  float64
	TotalPrice float64
}

// Address is the shipping destination.
type Address struct {
	Line1   string
	Line2   string
	City    string
	State   string
	Zip     string
	Country string
}

// CreateOrderCommand is the input for placing a new order.
type CreateOrderCommand struct {
	CustomerID      string
	TenantID        string
	IdempotencyKey  string
	Items           []ItemInput
	ShippingAddress Address
	Currency        string
	Metadata        map[string]string
}

// ItemInput is the raw input for an order line item.
type ItemInput struct {
	ProductID string
	SKU       string
	Name      string
	Quantity  int
	UnitPrice float64
}

// ── Ports (Interfaces) ────────────────────────────────────────

// Repository defines the data access contract for orders.
type Repository interface {
	Create(ctx context.Context, order *Order) error
	GetByID(ctx context.Context, id string) (*Order, error)
	GetByIdempotencyKey(ctx context.Context, key string) (*Order, error)
	UpdateStatus(ctx context.Context, id string, newStatus Status, expectedVersion int) error
	ListByCustomer(ctx context.Context, customerID, tenantID string, limit int, cursor string) ([]*Order, string, error)
	MarkConfirmed(ctx context.Context, id string, paymentID string) error
	MarkCancelled(ctx context.Context, id string, reason string) error
}

// OutboxRepository persists domain events in the transactional outbox.
type OutboxRepository interface {
	PublishEvent(ctx context.Context, tx TxContext, event OutboxEvent) error
}

// TxContext carries an active DB transaction handle.
type TxContext interface{}

// IdempotencyCache checks and stores idempotency keys.
type IdempotencyCache interface {
	Get(ctx context.Context, key string) (*CachedResponse, error)
	Set(ctx context.Context, key string, response *CachedResponse) error
}

// SagaOrchestrator drives the distributed transaction workflow.
type SagaOrchestrator interface {
	Start(ctx context.Context, order *Order) error
	HandleInventoryReserved(ctx context.Context, event events.InventoryReservedPayload) error
	HandleInventoryFailed(ctx context.Context, event events.InventoryFailedPayload) error
	HandlePaymentCompleted(ctx context.Context, event events.PaymentCompletedPayload) error
	HandlePaymentFailed(ctx context.Context, event events.PaymentFailedPayload) error
}

// CachedResponse stores the result of a previously processed idempotent request.
type CachedResponse struct {
	OrderID   string
	Status    Status
	CreatedAt time.Time
}

// OutboxEvent is a domain event record written to the outbox table.
type OutboxEvent struct {
	AggregateID   string
	AggregateType string
	EventType     string
	Payload       interface{}
}

// ── Service ───────────────────────────────────────────────────

// Service implements the order use cases.
type Service struct {
	repo        Repository
	outbox      OutboxRepository
	idempotency IdempotencyCache
	saga        SagaOrchestrator
	log         *zap.Logger
	tracer      trace.Tracer
}

// NewService creates a new Order Service.
func NewService(
	repo Repository,
	outbox OutboxRepository,
	idempotency IdempotencyCache,
	saga SagaOrchestrator,
	log *zap.Logger,
	tracer trace.Tracer,
) *Service {
	return &Service{
		repo:        repo,
		outbox:      outbox,
		idempotency: idempotency,
		saga:        saga,
		log:         log,
		tracer:      tracer,
	}
}

// CreateOrder validates, persists, and initiates the saga for a new order.
// It is fully idempotent: repeated calls with the same IdempotencyKey return
// the same cached response without re-processing.
func (s *Service) CreateOrder(ctx context.Context, cmd CreateOrderCommand) (*Order, error) {
	ctx, span := s.tracer.Start(ctx, "order.Service.CreateOrder",
		trace.WithAttributes(
			attribute.String("customer_id", cmd.CustomerID),
			attribute.String("idempotency_key", cmd.IdempotencyKey),
		),
	)
	defer span.End()

	// ── Idempotency Check ────────────────────────────────────
	if cached, err := s.idempotency.Get(ctx, cmd.IdempotencyKey); err == nil && cached != nil {
		s.log.Info("idempotency hit — returning cached response",
			zap.String("idempotency_key", cmd.IdempotencyKey),
			zap.String("order_id", cached.OrderID),
		)
		return s.repo.GetByID(ctx, cached.OrderID)
	}

	// ── Input Validation ─────────────────────────────────────
	if err := validateCreateCommand(cmd); err != nil {
		span.RecordError(err)
		return nil, fmt.Errorf("validation failed: %w", err)
	}

	// ── Build Order Aggregate ────────────────────────────────
	now := time.Now().UTC()
	o := &Order{
		ID:              uuid.NewString(),
		CustomerID:      cmd.CustomerID,
		TenantID:        cmd.TenantID,
		IdempotencyKey:  cmd.IdempotencyKey,
		Status:          StatusPending,
		Items:           buildItems(cmd.Items),
		TotalAmount:     calculateTotal(cmd.Items),
		Currency:        cmd.Currency,
		ShippingAddress: cmd.ShippingAddress,
		Metadata:        cmd.Metadata,
		Version:         1,
		CreatedAt:       now,
		UpdatedAt:       now,
	}

	span.SetAttributes(attribute.String("order_id", o.ID))

	// ── Persist Order + Outbox Event (single ACID transaction) ─
	if err := s.repo.Create(ctx, o); err != nil {
		span.RecordError(err)
		return nil, fmt.Errorf("failed to persist order: %w", err)
	}

	// ── Cache Idempotency Key ────────────────────────────────
	if err := s.idempotency.Set(ctx, cmd.IdempotencyKey, &CachedResponse{
		OrderID:   o.ID,
		Status:    o.Status,
		CreatedAt: o.CreatedAt,
	}); err != nil {
		// Non-fatal: log and continue. Order is persisted.
		s.log.Warn("failed to cache idempotency key", zap.Error(err), zap.String("key", cmd.IdempotencyKey))
	}

	// ── Kick Off Saga ────────────────────────────────────────
	// This is async: Debezium reads the outbox and publishes to Kafka.
	// The saga orchestrator will process events from Kafka.
	if err := s.saga.Start(ctx, o); err != nil {
		// Saga start failure is non-fatal for the create response.
		// The saga timeout scanner will re-trigger stuck sagas.
		s.log.Error("failed to initiate saga", zap.Error(err), zap.String("order_id", o.ID))
	}

	s.log.Info("order created",
		zap.String("order_id", o.ID),
		zap.String("customer_id", o.CustomerID),
		zap.Float64("total_amount", o.TotalAmount),
	)

	return o, nil
}

// GetOrder retrieves an order by ID, enforcing tenant and ownership checks.
func (s *Service) GetOrder(ctx context.Context, orderID, customerID, tenantID string) (*Order, error) {
	ctx, span := s.tracer.Start(ctx, "order.Service.GetOrder",
		trace.WithAttributes(attribute.String("order_id", orderID)),
	)
	defer span.End()

	o, err := s.repo.GetByID(ctx, orderID)
	if err != nil {
		span.RecordError(err)
		return nil, err
	}

	// Ownership check
	if o.CustomerID != customerID || o.TenantID != tenantID {
		return nil, ErrUnauthorized
	}

	return o, nil
}

// CancelOrder transitions an order to CANCELLED and triggers compensation.
func (s *Service) CancelOrder(ctx context.Context, orderID, customerID, reason string) error {
	ctx, span := s.tracer.Start(ctx, "order.Service.CancelOrder",
		trace.WithAttributes(attribute.String("order_id", orderID)),
	)
	defer span.End()

	o, err := s.repo.GetByID(ctx, orderID)
	if err != nil {
		return err
	}

	if o.CustomerID != customerID {
		return ErrUnauthorized
	}

	// Only cancellable in terminal-pending states
	if o.Status == StatusConfirmed || o.Status == StatusCancelled {
		return fmt.Errorf("%w: cannot cancel order in status %s", ErrInvalidStatus, o.Status)
	}

	if err := s.repo.MarkCancelled(ctx, orderID, reason); err != nil {
		span.RecordError(err)
		return fmt.Errorf("failed to cancel order: %w", err)
	}

	s.log.Info("order cancelled",
		zap.String("order_id", orderID),
		zap.String("reason", reason),
	)

	return nil
}

// ── Private Helpers ───────────────────────────────────────────

func validateCreateCommand(cmd CreateOrderCommand) error {
	if cmd.CustomerID == "" {
		return fmt.Errorf("customer_id is required")
	}
	if cmd.IdempotencyKey == "" {
		return fmt.Errorf("idempotency_key is required")
	}
	if len(cmd.Items) == 0 {
		return ErrInsufficientItems
	}
	for _, item := range cmd.Items {
		if item.Quantity <= 0 {
			return fmt.Errorf("item quantity must be positive: %s", item.SKU)
		}
		if item.UnitPrice <= 0 {
			return fmt.Errorf("item unit_price must be positive: %s", item.SKU)
		}
	}
	if cmd.Currency == "" {
		return fmt.Errorf("currency is required")
	}
	return nil
}

func buildItems(inputs []ItemInput) []Item {
	items := make([]Item, 0, len(inputs))
	for _, in := range inputs {
		items = append(items, Item{
			ID:         uuid.NewString(),
			ProductID:  in.ProductID,
			SKU:        in.SKU,
			Name:       in.Name,
			Quantity:   in.Quantity,
			UnitPrice:  in.UnitPrice,
			TotalPrice: float64(in.Quantity) * in.UnitPrice,
		})
	}
	return items
}

func calculateTotal(items []ItemInput) float64 {
	var total float64
	for _, item := range items {
		total += float64(item.Quantity) * item.UnitPrice
	}
	return total
}
