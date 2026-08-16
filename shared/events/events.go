// Package events defines all Kafka event schemas for the platform.
// All events implement the DomainEvent interface and can be marshalled to JSON.
package events

import (
	"time"
)

// ── Base Event ───────────────────────────────────────────────

// DomainEvent is the base interface all platform events must implement.
type DomainEvent interface {
	GetEventID() string
	GetEventType() string
	GetAggregateID() string
	GetAggregateType() string
	GetTimestamp() time.Time
	GetVersion() int
}

// EventEnvelope wraps any domain event for Kafka transmission.
type EventEnvelope struct {
	EventID       string            `json:"eventId"`
	EventType     string            `json:"eventType"`
	AggregateID   string            `json:"aggregateId"`
	AggregateType string            `json:"aggregateType"`
	Timestamp     time.Time         `json:"timestamp"`
	Version       int               `json:"version"`
	TraceContext  TraceContext       `json:"traceContext"`
	Payload       interface{}       `json:"payload"`
	Metadata      map[string]string `json:"metadata,omitempty"`
}

// TraceContext carries OpenTelemetry trace propagation data.
type TraceContext struct {
	TraceID    string `json:"traceId"`
	SpanID     string `json:"spanId"`
	TraceFlags string `json:"traceFlags"`
}

// ── Order Events ─────────────────────────────────────────────

const (
	EventTypeOrderCreated   = "OrderCreated"
	EventTypeOrderConfirmed = "OrderConfirmed"
	EventTypeOrderCancelled = "OrderCancelled"
)

// OrderCreatedPayload is emitted when an order is first persisted.
type OrderCreatedPayload struct {
	OrderID         string      `json:"orderId"`
	CustomerID      string      `json:"customerId"`
	TenantID        string      `json:"tenantId"`
	IdempotencyKey  string      `json:"idempotencyKey"`
	Items           []OrderItem `json:"items"`
	TotalAmount     float64     `json:"totalAmount"`
	Currency        string      `json:"currency"`
	ShippingAddress Address     `json:"shippingAddress"`
}

// OrderConfirmedPayload is emitted when saga completes successfully.
type OrderConfirmedPayload struct {
	OrderID      string    `json:"orderId"`
	CustomerID   string    `json:"customerId"`
	TotalAmount  float64   `json:"totalAmount"`
	Currency     string    `json:"currency"`
	PaymentID    string    `json:"paymentId"`
	ConfirmedAt  time.Time `json:"confirmedAt"`
}

// OrderCancelledPayload is emitted when saga compensates.
type OrderCancelledPayload struct {
	OrderID     string    `json:"orderId"`
	CustomerID  string    `json:"customerId"`
	Reason      string    `json:"reason"`
	CancelledAt time.Time `json:"cancelledAt"`
}

// ── Inventory Events ─────────────────────────────────────────

const (
	EventTypeInventoryReserved = "InventoryReserved"
	EventTypeInventoryFailed   = "InventoryFailed"
	EventTypeInventoryReleased = "InventoryReleased"
)

// InventoryReservedPayload is emitted when stock is successfully reserved.
type InventoryReservedPayload struct {
	OrderID       string          `json:"orderId"`
	ReservationID string          `json:"reservationId"`
	Items         []ReservedItem  `json:"items"`
	ReservedAt    time.Time       `json:"reservedAt"`
	ExpiresAt     time.Time       `json:"expiresAt"`
}

// InventoryFailedPayload is emitted when stock reservation fails.
type InventoryFailedPayload struct {
	OrderID     string       `json:"orderId"`
	Reason      string       `json:"reason"` // "INSUFFICIENT_STOCK" | "PRODUCT_NOT_FOUND"
	FailedItems []FailedItem `json:"failedItems"`
}

// InventoryReleasedPayload is emitted after compensation releases stock.
type InventoryReleasedPayload struct {
	OrderID       string    `json:"orderId"`
	ReservationID string    `json:"reservationId"`
	ReleasedAt    time.Time `json:"releasedAt"`
}

// ── Payment Events ────────────────────────────────────────────

const (
	EventTypePaymentRequested = "PaymentRequested"
	EventTypePaymentCompleted = "PaymentCompleted"
	EventTypePaymentFailed    = "PaymentFailed"
	EventTypePaymentRefunded  = "PaymentRefunded"
)

// PaymentRequestedPayload is emitted by order saga to trigger payment.
type PaymentRequestedPayload struct {
	OrderID            string  `json:"orderId"`
	CustomerID         string  `json:"customerId"`
	IdempotencyKey     string  `json:"idempotencyKey"`
	Amount             float64 `json:"amount"`
	Currency           string  `json:"currency"`
	PaymentMethodToken string  `json:"paymentMethodToken"`
	Gateway            string  `json:"gateway"`
}

// PaymentCompletedPayload is emitted when payment gateway confirms charge.
type PaymentCompletedPayload struct {
	PaymentID        string    `json:"paymentId"`
	OrderID          string    `json:"orderId"`
	GatewayPaymentID string    `json:"gatewayPaymentId"`
	Amount           float64   `json:"amount"`
	Currency         string    `json:"currency"`
	ProcessedAt      time.Time `json:"processedAt"`
}

// PaymentFailedPayload is emitted when gateway declines or errors.
type PaymentFailedPayload struct {
	PaymentID      string    `json:"paymentId"`
	OrderID        string    `json:"orderId"`
	FailureCode    string    `json:"failureCode"`
	FailureMessage string    `json:"failureMessage"`
	FailedAt       time.Time `json:"failedAt"`
}

// ── Supporting Types ──────────────────────────────────────────

type OrderItem struct {
	ProductID  string  `json:"productId"`
	SKU        string  `json:"sku"`
	Name       string  `json:"name"`
	Quantity   int     `json:"quantity"`
	UnitPrice  float64 `json:"unitPrice"`
	TotalPrice float64 `json:"totalPrice"`
}

type Address struct {
	Line1   string `json:"line1"`
	Line2   string `json:"line2,omitempty"`
	City    string `json:"city"`
	State   string `json:"state"`
	Zip     string `json:"zip"`
	Country string `json:"country"`
}

type ReservedItem struct {
	ProductID   string `json:"productId"`
	SKU         string `json:"sku"`
	ReservedQty int    `json:"reservedQty"`
}

type FailedItem struct {
	ProductID    string `json:"productId"`
	SKU          string `json:"sku"`
	RequestedQty int    `json:"requestedQty"`
	AvailableQty int    `json:"availableQty"`
	Reason       string `json:"reason"`
}
