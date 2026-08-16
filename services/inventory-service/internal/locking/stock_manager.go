// Package locking provides optimistic concurrency control for inventory stock levels.
// It implements Compare-And-Swap (CAS) updates using PostgreSQL version columns,
// avoiding SELECT FOR UPDATE row locks that degrade under high concurrency.
package locking

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/zap"
)

// ErrOptimisticConflict is returned when a CAS update fails due to a concurrent modification.
var ErrOptimisticConflict = errors.New("optimistic lock conflict: concurrent modification detected")

// ErrInsufficientStock is returned when available stock is less than requested.
var ErrInsufficientStock = errors.New("insufficient stock available")

// ErrProductNotFound is returned when the product does not exist in inventory.
var ErrProductNotFound = errors.New("product not found in inventory")

const (
	// maxRetries is the maximum number of CAS retry attempts before failing.
	maxRetries = 3
	// retryDelay is the base delay between retries (with jitter).
	retryDelay = 10 * time.Millisecond
)

// StockManager manages atomic stock reservations using optimistic locking.
type StockManager struct {
	db     *sql.DB
	log    *zap.Logger
	tracer trace.Tracer
}

// NewStockManager creates a new StockManager.
func NewStockManager(db *sql.DB, log *zap.Logger, tracer trace.Tracer) *StockManager {
	return &StockManager{db: db, log: log, tracer: tracer}
}

// ReservationRequest specifies a stock reservation for a single product.
type ReservationRequest struct {
	ProductID string
	SKU       string
	Quantity  int
}

// ReservationResult is the outcome of a successful stock reservation.
type ReservationResult struct {
	ProductID    string
	ReservedQty  int
	NewAvailable int
	Version      int
}

// Reserve atomically reserves stock for the given items using CAS retries.
// If any item fails (insufficient stock), the entire reservation is rolled back.
func (m *StockManager) Reserve(ctx context.Context, orderID string, items []ReservationRequest) ([]ReservationResult, error) {
	ctx, span := m.tracer.Start(ctx, "locking.StockManager.Reserve",
		trace.WithAttributes(
			attribute.String("order_id", orderID),
			attribute.Int("item_count", len(items)),
		),
	)
	defer span.End()

	tx, err := m.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return nil, fmt.Errorf("StockManager.Reserve: begin tx: %w", err)
	}
	defer tx.Rollback() //nolint:errcheck

	results := make([]ReservationResult, 0, len(items))

	for _, item := range items {
		result, errItem := m.reserveItemWithRetry(ctx, tx, orderID, item)
		if errItem != nil {
			span.RecordError(errItem)
			return nil, errItem // triggers tx.Rollback() via defer
		}
		results = append(results, *result)
	}

	// Insert reservation record
	reservationID := generateID()
	expiresAt := time.Now().UTC().Add(30 * time.Minute)

	for _, item := range items {
		_, err = tx.ExecContext(ctx, `
			INSERT INTO stock_reservations (id, order_id, product_id, quantity, status, reserved_at, expires_at)
			VALUES ($1, $2, $3, $4, 'ACTIVE', NOW(), $5)`,
			generateID(), orderID, item.ProductID, item.Quantity, expiresAt,
		)
		if err != nil {
			return nil, fmt.Errorf("StockManager.Reserve: insert reservation: %w", err)
		}
	}

	_ = reservationID

	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("StockManager.Reserve: commit: %w", err)
	}

	m.log.Info("stock reserved",
		zap.String("order_id", orderID),
		zap.Int("items", len(items)),
	)
	return results, nil
}

// reserveItemWithRetry performs a CAS update with up to maxRetries attempts.
func (m *StockManager) reserveItemWithRetry(ctx context.Context, tx *sql.Tx, orderID string, item ReservationRequest) (*ReservationResult, error) {
	for attempt := 1; attempt <= maxRetries; attempt++ {
		result, err := m.casReserve(ctx, tx, item)
		if err == nil {
			if attempt > 1 {
				m.log.Debug("CAS reserve succeeded after retry",
					zap.Int("attempt", attempt),
					zap.String("product_id", item.ProductID),
				)
			}
			return result, nil
		}

		if errors.Is(err, ErrInsufficientStock) || errors.Is(err, ErrProductNotFound) {
			return nil, err // no point retrying these
		}

		if errors.Is(err, ErrOptimisticConflict) && attempt < maxRetries {
			m.log.Debug("CAS conflict, retrying",
				zap.Int("attempt", attempt),
				zap.String("product_id", item.ProductID),
			)
			// Jittered backoff
			jitter := time.Duration(attempt) * retryDelay
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(jitter):
			}
			continue
		}

		return nil, fmt.Errorf("reserve item %s after %d attempts: %w", item.ProductID, attempt, err)
	}
	return nil, fmt.Errorf("reserve item %s: all %d retries exhausted", item.ProductID, maxRetries)
}

// casReserve performs a single CAS update on stock_levels.
// Returns ErrOptimisticConflict if a concurrent modification was detected.
func (m *StockManager) casReserve(ctx context.Context, tx *sql.Tx, item ReservationRequest) (*ReservationResult, error) {
	// Read current state
	var (
		currentVersion int
		availableQty   int
	)
	err := tx.QueryRowContext(ctx,
		`SELECT version, available_qty FROM stock_levels WHERE product_id = $1 FOR NO KEY UPDATE`,
		item.ProductID,
	).Scan(&currentVersion, &availableQty)

	if err == sql.ErrNoRows {
		return nil, ErrProductNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("casReserve: read stock: %w", err)
	}
	if availableQty < item.Quantity {
		return nil, fmt.Errorf("%w: product=%s requested=%d available=%d",
			ErrInsufficientStock, item.ProductID, item.Quantity, availableQty)
	}

	// Perform CAS update (version column acts as optimistic lock)
	result, err := tx.ExecContext(ctx, `
		UPDATE stock_levels
		SET
			available_qty = available_qty - $1,
			reserved_qty  = reserved_qty  + $1,
			version       = version + 1,
			updated_at    = NOW()
		WHERE
			product_id    = $2
			AND version   = $3          -- CAS condition
			AND available_qty >= $1`, // double-check qty in same statement
		item.Quantity, item.ProductID, currentVersion,
	)
	if err != nil {
		return nil, fmt.Errorf("casReserve: update: %w", err)
	}

	rows, _ := result.RowsAffected()
	if rows == 0 {
		return nil, ErrOptimisticConflict
	}

	return &ReservationResult{
		ProductID:    item.ProductID,
		ReservedQty:  item.Quantity,
		NewAvailable: availableQty - item.Quantity,
		Version:      currentVersion + 1,
	}, nil
}

// Release atomically returns reserved stock back to available.
func (m *StockManager) Release(ctx context.Context, orderID string) error {
	ctx, span := m.tracer.Start(ctx, "locking.StockManager.Release",
		trace.WithAttributes(attribute.String("order_id", orderID)),
	)
	defer span.End()

	tx, err := m.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return fmt.Errorf("StockManager.Release: begin tx: %w", err)
	}
	defer tx.Rollback() //nolint:errcheck

	// Get all active reservations for this order
	rows, err := tx.QueryContext(ctx,
		`SELECT product_id, quantity FROM stock_reservations
		 WHERE order_id = $1 AND status = 'ACTIVE'`, orderID)
	if err != nil {
		return fmt.Errorf("StockManager.Release: query reservations: %w", err)
	}
	defer rows.Close()

	type reservationRow struct {
		ProductID string
		Quantity  int
	}

	var reservations []reservationRow
	for rows.Next() {
		var r reservationRow
		if scanErr := rows.Scan(&r.ProductID, &r.Quantity); scanErr != nil {
			return scanErr
		}
		reservations = append(reservations, r)
	}

	// Return stock for each reservation
	for _, r := range reservations {
		_, execErr := tx.ExecContext(ctx, `
			UPDATE stock_levels
			SET available_qty = available_qty + $1,
			    reserved_qty  = reserved_qty  - $1,
			    version       = version + 1,
			    updated_at    = NOW()
			WHERE product_id = $2`,
			r.Quantity, r.ProductID,
		)
		if execErr != nil {
			span.RecordError(execErr)
			return fmt.Errorf("StockManager.Release: return stock for %s: %w", r.ProductID, execErr)
		}
	}

	// Mark reservation as released
	_, err = tx.ExecContext(ctx,
		`UPDATE stock_reservations SET status = 'RELEASED', released_at = NOW() WHERE order_id = $1`,
		orderID,
	)
	if err != nil {
		return fmt.Errorf("StockManager.Release: mark released: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("StockManager.Release: commit: %w", err)
	}

	m.log.Info("stock released", zap.String("order_id", orderID), zap.Int("items", len(reservations)))
	return nil
}

func generateID() string {
	return fmt.Sprintf("%d", time.Now().UnixNano())
}
