-- ============================================================
-- Inventory Service Database Migrations
-- Tool: Goose (https://github.com/pressly/goose)
-- Run: goose postgres "$INVENTORY_DB_DSN" up
-- ============================================================

-- +goose Up
-- +goose StatementBegin

CREATE EXTENSION IF NOT EXISTS "pgcrypto";

-- ── Products ──────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS products (
    id           UUID         NOT NULL DEFAULT gen_random_uuid(),
    sku          VARCHAR(100) NOT NULL,
    name         VARCHAR(500) NOT NULL,
    description  TEXT,
    category     VARCHAR(100),
    weight_grams INTEGER,
    dimensions   JSONB,          -- { length, width, height, unit }
    metadata     JSONB        NOT NULL DEFAULT '{}',
    active       BOOLEAN      NOT NULL DEFAULT true,
    created_at   TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at   TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    CONSTRAINT products_pkey PRIMARY KEY (id),
    CONSTRAINT products_sku_unique UNIQUE (sku)
);

CREATE INDEX IF NOT EXISTS idx_products_sku ON products (sku);
CREATE INDEX IF NOT EXISTS idx_products_category ON products (category) WHERE active = true;

-- ── Stock Levels ──────────────────────────────────────────────
-- One record per (product, warehouse) pair.
-- Uses a version column for optimistic concurrency control (CAS updates).
CREATE TABLE IF NOT EXISTS stock_levels (
    id              UUID         NOT NULL DEFAULT gen_random_uuid(),
    product_id      UUID         NOT NULL REFERENCES products (id),
    warehouse_id    UUID         NOT NULL,
    total_qty       INTEGER      NOT NULL DEFAULT 0,
    available_qty   INTEGER      NOT NULL DEFAULT 0,
    reserved_qty    INTEGER      NOT NULL DEFAULT 0,
    damaged_qty     INTEGER      NOT NULL DEFAULT 0,
    reorder_point   INTEGER      NOT NULL DEFAULT 10,
    reorder_qty     INTEGER      NOT NULL DEFAULT 100,
    version         INTEGER      NOT NULL DEFAULT 1,  -- Optimistic lock version
    updated_at      TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    CONSTRAINT stock_levels_pkey PRIMARY KEY (id),
    CONSTRAINT stock_levels_product_warehouse_unique UNIQUE (product_id, warehouse_id),
    -- Invariant: available + reserved + damaged = total
    CONSTRAINT stock_qty_consistency
        CHECK (available_qty + reserved_qty + damaged_qty = total_qty),
    CONSTRAINT stock_qty_non_negative
        CHECK (available_qty >= 0 AND reserved_qty >= 0 AND total_qty >= 0 AND damaged_qty >= 0),
    CONSTRAINT stock_version_positive CHECK (version >= 1)
);

CREATE INDEX IF NOT EXISTS idx_stock_product ON stock_levels (product_id);
CREATE INDEX IF NOT EXISTS idx_stock_low ON stock_levels (product_id, available_qty)
    WHERE available_qty <= reorder_point;

-- ── Stock Reservations ────────────────────────────────────────
CREATE TABLE IF NOT EXISTS stock_reservations (
    id          UUID         NOT NULL DEFAULT gen_random_uuid(),
    order_id    UUID         NOT NULL,
    product_id  UUID         NOT NULL REFERENCES products (id),
    quantity    INTEGER      NOT NULL,
    status      VARCHAR(20)  NOT NULL DEFAULT 'ACTIVE',
    reserved_at TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    released_at TIMESTAMPTZ,
    consumed_at TIMESTAMPTZ,
    expires_at  TIMESTAMPTZ  NOT NULL DEFAULT NOW() + INTERVAL '30 minutes',
    CONSTRAINT stock_reservations_pkey PRIMARY KEY (id),
    CONSTRAINT stock_reservations_order_product_unique UNIQUE (order_id, product_id),
    CONSTRAINT stock_reservations_status_check CHECK (status IN ('ACTIVE', 'RELEASED', 'CONSUMED', 'EXPIRED')),
    CONSTRAINT stock_reservations_qty_positive CHECK (quantity > 0)
);

CREATE INDEX IF NOT EXISTS idx_reservations_order ON stock_reservations (order_id);
CREATE INDEX IF NOT EXISTS idx_reservations_product_active
    ON stock_reservations (product_id, status)
    WHERE status = 'ACTIVE';
CREATE INDEX IF NOT EXISTS idx_reservations_expiry
    ON stock_reservations (expires_at)
    WHERE status = 'ACTIVE';

-- ── Stock Movement Ledger (audit trail) ──────────────────────
CREATE TABLE IF NOT EXISTS stock_movements (
    id             UUID         NOT NULL DEFAULT gen_random_uuid(),
    product_id     UUID         NOT NULL REFERENCES products (id),
    warehouse_id   UUID         NOT NULL,
    order_id       UUID,
    movement_type  VARCHAR(50)  NOT NULL,
    -- RESERVED | RELEASED | CONSUMED | RECEIVED | ADJUSTED | DAMAGED
    quantity_delta INTEGER      NOT NULL,
    balance_after  INTEGER      NOT NULL,
    reference_id   VARCHAR(255),
    notes          TEXT,
    occurred_at    TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    CONSTRAINT stock_movements_pkey PRIMARY KEY (id)
);

CREATE INDEX IF NOT EXISTS idx_movements_product ON stock_movements (product_id, occurred_at DESC);
CREATE INDEX IF NOT EXISTS idx_movements_order ON stock_movements (order_id) WHERE order_id IS NOT NULL;

-- ── Expiry Scanner Function ────────────────────────────────────
-- Marks expired reservations and returns stock (run via cron every 5 min)
CREATE OR REPLACE FUNCTION expire_stale_reservations()
RETURNS INTEGER AS $$
DECLARE
    expired_count INTEGER;
BEGIN
    WITH expired AS (
        UPDATE stock_reservations
        SET status = 'EXPIRED'
        WHERE status = 'ACTIVE' AND expires_at < NOW()
        RETURNING product_id, quantity
    ),
    stock_update AS (
        UPDATE stock_levels sl
        SET
            available_qty = sl.available_qty + e.quantity,
            reserved_qty  = sl.reserved_qty  - e.quantity,
            version       = sl.version + 1,
            updated_at    = NOW()
        FROM expired e
        WHERE sl.product_id = e.product_id
    )
    SELECT COUNT(*) INTO expired_count FROM expired;

    RETURN expired_count;
END;
$$ LANGUAGE plpgsql;

-- ── Updated-at Triggers ───────────────────────────────────────
CREATE OR REPLACE FUNCTION update_updated_at_column()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = NOW();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER products_updated_at
    BEFORE UPDATE ON products
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

-- ── Seed Data (example warehouse) ────────────────────────────
INSERT INTO products (id, sku, name, category, active)
VALUES
    (gen_random_uuid(), 'WIDGET-001', 'Standard Widget', 'widgets', true),
    (gen_random_uuid(), 'GADGET-001', 'Premium Gadget',  'gadgets', true),
    (gen_random_uuid(), 'DOOHICK-001','Basic Doohickey',  'misc',    true)
ON CONFLICT (sku) DO NOTHING;

-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin
DROP TRIGGER IF EXISTS products_updated_at ON products;
DROP FUNCTION IF EXISTS update_updated_at_column();
DROP FUNCTION IF EXISTS expire_stale_reservations();
DROP TABLE IF EXISTS stock_movements;
DROP TABLE IF EXISTS stock_reservations;
DROP TABLE IF EXISTS stock_levels;
DROP TABLE IF EXISTS products;
-- +goose StatementEnd
