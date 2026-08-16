-- ============================================================
-- Order Service Database Migrations
-- Tool: Goose (https://github.com/pressly/goose)
-- Run: goose postgres "$ORDER_DB_DSN" up
-- ============================================================

-- +goose Up
-- +goose StatementBegin

-- Enable required extensions
CREATE EXTENSION IF NOT EXISTS "pgcrypto";   -- gen_random_uuid()
CREATE EXTENSION IF NOT EXISTS "pg_stat_statements";

-- ── Orders ────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS orders (
    id               UUID         NOT NULL DEFAULT gen_random_uuid(),
    customer_id      UUID         NOT NULL,
    tenant_id        UUID         NOT NULL,
    idempotency_key  VARCHAR(255) NOT NULL,
    status           VARCHAR(30)  NOT NULL DEFAULT 'PENDING',
    total_amount     NUMERIC(12,2) NOT NULL,
    currency         CHAR(3)      NOT NULL DEFAULT 'USD',
    shipping_address JSONB        NOT NULL DEFAULT '{}',
    metadata         JSONB        NOT NULL DEFAULT '{}',
    created_at       TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at       TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    confirmed_at     TIMESTAMPTZ,
    cancelled_at     TIMESTAMPTZ,
    version          INTEGER      NOT NULL DEFAULT 1,
    CONSTRAINT orders_pkey PRIMARY KEY (id),
    CONSTRAINT orders_idempotency_key_unique UNIQUE (idempotency_key),
    CONSTRAINT orders_status_check CHECK (status IN (
        'PENDING', 'INVENTORY_RESERVING', 'INVENTORY_RESERVED',
        'PAYMENT_PROCESSING', 'CONFIRMED', 'COMPENSATING', 'CANCELLED'
    )),
    CONSTRAINT orders_total_amount_positive CHECK (total_amount > 0),
    CONSTRAINT orders_version_positive CHECK (version >= 1)
);

-- Performance indexes
CREATE INDEX IF NOT EXISTS idx_orders_customer_created
    ON orders (customer_id, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_orders_tenant_customer
    ON orders (tenant_id, customer_id);
CREATE INDEX IF NOT EXISTS idx_orders_active_status
    ON orders (status)
    WHERE status NOT IN ('CONFIRMED', 'CANCELLED');
CREATE INDEX IF NOT EXISTS idx_orders_created_at
    ON orders (created_at DESC);

-- ── Order Items ───────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS order_items (
    id          UUID         NOT NULL DEFAULT gen_random_uuid(),
    order_id    UUID         NOT NULL REFERENCES orders (id) ON DELETE CASCADE,
    product_id  UUID         NOT NULL,
    sku         VARCHAR(100) NOT NULL,
    name        VARCHAR(500) NOT NULL,
    quantity    INTEGER      NOT NULL,
    unit_price  NUMERIC(10,2) NOT NULL,
    total_price NUMERIC(12,2) NOT NULL,
    metadata    JSONB        NOT NULL DEFAULT '{}',
    CONSTRAINT order_items_pkey     PRIMARY KEY (id),
    CONSTRAINT order_items_qty_pos  CHECK (quantity > 0),
    CONSTRAINT order_items_price_pos CHECK (unit_price > 0)
);

CREATE INDEX IF NOT EXISTS idx_order_items_order_id ON order_items (order_id);
CREATE INDEX IF NOT EXISTS idx_order_items_product_id ON order_items (product_id);

-- ── Saga State ────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS saga_state (
    id          UUID         NOT NULL DEFAULT gen_random_uuid(),
    order_id    UUID         NOT NULL REFERENCES orders (id),
    state       VARCHAR(50)  NOT NULL DEFAULT 'STARTED',
    payload     JSONB        NOT NULL DEFAULT '{}',
    last_event  VARCHAR(100),
    retry_count INTEGER      NOT NULL DEFAULT 0,
    created_at  TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at  TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    timeout_at  TIMESTAMPTZ  NOT NULL DEFAULT NOW() + INTERVAL '15 minutes',
    CONSTRAINT saga_state_pkey PRIMARY KEY (id),
    CONSTRAINT saga_state_order_unique UNIQUE (order_id),
    CONSTRAINT saga_state_check CHECK (state IN (
        'STARTED', 'INVENTORY_REQUESTED', 'INVENTORY_RESERVED',
        'PAYMENT_REQUESTED', 'COMPLETED', 'COMPENSATING', 'CANCELLED'
    ))
);

CREATE INDEX IF NOT EXISTS idx_saga_order_id ON saga_state (order_id);
CREATE INDEX IF NOT EXISTS idx_saga_timeout
    ON saga_state (timeout_at)
    WHERE state NOT IN ('COMPLETED', 'CANCELLED');

-- ── Transactional Outbox ─────────────────────────────────────
CREATE TABLE IF NOT EXISTS outbox_events (
    id             UUID         NOT NULL DEFAULT gen_random_uuid(),
    aggregate_id   UUID         NOT NULL,
    aggregate_type VARCHAR(100) NOT NULL,
    event_type     VARCHAR(100) NOT NULL,
    event_id       UUID         NOT NULL DEFAULT gen_random_uuid(),
    payload        JSONB        NOT NULL,
    headers        JSONB        NOT NULL DEFAULT '{}',
    status         VARCHAR(20)  NOT NULL DEFAULT 'PENDING',
    created_at     TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    published_at   TIMESTAMPTZ,
    CONSTRAINT outbox_events_pkey PRIMARY KEY (id),
    CONSTRAINT outbox_events_event_id_unique UNIQUE (event_id),
    CONSTRAINT outbox_events_status_check CHECK (status IN ('PENDING', 'PUBLISHED', 'FAILED'))
);

CREATE INDEX IF NOT EXISTS idx_outbox_pending
    ON outbox_events (created_at ASC)
    WHERE status = 'PENDING';
CREATE INDEX IF NOT EXISTS idx_outbox_aggregate
    ON outbox_events (aggregate_id, created_at DESC);

-- ── Logical Replication Publication (for Debezium CDC) ────────
-- Debezium reads the outbox table via PostgreSQL logical replication.
-- This publication must be created ONCE by a superuser.
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_publication WHERE pubname = 'dbz_publication'
    ) THEN
        EXECUTE 'CREATE PUBLICATION dbz_publication FOR TABLE outbox_events';
    END IF;
END
$$;

-- ── Updated-at Trigger ────────────────────────────────────────
CREATE OR REPLACE FUNCTION update_updated_at_column()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = NOW();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER orders_updated_at
    BEFORE UPDATE ON orders
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

CREATE TRIGGER saga_updated_at
    BEFORE UPDATE ON saga_state
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

-- ── Read Model View (CQRS query side) ────────────────────────
CREATE OR REPLACE VIEW order_summary AS
SELECT
    o.id,
    o.customer_id,
    o.tenant_id,
    o.status,
    o.total_amount,
    o.currency,
    o.created_at,
    o.confirmed_at,
    o.cancelled_at,
    COUNT(i.id) AS item_count,
    SUM(i.quantity) AS total_items
FROM orders o
LEFT JOIN order_items i ON i.order_id = o.id
GROUP BY o.id, o.customer_id, o.tenant_id, o.status,
         o.total_amount, o.currency, o.created_at,
         o.confirmed_at, o.cancelled_at;

-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin
DROP VIEW  IF EXISTS order_summary;
DROP TABLE IF EXISTS outbox_events;
DROP TABLE IF EXISTS saga_state;
DROP TABLE IF EXISTS order_items;
DROP TABLE IF EXISTS orders;
DROP FUNCTION IF EXISTS update_updated_at_column();
-- +goose StatementEnd
