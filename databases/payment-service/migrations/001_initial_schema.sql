-- ============================================================
-- Payment Service Database Migrations
-- Tool: Goose (https://github.com/pressly/goose)
-- Run: goose postgres "$PAYMENT_DB_DSN" up
-- ============================================================

-- +goose Up
-- +goose StatementBegin

CREATE EXTENSION IF NOT EXISTS "pgcrypto";

-- ── Payments ──────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS payments (
    id                   UUID         NOT NULL DEFAULT gen_random_uuid(),
    order_id             UUID         NOT NULL,
    customer_id          UUID         NOT NULL,
    idempotency_key      VARCHAR(255) NOT NULL,
    status               VARCHAR(30)  NOT NULL DEFAULT 'PENDING',
    amount               NUMERIC(12,2) NOT NULL,
    currency             CHAR(3)      NOT NULL DEFAULT 'USD',
    gateway              VARCHAR(50)  NOT NULL,
    gateway_payment_id   VARCHAR(255),
    payment_method_token VARCHAR(255),  -- Stripe PaymentMethod ID (tokenized, never raw PAN)
    failure_code         VARCHAR(100),
    failure_message      TEXT,
    metadata             JSONB        NOT NULL DEFAULT '{}',
    created_at           TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at           TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    processed_at         TIMESTAMPTZ,
    CONSTRAINT payments_pkey PRIMARY KEY (id),
    CONSTRAINT payments_order_id_unique UNIQUE (order_id),
    CONSTRAINT payments_idempotency_key_unique UNIQUE (idempotency_key),
    CONSTRAINT payments_status_check CHECK (status IN (
        'PENDING', 'PROCESSING', 'COMPLETED', 'FAILED', 'REFUNDED', 'PARTIALLY_REFUNDED'
    )),
    CONSTRAINT payments_amount_positive CHECK (amount > 0)
);

CREATE INDEX IF NOT EXISTS idx_payments_customer ON payments (customer_id, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_payments_gateway_id ON payments (gateway_payment_id)
    WHERE gateway_payment_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_payments_status ON payments (status)
    WHERE status IN ('PENDING', 'PROCESSING');

-- ── Refunds ───────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS refunds (
    id                UUID         NOT NULL DEFAULT gen_random_uuid(),
    payment_id        UUID         NOT NULL REFERENCES payments (id),
    order_id          UUID         NOT NULL,
    idempotency_key   VARCHAR(255) NOT NULL,
    amount            NUMERIC(12,2) NOT NULL,
    reason            VARCHAR(500),
    gateway_refund_id VARCHAR(255),
    status            VARCHAR(30)  NOT NULL DEFAULT 'PENDING',
    created_at        TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    processed_at      TIMESTAMPTZ,
    CONSTRAINT refunds_pkey PRIMARY KEY (id),
    CONSTRAINT refunds_idempotency_unique UNIQUE (idempotency_key),
    CONSTRAINT refunds_amount_positive CHECK (amount > 0)
);

CREATE INDEX IF NOT EXISTS idx_refunds_payment_id ON refunds (payment_id);
CREATE INDEX IF NOT EXISTS idx_refunds_order_id ON refunds (order_id);

-- ── Idempotency Keys (DB-backed fallback when Redis is unavailable) ──
CREATE TABLE IF NOT EXISTS idempotency_keys (
    key             VARCHAR(255) NOT NULL,
    response_status INTEGER      NOT NULL,
    response_body   JSONB        NOT NULL,
    created_at      TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    expires_at      TIMESTAMPTZ  NOT NULL DEFAULT NOW() + INTERVAL '24 hours',
    CONSTRAINT idempotency_keys_pkey PRIMARY KEY (key)
);

CREATE INDEX IF NOT EXISTS idx_idem_expires ON idempotency_keys (expires_at);

-- Cleanup job: remove expired keys (run via pg_cron or application cron)
-- SELECT cron.schedule('cleanup-idempotency-keys', '0 * * * *',
--   'DELETE FROM idempotency_keys WHERE expires_at < NOW()');

-- ── Audit Log ─────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS payment_audit_log (
    id          UUID         NOT NULL DEFAULT gen_random_uuid(),
    payment_id  UUID         NOT NULL REFERENCES payments (id),
    event_type  VARCHAR(100) NOT NULL,
    actor       VARCHAR(255),             -- user_id or "system"
    old_status  VARCHAR(30),
    new_status  VARCHAR(30),
    metadata    JSONB        NOT NULL DEFAULT '{}',
    occurred_at TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    CONSTRAINT payment_audit_log_pkey PRIMARY KEY (id)
);

CREATE INDEX IF NOT EXISTS idx_audit_payment_id ON payment_audit_log (payment_id, occurred_at DESC);

-- Trigger to auto-log status changes
CREATE OR REPLACE FUNCTION log_payment_status_change()
RETURNS TRIGGER AS $$
BEGIN
    IF OLD.status IS DISTINCT FROM NEW.status THEN
        INSERT INTO payment_audit_log (payment_id, event_type, old_status, new_status)
        VALUES (NEW.id, 'STATUS_CHANGE', OLD.status, NEW.status);
    END IF;
    NEW.updated_at = NOW();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER payment_audit_trigger
    BEFORE UPDATE ON payments
    FOR EACH ROW EXECUTE FUNCTION log_payment_status_change();

-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin
DROP TRIGGER IF EXISTS payment_audit_trigger ON payments;
DROP FUNCTION IF EXISTS log_payment_status_change();
DROP TABLE IF EXISTS payment_audit_log;
DROP TABLE IF EXISTS idempotency_keys;
DROP TABLE IF EXISTS refunds;
DROP TABLE IF EXISTS payments;
-- +goose StatementEnd
