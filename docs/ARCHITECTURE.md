# 🏗️ System Architecture — End-to-End Design Document

## Table of Contents
1. [High-Level Architecture](#1-high-level-architecture)
2. [Component Deep Dives](#2-component-deep-dives)
3. [Data Flow & Distributed Transactions](#3-data-flow--distributed-transactions)
4. [Concurrency & Caching Strategy](#4-concurrency--caching-strategy)
5. [Fault Tolerance Design](#5-fault-tolerance-design)
6. [Security Architecture](#6-security-architecture)
7. [Observability Architecture](#7-observability-architecture)
8. [Database Schema Design](#8-database-schema-design)
9. [Event Schema Catalog](#9-event-schema-catalog)
10. [Network & Deployment Topology](#10-network--deployment-topology)

---

## 1. High-Level Architecture

```
┌──────────────────────────────────────────────────────────────────────────┐
│                         CLIENTS (Web / Mobile)                           │
│              iOS App · Android App · React SPA · Partner APIs            │
└────────────────────────────┬─────────────────────────────────────────────┘
                             │ HTTPS (TLS 1.3)
                             ▼
┌──────────────────────────────────────────────────────────────────────────┐
│              CLOUDFLARE EDGE (Global PoPs)                               │
│  CDN Cache · WAF (OWASP ruleset) · DDoS L3/L4/L7 · Bot Management       │
│  SSL Termination · Geo-blocking · Smart Routing                          │
└────────────────────────────┬─────────────────────────────────────────────┘
                             │ HTTP/2
                             ▼
┌──────────────────────────────────────────────────────────────────────────┐
│              API GATEWAY CLUSTER (Envoy / Kong)                          │
│  ┌─────────────────────────────────────────────────────────────────┐     │
│  │ Plugins/Filters (ordered):                                      │     │
│  │  1. JWT Validation (RS256, OIDC discovery)                      │     │
│  │  2. Rate Limiting (Token Bucket, Redis-backed)                  │     │
│  │  3. Request ID injection (X-Request-ID)                         │     │
│  │  4. Trace propagation (W3C traceparent header)                  │     │
│  │  5. Request routing (path-based, version-based)                 │     │
│  │  6. Response caching (GET endpoints, Vary: Authorization)       │     │
│  └─────────────────────────────────────────────────────────────────┘     │
└──────────────┬───────────────────────┬──────────────────┬────────────────┘
               │ gRPC/HTTP2            │ gRPC/HTTP2       │ gRPC/HTTP2
               ▼                       ▼                  ▼
   ┌─────────────────┐     ┌─────────────────┐    ┌─────────────────┐
   │  ORDER SERVICE  │     │ PAYMENT SERVICE  │    │INVENTORY SERVICE│
   │  (Go, Port 8080)│     │  (Go, Port 8081) │    │ (Go, Port 8082) │
   │                 │     │                  │    │                 │
   │ • Saga Orch.    │     │ • Idempotency    │    │ • Opt. Locking  │
   │ • Outbox Writer │     │ • Gateway Client │    │ • Reservation   │
   │ • CQRS Writer   │     │ • PCI Tokenizer  │    │ • Event Consumer│
   └────────┬────────┘     └────────┬─────────┘    └────────┬────────┘
            │                       │                        │
            │ ACID Tx               │ ACID Tx               │ Redis CAS
            ▼                       ▼                        ▼
   ┌─────────────────┐     ┌─────────────────┐    ┌─────────────────┐
   │   PostgreSQL    │     │   PostgreSQL     │    │  Redis Cluster  │
   │  (Order DB)     │     │  (Payment DB)    │    │  (Stock State)  │
   │                 │     │                  │    │                 │
   │ orders          │     │ payments         │    │ stock:product:* │
   │ outbox_events   │     │ idempotency_keys │    │ reservations:*  │
   │ saga_state      │     │                  │    │                 │
   └────────┬────────┘     └──────────────────┘    └─────────────────┘
            │ WAL (logical replication)
            ▼
   ┌─────────────────┐
   │   DEBEZIUM CDC  │
   │  (Kafka Connect)│
   └────────┬────────┘
            │ Publish (idempotent producer)
            ▼
┌──────────────────────────────────────────────────────────────────────────┐
│                   APACHE KAFKA (3-Broker Cluster)                        │
│                                                                          │
│  Topics:                                                                 │
│  ┌──────────────────┐  ┌──────────────────┐  ┌──────────────────┐       │
│  │  order-events    │  │ payment-events   │  │ inventory-events │       │
│  │  (24 partitions) │  │  (24 partitions) │  │  (24 partitions) │       │
│  │  key=order_id    │  │  key=order_id    │  │  key=product_id  │       │
│  └──────────────────┘  └──────────────────┘  └──────────────────┘       │
│                                                                          │
│  ┌──────────────────────────┐  ┌──────────────────────────┐             │
│  │  platform.dlq            │  │  saga-commands           │             │
│  │  (Dead Letter Queue)     │  │  (Saga orchestration bus)│             │
│  └──────────────────────────┘  └──────────────────────────┘             │
└──────────────────────────────────────────────────────────────────────────┘
            │ Consumed by all services
            ▼
   ┌──────────────────────────────────────────────┐
   │         READ MODEL PROJECTORS (CQRS)         │
   │  Order History Views · Analytics · Reporting │
   │  Materialized in: PostgreSQL (read replicas) │
   │                    Elasticsearch (search)    │
   └──────────────────────────────────────────────┘
```

---

## 2. Component Deep Dives

### 2.1 API Gateway (Envoy)

**Role**: Single ingress point for all external traffic.

**Configuration Highlights**:
```yaml
# Rate limiting: Token Bucket per (user_id, endpoint)
rate_limit:
  domain: platform
  descriptors:
    - key: user_id
      rate_limit: { unit: SECOND, requests_per_unit: 100 }
    - key: endpoint
      value: /v1/orders
      rate_limit: { unit: SECOND, requests_per_unit: 1000 }

# Circuit breaker to upstream services
circuit_breakers:
  thresholds:
    max_connections: 1024
    max_pending_requests: 1024
    max_retries: 3

# Retry policy
retry_policy:
  retry_on: 5xx,reset,connect-failure,retriable-4xx
  num_retries: 3
  per_try_timeout: 2s
  retry_back_off:
    base_interval: 25ms
    max_interval: 250ms
```

**Routing Table**:
| Path Pattern | Upstream Service | Methods |
|---|---|---|
| `/v1/orders/**` | order-service:9090 | GET, POST, PATCH |
| `/v1/payments/**` | payment-service:9091 | GET, POST |
| `/v1/inventory/**` | inventory-service:9092 | GET |
| `/v1/admin/**` | order-service:9090 | * (admin JWT scope only) |

---

### 2.2 Order Service

**Bounded Context**: Owns the order lifecycle from placement through completion/cancellation.

**Core Responsibilities**:
1. **Request Ingestion**: Validate incoming order requests against schema, check idempotency cache
2. **Saga Orchestration**: Drive the cross-service workflow through a state machine
3. **Transactional Outbox**: Atomically persist business entity + event payload in one ACID transaction
4. **CQRS Write Side**: Update the authoritative order state

**State Machine**:
```
PENDING ──► INVENTORY_RESERVING ──► INVENTORY_RESERVED ──► PAYMENT_PROCESSING
   │                │                       │                       │
   │          INVENTORY_FAILED        INVENTORY_FAILED        PAYMENT_FAILED
   │                │                       │                       │
   └───────────────►└───────────────────────┴───────────────────────┘
                                    │
                              COMPENSATING
                                    │
                               CANCELLED
                                    
PAYMENT_PROCESSING ──► CONFIRMED
```

**Outbox Table Design**:
```sql
CREATE TABLE outbox_events (
    id            UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    aggregate_id  UUID NOT NULL,          -- order_id (Kafka partition key)
    aggregate_type VARCHAR(100) NOT NULL, -- 'ORDER'
    event_type    VARCHAR(100) NOT NULL,  -- 'OrderCreated', 'OrderConfirmed'
    payload       JSONB NOT NULL,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    published_at  TIMESTAMPTZ,            -- set by Debezium after relay
    status        VARCHAR(20) NOT NULL DEFAULT 'PENDING' -- PENDING | PUBLISHED
);
CREATE INDEX idx_outbox_status_created ON outbox_events(status, created_at)
    WHERE status = 'PENDING';
```

---

### 2.3 Payment Service

**Bounded Context**: Owns payment records. Integrates with external payment gateways (Stripe/Braintree).

**Key Patterns**:
- **Idempotency via Redis Redlock**: Before any gateway call, acquire a distributed lock keyed on the `Idempotency-Key` header. Lock TTL = 24h. Returns cached response if lock key already exists.
- **Tokenized Cards**: Never store raw card data. All card references are gateway tokens (Stripe PaymentMethod IDs).
- **PCI-DSS Scope Isolation**: Payment Service runs in a dedicated Kubernetes namespace with stricter NetworkPolicy — no inbound from general services except via explicit service mesh policy.

**Idempotency Flow**:
```
Request arrives with Idempotency-Key: abc-123
     │
     ▼
GET redis key "idem:payment:abc-123"
     │
     ├─── Key EXISTS ──► Return cached response (200/400/etc)
     │
     └─── Key MISSING
               │
               ▼
          Acquire Redlock (TTL=24h, quorum=2/3 nodes)
               │
               ▼
          Process payment with gateway
               │
               ▼
          Write result to PostgreSQL (payments table)
               │
               ▼
          SET redis key with response (KEEPTTL)
               │
               ▼
          Release lock (if not already expired)
               │
               ▼
          Return response to caller
```

---

### 2.4 Inventory Service

**Bounded Context**: Owns product catalog stock levels and reservations.

**Optimistic Locking Pattern**:
```sql
-- Reservation attempt (no SELECT FOR UPDATE)
UPDATE stock_levels
SET
  available_qty = available_qty - $requested_qty,
  reserved_qty  = reserved_qty  + $requested_qty,
  version       = version + 1
WHERE
  product_id    = $product_id
  AND available_qty >= $requested_qty
  AND version       = $expected_version;   -- CAS check
-- If rows_affected = 0: retry or emit InventoryFailed
```

**Conflict Resolution**:
- Up to 3 CAS retry attempts with 10ms backoff
- If all retries fail → emit `InventoryFailed` event → saga triggers compensation
- For flash sales (feature flag): switch to `SELECT FOR UPDATE NOWAIT`

---

### 2.5 Debezium CDC Pipeline

**Configuration (Postgres Connector)**:
```json
{
  "name": "order-outbox-connector",
  "config": {
    "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
    "database.hostname": "order-postgres",
    "database.port": "5432",
    "database.user": "debezium",
    "database.password": "${file:/opt/kafka/config/debezium-secrets.properties:db.password}",
    "database.dbname": "order_db",
    "database.server.name": "order-db",
    "plugin.name": "pgoutput",
    "publication.name": "dbz_publication",
    "slot.name": "debezium_slot",
    "table.include.list": "public.outbox_events",
    "transforms": "outbox",
    "transforms.outbox.type": "io.debezium.transforms.outbox.EventRouter",
    "transforms.outbox.table.field.event.id": "id",
    "transforms.outbox.table.field.event.key": "aggregate_id",
    "transforms.outbox.table.field.event.type": "event_type",
    "transforms.outbox.table.field.event.payload": "payload",
    "transforms.outbox.route.topic.replacement": "order-events",
    "key.converter": "org.apache.kafka.connect.storage.StringConverter",
    "value.converter": "io.confluent.connect.avro.AvroConverter",
    "value.converter.schema.registry.url": "http://schema-registry:8081",
    "producer.override.enable.idempotence": "true",
    "producer.override.acks": "all"
  }
}
```

---

## 3. Data Flow & Distributed Transactions

### 3.1 Happy Path: Order Placement

```
Client                 API GW        Order Svc      Inventory Svc    Payment Svc
  │                      │               │                │               │
  │── POST /v1/orders ──►│               │                │               │
  │   Idempotency-Key: X │               │                │               │
  │                      │── validate ──►│                │               │
  │                      │   JWT         │                │               │
  │                      │               │──Check Redis──►│               │
  │                      │               │  idem cache     │               │
  │                      │               │                │               │
  │                      │               │──BEGIN TRANSACTION             │
  │                      │               │  INSERT orders (status=PENDING)│
  │                      │               │  INSERT outbox_events          │
  │                      │               │──COMMIT──────────────────────► │
  │                      │               │                │               │
  │◄─ 202 Accepted ──────│◄─ 202 ────────│                │               │
  │   order_id: uuid     │               │                │               │
  │                      │               │                │               │
  ║  [Async Saga begins] ║               │                │               │
  │                      │         Debezium reads WAL     │               │
  │                      │         Publishes to Kafka     │               │
  │                      │               │                │               │
  │                      │          ─ ─ ─│─ ─ ─ ─ ─ ─ ─►│               │
  │                      │    Kafka: OrderCreated event   │               │
  │                      │               │                │               │
  │                      │               │◄──CAS UPDATE───│               │
  │                      │               │   stock_levels │               │
  │                      │               │                │               │
  │                      │          ─ ─ ─│◄─ ─ ─ ─ ─ ─ ─│               │
  │                      │    Kafka: InventoryReserved    │               │
  │                      │               │                │               │
  │                      │               │─ ─ ─ ─ ─ ─ ─ ─│─ ─ ─ ─ ─ ─►│
  │                      │    Kafka: PaymentRequested     │               │
  │                      │               │                │──Redlock────►│
  │                      │               │                │   acquire    │
  │                      │               │                │──Stripe API─►│
  │                      │               │                │              │
  │                      │          ─ ─ ─│◄─ ─ ─ ─ ─ ─ ─│─ ─ ─ ─ ─ ─ ─│
  │                      │    Kafka: PaymentCompleted     │               │
  │                      │               │                │               │
  │                      │               │──UPDATE orders (CONFIRMED)     │
  │                      │               │──INSERT outbox_events          │
  │                      │               │                │               │
  │◄─ Webhook/WS: CONFIRMED ─────────────│                │               │
```

### 3.2 Failure Path: Payment Failed → Compensation

```
                    Kafka: PaymentFailed
                         │
                         ▼
              Order Service (Saga Orchestrator)
                         │
              UPDATE saga_state → COMPENSATING
                         │
                    ┌────┴────┐
                    │         │
                    ▼         ▼
            Emit: ReleaseInventory   UPDATE order → CANCELLED
                    │
                    ▼
            Inventory Service
                    │
            CAS UPDATE: reserved_qty - qty, available_qty + qty
                    │
            Emit: InventoryReleased
                    │
                    ▼
            Order Service
                    │
            saga_state → CANCELLED
                    │
            Emit: OrderCancelled
                    │
                    ▼
            Client Notification (WebSocket/Email)
```

---

## 4. Concurrency & Caching Strategy

### 4.1 Multi-Tier Cache Architecture

```
Request arrives
      │
      ▼
L1: In-Process (Caffeine)
  - Reference data: product metadata, config flags
  - TTL: 30 seconds
  - Max size: 10,000 entries
  - Invalidation: periodic TTL expiry + event-driven on change
      │ miss
      ▼
L2: Redis Cluster
  - User sessions, shopping cart state
  - Order status (for quick status checks)
  - Idempotency key registry
  - Rate limit counters
  - TTL: varies (session=1h, order-status=5m, idem=24h)
      │ miss
      ▼
L3: PostgreSQL Read Replica
  - Authoritative order history
  - Complex query results (paginated)
  - Materialized views refreshed via Kafka events
```

### 4.2 CQRS Read Model Projections

```
Kafka Event: OrderConfirmed
      │
      ▼ (Event Handler in Order Service read-side)
UPDATE order_summary SET
  status = 'CONFIRMED',
  confirmed_at = NOW(),
  total_amount = event.total
WHERE order_id = event.order_id;
      │
      ▼
Invalidate L1 + L2 cache for order_id
```

### 4.3 Write Path (Command Side)

```
All writes → Primary PostgreSQL (via PgBouncer)
           ← Synchronous ACK before response
           → Debezium CDC picks up change
           → Kafka propagates to read replicas
```

---

## 5. Fault Tolerance Design

### 5.1 Circuit Breaker State Machine

```
         ┌─────────────────┐
         │                 │
     ┌───►     CLOSED      │◄──────────────────────────────┐
     │   │   (Normal)      │                               │
     │   └────────┬────────┘                               │
     │            │ error rate > 50%                       │
     │            │ in 10s sliding window                  │
     │            ▼                                        │
     │   ┌─────────────────┐                               │
     │   │                 │   wait 30s                    │
     │   │      OPEN       │────────────────────────────►  │
     │   │   (Fail Fast)   │                    ┌──────────┴───────┐
     │   └─────────────────┘                    │                  │
     │                                          │   HALF-OPEN      │
     │                                          │  (5 probe calls) │
     └──────────────────────────────────────────┤                  │
      3/5 probe calls succeed                   └──────────────────┘
```

### 5.2 Retry Policy (Exponential Backoff + Jitter)

```
Attempt 1: immediate
Attempt 2: 100ms + jitter(0-50ms)
Attempt 3: 200ms + jitter(0-100ms)
Attempt 4: 400ms + jitter(0-200ms) ← max 3 retries = 4 total attempts
──────────────────────────────────
If all fail → Send to DLQ
             Increment counter metric
             Trigger P2 alert if DLQ depth > 100
```

### 5.3 Bulkhead Configuration

```
Thread Pool Isolation:
┌──────────────────────────────────────────────────────────┐
│ Order Service                                            │
│  ┌─────────────────┐  ┌─────────────────┐               │
│  │ Payment gRPC    │  │ Inventory gRPC  │               │
│  │ Pool: 50 threads│  │ Pool: 100 threads│               │
│  │ Queue: 25       │  │ Queue: 50        │               │
│  └─────────────────┘  └─────────────────┘               │
│  ┌─────────────────┐  ┌─────────────────┐               │
│  │ Kafka Producer  │  │ DB Write Pool   │               │
│  │ Pool: 20 threads│  │ 25 connections  │               │
│  └─────────────────┘  └─────────────────┘               │
└──────────────────────────────────────────────────────────┘
```

---

## 6. Security Architecture

### 6.1 Zero-Trust Layered Model

```
Layer 0: Edge (Cloudflare)
  └── DDoS protection, WAF, bot mitigation, TLS offload

Layer 1: Ingress (API Gateway)
  └── JWT validation (RS256), OAuth2 scopes, rate limiting

Layer 2: Service Mesh (Istio + SPIFFE)
  └── mTLS everywhere (all pod-to-pod traffic encrypted)
  └── Certificate rotation every 24h (automated via cert-manager)
  └── SPIFFE ID: spiffe://platform.internal/ns/{namespace}/sa/{serviceaccount}

Layer 3: Authorization (OPA sidecars)
  └── ABAC/RBAC Rego policies evaluated on every request
  └── Policy distributed via OPA bundle server (Git-backed)

Layer 4: Data Layer
  └── Encryption at rest (AES-256, managed keys via AWS KMS)
  └── Column-level encryption for PII fields (customer_email, phone)
  └── Secrets management: HashiCorp Vault (dynamic DB credentials)
```

### 6.2 Authentication Flow

```
Client ──── OAuth2 Authorization Code + PKCE ────► Identity Provider (Auth0/Keycloak)
               │
               │ Returns: access_token (JWT, RS256)
               │          refresh_token
               │
Client ──── Bearer {access_token} ────► API Gateway
               │
               │ API GW verifies:
               │   1. JWT signature (RS256 public key from OIDC discovery)
               │   2. exp claim (not expired)
               │   3. aud claim = "order-payment-platform"
               │   4. iss claim = "https://auth.example.com"
               │
               │ Forwards to service with:
               │   X-User-ID: {sub claim}
               │   X-User-Scopes: {scope claim}
               │   X-Tenant-ID: {tenant claim}
```

### 6.3 OPA Policy Example

```rego
# security/opa-policies/order_policy.rego
package platform.orders

import future.keywords.in

default allow = false

# Allow users to read their own orders
allow {
    input.method == "GET"
    input.path[0] == "orders"
    input.path[1] == input.user.id   # path segment = user_id
}

# Allow users to create orders (basic auth scope)
allow {
    input.method == "POST"
    input.path[0] == "orders"
    "orders:write" in input.user.scopes
}

# Admin can read all orders
allow {
    "admin" in input.user.roles
    input.method in {"GET", "PATCH", "DELETE"}
}

# Block cross-tenant access
deny {
    input.user.tenant_id != input.resource.tenant_id
}
```

---

## 7. Observability Architecture

### 7.1 The Three Pillars

```
┌──────────────────────────────────────────────────────────────────┐
│                     OPENTELEMETRY SDK                             │
│  (Instrumented in every service — Go OTEL SDK)                    │
│                                                                   │
│  ┌────────────┐   ┌────────────┐   ┌────────────────────────┐    │
│  │  TRACES    │   │  METRICS   │   │       LOGS             │    │
│  │            │   │            │   │                        │    │
│  │ traceparent│   │ Prometheus │   │ JSON structured logs   │    │
│  │ propagated │   │ format     │   │ with trace_id, span_id │    │
│  │ via:       │   │ /metrics   │   │ correlated             │    │
│  │  HTTP hdr  │   │ endpoint   │   │                        │    │
│  │  Kafka hdr │   │            │   │                        │    │
│  │  gRPC meta │   │            │   │                        │    │
│  └─────┬──────┘   └─────┬──────┘   └───────────┬────────────┘    │
│        │                │                      │                  │
└────────┼────────────────┼──────────────────────┼──────────────────┘
         │                │                      │
         ▼                ▼                      ▼
    ┌─────────┐    ┌───────────┐          ┌──────────┐
    │  Jaeger │    │Prometheus │          │  Loki    │
    │  (OTLP) │    │ + Grafana │          │ + Grafana│
    └─────────┘    └───────────┘          └──────────┘
```

### 7.2 Key SLI Metrics

| SLI | Metric Name | Alert Threshold |
|-----|-------------|-----------------|
| Order API p99 latency | `http_request_duration_seconds{job="order-service",quantile="0.99"}` | > 500ms |
| Payment success rate | `payment_requests_total{status="success"} / payment_requests_total` | < 99.9% |
| Kafka consumer lag | `kafka_consumer_group_lag{group="payment-service-cg"}` | > 10,000 |
| Saga completion rate | `saga_completed_total / saga_started_total` | < 99.5% |
| DB connection pool | `pgbouncer_pools_cl_active / pgbouncer_pools_cl_maxwait_seconds` | active > 90% |
| Circuit breaker state | `resilience4j_circuitbreaker_state{state="open"}` | > 0 for 30s |
| DLQ depth | `kafka_topic_partition_current_offset{topic="platform.dlq"}` | > 100 |

### 7.3 Distributed Trace Context Propagation

```
API Gateway injects:
  traceparent: 00-{trace_id}-{span_id}-01
  tracestate: platform=...

HTTP request → Order Service
  span: "POST /v1/orders"
    │
    ├── gRPC call → Inventory Service
    │     span: "inventory.Reserve"
    │
    ├── DB write (outbox)
    │     span: "db.insert.outbox_events"
    │
    └── Kafka produce (via Debezium, async)
          Headers: traceparent propagated
          span: "kafka.produce.order-events"
              │
              └── Kafka consume → Payment Service
                    span: "kafka.consume.payment-events"
                        │
                        └── Stripe API call
                              span: "stripe.charges.create"
```

---

## 8. Database Schema Design

### 8.1 Order Service Schema

```sql
-- Core order record
CREATE TABLE orders (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    customer_id     UUID NOT NULL,
    tenant_id       UUID NOT NULL,
    idempotency_key VARCHAR(255) UNIQUE NOT NULL,
    status          VARCHAR(30) NOT NULL DEFAULT 'PENDING',
    -- PENDING | INVENTORY_RESERVING | INVENTORY_RESERVED
    -- | PAYMENT_PROCESSING | CONFIRMED | COMPENSATING | CANCELLED
    total_amount    NUMERIC(12,2) NOT NULL,
    currency        CHAR(3) NOT NULL DEFAULT 'USD',
    shipping_address JSONB NOT NULL,
    metadata        JSONB,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    confirmed_at    TIMESTAMPTZ,
    cancelled_at    TIMESTAMPTZ,
    version         INTEGER NOT NULL DEFAULT 1
);
CREATE INDEX idx_orders_customer_id ON orders(customer_id, created_at DESC);
CREATE INDEX idx_orders_status ON orders(status) WHERE status NOT IN ('CONFIRMED', 'CANCELLED');
CREATE INDEX idx_orders_tenant ON orders(tenant_id);

-- Order line items
CREATE TABLE order_items (
    id          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    order_id    UUID NOT NULL REFERENCES orders(id) ON DELETE CASCADE,
    product_id  UUID NOT NULL,
    sku         VARCHAR(100) NOT NULL,
    name        VARCHAR(500) NOT NULL,
    quantity    INTEGER NOT NULL CHECK (quantity > 0),
    unit_price  NUMERIC(10,2) NOT NULL,
    total_price NUMERIC(12,2) NOT NULL,
    metadata    JSONB
);
CREATE INDEX idx_order_items_order_id ON order_items(order_id);

-- Saga state machine
CREATE TABLE saga_state (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    order_id        UUID UNIQUE NOT NULL REFERENCES orders(id),
    state           VARCHAR(50) NOT NULL DEFAULT 'STARTED',
    payload         JSONB NOT NULL,
    last_event      VARCHAR(100),
    retry_count     INTEGER NOT NULL DEFAULT 0,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    timeout_at      TIMESTAMPTZ NOT NULL DEFAULT NOW() + INTERVAL '15 minutes'
);
CREATE INDEX idx_saga_timeout ON saga_state(timeout_at) WHERE state NOT IN ('COMPLETED', 'CANCELLED');

-- Transactional outbox
CREATE TABLE outbox_events (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    aggregate_id    UUID NOT NULL,
    aggregate_type  VARCHAR(100) NOT NULL,
    event_type      VARCHAR(100) NOT NULL,
    event_id        UUID NOT NULL UNIQUE DEFAULT gen_random_uuid(),
    payload         JSONB NOT NULL,
    headers         JSONB,
    status          VARCHAR(20) NOT NULL DEFAULT 'PENDING',
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    published_at    TIMESTAMPTZ
);
CREATE INDEX idx_outbox_pending ON outbox_events(created_at) WHERE status = 'PENDING';
```

### 8.2 Payment Service Schema

```sql
CREATE TABLE payments (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    order_id            UUID NOT NULL UNIQUE,
    customer_id         UUID NOT NULL,
    idempotency_key     VARCHAR(255) NOT NULL UNIQUE,
    status              VARCHAR(30) NOT NULL,
    -- PENDING | PROCESSING | COMPLETED | FAILED | REFUNDED
    amount              NUMERIC(12,2) NOT NULL,
    currency            CHAR(3) NOT NULL,
    gateway             VARCHAR(50) NOT NULL, -- 'stripe' | 'braintree'
    gateway_payment_id  VARCHAR(255),         -- Stripe charge/PaymentIntent ID
    payment_method_token VARCHAR(255),        -- Tokenized card (never raw PAN)
    failure_code        VARCHAR(100),
    failure_message     TEXT,
    processed_at        TIMESTAMPTZ,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE idempotency_keys (
    key             VARCHAR(255) PRIMARY KEY,
    response_status INTEGER NOT NULL,
    response_body   JSONB NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    expires_at      TIMESTAMPTZ NOT NULL DEFAULT NOW() + INTERVAL '24 hours'
);
CREATE INDEX idx_idem_expires ON idempotency_keys(expires_at);
```

### 8.3 Inventory Service Schema

```sql
CREATE TABLE products (
    id          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    sku         VARCHAR(100) NOT NULL UNIQUE,
    name        VARCHAR(500) NOT NULL,
    description TEXT,
    category    VARCHAR(100),
    weight_grams INTEGER,
    metadata    JSONB,
    active      BOOLEAN NOT NULL DEFAULT true,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE stock_levels (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    product_id      UUID NOT NULL REFERENCES products(id) UNIQUE,
    warehouse_id    UUID NOT NULL,
    total_qty       INTEGER NOT NULL DEFAULT 0 CHECK (total_qty >= 0),
    available_qty   INTEGER NOT NULL DEFAULT 0 CHECK (available_qty >= 0),
    reserved_qty    INTEGER NOT NULL DEFAULT 0 CHECK (reserved_qty >= 0),
    reorder_point   INTEGER NOT NULL DEFAULT 10,
    version         INTEGER NOT NULL DEFAULT 1,     -- Optimistic lock version
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT qty_consistency CHECK (available_qty + reserved_qty = total_qty)
);

CREATE TABLE stock_reservations (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    order_id        UUID NOT NULL UNIQUE,
    product_id      UUID NOT NULL REFERENCES products(id),
    quantity        INTEGER NOT NULL CHECK (quantity > 0),
    status          VARCHAR(20) NOT NULL DEFAULT 'ACTIVE', -- ACTIVE | RELEASED | CONSUMED
    reserved_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    released_at     TIMESTAMPTZ,
    expires_at      TIMESTAMPTZ NOT NULL DEFAULT NOW() + INTERVAL '30 minutes'
);
CREATE INDEX idx_reservations_order ON stock_reservations(order_id);
CREATE INDEX idx_reservations_product ON stock_reservations(product_id, status);
```

---

## 9. Event Schema Catalog

### 9.1 OrderCreated Event

```json
{
  "eventId": "uuid-v4",
  "eventType": "OrderCreated",
  "aggregateId": "order-uuid",
  "aggregateType": "ORDER",
  "timestamp": "2024-01-15T10:30:00Z",
  "version": 1,
  "traceContext": {
    "traceId": "4bf92f3577b34da6a3ce929d0e0e4736",
    "spanId": "00f067aa0ba902b7"
  },
  "payload": {
    "orderId": "uuid",
    "customerId": "uuid",
    "tenantId": "uuid",
    "items": [
      {
        "productId": "uuid",
        "sku": "WIDGET-001",
        "quantity": 2,
        "unitPrice": 29.99
      }
    ],
    "totalAmount": 59.98,
    "currency": "USD",
    "shippingAddress": {
      "line1": "123 Main St",
      "city": "San Francisco",
      "state": "CA",
      "zip": "94105",
      "country": "US"
    }
  }
}
```

### 9.2 InventoryReserved / InventoryFailed Events

```json
{
  "eventType": "InventoryReserved",  // or "InventoryFailed"
  "aggregateId": "order-uuid",
  "payload": {
    "orderId": "uuid",
    "reservationId": "uuid",
    "items": [{ "productId": "uuid", "reservedQty": 2 }],
    "reservedAt": "2024-01-15T10:30:01Z"
  }
}

{
  "eventType": "InventoryFailed",
  "payload": {
    "orderId": "uuid",
    "reason": "INSUFFICIENT_STOCK",
    "items": [{ "productId": "uuid", "requestedQty": 2, "availableQty": 0 }]
  }
}
```

### 9.3 PaymentCompleted / PaymentFailed Events

```json
{
  "eventType": "PaymentCompleted",
  "payload": {
    "paymentId": "uuid",
    "orderId": "uuid",
    "gatewayPaymentId": "pi_3NxK2...",
    "amount": 59.98,
    "currency": "USD",
    "processedAt": "2024-01-15T10:30:03Z"
  }
}
```

---

## 10. Network & Deployment Topology

### 10.1 Kubernetes Namespace Strategy

```
cluster: platform-prod
├── ns: ingress       — Envoy Gateway, Cloudflare Operator
├── ns: order         — Order Service pods + HPA
├── ns: payment       — Payment Service pods (PCI isolated)
├── ns: inventory     — Inventory Service pods + HPA
├── ns: data          — Debezium, Schema Registry
├── ns: observability — Prometheus, Grafana, Jaeger, Loki
├── ns: security      — OPA, SPIRE server
└── ns: istio-system  — Istio control plane
```

### 10.2 Network Policy (Payment Namespace)

```yaml
# Only allow traffic from order-service and api-gateway
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata:
  name: payment-ingress-policy
  namespace: payment
spec:
  podSelector:
    matchLabels:
      app: payment-service
  policyTypes: [Ingress, Egress]
  ingress:
    - from:
        - namespaceSelector:
            matchLabels:
              kubernetes.io/metadata.name: order
        - namespaceSelector:
            matchLabels:
              kubernetes.io/metadata.name: ingress
      ports:
        - protocol: TCP
          port: 8081
        - protocol: TCP
          port: 9091
  egress:
    - to:
        - namespaceSelector:
            matchLabels:
              kubernetes.io/metadata.name: data   # Kafka
      ports:
        - protocol: TCP
          port: 9092
    - to: [{}]   # External payment gateway (Stripe/Braintree)
      ports:
        - protocol: TCP
          port: 443
```

### 10.3 High Availability Topology

```
AWS Region: us-east-1
├── AZ: us-east-1a
│   ├── EKS Node Group (m5.2xlarge × 5)
│   ├── RDS Primary (order-postgres)
│   └── Redis Primary Shards 0,1,2
│
├── AZ: us-east-1b
│   ├── EKS Node Group (m5.2xlarge × 5)
│   ├── RDS Read Replica (order-postgres-replica-1)
│   └── Redis Replica Shards 0,1,2
│
└── AZ: us-east-1c
    ├── EKS Node Group (m5.2xlarge × 5)
    ├── RDS Read Replica (order-postgres-replica-2)
    └── Kafka Brokers 1,2,3 (one per AZ)

DR Region: us-west-2 (active-passive)
└── RDS Global Cluster Read Replica
└── Kafka MirrorMaker 2 (cross-region replication)
└── EKS cluster (scaled to 0, warm standby)
```
