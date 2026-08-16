# 📋 Enterprise Order & Payment Platform — Complete Planning Document

## Table of Contents
1. [Project Overview](#1-project-overview)
2. [Goals & Non-Goals](#2-goals--non-goals)
3. [Stakeholders & Team Structure](#3-stakeholders--team-structure)
4. [Timeline & Milestones](#4-timeline--milestones)
5. [Risk Register](#5-risk-register)
6. [Technology Decisions (ADRs)](#6-technology-decisions-adrs)
7. [Capacity Planning](#7-capacity-planning)
8. [API Contract Strategy](#8-api-contract-strategy)
9. [Data Ownership Model](#9-data-ownership-model)
10. [Deployment Strategy](#10-deployment-strategy)
11. [Runbook & On-Call](#11-runbook--on-call)

---

## 1. Project Overview

### Problem Statement
A monolithic commerce platform is struggling under increasing transaction volumes. Peak loads of 50,000+ concurrent users cause cascading failures, with payment double-charges occurring at 0.03% of transactions and inventory overselling at 0.1%. Mean Time to Recovery (MTTR) is ~45 minutes.

### Solution
Decompose the monolith into three bounded microservices — **Order**, **Payment**, and **Inventory** — communicating asynchronously through an event bus. Enforce strict idempotency at every mutation boundary, implement distributed saga orchestration for cross-service transactions, and add zero-trust security across all service-to-service traffic.

### Success Criteria
| Metric | Baseline (Monolith) | Target |
|--------|---------------------|--------|
| p99 Order Latency | 4.2s | < 500ms |
| p99 Payment Latency | 3.8s | < 800ms |
| Throughput (orders/sec) | 1,200 | 10,000+ |
| Availability (monthly) | 99.5% | 99.99% |
| Double-charge rate | 0.03% | 0% |
| Inventory oversell rate | 0.10% | 0% |
| MTTR | 45 min | < 5 min |
| Deploy frequency | weekly | multiple/day |

---

## 2. Goals & Non-Goals

### ✅ In Scope
- High-throughput order placement with saga-based distributed transactions
- Idempotent payment processing with tokenized card storage
- Optimistic-lock inventory reservation with compensating rollback
- Real-time observability: tracing, metrics, structured logs
- Zero-trust internal security: mTLS, OPA authorization
- GitOps deployment pipeline with Kubernetes
- Disaster recovery: multi-region active-passive failover

### ❌ Out of Scope (Phase 1)
- Customer-facing UI / frontend (separate team)
- Product catalog management
- Loyalty and promotions engine
- Multi-currency support beyond USD/EUR
- Fraud detection ML model (planned Phase 2)
- Mobile SDK

---

## 3. Stakeholders & Team Structure

### Core Teams
```
Platform Engineering (6 engineers)
├── Order Service Pod (2)    — Saga orchestration, outbox pattern
├── Payment Service Pod (2)  — PCI compliance, idempotency
├── Inventory Service Pod (2)— Concurrency control, stock logic

Infrastructure / SRE (3 engineers)
├── Kubernetes / GitOps
├── Kafka / Debezium / Redis
└── Observability stack

Security (1 engineer, shared)
├── OPA policy authoring
├── Istio mesh configuration
└── Secrets management (Vault)
```

### RACI Matrix
| Decision | Platform Eng | Infra/SRE | Security | Product |
|---|---|---|---|---|
| API Schema changes | R/A | I | C | C |
| Schema registry evolution | R | A | I | I |
| Infra provisioning | C | R/A | I | I |
| Security policy | C | C | R/A | I |
| Incident response | C | R/A | C | I |
| Go/No-Go for release | R | C | C | A |

---

## 4. Timeline & Milestones

### Phase 1 — Foundation (Weeks 1–4)
- [ ] Repository structure and CI/CD scaffolding
- [ ] PostgreSQL schemas + Goose migrations for all 3 services
- [ ] Protobuf definitions and generated gRPC stubs
- [ ] Basic HTTP + gRPC servers for all 3 services (no business logic)
- [ ] Docker Compose local dev environment
- [ ] Kafka cluster + topic provisioning scripts
- [ ] Redis Cluster local setup

### Phase 2 — Core Business Logic (Weeks 5–10)
- [ ] Order Service: request validation, idempotency check, ACID outbox write
- [ ] Debezium CDC connector: outbox → Kafka
- [ ] Inventory Service: optimistic-lock reservation consumer
- [ ] Payment Service: idempotency key enforcement, gateway integration
- [ ] Saga orchestrator: state machine, compensation flows
- [ ] Dead Letter Queue consumer + alerting

### Phase 3 — Resilience (Weeks 11–14)
- [ ] Circuit breakers on all inter-service gRPC calls
- [ ] Retry policies with exponential backoff + jitter
- [ ] Bulkhead thread pool configuration
- [ ] Load testing (k6) baseline and regression gates
- [ ] Chaos engineering experiments (LitmusChaos)

### Phase 4 — Security & Observability (Weeks 15–18)
- [ ] Istio service mesh + mTLS enablement
- [ ] OPA sidecar deployment + policy authoring
- [ ] SPIFFE/SPIRE workload identity
- [ ] OpenTelemetry instrumentation across all services
- [ ] Grafana dashboards for all SLIs
- [ ] Pagerduty alert routing

### Phase 5 — Production Readiness (Weeks 19–22)
- [ ] Kubernetes production manifests (HPA, PDB, resource quotas)
- [ ] Terraform for cloud infrastructure (AWS EKS)
- [ ] Secrets management via HashiCorp Vault
- [ ] Multi-region failover testing
- [ ] PCI-DSS compliance audit
- [ ] Runbook documentation

---

## 5. Risk Register

| ID | Risk | Likelihood | Impact | Mitigation |
|----|------|-----------|--------|-----------|
| R1 | Kafka consumer lag during traffic spikes | Medium | High | Auto-scale consumer pods, monitor consumer group lag |
| R2 | Debezium CDC connector failure | Low | Critical | Debezium health checks, DLQ + manual replay procedure |
| R3 | Redis Cluster split-brain | Low | High | Redlock quorum algorithm, fallback to DB idempotency check |
| R4 | Payment gateway timeouts | Medium | High | Circuit breaker, async retry, customer notification |
| R5 | PostgreSQL WAL storage exhaustion | Low | Critical | WAL archiving, slot age monitoring alerts |
| R6 | Saga stuck in intermediate state | Medium | Medium | Saga timeout scanner, dead saga detector cron |
| R7 | mTLS certificate rotation downtime | Low | Medium | Cert-manager automated rotation, overlapping validity window |
| R8 | OPA policy regression blocking traffic | Medium | High | Policy unit tests in CI, shadow mode before enforce mode |

---

## 6. Technology Decisions (ADRs)

### ADR-001: Go as Primary Language
**Status**: Accepted  
**Rationale**: Exceptional concurrency model (goroutines), low memory overhead per connection, fast compile times, strong standard library for HTTP/gRPC. Team has existing Go expertise.  
**Alternatives Considered**: Java/Spring Boot (higher resource usage), Rust (steeper learning curve).

### ADR-002: Orchestrated Saga over Choreography
**Status**: Accepted  
**Rationale**: Centralized saga orchestrator (within Order Service) provides explicit state visibility, easier debugging, and deterministic compensation ordering. Choreography risks event storms and harder tracing.  
**Trade-off**: Order Service becomes saga coordinator — increases its complexity but reduces cross-service coupling to event schemas.

### ADR-003: Transactional Outbox over Direct Kafka Publish
**Status**: Accepted  
**Rationale**: Direct Kafka publish within a DB transaction is impossible (two-phase commit across heterogeneous systems is fragile). Outbox pattern guarantees atomicity: event is written in the same DB transaction as the business entity, then relayed via CDC.  
**Implementation**: Debezium reads PostgreSQL WAL, zero polling overhead.

### ADR-004: Redis Redlock for Idempotency Keys
**Status**: Accepted  
**Rationale**: Distributed lock across Redis cluster majority quorum prevents duplicate payment processing even during network partitions or service restarts.  
**TTL**: 24 hours — balances memory usage with customer re-submission window.

### ADR-005: Optimistic Locking for Inventory
**Status**: Accepted  
**Rationale**: Inventory reservations are high-read, low-write in steady state. Optimistic locking (version column CAS update) avoids SELECT FOR UPDATE row locks that cause contention at scale.  
**Fallback**: Pessimistic lock only for flash-sale scenarios (feature flag).

### ADR-006: CQRS with Kafka-backed Read Models
**Status**: Accepted  
**Rationale**: Order history and catalog browsing represent 85% of traffic. Separating reads onto dedicated replicas / materialized views prevents analytical queries from starving transactional writes.

### ADR-007: OpenTelemetry for All Telemetry
**Status**: Accepted  
**Rationale**: Vendor-neutral instrumentation. Single OTEL SDK covers traces, metrics, and logs. Exporter can switch from Jaeger to Tempo or Zipkin without code changes.

---

## 7. Capacity Planning

### Traffic Model
```
Peak Concurrent Users:    50,000
Orders per second (peak): 8,000 orders/s
Payments per second:      8,000 payments/s  (1:1 with orders)
Inventory checks/s:       40,000 reads/s    (5 items per order avg)
Kafka messages/s:         25,000 msg/s      (3-5 events per order lifecycle)
```

### Kubernetes Resource Sizing
| Service | Replicas (min/max) | CPU Request | CPU Limit | Mem Request | Mem Limit |
|---|---|---|---|---|---|
| Order Service | 5 / 20 | 500m | 2000m | 512Mi | 2Gi |
| Payment Service | 3 / 15 | 500m | 1500m | 512Mi | 1.5Gi |
| Inventory Service | 4 / 20 | 500m | 2000m | 256Mi | 1Gi |
| API Gateway | 3 / 10 | 1000m | 4000m | 1Gi | 4Gi |

### Database Sizing
| Database | Instance Type | Storage | IOPS | Connections (via PgBouncer) |
|---|---|---|---|---|
| Order DB (Primary) | db.r6g.2xlarge | 2TB gp3 | 12,000 | 1,000 app → 100 DB |
| Order DB (Read Replica × 2) | db.r6g.xlarge | 2TB gp3 | 6,000 | 500 app → 50 DB |
| Payment DB | db.r6g.xlarge | 500GB gp3 | 6,000 | 500 → 50 |
| Inventory DB | db.r6g.large | 200GB gp3 | 3,000 | 300 → 30 |

### Kafka Sizing
```
Brokers: 3 (m5.2xlarge each)
Replication Factor: 3
Partitions per topic: 24 (based on peak throughput / partition throughput ~400 msg/s)
Retention: 7 days (compressed)
Storage per broker: 2TB
```

### Redis Cluster Sizing
```
Nodes: 6 (3 primary + 3 replica)  — m6g.large each
Memory: 16GB per node
Eviction Policy: volatile-lru (only evict keys with TTL)
Persistence: AOF fsync everysec
```

---

## 8. API Contract Strategy

### Versioning
- URL versioning for REST APIs: `/v1/orders`, `/v2/orders`
- Proto package versioning for gRPC: `order.v1`, `order.v2`
- Consumer-driven contract tests via Pact

### Schema Evolution Rules
1. **Additive changes** (new fields) — always backward compatible, safe to deploy
2. **Removal/rename** — require deprecation period of ≥ 2 sprint cycles
3. **Kafka event schemas** — Avro in Confluent Schema Registry, compatibility mode: `BACKWARD_TRANSITIVE`
4. **Breaking changes** — require new API version + migration guide

### Idempotency Contract
Every mutating endpoint (`POST`, `PATCH`, `DELETE`) MUST:
- Accept `Idempotency-Key` header (UUID v4)
- Return identical response for repeated requests with same key (within 24h)
- Document max response caching window in OpenAPI spec

---

## 9. Data Ownership Model

```
┌─────────────────────────────────────────────────────────┐
│ Service         │ Owns                │ Does NOT Own     │
├─────────────────┼─────────────────────┼──────────────────┤
│ Order Service   │ orders, saga_state, │ payment_records, │
│                 │ outbox_events       │ stock_levels     │
├─────────────────┼─────────────────────┼──────────────────┤
│ Payment Service │ payment_records,    │ order_status,    │
│                 │ idempotency_keys    │ inventory        │
├─────────────────┼─────────────────────┼──────────────────┤
│ Inventory Svc   │ products,           │ orders,          │
│                 │ stock_reservations  │ payments         │
└─────────────────┴─────────────────────┴──────────────────┘
```

**Cross-service data access**: Services NEVER query each other's databases directly. All cross-service data flows through:
- Synchronous: gRPC service calls (with circuit breaker)
- Asynchronous: Kafka events (with schema registry)

---

## 10. Deployment Strategy

### GitOps Flow
```
Developer → PR → GitHub Actions CI
    ├── go test ./...
    ├── go vet + staticcheck
    ├── OPA policy unit tests
    ├── Pact contract tests
    ├── Docker build + push to ECR
    └── Update Helm values in GitOps repo

ArgoCD detects GitOps repo change →
    ├── Sync to staging namespace
    ├── Run smoke tests
    └── Promote to production (manual gate)
```

### Release Strategy
- **Blue-Green** for API Gateway and stateless services
- **Canary** for Order/Payment service (5% → 25% → 100% traffic over 30min, automated rollback on error rate increase)
- **Database migrations** run as Kubernetes Jobs before pod rollout (backward-compatible only)

---

## 11. Runbook & On-Call

### Alert Severity Levels
| Level | Response Time | Examples |
|---|---|---|
| P0 — Critical | < 5 min | Payment failures > 1%, service down |
| P1 — High | < 30 min | Kafka consumer lag > 60s, DB connections exhausted |
| P2 — Medium | < 4 hours | Circuit breaker open, DLQ messages accumulating |
| P3 — Low | Next business day | Slow query detected, disk > 70% |

### Common Incident Procedures
1. **Saga stuck in PENDING > 10min** → Check DLQ, inspect saga_state table, manually trigger compensation
2. **Kafka consumer lag spike** → Check consumer pod count, verify Kafka broker health, consider partition reassignment
3. **Payment circuit breaker open** → Check payment gateway status page, monitor error rate, verify Redis Redlock health
4. **Debezium connector failure** → Check connector status via REST API, inspect PostgreSQL WAL slot lag, restart connector if safe

### Key Dashboards
- `Platform Overview` — Grafana dashboard with all SLIs at a glance
- `Saga Health` — per-saga state distribution, stuck saga count
- `Kafka Lag` — per consumer group lag timeseries
- `DB Pool Saturation` — PgBouncer metrics per database
