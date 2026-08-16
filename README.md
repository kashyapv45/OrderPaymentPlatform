# 🏗️ Enterprise Order & Payment Platform

> **High-Throughput, Fault-Tolerant, Zero-Trust Distributed Commerce Platform**

A production-grade, cloud-native order and payment processing system designed for millions of concurrent users. Built on microservices, event-driven architecture, and GitOps principles.

---

## 📐 Architecture Overview

```
Clients (Web / Mobile)
        │
        ▼
Cloudflare CDN / WAF / DDoS Protection
        │
        ▼
API Gateway (Envoy / Kong)
│  Rate Limiting (Token Bucket)
│  JWT Validation (OAuth2 / OIDC)
        │
   ┌────┴────────────────┐
   ▼                     ▼                     ▼
Order Service      Payment Service       Inventory Service
   │  [Outbox]        │  [Idempotency]      │  [Optimistic Lock]
   ▼                  ▼                     ▼
PostgreSQL         PostgreSQL             Redis Cluster
   │
   │ (Debezium CDC)
   ▼
Apache Kafka (Event Bus)
```

---

## 🗂️ Repository Structure

```
OrderPaymentPlatform/
├── README.md                          # This file
├── docker-compose.yml                 # Local development environment
├── .env.example                       # Environment variable template
│
├── infrastructure/                    # Infrastructure-as-Code
│   ├── kubernetes/                    # K8s manifests
│   │   ├── api-gateway/               # Envoy / Kong gateway
│   │   ├── order-service/             # Order service K8s resources
│   │   ├── payment-service/           # Payment service K8s resources
│   │   ├── inventory-service/         # Inventory service K8s resources
│   │   └── istio/                     # Service mesh (mTLS, policies)
│   ├── terraform/                     # Cloud infrastructure provisioning
│   ├── kafka/                         # Kafka topic configurations
│   └── redis/                         # Redis cluster configs
│
├── services/                          # Microservice implementations (Go)
│   ├── order-service/                 # Orchestrates saga, manages outbox
│   ├── payment-service/               # Idempotent payment processing
│   └── inventory-service/             # Optimistic-lock inventory control
│
├── shared/                            # Shared libraries and contracts
│   ├── proto/                         # gRPC Protobuf definitions
│   ├── events/                        # Kafka event schemas (Avro/JSON)
│   └── observability/                 # OTEL tracer bootstrapping
│
├── databases/                         # Database schema & migrations
│   ├── order-service/
│   ├── payment-service/
│   └── inventory-service/
│
├── security/                          # Security policies & configs
│   ├── opa-policies/                  # OPA ABAC/RBAC rules (Rego)
│   ├── istio-mtls/                    # Istio PeerAuthentication manifests
│   └── jwt-validation/                # JWT public key configs
│
└── observability/                     # Observability stack
    ├── prometheus/                    # Scrape configs & recording rules
    ├── grafana/                       # Dashboard JSON exports
    ├── jaeger/                        # Distributed tracing config
    └── loki/                          # Log aggregation config
```

---

## 🚀 Quick Start (Local Development)

### Prerequisites
- Docker & Docker Compose v2+
- Go 1.22+
- `kubectl` + `helm`
- `protoc` with Go plugins

### 1. Clone and Configure
```bash
git clone https://github.com/your-org/OrderPaymentPlatform.git
cd OrderPaymentPlatform
cp .env.example .env
# Edit .env with your configuration
```

### 2. Start Infrastructure
```bash
docker-compose up -d
```
This spins up: PostgreSQL (×3), Redis Cluster, Kafka + Zookeeper, Debezium, Jaeger, Prometheus, Grafana.

### 3. Run Database Migrations
```bash
cd databases/order-service    && goose postgres "$ORDER_DB_DSN" up
cd databases/payment-service  && goose postgres "$PAYMENT_DB_DSN" up
cd databases/inventory-service && goose postgres "$INVENTORY_DB_DSN" up
```

### 4. Start Services
```bash
# In separate terminals
cd services/order-service     && go run ./cmd
cd services/payment-service   && go run ./cmd
cd services/inventory-service && go run ./cmd
```

### 5. Verify Health
```bash
curl http://localhost:8080/health    # Order Service
curl http://localhost:8081/health    # Payment Service
curl http://localhost:8082/health    # Inventory Service
```

---

## 🔑 Key Design Decisions

| Concern | Solution |
|---|---|
| Distributed Transactions | Orchestrated Saga + Transactional Outbox |
| Exactly-Once Events | Debezium CDC → Kafka (idempotent producer) |
| Double-Charge Prevention | Redis Redlock Idempotency Key (24h TTL) |
| Read Scalability | CQRS + Read Replicas + Materialized Views |
| Service Resilience | Resilience4j Circuit Breaker + Bulkheads |
| Internal Security | Istio mTLS + SPIFFE/SPIRE identity |
| Authorization | OPA sidecars (ABAC/RBAC Rego policies) |
| Observability | OpenTelemetry → Jaeger + Prometheus + Loki |

---

## 📊 Observability Endpoints (Local)

| Tool | URL |
|---|---|
| Grafana | http://localhost:3000 (admin/admin) |
| Jaeger UI | http://localhost:16686 |
| Prometheus | http://localhost:9090 |
| Kafka UI | http://localhost:8090 |

---

## 📄 License
MIT — See [LICENSE](LICENSE) for details.
