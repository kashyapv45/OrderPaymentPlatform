# 🧪 Local Testing Guide — Order & Payment Platform

> Complete guide to test every layer of the architecture locally on Windows before going to production.

---

## Step 1 — Install Prerequisites

### 1a. Docker Desktop (Required for infrastructure)

> **IMPORTANT**: You need Docker Desktop — it includes `docker compose` (the modern V2 plugin with a space, not a hyphen).

1. Download from https://www.docker.com/products/docker-desktop/
2. Install and **restart your machine**
3. Open Docker Desktop and wait for the whale icon to be **green**
4. Verify in a **new** PowerShell window:

```powershell
docker --version          # Docker version 25+
docker compose version    # Docker Compose version v2.24+
```

### 1b. Go 1.22+ (Required for running services)

Download from https://go.dev/dl/ — after install verify:
```powershell
go version    # go1.22.x windows/amd64
```

### 1c. Goose (Database migration tool)
```powershell
go install github.com/pressly/goose/v3/cmd/goose@latest
goose --version
```

---

## Step 2 — Set Up Environment

```powershell
cd k:\Work\Projects\OrderPaymentPlatform
Copy-Item .env.example .env
# Default values work for local Docker Compose — no changes needed
```

---

## Step 3 — Start All Infrastructure

> This spins up **18 containers**: PostgreSQL x3, Redis Cluster, Kafka x3, Zookeeper, Schema Registry, Debezium, Kafka UI, Jaeger, Prometheus, Grafana, Loki, Promtail.

```powershell
# Start everything in the background
docker compose up -d

# Watch startup logs (Ctrl+C to stop watching, containers keep running)
docker compose logs -f

# After ~60 seconds, check status:
docker compose ps
```

Expected: all services show `running` or `healthy`. `redis-cluster-init` showing `exited (0)` is **correct** — it is a one-shot init job.

---

## Step 4 — Run Database Migrations

```powershell
# Order DB
goose -dir databases/order-service/migrations postgres `
  "postgres://order_user:secret@localhost:5432/order_db?sslmode=disable" up

# Payment DB
goose -dir databases/payment-service/migrations postgres `
  "postgres://payment_user:secret@localhost:5433/payment_db?sslmode=disable" up

# Inventory DB
goose -dir databases/inventory-service/migrations postgres `
  "postgres://inventory_user:secret@localhost:5434/inventory_db?sslmode=disable" up
```

Expected output for each:
```
OK    001_initial_schema.sql
goose: successfully migrated database to version: 1
```

---

## Step 5 — Create Kafka Topics

```powershell
# Create all required topics via Kafka UI (easiest):
Start-Process "http://localhost:8090"

# OR via CLI:
foreach ($topic in @("order-events","payment-events","inventory-events","platform.dlq","saga-commands")) {
    docker exec kafka-1 kafka-topics.sh `
      --bootstrap-server kafka-1:29092 `
      --create --if-not-exists `
      --topic $topic --partitions 6 --replication-factor 3
    Write-Host "Created topic: $topic"
}

# Verify:
docker exec kafka-1 kafka-topics.sh --bootstrap-server kafka-1:29092 --list
```

---

## Step 6 — Register Debezium CDC Connector

```powershell
# Wait 30s after compose up, then register the outbox connector:
$body = '{
  "name": "order-outbox-connector",
  "config": {
    "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
    "database.hostname": "order-postgres",
    "database.port": "5432",
    "database.user": "order_user",
    "database.password": "secret",
    "database.dbname": "order_db",
    "database.server.name": "order-db",
    "plugin.name": "pgoutput",
    "table.include.list": "public.outbox_events",
    "topic.prefix": "order-db",
    "key.converter": "org.apache.kafka.connect.storage.StringConverter",
    "value.converter": "org.apache.kafka.connect.json.JsonConverter"
  }
}'

Invoke-RestMethod -Method POST `
  -Uri "http://localhost:8083/connectors" `
  -ContentType "application/json" `
  -Body $body

# Verify connector is RUNNING:
Invoke-RestMethod "http://localhost:8083/connectors/order-outbox-connector/status"
```

---

## Step 7 — Start Microservices

Open **three separate PowerShell terminals**:

### Terminal 1 — Order Service
```powershell
cd k:\Work\Projects\OrderPaymentPlatform\services\order-service

$env:ORDER_DB_DSN        = "postgres://order_user:secret@localhost:5432/order_db?sslmode=disable"
$env:REDIS_CLUSTER_NODES = "localhost:7000,localhost:7001,localhost:7002"
$env:KAFKA_BROKERS       = "localhost:9092,localhost:9093,localhost:9094"
$env:ORDER_SERVICE_PORT  = "8080"
$env:APP_ENV             = "development"
$env:LOG_LEVEL           = "debug"
$env:OTEL_EXPORTER_OTLP_ENDPOINT = "localhost:4317"

go run ./cmd/main.go
```

### Terminal 2 — Payment Service
```powershell
cd k:\Work\Projects\OrderPaymentPlatform\services\payment-service

$env:PAYMENT_DB_DSN       = "postgres://payment_user:secret@localhost:5433/payment_db?sslmode=disable"
$env:REDIS_CLUSTER_NODES  = "localhost:7000,localhost:7001,localhost:7002"
$env:KAFKA_BROKERS        = "localhost:9092,localhost:9093,localhost:9094"
$env:PAYMENT_SERVICE_PORT = "8081"
$env:APP_ENV              = "development"

go run ./cmd/main.go
```

### Terminal 3 — Inventory Service
```powershell
cd k:\Work\Projects\OrderPaymentPlatform\services\inventory-service

$env:INVENTORY_DB_DSN       = "postgres://inventory_user:secret@localhost:5434/inventory_db?sslmode=disable"
$env:REDIS_CLUSTER_NODES    = "localhost:7000,localhost:7001,localhost:7002"
$env:KAFKA_BROKERS          = "localhost:9092,localhost:9093,localhost:9094"
$env:INVENTORY_SERVICE_PORT = "8082"
$env:APP_ENV                = "development"

go run ./cmd/main.go
```

---

## Step 8 — Health Check All Services

```powershell
Invoke-RestMethod "http://localhost:8080/health"   # Order Service    -> 200 OK
Invoke-RestMethod "http://localhost:8081/health"   # Payment Service  -> 200 OK
Invoke-RestMethod "http://localhost:8082/health"   # Inventory Service -> 200 OK
```

---

## Step 9 — End-to-End Order Flow Test

### 9a. Place an Order
```powershell
$idempotencyKey = [System.Guid]::NewGuid().ToString()

$orderBody = @{
  customer_id = "550e8400-e29b-41d4-a716-446655440000"
  tenant_id   = "tenant-001"
  currency    = "USD"
  items = @(
    @{ product_id="prod-001"; sku="WIDGET-001"; name="Standard Widget"; quantity=2; unit_price=29.99 }
  )
  shipping_address = @{
    line1="123 Main St"; city="San Francisco"; state="CA"; zip="94105"; country="US"
  }
} | ConvertTo-Json -Depth 5

$response = Invoke-RestMethod `
  -Method POST `
  -Uri "http://localhost:8080/v1/orders" `
  -Headers @{
    "Content-Type"    = "application/json"
    "Idempotency-Key" = $idempotencyKey
    "Authorization"   = "Bearer dev-token"
  } `
  -Body $orderBody

Write-Host "Order ID: $($response.order_id)"
Write-Host "Status:   $($response.status)"    # PENDING
```

### 9b. Test Idempotency (must return same order_id)
```powershell
$response2 = Invoke-RestMethod `
  -Method POST `
  -Uri "http://localhost:8080/v1/orders" `
  -Headers @{
    "Content-Type"    = "application/json"
    "Idempotency-Key" = $idempotencyKey   # SAME key
    "Authorization"   = "Bearer dev-token"
  } `
  -Body $orderBody

Write-Host "Idempotency OK: $($response.order_id -eq $response2.order_id)"  # Must be True
```

### 9c. Poll Order Status (watch saga progress)
```powershell
# Run this a few times to watch status change
Invoke-RestMethod "http://localhost:8080/v1/orders/$($response.order_id)"
# PENDING -> INVENTORY_RESERVING -> INVENTORY_RESERVED -> PAYMENT_PROCESSING -> CONFIRMED
```

---

## Step 10 — Run Unit Tests

```powershell
# From the repo root:
cd k:\Work\Projects\OrderPaymentPlatform

# Order Service
cd services\order-service
go test -v -race ./...

# Payment Service
cd ..\payment-service
go test -v -race ./...

# Inventory Service
cd ..\inventory-service
go test -v -race ./...
```

---

## Step 11 — Verify Observability

| Tool | URL | What to Verify |
|---|---|---|
| **Jaeger** (Tracing) | http://localhost:16686 | Search service=`order-service`, see full saga trace tree |
| **Prometheus** | http://localhost:9090 | Query `http_requests_total` |
| **Grafana** | http://localhost:3000 (admin/admin) | Platform dashboards |
| **Kafka UI** | http://localhost:8090 | Messages flowing in `order-events` topic |
| **Loki** (via Grafana) | Grafana → Explore | Filter `{service="order-service"}` with `trace_id` correlation |

---

## Step 12 — Load Test (Optional — Install k6 first)

```powershell
# Install k6: https://k6.io/docs/get-started/installation/
# Then run a quick 30-second burst:

$k6Script = @'
import http from "k6/http";
import { uuidv4 } from "https://jslib.k6.io/k6-utils/1.4.0/index.js";

export let options = { vus: 50, duration: "30s" };

export default function () {
  http.post("http://localhost:8080/v1/orders",
    JSON.stringify({
      customer_id: "550e8400-e29b-41d4-a716-446655440000",
      tenant_id:   "tenant-001",
      currency:    "USD",
      items: [{ product_id:"p1", sku:"W-001", name:"Widget", quantity:1, unit_price:9.99 }],
      shipping_address: { line1:"123 Main", city:"SF", state:"CA", zip:"94105", country:"US" }
    }),
    { headers: { "Content-Type":"application/json", "Idempotency-Key": uuidv4() } }
  );
}
'@

$k6Script | k6 run -
```

---

## Tear Down

```powershell
# Stop containers but keep data volumes (fast restart next time)
docker compose down

# Full reset — deletes all PostgreSQL and Redis data
docker compose down -v
```

---

## Troubleshooting

| Problem | Fix |
|---|---|
| `docker` not found after install | Restart PowerShell; check Docker Desktop is running (whale icon green) |
| `goose` not found | Run `go install ...` then close and reopen PowerShell |
| Redis cluster not forming | `docker compose restart redis-cluster-init` |
| Kafka topics fail to create | Wait 60s for brokers to elect a leader first |
| Debezium status = FAILED | Check `SHOW wal_level;` in Postgres — must be `logical` |
| Port 5432 already in use | `netstat -ano \| findstr :5432` to find the PID, then `taskkill /PID <pid> /F` |
| `go run` errors on missing modules | Run `go mod download` inside the service directory first |
