# ============================================================
# Order Service — Dockerfile
# Multi-stage build for minimal production image
# ============================================================

# ── Stage 1: Build ───────────────────────────────────────────
FROM golang:1.22-alpine AS builder

# Install build dependencies
RUN apk add --no-cache git ca-certificates tzdata

WORKDIR /build

# Copy workspace file and ALL service go.mod/go.sum stubs so the
# Go workspace resolver can find every module listed in go.work.
# We only need the full source for order-service; the other services
# are workspace peers but their source is not required to build this image.
COPY go.work ./
COPY shared/ ./shared/
COPY databases/ ./databases/
COPY services/payment-service/go.mod ./services/payment-service/go.mod
COPY services/payment-service/go.sum ./services/payment-service/go.sum
COPY services/inventory-service/go.mod ./services/inventory-service/go.mod
COPY services/inventory-service/go.sum ./services/inventory-service/go.sum
COPY services/order-service/ ./services/order-service/

# Stub out the other workspace modules with just their go.mod/go.sum
# so `go mod download` can satisfy the workspace without their full source.
COPY services/payment-service/go.mod   ./services/payment-service/go.mod
COPY services/payment-service/go.sum   ./services/payment-service/go.sum
COPY services/inventory-service/go.mod ./services/inventory-service/go.mod
COPY services/inventory-service/go.sum ./services/inventory-service/go.sum

WORKDIR /build/services/order-service

# Cache dependencies (workspace-aware; all sibling go.mod files are present)
RUN go mod download && go mod verify

# Build the binary with optimizations
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 \
    go build \
      -ldflags="-w -s -X main.version=$(git describe --tags --always 2>/dev/null || echo dev)" \
      -trimpath \
      -o /bin/order-service \
      ./cmd/main.go

# Install goose for database migrations.
# GOWORK=off is required: `go install pkg@version` is not allowed in workspace mode.
RUN GOWORK=off go install github.com/pressly/goose/v3/cmd/goose@v3.20.0

# ── Stage 2: Production Image ─────────────────────────────────
FROM scratch

# Copy trusted CA certificates (for outbound TLS)
COPY --from=builder /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
# Copy timezone data
COPY --from=builder /usr/share/zoneinfo /usr/share/zoneinfo
# Copy the binary
COPY --from=builder /bin/order-service /order-service
# Copy goose for init container migrations (GOPATH=/go in golang:alpine)
COPY --from=builder /go/bin/goose /goose
# Copy migration files
COPY --from=builder /build/databases/order-service/migrations /migrations

# Non-root user
USER 65534:65534

EXPOSE 8080 9090 9200

# NOTE: No HEALTHCHECK — scratch has no shell or HTTP client.
# Health checking is handled by Kubernetes liveness/readiness probes
# hitting /health and /readiness on port 8080.

ENTRYPOINT ["/order-service"]
