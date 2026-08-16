# ============================================================
# Order Service — Dockerfile
# Multi-stage build for minimal production image
# ============================================================

# ── Stage 1: Build ───────────────────────────────────────────
FROM golang:1.22-alpine AS builder

# Install build dependencies
RUN apk add --no-cache git ca-certificates tzdata

WORKDIR /build

# Copy workspace definitions and required modules
COPY go.work ./
COPY shared/ ./shared/
COPY databases/ ./databases/
COPY services/payment-service/go.mod ./services/payment-service/go.mod
COPY services/payment-service/go.sum ./services/payment-service/go.sum
COPY services/inventory-service/go.mod ./services/inventory-service/go.mod
COPY services/inventory-service/go.sum ./services/inventory-service/go.sum
COPY services/order-service/ ./services/order-service/

WORKDIR /build/services/order-service

# Cache dependencies
RUN go mod download && go mod verify

# Build the binary with optimizations
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 \
    go build \
      -ldflags="-w -s -X main.version=$(git describe --tags --always 2>/dev/null || echo dev)" \
      -trimpath \
      -o /bin/order-service \
      ./cmd/main.go

# Install goose for database migrations
RUN go install github.com/pressly/goose/v3/cmd/goose@latest

# ── Stage 2: Production Image ─────────────────────────────────
FROM scratch

# Copy trusted CA certificates (for outbound TLS)
COPY --from=builder /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
# Copy timezone data
COPY --from=builder /usr/share/zoneinfo /usr/share/zoneinfo
# Copy the binary
COPY --from=builder /bin/order-service /order-service
# Copy goose for init container migrations
COPY --from=builder /root/go/bin/goose /goose
# Copy migration files
COPY --from=builder /build/databases/order-service/migrations /migrations

# Non-root user
USER 65534:65534

EXPOSE 8080 9090 9200

# Health check
HEALTHCHECK --interval=30s --timeout=5s --start-period=15s --retries=3 \
    CMD ["/order-service", "-health-check"]

ENTRYPOINT ["/order-service"]
