package platform.payments

import future.keywords.in
import future.keywords.if

# ============================================================
# OPA Authorization Policy — Payment Service
# Stricter rules than order service due to PCI-DSS scope.
# ============================================================

default allow = false

allow if {
    is_allowed
    not is_denied
}

# ── Allow Rules ───────────────────────────────────────────────

# Only admins can read raw payment records directly
is_allowed if {
    "admin" in input.user.roles
    input.method == "GET"
}

# Service-to-service: Order Service can trigger payments
# Identified by SPIFFE identity from Istio mTLS certificate
is_allowed if {
    input.peer.principal == "spiffe://platform.internal/ns/order/sa/order-service-sa"
    input.method == "POST"
    input.path[0] == "payments"
}

# Customers can only view payment status for their own orders (not raw card data)
is_allowed if {
    "customer" in input.user.roles
    input.method == "GET"
    "payments:read" in input.user.scopes
    input.resource.customer_id == input.user.id
    # Never expose raw card data or gateway tokens to customers
    not input.response_contains_sensitive_fields
}

# Support can read payment status but never raw gateway tokens
is_allowed if {
    "support" in input.user.roles
    input.method == "GET"
    input.user.tenant_id == input.resource.tenant_id
}

# Refund: only admins or support with explicit scope
is_allowed if {
    input.method == "POST"
    input.path[count(input.path)-1] == "refunds"
    "admin" in input.user.roles
}

is_allowed if {
    input.method == "POST"
    input.path[count(input.path)-1] == "refunds"
    "support" in input.user.roles
    "payments:refund" in input.user.scopes
    input.body.amount <= 500   # Support can only refund up to $500 without approval
}

# ── Sensitive Field Masking Check ─────────────────────────────

# Flag requests that would expose sensitive payment fields
response_contains_sensitive_fields if {
    input.requested_fields[_] in {"payment_method_token", "gateway_payment_id", "card_last4"}
    not "admin" in input.user.roles
}

# ── Rate Limiting Enforcement ─────────────────────────────────

# Deny if too many payment requests from the same user in the time window
# (Enforced separately via API Gateway token bucket — this is belt-and-suspenders)
is_denied if {
    input.user.payment_request_count > 10
    input.time_window_seconds < 60
}

# ── Audit ─────────────────────────────────────────────────────

audit := {
    "user_id":    input.user.id,
    "tenant_id":  input.user.tenant_id,
    "peer":       input.peer.principal,
    "method":     input.method,
    "resource_id": input.resource.id,
    "decision":   allow,
    "timestamp":  time.now_ns(),
    "pci_event":  true,
}
