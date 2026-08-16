package platform.orders

import future.keywords.in
import future.keywords.if

# ============================================================
# OPA ABAC/RBAC Authorization Policy — Order Service
# Evaluated by OPA sidecar before every request reaches the
# core business logic. Policy is distributed via OPA bundle.
# ============================================================

# Default deny — fail closed
default allow = false

allow if {
    is_allowed
    not is_denied
}

# ── Input Schema ─────────────────────────────────────────────
# input.method       string  — "GET" | "POST" | "PATCH" | "DELETE"
# input.path         array   — ["v1", "orders", "<order_id>"]
# input.user.id      string  — subject claim from JWT
# input.user.tenant_id string — tenant claim
# input.user.roles   array   — ["customer", "admin", "support"]
# input.user.scopes  array   — ["orders:read", "orders:write", ...]
# input.resource     object  — (for existing resources) loaded by middleware
#   .id              string
#   .tenant_id       string
#   .customer_id     string
#   .status          string

# ── Role Definitions ─────────────────────────────────────────

is_admin    if { "admin"   in input.user.roles }
is_support  if { "support" in input.user.roles }
is_customer if { "customer" in input.user.roles }

# ── Scope Definitions ────────────────────────────────────────

can_read_orders  if { "orders:read"  in input.user.scopes }
can_write_orders if { "orders:write" in input.user.scopes }
can_cancel_orders if { "orders:cancel" in input.user.scopes }

# ── Allow Rules ───────────────────────────────────────────────

# RULE 1: Admin can do anything to orders
is_allowed if {
    is_admin
    input.method in {"GET", "POST", "PATCH", "DELETE"}
}

# RULE 2: Support can read any order within the same tenant
is_allowed if {
    is_support
    input.method == "GET"
    input.user.tenant_id == input.resource.tenant_id
}

# RULE 3: Customer can read their own order
is_allowed if {
    is_customer
    input.method == "GET"
    can_read_orders
    input.path[0] == "orders"
    own_resource
}

# RULE 4: Customer can create an order (POST to collection)
is_allowed if {
    is_customer
    input.method == "POST"
    can_write_orders
    input.path == ["orders"]   # Collection endpoint only
}

# RULE 5: Customer can list their own orders (with customer_id filter)
is_allowed if {
    is_customer
    input.method == "GET"
    can_read_orders
    input.path == ["orders"]
    # Enforce customer_id query param matches the authenticated user
    input.query.customer_id == input.user.id
}

# RULE 6: Customer can cancel their own PENDING order
is_allowed if {
    is_customer
    input.method == "PATCH"
    can_cancel_orders
    own_resource
    input.resource.status in {"PENDING", "INVENTORY_RESERVING"}
    input.body.action == "cancel"
}

# ── Cross-Tenant Deny ─────────────────────────────────────────

# Always deny cross-tenant access (highest priority)
is_denied if {
    input.resource.tenant_id != null
    input.user.tenant_id != input.resource.tenant_id
}

# ── Helper Rules ─────────────────────────────────────────────

# own_resource: authenticated user owns the resource
own_resource if {
    input.resource.customer_id == input.user.id
}

# same_tenant: user and resource are in the same tenant
same_tenant if {
    input.resource.tenant_id == input.user.tenant_id
}

# ── Audit Metadata ────────────────────────────────────────────
# These fields are included in OPA decision logs for audit trails.

audit := {
    "user_id": input.user.id,
    "tenant_id": input.user.tenant_id,
    "method": input.method,
    "resource_id": input.resource.id,
    "decision": allow,
    "timestamp": time.now_ns(),
}
