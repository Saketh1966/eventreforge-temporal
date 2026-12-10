# Security Policy & Controls

| Threat Vector | Mitigating Control |
|---|---|
| **Duplicate Charges / Double Reservations** | Temporal `WorkflowIDReusePolicy.REJECT_DUPLICATE` combined with persistent `idempotency_keys` (`{order_id}:{step}`) inside `TransactionLedger`. |
| **Real Payment / External Side-Effect Leakage** | `authorize_payment_sim`, `void_payment_sim`, and `capture_payment_sim` operate strictly in simulated mode (`is_simulated: true`) with zero external payment gateway credentials. |
| **Unauthorized High-Value Order Execution** | Orders exceeding `EVENTREFORGE_HITL_THRESHOLD_USD` (`$5,000`) pause in `AWAITING_HITL` until a reviewer sends the `approve_high_value_order` Temporal Signal. |
| **Unauthenticated Control-Plane Access** | Optional constant-time `hmac.compare_digest` `X-API-Key` validation (`EVENTREFORGE_REQUIRE_API_KEY=true`). |
| **Audit Secret Leakage & Tampering** | `redact_text()` masks `sk-`, `gho_`, `Bearer`, and literal keys prior to SQLite persistence; `audit_events` rows are SHA-256 hash-chained (`GET /audit/verify`). |
