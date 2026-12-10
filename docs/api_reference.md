# EventReforge REST API Reference

Base URL: `http://127.0.0.1:8000` (`/docs` for OpenAPI).

| Method | Path | Purpose |
|---|---|---|
| `GET` | `/health` | Service health & order count |
| `POST` | `/transactions/execute` | Start `OrderFulfillmentSagaWorkflow` on Temporal with fault config |
| `POST` | `/chaos/compare` | Run identical fault scenario against Naive baseline vs Temporal Saga |
| `POST` | `/transactions/{order_id}/signal/approve` | Record HITL approval decision in hash-chained audit trail |
| `GET` | `/orders` | List stored order transactions |
| `GET` | `/orders/{order_id}` | Fetch single order transaction record |
| `GET` | `/ledger/consistency` | Verify inventory, payment, shipment, and audit chain invariants |
| `GET` | `/audit/events` | List redacted audit trail events |
| `GET` | `/audit/verify` | Verify SHA-256 hash chain integrity |
