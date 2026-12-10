# EventReforge — Career & Technical Interview Preparation

> **Simulation Notice:** Payment authorization, voiding, and capture are simulated in-process against a local ACID SQLite ledger (`simulate_payments: true`); no real payment processors are called.

## 1. Three ATS-Friendly Resume Bullet Points

1. **Architected EventReforge, a fault-tolerant distributed Saga orchestration platform on Temporal (Server 1.32.3)** implementing deterministic forward execution (`reserve_inventory`, `authorize_payment_sim`, `allocate_shipment`, `finalize_settlement`) and strict LIFO reverse compensation rollbacks under non-retryable failures.
2. **Engineered end-to-end idempotency and human-in-the-loop (HITL) governance** combining Temporal `WorkflowIDReusePolicy.REJECT_DUPLICATE`, persistent SQLite idempotency keys, Temporal Signals (`approve_high_value_order`), Queries (`get_saga_state`), and a SHA-256 hash-chained audit ledger.
3. **Built an automated chaos comparison harness, FastAPI control plane, and Streamlit console**, verifying 100% ledger invariant consistency across transient outages, duplicate webhook floods, and mid-saga crashes via Pytest against a live local Temporal server.

## 2. Skills Demonstrated & Target Roles

- **Skills:** Durable Execution (`Temporalio` Python SDK 1.38, Workflows, Activities, Signals, Queries, `RetryPolicy`, `ApplicationError`), Distributed Systems (Saga Pattern, LIFO Compensation, Idempotency Keys, Transactional Consistency Invariants), API & UI (`FastAPI`, `Pydantic v2`, `SQLite WAL`, `Streamlit`, `Plotly`, `Typer`), Testing & DevOps (`Pytest-AsyncIO`, `Ruff`, `Docker Compose`).
- **Target Roles:** Backend / Distributed Systems Engineer · AI Automation Engineer · Platform Engineer · Workflow Reliability Engineer · Solutions Architect.

## 3. Interview Explanations

### 30-Second Pitch
"EventReforge is a distributed transaction orchestration engine built on Temporal that guarantees zero leaked inventory or partial payment states when microservices crash, time out, or receive duplicate webhooks. It executes multi-step order Sagas with automatic retry policies, LIFO compensating rollbacks, Temporal Signals for high-value human approvals, and an ACID invariant-checked ledger."

### Two-Minute Technical Walkthrough
"Distributed order fulfillment across inventory, payment, and shipping services fails in three classic ways: transient timeouts drop progress, duplicate webhook deliveries double-reserve stock, and late-stage failures leave earlier steps dangling. EventReforge uses Temporal's event-sourced durable execution to solve all three:
1. Each order starts `OrderFulfillmentSagaWorkflow` with `REJECT_DUPLICATE` workflow ID enforcement and persistent `{order_id}:{step}` idempotency keys in SQLite.
2. Transient errors trigger Temporal's exponential `RetryPolicy` without duplicating already-committed steps.
3. High-value orders (`>$5,000`) pause durably in `AWAITING_HITL` using `workflow.wait_condition` until a reviewer sends the `approve_high_value_order` Temporal Signal.
4. Non-retryable `ApplicationError` failures unwind the recorded compensation stack in strict LIFO order (`cancel_shipment -> void_payment_sim -> release_inventory`), verified by `check_consistency()` and a SHA-256 hash-chained audit log."

## 4. Twenty Technical Interview Questions & Answers

1. **What problem does Temporal solve that a standard REST orchestrator or Celery queue does not?**
   Temporal persists event-sourced workflow execution history, so worker crashes mid-Saga resume seamlessly via deterministic replay without losing the compensation stack or re-executing completed activities.
2. **Why must Temporal Workflow code be deterministic?**
   During replay after a worker crash, Temporal re-runs workflow code from the beginning against recorded history events; non-deterministic calls (`random`, wall-clock `datetime.now()`, direct DB I/O) would diverge from history and raise `NonDeterminismError`.
3. **Why execute Saga compensations in reverse LIFO order?**
   Each forward step depends on preconditions created by prior steps; unwinding in reverse (`cancel_shipment -> void_payment -> release_inventory`) respects dependency teardown cleanly.
4. **Why are Temporal's `WorkflowIDReusePolicy` and activity-level idempotency keys BOTH necessary?**
   `REJECT_DUPLICATE` prevents launching two concurrent/duplicate workflows for the same `order_id`, while activity-level idempotency keys prevent double side effects if an activity succeeds in the DB right before a network ack times out and Temporal retries it.
5. **What distinguishes a retryable error from a non-retryable `ApplicationError` in Temporal?**
   Standard exceptions (`RuntimeError`, timeouts) are retried according to `RetryPolicy`; `ApplicationError(..., non_retryable=True)` tells Temporal immediately to skip remaining retries and trigger Saga compensation.
6. **How do Temporal Signals and Queries work together for HITL approvals?**
   The workflow blocks durably via `workflow.wait_condition(...)`, external reviewers inspect live state via `@workflow.query get_saga_state()`, and submit decisions via `@workflow.signal approve_high_value_order(...)`.
7. **How does `check_consistency()` prove the ledger has zero anomalies?**
   It verifies `initial_stock - available_stock == SUM(reserved_or_fulfilled)`, checks `reservations.quantity == orders.quantity` (catching duplicate over-allocation), ensures compensated/failed orders have `VOIDED` payments and `CANCELLED` shipments, and verifies the SHA-256 audit hash chain.
8. **Why use `PRAGMA journal_mode=WAL` in SQLite?**
   Write-Ahead Logging allows concurrent reads (UI/API queries) without blocking activity writes and improves durability.
9. **How does EventReforge handle in-memory `:memory:` SQLite testing safely?**
   It retains a single persistent `sqlite3.Connection` when `db_path == ":memory:"`, since opening separate `:memory:` connections creates isolated empty databases.
10. **What happens if a high-value HITL approval times out?**
    `workflow.wait_condition(..., timeout=...)` raises `TimeoutError`, which enters the Saga compensation block and safely releases reserved inventory and voids the simulated payment hold.
11. **Why use Temporal over n8n for distributed financial transactions?**
    Temporal provides native code-first event replay, strict deterministic recovery, and programmatic LIFO compensation stacks across multi-day timers, whereas n8n excels at visual API/SaaS integration routing.
12. **Why use Temporal over 2-Phase Commit (2PC)?**
    2PC locks rows across independent microservices and blocks if a coordinator fails; Sagas achieve eventual consistency with non-blocking local ACID commits and explicit compensating actions.
13. **What is the Outbox pattern and how does it relate here?**
    Writing business state and idempotency/audit records in the same local SQLite transaction ensures atomicity between state mutation and dedup tracking.
14. **How do you prevent secret leaks in Saga audit logs?**
    `redact_text()` strips bearer tokens, `sk-`, `gho_`, and literal `api_key`/`password` strings before inserting into `audit_events`.
15. **How does the audit chain detect tampering?**
    Each row hashes `timestamp|actor|action|resource_id|status|details|prev_hash`; modifying or deleting any historical row breaks `verify_audit_chain()`.
16. **What happens if a compensating activity itself encounters a transient network glitch?**
    Compensations execute inside Temporal with the same `RetryPolicy`, ensuring transient failures during rollback are retried until the compensation succeeds.
17. **How does Docker Compose mirror production Temporal deployments?**
    It pairs `temporalio/auto-setup` + PostgreSQL persistence + `temporalio/ui` + Redis + FastAPI/Streamlit workers in isolated containers.
18. **What is `WorkflowEnvironment.start_local()`?**
    It boots the real Temporal CLI dev server (`Server 1.32.3`) locally over gRPC so tests exercise authentic Temporal task queues, workers, Signals, Queries, and retries.
19. **Why keep payment processors simulated in `EventReforge`?**
    To allow safe, deterministic chaos testing and public portfolio execution with zero risk of real financial charges or credential exposure.
20. **How would you scale EventReforge for high-throughput production?**
    Replace SQLite with PostgreSQL/CockroachDB, partition Temporal task queues across multiple stateless Python worker pods, and route dead-letter compensation alerts to PagerDuty/Slack.

## 5. Alternative Platforms & Trade-Offs

| Platform | Best Fit | Trade-Off vs Temporal |
|---|---|---|
| **Temporal** | Stateful distributed Sagas, long-running HITL waits, crash replay | Requires Temporal server cluster & deterministic workflow discipline |
| **n8n / Make** | Visual SaaS/CRM webhooks & low-code business workflows | Weak at code-level LIFO Saga compensation and multi-day crash replay |
| **Apache Airflow** | Scheduled batch ETL DAGs | Poor fit for sub-second transactional order Sagas & interactive Signals |
