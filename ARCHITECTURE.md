# EventReforge Architecture

## 1. Distributed Saga & Durable Execution Flow

```mermaid
sequenceDiagram
    participant Client as FastAPI / CLI
    participant Temporal as Temporal Server (1.32.3)
    participant Worker as Temporal Python Worker
    participant Ledger as ACID SQLite Ledger

    Client->>Temporal: start_workflow(OrderFulfillmentSagaWorkflow, id=saga-ORD-1, REJECT_DUPLICATE)
    Temporal->>Worker: Schedule reserve_inventory
    Worker->>Ledger: reserve_inventory (idempotency key: ORD-1:reserve_inventory)
    Temporal->>Worker: Schedule authorize_payment_sim (RetryPolicy max_attempts=5)
    Note over Worker: Transient failure -> Temporal retries deterministically
    Worker->>Ledger: authorize_payment_sim (idempotency key: ORD-1:authorize_payment)
    opt Amount > $5,000
        Note over Temporal,Worker: Durable pause in AWAITING_HITL until approve_high_value_order signal
    end
    Temporal->>Worker: Schedule allocate_shipment
    Worker->>Ledger: allocate_shipment
    alt Fatal Error at finalize_settlement
        Temporal->>Worker: Execute LIFO compensations
        Worker->>Ledger: cancel_shipment -> void_payment_sim -> release_inventory
        Temporal-->>Client: Status = COMPENSATED
    else Success
        Worker->>Ledger: finalize_settlement
        Temporal-->>Client: Status = COMPLETED
    end
```

## 2. Why Temporal Over Alternative Platforms?

| Criterion | **Temporal (Selected)** | **n8n** | **Celery / Redis Queues** |
|---|---|---|---|
| **Durable State & Replay** | **Native event-sourced execution history:** Survives worker crashes mid-saga, replays deterministic workflow code without re-executing completed activities. | Execution logs exist, but lacks deterministic code-replay semantics for multi-day stateful sagas. | Stateless task queues; mid-workflow crashes lose local saga compensation stack unless manually persisted. |
| **Saga Compensation & Signals** | Native `try/except` LIFO compensation stacks, `@workflow.signal` HITL waits, and `@workflow.query` inspection. | Visual branching; awkward for complex nested reverse-compensation stacks. | Requires custom state-machine orchestration on top of chords/chains. |
| **Idempotency & Deduplication** | `WorkflowIDReusePolicy.REJECT_DUPLICATE` + per-activity deterministic idempotency keys in `TransactionLedger`. | Manual DB checks per workflow node. | Task IDs do not enforce business-transaction uniqueness across steps. |
