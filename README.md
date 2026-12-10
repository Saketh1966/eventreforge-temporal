# EventReforge — Fault-Tolerant Distributed Saga Orchestration on Temporal

[![Python 3.12](https://img.shields.io/badge/python-3.12-blue.svg)](https://www.python.org/downloads/release/python-3121/)
[![Temporal](https://img.shields.io/badge/Temporal-Server%201.32.3-6366f1.svg)](https://temporal.io/)
[![Tests](https://img.shields.io/badge/Tests-7%2F7%20Passing-22c55e.svg)](tests/)
[![Coverage](https://img.shields.io/badge/Coverage-91%25-22c55e.svg)](pyproject.toml)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

**EventReforge** (`eventreforge-temporal`) is a production-oriented distributed transaction orchestration platform built on **Temporal** (`temporalio` Python SDK 1.38 + Temporal Server 1.32.3). It executes multi-step order fulfillment Sagas (`reserve_inventory` -> `authorize_payment_sim` -> optional HITL Signal gate -> `allocate_shipment` -> `finalize_settlement`) with deterministic activity retries, workflow-ID & activity-level idempotency, and strict reverse LIFO Saga compensation rollbacks (`cancel_shipment` -> `void_payment_sim` -> `release_inventory`).

> **Simulation Notice:** Payment authorization, voiding, and capture operations (`*_payment_sim`) run strictly against a local ACID SQLite ledger (`EVENTREFORGE_SIMULATE_PAYMENTS=true`) and never invoke external payment processors or charge real cards.

---

## 1. Architecture & Platform Selection

```mermaid
sequenceDiagram
    participant API as FastAPI / CLI
    participant Temporal as Temporal Server (1.32.3)
    participant Worker as Temporal Python Worker
    participant Ledger as ACID SQLite Ledger

    API->>Temporal: start_workflow(OrderFulfillmentSagaWorkflow, REJECT_DUPLICATE)
    Temporal->>Worker: reserve_inventory (RetryPolicy max_attempts=5)
    Worker->>Ledger: Idempotent stock lock
    Temporal->>Worker: authorize_payment_sim
    Worker->>Ledger: Simulated payment hold
    opt amount_usd > $5,000
        Note over Temporal,Worker: Durable pause until approve_high_value_order Signal
    end
    Temporal->>Worker: allocate_shipment -> finalize_settlement
    alt Non-retryable ApplicationError
        Temporal->>Worker: Reverse LIFO Compensation
        Worker->>Ledger: cancel_shipment -> void_payment_sim -> release_inventory
    end
```

See [ARCHITECTURE.md](ARCHITECTURE.md) for platform trade-offs (Temporal vs n8n vs Celery).

---

## 2. Benchmark Results (Measured Against Local Temporal Server 1.32.3)

![Chaos Benchmarks](docs/images/chaos_benchmarks.png)

Measured via `python benchmarks/run_benchmarks.py` ([benchmark_summary.json](benchmarks/results/benchmark_summary.json), 5 trials per fault scenario):

| Scenario | Naive Consistency Rate | EventReforge Temporal Consistency | Temporal Mean Latency (ms) | Retries Recovered | Duplicates Blocked |
|---|---:|---:|---:|---:|---:|
| `clean` | 100.0% | **100.0%** | 281.57 | 0 | 0 |
| `transient_outage` (2 timeouts/order) | 0.0% | **100.0%** | 2081.36 | 10 | 0 |
| `duplicate_flood` (3 duplicate submits/order) | 0.0% | **100.0%** | 114.46 | 0 | 15 |
| `mid_saga_crash_compensate` (`finalize_settlement` fatal error) | 0.0% | **100.0%** | 448.58 | 0 | 0 |

---

## 3. Automated Quality & Tests (Observed Local Run)

- **Ruff (`ruff check .`):** `All checks passed!` (0 errors)
- **Pytest (`pytest -v --cov=src/eventreforge --cov-report=term-missing`):** **7 passed** in `11.20s`, **91% total branch+statement coverage** against real local Temporal Server 1.32.3 (`WorkflowEnvironment.start_local()`), including retry recovery, LIFO reverse compensation, duplicate workflow ID rejection, HITL Temporal Signal/Query flow, API key enforcement, secret redaction, and audit hash-chain tamper detection.

---

## 4. Quick Start

```bash
git clone https://github.com/Saketh1966/eventreforge-temporal.git
cd eventreforge-temporal

uv venv --python 3.12 .venv
.\.venv\Scripts\Activate.ps1
uv pip install -e ".[dev]"

# Run CLI Saga with fault injection on local Temporal Server
eventreforge run-saga --order-id ORD-DEMO-1 --transient-auth-failures 2

# Start FastAPI control plane & Streamlit console
uvicorn eventreforge.api.app:app --host 127.0.0.1 --port 8000
streamlit run frontend/app.py --server.port 8501

# Optional full Docker Compose stack (Temporal + Temporal UI + Postgres + Redis + API + UI)
docker compose up --build
```

---

## 5. Documentation

- [Architecture & Platform Trade-Offs](ARCHITECTURE.md)
- [Security Controls](SECURITY.md)
- [Novelty Audit](NOVELTY_AUDIT.md)
- [Career & Interview Prep](CAREER.md)
- [API Reference](docs/api_reference.md)
- [CI Workflow Reference](docs/ci_workflow.yml)
