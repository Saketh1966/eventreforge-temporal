"""FastAPI REST API for EventReforge distributed Saga orchestration and chaos verification."""

from __future__ import annotations

import hmac
from typing import Any

from fastapi import Depends, FastAPI, Header, HTTPException, status
from temporalio.testing import WorkflowEnvironment

from eventreforge import __version__
from eventreforge.config import Settings, get_settings
from eventreforge.models import (
    ApprovalSignalRequest,
    ConsistencyCheck,
    OrderRequest,
    SagaOutcome,
)
from eventreforge.storage.ledger import TransactionLedger
from eventreforge.temporal_app.runner import (
    execute_saga_with_temporal_env,
    run_naive_baseline_pipeline,
)


def create_app(settings: Settings | None = None) -> FastAPI:
    cfg = settings or get_settings()
    ledger = TransactionLedger(cfg.db_path)

    app = FastAPI(
        title="EventReforge API",
        version=__version__,
        description="Fault-Tolerant Distributed Saga Orchestration & Crash Recovery on Temporal.",
    )
    app.state.ledger = ledger
    app.state.settings = cfg

    def verify_api_key(x_api_key: str | None = Header(default=None)) -> str:
        if not cfg.require_api_key:
            return "local-dev"
        if not x_api_key or not hmac.compare_digest(x_api_key, cfg.api_key):
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="Invalid or missing X-API-Key header.",
            )
        return "authenticated-client"

    @app.get("/health")
    def health() -> dict[str, Any]:
        return {
            "status": "ok",
            "version": __version__,
            "simulate_payments": cfg.simulate_payments,
            "orders_count": len(ledger.list_orders()),
        }

    @app.post("/transactions/execute", response_model=SagaOutcome)
    async def execute_transaction(
        req: OrderRequest,
        actor: str = Depends(verify_api_key),
    ) -> SagaOutcome:
        """Execute an order fulfillment Saga on a local Temporal WorkflowEnvironment."""
        ledger.append_audit(actor, "START_SAGA", req.order_id, "STARTED", {"sku": req.sku, "qty": req.quantity})
        async with await WorkflowEnvironment.start_local() as env:
            outcome = await execute_saga_with_temporal_env(
                env,
                ledger,
                req,
                hitl_threshold_usd=cfg.hitl_threshold_usd,
            )
        return outcome

    @app.post("/chaos/compare")
    async def compare_naive_vs_temporal(
        req: OrderRequest,
        actor: str = Depends(verify_api_key),
    ) -> dict[str, Any]:
        """Compare Naive non-transactional pipeline vs EventReforge Temporal Saga under identical faults."""
        naive_ledger = TransactionLedger(":memory:")
        naive_order = req.model_copy(update={"order_id": f"{req.order_id}-NAIVE"})
        naive_res = run_naive_baseline_pipeline(naive_ledger, naive_order)

        temporal_ledger = TransactionLedger(":memory:")
        temporal_order = req.model_copy(update={"order_id": f"{req.order_id}-TEMPORAL"})
        async with await WorkflowEnvironment.start_local() as env:
            temporal_res = await execute_saga_with_temporal_env(
                env,
                temporal_ledger,
                temporal_order,
                hitl_threshold_usd=cfg.hitl_threshold_usd,
            )
        temporal_cons = temporal_ledger.check_consistency()
        ledger.append_audit(actor, "CHAOS_COMPARE", req.order_id, "COMPLETED")
        return {
            "naive_baseline": naive_res,
            "eventreforge_temporal": {
                "outcome": temporal_res.model_dump(),
                "consistent": temporal_cons.consistent,
                "anomalies": temporal_cons.anomalies,
            },
        }

    @app.post("/transactions/{order_id}/signal/approve")
    def record_external_approval_audit(
        order_id: str,
        req: ApprovalSignalRequest,
        actor: str = Depends(verify_api_key),
    ) -> dict[str, Any]:
        order = ledger.get_order(order_id)
        if not order:
            raise HTTPException(status_code=404, detail=f"Order '{order_id}' not found.")
        ledger.append_audit(
            f"{actor}:{req.reviewer}",
            "HITL_APPROVAL_SIGNAL",
            order_id,
            "APPROVED" if req.approved else "REJECTED",
            {"reason": req.reason},
        )
        return {"order_id": order_id, "approved": req.approved, "reviewer": req.reviewer}

    @app.get("/orders")
    def list_orders(limit: int = 100) -> list[dict[str, Any]]:
        return ledger.list_orders(limit=limit)

    @app.get("/orders/{order_id}")
    def get_order(order_id: str) -> dict[str, Any]:
        order = ledger.get_order(order_id)
        if not order:
            raise HTTPException(status_code=404, detail=f"Order '{order_id}' not found.")
        return order

    @app.get("/ledger/consistency", response_model=ConsistencyCheck)
    def check_consistency() -> ConsistencyCheck:
        return ledger.check_consistency()

    @app.get("/audit/events")
    def get_audit_events(limit: int = 100) -> list[dict[str, Any]]:
        return [e.model_dump() for e in ledger.list_audit_events(limit=limit)]

    @app.get("/audit/verify")
    def verify_audit() -> dict[str, Any]:
        return ledger.verify_audit_chain()

    return app


app = create_app()
