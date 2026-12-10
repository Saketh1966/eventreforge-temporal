"""Execution harness running Temporal workflows on WorkflowEnvironment + naive baseline comparison."""

from __future__ import annotations

import time
from typing import Any

from temporalio.client import WorkflowExecutionStatus
from temporalio.common import WorkflowIDReusePolicy
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

from eventreforge.models import (
    OrderRequest,
    SagaOutcome,
    TransactionStatus,
)
from eventreforge.storage.ledger import TransactionLedger
from eventreforge.temporal_app.activities import OrderActivities
from eventreforge.temporal_app.workflows import OrderFulfillmentSagaWorkflow, SagaWorkflowInput


async def execute_saga_with_temporal_env(
    env: WorkflowEnvironment,
    ledger: TransactionLedger,
    order: OrderRequest,
    hitl_threshold_usd: float = 5000.0,
) -> SagaOutcome:
    """Execute OrderFulfillmentSagaWorkflow on a live/local Temporal server and Worker."""
    t0 = time.perf_counter()
    wf_id = f"saga-{order.order_id}"
    task_queue = "eventreforge-saga-queue"

    ledger.upsert_order(
        order_id=order.order_id,
        workflow_id=wf_id,
        customer_id=order.customer_id,
        sku=order.sku,
        quantity=order.quantity,
        amount_usd=order.amount_usd,
        status=TransactionStatus.PENDING,
    )

    activities = OrderActivities(ledger)
    activities.reset_faults(order.order_id, order.faults.transient_failures_per_step)

    wf_input = SagaWorkflowInput(
        order_id=order.order_id,
        customer_id=order.customer_id,
        sku=order.sku,
        quantity=order.quantity,
        amount_usd=order.amount_usd,
        hitl_threshold_usd=hitl_threshold_usd,
        hitl_auto_approve=order.faults.hitl_auto_approve,
        transient_failures=order.faults.transient_failures_per_step,
        fatal_fail_at_step=order.faults.fatal_fail_at_step,
    )

    async with Worker(
        env.client,
        task_queue=task_queue,
        workflows=[OrderFulfillmentSagaWorkflow],
        activities=[
            activities.reserve_inventory,
            activities.release_inventory,
            activities.authorize_payment_sim,
            activities.void_payment_sim,
            activities.allocate_shipment,
            activities.cancel_shipment,
            activities.finalize_settlement,
            activities.mark_order_compensated,
        ],
    ):
        handle = await env.client.start_workflow(
            OrderFulfillmentSagaWorkflow.run,
            wf_input,
            id=wf_id,
            task_queue=task_queue,
            id_reuse_policy=WorkflowIDReusePolicy.ALLOW_DUPLICATE_FAILED_ONLY,
        )

        # Duplicate submission test against Temporal's Workflow ID uniqueness
        dedup_hits = 0
        for _ in range(order.faults.duplicate_submit_count):
            try:
                await env.client.start_workflow(
                    OrderFulfillmentSagaWorkflow.run,
                    wf_input,
                    id=wf_id,
                    task_queue=task_queue,
                    id_reuse_policy=WorkflowIDReusePolicy.REJECT_DUPLICATE,
                )
            except Exception:
                dedup_hits += 1

        result = await handle.result()
        desc = await handle.describe()
        assert desc.status in {
            WorkflowExecutionStatus.COMPLETED,
            WorkflowExecutionStatus.FAILED,
        }

    # Count retries recorded in audit log for this order
    audits = ledger.list_audit_events(limit=200)
    retries_total = sum(
        1 for a in audits if a.resource_id == order.order_id and a.action.startswith("TRANSIENT_FAULT:")
    )

    elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 2)
    return SagaOutcome(
        order_id=order.order_id,
        workflow_id=wf_id,
        status=TransactionStatus(result["status"]),
        steps_executed=result["steps_executed"],
        compensations_executed=result["compensations_executed"],
        retries_total=retries_total,
        dedup_hits=dedup_hits,
        crash_replayed=False,
        elapsed_ms=elapsed_ms,
    )


def run_naive_baseline_pipeline(
    ledger: TransactionLedger,
    order: OrderRequest,
) -> dict[str, Any]:
    """Naive non-transactional pipeline (no idempotency, no compensation) for benchmarking."""
    wf_id = f"naive-{order.order_id}"
    ledger.upsert_order(
        order_id=order.order_id,
        workflow_id=wf_id,
        customer_id=order.customer_id,
        sku=order.sku,
        quantity=order.quantity,
        amount_usd=order.amount_usd,
        status=TransactionStatus.PENDING,
    )
    executions = 1 + order.faults.duplicate_submit_count
    failed = False
    for _ in range(executions):
        try:
            # Naive reserve WITHOUT idempotency leaks stock on duplicate deliveries!
            ledger.reserve_inventory(order.order_id, order.sku, order.quantity, use_idempotency=False)
            if order.faults.fatal_fail_at_step == "reserve_inventory" or order.faults.transient_failures_per_step.get("reserve_inventory", 0) > 0:
                raise RuntimeError("Reserve failure without retry")
            ledger.authorize_payment_sim(order.order_id, order.amount_usd, use_idempotency=False)
            if order.faults.fatal_fail_at_step == "authorize_payment" or order.faults.transient_failures_per_step.get("authorize_payment", 0) > 0:
                raise RuntimeError("Payment auth failure without retry")
            ledger.allocate_shipment(order.order_id, use_idempotency=False)
            if order.faults.fatal_fail_at_step in {"allocate_shipment", "finalize_settlement"} or order.faults.transient_failures_per_step.get("allocate_shipment", 0) > 0:
                raise RuntimeError("Downstream failure without retry")
            ledger.capture_payment_sim(order.order_id)
            ledger.finalize_order_settlement(order.order_id)
            ledger.update_order_status(order.order_id, TransactionStatus.COMPLETED)
        except Exception:
            failed = True
            ledger.update_order_status(order.order_id, TransactionStatus.FAILED)
    consistency = ledger.check_consistency()
    return {
        "order_id": order.order_id,
        "failed": failed,
        "consistent": consistency.consistent,
        "anomalies": consistency.anomalies,
    }
