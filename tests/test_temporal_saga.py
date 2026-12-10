"""Real Temporal Server integration tests for Saga retries, compensation, dedup, and HITL signals."""

import asyncio
from pathlib import Path

from temporalio.worker import Worker

from eventreforge.models import FaultInjectionConfig, OrderRequest, TransactionStatus
from eventreforge.storage.ledger import TransactionLedger
from eventreforge.temporal_app.activities import OrderActivities
from eventreforge.temporal_app.runner import execute_saga_with_temporal_env
from eventreforge.temporal_app.workflows import OrderFulfillmentSagaWorkflow, SagaWorkflowInput


async def test_temporal_saga_recovers_from_transient_failures_and_blocks_duplicates(temporal_env, tmp_path: Path) -> None:
    ledger = TransactionLedger(tmp_path / "retry.db")
    req = OrderRequest(
        order_id="ORD-RETRY-1",
        customer_id="CUST-1",
        sku="GPU-NODE-A100",
        quantity=4,
        amount_usd=1500.0,
        faults=FaultInjectionConfig(
            transient_failures_per_step={"authorize_payment": 2, "allocate_shipment": 1},
            duplicate_submit_count=3,
        ),
    )
    outcome = await execute_saga_with_temporal_env(temporal_env, ledger, req)
    assert outcome.status == TransactionStatus.COMPLETED
    assert outcome.retries_total == 3
    assert outcome.dedup_hits == 3
    assert outcome.compensations_executed == []
    assert ledger.check_consistency().consistent is True


async def test_temporal_saga_executes_reverse_lifo_compensation_on_fatal_step(temporal_env, tmp_path: Path) -> None:
    ledger = TransactionLedger(tmp_path / "comp.db")
    req = OrderRequest(
        order_id="ORD-COMP-1",
        customer_id="CUST-2",
        sku="EDGE-SENSOR-KIT",
        quantity=10,
        amount_usd=2200.0,
        faults=FaultInjectionConfig(fatal_fail_at_step="finalize_settlement"),
    )
    outcome = await execute_saga_with_temporal_env(temporal_env, ledger, req)
    assert outcome.status == TransactionStatus.COMPENSATED
    assert outcome.compensations_executed == ["cancel_shipment", "void_payment_sim", "release_inventory"]
    cons = ledger.check_consistency()
    assert cons.consistent is True
    edge_bal = next(b for b in cons.sku_balances if b["sku"] == "EDGE-SENSOR-KIT")
    assert edge_bal["available_stock"] == 2500
    assert edge_bal["reserved_stock"] == 0


async def test_temporal_signal_and_query_hitl_approval_flow(temporal_env, tmp_path: Path) -> None:
    ledger = TransactionLedger(tmp_path / "hitl.db")
    activities = OrderActivities(ledger)
    wf_id = "saga-ORD-HITL-1"
    ledger.upsert_order("ORD-HITL-1", wf_id, "CUST-3", "CLOUD-LIC-PRO", 2, 12000.0, TransactionStatus.PENDING)

    async with Worker(
        temporal_env.client,
        task_queue="hitl-queue",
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
        handle = await temporal_env.client.start_workflow(
            OrderFulfillmentSagaWorkflow.run,
            SagaWorkflowInput(
                order_id="ORD-HITL-1",
                customer_id="CUST-3",
                sku="CLOUD-LIC-PRO",
                quantity=2,
                amount_usd=12000.0,
                hitl_threshold_usd=5000.0,
                hitl_auto_approve=False,
            ),
            id=wf_id,
            task_queue="hitl-queue",
        )
        # Wait briefly until workflow reaches AWAITING_HITL
        for _ in range(30):
            state = await handle.query(OrderFulfillmentSagaWorkflow.get_saga_state)
            if state["status"] == "AWAITING_HITL":
                break
            await asyncio.sleep(0.05)
        assert state["status"] == "AWAITING_HITL"

        # Send Temporal Signal approving the high-value order
        await handle.signal(OrderFulfillmentSagaWorkflow.approve_high_value_order, True)
        res = await handle.result()
        assert res["status"] == "COMPLETED"
        assert ledger.check_consistency().consistent is True
