"""Deterministic Temporal Saga Workflow with reverse compensation, Signals, and Queries."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import timedelta
from typing import Any

from temporalio import workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import ActivityError

with workflow.unsafe.imports_passed_through():
    from eventreforge.temporal_app.activities import ActivityInput, OrderActivities


@dataclass
class SagaWorkflowInput:
    order_id: str
    customer_id: str
    sku: str
    quantity: int
    amount_usd: float
    hitl_threshold_usd: float = 5000.0
    hitl_auto_approve: bool = True
    transient_failures: dict[str, int] = field(default_factory=dict)
    fatal_fail_at_step: str | None = None


@workflow.defn
class OrderFulfillmentSagaWorkflow:
    """Durable Saga orchestration for order fulfillment with reverse compensation & HITL signals."""

    def __init__(self) -> None:
        self._status: str = "PENDING"
        self._steps_executed: list[str] = []
        self._compensations_executed: list[str] = []
        self._approval_decision: bool | None = None
        self._cancelled: bool = False
        self._cancel_reason: str = ""

    @workflow.signal
    def approve_high_value_order(self, approved: bool) -> None:
        self._approval_decision = approved

    @workflow.signal
    def cancel_order(self, reason: str) -> None:
        self._cancelled = True
        self._cancel_reason = reason

    @workflow.query
    def get_saga_state(self) -> dict[str, Any]:
        return {
            "status": self._status,
            "steps_executed": list(self._steps_executed),
            "compensations_executed": list(self._compensations_executed),
            "approval_decision": self._approval_decision,
            "cancelled": self._cancelled,
        }

    @workflow.run
    async def run(self, inp: SagaWorkflowInput) -> dict[str, Any]:
        act_input = ActivityInput(
            order_id=inp.order_id,
            customer_id=inp.customer_id,
            sku=inp.sku,
            quantity=inp.quantity,
            amount_usd=inp.amount_usd,
            transient_failures=inp.transient_failures,
            fatal_fail_at_step=inp.fatal_fail_at_step,
        )

        retry_policy = RetryPolicy(
            initial_interval=timedelta(milliseconds=25),
            backoff_coefficient=1.5,
            maximum_interval=timedelta(milliseconds=200),
            maximum_attempts=5,
        )
        comp_stack: list[str] = []

        try:
            # Step 1: Reserve Inventory
            await workflow.execute_activity(
                OrderActivities.reserve_inventory,
                act_input,
                start_to_close_timeout=timedelta(seconds=10),
                retry_policy=retry_policy,
            )
            self._steps_executed.append("reserve_inventory")
            self._status = "RESERVED"
            comp_stack.append("release_inventory")

            # Step 2: Authorize Simulated Payment
            await workflow.execute_activity(
                OrderActivities.authorize_payment_sim,
                act_input,
                start_to_close_timeout=timedelta(seconds=10),
                retry_policy=retry_policy,
            )
            self._steps_executed.append("authorize_payment")
            self._status = "AUTHORIZED"
            comp_stack.append("void_payment_sim")

            # Optional HITL Approval Signal Gate for high-value orders
            if inp.amount_usd > inp.hitl_threshold_usd and not inp.hitl_auto_approve:
                self._status = "AWAITING_HITL"
                try:
                    await workflow.wait_condition(
                        lambda: self._approval_decision is not None or self._cancelled,
                        timeout=timedelta(seconds=5),
                    )
                except TimeoutError as exc:
                    raise RuntimeError("HITL approval timeout exceeded") from exc

                if self._cancelled or self._approval_decision is False:
                    raise RuntimeError("High-value order rejected or cancelled by reviewer")

            # Step 3: Allocate Shipment
            await workflow.execute_activity(
                OrderActivities.allocate_shipment,
                act_input,
                start_to_close_timeout=timedelta(seconds=10),
                retry_policy=retry_policy,
            )
            self._steps_executed.append("allocate_shipment")
            comp_stack.append("cancel_shipment")

            # Step 4: Finalize Settlement
            await workflow.execute_activity(
                OrderActivities.finalize_settlement,
                act_input,
                start_to_close_timeout=timedelta(seconds=10),
                retry_policy=retry_policy,
            )
            self._steps_executed.append("finalize_settlement")
            self._status = "COMPLETED"

        except (ActivityError, RuntimeError, Exception) as exc:
            self._status = "COMPENSATING"
            # Execute compensating transactions in strict reverse LIFO order
            comp_map = {
                "cancel_shipment": OrderActivities.cancel_shipment,
                "void_payment_sim": OrderActivities.void_payment_sim,
                "release_inventory": OrderActivities.release_inventory,
            }
            for comp_name in reversed(comp_stack):
                await workflow.execute_activity(
                    comp_map[comp_name],
                    act_input,
                    start_to_close_timeout=timedelta(seconds=10),
                    retry_policy=retry_policy,
                )
                self._compensations_executed.append(comp_name)

            await workflow.execute_activity(
                OrderActivities.mark_order_compensated,
                act_input,
                start_to_close_timeout=timedelta(seconds=10),
                retry_policy=retry_policy,
            )
            self._status = "COMPENSATED"
            return {
                "order_id": inp.order_id,
                "status": self._status,
                "error": str(exc),
                "steps_executed": self._steps_executed,
                "compensations_executed": self._compensations_executed,
            }

        return {
            "order_id": inp.order_id,
            "status": self._status,
            "steps_executed": self._steps_executed,
            "compensations_executed": self._compensations_executed,
        }
