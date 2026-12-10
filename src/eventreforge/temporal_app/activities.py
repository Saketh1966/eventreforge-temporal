"""Temporal Activities backed by ACID SQLite TransactionLedger and fault injection."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from temporalio import activity
from temporalio.exceptions import ApplicationError

from eventreforge.models import TransactionStatus
from eventreforge.storage.ledger import TransactionLedger


@dataclass
class ActivityInput:
    order_id: str
    customer_id: str
    sku: str
    quantity: int
    amount_usd: float
    transient_failures: dict[str, int]
    fatal_fail_at_step: str | None = None


class OrderActivities:
    """Stateful activity container holding ledger reference and transient fault counters."""

    def __init__(self, ledger: TransactionLedger) -> None:
        self.ledger = ledger
        self._remaining_transient: dict[tuple[str, str], int] = {}

    def reset_faults(self, order_id: str, transient_failures: dict[str, int]) -> None:
        for step, cnt in transient_failures.items():
            self._remaining_transient[(order_id, step)] = cnt

    def _maybe_inject_fault(self, order_id: str, step: str, fatal_step: str | None) -> None:
        if fatal_step == step:
            self.ledger.append_audit("temporal-activity", f"FATAL_FAULT:{step}", order_id, "ERROR")
            raise ApplicationError(
                f"Non-retryable downstream error at {step}",
                type="FatalStepError",
                non_retryable=True,
            )
        rem = self._remaining_transient.get((order_id, step), 0)
        if rem > 0:
            self._remaining_transient[(order_id, step)] = rem - 1
            self.ledger.append_audit("temporal-activity", f"TRANSIENT_FAULT:{step}", order_id, "RETRYING", {"remaining": rem - 1})
            raise RuntimeError(f"Transient network timeout at {step} (remaining={rem - 1})")

    @activity.defn
    async def reserve_inventory(self, inp: ActivityInput) -> dict[str, Any]:
        self._maybe_inject_fault(inp.order_id, "reserve_inventory", inp.fatal_fail_at_step)
        res = self.ledger.reserve_inventory(inp.order_id, inp.sku, inp.quantity)
        self.ledger.update_order_status(inp.order_id, TransactionStatus.RESERVED)
        self.ledger.append_audit("temporal-activity", "RESERVE_INVENTORY", inp.order_id, "SUCCESS", res)
        return res

    @activity.defn
    async def release_inventory(self, inp: ActivityInput) -> dict[str, Any]:
        res = self.ledger.release_inventory(inp.order_id)
        self.ledger.append_audit("temporal-activity", "COMPENSATE_RELEASE_INVENTORY", inp.order_id, "COMPENSATED", res)
        return res

    @activity.defn
    async def authorize_payment_sim(self, inp: ActivityInput) -> dict[str, Any]:
        self._maybe_inject_fault(inp.order_id, "authorize_payment", inp.fatal_fail_at_step)
        res = self.ledger.authorize_payment_sim(inp.order_id, inp.amount_usd)
        self.ledger.update_order_status(inp.order_id, TransactionStatus.AUTHORIZED)
        self.ledger.append_audit("temporal-activity", "AUTHORIZE_PAYMENT_SIM", inp.order_id, "SUCCESS", res)
        return res

    @activity.defn
    async def void_payment_sim(self, inp: ActivityInput) -> dict[str, Any]:
        res = self.ledger.void_payment_sim(inp.order_id)
        self.ledger.append_audit("temporal-activity", "COMPENSATE_VOID_PAYMENT_SIM", inp.order_id, "COMPENSATED", res)
        return res

    @activity.defn
    async def allocate_shipment(self, inp: ActivityInput) -> dict[str, Any]:
        self._maybe_inject_fault(inp.order_id, "allocate_shipment", inp.fatal_fail_at_step)
        res = self.ledger.allocate_shipment(inp.order_id)
        self.ledger.append_audit("temporal-activity", "ALLOCATE_SHIPMENT", inp.order_id, "SUCCESS", res)
        return res

    @activity.defn
    async def cancel_shipment(self, inp: ActivityInput) -> dict[str, Any]:
        res = self.ledger.cancel_shipment(inp.order_id)
        self.ledger.append_audit("temporal-activity", "COMPENSATE_CANCEL_SHIPMENT", inp.order_id, "COMPENSATED", res)
        return res

    @activity.defn
    async def finalize_settlement(self, inp: ActivityInput) -> dict[str, Any]:
        self._maybe_inject_fault(inp.order_id, "finalize_settlement", inp.fatal_fail_at_step)
        pay = self.ledger.capture_payment_sim(inp.order_id)
        self.ledger.finalize_order_settlement(inp.order_id)
        self.ledger.update_order_status(inp.order_id, TransactionStatus.COMPLETED)
        self.ledger.append_audit("temporal-activity", "FINALIZE_SETTLEMENT", inp.order_id, "COMPLETED", pay)
        return {"order_id": inp.order_id, "status": "COMPLETED"}

    @activity.defn
    async def mark_order_compensated(self, inp: ActivityInput) -> dict[str, Any]:
        self.ledger.update_order_status(inp.order_id, TransactionStatus.COMPENSATED)
        self.ledger.append_audit("temporal-activity", "MARK_COMPENSATED", inp.order_id, "COMPENSATED")
        return {"order_id": inp.order_id, "status": "COMPENSATED"}
