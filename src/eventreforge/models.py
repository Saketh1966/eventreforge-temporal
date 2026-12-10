"""Pydantic v2 models for distributed Saga orchestration, fault injection, and ledger consistency."""

from __future__ import annotations

from enum import Enum
from typing import Any

from pydantic import BaseModel, ConfigDict, Field


class TransactionStatus(str, Enum):
    PENDING = "PENDING"
    RESERVED = "RESERVED"
    AUTHORIZED = "AUTHORIZED"
    AWAITING_HITL = "AWAITING_HITL"
    COMPLETED = "COMPLETED"
    COMPENSATING = "COMPENSATING"
    COMPENSATED = "COMPENSATED"
    FAILED = "FAILED"


class FaultInjectionConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")

    transient_failures_per_step: dict[str, int] = Field(default_factory=dict)
    fatal_fail_at_step: str | None = None
    duplicate_submit_count: int = Field(default=0, ge=0, le=10)
    simulate_worker_crash_after_step: str | None = None
    hitl_auto_approve: bool = True


class OrderRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    order_id: str = Field(..., min_length=2, max_length=64)
    customer_id: str = Field(..., min_length=2, max_length=64)
    sku: str = Field(default="GPU-NODE-A100", min_length=2, max_length=64)
    quantity: int = Field(default=1, ge=1, le=500)
    amount_usd: float = Field(..., gt=0.0, le=500_000.0)
    faults: FaultInjectionConfig = Field(default_factory=FaultInjectionConfig)
    is_synthetic: bool = True


class SagaStepTrace(BaseModel):
    step: str
    phase: str  # FORWARD | COMPENSATE | SIGNAL | REPLAY
    attempt: int
    status: str  # SUCCESS | RETRIED | DEDUP_HIT | COMPENSATED | FAILED
    detail: str


class SagaOutcome(BaseModel):
    order_id: str
    workflow_id: str
    status: TransactionStatus
    steps_executed: list[str]
    compensations_executed: list[str]
    retries_total: int
    dedup_hits: int
    crash_replayed: bool
    elapsed_ms: float
    traces: list[SagaStepTrace] = Field(default_factory=list)


class ApprovalSignalRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    reviewer: str = Field(..., min_length=2, max_length=64)
    approved: bool
    reason: str = Field(default="", max_length=300)


class ConsistencyCheck(BaseModel):
    consistent: bool
    inventory_invariant_ok: bool
    payment_invariant_ok: bool
    shipment_invariant_ok: bool
    audit_chain_ok: bool
    sku_balances: list[dict[str, Any]]
    anomalies: list[str]


class AuditEventRecord(BaseModel):
    seq: int
    timestamp: str
    actor: str
    action: str
    resource_id: str
    status: str
    details_json: str
    prev_hash: str
    record_hash: str
