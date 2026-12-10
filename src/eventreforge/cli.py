"""Typer CLI for EventReforge Temporal Saga orchestration."""

from __future__ import annotations

import asyncio
from pathlib import Path

import typer
from rich.console import Console
from temporalio.testing import WorkflowEnvironment

from eventreforge.models import FaultInjectionConfig, OrderRequest
from eventreforge.storage.ledger import TransactionLedger
from eventreforge.temporal_app.runner import execute_saga_with_temporal_env

app = typer.Typer(help="EventReforge — Durable Temporal Saga CLI")
console = Console()


@app.command()
def run_saga(
    order_id: str = "ORD-CLI-001",
    sku: str = "GPU-NODE-A100",
    quantity: int = 2,
    amount_usd: float = 1200.0,
    transient_auth_failures: int = 2,
    fatal_step: str | None = None,
    db_path: Path = Path("data/runtime/eventreforge.db"),
) -> None:
    """Execute a real Temporal Saga workflow with optional fault injection."""
    ledger = TransactionLedger(db_path)
    req = OrderRequest(
        order_id=order_id,
        customer_id="CUST-CLI",
        sku=sku,
        quantity=quantity,
        amount_usd=amount_usd,
        faults=FaultInjectionConfig(
            transient_failures_per_step={"authorize_payment": transient_auth_failures} if transient_auth_failures else {},
            fatal_fail_at_step=fatal_step,
        ),
    )

    async def _run() -> None:
        async with await WorkflowEnvironment.start_local() as env:
            out = await execute_saga_with_temporal_env(env, ledger, req)
            console.print_json(out.model_dump_json(indent=2))
            cons = ledger.check_consistency()
            console.print(f"Ledger consistent: [bold]{cons.consistent}[/bold]")

    asyncio.run(_run())


@app.command()
def verify_audit(db_path: Path = Path("data/runtime/eventreforge.db")) -> None:
    """Verify SHA-256 hash chain integrity of the saga audit ledger."""
    ledger = TransactionLedger(db_path)
    res = ledger.verify_audit_chain()
    console.print(res)
    if not res["valid"]:
        raise typer.Exit(code=1)
