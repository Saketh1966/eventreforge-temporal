"""Reproducible benchmarks comparing Naive non-transactional pipeline vs EventReforge Temporal Saga."""

from __future__ import annotations

import asyncio
import csv
import json
from pathlib import Path
from typing import Any

from temporalio.testing import WorkflowEnvironment

from eventreforge.models import FaultInjectionConfig, OrderRequest
from eventreforge.storage.ledger import TransactionLedger
from eventreforge.temporal_app.runner import (
    execute_saga_with_temporal_env,
    run_naive_baseline_pipeline,
)


async def run_suite() -> dict[str, Any]:
    scenarios = [
        ("clean", FaultInjectionConfig()),
        ("transient_outage", FaultInjectionConfig(transient_failures_per_step={"authorize_payment": 2})),
        ("duplicate_flood", FaultInjectionConfig(duplicate_submit_count=3)),
        ("mid_saga_crash_compensate", FaultInjectionConfig(fatal_fail_at_step="finalize_settlement")),
    ]

    summary_rows: list[dict[str, Any]] = []
    async with await WorkflowEnvironment.start_local() as env:
        for name, faults in scenarios:
            naive_consistent = 0
            temp_consistent = 0
            temp_latencies: list[float] = []
            temp_retries = 0
            temp_dedup = 0
            n_trials = 5

            for idx in range(1, n_trials + 1):
                req = OrderRequest(
                    order_id=f"BM-{name}-{idx}",
                    customer_id="CUST-BM",
                    sku="GPU-NODE-A100",
                    quantity=2,
                    amount_usd=1400.0,
                    faults=faults,
                )
                naive_ledger = TransactionLedger(":memory:")
                n_res = run_naive_baseline_pipeline(naive_ledger, req)
                if n_res["consistent"]:
                    naive_consistent += 1

                temp_ledger = TransactionLedger(":memory:")
                t_out = await execute_saga_with_temporal_env(env, temp_ledger, req)
                t_cons = temp_ledger.check_consistency()
                if t_cons.consistent:
                    temp_consistent += 1
                temp_latencies.append(t_out.elapsed_ms)
                temp_retries += t_out.retries_total
                temp_dedup += t_out.dedup_hits

            summary_rows.append(
                {
                    "scenario": name,
                    "trials": n_trials,
                    "naive_consistency_rate": round(naive_consistent / n_trials, 4),
                    "temporal_consistency_rate": round(temp_consistent / n_trials, 4),
                    "temporal_mean_ms": round(sum(temp_latencies) / n_trials, 2),
                    "temporal_retries_recovered": temp_retries,
                    "temporal_duplicates_blocked": temp_dedup,
                }
            )

    return {"scenarios": summary_rows}


def main() -> None:
    out_dir = Path("benchmarks/results")
    out_dir.mkdir(parents=True, exist_ok=True)
    res = asyncio.run(run_suite())

    with (out_dir / "chaos_benchmark.csv").open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=list(res["scenarios"][0].keys()))
        writer.writeheader()
        writer.writerows(res["scenarios"])

    (out_dir / "benchmark_summary.json").write_text(json.dumps(res, indent=2), encoding="utf-8")
    print(json.dumps(res, indent=2))


if __name__ == "__main__":
    main()
