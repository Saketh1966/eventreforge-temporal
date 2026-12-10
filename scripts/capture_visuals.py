"""Generate PNG benchmark charts from measured EventReforge chaos benchmark results."""

from __future__ import annotations

import json
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np


def main() -> None:
    out_dir = Path("docs/images")
    out_dir.mkdir(parents=True, exist_ok=True)
    summary = json.loads(Path("benchmarks/results/benchmark_summary.json").read_text(encoding="utf-8"))
    rows = summary["scenarios"]

    labels = [r["scenario"] for r in rows]
    naive_rates = [r["naive_consistency_rate"] * 100 for r in rows]
    temp_rates = [r["temporal_consistency_rate"] * 100 for r in rows]
    latencies = [r["temporal_mean_ms"] for r in rows]

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(13, 5))
    x = np.arange(len(labels))
    width = 0.35
    ax1.bar(x - width / 2, naive_rates, width, label="Naive Pipeline", color="#94a3b8")
    ax1.bar(x + width / 2, temp_rates, width, label="EventReforge (Temporal Saga)", color="#2563eb")
    ax1.set_xticks(x)
    ax1.set_xticklabels(labels, rotation=15)
    ax1.set_ylim(0, 115)
    ax1.set_ylabel("Ledger Consistency Rate (%)")
    ax1.set_title("Consistency Under Faults: Naive vs Temporal Saga")
    ax1.legend()

    ax2.bar(labels, latencies, color="#0ea5e9")
    ax2.set_title("Local Temporal Server Saga Mean Latency (ms)")
    ax2.set_ylabel("Wall Time (ms)")
    ax2.tick_params(axis="x", rotation=15)

    plt.tight_layout()
    plt.savefig(out_dir / "chaos_benchmarks.png", dpi=150)
    plt.close(fig)
    print("Saved charts to", out_dir)


if __name__ == "__main__":
    main()
