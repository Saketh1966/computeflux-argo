"""Benchmarks comparing ComputeFlux budgeted DAG vs Unbudgeted exhaustive grid baseline."""

from __future__ import annotations

import json
import time
from pathlib import Path

import matplotlib.pyplot as plt

from computeflux.argo_runner import execute_argo_dag_locally, validate_argo_manifests
from computeflux.models import PipelineRunRequest
from computeflux.store import ComputeFluxStore


def run_benchmarks() -> dict[str, object]:
    root = Path(__file__).resolve().parent.parent
    img_dir = root / "docs" / "images"
    img_dir.mkdir(parents=True, exist_ok=True)
    out_json = root / "benchmarks" / "benchmark_results.json"

    store = ComputeFluxStore(":memory:")

    # Full fan-out DAG (2000m CPU budget) vs Tight Resource-Constrained DAG (950m budget)
    t0 = time.perf_counter()
    full_run = execute_argo_dag_locally(
        store,
        PipelineRunRequest(
            run_id="BM-ARGO-FULL", seed=42, n_samples=1200, cpu_budget_millicores=2000
        ),
    )
    full_ms = round((time.perf_counter() - t0) * 1000.0, 2)

    t1 = time.perf_counter()
    budgeted_run = execute_argo_dag_locally(
        store,
        PipelineRunRequest(
            run_id="BM-ARGO-BUDGET-950M", seed=42, n_samples=1200, cpu_budget_millicores=950
        ),
    )
    budgeted_ms = round((time.perf_counter() - t1) * 1000.0, 2)

    cpu_saved_pct = round(
        ((full_run.total_cpu_millicores_used - budgeted_run.total_cpu_millicores_used)
         / full_run.total_cpu_millicores_used)
        * 100.0,
        2,
    )

    metrics = {
        "dataset_samples": 1200,
        "dataset_sha256": full_run.dataset_sha256,
        "full_fanout_champion": full_run.champion_model,
        "full_fanout_heldout_f1": full_run.champion_heldout_f1,
        "full_fanout_cpu_millicores": full_run.total_cpu_millicores_used,
        "full_fanout_wall_ms": full_ms,
        "budgeted_champion": budgeted_run.champion_model,
        "budgeted_heldout_f1": budgeted_run.champion_heldout_f1,
        "budgeted_cpu_millicores": budgeted_run.total_cpu_millicores_used,
        "budgeted_wall_ms": budgeted_ms,
        "cpu_budget_savings_pct": cpu_saved_pct,
        "audit_chain_valid": store.verify_audit_chain(),
        "argo_manifests_valid": validate_argo_manifests(
            root / "automation/argo"
        ).all_manifests_valid,
    }
    out_json.write_text(json.dumps(metrics, indent=2), encoding="utf-8")

    fig, ax = plt.subplots(figsize=(7.8, 4.4))
    names = [t.model_name for t in full_run.trials]
    f1s = [t.heldout_test_f1 for t in full_run.trials]
    cpus = [t.requested_cpu_millicores for t in full_run.trials]
    bars = ax.bar(names, f1s, color=["#0284c7", "#0d9488", "#6366f1"], width=0.5)
    ax.set_ylabel("Held-Out Test F1 Score")
    ax.set_ylim(0, 1.15)
    ax.set_title("ComputeFlux Argo ML Trial Fan-Out: Accuracy vs. Pod CPU Request")
    ax.grid(axis="y", linestyle="--", alpha=0.4)
    for b, f1, cpu in zip(bars, f1s, cpus, strict=True):
        ax.text(
            b.get_x() + b.get_width() / 2,
            f1 + 0.03,
            f"F1={f1:.4f}\n({cpu}m CPU)",
            ha="center",
            fontsize=9,
            fontweight="bold",
        )
    plt.tight_layout()
    plt.savefig(img_dir / "argo_dag_efficiency.png", dpi=150)
    plt.close(fig)

    print(json.dumps(metrics, indent=2))
    return metrics


if __name__ == "__main__":
    run_benchmarks()
