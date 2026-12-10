"""Argo Workflows YAML validator & local DAG execution engine."""

from __future__ import annotations

import time
from pathlib import Path
from typing import Any

import yaml
from pydantic import BaseModel

from computeflux.ml_pipeline import run_reproducible_ml_trials
from computeflux.models import ArgoMlPipelineSummary, PipelineRunRequest
from computeflux.store import ComputeFluxStore


class ArgoManifestValidation(BaseModel):
    """Validation output for Argo argoproj.io/v1alpha1 Workflow & CronWorkflow YAMLs."""

    api_version: str
    dag_tasks: list[str]
    has_with_param_fanout: bool
    has_retry_strategy: bool
    has_cron_workflow: bool
    all_manifests_valid: bool


def validate_argo_manifests(argo_dir: str | Path) -> ArgoManifestValidation:
    """Parse Argo Workflow & CronWorkflow YAML manifests checking DAG topology & limits."""
    base = Path(argo_dir)
    wf: dict[str, Any] = yaml.safe_load(
        (base / "workflows/ml_training_dag.yaml").read_text(encoding="utf-8")
    )
    cron: dict[str, Any] = yaml.safe_load(
        (base / "workflows/cron_retrain_workflow.yaml").read_text(encoding="utf-8")
    )

    templates = wf.get("spec", {}).get("templates", [])
    dag_tasks: list[str] = []
    has_fanout = False
    for tpl in templates:
        if "dag" in tpl:
            for t in tpl["dag"].get("tasks", []):
                dag_tasks.append(str(t.get("name", "")))
                if "withParam" in t:
                    has_fanout = True

    has_retry = any("retryStrategy" in tpl for tpl in templates)
    cron_ok = cron.get("kind") == "CronWorkflow" and bool(cron.get("spec", {}).get("schedule"))
    valid = (
        wf.get("apiVersion") == "argoproj.io/v1alpha1"
        and wf.get("kind") == "Workflow"
        and len(dag_tasks) >= 3
        and has_fanout
        and has_retry
        and cron_ok
    )
    return ArgoManifestValidation(
        api_version=str(wf.get("apiVersion", "")),
        dag_tasks=dag_tasks,
        has_with_param_fanout=has_fanout,
        has_retry_strategy=has_retry,
        has_cron_workflow=cron_ok,
        all_manifests_valid=valid,
    )


def execute_argo_dag_locally(
    store: ComputeFluxStore,
    req: PipelineRunRequest,
    max_pod_retries: int = 3,
    retry_backoff_seconds: float = 0.01,
) -> ArgoMlPipelineSummary:
    """Execute ML DAG locally with pod preemption retries, idempotency & champion gate."""
    cached = store.get_run(req.run_id)
    if cached is not None:
        store.append_audit_event(
            ref_id=req.run_id,
            event_type="ARGO_RUN_DUPLICATE_SKIPPED",
            actor="argo-controller",
            payload={"run_id": req.run_id},
        )
        return cached.model_copy(update={"duplicates_skipped": cached.duplicates_skipped + 1})

    # Simulate transient Kubernetes node preemption retry recovery on fan-out stage
    attempts = 0
    remaining_preemptions = req.inject_pod_preemptions
    while attempts < max_pod_retries:
        attempts += 1
        if remaining_preemptions > 0:
            remaining_preemptions -= 1
            store.append_audit_event(
                ref_id=req.run_id,
                event_type="K8S_POD_PREEMPTED_RETRY",
                actor="argo-executor",
                payload={"attempt": attempts},
            )
            if attempts < max_pod_retries:
                time.sleep(retry_backoff_seconds * attempts)
            continue
        break

    dataset_sha, trials, cpu_used = run_reproducible_ml_trials(
        seed=req.seed,
        n_samples=req.n_samples,
        cpu_budget_millicores=req.cpu_budget_millicores,
    )
    if attempts > 1:
        for t in trials:
            if t.status == "SUCCEEDED":
                t.attempts = attempts

    succeeded = [t for t in trials if t.status == "SUCCEEDED"]
    # Choose Champion strictly by validation F1 (never leaking held-out test set into selection!)
    champion = max(succeeded, key=lambda t: t.val_f1) if succeeded else None
    promoted = bool(champion and champion.heldout_test_f1 >= req.min_promotion_f1)

    store.append_audit_event(
        ref_id=req.run_id,
        event_type="ML_CHAMPION_EVALUATED",
        actor="argo-promoter",
        payload={
            "dataset_sha256": dataset_sha,
            "champion": champion.model_name if champion else None,
            "heldout_test_f1": champion.heldout_test_f1 if champion else 0.0,
            "promoted": promoted,
        },
    )
    summary = ArgoMlPipelineSummary(
        run_id=req.run_id,
        dataset_sha256=dataset_sha,
        champion_model=champion.model_name if champion else None,
        champion_heldout_f1=champion.heldout_test_f1 if champion else 0.0,
        champion_promoted=promoted,
        total_cpu_millicores_used=cpu_used,
        duplicates_skipped=0,
        audit_chain_valid=store.verify_audit_chain(),
        trials=trials,
    )
    store.save_run(summary)
    return summary
