"""Pydantic v2 contracts for Argo ML trials, artifact hashes, resource budgets & promotion."""

from datetime import UTC, datetime
from typing import Literal

from pydantic import BaseModel, Field


def utc_now_iso() -> str:
    """Return UTC ISO-8601 timestamp."""
    return datetime.now(tz=UTC).isoformat()


class PipelineRunRequest(BaseModel):
    """Input configuration for an Argo ML training DAG run."""

    run_id: str = Field(..., min_length=3)
    seed: int = 42
    n_samples: int = Field(default=600, ge=120, le=5000)
    cpu_budget_millicores: int = Field(default=2000, ge=250)
    min_promotion_f1: float = Field(default=0.80, ge=0.0, le=1.0)
    inject_pod_preemptions: int = Field(default=0, ge=0, le=5)


class CandidateTrialMetrics(BaseModel):
    """Measured validation & held-out test metrics + Kubernetes resource consumption."""

    model_name: Literal["logistic_l2", "random_forest", "hist_gbdt"]
    val_f1: float
    heldout_test_f1: float
    heldout_accuracy: float
    train_wall_ms: float
    requested_cpu_millicores: int
    requested_memory_mb: int
    artifact_sha256: str
    attempts: int
    status: Literal["SUCCEEDED", "SKIPPED_OVER_BUDGET", "FAILED_OOM_PREEMPTION"]


class ArgoMlPipelineSummary(BaseModel):
    """Complete Argo Workflows ML DAG execution report."""

    run_id: str
    dataset_sha256: str
    champion_model: str | None
    champion_heldout_f1: float
    champion_promoted: bool
    total_cpu_millicores_used: int
    duplicates_skipped: int
    audit_chain_valid: bool
    trials: list[CandidateTrialMetrics]
