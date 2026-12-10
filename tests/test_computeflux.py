"""Tests for ComputeFlux Argo YAML manifests, ML splits, budget enforcement & API."""

from __future__ import annotations

import sqlite3
from pathlib import Path

import pytest
from fastapi.testclient import TestClient
from typer.testing import CliRunner

from computeflux.api import create_app
from computeflux.argo_runner import execute_argo_dag_locally, validate_argo_manifests
from computeflux.cli import app as cli_app
from computeflux.config import Settings
from computeflux.models import PipelineRunRequest
from computeflux.store import ComputeFluxStore


def test_argo_manifests_valid() -> None:
    root = Path(__file__).resolve().parent.parent
    rep = validate_argo_manifests(root / "automation/argo")
    assert rep.all_manifests_valid is True
    assert rep.api_version == "argoproj.io/v1alpha1"
    assert rep.has_with_param_fanout is True
    assert rep.has_retry_strategy is True
    assert rep.has_cron_workflow is True


def test_ml_dag_reproducibility_budget_preemption_and_idempotency() -> None:
    store = ComputeFluxStore(":memory:")
    res1 = execute_argo_dag_locally(
        store,
        PipelineRunRequest(
            run_id="TEST-ARGO-1",
            seed=42,
            n_samples=500,
            cpu_budget_millicores=2000,
            inject_pod_preemptions=2,
        ),
        max_pod_retries=3,
        retry_backoff_seconds=0.001,
    )
    assert res1.champion_promoted is True
    assert res1.champion_heldout_f1 >= 0.85
    assert all(t.status == "SUCCEEDED" and t.attempts == 3 for t in res1.trials)

    # Tight CPU budget (950m) cleanly skips heavy hist_gbdt while running logistic + RF
    tight = execute_argo_dag_locally(
        store,
        PipelineRunRequest(
            run_id="TEST-ARGO-TIGHT", seed=42, n_samples=500, cpu_budget_millicores=950
        ),
    )
    assert any(t.status == "SKIPPED_OVER_BUDGET" for t in tight.trials)
    assert tight.total_cpu_millicores_used <= 950

    # Duplicate run_id skips cleanly & preserves exact deterministic dataset SHA
    replay = execute_argo_dag_locally(store, PipelineRunRequest(run_id="TEST-ARGO-1"))
    assert replay.duplicates_skipped == 1
    assert replay.dataset_sha256 == res1.dataset_sha256
    assert replay.audit_chain_valid is True


def test_api_security_cli_and_tamper_detection(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    db_file = tmp_path / "cf_api.db"
    cfg = Settings(db_path=str(db_file), api_key="cfx-secret-key")
    client = TestClient(create_app(cfg))

    assert client.get("/health").status_code == 200
    assert client.get("/argo/validate").json()["all_manifests_valid"] is True
    assert client.post("/argo/run-dag", json={"run_id": "UNAUTH"}).status_code == 401

    resp = client.post(
        "/argo/run-dag",
        json={"run_id": "API-ML-01", "seed": 42, "n_samples": 400},
        headers={"X-API-Key": "cfx-secret-key"},
    )
    assert resp.status_code == 200
    assert resp.json()["champion_promoted"] is True
    assert client.get("/experiments").json()["count"] == 1
    assert client.get("/audit").json()["chain_valid"] is True

    monkeypatch.setenv("COMPUTEFLUX_DB_PATH", str(tmp_path / "cli_cfx.db"))
    runner = CliRunner()
    assert runner.invoke(cli_app, ["validate-argo"]).exit_code == 0
    assert runner.invoke(cli_app, ["run-dag", "--run-id", "CLI-1"]).exit_code == 0

    with sqlite3.connect(db_file) as conn:
        conn.execute("UPDATE audit_events SET actor = 'tamper' WHERE seq = 1")
        conn.commit()
    assert ComputeFluxStore(str(db_file)).verify_audit_chain() is False
