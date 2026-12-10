"""FastAPI gateway for ComputeFlux containerized ML DAGs & Argo Workflows manifests."""

from __future__ import annotations

import hmac
from pathlib import Path
from typing import Any

from fastapi import Depends, FastAPI, Header, HTTPException, status

from computeflux.argo_runner import (
    ArgoManifestValidation,
    execute_argo_dag_locally,
    validate_argo_manifests,
)
from computeflux.config import Settings, get_settings
from computeflux.models import ArgoMlPipelineSummary, PipelineRunRequest
from computeflux.store import ComputeFluxStore


def create_app(settings: Settings | None = None) -> FastAPI:
    cfg = settings or get_settings()
    store = ComputeFluxStore(cfg.db_path)

    app = FastAPI(
        title="ComputeFlux — ML DAG Pipelines & Argo Workflows API",
        version="0.1.0",
        description="Reproducible ML trial fan-out, resource budgeting & Argo manifest API.",
    )
    app.state.settings = cfg
    app.state.store = store

    def verify_api_key(x_api_key: str | None = Header(default=None)) -> None:
        if x_api_key is None or not hmac.compare_digest(x_api_key, cfg.api_key):
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="Invalid or missing X-API-Key header",
            )

    @app.get("/health")
    def health() -> dict[str, Any]:
        return {
            "status": "ok",
            "version": "0.1.0",
            "experiment_runs": len(store.list_runs()),
            "audit_chain_valid": store.verify_audit_chain(),
        }

    @app.post(
        "/argo/run-dag",
        response_model=ArgoMlPipelineSummary,
        dependencies=[Depends(verify_api_key)],
    )
    def trigger_ml_dag(req: PipelineRunRequest) -> ArgoMlPipelineSummary:
        return execute_argo_dag_locally(
            store=store,
            req=req,
            max_pod_retries=cfg.max_pod_retries,
            retry_backoff_seconds=cfg.retry_backoff_seconds,
        )

    @app.get("/argo/validate", response_model=ArgoManifestValidation)
    def validate_argo() -> ArgoManifestValidation:
        argo_dir = Path(__file__).resolve().parents[2] / "automation/argo"
        return validate_argo_manifests(argo_dir)

    @app.get("/experiments")
    def get_experiments() -> dict[str, Any]:
        runs = store.list_runs()
        return {"count": len(runs), "runs": runs}

    @app.get("/audit")
    def get_audit(limit: int = 50) -> dict[str, Any]:
        return {
            "chain_valid": store.verify_audit_chain(),
            "events": store.list_audit_events(limit=limit),
        }

    return app


app = create_app()
