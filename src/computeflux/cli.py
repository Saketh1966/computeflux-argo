"""Typer CLI for ComputeFlux ML DAG pipelines & Argo YAML manifest verification."""

from __future__ import annotations

from pathlib import Path

import typer
import uvicorn

from computeflux.argo_runner import execute_argo_dag_locally, validate_argo_manifests
from computeflux.config import get_settings
from computeflux.models import PipelineRunRequest
from computeflux.store import ComputeFluxStore

app = typer.Typer(help="ComputeFlux — Reproducible ML DAGs & Argo Workflows CLI")


@app.command("validate-argo")
def validate_argo(argo_dir: Path = Path("automation/argo")) -> None:
    """Validate Argo argoproj.io/v1alpha1 Workflow & CronWorkflow YAML schemas."""
    rep = validate_argo_manifests(argo_dir)
    typer.echo(rep.model_dump_json(indent=2))
    if not rep.all_manifests_valid:
        raise typer.Exit(code=1)


@app.command("run-dag")
def run_dag(
    run_id: str = "CLI-ARGO-01",
    seed: int = 42,
    cpu_budget: int = 2000,
) -> None:
    """Run resource-aware ML fan-out DAG locally on CPU."""
    store = ComputeFluxStore(get_settings().db_path)
    summary = execute_argo_dag_locally(
        store,
        PipelineRunRequest(run_id=run_id, seed=seed, cpu_budget_millicores=cpu_budget),
    )
    typer.echo(summary.model_dump_json(indent=2))


@app.command()
def serve(host: str = "127.0.0.1", port: int = 8000) -> None:
    """Start ComputeFlux FastAPI server."""
    uvicorn.run("computeflux.api:app", host=host, port=port, reload=False)
