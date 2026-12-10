# ComputeFlux — Reproducible Containerized ML DAG Training & Resource-Aware Argo Workflows Orchestration

[![Python 3.12](https://img.shields.io/badge/python-3.12-blue.svg)](https://www.python.org/downloads/)
[![Argo Workflows](https://img.shields.io/badge/Argo%20Workflows-v1alpha1%20DAG-ef7b4d.svg)](https://argoproj.github.io/workflows/)
[![Tests](https://img.shields.io/badge/pytest-3%20passed%20(90%25%20cov)-brightgreen.svg)](#testing)
[![Ruff](https://img.shields.io/badge/ruff-0%20errors-brightgreen.svg)](#testing)

**ComputeFlux** models and validates containerized, resource-budgeted machine learning training pipelines on **Argo Workflows** (`argoproj.io/v1alpha1`), pairing native Kubernetes `Workflow` / `CronWorkflow` DAG definitions (`prepare-splits` -> `withParam` candidate fan-out -> `promote-champion`) with deterministic SHA-256 dataset hashing, stratified 3-fold cross-validation (`scikit-learn`), cumulative millicore CPU quota enforcement, idempotent `run_id` deduplication, and SHA-256 tamper-evident audit logging.

> [!IMPORTANT]
> **Platform Execution Honesty Notice:**
> - **Verified locally:** All Argo YAML manifests (`ml_training_dag.yaml`, `cron_retrain_workflow.yaml`) pass programmatic schema validation via `computeflux validate-argo`, and the full deterministic ML DAG execution engine, FastAPI control plane, Streamlit dashboard, SQLite tamper-evident audit ledger, unit/integration suite (`3/3 passed`, `90%` total coverage; `100%` on core `ml_pipeline.py`, `argo_runner.py`, `api.py`), and `1,200`-sample comparative benchmarks (`benchmarks/run_benchmarks.py`) ran locally on Windows Python 3.12.1.
> - **Unverified without a Kubernetes cluster:** Live pod scheduling inside an Argo Workflows Kubernetes controller (`argo submit`, Kind/Minikube/EKS) and `docker-compose` container startup are **UNVERIFIED** on this host because no Kubernetes cluster or running Docker daemon is provisioned locally.

---

## Business Problem & Differentiation

Platform engineering teams operating Kubernetes ML training frequently suffer from:
1. **Unbounded Fan-Out Cost Spikes:** Hyperparameter/model sweeps launch expensive gradient-boosted or neural pods indiscriminately, exhausting cluster node quotas and triggering OOMKills.
2. **Non-Reproducible Splits & Data Drift:** Independent training pods sample slightly different splits without cryptographic dataset digests.
3. **Duplicate Scheduled Retrains:** Overlapping `CronWorkflow` ticks or webhook retries launch redundant GPU/CPU jobs for identical `run_id` requests.

ComputeFlux enforces cumulative Kubernetes-style millicore CPU budgets (`cpu_budget_millicores`), pre-computes immutable SHA-256 dataset split digests before fan-out, and persists every candidate trial, skipped preemption, champion promotion, and tamper-evident audit entry into SQLite.

---

## System Architecture & Argo DAG

```mermaid
flowchart LR
    Cron["CronWorkflow (0 2 * * 0)<br/>or FastAPI POST /argo/run-dag"] -->|X-API-Key + Idempotent run_id| Gate{"Idempotency<br/>Check"}
    Gate -->|Duplicate run_id| Replay["Return Cached Record<br/>(0 Duplicate Pods)"]
    Gate -->|New run_id| Prep["Argo Step 1: prepare-splits<br/>Deterministic SHA-256 + 80/20 Split"]
    Prep --> Fanout["Argo Step 2: train-candidate-fanout<br/>withParam Fan-Out + retryStrategy"]
    Fanout --> Budget{"Cumulative CPU<br/><= cpu_budget_millicores?"}
    Budget -->|Yes (logistic_regression 350m,<br/>random_forest 600m)| Train["3-Fold Stratified CV +<br/>Held-Out Eval"]
    Budget -->|Over Quota (hist_gbdt 950m)| Skip["SKIPPED_OVER_BUDGET<br/>Graceful Preemption"]
    Train --> Promote["Argo Step 3: promote-champion<br/>Select Highest Held-Out F1"]
    Skip --> Promote
    Promote --> Audit["SQLite SHA-256 Chained<br/>Audit Ledger"]
```

### Why Argo Workflows Instead of Alternatives?

| Platform | Strengths | Why Argo Workflows Fits Containerized Compute DAGs Better |
| :--- | :--- | :--- |
| **Argo Workflows** | Kubernetes-native CRDs (`Workflow`, `CronWorkflow`), per-container pod `resources.requests/limits`, `withParam` fan-out, `retryStrategy` | Each ML candidate model is an isolated pod with explicit millicore/memory limits without requiring a separate Python scheduler daemon. |
| **Apache Airflow** | Rich Python DAG operators, scheduling UI, backfill tooling | Coupling heavy containerized ML training directly inside Airflow Celery/Kubernetes workers adds scheduler overhead versus declarative Argo CRDs. |
| **Kubeflow Pipelines / Prefect** | Full MLOps metadata UI or Pythonic dynamic flows | Kubeflow introduces heavier cluster footprint; ComputeFlux keeps raw portable `argoproj.io/v1alpha1` YAML runnable directly on lightweight `argo submit`. |

---

## Benchmark Results (Actual Measured Execution)

Executed via `python benchmarks/run_benchmarks.py` on Windows Python 3.12 (`scikit-learn==1.10.0`, `1,200` stratified synthetic classification records, SHA-256 `80cb9830f1dfdb180fedf7f5`):

![ComputeFlux Argo DAG Resource & Quality Benchmark](docs/images/argo_dag_efficiency.png)

| Mode | CPU Budget | Champion Selected | Held-Out F1 | CPU Consumed (Millicores) | Wall Time | Audit Chain & Manifests |
| :--- | :---: | :--- | :---: | :---: | :---: | :---: |
| **Full Fan-Out DAG** | `2000m` | `hist_gbdt` (all 3 models) | `0.8699` | `1900m` | `419.56 ms` | Valid |
| **Resource-Budgeted DAG** | `950m` | `random_forest` (`hist_gbdt` preempted) | `0.8739` | `950m` (`50.0%` cut) | `219.90 ms` (`47.6%` faster) | Valid |

---

## Quick Start & Commands

```powershell
# 1. Create virtual environment & install
python -m venv .venv
.\.venv\Scripts\pip.exe install -e ".[dev]"

# 2. Validate native Argo Workflows CRDs
.\.venv\Scripts\computeflux.exe validate-argo

# 3. Execute local ML DAG simulation & write experiments/audit DB
.\.venv\Scripts\computeflux.exe run-dag --run-id DEMO-001 --samples 1000 --cpu-budget 950

# 4. Run benchmarks & chart generation
.\.venv\Scripts\python.exe benchmarks\run_benchmarks.py

# 5. Start FastAPI control plane or Streamlit workbench
.\.venv\Scripts\computeflux.exe serve --port 8000
.\.venv\Scripts\streamlit.exe run src/computeflux/ui.py
```

### Live Kubernetes Cluster Execution (Manual When Cluster Is Available)
```bash
kubectl create namespace computeflux
kubectl apply -f automation/argo/workflows/cron_retrain_workflow.yaml -n computeflux
argo submit automation/argo/workflows/ml_training_dag.yaml -n computeflux --watch
```

---

## Testing

```powershell
.\.venv\Scripts\ruff.exe check .
.\.venv\Scripts\pytest.exe -v --cov=src/computeflux --cov-report=term-missing
```

Latest verified test output:
- `ruff check .`: `All checks passed!` (`0` errors)
- `pytest`: `3 passed in 33.55s`, `90%` total coverage (`100%` across `api.py`, `argo_runner.py`, `config.py`, `ml_pipeline.py`, `models.py`; `93%` on `store.py`; `91%` on `cli.py`)

---

## Repository Structure

```text
computeflux-argo/
├── automation/argo/workflows/
│   ├── ml_training_dag.yaml          # argoproj.io/v1alpha1 Workflow with DAG + withParam + retryStrategy
│   └── cron_retrain_workflow.yaml    # Weekly scheduled CronWorkflow (ConcurrencyPolicy: Forbid)
├── benchmarks/
│   ├── run_benchmarks.py             # Reproducible 2000m vs 950m DAG comparison + chart generator
│   └── benchmark_results.json        # Actual measured benchmark output
├── docs/
│   ├── ci_workflow.yml               # GitHub Actions CI definition (ruff + pytest + manifest checks)
│   └── images/argo_dag_efficiency.png
├── src/computeflux/
│   ├── api.py                        # FastAPI control plane (/health, /argo/validate, /argo/run-dag, /experiments, /audit)
│   ├── argo_runner.py                # YAML CRD validator + Kubernetes-quota-aware DAG execution engine
│   ├── cli.py                        # Typer CLI (validate-argo, run-dag, serve)
│   ├── config.py                     # API key & SQLite settings (COMPUTEFLUX_API_KEY, env overrides)
│   ├── ml_pipeline.py                # Deterministic split digest & 3-fold stratified scikit-learn evaluator
│   ├── models.py                     # Pydantic v2 contracts for specs, trials, and DAG responses
│   ├── store.py                      # SQLite idempotency + SHA-256 hash-chained audit ledger
│   └── ui.py                         # Interactive Streamlit control room
└── tests/test_computeflux.py         # Manifest, ML reproducibility/quota, API auth & tamper detection tests
```

## License

MIT License — see [LICENSE](LICENSE).
