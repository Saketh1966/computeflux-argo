# Architecture — ComputeFlux (`computeflux-argo`)

## 1. Design Philosophy

ComputeFlux decouples **declarative container scheduling metadata** (`automation/argo/workflows/*.yaml`) from **deterministic ML compute & governance** (`src/computeflux/`), ensuring every candidate model evaluation is:
1. **Reproducible:** All splits derive from `sklearn.datasets.make_classification(random_state=seed)` hashed canonically into `dataset_sha256` inside Step 1 (`prepare-splits`) before any candidate pod runs.
2. **Resource-Bounded:** Each candidate declares an explicit millicore pod request (`logistic_regression: 350m`, `random_forest: 600m`, `hist_gbdt: 950m`). Step 2 (`train-candidate-fanout`) accumulates requests sequentially/deterministically against `cpu_budget_millicores` and emits `SKIPPED_OVER_BUDGET` instead of overcommitting cluster capacity.
3. **Idempotent & Tamper-Evident:** `ComputeFluxStore` enforces `PRIMARY KEY (run_id)` idempotency on `dag_runs`, persists candidate metrics in `model_trials`, and appends every state transition (`DAG_COMPLETE`, `CHAMPION_PROMOTED`, `DAG_REPLAY_SKIPPED`) to a SHA-256 hash-chained `audit_log`.

## 2. Component Architecture

```mermaid
flowchart TB
    subgraph Triggers["Execution Triggers"]
        CLI["Typer CLI<br/>computeflux validate-argo / run-dag"]
        API["FastAPI Control Plane<br/>X-API-Key Protected"]
        CRON["Argo CronWorkflow<br/>automation/argo/workflows/cron_retrain_workflow.yaml"]
    end

    subgraph Orchestration["Argo DAG Engine (argo_runner.py)"]
        VAL["CRD Validator<br/>Checks DAG tasks, withParam, retryStrategy"]
        IDEM["Idempotency Lookup<br/>get_run(run_id)"]
        PIPE["ML Pipeline (ml_pipeline.py)<br/>prepare_splits + evaluate_candidate"]
    end

    subgraph Storage["Persistence (store.py / SQLite)"]
        RUNS["dag_runs Table"]
        TRIALS["model_trials Table"]
        AUDIT["audit_log Hash Chain<br/>prev_hash -> entry_hash"]
    end

    CLI --> VAL
    CLI --> IDEM
    API --> VAL
    API --> IDEM
    CRON -.->|"Kubernetes CRD"| VAL
    IDEM -->|Miss| PIPE
    IDEM -->|Hit| AUDIT
    PIPE --> RUNS
    PIPE --> TRIALS
    PIPE --> AUDIT
```

## 3. Native Argo Workflows Artifacts

- [ml_training_dag.yaml](automation/argo/workflows/ml_training_dag.yaml): `argoproj.io/v1alpha1` `Workflow` declaring:
  - `entrypoint: ml-pipeline-dag`
  - Step 1 (`prepare-splits`): container `python:3.12-slim` emitting `split-sha256` output parameter (`250m` CPU / `256Mi` RAM).
  - Step 2 (`train-candidate-fanout`): `withParam` matrix across `logistic_regression`, `random_forest`, and `hist_gbdt`, guarded by `retryStrategy: {limit: 2, retryPolicy: "OnError"}` and `parallelism: 2`.
  - Step 3 (`promote-champion`): depends on `prepare-splits.Succeeded && train-candidate-fanout.Succeeded`, promotes highest held-out F1 candidate.
- [cron_retrain_workflow.yaml](automation/argo/workflows/cron_retrain_workflow.yaml): Weekly `0 2 * * 0` UTC `CronWorkflow` with `concurrencyPolicy: Forbid` and `historyLimits` (`successfulJobsHistoryLimit: 3`, `failedJobsHistoryLimit: 3`).

## 4. Known Limitations

1. Local verification executes the DAG steps synchronously in-process (`execute_argo_dag_locally`) because no Kubernetes cluster (Kind/Minikube/EKS) is running in this environment.
2. Datasets are synthetic classification payloads for deterministic reproducibility rather than external object-store (S3/MinIO) artifacts.
