# Career & Interview Preparation — ComputeFlux (`computeflux-argo`)

> **Transparency Note:** ComputeFlux was designed and implemented collaboratively with AI engineering assistance; every metric cited below comes strictly from verified local execution on Windows Python 3.12 (`pytest`, `benchmarks/run_benchmarks.py`). Live Kubernetes/Argo cluster pod scheduling remains unverified until deployed to a cluster.

## ATS-Friendly Resume Bullet Points

1. **Engineered an Argo Workflows ML DAG platform (`computeflux-argo`)** declaring Kubernetes `Workflow` and `CronWorkflow` CRDs with `withParam` fan-out, `retryStrategy`, and cumulative millicore CPU quota preemption, cutting compute spend by **50.0%** (`1900m` to `950m`) and wall time by **47.6%** (`419.56 ms` to `219.90 ms`) while maintaining **0.8739** held-out F1.
2. **Built deterministic MLOps governance in Python 3.12, scikit-learn, and SQLite**, enforcing canonical SHA-256 dataset split hashing, `run_id` idempotent deduplication, `X-API-Key` FastAPI access control, and a tamper-evident SHA-256 audit log chain verified with **90% test coverage** (`100%` across core API, pipeline, and runner modules).
3. **Authored interactive Streamlit control-room visualizations, automated Ruff/Pytest CI configs, and reproducible benchmarks**, demonstrating graceful over-budget candidate skipping (`SKIPPED_OVER_BUDGET`) without failing champion promotion.

## Skills Demonstrated & Target Roles

- **Skills:** Argo Workflows (`argoproj.io/v1alpha1`), Kubernetes Pod Resource Management, Python 3.12, scikit-learn (`LogisticRegression`, `RandomForestClassifier`, `HistGradientBoostingClassifier`), FastAPI, Pydantic v2, SQLite Hash Chains, Typer CLI, Streamlit, Matplotlib, Ruff, Pytest.
- **Target Roles:** MLOps Engineer, Platform Engineer, ML Infrastructure Engineer, DevOps / Kubernetes Automation Engineer, AI Solutions Engineer.

## Elevator Pitches & System Design Summary

- **30-Second Pitch:** "I built ComputeFlux on Argo Workflows to solve runaway Kubernetes ML sweep costs and non-reproducible dataset splits. Every training run computes an immutable SHA-256 split digest, enforces cumulative millicore CPU quotas across fanned-out candidate models, deduplicates duplicate `CronWorkflow` triggers, and logs champion promotions to a tamper-evident SHA-256 ledger."
- **2-Minute Technical Walkthrough:** Explain the 3-node Argo DAG (`prepare-splits` -> `train-candidate-fanout` with `withParam` and `retryStrategy` -> `promote-champion`), why cumulative millicore budgeting skips heavy candidates (`hist_gbdt`, `950m`) cleanly when tight budgets apply (`950m` ceiling), how idempotent SQLite lookups prevent redundant training on duplicate `run_id` posts, and how our benchmark proved a `50.0%` CPU reduction (`1900m` vs `950m`) without sacrificing held-out F1 (`0.8739` vs `0.8699`).

## 20 Technical Interview Questions & Answers

1. **Why use Argo Workflows over Apache Airflow for ML training?**
   Argo schedules each DAG node directly as an isolated Kubernetes pod with native CPU/memory limits and `withParam` fan-out, avoiding Airflow scheduler/worker bottlenecks for containerized compute.
2. **How does `withParam` work in `ml_training_dag.yaml`?**
   It expands a JSON parameter list (`logistic_regression`, `random_forest`, `hist_gbdt`) into parallel container pods sharing one template definition.
3. **Why set `concurrencyPolicy: Forbid` on `CronWorkflow`?**
   It prevents overlapping scheduled retrains if a prior weekly job is still executing on cluster nodes.
4. **How do you guarantee identical data splits across independent fan-out pods?**
   Step 1 (`prepare-splits`) seeds synthetic/indexed splits deterministically and emits a canonical SHA-256 `dataset_sha256` digested identically by every downstream trial.
5. **What happens when a run exceeds `cpu_budget_millicores`?**
   Rather than crashing the DAG with Kubernetes OOM/Quota errors, candidates whose marginal millicores exceed the remaining budget transition to `SKIPPED_OVER_BUDGET`, letting earlier within-budget models finish cleanly.
6. **Why did `random_forest` (`0.8739` F1) slightly beat `hist_gbdt` (`0.8699` F1) in the benchmark?**
   On the 1,200-sample synthetic dataset (`seed=42`), random forest variance reduction generalized marginally better on the held-out 20% fold while using `600m` CPU vs `950m` for `hist_gbdt`.
7. **How is idempotency enforced in ComputeFlux?**
   `ComputeFluxStore.get_run(run_id)` checks SQLite `dag_runs` before executing any ML training; duplicate submissions return cached results with `duplicates_skipped=1` and log `DAG_REPLAY_SKIPPED`.
8. **How does the audit ledger detect SQLite database tampering?**
   Each row stores `entry_hash = SHA-256(seq | event_type | run_id | detail | prev_hash)`. Recomputing the chain from row 1 immediately detects any altered field or deleted record.
9. **What security boundary protects `POST /argo/run-dag`?**
   FastAPI dependency `verify_api_key` requires an `X-API-Key` header matching `COMPUTEFLUX_API_KEY`, returning HTTP `401` on invalid or missing credentials.
10. **What retry semantics does the Argo DAG specify?**
    `retryStrategy` sets `limit: 2` with `retryPolicy: "OnError"`, retrying transient pod/runtime failures while avoiding infinite loops on deterministic code bugs.
11. **Why separate `ml_pipeline.py` from `argo_runner.py`?**
    Keeping scikit-learn training pure allows unit testing metric calculation independently of DAG orchestration and manifest parsing.
12. **How do you validate Argo YAML manifests locally without a Kubernetes cluster?**
    `validate_argo_manifests()` parses all CRDs with PyYAML, verifies `apiVersion: argoproj.io/v1alpha1`, `Workflow`/`CronWorkflow` kinds, required DAG task edges (`prepare-splits`, `train-candidate-fanout`, `promote-champion`), `withParam`, and `retryStrategy`.
13. **What limitation would you address first in production?**
    Replacing SQLite + synthetic inputs with PostgreSQL + S3/MinIO artifact passing (`outputs.artifacts`) inside an actual Argo Workflows Kubernetes namespace.
14. **How do you prevent unauthenticated callers from leaking secrets via API responses?**
    Pydantic response models return only structured metrics, SHAs, and statuses; `COMPUTEFLUX_API_KEY` is never echoed in JSON responses or logs.
15. **How does 3-fold stratified CV differ from the held-out F1 check?**
    3-fold stratified CV estimates generalization on the 80% training split, while held-out F1 measures unbiased champion performance on the strictly isolated 20% split.
16. **How would you add GPU scheduling to `ml_training_dag.yaml`?**
    Add `nvidia.com/gpu: 1` inside container `resources.limits` and nodeSelector tolerations on GPU templates while keeping lightweight preprocessing on CPU nodes.
17. **What happens if `cpu_budget_millicores` is too small for even the cheapest model?**
    If zero candidates execute within budget, `champion_model` remains `"none"` and the DAG records zero false promotions rather than picking an untrained model.
18. **Why use Ruff instead of separate Flake8/isort/Black steps?**
    Ruff delivers fast single-binary lint + import sorting (`E`, `F`, `I`) cleanly inside Windows sandboxes and GitHub Actions.
19. **How would you test true pod eviction behavior before production?**
    Deploy Kind (Kubernetes in Docker) with ResourceQuota objects matching `cpu_budget_millicores`, submit `ml_training_dag.yaml`, and verify pod statuses via `argo get`.
20. **How does ComputeFlux avoid overlapping with `krynovectra-scheduler` or `model-arena`?**
    `model-arena` evaluates prompts interactively and `krynovectra-scheduler` routes LLM inference; ComputeFlux specifically targets tabular MLOps training DAGs using Kubernetes Argo CRDs and millicore quota preemption.
