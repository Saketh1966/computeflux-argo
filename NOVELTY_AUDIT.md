# Novelty Audit — ComputeFlux (`computeflux-argo`)

Evaluated against every existing repository in `github.com/Saketh1966` (audited prior to creation, including `model-arena`, `quantlab`, `krynovectra-scheduler`, `canary-shift`, `tensorlite`, `datapilot`, and projects #1–#19).

| Comparison Dimension | Existing Portfolio Repositories | ComputeFlux (`computeflux-argo`) |
| :--- | :--- | :--- |
| **Core Objective** | `model-arena` compares LLM prompt outputs interactively; `krynovectra-scheduler` schedules LLM workloads; `canary-shift` monitors post-deploy drift. | Orchestrates **Kubernetes-native containerized tabular ML training DAGs** on **Argo Workflows CRDs** with strict cumulative millicore CPU quotas (`cpu_budget_millicores`) and cryptographic split digests. |
| **Primary Platform** | No existing repository in `Saketh1966` uses **Argo Workflows** (`argoproj.io/v1alpha1` `Workflow` / `CronWorkflow`), `withParam` fan-out templates, or Kubernetes pod resource limits. | Native `Workflow` & `CronWorkflow` YAML manifests validated programmatically alongside an idempotent local runner. |
| **Architectural Innovation** | Prior ML apps lacked pre-training split hashing, per-candidate CPU millicore preemption (`SKIPPED_OVER_BUDGET`), or hash-chained promotion audit trails. | Combines stratified 3-fold CV + held-out F1 evaluation with Kubernetes resource quota enforcement, SQLite deduplication, and SHA-256 chain tamper detection. |
| **Verdict** | Zero substantial overlap with any existing `Saketh1966` project. | **ACCEPTED — Distinct MLOps / Platform Engineering Capability.** |
