# Security & Audit Controls — ComputeFlux (`computeflux-argo`)

## 1. Threat Model & Mitigations

| Risk Area | Mitigation Implemented | Verification Evidence |
| :--- | :--- | :--- |
| **Unauthorized DAG Triggering** | `POST /argo/run-dag` enforces header authentication via `X-API-Key` matched against `COMPUTEFLUX_API_KEY` (`verify_api_key` in `src/computeflux/api.py`). | `test_api_security_cli_and_tamper_detection` asserts HTTP `401` when `X-API-Key` is missing or wrong. |
| **Post-Hoc Metric / Audit Tampering** | Every audit record computes `entry_hash = SHA-256(seq \| event_type \| run_id \| detail \| prev_hash)`. Any direct SQLite `UPDATE` invalidates `verify_audit_chain()`. | `test_api_security_cli_and_tamper_detection` mutates `audit_log` via raw SQL `UPDATE` and verifies `verify_audit_chain()` drops to `False`. |
| **Container Privilege Escalation** | Argo manifests do not request `privileged: true`, hostPID, hostNetwork, or cluster-admin bindings; pods declare bounded CPU and memory `resources.limits`. | Inspected in `automation/argo/workflows/ml_training_dag.yaml`. |
| **Secret Exposure** | `.gitignore` excludes `.env`, `.venv/`, SQLite `.db` files, and coverage artifacts; API keys load from environment variables with local dev defaults only in `.env.example`. | Pre-commit secret hygiene & `ruff check .` verified `0` errors. |

## 2. Responsible Use & Isolation

- ComputeFlux operates exclusively on synthetic local classification datasets (`sklearn.datasets.make_classification`) and never accesses external production storage, live Kubernetes nodes, or unapproved endpoints.
- Live cluster submission instructions in `README.md` require explicit namespace scoping (`kubectl create namespace computeflux`) and RBAC-restricted service accounts.
