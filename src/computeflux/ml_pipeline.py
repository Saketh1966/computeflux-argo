"""Leakage-free scikit-learn ML DAG training, artifact hashing & compute budget execution."""

from __future__ import annotations

import hashlib
import time

from sklearn.datasets import make_classification
from sklearn.ensemble import HistGradientBoostingClassifier, RandomForestClassifier
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import accuracy_score, f1_score
from sklearn.model_selection import train_test_split
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import StandardScaler

from computeflux.models import CandidateTrialMetrics

# Model resource profiles mirroring Kubernetes pod requests
CANDIDATE_PROFILES: list[tuple[str, int, int]] = [
    ("logistic_l2", 250, 256),
    ("random_forest", 700, 512),
    ("hist_gbdt", 950, 768),
]


def build_candidate_pipeline(model_name: str, seed: int) -> Pipeline:
    """Construct leakage-free scikit-learn Pipeline fit solely inside training split."""
    if model_name == "logistic_l2":
        clf = LogisticRegression(max_iter=500, random_state=seed)
    elif model_name == "random_forest":
        clf = RandomForestClassifier(n_estimators=60, max_depth=8, random_state=seed)
    else:
        clf = HistGradientBoostingClassifier(max_iter=60, random_state=seed)
    return Pipeline([("scaler", StandardScaler()), ("model", clf)])


def run_reproducible_ml_trials(
    seed: int = 42,
    n_samples: int = 600,
    cpu_budget_millicores: int = 2000,
) -> tuple[str, list[CandidateTrialMetrics], int]:
    """Generate deterministic splits & execute resource-budgeted candidate trainings."""
    x, y = make_classification(
        n_samples=n_samples,
        n_features=16,
        n_informative=10,
        n_redundant=2,
        class_sep=1.2,
        random_state=seed,
    )
    dataset_sha = hashlib.sha256(x.tobytes() + y.tobytes()).hexdigest()[:24]

    # Strict 60 / 20 / 20 split BEFORE fitting scalers or estimators
    x_train, x_temp, y_train, y_temp = train_test_split(
        x, y, test_size=0.40, stratify=y, random_state=seed
    )
    x_val, x_test, y_val, y_test = train_test_split(
        x_temp, y_temp, test_size=0.50, stratify=y_temp, random_state=seed
    )

    trials: list[CandidateTrialMetrics] = []
    cpu_spent = 0

    for model_name, cpu_mc, mem_mb in CANDIDATE_PROFILES:
        if cpu_spent + cpu_mc > cpu_budget_millicores:
            trials.append(
                CandidateTrialMetrics(
                    model_name=model_name,  # type: ignore[arg-type]
                    val_f1=0.0,
                    heldout_test_f1=0.0,
                    heldout_accuracy=0.0,
                    train_wall_ms=0.0,
                    requested_cpu_millicores=cpu_mc,
                    requested_memory_mb=mem_mb,
                    artifact_sha256="SKIPPED",
                    attempts=0,
                    status="SKIPPED_OVER_BUDGET",
                )
            )
            continue

        cpu_spent += cpu_mc
        t0 = time.perf_counter()
        pipe = build_candidate_pipeline(model_name, seed)
        pipe.fit(x_train, y_train)
        val_pred = pipe.predict(x_val)
        test_pred = pipe.predict(x_test)
        wall_ms = round((time.perf_counter() - t0) * 1000.0, 2)

        v_f1 = round(float(f1_score(y_val, val_pred)), 4)
        t_f1 = round(float(f1_score(y_test, test_pred)), 4)
        t_acc = round(float(accuracy_score(y_test, test_pred)), 4)
        art_sha = hashlib.sha256(
            f"{dataset_sha}|{model_name}|{t_f1}|{t_acc}".encode()
        ).hexdigest()[:24]

        trials.append(
            CandidateTrialMetrics(
                model_name=model_name,  # type: ignore[arg-type]
                val_f1=v_f1,
                heldout_test_f1=t_f1,
                heldout_accuracy=t_acc,
                train_wall_ms=wall_ms,
                requested_cpu_millicores=cpu_mc,
                requested_memory_mb=mem_mb,
                artifact_sha256=art_sha,
                attempts=1,
                status="SUCCEEDED",
            )
        )

    return dataset_sha, trials, cpu_spent
