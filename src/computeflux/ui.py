"""Streamlit MLOps experiment console for ComputeFlux & Argo Workflows."""

from __future__ import annotations

import pandas as pd
import streamlit as st

from computeflux.argo_runner import execute_argo_dag_locally, validate_argo_manifests
from computeflux.config import get_settings
from computeflux.models import PipelineRunRequest
from computeflux.store import ComputeFluxStore

st.set_page_config(page_title="ComputeFlux | ML DAGs & Argo Workflows", layout="wide")
st.title("ComputeFlux — Resource-Aware ML DAG & Argo Workflows Console")

store = ComputeFluxStore(get_settings().db_path)

with st.sidebar:
    v = validate_argo_manifests("automation/argo")
    st.subheader("Argo Workflows Manifests")
    st.write(f"`{v.api_version}` | Tasks: {len(v.dag_tasks)} | Valid: {v.all_manifests_valid}")
    cpu_budget = st.slider("Kubernetes CPU Budget (millicores)", 250, 2500, 2000, step=250)
    run_id = st.text_input("Experiment Run ID", value="UI-ARGO-01")

if st.button("Execute ML Fan-Out DAG (CPU)"):
    res = execute_argo_dag_locally(
        store,
        PipelineRunRequest(run_id=run_id, cpu_budget_millicores=cpu_budget),
    )
    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Champion Model", str(res.champion_model))
    c2.metric("Held-Out Test F1", f"{res.champion_heldout_f1:.4f}")
    c3.metric("CPU Budget Used", f"{res.total_cpu_millicores_used}m")
    c4.metric("Promoted", str(res.champion_promoted))
    st.dataframe(pd.DataFrame([t.model_dump() for t in res.trials]))

st.subheader("Tamper-Evident Audit Chain")
st.dataframe(pd.DataFrame(store.list_audit_events(limit=25)))
