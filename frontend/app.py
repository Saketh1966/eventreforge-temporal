"""Interactive Streamlit + Plotly console for EventReforge Temporal Saga orchestration."""

from __future__ import annotations

import asyncio

import pandas as pd
import plotly.express as px
import streamlit as st
from temporalio.testing import WorkflowEnvironment

from eventreforge.config import get_settings
from eventreforge.models import FaultInjectionConfig, OrderRequest
from eventreforge.storage.ledger import TransactionLedger
from eventreforge.temporal_app.runner import (
    execute_saga_with_temporal_env,
    run_naive_baseline_pipeline,
)

st.set_page_config(page_title="EventReforge — Temporal Saga Console", page_icon="⚡", layout="wide")

cfg = get_settings()
ledger = TransactionLedger(cfg.db_path)

st.title("EventReforge — Fault-Tolerant Temporal Saga Orchestration")
st.caption("Durable Execution · Reverse Saga Compensation · Idempotency Keys · Hash-Chained Ledger")

with st.sidebar:
    st.header("Execute Chaos Saga")
    order_id = st.text_input("Order ID", value="ORD-DEMO-101")
    sku = st.selectbox("SKU", ["GPU-NODE-A100", "EDGE-SENSOR-KIT", "CLOUD-LIC-PRO"])
    qty = st.number_input("Quantity", min_value=1, max_value=50, value=3)
    amount = st.number_input("Amount (USD)", min_value=10.0, max_value=25000.0, value=1800.0)
    transient_auth = st.slider("Transient Auth Failures (Retries)", 0, 4, 2)
    fatal_step = st.selectbox("Fatal Non-Retryable Step", [None, "authorize_payment", "allocate_shipment", "finalize_settlement"])
    dup_flood = st.slider("Duplicate Webhook Submissions", 0, 5, 2)

    if st.button("Run Temporal Saga vs Naive Baseline", type="primary", use_container_width=True):
        req = OrderRequest(
            order_id=order_id,
            customer_id="CUST-UI",
            sku=sku,
            quantity=int(qty),
            amount_usd=float(amount),
            faults=FaultInjectionConfig(
                transient_failures_per_step={"authorize_payment": transient_auth} if transient_auth else {},
                fatal_fail_at_step=fatal_step,
                duplicate_submit_count=dup_flood,
            ),
        )
        naive_ledger = TransactionLedger(":memory:")
        naive_res = run_naive_baseline_pipeline(naive_ledger, req.model_copy(update={"order_id": f"{order_id}-NAIVE"}))

        async def _run() -> object:
            async with await WorkflowEnvironment.start_local() as env:
                return await execute_saga_with_temporal_env(env, ledger, req)

        temporal_res = asyncio.run(_run())
        st.session_state.last_compare = (naive_res, temporal_res.model_dump())

cons = ledger.check_consistency()
c1, c2, c3, c4 = st.columns(4)
c1.metric("Ledger Consistent", "PASS" if cons.consistent else "ANOMALY")
c2.metric("Inventory Invariant", "OK" if cons.inventory_invariant_ok else "BROKEN")
c3.metric("Payment Invariant", "OK" if cons.payment_invariant_ok else "BROKEN")
c4.metric("Audit Hash Chain", "VALID" if cons.audit_chain_ok else "TAMPERED")

if "last_compare" in st.session_state:
    naive_res, temp_res = st.session_state.last_compare
    col1, col2 = st.columns(2)
    with col1:
        st.subheader("Naive Non-Transactional Baseline")
        st.json(naive_res)
    with col2:
        st.subheader("EventReforge (Temporal Durable Saga)")
        st.json(temp_res)

st.subheader("SKU Inventory Balances")
inv_df = pd.DataFrame(cons.sku_balances)
fig = px.bar(inv_df, x="sku", y=["available_stock", "reserved_stock"], barmode="stack", title="Inventory State")
st.plotly_chart(fig, use_container_width=True)

st.subheader("Orders & Audit Trail")
st.dataframe(pd.DataFrame(ledger.list_orders()), use_container_width=True)
st.dataframe(pd.DataFrame([a.model_dump() for a in ledger.list_audit_events(limit=25)]), use_container_width=True)
