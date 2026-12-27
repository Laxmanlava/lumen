"""Thin Streamlit presentation layer for the shared BusinessAssistant use case."""
from __future__ import annotations

import logging

import streamlit as st

from lumen.application.adapters import build_databricks_services

log = logging.getLogger(__name__)


@st.cache_resource(show_spinner=False)
def _assistant():
    """Create one authenticated workspace client and service graph per app process."""
    return build_databricks_services()


def run() -> None:
    st.set_page_config(page_title="Lumen Assistant", layout="wide")
    st.title("Lumen Knowledge Assistant")
    st.caption("Synthetic demo for Halcyon Assurance Partners (fictional). Answers cite the knowledge base and can check current CRR data. No data is changed.")
    if "history" not in st.session_state:
        st.session_state.history = []
    for role, text in st.session_state.history:
        st.chat_message(role).markdown(text)

    question = st.chat_input("Ask about engagements, CRR validations, rules or runbooks")
    if not question:
        return
    st.chat_message("user").markdown(question)
    try:
        with st.spinner("Searching the knowledge base and live CRR data..."):
            result = _assistant().ask(question)
    except Exception as exc:  # noqa: BLE001 - show concise failure; detailed trace remains in app logs.
        log.exception("Knowledge Assistant request failed")
        st.error(f"The assistant could not answer this question: {exc}")
        return

    st.chat_message("assistant").markdown(result.response.answer)
    if result.diagnostics and result.diagnostics.rows:
        st.dataframe(result.diagnostics.rows, use_container_width=True, hide_index=True)
    st.session_state.history.extend([("user", question), ("assistant", result.response.answer)])

