"""Thin Streamlit presentation layer for the shared BusinessAssistant use case."""
from __future__ import annotations

import logging
import math

import streamlit as st

from lumen.application.adapters import build_databricks_services

log = logging.getLogger(__name__)


@st.cache_resource(show_spinner=False)
def _assistant():
    """Create one authenticated workspace client and service graph per app process."""
    return build_databricks_services()


def _render_result(result) -> None:
    st.chat_message("assistant").markdown(result.response.answer)
    diagnostic = result.diagnostics
    if diagnostic and diagnostic.rows:
        if diagnostic.kind == "coverage":
            st.caption(f"Coverage total: {diagnostic.count:,}; root causes: {diagnostic.root_cause_counts}")
            start = (diagnostic.page - 1) * (diagnostic.page_size or len(diagnostic.rows)) + 1
            end = start + len(diagnostic.rows) - 1
            st.caption(f"Showing detail rows {start:,}–{end:,} of {diagnostic.count:,}")
        st.dataframe(diagnostic.rows, use_container_width=True, hide_index=True)


def run() -> None:
    st.set_page_config(page_title="Lumen Assistant", layout="wide")
    st.title("Lumen Knowledge Assistant")
    st.caption("Synthetic demo for Halcyon Assurance Partners (fictional). Answers cite the knowledge base and can check current CRR data. No data is changed.")
    if "history" not in st.session_state:
        st.session_state.history = []
    for role, text in st.session_state.history:
        st.chat_message(role).markdown(text)

    previous = st.session_state.get("last_result")
    previous_diagnostic = previous.diagnostics if previous else None
    if previous_diagnostic and previous_diagnostic.kind == "coverage":
        max_pages = max(1, math.ceil(previous_diagnostic.count / (previous_diagnostic.page_size or 100)))
        selected_page = st.number_input("Coverage detail page", min_value=1, max_value=max_pages,
                                        value=previous_diagnostic.page, step=1,
                                        key=f"coverage_page_{previous.correlation_id}")
        if selected_page != previous_diagnostic.page:
            result = _assistant().ask(st.session_state.last_question, page=int(selected_page))
            st.session_state.last_result = result
            _render_result(result)
            return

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

    st.session_state.last_question = question
    st.session_state.last_result = result
    _render_result(result)
    st.session_state.history.extend([("user", question), ("assistant", result.response.answer)])

