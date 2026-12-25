"""Business-user front end for the Knowledge Assistant (Databricks App, Streamlit). Uses on-behalf-of-user auth."""
import os

import streamlit as st
from databricks.sdk import WorkspaceClient

st.set_page_config(page_title="Lumen Assistant", layout="wide")
st.title("Lumen Knowledge Assistant")
st.caption("Synthetic demo for Halcyon Assurance Partners (fictional). Answers cite the knowledge base. No data is changed.")

w = WorkspaceClient()
endpoint = os.environ.get("LUMEN_KA_ENDPOINT", "lumen-ka-agent-dev")
if "history" not in st.session_state:
    st.session_state.history = []

for role, text in st.session_state.history:
    st.chat_message(role).markdown(text)

q = st.chat_input("Ask about engagements, CRR validations, rules or runbooks")
if q:
    st.chat_message("user").markdown(q)
    with st.spinner("Thinking..."):
        r = w.api_client.do("POST", f"/serving-endpoints/{endpoint}/invocations", body={"input": [{"role": "user", "content": q}]})
        text = r["output"][0]["content"][0]["text"]
    st.chat_message("assistant").markdown(text)
    st.session_state.history += [("user", q), ("assistant", text)]
