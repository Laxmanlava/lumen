from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]


def test_notebook_persists_paused_state_and_requires_real_decision():
    notebook = (ROOT / "notebooks/12_rca_multi_agent.py").read_text(encoding="utf-8")
    assert 'dbutils.widgets.text("decision", "")' in notebook
    assert "approval_store.save_pending(spark, cfg, incident_id, state)" in notebook
    assert "SELECT current_user() AS reviewer" in notebook
    assert "is_account_group_member('lumen-stewards')" in notebook
    assert 'if status == "DECIDED_APPROVE":' in notebook
    assert '"STEWARD-007"' not in notebook


def test_persisted_approval_state_has_a_pending_status_and_a_decision_transition():
    source = (ROOT / "src/lumen/agents/rca/approval_store.py").read_text(encoding="utf-8")
    assert 'F.lit("PENDING")' in source
    assert '"DECIDED_APPROVE"' in source and '"DECIDED_REJECT"' in source
    assert "reviewer.strip()" in source
