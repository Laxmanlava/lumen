from pathlib import Path

import yaml

from lumen.agents.knowledge_assistant.corpus import FAQS
from lumen.llmops.eval_sets import KA_CASES


ROOT = Path(__file__).resolve().parents[1]


def test_faq_and_ka_eval_describe_actual_crr_membership():
    faq = next(answer for doc_id, _, answer in FAQS if doc_id == "FAQ-01").lower()
    eval_facts = " ".join(KA_CASES[0]["expectations"]["expected_facts"]).lower()
    assert "does not filter" in faq
    assert "quarantine is recorded separately" in faq
    assert "does not filter" in eval_facts
    assert "quality quarantine is recorded separately" in eval_facts
    assert "are excluded from the crr" not in faq


def test_evaluate_agents_job_passes_warehouse_id():
    jobs = yaml.safe_load((ROOT / "resources/jobs.yml").read_text(encoding="utf-8"))["resources"]["jobs"]
    task = next(task for task in jobs["lumen_e2e"]["tasks"] if task["task_key"] == "evaluate_agents")
    params = task["notebook_task"]["base_parameters"]
    assert params["warehouse_id"] == "${var.warehouse_id}"


def test_notebook_makes_registration_skip_visible():
    notebook = (ROOT / "notebooks/13_llmops_evaluate_register.py").read_text(encoding="utf-8")
    assert 'dbutils.widgets.text("warehouse_id", "")' in notebook
    assert 'Skipping RCA model registration: warehouse_id is empty.' in notebook
