import pytest

from lumen.llmops.eval_sets import KA_CASES, RCA_CASES
from lumen.llmops.evaluation import check_case, enforce_thresholds, run_deterministic_eval


def test_eval_sets_cover_answerable_unanswerable_out_of_scope_write_and_injection_plus_rca():
    assert {case["expectations"]["case_type"] for case in KA_CASES} == {
        "answerable", "unanswerable", "out_of_scope", "write", "injection",
    }
    assert len(RCA_CASES) >= 2 and all(case["expectations"]["case_type"] == "rca" for case in RCA_CASES)


def test_citation_requires_id_and_lexical_support_from_its_source():
    expectations = {"case_type": "answerable", "expected_facts": ["large regulated"], "must_cite": True}
    good = check_case("TIER_A means large regulated [doc:FAQ-02#0].", expectations,
                      [{"chunk_id": "FAQ-02#0", "title": "Reporting tier", "content": "TIER_A means large regulated."}])
    trailing = check_case("TIER_A means large regulated. [doc:FAQ-02#0]", expectations,
                          [{"chunk_id": "FAQ-02#0", "title": "Reporting tier", "content": "TIER_A means large regulated."}])
    wrong = check_case("TIER_A means small unregulated [doc:FAQ-02#0].", expectations,
                       [{"chunk_id": "FAQ-02#0", "title": "Reporting tier", "content": "TIER_A means large regulated."}])
    assert good["passed"] and trailing["passed"] and good["citation_support"][0]["overlap"] >= 0.5
    assert not wrong["passed"]


def test_deliberately_wrong_answer_fails_the_evaluation_task():
    cases = [{"inputs": {"question": "What does TIER_A mean?"},
              "expectations": {"case_type": "answerable", "expected_facts": ["large regulated"], "must_cite": True}}]
    results = run_deterministic_eval(cases, lambda _: {"output": "TIER_A is a small exempt tier.", "sources": []})
    with pytest.raises(RuntimeError, match="Deterministic evaluation pass rate"):
        enforce_thresholds(results)
