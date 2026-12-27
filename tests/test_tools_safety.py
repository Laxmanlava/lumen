import pytest

from lumen.agents.tools import LumenTools, _safe, strip_ground_truth_hints, validate_readonly


@pytest.mark.parametrize("q", ["SELECT 1", "SELECT 1;", "with x as (select 1) select * from x", "DESCRIBE t"])
def test_readonly_ok(q):
    validate_readonly(q)


@pytest.mark.parametrize("q", ["DELETE FROM t", "select 1; drop table t", "UPDATE t SET a=1",
                               "select * from t where x in (select 1) union all select 1 from t; merge into t",
                               "SELECT 1;;"])
def test_readonly_blocked(q):
    with pytest.raises(PermissionError):
        validate_readonly(q)


def test_safe_identifier():
    assert _safe("CV-07") == "CV-07"
    with pytest.raises(ValueError):
        _safe("x' OR '1'='1")


def test_proposal_writer_requires_explicit_approval_and_reviewer():
    tools = LumenTools(backend=None, catalog="c")
    written = []
    with pytest.raises(TypeError):
        tools.propose_fix("INC-1", "RC-1", "summary", "sql", "code", 0.8, [], writer=written.append)
    with pytest.raises(PermissionError):
        tools.propose_fix("INC-1", "RC-1", "summary", "sql", "code", 0.8, [],
                          decision="reject", reviewer="steward", writer=written.append)
    assert not written
    proposal_id = tools.propose_fix("INC-1", "RC-1", "summary", "sql", "code", 0.8, [],
                                    decision="approve", reviewer="steward", writer=written.append)
    assert written[0]["proposal_id"] == proposal_id and written[0]["reviewed_by"] == "steward"


def test_hint_stripping_removes_labels_but_keeps_code():
    t = LumenTools(backend=None, catalog="c")
    src = t.read_code_artifact("gold/crr.py")
    assert "BUG" not in src and "RC-2" not in src and "ground truth" not in src
    assert "fallback_reporting_tier" in src
    assert "BUG" in t.read_code_artifact("gold/crr.py", strip_hints=False)


def test_code_root_escape_blocked():
    with pytest.raises(PermissionError):
        LumenTools(None, "c").read_code_artifact("../../etc/passwd")


def test_strip_inline():
    assert "BUG" not in strip_ground_truth_hints("x = 1  # BUG RC-9: bad\ny = 2")
