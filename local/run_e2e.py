"""Local end-to-end verification: real Lumen CRR/stewardship/validator/RCA code on local Spark, synthetic fixtures, mock LLM."""
import json, os, shutil, sys, tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
os.environ["LUMEN_LLM_MODE"] = "mock"
os.environ.setdefault("MLFLOW_TRACKING_URI", "sqlite:///" + tempfile.gettempdir() + "/lumen_mlflow.db")
os.environ.setdefault("MLFLOW_ENABLE_ASYNC_TRACE_LOGGING", "false")
os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")

from pyspark.sql import SparkSession, functions as F
from langgraph.checkpoint.memory import MemorySaver
from lumen.agents.llm import TokenBudget
from lumen.agents.rca.graph import build_graph, resume_investigation, run_investigation
from lumen.agents.rca.nodes import RCANodes
from lumen.agents.tools import LumenTools
from lumen.evidence.ledger import Ledger, verify
from lumen.gold import crr
from lumen.quality import kar_validator as kv
from lumen.silver import stewardship_apply as stw

CAT = "spark_catalog"

class Cfg:
    def fq(self, schema, table):
        return f"{CAT}.{schema}.{table}"

class Backend:
    def __init__(self, spark):
        self.spark = spark
    def sql(self, q):
        q = q.replace("system.access.table_lineage", "declared_lineage")  # no Unity Catalog locally
        return [r.asDict(recursive=True) for r in self.spark.sql(q).limit(200).collect()]

def save(df, schema, table):
    df.write.mode("overwrite").saveAsTable(f"{CAT}.{schema}.{table}")

def fixtures(spark):
    """Cohorts by entity id: 0-19 override+fallback, 20-29 override no fallback, 30-69 KAR NULL+fallback, 70-79 truly missing, 80-199 clean."""
    ids = range(200)
    mk = spark.createDataFrame
    eng = mk([(f"G{i}", f"E{i}", f"C{i}", 2026, "2026-06-30", "AUDIT", False) for i in ids],
             "engagement_id string, entity_id string, client_id string, dataset_year int, fiscal_year_end string, service_line string, _is_deleted boolean")
    save(eng.withColumn("fiscal_year_end", F.to_date("fiscal_year_end")), "silver", "engagement")
    save(mk([(f"G{i}", True) for i in ids], "engagement_id string, in_scope boolean"), "silver", "scope_period_selection")
    save(mk([(f"C{i}", "Y", True) for i in ids], "client_id string, regulated_issuer_flag string, is_current boolean"), "silver", "dim_client")
    save(mk([(f"E{i}", 0.95) for i in ids], "entity_id string, match_confidence double"), "silver", "entity_linkage")
    save(mk([(f"G{i}", "STD", None if 20 <= i < 30 or 70 <= i < 80 else "TIER1") for i in ids],
            "engagement_id string, billing_category string, fallback_reporting_tier string"), "silver", "billing_attribute")
    kar = mk([(f"E{i}", None if 30 <= i < 80 else "TIER1", "Y") for i in ids], "entity_id string, reporting_tier string, regulated_issuer_flag string")
    chg = mk([(f"E{i}", "reporting_tier", None, "ManualOverride", "STEWARD-001") for i in range(30)],
             "entity_id string, column_name string, new_value string, process_type string, steward_id string")
    save(chg, "silver", "stewardship_change_log")
    save(kar.withColumn("load_date", F.lit("2026-12-15")), "silver", "key_attribute_history")
    save(mk([("silver.key_attribute_current", "gold.crr_submission"), ("silver.billing_attribute", "gold.crr_submission")],
            "source_table_full_name string, target_table_full_name string"), "gold", "lineage_seed")
    spark.table(f"{CAT}.gold.lineage_seed").selectExpr("source_table_full_name", f"concat('{CAT}.', target_table_full_name) target_table_full_name").createOrReplaceTempView("declared_lineage")
    return kar, chg

def quarantine(rows):
    """FinCore360 control: every input row is either accepted or quarantined with a reason."""
    ok, bad, seen = [], [], set()
    for r in rows:
        reason = "duplicate" if r["id"] in seen else "negative_hours" if r["hours"] < 0 else "orphan_engagement" if not r["eng"] else None
        seen.add(r["id"])
        (bad if reason else ok).append({**r, "reason": reason})
    return ok, bad

def main():
    tmp = tempfile.mkdtemp()
    spark = (SparkSession.builder.master("local[2]").appName("lumen-e2e").config("spark.sql.warehouse.dir", tmp)
             .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "2").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    for s in ("silver", "gold", "quality"):
        spark.sql(f"CREATE DATABASE IF NOT EXISTS {s}")
    ev, cfg = Ledger(), Cfg()
    kar, chg = fixtures(spark)

    # Counterfactual matrix: which fix removes which CV-07 failures (deterministic, no LLM involved)
    results = {}
    for name, apply_fn, fixed_combine in [("baseline", stw.apply_changes, False), ("fix_rc1", stw.apply_changes_fixed, False),
                                          ("fix_rc2", stw.apply_changes, True), ("fix_both", stw.apply_changes_fixed, True)]:
        save(apply_fn(kar, chg), "silver", "key_attribute_current")
        results[name] = crr.run_crr(spark, cfg, name, fixed=fixed_combine)["CV-07"]
    for name, exp in {"baseline": 80, "fix_rc1": 50, "fix_rc2": 20, "fix_both": 10}.items():
        ev.check(f"CV-07 failures: {name}", exp, results[name])
    counts = {"duplicate": 3, "tier_attribute": 5}
    ev.check("RC-3 buggy validator hides tier failures", ["duplicate"], kv.validate(counts))
    ev.check("RC-3 fixed validator reports all", ["duplicate", "tier_attribute"], kv.validate_fixed(counts))

    rows = [{"id": 1, "eng": "G1", "hours": 8}, {"id": 1, "eng": "G1", "hours": 8}, {"id": 2, "eng": "G2", "hours": -1},
            {"id": 3, "eng": None, "hours": 4}, {"id": 4, "eng": "G4", "hours": 6}]
    ok, bad = quarantine(rows)
    ev.check("row reconciliation: input = accepted + quarantined", len(rows), len(ok) + len(bad))
    ev.check("quarantine reasons", ["duplicate", "negative_hours", "orphan_engagement"], [r["reason"] for r in bad])
    ev.check("accepted hours total", 14, sum(r["hours"] for r in ok))

    # Agent workflow on the buggy state, with human approval gate
    save(stw.apply_changes(kar, chg), "silver", "key_attribute_current")
    crr.run_crr(spark, cfg, "incident")
    save(spark.createDataFrame([("DQ-TIER", "gold.crr_submission", "completeness", "critical", 200, 80)],
         "rule_id string, table_name string, category string, severity string, total int, failed int")
         .withColumn("evaluated_at", F.current_timestamp()), "quality", "dq_results")
    report = ""
    for decision in ("reject", "approve"):
        written = []
        graph = build_graph(RCANodes(LumenTools(Backend(spark), CAT), TokenBudget(10**6), written.append), checkpointer=MemorySaver())
        state, conf = run_investigation(graph, f"INC-{decision}", "CV-07 failed")
        ev.check(f"{decision}: graph pauses for human", True, "__interrupt__" in state)
        ev.check(f"{decision}: nothing written before decision", 0, len(written))
        final = resume_investigation(graph, conf, {"decision": decision, "reviewer": "local-reviewer"})
        ev.check(f"{decision}: proposals written", decision == "approve", len(written) > 0)
        report = final["report"]

    tampered = json.loads(json.dumps(ev.items, default=str))
    tampered[0]["actual"] = 0
    detected = not verify(tampered, ev.head)
    ev.check("tampering with evidence is detected", True, detected)

    out = ROOT / "evidence"
    out.mkdir(exist_ok=True)
    failed = [i for i in ev.items if not i["passed"]]
    (out / "ledger.json").write_text(json.dumps({"head": ev.head, "items": ev.items}, indent=1, default=str))
    (out / "rca_report_mock.md").write_text(report)
    (out / "VERIFICATION.md").write_text(
        f"# Verification: {len(ev.items)-len(failed)}/{len(ev.items)} checks passed\n\nChain head: `{ev.head}`\n\n"
        "| ID | Claim | Expected | Actual | Result |\n|---|---|---|---|---|\n" +
        "".join(f"| {i['id']} | {i['claim']} | {i['expected']} | {i['actual']} | {'PASS' if i['passed'] else 'FAIL'} |\n" for i in ev.items) +
        "\n**Scope:** local Spark, synthetic fixtures, mock LLM (agent findings are canned; only the workflow and approval gate are tested). "
        "Lineage is declared, not Unity Catalog. Databricks deployment, Delta/CDC, streaming, ML, live LLM quality and RAG quality are NOT verified here.\n")
    print((out / "VERIFICATION.md").read_text())
    spark.stop(); shutil.rmtree(tmp, ignore_errors=True)
    return 1 if failed else 0

if __name__ == "__main__":
    sys.exit(main())
