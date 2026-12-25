"""Spark-native deterministic synthetic data generator for Halcyon Assurance Partners (fictional).

Every column is a pure function of (seed, entity key, salt), via xxhash64. Results are reproducible on any
cluster size, with no driver-side loops. Defects for the RCA ground truth are injected at known rates.

Scale 1 gives about 20k clients, 60k audited entities, 120k engagements, 25k employees and about 6M time entries.
"""
from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from lumen.common.hashing import spark_unit_float as U
from lumen.synthetic import vocab as V

YEARS = [2024, 2025, 2026]


@dataclass(frozen=True)
class Sizes:
    clients: int
    entities: int
    employees: int
    time_entries_per_engagement: int = 50

    @classmethod
    def for_scale(cls, scale: float) -> "Sizes":
        return cls(clients=int(20_000 * scale), entities=int(60_000 * scale), employees=int(25_000 * scale))


def _arr(values):
    return F.array(*[F.lit(v) for v in values])


def _choice(values, u):
    return _arr(values)[(u * F.lit(len(values))).cast("int")]


class SyntheticAuditFirm:
    def __init__(self, spark: SparkSession, seed: int, scale: float = 1.0):
        self.spark, self.seed, self.sz = spark, seed, Sizes.for_scale(scale)

    # ---------------- ERA ----------------
    def clients(self) -> DataFrame:
        s = self.seed
        df = self.spark.range(self.sz.clients).withColumnRenamed("id", "n")
        return df.select(
            F.format_string("C-%06d", "n").alias("client_id"),
            F.concat_ws(" ", _choice(V.COMPANY_PREFIX, U(s, F.col("n"), F.lit("p"))),
                        _choice(V.COMPANY_PREFIX, U(s, F.col("n"), F.lit("p2"))),
                        _choice(V.COMPANY_SUFFIX, U(s, F.col("n"), F.lit("x")))).alias("client_name"),
            _choice(V.SEGMENTS, U(s, F.col("n"), F.lit("seg"))).alias("segment"),
            _choice(V.INDUSTRIES, U(s, F.col("n"), F.lit("ind"))).alias("industry"),
            F.when(U(s, F.col("n"), F.lit("reg")) < 0.25, "Y").otherwise("N").alias("regulated_issuer_flag"),
            (F.floor(U(s, F.col("n"), F.lit("risk")) * 5) + 1).cast("int").alias("risk_rating"),
            F.date_add(F.lit("2010-01-01"), (U(s, F.col("n"), F.lit("since")) * 5000).cast("int")).alias("client_since"),
        )

    def audited_entities(self) -> DataFrame:
        s, nc = self.seed, self.sz.clients
        df = self.spark.range(self.sz.entities).withColumnRenamed("id", "n")
        return df.select(
            F.format_string("AE-%07d", "n").alias("entity_id"),
            F.format_string("C-%06d", (F.col("n") % nc)).alias("client_id"),
            _choice(V.JURISDICTIONS, U(s, F.col("n"), F.lit("jur"))).alias("jurisdiction"),
            F.when(U(s, F.col("n"), F.lit("lst")) < 0.35, "LISTED").otherwise("UNLISTED").alias("listing_status"),
            _choice(["12-31", "03-31", "06-30", "09-30"], U(s, F.col("n"), F.lit("fye"))).alias("fye_mmdd"),
        )

    def employees(self) -> DataFrame:
        s = self.seed
        df = self.spark.range(self.sz.employees).withColumnRenamed("id", "n")
        rank_u = U(s, F.col("n"), F.lit("rank"))
        rank = (F.when(rank_u < 0.40, "Staff").when(rank_u < 0.65, "Senior").when(rank_u < 0.82, "Manager")
                .when(rank_u < 0.92, "Senior Manager").when(rank_u < 0.96, "Director").otherwise("Partner"))
        first = _choice(V.FIRST, U(s, F.col("n"), F.lit("fn")))
        last = _choice(V.LAST, U(s, F.col("n"), F.lit("ln")))
        return df.select(
            F.format_string("EMP-%06d", "n").alias("employee_id"),
            F.concat_ws(" ", first, last).alias("full_name"),
            F.lower(F.concat(first, F.lit("."), last, F.lit("."), F.col("n").cast("string"), F.lit("@halcyon.example"))).alias("email"),
            rank.alias("rank"),
            _choice(V.OFFICES, U(s, F.col("n"), F.lit("ofc"))).alias("office_id"),
            _choice(V.SERVICE_LINES, U(s, F.col("n"), F.lit("sl"))).alias("service_line"),
            F.when(U(s, F.col("n"), F.lit("act")) < 0.93, True).otherwise(False).alias("is_active"),
        )

    def engagements(self) -> DataFrame:
        """About 2 engagements per entity (subset of years). Partners drawn from Partner-rank employees."""
        s = self.seed
        ents = self.audited_entities().select("entity_id", "client_id", "fye_mmdd")
        years = self.spark.createDataFrame([(y,) for y in YEARS], "fiscal_year int")
        df = ents.crossJoin(years).where(U(s, F.col("entity_id"), F.col("fiscal_year"), F.lit("eng")) < 0.67)
        n_emp = self.sz.employees
        status_u = U(s, F.col("entity_id"), F.col("fiscal_year"), F.lit("st"))
        return df.select(
            F.concat(F.lit("E-"), F.substring(F.sha2(F.concat_ws("|", "entity_id", "fiscal_year"), 256), 1, 10)).alias("engagement_id"),
            "entity_id", "client_id", "fiscal_year",
            F.to_date(F.concat_ws("-", F.col("fiscal_year").cast("string"), F.col("fye_mmdd"))).alias("fiscal_year_end"),
            F.format_string("EMP-%06d", (U(s, F.col("entity_id"), F.lit("ptr")) * n_emp).cast("long")).alias("partner_id"),
            _choice(V.SERVICE_LINES, U(s, F.col("entity_id"), F.lit("esl"))).alias("service_line"),
            F.when(F.col("fiscal_year") < 2026, F.when(status_u < 0.9, "ISSUED").otherwise("ARCHIVED"))
             .otherwise(_choice(V.STATUSES[:5], status_u)).alias("status"),
            (F.round(U(s, F.col("entity_id"), F.col("fiscal_year"), F.lit("fee")) * 2_000_000 + 25_000, 2)).alias("budget_fee"),
        )

    def scope_period_selection(self, engagements: DataFrame) -> DataFrame:
        """CRR dataset year in scope per engagement. Injects 0.4% duplicate in-scope rows (CV-01)."""
        s = self.seed
        base = engagements.select("engagement_id", F.col("fiscal_year").alias("dataset_year"), F.lit(True).alias("in_scope"))
        dups = base.where(U(s, F.col("engagement_id"), F.lit("dup")) < 0.004)
        return base.unionByName(dups).withColumn(
            "selected_by", F.when(U(s, F.col("engagement_id"), F.lit("sb")) < 0.8, "RULE_ENGINE").otherwise("STEWARD"))

    def time_entries(self, engagements: DataFrame) -> DataFrame:
        """Large fact. Exploded per engagement with a skewed distribution (mega-clients get 20x hours)."""
        s, k, n_emp = self.seed, self.sz.time_entries_per_engagement, self.sz.employees
        e = engagements.select("engagement_id", "fiscal_year_end", "client_id")
        mult = F.when(U(s, F.col("client_id"), F.lit("mega")) < 0.01, 20).otherwise(1)
        e = e.withColumn("n_entries", (U(s, F.col("engagement_id"), F.lit("ne")) * k * 2 * mult).cast("int") + 1)
        x = e.withColumn("i", F.explode(F.sequence(F.lit(1), F.col("n_entries"))))
        hours = F.round(U(s, F.col("engagement_id"), F.col("i"), F.lit("h")) * 9.5 + 0.5, 1)
        return x.select(
            F.concat_ws("-", F.lit("T"), F.col("engagement_id"), F.col("i").cast("string")).alias("time_entry_id"),
            "engagement_id",
            F.format_string("EMP-%06d", (U(s, F.col("engagement_id"), F.col("i"), F.lit("emp")) * n_emp).cast("long")).alias("employee_id"),
            F.date_sub("fiscal_year_end", (U(s, F.col("engagement_id"), F.col("i"), F.lit("d")) * 300).cast("int")).alias("work_date"),
            # 0.1% invalid hours (>24) for DQ demonstrations
            F.when(U(s, F.col("engagement_id"), F.col("i"), F.lit("bad")) < 0.001, F.lit(30.0)).otherwise(hours).alias("hours"),
            F.when(U(s, F.col("engagement_id"), F.col("i"), F.lit("bill")) < 0.85, True).otherwise(False).alias("billable"),
        )

    # ---------------- KAR (Key Attribute Registry) ----------------
    def key_attribute_loads(self, load_dates=("2026-03-31", "2026-06-30", "2026-09-30", "2026-12-15")) -> DataFrame:
        """Append-only loads of regulatory attributes per entity.

        Ground truth RC-2: 1.2% of regulated entities have a NULL reporting_tier in the LATEST load
        (the source system emits NULL when the attribute is under review).
        """
        s = self.seed
        ents = self.audited_entities().join(self.clients().select("client_id", "regulated_issuer_flag"), "client_id")
        loads = self.spark.createDataFrame([(d,) for d in load_dates], "load_date string").withColumn("load_date", F.to_date("load_date"))
        latest = F.lit(max(load_dates)).cast("date")
        df = ents.crossJoin(loads)
        tier = F.when(F.col("regulated_issuer_flag") == "Y",
                      _choice(V.TIERS_REGULATED, U(s, F.col("entity_id"), F.lit("tier")))).otherwise(F.lit("EXEMPT"))
        rc2 = (F.col("regulated_issuer_flag") == "Y") & (F.col("load_date") == latest) & (U(s, F.col("entity_id"), F.lit("rc2")) < 0.012)
        return df.select(
            "entity_id", "load_date",
            F.when(rc2, F.lit(None).cast("string")).otherwise(tier).alias("reporting_tier"),
            "regulated_issuer_flag",
            F.date_sub("load_date", 1).alias("report_date"),
            F.lit("KAR_FEED").alias("feed"),
        )

    # ---------------- ORBIT ----------------
    def billing_attributes(self, engagements: DataFrame) -> DataFrame:
        """ORBIT carries a fallback_reporting_tier that the CRR combine SHOULD use when KAR is NULL."""
        s = self.seed
        kar_tier = self.key_attribute_loads().where("load_date = '2026-03-31'").select("entity_id", F.col("reporting_tier").alias("t0"))
        return engagements.join(kar_tier, "entity_id", "left").select(
            "engagement_id",
            _choice(V.BILLING_CATEGORIES, U(s, F.col("engagement_id"), F.lit("bc"))).alias("billing_category"),
            F.col("t0").alias("fallback_reporting_tier"),
            F.round(F.col("budget_fee") * (0.8 + U(s, F.col("engagement_id"), F.lit("fx")) * 0.4), 2).alias("fee_amount"),
            F.lit("USD").alias("currency"),
        )

    # ---------------- LINKS ----------------
    def entity_linkage(self) -> DataFrame:
        s = self.seed
        return self.audited_entities().select(
            "entity_id", "client_id",
            F.round(F.when(U(s, F.col("entity_id"), F.lit("lowc")) < 0.02, U(s, F.col("entity_id"), F.lit("c1")) * 0.79)
                    .otherwise(0.8 + U(s, F.col("entity_id"), F.lit("c2")) * 0.2), 4).alias("match_confidence"),
            F.lit("links-matcher-v3.2").alias("model_version"),
        )

    # ---------------- Stewardship ----------------
    def stewardship_changes(self) -> DataFrame:
        """Ground truth RC-1: 0.8% of regulated entities get a ManualOverride that sets reporting_tier to NULL
        ("clear for re-review"). The silver apply wrongly applies NULL instead of ignoring it."""
        s = self.seed
        ents = self.audited_entities().join(self.clients().select("client_id", "regulated_issuer_flag"), "client_id")
        rc1 = ents.where((F.col("regulated_issuer_flag") == "Y") & (U(s, F.col("entity_id"), F.lit("rc1")) < 0.008))
        benign = ents.where((U(s, F.col("entity_id"), F.lit("ben")) < 0.01) & (U(s, F.col("entity_id"), F.lit("rc1")) >= 0.008))
        def shape(df, process_type, new_value):
            return df.select(
                F.concat(F.lit("CHG-"), F.substring(F.sha2(F.concat_ws("|", "entity_id", F.lit(process_type)), 256), 1, 12)).alias("change_id"),
                F.lit("KAR").alias("app"), F.lit("key_attribute").alias("table_name"), "entity_id",
                F.lit("reporting_tier").alias("column_name"),
                new_value.alias("new_value"),
                F.lit(process_type).alias("process_type"),
                F.format_string("STEWARD-%03d", (U(s, F.col("entity_id"), F.lit("stw")) * 40).cast("int")).alias("steward_id"),
                F.to_timestamp(F.lit("2026-12-16 10:00:00")).alias("changed_at"),
            )
        return shape(rc1, "ManualOverride", F.lit(None).cast("string")).unionByName(
            shape(benign.where("regulated_issuer_flag = 'Y'"), "Correction", F.lit("TIER_B")))

    def generate_all(self) -> dict[str, DataFrame]:
        eng = self.engagements()
        return {
            "era_client": self.clients(),
            "era_audited_entity": self.audited_entities(),
            "era_employee": self.employees(),
            "era_engagement": eng,
            "era_scope_period_selection": self.scope_period_selection(eng),
            "era_time_entry": self.time_entries(eng),
            "kar_key_attribute": self.key_attribute_loads(),
            "orbit_billing_attribute": self.billing_attributes(eng),
            "links_entity_linkage": self.entity_linkage(),
            "stewardship_change_log": self.stewardship_changes(),
        }
