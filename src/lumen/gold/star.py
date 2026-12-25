"""Gold star schema with broadcast joins to small dimensions and salted aggregation for skewed clients."""
from __future__ import annotations

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from lumen.synthetic.vocab import RANK_RATE


def build_dim_date(spark: SparkSession, cfg) -> None:
    spark.sql(f"""
      CREATE OR REPLACE TABLE {cfg.fq('gold', 'dim_date')} AS
      SELECT CAST(date_format(d, 'yyyyMMdd') AS INT) AS date_key, d AS date, year(d) AS year, quarter(d) AS quarter,
             month(d) AS month, date_format(d, 'EEEE') AS day_name, dayofweek(d) IN (1,7) AS is_weekend
      FROM (SELECT explode(sequence(DATE'2022-01-01', DATE'2027-12-31', INTERVAL 1 DAY)) AS d)""")


def build_fact_engagement_hours(spark: SparkSession, cfg) -> None:
    te = spark.table(cfg.fq("silver", "time_entry"))
    emp = spark.table(cfg.fq("silver", "dim_employee"))
    rate = spark.createDataFrame(list(RANK_RATE.items()), "rank string, std_rate double")
    # point-in-time join to SCD2 employee: rank valid on the work date
    emp_pit = emp.select("sk", "employee_id", "rank", "office_id", "valid_from", "valid_to")
    j = te.join(emp_pit, (te.employee_id == emp_pit.employee_id) &
                (F.to_timestamp(te.work_date) >= emp_pit.valid_from) &
                (F.to_timestamp(te.work_date) < emp_pit.valid_to), "left") \
            .join(F.broadcast(rate), "rank", "left")
    fact = j.select(
        te.time_entry_id, te.engagement_id, F.col("sk").alias("employee_sk"),
        F.date_format(te.work_date, "yyyyMMdd").cast("int").alias("date_key"),
        "hours", "billable", (F.col("hours") * F.col("std_rate")).alias("std_cost"), "office_id")
    fact.write.mode("overwrite").option("overwriteSchema", "true").clusterBy("engagement_id", "date_key") \
        .saveAsTable(cfg.fq("gold", "fact_engagement_hours"))


def build_engagement_summary(spark: SparkSession, cfg, salt_buckets: int = 16) -> None:
    """Two-stage salted aggregation: removes stragglers caused by mega-clients with 20x the hours."""
    f = spark.table(cfg.fq("gold", "fact_engagement_hours"))
    salted = f.withColumn("_salt", (F.abs(F.xxhash64("time_entry_id")) % salt_buckets).cast("int"))
    stage1 = salted.groupBy("engagement_id", "_salt").agg(F.sum("hours").alias("h"), F.sum("std_cost").alias("c"), F.count("*").alias("n"))
    stage2 = stage1.groupBy("engagement_id").agg(F.sum("h").alias("total_hours"), F.sum("c").alias("total_std_cost"), F.sum("n").alias("entries"))
    eng = spark.table(cfg.fq("silver", "engagement")).where("NOT _is_deleted")
    bill = spark.table(cfg.fq("silver", "billing_attribute"))
    out = eng.join(stage2, "engagement_id", "left").join(F.broadcast(bill.select("engagement_id", "fee_amount", "billing_category")), "engagement_id", "left") \
             .withColumn("realisation", F.round(F.col("fee_amount") / F.col("total_std_cost"), 4))
    out.write.mode("overwrite").option("overwriteSchema", "true").clusterBy("engagement_id").saveAsTable(cfg.fq("gold", "fact_engagement_snapshot"))
