"""SCD2 behaviour on a real Spark session (run on Databricks or with Databricks Connect)."""
import pytest

pytestmark = pytest.mark.spark


def test_scd2_close_and_insert(spark_session=None):
    import os
    tgt = os.environ.get("LUMEN_TEST_TABLE")
    if not tgt:
        pytest.skip("set LUMEN_TEST_TABLE to a disposable table name to run Spark tests")
    pytest.importorskip("pyspark")
    from lumen.common.spark import get_spark
    from lumen.silver.scd import scd2_integrity, scd2_merge
    spark = get_spark()
    v1 = spark.createDataFrame([("C1", "A"), ("C2", "B")], "client_id string, segment string")
    scd2_merge(spark, v1, tgt, ["client_id"], ["segment"])
    v2 = spark.createDataFrame([("C1", "Z"), ("C2", "B")], "client_id string, segment string")
    m = scd2_merge(spark, v2, tgt, ["client_id"], ["segment"])
    assert m["inserted"] == 1 and m["closed"] == 1
    assert scd2_integrity(spark, tgt, ["client_id"]).count() == 0
