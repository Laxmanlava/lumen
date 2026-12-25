"""Skew diagnostics: find hot keys, then choose salting or AQE skew-join."""
from pyspark.sql import functions as F


def hot_keys(df, key: str, top: int = 20):
    stats = df.groupBy(key).count()
    p50 = stats.approxQuantile("count", [0.5], 0.01)[0]
    return stats.where(F.col("count") > 10 * p50).orderBy(F.desc("count")).limit(top)
