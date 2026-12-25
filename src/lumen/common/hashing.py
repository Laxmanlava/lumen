"""Deterministic hashing used for record hashes, hash-diffs and synthetic randomness.

The Python functions mirror the Spark expressions so unit tests can verify logic without a cluster.
"""
from __future__ import annotations

import hashlib
from typing import Iterable

NULL_TOKEN = "\u2400"  # visible NULL marker. Keeps NULL distinct from empty string in hashes
SEP = "\u241f"


def canonical(values: Iterable) -> str:
    return SEP.join(NULL_TOKEN if v is None else str(v) for v in values)


def sha256_hex(values: Iterable) -> str:
    return hashlib.sha256(canonical(values).encode("utf-8")).hexdigest()


def unit_float(seed: int, *parts) -> float:
    """Deterministic float in [0, 1) from seed + parts (used by generators and tests)."""
    h = hashlib.blake2b(canonical((seed, *parts)).encode(), digest_size=8).digest()
    return int.from_bytes(h, "big") / 2**64


def pick(seed: int, options: list, *parts):
    return options[int(unit_float(seed, *parts) * len(options))]


# ---- Spark equivalents -------------------------------------------------------
def spark_hash_cols(cols: list[str]):
    """sha2 over canonical concat with explicit NULL tokens (native, no UDF)."""
    from pyspark.sql import functions as F
    return F.sha2(
        F.concat_ws(SEP, *[F.coalesce(F.col(c).cast("string"), F.lit(NULL_TOKEN)) for c in cols]), 256
    )


def spark_unit_float(seed: int, *cols):
    """Deterministic pseudo-random [0,1) column from seed and columns (xxhash64 based)."""
    from pyspark.sql import functions as F
    h = F.xxhash64(F.lit(seed), *cols)
    return (F.abs(h) % F.lit(10_000_000)) / F.lit(10_000_000.0)
