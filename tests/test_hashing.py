from lumen.common.hashing import canonical, pick, sha256_hex, unit_float


def test_null_distinct_from_empty():
    assert sha256_hex(["a", None]) != sha256_hex(["a", ""])


def test_order_sensitive():
    assert sha256_hex(["a", "b"]) != sha256_hex(["b", "a"])


def test_deterministic_and_in_range():
    vals = [unit_float(42, "x", i) for i in range(1000)]
    assert vals == [unit_float(42, "x", i) for i in range(1000)]
    assert all(0 <= v < 1 for v in vals)
    assert 0.4 < sum(vals) / len(vals) < 0.6


def test_pick_and_canonical():
    assert pick(1, ["a", "b", "c"], 7) in {"a", "b", "c"}
    assert canonical([None, 1]).count("\u241f") == 1
