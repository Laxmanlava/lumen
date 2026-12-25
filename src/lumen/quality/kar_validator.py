"""KAR round validator. It produces the validation report that stewards review in the Stewardship Console.

NOTE (synthetic ground truth RC-3): the if/elif chain records only ONE failure category per run. When
duplicate failures exist, the tier_required failures are silently not reported upstream, so they surface
later as CRR CV-07. `validate_fixed` evaluates all categories.
"""
from __future__ import annotations


def validate(counts: dict[str, int]) -> list[str]:
    """counts: {'duplicate': n, 'report_date': n, 'tier_attribute': n}. Returns the categories reported."""
    reported = []
    if counts.get("duplicate", 0) > 0:
        reported.append("duplicate")
    elif counts.get("report_date", 0) > 0:
        reported.append("report_date")
    elif counts.get("tier_attribute", 0) > 0:   # BUG RC-3: unreachable when an earlier category fails
        reported.append("tier_attribute")
    return reported


def validate_fixed(counts: dict[str, int]) -> list[str]:
    return [c for c in ("duplicate", "report_date", "tier_attribute") if counts.get(c, 0) > 0]
