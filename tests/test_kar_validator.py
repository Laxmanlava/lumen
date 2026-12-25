from lumen.quality.kar_validator import validate, validate_fixed


def test_bug_rc3_masks_tier_attribute():
    counts = {"duplicate": 3, "report_date": 0, "tier_attribute": 120}
    assert validate(counts) == ["duplicate"]                     # defect reproduced
    assert validate_fixed(counts) == ["duplicate", "tier_attribute"]


def test_all_clear():
    assert validate({}) == [] == validate_fixed({})
