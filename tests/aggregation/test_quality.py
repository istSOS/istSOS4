import pytest
from service import quality as q


def mask(data, checks=(), human=q.NOT_EXECUTED):
    value = q.build_mask(data, tuple(checks))
    return value | (human << (2 * (len(checks) + 1)))


def test_missing_quality_is_level_zero():
    decoded = q.decode(None, 2)
    assert decoded.valid and decoded.level == 0
    assert decoded.checks == (q.NOT_EXECUTED, q.NOT_EXECUTED)


@pytest.mark.parametrize("value", ["abc", "", "1.5", 3.0, True, -1, "-3"])
def test_unreadable_quality_is_invalid(value):
    assert not q.decode(value, 1).valid


def test_mask_with_bits_beyond_the_checks_is_invalid():
    # 0 checks: data + human = 2 pairs = 4 bits; 16 needs a fifth bit.
    assert not q.decode(16, 0).valid
    assert q.decode(15, 0).valid


def test_string_and_int_are_equivalent():
    assert q.decode("1007", 3) == q.decode(1007, 3)


def test_example_from_the_client_documentation():
    # 3 checks, mask 0b1111101111: human 11, checks 11 10 11, data 11.
    decoded = q.decode(1007, 3)
    assert decoded.checks == (q.PASSED, q.FAILED, q.PASSED)
    assert decoded.human == q.PASSED
    assert decoded.level == 2


@pytest.mark.parametrize(
    "checks, level",
    [
        ((), 0),
        ((q.NOT_EXECUTED, q.NOT_EXECUTED), 0),
        ((q.FAILED, q.FAILED), 1),
        ((q.PASSED, q.FAILED), 2),
        ((q.PASSED, q.NOT_EXECUTED), 2),
        ((q.FAILED, q.NOT_EXECUTED), 2),
        ((q.PASSED, q.PASSED), 3),
        ((q.PASSED, q.UNUSED), 3),
    ],
)
def test_check_level(checks, level):
    assert q.check_level(checks) == level


def test_threshold_on_the_automatic_level():
    good = q.decode(mask(q.DATA_RAW, [q.PASSED, q.PASSED]), 2)
    mixed = q.decode(mask(q.DATA_RAW, [q.PASSED, q.FAILED]), 2)
    assert q.is_accepted(good, 3, False)
    assert not q.is_accepted(mixed, 3, False)
    assert q.is_accepted(mixed, 2, False)


def test_human_review_wins():
    failed_checks_human_ok = q.decode(
        mask(q.DATA_RAW, [q.FAILED], q.PASSED), 1
    )
    passed_checks_human_ko = q.decode(
        mask(q.DATA_RAW, [q.PASSED], q.FAILED), 1
    )
    assert q.is_accepted(failed_checks_human_ok, 3, False)
    assert not q.is_accepted(passed_checks_human_ko, 0, False)


def test_invalid_quality_is_rejected_unless_ignored():
    invalid = q.decode("abc", 1)
    assert not q.is_accepted(invalid, 0, False)
    assert q.is_accepted(invalid, 3, True)


def test_combine_takes_the_worst_pair_of_each_check():
    a = q.decode(mask(q.DATA_RAW, [q.PASSED, q.PASSED, q.PASSED]), 3)
    b = q.decode(mask(q.DATA_RAW, [q.FAILED, q.NOT_EXECUTED, q.PASSED]), 3)
    assert q.combine_checks([a, b], 3) == (q.FAILED, q.NOT_EXECUTED, q.PASSED)


def test_combine_without_observations_is_not_executed():
    assert q.combine_checks([], 2) == (q.NOT_EXECUTED, q.NOT_EXECUTED)


def test_build_mask():
    assert q.build_mask(q.DATA_FILLED, ()) == 2
    assert q.build_mask(q.DATA_RAW, (q.FAILED, q.PASSED)) == 0b111011
