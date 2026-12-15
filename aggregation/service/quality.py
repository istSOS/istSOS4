# Copyright 2025 SUPSI
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""resultQuality bitmasks.

Reads the quality of an observation (to decide whether it is accepted) and
builds the quality mask of an aggregate. A mask is made of 2-bit pairs, from
the lowest bits:

    pair 0        data state:    11 raw, 10 filled, 00 no data, 01 digital
    pairs 1..N    checks:        11 passed, 10 failed, 00 not executed, 01 unused
    pair N+1      human review:  11 passed, 10 failed, 00 none, 01 unused

N is the number of automatic checks (constraints) of the Datastream.
"""

from dataclasses import dataclass

PASSED = 0b11
FAILED = 0b10
NOT_EXECUTED = 0b00
UNUSED = 0b01

DATA_RAW = 0b11
DATA_FILLED = 0b10
DATA_NO_DATA = 0b00

MAX_CONSTRAINTS = 29  # data + 29 checks + human = 31 pairs, within a BIGINT

# Order used to find the worst check: failed, then not executed, then passed.
WORST_FIRST = {FAILED: 0, NOT_EXECUTED: 1, UNUSED: 1, PASSED: 2}


@dataclass(frozen=True)
class DecodedQuality:
    """Quality of one observation.

    valid   False if the value is not an integer mask fitting the checks.
    checks  pair of each automatic check.
    human   pair of the human review.
    level   0 not checked, 1 all checks failed, 2 mixed, 3 all checks passed.
    """

    valid: bool
    checks: tuple[int, ...]
    human: int
    level: int


def check_constraint_count(constraint_count: int) -> None:
    """Reject a number of checks the mask cannot hold."""
    if not 0 <= constraint_count <= MAX_CONSTRAINTS:
        raise ValueError(
            f"constraint_count must be between 0 and {MAX_CONSTRAINTS}"
        )


def mask_fits(mask: int, constraint_count: int) -> bool:
    """True if the mask has no bits beyond the data, check and human pairs."""
    return mask >= 0 and mask >> (2 * (constraint_count + 2)) == 0


def parse_mask(value) -> int | None:
    """Integer mask from an int or a numeric string; None if not convertible."""
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, str):
        text = value.strip()
        if text.lstrip("-").isdigit():
            return int(text)
    return None


def is_no_data(value) -> bool:
    """True for the mask 0, which QC writes for an observation without data
    (e.g. the 999.9 that qc_historical FILL_MISSING creates).

    Only 0 itself: istSOS2 codes such as 100 also have a 00 data pair.
    """
    return parse_mask(value) == 0


def check_level(checks: tuple[int, ...]) -> int:
    """Level 0-3 from the check pairs (unused pairs are ignored)."""
    statuses = {pair for pair in checks if pair != UNUSED}
    if not statuses or statuses == {NOT_EXECUTED}:
        return 0
    if statuses == {FAILED}:
        return 1
    if statuses == {PASSED}:
        return 3
    return 2


def decode(value, constraint_count: int) -> DecodedQuality:
    """Decode an observation resultQuality; a missing quality is level 0."""
    check_constraint_count(constraint_count)
    not_executed = (NOT_EXECUTED,) * constraint_count
    if value is None:
        return DecodedQuality(True, not_executed, NOT_EXECUTED, 0)
    mask = parse_mask(value)
    if mask is None or not mask_fits(mask, constraint_count):
        return DecodedQuality(False, not_executed, NOT_EXECUTED, 0)
    checks = tuple(
        (mask >> (2 * index)) & 0b11
        for index in range(1, constraint_count + 1)
    )
    human = (mask >> (2 * (constraint_count + 1))) & 0b11
    return DecodedQuality(True, checks, human, check_level(checks))


def is_accepted(
    quality: DecodedQuality, min_input_quality: int, ignore_quality: bool
) -> bool:
    """Human review wins; otherwise the level must reach min_input_quality."""
    if ignore_quality:
        return True
    if not quality.valid:
        return False
    if quality.human == PASSED:
        return True
    if quality.human == FAILED:
        return False
    return quality.level >= min_input_quality


def combine_checks(
    qualities: list[DecodedQuality], constraint_count: int
) -> tuple[int, ...]:
    """Worst pair of each check across the observations (invalid ones are skipped)."""
    check_constraint_count(constraint_count)
    combined = []
    for index in range(constraint_count):
        pairs = [
            quality.checks[index] for quality in qualities if quality.valid
        ]
        if not pairs:
            combined.append(NOT_EXECUTED)
            continue
        worst = min(pairs, key=lambda pair: WORST_FIRST[pair])
        combined.append(NOT_EXECUTED if worst == UNUSED else worst)
    return tuple(combined)


def build_mask(data_pair: int, checks: tuple[int, ...]) -> int:
    """Mask from a data pair and the check pairs; human review stays 00."""
    mask = data_pair
    for index, pair in enumerate(checks, start=1):
        mask |= pair << (2 * index)
    return mask
