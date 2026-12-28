"""Unit tests for RBAC role validation and database role mapping."""

import pytest
from app.rbac_roles import (
    DB_ROLE_BY_RBAC_ROLE,
    VALID_RBAC_ROLES,
    get_db_role_for_rbac,
    validate_rbac_role,
)


@pytest.mark.parametrize("role", sorted(VALID_RBAC_ROLES))
def test_validate_rbac_role_accepts_all_valid_roles(role):
    """Every documented RBAC role must validate unchanged."""
    assert validate_rbac_role(role) == role


@pytest.mark.parametrize(
    ("raw_role", "expected"),
    [
        ("  Viewer ", "viewer"),
        ("EDITOR", "editor"),
        ("\tObs_Manager\n", "obs_manager"),
        ("  QC", "qc"),
    ],
)
def test_validate_rbac_role_normalizes_whitespace_and_case(raw_role, expected):
    """Role validation must strip whitespace and lowercase input."""
    assert validate_rbac_role(raw_role) == expected


@pytest.mark.parametrize("bad_role", ["", "   ", "admin", "superuser", "user"])
def test_validate_rbac_role_rejects_unknown_roles(bad_role):
    """Unsupported or empty roles must raise ValueError."""
    with pytest.raises(ValueError, match="Invalid role"):
        validate_rbac_role(bad_role)


@pytest.mark.parametrize(
    ("rbac_role", "expected_db_role"),
    sorted(DB_ROLE_BY_RBAC_ROLE.items()),
)
def test_get_db_role_for_rbac_maps_every_role(rbac_role, expected_db_role):
    """Each RBAC role must map to its configured PostgreSQL role."""
    assert get_db_role_for_rbac(rbac_role) == expected_db_role


def test_get_db_role_for_rbac_normalizes_input_and_rejects_invalid():
    """get_db_role_for_rbac must normalize valid input and reject invalid."""
    assert get_db_role_for_rbac("  Sensor ") == "sensor"
    with pytest.raises(ValueError, match="Invalid role"):
        get_db_role_for_rbac("unknown")
