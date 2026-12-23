"""Unit tests for database connection configuration and credential handling."""

import asyncio
import importlib

import app
import pytest
from app.db import asyncpg_db, sqlalchemy_db

SPECIAL_PASSWORD = "p@ss//word#123?x=1"


def test_get_pool_passes_credentials_separately(monkeypatch):
    """get_pool() must pass credentials as kwargs so special chars are safe."""
    captured = {}

    async def fake_create_pool(**kwargs):
        captured.update(kwargs)
        return object()

    monkeypatch.setattr(asyncpg_db, "pgpool", None)
    monkeypatch.setattr(asyncpg_db, "ISTSOS_ADMIN", "admin")
    monkeypatch.setattr(asyncpg_db, "ISTSOS_ADMIN_PASSWORD", SPECIAL_PASSWORD)
    monkeypatch.setattr(asyncpg_db, "POSTGRES_HOST", "database")
    monkeypatch.setattr(asyncpg_db, "POSTGRES_PORT", "5432")
    monkeypatch.setattr(asyncpg_db, "POSTGRES_DB", "istsos")
    monkeypatch.setattr(asyncpg_db.asyncpg, "create_pool", fake_create_pool)

    asyncio.run(asyncpg_db.get_pool())

    assert "dsn" not in captured
    assert captured["host"] == "database"
    assert captured["port"] == 5432
    assert isinstance(captured["port"], int)
    assert captured["database"] == "istsos"
    assert captured["user"] == "admin"
    assert captured["password"] == SPECIAL_PASSWORD


def test_get_pool_w_requires_write_port(monkeypatch):
    """get_pool_w() must raise ValueError when POSTGRES_PORT_WRITE is unset."""
    monkeypatch.setattr(asyncpg_db, "pgpoolw", None)
    monkeypatch.setattr(asyncpg_db, "POSTGRES_PORT_WRITE", None)

    with pytest.raises(ValueError, match="POSTGRES_PORT_WRITE"):
        asyncio.run(asyncpg_db.get_pool_w())


def test_get_pool_w_passes_credentials_separately(monkeypatch):
    """get_pool_w() must pass credentials as kwargs and cast write port."""
    captured = {}

    async def fake_create_pool(**kwargs):
        captured.update(kwargs)
        return object()

    monkeypatch.setattr(asyncpg_db, "pgpoolw", None)
    monkeypatch.setattr(asyncpg_db, "ISTSOS_ADMIN", "admin")
    monkeypatch.setattr(asyncpg_db, "ISTSOS_ADMIN_PASSWORD", SPECIAL_PASSWORD)
    monkeypatch.setattr(asyncpg_db, "POSTGRES_HOST", "database")
    monkeypatch.setattr(asyncpg_db, "POSTGRES_PORT_WRITE", "5433")
    monkeypatch.setattr(asyncpg_db, "POSTGRES_DB", "istsos")
    monkeypatch.setattr(asyncpg_db.asyncpg, "create_pool", fake_create_pool)

    asyncio.run(asyncpg_db.get_pool_w())

    assert "dsn" not in captured
    assert captured["host"] == "database"
    assert captured["port"] == 5433
    assert isinstance(captured["port"], int)
    assert captured["database"] == "istsos"
    assert captured["user"] == "admin"
    assert captured["password"] == SPECIAL_PASSWORD


def test_sqlalchemy_dsn_preserves_special_password(monkeypatch):
    """sqlalchemy_db.dsn must preserve URL-reserved chars in the password."""
    monkeypatch.setattr(app, "ISTSOS_ADMIN_PASSWORD", SPECIAL_PASSWORD)
    monkeypatch.setattr(app, "ISTSOS_ADMIN", "admin")
    monkeypatch.setattr(app, "POSTGRES_HOST", "database")
    monkeypatch.setattr(app, "POSTGRES_PORT", "5432")
    monkeypatch.setattr(app, "POSTGRES_DB", "istsos")

    reloaded = importlib.reload(sqlalchemy_db)
    try:
        assert reloaded.dsn.drivername == "postgresql+asyncpg"
        assert reloaded.dsn.username == "admin"
        assert reloaded.dsn.password == SPECIAL_PASSWORD
        assert reloaded.dsn.host == "database"
        assert reloaded.dsn.port == 5432
        assert reloaded.dsn.database == "istsos"
    finally:
        monkeypatch.undo()
        importlib.reload(sqlalchemy_db)
