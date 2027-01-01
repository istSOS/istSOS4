"""Unit tests for JWT helpers, auth connections, and user authentication."""

import asyncio
import base64
from datetime import datetime, timedelta, timezone

import asyncpg
import jwt
import pytest
from app import oauth
from fastapi import HTTPException
from jwt.exceptions import InvalidTokenError

TEST_SECRET = "test-secret-key-with-at-least-32-bytes"


class _FakeAcquire:
    """Async context manager yielding a fake database connection."""

    def __init__(self, connection):
        self._connection = connection

    async def __aenter__(self):
        return self._connection

    async def __aexit__(self, exc_type, exc, tb):
        return False


class _FakePool:  # pylint: disable=too-few-public-methods
    """Minimal asyncpg pool stub returning a preconfigured connection."""

    def __init__(self, connection):
        self._connection = connection

    def acquire(self):
        """Return an async context manager yielding the fake connection."""
        return _FakeAcquire(self._connection)


class _FakeConnection:
    """Minimal asyncpg connection stub returning a preconfigured row."""

    def __init__(self, row):
        self._row = row
        self.closed = False

    async def fetchrow(self, query, *args):
        """Return the preconfigured row regardless of query."""
        del query, args
        return self._row

    async def close(self):
        """Mark the fake connection as closed."""
        self.closed = True


def test_create_and_decode_access_token_roundtrip(monkeypatch):
    """create_access_token must encode claims and exp decodable by decode_token."""
    monkeypatch.setattr(oauth, "SECRET_KEY", TEST_SECRET)
    monkeypatch.setattr(oauth, "ALGORITHM", "HS256")
    monkeypatch.setattr(oauth, "ACCESS_TOKEN_EXPIRE_MINUTES", 10)

    token, exp_ts = oauth.create_access_token({"sub": "alice", "role": "editor"})
    decoded = oauth.decode_token(token)

    assert decoded["sub"] == "alice"
    assert decoded["role"] == "editor"
    assert decoded["exp"] == exp_ts
    assert isinstance(exp_ts, int)


def test_create_refresh_token_keeps_only_sub_and_role(monkeypatch):
    """create_refresh_token must copy sub and role and drop extra claims."""
    monkeypatch.setattr(oauth, "SECRET_KEY", TEST_SECRET)
    monkeypatch.setattr(oauth, "ALGORITHM", "HS256")

    token, _ = oauth.create_refresh_token(
        {"sub": "bob", "role": "viewer", "extra": "ignored"}
    )
    decoded = oauth.decode_token(token)

    assert decoded["sub"] == "bob"
    assert decoded["role"] == "viewer"
    assert "extra" not in decoded


def test_decode_token_rejects_tampered_and_expired_tokens(monkeypatch):
    """decode_token must raise InvalidTokenError for bad, tampered, or expired JWTs."""
    monkeypatch.setattr(oauth, "SECRET_KEY", TEST_SECRET)
    monkeypatch.setattr(oauth, "ALGORITHM", "HS256")

    with pytest.raises(InvalidTokenError):
        oauth.decode_token("not.a.valid.jwt")

    wrong_secret_token = jwt.encode(
        {
            "sub": "alice",
            "exp": datetime.now(timezone.utc) + timedelta(minutes=5),
        },
        "wrong-secret-key-with-at-least-32-bytes",
        algorithm="HS256",
    )
    with pytest.raises(InvalidTokenError):
        oauth.decode_token(wrong_secret_token)

    valid_token, _ = oauth.create_access_token({"sub": "alice", "role": "viewer"})
    header, _, signature = valid_token.split(".")
    tampered_payload = (
        base64.urlsafe_b64encode(b'{"sub":"admin","role":"editor"}')
        .rstrip(b"=")
        .decode("ascii")
    )
    with pytest.raises(InvalidTokenError):
        oauth.decode_token(f"{header}.{tampered_payload}.{signature}")

    expired = jwt.encode(
        {
            "sub": "alice",
            "exp": datetime.now(timezone.utc) - timedelta(minutes=5),
        },
        TEST_SECRET,
        algorithm="HS256",
    )
    with pytest.raises(InvalidTokenError):
        oauth.decode_token(expired)


def test_get_current_user_returns_db_user(monkeypatch):
    """get_current_user must return the user record when token and DB match."""
    monkeypatch.setattr(oauth, "SECRET_KEY", TEST_SECRET)
    monkeypatch.setattr(oauth, "ALGORITHM", "HS256")
    monkeypatch.setattr(oauth, "REDIS", 0)

    expected = {"id": 1, "username": "alice", "role": "editor", "uri": "u/1"}

    async def fake_get_user(username):
        assert username == "alice"
        return expected

    monkeypatch.setattr(oauth, "get_user_from_db", fake_get_user)
    token, _ = oauth.create_access_token({"sub": "alice", "role": "editor"})

    user = asyncio.run(oauth.get_current_user(token=token))
    assert user == expected


def test_get_current_user_rejects_revoked_redis_token(monkeypatch):
    """get_current_user must return 401 when REDIS is enabled and token exists."""

    class _FakeRedis:  # pylint: disable=too-few-public-methods
        @staticmethod
        def get(key):
            """Simulate a revoked token entry in Redis."""
            return "revoked" if key else None

    monkeypatch.setattr(oauth, "REDIS", 1)
    monkeypatch.setattr(oauth, "redis", _FakeRedis())

    with pytest.raises(HTTPException) as exc_info:
        asyncio.run(oauth.get_current_user(token="some-token"))

    assert exc_info.value.status_code == 401
    assert exc_info.value.detail == "Token has been revoked"


def test_get_current_user_rejects_invalid_token_and_missing_user(monkeypatch):
    """get_current_user must raise 401 for bad JWTs or unknown DB users."""
    monkeypatch.setattr(oauth, "SECRET_KEY", TEST_SECRET)
    monkeypatch.setattr(oauth, "ALGORITHM", "HS256")
    monkeypatch.setattr(oauth, "REDIS", 0)

    with pytest.raises(HTTPException) as bad_exc:
        asyncio.run(oauth.get_current_user(token="bad-token"))
    assert bad_exc.value.status_code == 401

    async def fake_missing_user(username):
        del username

    monkeypatch.setattr(oauth, "get_user_from_db", fake_missing_user)
    token, _ = oauth.create_access_token({"sub": "ghost", "role": "viewer"})

    with pytest.raises(HTTPException) as missing_exc:
        asyncio.run(oauth.get_current_user(token=token))
    assert missing_exc.value.status_code == 401


def test_get_user_from_db_found_and_not_found(monkeypatch):
    """get_user_from_db must map found rows to dict and return None if absent."""
    row = {"id": 7, "username": "alice", "role": "qc", "uri": "Users(7)"}

    async def fake_pool_found():
        return _FakePool(_FakeConnection(row))

    monkeypatch.setattr(oauth, "get_pool", fake_pool_found)
    assert asyncio.run(oauth.get_user_from_db("alice")) == row

    async def fake_pool_empty():
        return _FakePool(_FakeConnection(None))

    monkeypatch.setattr(oauth, "get_pool", fake_pool_empty)
    assert asyncio.run(oauth.get_user_from_db("nobody")) is None


def test_get_auth_connection_closes_on_success_and_yields_none_on_bad_pw(
    monkeypatch,
):
    """get_auth_connection must close connection on exit and yield None on 28P01."""
    fake_conn = _FakeConnection(None)

    async def fake_connect(**kwargs):
        assert kwargs["user"] == "alice"
        assert kwargs["password"] == "secret"
        return fake_conn

    monkeypatch.setattr(oauth.asyncpg, "connect", fake_connect)

    async def run_success():
        async with oauth.get_auth_connection("alice", "secret") as conn:
            assert conn is fake_conn

    asyncio.run(run_success())
    assert fake_conn.closed is True

    async def fake_bad_pw(**kwargs):
        del kwargs
        raise asyncpg.InvalidPasswordError("invalid password")

    monkeypatch.setattr(oauth.asyncpg, "connect", fake_bad_pw)

    async def run_bad_pw():
        async with oauth.get_auth_connection("alice", "wrong") as conn:
            assert conn is None

    asyncio.run(run_bad_pw())


@pytest.mark.parametrize(
    "exc_cls",
    [
        asyncpg.TooManyConnectionsError,
        asyncpg.PostgresConnectionError,
        asyncpg.PostgresError,
    ],
)
def test_get_auth_connection_maps_db_errors_to_503(monkeypatch, exc_cls):
    """Transient PostgreSQL errors during auth must surface as HTTP 503."""

    async def fake_connect_error(**kwargs):
        del kwargs
        raise exc_cls("db error")

    monkeypatch.setattr(oauth.asyncpg, "connect", fake_connect_error)

    async def run_error():
        async with oauth.get_auth_connection("alice", "secret"):
            pass

    with pytest.raises(HTTPException) as exc_info:
        asyncio.run(run_error())
    assert exc_info.value.status_code == 503


def test_authenticate_user_success_bad_password_and_missing_user(monkeypatch):
    """authenticate_user must return claims on match and None on failure."""
    fake_auth_conn = _FakeConnection(None)

    async def fake_connect(**kwargs):
        del kwargs
        return fake_auth_conn

    async def fake_pool_with_role():
        return _FakePool(_FakeConnection({"role": "editor"}))

    monkeypatch.setattr(oauth.asyncpg, "connect", fake_connect)
    monkeypatch.setattr(oauth, "get_pool", fake_pool_with_role)

    assert asyncio.run(oauth.authenticate_user("alice", "pw")) == {
        "sub": "alice",
        "role": "editor",
    }
    assert fake_auth_conn.closed is True

    async def fake_pool_no_user():
        return _FakePool(_FakeConnection(None))

    monkeypatch.setattr(oauth, "get_pool", fake_pool_no_user)
    assert asyncio.run(oauth.authenticate_user("alice", "pw")) is None

    async def fake_pool_should_not_be_called():
        pytest.fail("get_pool should not be called when password is invalid")

    async def fake_bad_pw(**kwargs):
        del kwargs
        raise asyncpg.InvalidPasswordError("bad pw")

    monkeypatch.setattr(oauth, "get_pool", fake_pool_should_not_be_called)
    monkeypatch.setattr(oauth.asyncpg, "connect", fake_bad_pw)
    assert asyncio.run(oauth.authenticate_user("alice", "wrong")) is None
