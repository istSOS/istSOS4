import asyncio
from fnmatch import fnmatchcase

import pytest
from app import main
from app.db import redis_db
from app.sta2rest import sta2rest, visitors
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import TimeoutError as RedisTimeoutError


class FakeRedis:
    def __init__(self, data):
        self.data = data
        self.snapshot = list(data)

    def scan(self, cursor, match, count):
        # One key per page, so every page has to be read.
        keys = self.snapshot
        page = [k for k in keys[cursor : cursor + 1] if fnmatchcase(k, match)]
        return (cursor + 1) % len(keys), page

    def delete(self, *keys):
        for key in keys:
            del self.data[key]


@pytest.fixture
def no_wait(monkeypatch):
    clock = [0]

    async def sleep(seconds):
        clock[0] += seconds

    monkeypatch.setattr(main.asyncio, "sleep", sleep)
    monkeypatch.setattr(main.time, "monotonic", lambda: clock[0])
    return clock


def start_api(monkeypatch, redis_enabled):
    async def pool():
        pass

    async def run():
        async with main.lifespan(main.app):
            pass

    monkeypatch.setattr(main, "initialize_pool", pool)
    monkeypatch.setattr(main, "REDIS", redis_enabled)
    asyncio.run(run())


def test_startup_drops_queries_and_keeps_revoked_tokens(monkeypatch):
    fake = FakeRedis(
        {
            "/istsos4/v1.1/Things": "{}",
            "/old/v1.0/Observations?$top=1": "{}",
            "eyJhbGciOiJIUzI1NiJ9.e30.a-b_c": "logged_out",
        }
    )
    monkeypatch.setattr(redis_db, "startup_redis", fake)

    start_api(monkeypatch, 1)

    assert fake.data == {"eyJhbGciOiJIUzI1NiJ9.e30.a-b_c": "logged_out"}


def test_startup_does_not_touch_redis_when_disabled(monkeypatch):
    def fail():
        raise AssertionError("Redis must not be used when REDIS=0")

    monkeypatch.setattr(main, "clear_query_cache", fail)

    start_api(monkeypatch, 0)


@pytest.mark.parametrize("error", [RedisConnectionError, RedisTimeoutError])
def test_startup_waits_for_redis(monkeypatch, no_wait, error):
    attempts = []

    def clear():
        attempts.append(1)
        if len(attempts) < 3:
            raise error("not ready")

    monkeypatch.setattr(main, "clear_query_cache", clear)

    start_api(monkeypatch, 1)

    assert len(attempts) == 3


def test_startup_fails_when_redis_stays_unreachable(monkeypatch, no_wait):
    def clear():
        raise RedisConnectionError("down")

    monkeypatch.setattr(main, "clear_query_cache", clear)

    with pytest.raises(RedisConnectionError):
        start_api(monkeypatch, 1)

    assert no_wait[0] == main.REDIS_STARTUP_SECONDS


def test_cached_queries_expire(monkeypatch):
    stored = {}

    class Recorder:
        def set(self, key, value, ex=None):
            stored[key] = ex

    monkeypatch.setattr(visitors, "REDIS", 1)
    monkeypatch.setattr(visitors, "redis", Recorder())

    sta2rest.STA2REST.convert_query("/istsos4/v1.1/Things?$top=1")

    assert stored == {
        "/istsos4/v1.1/Things?$top=1": redis_db.QUERY_CACHE_SECONDS
    }
