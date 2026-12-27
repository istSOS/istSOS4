import asyncio

from app.v1.endpoints.delete import user as delete_user_mod
from app.v1.endpoints.update import user as update_user_mod
from asyncpg.exceptions import DependentObjectsStillExistError


class _AsyncContext:
    def __init__(self, value=None):
        self._value = value

    async def __aenter__(self):
        return self._value

    async def __aexit__(self, exc_type, exc, tb):
        return False


class _TrackingTransaction:
    def __init__(self, events):
        self._events = events

    async def __aenter__(self):
        self._events.append("tx_enter")
        return None

    async def __aexit__(self, exc_type, exc, tb):
        self._events.append("tx_exit")
        return False


class _FakeConnection:
    def __init__(self, fetchrow_result=None, execute_error=None):
        self.fetchrow_result = fetchrow_result
        self.execute_error = execute_error
        self.events = []

    def transaction(self):
        return _TrackingTransaction(self.events)

    async def fetchrow(self, query, *args):
        self.events.append(("fetchrow", query.strip(), args))
        return self.fetchrow_result

    async def execute(self, query, *args):
        stripped = query.strip()
        self.events.append(("execute", stripped, args))
        if (
            self.execute_error is not None
            and stripped != "RESET ROLE;"
            and not stripped.startswith("SET ROLE")
        ):
            raise self.execute_error


class _FakePool:
    def __init__(self, connection):
        self._connection = connection

    def acquire(self):
        return _AsyncContext(self._connection)


ADMIN_USER = {"username": "admin_user", "role": "administrator"}
VIEWER_USER = {"username": "viewer_user", "role": "viewer"}


def _reset_role_indices(events):
    return [
        i
        for i, ev in enumerate(events)
        if isinstance(ev, tuple) and ev[0] == "execute" and ev[1] == "RESET ROLE;"
    ]


def test_update_user_404_resets_role_after_tx():
    conn = _FakeConnection(fetchrow_result=None)
    resp = asyncio.run(
        update_user_mod.update_user(
            user="missing_user",
            payload={"role": "editor"},
            current_user=ADMIN_USER,
            pgpool=_FakePool(conn),
        )
    )
    assert resp.status_code == 404
    reset_idxs = _reset_role_indices(conn.events)
    assert len(reset_idxs) == 1
    assert reset_idxs[0] > conn.events.index("tx_exit")


def test_update_user_invalid_role_resets_role_after_tx():
    conn = _FakeConnection(fetchrow_result={"username": "bob", "role": "viewer"})
    resp = asyncio.run(
        update_user_mod.update_user(
            user="bob",
            payload={"role": "not_a_real_role"},
            current_user=ADMIN_USER,
            pgpool=_FakePool(conn),
        )
    )
    assert resp.status_code == 400
    reset_idxs = _reset_role_indices(conn.events)
    assert len(reset_idxs) == 1
    assert reset_idxs[0] > conn.events.index("tx_exit")


def test_update_user_success_resets_role_once_after_tx():
    conn = _FakeConnection(fetchrow_result={"username": "bob", "role": "viewer"})
    resp = asyncio.run(
        update_user_mod.update_user(
            user="bob",
            payload={"role": "editor"},
            current_user=ADMIN_USER,
            pgpool=_FakePool(conn),
        )
    )
    assert resp.status_code == 200
    reset_idxs = _reset_role_indices(conn.events)
    assert len(reset_idxs) == 1
    assert reset_idxs[0] > conn.events.index("tx_exit")


def test_delete_user_404_resets_role_after_tx():
    conn = _FakeConnection(fetchrow_result=None)
    resp = asyncio.run(
        delete_user_mod.delete_user(
            user="missing_user",
            current_user=ADMIN_USER,
            pool=_FakePool(conn),
        )
    )
    assert resp.status_code == 404
    reset_idxs = _reset_role_indices(conn.events)
    assert len(reset_idxs) == 1
    assert reset_idxs[0] > conn.events.index("tx_exit")


def test_delete_user_dependent_objects_resets_role_after_tx():
    conn = _FakeConnection(
        fetchrow_result={"?column?": 1},
        execute_error=DependentObjectsStillExistError("dependent objects"),
    )
    resp = asyncio.run(
        delete_user_mod.delete_user(
            user="bob_user",
            current_user=ADMIN_USER,
            pool=_FakePool(conn),
        )
    )
    assert resp.status_code == 409
    reset_idxs = _reset_role_indices(conn.events)
    assert len(reset_idxs) == 1
    assert reset_idxs[0] > conn.events.index("tx_exit")


def test_non_admin_never_sets_or_resets_role():
    update_conn = _FakeConnection()
    update_resp = asyncio.run(
        update_user_mod.update_user(
            user="bob_user",
            payload={"role": "editor"},
            current_user=VIEWER_USER,
            pgpool=_FakePool(update_conn),
        )
    )
    assert update_resp.status_code == 401
    assert not any(
        isinstance(ev, tuple) and ev[0] == "execute"
        for ev in update_conn.events
    )

    delete_conn = _FakeConnection()
    delete_resp = asyncio.run(
        delete_user_mod.delete_user(
            user="bob_user",
            current_user=VIEWER_USER,
            pool=_FakePool(delete_conn),
        )
    )
    assert delete_resp.status_code == 403
    assert not any(
        isinstance(ev, tuple) and ev[0] == "execute"
        for ev in delete_conn.events
    )
