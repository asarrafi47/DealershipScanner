"""Deleting a dealer user retires their mirrored public cars rows (audit B-008)."""
from __future__ import annotations

from unittest import mock

from backend.dealer import portal_sync


def test_retire_portal_listings_for_user_updates_by_dealer_id():
    conn = mock.MagicMock()
    ctx = mock.MagicMock()
    ctx.__enter__.return_value = conn
    with mock.patch("backend.db.repositories.base_repo.db_conn", return_value=ctx):
        portal_sync.retire_portal_listings_for_user(7)
    sql, params = conn.cursor.return_value.execute.call_args[0]
    assert "listing_active = 0" in sql and "dealer_id = ?" in sql
    assert params[1] == "dealer-portal-7"
    conn.commit.assert_called_once()


def test_delete_user_runs_the_full_purge(monkeypatch):
    from backend.db import user_data_lifecycle as lifecycle
    from backend.db.users_db import accounts

    class Cur:
        def execute(self, sql, *a):
            self.sql = sql
        def fetchall(self):
            return [(0, "org_id")]
        def fetchone(self):
            return (5, None)
        rowcount = 1

    class Conn:
        def cursor(self):
            return Cur()
        def execute(self, *a): pass
        def commit(self): pass
        def close(self): pass

    monkeypatch.setattr(accounts, "get_conn", lambda: Conn())
    seen = []
    monkeypatch.setattr(
        lifecycle, "purge_user_data_outside_users_store",
        lambda uid: (seen.append(("outside", uid)) or ({}, [])),
    )
    monkeypatch.setattr(lifecycle, "purge_users_store", lambda conn, uid: seen.append(("users", uid)))
    monkeypatch.setattr(lifecycle, "finish_user_purge", lambda uid, keys: seen.append(("finish", uid)))
    assert accounts.delete_user_by_email("a@b.com") is True
    assert seen == [("outside", 5), ("users", 5), ("finish", 5)]


def test_delete_user_keeps_the_account_when_the_inventory_purge_fails(monkeypatch):
    from backend.db import user_data_lifecycle as lifecycle
    from backend.db.users_db import accounts

    class Cur:
        def execute(self, sql, *a):
            if sql.startswith("DELETE FROM users"):
                raise AssertionError("users row must stay")
        def fetchall(self):
            return [(0, "org_id")]
        def fetchone(self):
            return (5, None)
        rowcount = 1

    class Conn:
        def cursor(self):
            return Cur()
        def execute(self, *a): pass
        def commit(self): pass
        def close(self): pass

    def boom(uid):
        raise RuntimeError("inventory down")

    monkeypatch.setattr(accounts, "get_conn", lambda: Conn())
    monkeypatch.setattr(lifecycle, "purge_user_data_outside_users_store", boom)
    assert accounts.delete_user_by_email("a@b.com") is False


def test_purge_scrubs_and_retires_portal_listings():
    from backend.db import user_data_lifecycle as lifecycle

    conn = mock.MagicMock()
    conn._backend = "sqlite"
    conn.execute.return_value.fetchone.return_value = (1,)
    conn.execute.return_value.fetchall.return_value = [
        (0, "dealer_id"), (1, "dealer_name"), (2, "listing_active"), (3, "listing_removed_at"), (4, "description"),
    ]
    conn.execute.return_value.rowcount = 2
    assert lifecycle._scrub_portal_listings(conn, 7) == 2
    sql, params = conn.execute.call_args[0]
    assert sql.startswith("UPDATE cars SET dealer_name = ?")
    assert "listing_active = 0" in sql and "description = NULL" in sql
    assert params[0] == lifecycle.FORMER_PORTAL_SELLER and params[-1] == "dealer-portal-7"
