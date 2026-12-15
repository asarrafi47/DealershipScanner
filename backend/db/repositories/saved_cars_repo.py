"""Saved cars / favorites."""
import os

from backend.db.repositories.base_repo import db_conn

# One account holds at most this many saved cars (``SAVED_CARS_MAX_PER_USER``). The list
# readers (Saved tab, /home, dealership page) are bounded by the same number, so an account
# that already holds more keeps its rows but reads back only the most recent ones.
_DEFAULT_MAX_SAVED_CARS_PER_USER = 500


def max_saved_cars_per_user() -> int:
    raw = (os.environ.get("SAVED_CARS_MAX_PER_USER") or "").strip()
    try:
        return max(1, int(raw)) if raw else _DEFAULT_MAX_SAVED_CARS_PER_USER
    except ValueError:
        return _DEFAULT_MAX_SAVED_CARS_PER_USER


def save_car(user_id: int, car_id: int) -> None:
    with db_conn() as conn:
        conn.execute(
            "INSERT OR IGNORE INTO saved_cars (user_id, car_id) VALUES (?, ?)",
            (int(user_id), int(car_id)),
        )
        conn.commit()


def unsave_car(user_id: int, car_id: int) -> None:
    with db_conn() as conn:
        conn.execute(
            "DELETE FROM saved_cars WHERE user_id = ? AND car_id = ?",
            (int(user_id), int(car_id)),
        )
        conn.commit()


def get_saved_car_ids(user_id: int, limit: int | None = None) -> list[int]:
    """The user's saved car ids, newest first, at most ``limit`` (default: the per-user maximum)."""
    cap = max_saved_cars_per_user() if limit is None else max(1, int(limit))
    with db_conn() as conn:
        rows = conn.execute(
            "SELECT car_id FROM saved_cars WHERE user_id = ? ORDER BY saved_at DESC LIMIT ?",
            (int(user_id), cap),
        ).fetchall()
    return [int(r[0]) for r in rows]


def count_saved_cars(user_id: int) -> int:
    with db_conn() as conn:
        row = conn.execute(
            "SELECT COUNT(*) FROM saved_cars WHERE user_id = ?", (int(user_id),)
        ).fetchone()
    if row is None:
        return 0
    return int((next(iter(row.values())) if isinstance(row, dict) else row[0]) or 0)


def is_car_saved(user_id: int, car_id: int) -> bool:
    with db_conn() as conn:
        row = conn.execute(
            "SELECT 1 FROM saved_cars WHERE user_id = ? AND car_id = ? LIMIT 1",
            (int(user_id), int(car_id)),
        ).fetchone()
    return row is not None
