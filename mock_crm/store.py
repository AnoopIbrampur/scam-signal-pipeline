"""Read side of the mock CRM: query record versions as of the simulated "now".

The API is backed by the SQLite file `generate.py` writes. Each request opens its own
read-only connection (cheap for SQLite) so requests on different threads never share one.
"""

from __future__ import annotations

import base64
import sqlite3
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path

from mock_crm.generate import COLUMNS

# superseded_at is our bookkeeping, not part of the API record.
API_COLUMNS = [c for c in COLUMNS if c not in ("version", "visible_at", "superseded_at")]


class InvalidCursorError(ValueError):
    pass


@dataclass(frozen=True)
class Cursor:
    """Position after the last row a client received: (updated_at, record_id).

    Encoded as opaque base64 so clients treat it as a token, not something to build by hand.
    """

    updated_at: str
    record_id: str

    def encode(self) -> str:
        return base64.urlsafe_b64encode(f"{self.updated_at}|{self.record_id}".encode()).decode()

    @classmethod
    def decode(cls, token: str) -> Cursor:
        try:
            updated_at, record_id = base64.urlsafe_b64decode(token.encode()).decode().split("|")
        except Exception as exc:
            raise InvalidCursorError("cursor is not valid") from exc
        return cls(updated_at, record_id)


@dataclass(frozen=True)
class Page:
    rows: list[dict]
    next_cursor: str | None


def connect(db_path: Path) -> sqlite3.Connection:
    conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row
    return conn


def fetch_page(
    db_path: Path,
    now: str,
    updated_since: str | None,
    updated_before: str | None,
    cursor: Cursor | None,
    limit: int,
) -> Page:
    """One page of records whose current version changed in [updated_since, updated_before).

    "Current" means: as the record looked at `now`. A version is current at `now` if it had
    become visible by `now` and no newer version had. Visibility is usually the same moment
    as updated_at, but ~1% of versions commit a few minutes late (see generate.py).
    Rows come in (updated_at, record_id) order, and the cursor says where the previous page
    stopped: keyset pagination.
    """
    where = ["visible_at <= :now", "(superseded_at IS NULL OR superseded_at > :now)"]
    params: dict[str, str | int] = {"now": now, "limit": limit + 1}
    if updated_since:
        where.append("updated_at >= :since")  # inclusive: see LEARNING.md, Phase 1
        params["since"] = updated_since
    if updated_before:
        where.append("updated_at < :before")
        params["before"] = updated_before
    if cursor:
        where.append("(updated_at, record_id) > (:cur_ts, :cur_id)")
        params.update(cur_ts=cursor.updated_at, cur_id=cursor.record_id)

    sql = (
        f"SELECT {', '.join(API_COLUMNS)} FROM record_versions "
        f"WHERE {' AND '.join(where)} ORDER BY updated_at, record_id LIMIT :limit"
    )
    with closing(connect(db_path)) as conn:
        rows = [dict(r) for r in conn.execute(sql, params)]

    # We asked for one extra row: if it came back, there is another page.
    has_more = len(rows) > limit
    rows = rows[:limit]
    next_cursor = (
        Cursor(rows[-1]["updated_at"], rows[-1]["record_id"]).encode() if has_more else None
    )
    return Page(rows, next_cursor)


def dataset_meta(db_path: Path) -> dict[str, str]:
    with closing(connect(db_path)) as conn:
        return dict(conn.execute("SELECT key, value FROM meta").fetchall())
