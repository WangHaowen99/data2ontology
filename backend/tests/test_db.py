from __future__ import annotations

import unittest
from unittest.mock import patch

from _test_utils import ensure_backend_on_path

ensure_backend_on_path()

from app import db


class FakeCursor:
    def __init__(self, rows=None, fetchone_rows=None) -> None:
        self.rows = rows or []
        self.fetchone_rows = list(fetchone_rows or [])
        self.executed: list[tuple[str, tuple | None]] = []

    def execute(self, query: str, params=None) -> None:
        self.executed.append((query.strip(), params))

    def fetchall(self):
        return list(self.rows)

    def fetchone(self):
        if not self.fetchone_rows:
            return None
        return self.fetchone_rows.pop(0)


class DbTests(unittest.TestCase):
    def test_adapt_query_rewrites_insert_or_ignore(self) -> None:
        query = "INSERT OR IGNORE INTO test_table (name) VALUES (?)"
        adapted = db._adapt_query(query)
        self.assertIn("INSERT INTO test_table", adapted)
        self.assertIn("ON CONFLICT DO NOTHING", adapted)
        self.assertNotIn("OR IGNORE", adapted.upper())
        self.assertIn("%s", adapted)

    def test_adapt_query_preserves_existing_on_conflict(self) -> None:
        query = "INSERT OR IGNORE INTO test_table (name) VALUES (?) ON CONFLICT DO NOTHING"
        adapted = db._adapt_query(query)
        self.assertEqual(
            adapted,
            "INSERT INTO test_table (name) VALUES (%s) ON CONFLICT DO NOTHING",
        )

    def test_ensure_default_workspace_inserts_when_missing(self) -> None:
        cursor = FakeCursor(rows=[], fetchone_rows=[{"id": 42}])
        result = db._ensure_default_workspace(cursor)
        self.assertEqual(result, 42)
        executed_sql = " ".join(sql for sql, _ in cursor.executed)
        self.assertIn("INSERT INTO workspaces", executed_sql)

    def test_ensure_default_workspace_resets_multiple_active(self) -> None:
        rows = [
            {"id": 1, "is_active": 1},
            {"id": 2, "is_active": 1},
        ]
        cursor = FakeCursor(rows=rows)
        result = db._ensure_default_workspace(cursor)
        self.assertEqual(result, 1)
        executed_sql = " ".join(sql for sql, _ in cursor.executed)
        self.assertIn("UPDATE workspaces SET is_active = 0", executed_sql)
        self.assertIn("UPDATE workspaces SET is_active = 1", executed_sql)

    def test_resolve_ws_prefers_active_workspace(self) -> None:
        with patch("app.db.fetch_one", return_value={"id": 9}) as fetch_one, patch(
            "app.db.get_active_workspace_id",
            return_value=7,
        ):
            current_user = {"user_id": 3, "workspace_id": 5}
            result = db.resolve_ws(current_user)
            self.assertEqual(result, 9)
            fetch_one.assert_called_once()

    def test_resolve_ws_falls_back_to_jwt_and_global(self) -> None:
        with patch("app.db.fetch_one", return_value=None), patch(
            "app.db.get_active_workspace_id",
            return_value=7,
        ):
            current_user = {"user_id": 0, "workspace_id": 6}
            self.assertEqual(db.resolve_ws(current_user), 6)
            current_user = {"user_id": 0, "workspace_id": 0}
            self.assertEqual(db.resolve_ws(current_user), 7)
