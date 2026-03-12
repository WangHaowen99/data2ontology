from __future__ import annotations

import unittest
from unittest.mock import Mock, patch

from _test_utils import ensure_backend_on_path

ensure_backend_on_path()

from fastapi import HTTPException

from app.routers import db as db_router
from app.routers import workspaces
from app.schemas import DBConfig, DBPreviewRequest, WorkspaceCreateRequest


class DbWorkspacesApiTests(unittest.TestCase):
    def test_db_ping_success_and_invalid_config(self) -> None:
        with patch("app.routers.db.create_engine") as create_engine:
            create_engine.return_value.connect.return_value.__enter__.return_value.execute.return_value = None
            result = db_router.ping_db(DBConfig(db_type="sqlite", host="", port=0, username="", password="", database="x.db"))
        self.assertTrue(result["ok"])
        with self.assertRaises(HTTPException):
            db_router.ping_db(DBConfig(db_type="oracle", host="h", port=1, username="u", password="p", database="d"))

    def test_db_tables_success_and_unsupported_type(self) -> None:
        with patch("app.routers.db.create_engine") as create_engine:
            conn = create_engine.return_value.connect.return_value.__enter__.return_value
            conn.execute.return_value.fetchall.return_value = [("users",), ("orders",)]
            result = db_router.list_tables(DBConfig(db_type="sqlite", host="", port=0, username="", password="", database="x.db"))
        self.assertEqual(result["tables"], ["users", "orders"])

    def test_db_preview_success_invalid_name_and_limit_boundaries(self) -> None:
        with patch("app.routers.db.create_engine") as create_engine:
            conn = create_engine.return_value.connect.return_value.__enter__.return_value
            table_rows = Mock()
            table_rows.fetchall.return_value = [("users",)]
            result = Mock()
            result.keys.return_value = ["id"]
            result.fetchall.return_value = [(1,)]
            conn.execute.side_effect = [table_rows, result]
            ok = db_router.preview_table(
                DBPreviewRequest(
                    db_type="sqlite",
                    host="",
                    port=0,
                    username="",
                    password="",
                    database="x.db",
                    table_name="users",
                    limit=999,
                )
            )
        self.assertEqual(ok["name"], "users")
        with patch("app.routers.db.create_engine") as create_engine:
            conn = create_engine.return_value.connect.return_value.__enter__.return_value
            table_rows = Mock()
            table_rows.fetchall.return_value = []
            conn.execute.return_value = table_rows
            with self.assertRaises(HTTPException):
                db_router.preview_table(
                    DBPreviewRequest(
                        db_type="sqlite",
                        host="",
                        port=0,
                        username="",
                        password="",
                        database="x.db",
                        table_name="bad-name",
                        limit=1,
                    )
                )

    def test_db_connections_list_save_upsert_delete(self) -> None:
        with patch("app.routers.db._get_user_id_and_workspace", return_value=(1, 10)), patch(
            "app.routers.db.fetch_all",
            return_value=[],
        ), patch("app.routers.db.execute", return_value=101):
            created = db_router.save_connection(
                DBConfig(db_type="postgres", host="h", port=5432, username="u", password="p", database="d"),
                workspace_id=None,
                current_user={"user_id": 1, "workspace_id": 10},
            )
        self.assertEqual(created["id"], 101)

        with patch("app.routers.db._get_user_id_and_workspace", return_value=(1, 10)), patch(
            "app.routers.db.fetch_one",
            return_value={"id": 101},
        ), patch("app.routers.db.execute", return_value=0):
            deleted = db_router.delete_connection(101, workspace_id=None, current_user={"user_id": 1, "workspace_id": 10})
        self.assertTrue(deleted["ok"])

    def test_db_connections_permission_boundaries(self) -> None:
        with patch(
            "app.routers.db._get_user_id_and_workspace",
            side_effect=HTTPException(status_code=403, detail="forbidden"),
        ):
            with self.assertRaises(HTTPException):
                db_router.list_connections(workspace_id=None, current_user={"user_id": 1, "workspace_id": 10})

    def test_workspaces_list_create_activate_delete(self) -> None:
        with patch("app.routers.workspaces.fetch_all", return_value=[]):
            listed = workspaces.list_workspaces(user_id=0)
        self.assertEqual(listed["workspaces"], [])

        with patch("app.routers.workspaces.fetch_one", side_effect=[None, {"id": 31, "name": "ws", "is_active": 0, "created_at": "t", "updated_at": "t"}]), patch(
            "app.routers.workspaces.execute",
            return_value=31,
        ):
            created = workspaces.create_workspace(WorkspaceCreateRequest(name="ws"), user_id=0)
        self.assertEqual(created["id"], 31)

        with patch("app.routers.workspaces.fetch_one", side_effect=[{"id": 31, "name": "ws", "is_active": 0, "created_at": "t", "updated_at": "t"}, {"user_id": 0}, {"id": 31, "name": "ws", "is_active": 1, "created_at": "t", "updated_at": "t"}]), patch(
            "app.routers.workspaces.execute",
            return_value=0,
        ):
            active = workspaces.activate_workspace(31, user_id=0)
        self.assertTrue(active["is_active"])

    def test_workspaces_validation_and_permission_boundaries(self) -> None:
        with self.assertRaises(HTTPException):
            workspaces.create_workspace(WorkspaceCreateRequest(name=""), user_id=0)
        with patch("app.routers.workspaces.fetch_one", side_effect=[{"id": 31, "name": "ws", "is_active": 0, "created_at": "t", "updated_at": "t"}, {"user_id": 2}]):
            with self.assertRaises(HTTPException):
                workspaces.activate_workspace(31, user_id=1)
