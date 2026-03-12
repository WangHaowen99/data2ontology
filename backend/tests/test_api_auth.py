from __future__ import annotations

import unittest
from unittest.mock import patch

from _test_utils import ensure_backend_on_path

ensure_backend_on_path()

from fastapi import HTTPException

from app.routers import auth


class AuthApiTests(unittest.TestCase):
    def test_normalize_db_type(self) -> None:
        self.assertEqual(auth._normalize_db_type("postgres"), "postgresql")
        self.assertEqual(auth._normalize_db_type("postgresql"), "postgresql")
        self.assertEqual(auth._normalize_db_type("mysql"), "mysql")

    def test_register_success(self) -> None:
        class _Cursor:
            def __init__(self) -> None:
                self._rows = [{"id": 10}, {"id": 20}]

            def execute(self, query, params=None) -> None:
                _ = query, params

            def fetchone(self):
                if self._rows:
                    return self._rows.pop(0)
                return None

            def __enter__(self):
                return self

            def __exit__(self, exc_type, exc, tb):
                return None

        class _Conn:
            def __init__(self) -> None:
                self.cursor_obj = _Cursor()
                self.committed = False

            def cursor(self):
                return self.cursor_obj

            def commit(self) -> None:
                self.committed = True

            def rollback(self) -> None:
                return None

            def close(self) -> None:
                return None

        conn = _Conn()
        with patch("app.routers.auth.fetch_one", return_value=None), patch(
            "app.routers.auth.get_connection",
            return_value=conn,
        ), patch("app.routers.auth.load_workspace_seed_config", return_value={}):
            result = auth.register(auth.RegisterRequest(username="alice", password="pass1234"))
        self.assertIn("token", result)
        self.assertEqual(result["user"]["workspace_id"], 20)
        self.assertTrue(conn.committed)

    def test_register_validation_and_duplicate(self) -> None:
        with self.assertRaises(HTTPException):
            auth.register(auth.RegisterRequest(username="a", password="1234"))
        with patch("app.routers.auth.fetch_one", return_value={"id": 1}):
            with self.assertRaises(HTTPException):
                auth.register(auth.RegisterRequest(username="alice", password="1234"))

    def test_login_success(self) -> None:
        hashed = auth.pwd_context.hash("pass1234")
        row = {"id": 1, "username": "alice", "password_hash": hashed, "workspace_id": 9}
        with patch("app.routers.auth.fetch_one", return_value=row):
            result = auth.login(auth.LoginRequest(username="alice", password="pass1234"))
        self.assertEqual(result["user"]["id"], 1)

    def test_login_invalid_credentials_and_empty_payload(self) -> None:
        with self.assertRaises(HTTPException):
            auth.login(auth.LoginRequest(username="", password=""))
        with patch("app.routers.auth.fetch_one", return_value=None):
            with self.assertRaises(HTTPException):
                auth.login(auth.LoginRequest(username="alice", password="bad"))

    def test_me_success_and_unauthorized(self) -> None:
        me = auth.get_me({"user_id": 3, "workspace_id": 5, "username": "tom"})
        self.assertEqual(me["workspace_id"], 5)
        with self.assertRaises(HTTPException):
            auth.get_current_user(None)
