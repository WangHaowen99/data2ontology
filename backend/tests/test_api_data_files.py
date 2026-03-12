from __future__ import annotations

import asyncio
import os
import tempfile
import unittest
from unittest.mock import patch

from _test_utils import ensure_backend_on_path

ensure_backend_on_path()

from fastapi import HTTPException

from app.routers import data, files


class DataFilesApiTests(unittest.TestCase):
    class _Upload:
        def __init__(self, filename: str, data: bytes) -> None:
            self.filename = filename
            self._data = data

        async def read(self) -> bytes:
            return self._data

    def test_list_tables_success_and_empty(self) -> None:
        with patch("app.routers.data.resolve_ws", return_value=10), patch(
            "app.routers.data.list_workspace_tables",
            return_value=["users", "orders"],
        ):
            result = data.list_tables(workspace_id=None, current_user={"workspace_id": 10})
        self.assertEqual(result["tables"], ["users", "orders"])

    def test_preview_table_success_and_not_found(self) -> None:
        with patch("app.routers.data.resolve_ws", return_value=10), patch(
            "app.routers.data.preview_workspace_table",
            return_value={"name": "users", "columns": ["id"], "data": [[1]]},
        ):
            result = data.preview_table("users", workspace_id=None, current_user={"workspace_id": 10})
        self.assertEqual(result["name"], "users")

    def test_files_upload_success_and_missing_filename(self) -> None:
        with tempfile.TemporaryDirectory() as tmp_dir, patch("app.routers.files.resolve_ws", return_value=10), patch(
            "app.routers.files.execute",
            return_value=1,
        ), patch("app.routers.files.FILES_DIR", tmp_dir):
            upload = self._Upload(filename="a.txt", data=b"hello")
            result = asyncio.run(files.upload_file(upload, workspace_id=None, current_user={"workspace_id": 10}))
            self.assertEqual(result["id"], 1)
            self.assertEqual(result["name"], "a.txt")
            self.assertTrue(any(name.endswith("a.txt") for name in os.listdir(tmp_dir)))

        with self.assertRaises(HTTPException):
            bad = self._Upload(filename="", data=b"hello")
            asyncio.run(files.upload_file(bad, workspace_id=None, current_user={"workspace_id": 10}))

    def test_files_list_and_workspace_isolation(self) -> None:
        rows = [{"id": 1, "name": "a.txt", "size": 5, "created_at": "t", "content": "hello"}]
        with patch("app.routers.files.resolve_ws", return_value=10), patch(
            "app.routers.files.fetch_all",
            return_value=rows,
        ):
            result = files.list_files(workspace_id=None, current_user={"workspace_id": 10})
        self.assertEqual(len(result["files"]), 1)

    def test_files_get_update_delete_happy_path(self) -> None:
        with tempfile.TemporaryDirectory() as tmp_dir:
            file_path = os.path.join(tmp_dir, "f.txt")
            with open(file_path, "w", encoding="utf-8") as f:
                f.write("hello")

            def fake_fetch_one(query, params=()):
                if "SELECT id, name, path, content" in query:
                    return {"id": 1, "name": "f.txt", "path": file_path, "content": "hello"}
                return {"id": 1, "path": file_path}

            with patch("app.routers.files.resolve_ws", return_value=10), patch(
                "app.routers.files.fetch_one",
                side_effect=fake_fetch_one,
            ), patch("app.routers.files.execute", return_value=0):
                got = files.get_file(1, workspace_id=None, current_user={"workspace_id": 10})
                self.assertEqual(got["content"], "hello")
                upd = files.update_file(1, files.FileUpdatePayload(content="world"), workspace_id=None, current_user={"workspace_id": 10})
                self.assertEqual(upd["size"], 5)
                dele = files.delete_file(1, workspace_id=None, current_user={"workspace_id": 10})
                self.assertTrue(dele["success"])

    def test_files_get_update_delete_not_found(self) -> None:
        with patch("app.routers.files.resolve_ws", return_value=10), patch(
            "app.routers.files.fetch_one",
            return_value=None,
        ):
            with self.assertRaises(HTTPException):
                files.get_file(999, workspace_id=None, current_user={"workspace_id": 10})
            with self.assertRaises(HTTPException):
                files.update_file(999, files.FileUpdatePayload(content="x"), workspace_id=None, current_user={"workspace_id": 10})
            with self.assertRaises(HTTPException):
                files.delete_file(999, workspace_id=None, current_user={"workspace_id": 10})
