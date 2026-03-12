from __future__ import annotations

import unittest
from unittest.mock import patch

from _test_utils import ensure_backend_on_path

ensure_backend_on_path()

from fastapi import HTTPException

from app.routers import fusion
from app.schemas import FusionResultCreate, FusionStatePayload


class FusionApiTests(unittest.TestCase):
    def test_fusion_result_create_and_list(self) -> None:
        with patch("app.routers.fusion.resolve_ws", return_value=10), patch(
            "app.routers.fusion.execute",
            return_value=5,
        ):
            created = fusion.create_fusion_result(
                FusionResultCreate(summary="s", markdown="m"),
                workspace_id=None,
                current_user={"workspace_id": 10},
            )
        self.assertEqual(created["id"], 5)

        with patch("app.routers.fusion.resolve_ws", return_value=10), patch(
            "app.routers.fusion.fetch_all",
            return_value=[{"id": 5, "summary": "s", "markdown": "m", "created_at": "t"}],
        ):
            listed = fusion.list_fusion_results(workspace_id=None, current_user={"workspace_id": 10})
        self.assertEqual(len(listed["results"]), 1)

    def test_fusion_state_default_and_update(self) -> None:
        with patch("app.routers.fusion.resolve_ws", return_value=10), patch(
            "app.routers.fusion.fetch_one",
            return_value=None,
        ):
            state = fusion.get_fusion_state(workspace_id=None, current_user={"workspace_id": 10})
        self.assertEqual(state["fusion_entities"], [])

        with patch("app.routers.fusion.resolve_ws", return_value=10), patch(
            "app.routers.fusion.fetch_one",
            return_value=None,
        ), patch("app.routers.fusion.execute", return_value=0):
            updated = fusion.update_fusion_state(
                FusionStatePayload(fusion_entities=["A"]),
                workspace_id=None,
                current_user={"workspace_id": 10},
            )
        self.assertEqual(updated["fusion_entities"], ["A"])

    def test_fusion_folders_crud_with_duplicate_and_not_found(self) -> None:
        with patch("app.routers.fusion.resolve_ws", return_value=10), patch(
            "app.routers.fusion.fetch_one",
            return_value=None,
        ), patch("app.routers.fusion.execute", return_value=7):
            folder = fusion.create_fusion_folder(fusion.FusionFolderCreate(name="docs"), workspace_id=None, current_user={"workspace_id": 10})
        self.assertEqual(folder["id"], 7)

        with patch("app.routers.fusion.resolve_ws", return_value=10), patch(
            "app.routers.fusion.fetch_one",
            return_value={"id": 7},
        ):
            with self.assertRaises(HTTPException):
                fusion.create_fusion_folder(fusion.FusionFolderCreate(name="docs"), workspace_id=None, current_user={"workspace_id": 10})

    def test_fusion_docs_crud_with_duplicate_and_not_found(self) -> None:
        with patch("app.routers.fusion.resolve_ws", return_value=10), patch(
            "app.routers.fusion.fetch_one",
            side_effect=[None, None, {"id": 9, "folder": "f", "name": "n", "content": "x", "size": 1, "created_at": "t", "updated_at": "t"}],
        ), patch("app.routers.fusion.execute", return_value=9):
            created = fusion.create_fusion_doc(fusion.FusionDocCreate(folder="f", name="n", content="x"), workspace_id=None, current_user={"workspace_id": 10})
            got = fusion.get_fusion_doc(9, workspace_id=None, current_user={"workspace_id": 10})
        self.assertEqual(created["id"], 9)
        self.assertEqual(got["name"], "n")

        with patch("app.routers.fusion.resolve_ws", return_value=10), patch(
            "app.routers.fusion.fetch_one",
            return_value=None,
        ):
            with self.assertRaises(HTTPException):
                fusion.get_fusion_doc(999, workspace_id=None, current_user={"workspace_id": 10})

    def test_fusion_workspace_isolation(self) -> None:
        with patch("app.routers.fusion.resolve_ws", return_value=20), patch(
            "app.routers.fusion.fetch_all",
            return_value=[],
        ):
            listed = fusion.list_fusion_docs(workspace_id=None, current_user={"workspace_id": 10})
        self.assertEqual(listed["files"], [])
