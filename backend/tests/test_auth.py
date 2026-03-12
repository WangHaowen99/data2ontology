from __future__ import annotations

import unittest

from _test_utils import ensure_backend_on_path

ensure_backend_on_path()

from fastapi import HTTPException

from app.routers import auth


class AuthTests(unittest.TestCase):
    def test_create_and_decode_token_round_trip(self) -> None:
        token = auth._create_token(user_id=7, workspace_id=9, username="alice")
        payload = auth._decode_token(token)
        self.assertEqual(payload["user_id"], 7)
        self.assertEqual(payload["workspace_id"], 9)
        self.assertEqual(payload["username"], "alice")

    def test_decode_token_rejects_invalid(self) -> None:
        with self.assertRaises(HTTPException):
            auth._decode_token("not-a-real-token")
