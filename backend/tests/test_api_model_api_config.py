from __future__ import annotations

import unittest
from unittest.mock import patch

from _test_utils import ensure_backend_on_path

ensure_backend_on_path()

from fastapi import HTTPException

from app.routers import model_api


class ModelApiConfigTests(unittest.TestCase):
    def test_get_model_api_config_default_and_configured(self) -> None:
        current_user = {"user_id": 7}
        with patch("app.routers.model_api._fetch_model_api_config_row", return_value=None):
            result = model_api.get_model_api_config(current_user)
        self.assertFalse(result["configured"])
        row = {
            "user_id": 7,
            "base_url": "https://example.com/v1",
            "api_key": "sk-12345678",
            "model_name": "demo",
            "updated_at": "t",
        }
        with patch("app.routers.model_api._fetch_model_api_config_row", return_value=row):
            configured = model_api.get_model_api_config(current_user)
        self.assertTrue(configured["configured"])
        self.assertEqual(configured["base_url"], "https://example.com/v1")
        self.assertEqual(configured["user_id"], 7)

    def test_put_model_api_config_success(self) -> None:
        persisted = {
            "user_id": 7,
            "base_url": "https://example.com/v1",
            "api_key": "sk-12345678",
            "model_name": "demo",
            "updated_at": "t",
        }
        current_user = {"user_id": 7}
        with patch("app.routers.model_api._save_model_api_config_row", return_value=None), patch(
            "app.routers.model_api._fetch_model_api_config_row",
            return_value=persisted,
        ):
            result = model_api.save_model_api_config(
                model_api.ModelApiConfigPayload(
                    base_url="https://example.com/v1",
                    api_key="sk-12345678",
                    model_name="demo",
                ),
                current_user,
            )
        self.assertTrue(result["configured"])
        self.assertEqual(result["source"], "database")
        self.assertEqual(result["user_id"], 7)

    def test_put_model_api_config_raises_when_persisted_row_missing(self) -> None:
        current_user = {"user_id": 7}
        with patch("app.routers.model_api._save_model_api_config_row", return_value=None), patch(
            "app.routers.model_api._fetch_model_api_config_row",
            return_value=None,
        ):
            with self.assertRaises(HTTPException):
                model_api.save_model_api_config(
                    model_api.ModelApiConfigPayload(
                        base_url="https://example.com/v1",
                        api_key="sk-12345678",
                        model_name="demo",
                    ),
                    current_user,
                )

    def test_put_model_api_config_validation_errors(self) -> None:
        current_user = {"user_id": 7}
        with self.assertRaises(HTTPException):
            model_api.save_model_api_config(
                model_api.ModelApiConfigPayload(base_url="ftp://bad", api_key="k", model_name="m"),
                current_user,
            )
        with self.assertRaises(HTTPException):
            model_api.save_model_api_config(
                model_api.ModelApiConfigPayload(base_url="https://ok", api_key="", model_name="m"),
                current_user,
            )

    def test_sync_model_api_config_from_db_is_noop(self) -> None:
        model_api.sync_model_api_config_from_db(7)
        model_api.load_model_api_config_from_db(7)
