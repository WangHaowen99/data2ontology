from __future__ import annotations

import os
import unittest
from unittest.mock import patch

from _test_utils import ensure_backend_on_path

ensure_backend_on_path()

from app import config


class ConfigTests(unittest.TestCase):
    def test_get_env_uses_default_for_missing_or_empty(self) -> None:
        with patch.dict(os.environ, {}, clear=True):
            self.assertEqual(config._get_env("MISSING", "fallback"), "fallback")
        with patch.dict(os.environ, {"EMPTY": ""}, clear=True):
            self.assertEqual(config._get_env("EMPTY", "fallback"), "fallback")

    def test_get_env_int_parsing_and_fallback(self) -> None:
        with patch.dict(os.environ, {"NUMBER": "12", "BAD": "oops"}, clear=True):
            self.assertEqual(config._get_env_int("NUMBER", 3), 12)
            self.assertEqual(config._get_env_int("BAD", 3), 3)

    def test_get_env_float_parsing_and_fallback(self) -> None:
        with patch.dict(os.environ, {"RATIO": "1.5", "BAD": "oops"}, clear=True):
            self.assertAlmostEqual(config._get_env_float("RATIO", 0.5), 1.5)
            self.assertAlmostEqual(config._get_env_float("BAD", 0.5), 0.5)
