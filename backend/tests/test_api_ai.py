from __future__ import annotations

import asyncio
import unittest
from unittest.mock import patch

from _test_utils import ensure_backend_on_path

ensure_backend_on_path()

import httpx
from fastapi import HTTPException

from app.routers import ai
from app.schemas import AIOptimizeRequest


class _Resp:
    def __init__(self, status_code: int, payload: dict | None = None, text: str = "") -> None:
        self.status_code = status_code
        self._payload = payload or {}
        self.text = text

    def json(self):
        return self._payload


class _Client:
    def __init__(self, response=None, error: Exception | None = None) -> None:
        self._response = response
        self._error = error

    async def post(self, *args, **kwargs):
        _ = args, kwargs
        if self._error is not None:
            raise self._error
        return self._response


class _Ctx:
    def __init__(self, client) -> None:
        self._client = client

    async def __aenter__(self):
        return self._client

    async def __aexit__(self, exc_type, exc, tb):
        return None


class AiApiTests(unittest.TestCase):
    def _payload(self) -> AIOptimizeRequest:
        return AIOptimizeRequest(messages=[{"role": "user", "content": "hi"}], temperature=0.1, stream=False)

    def test_optimize_success(self) -> None:
        ctx = _Ctx(_Client(response=_Resp(200, {"id": "ok"})))
        with patch("app.routers.ai.OPENAI_API_KEY", "k"), patch("app.routers.ai.httpx.AsyncClient", return_value=ctx):
            result = asyncio.run(ai.optimize(self._payload()))
        self.assertEqual(result["id"], "ok")

    def test_optimize_missing_api_key(self) -> None:
        ctx = _Ctx(_Client(response=_Resp(200, {"id": "unused"})))
        with patch("app.routers.ai.OPENAI_API_KEY", ""), patch("app.routers.ai.httpx.AsyncClient", return_value=ctx):
            with self.assertRaises(HTTPException) as ctx_err:
                asyncio.run(ai.optimize(self._payload()))
        self.assertEqual(ctx_err.exception.status_code, 500)

    def test_optimize_upstream_http_error_passthrough(self) -> None:
        ctx = _Ctx(_Client(response=_Resp(429, {"error": "rate limit"}, "rate limit")))
        with patch("app.routers.ai.OPENAI_API_KEY", "k"), patch("app.routers.ai.httpx.AsyncClient", return_value=ctx):
            with self.assertRaises(HTTPException) as ctx_err:
                asyncio.run(ai.optimize(self._payload()))
        self.assertEqual(ctx_err.exception.status_code, 429)

    def test_optimize_upstream_network_error(self) -> None:
        ctx = _Ctx(_Client(error=httpx.ConnectError("network down")))
        with patch("app.routers.ai.OPENAI_API_KEY", "k"), patch("app.routers.ai.httpx.AsyncClient", return_value=ctx):
            with self.assertRaises(HTTPException) as ctx_err:
                asyncio.run(ai.optimize(self._payload()))
        self.assertEqual(ctx_err.exception.status_code, 502)
