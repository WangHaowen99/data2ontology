from __future__ import annotations

from contextlib import ExitStack, contextmanager
from typing import Iterator
from unittest.mock import patch

from _test_utils import ensure_backend_on_path

ensure_backend_on_path()

from fastapi.testclient import TestClient

from app.main import create_app


@contextmanager
def api_client() -> Iterator[TestClient]:
    with ExitStack() as stack:
        stack.enter_context(patch("app.main.init_db_with_retry", lambda: None))
        stack.enter_context(patch("app.main.load_model_api_config_from_db", lambda: None))
        app = create_app()
        with TestClient(app) as client:
            yield client


def bearer(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}
