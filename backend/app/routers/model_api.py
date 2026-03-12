from __future__ import annotations

from datetime import datetime
import logging
from typing import Any

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel

from .. import config as app_config
from ..db import execute, fetch_one
from .auth import get_current_user, get_current_user_id_optional

router = APIRouter(prefix="/api/model-api-config", tags=["model-api-config"])
logger = logging.getLogger(__name__)

_PREDEFINED_BASE_URL = str(getattr(app_config, "OPENAI_BASE_URL", "") or "https://api.openai.com/v1").strip()
_PREDEFINED_API_KEY = str(getattr(app_config, "OPENAI_API_KEY", "") or "").strip()
_PREDEFINED_MODEL_NAME = str(getattr(app_config, "OPENAI_MODEL", "") or "gpt-4o-mini").strip()


class ModelApiConfigPayload(BaseModel):
    model_config = {"protected_namespaces": ()}
    base_url: str
    api_key: str
    model_name: str


def _to_text(value: object, fallback: str = "") -> str:
    text = str(value or "").strip()
    return text or fallback


def _normalize_base_url(value: str) -> str:
    base_url = _to_text(value)
    if not base_url:
        raise HTTPException(status_code=400, detail="base_url is required")
    if not (base_url.startswith("http://") or base_url.startswith("https://")):
        raise HTTPException(status_code=400, detail="base_url must start with http:// or https://")
    return base_url.rstrip("/")


def _mask_api_key(api_key: str) -> str:
    value = _to_text(api_key)
    if len(value) <= 8:
        return "*" * len(value)
    return f"{value[:4]}{'*' * (len(value) - 8)}{value[-4:]}"


def get_default_model_api_seed() -> dict[str, str]:
    return {
        "base_url": _normalize_base_url(_PREDEFINED_BASE_URL),
        "api_key": _PREDEFINED_API_KEY,
        "model_name": _PREDEFINED_MODEL_NAME,
    }


def _resolve_user_id(user_id: int | None = None) -> int:
    if user_id is not None:
        return int(user_id)
    return get_current_user_id_optional()


def _fetch_legacy_model_api_config_row() -> dict[str, Any] | None:
    try:
        row = fetch_one(
            """
            SELECT base_url, api_key, model_name, updated_at
            FROM model_api_config
            WHERE id = 1
            """,
        )
    except Exception:
        row = None
    if row:
        return row
    try:
        return fetch_one(
            """
            SELECT base_url, api_key, model_name, updated_at
            FROM model_api_config
            ORDER BY updated_at DESC
            LIMIT 1
            """,
        )
    except Exception:
        return None


def _fetch_model_api_config_row(user_id: int | None = None) -> dict[str, Any] | None:
    resolved_user_id = _resolve_user_id(user_id)
    try:
        row = fetch_one(
            """
            SELECT user_id, base_url, api_key, model_name, updated_at
            FROM user_model_config
            WHERE user_id = ?
            """,
            (resolved_user_id,),
        )
    except Exception as exc:
        logger.warning("read user_model_config failed for user_id=%s: %s", resolved_user_id, exc)
        row = None
    if row:
        return row
    if resolved_user_id <= 0:
        legacy_row = _fetch_legacy_model_api_config_row()
        if legacy_row:
            legacy_row["user_id"] = 0
        return legacy_row
    return None


def _save_model_api_config_row(
    *,
    user_id: int | None = None,
    base_url: str,
    api_key: str,
    model_name: str,
    updated_at: str,
) -> None:
    resolved_user_id = _resolve_user_id(user_id)
    execute(
        """
        INSERT INTO user_model_config (user_id, base_url, api_key, model_name, updated_at)
        VALUES (?, ?, ?, ?, ?)
        ON CONFLICT (user_id) DO UPDATE SET
            base_url = EXCLUDED.base_url,
            api_key = EXCLUDED.api_key,
            model_name = EXCLUDED.model_name,
            updated_at = EXCLUDED.updated_at
        """,
        (resolved_user_id, base_url, api_key, model_name, updated_at),
    )


def get_effective_model_api_config(user_id: int | None = None) -> dict[str, Any]:
    row = _fetch_model_api_config_row(user_id)
    source = "database" if row else "missing"
    base_url = ""
    if row:
        try:
            base_url = _normalize_base_url(_to_text(row.get("base_url")))
        except HTTPException:
            logger.warning("invalid persisted model api base_url for user_id=%s", _resolve_user_id(user_id))
            base_url = ""
            source = "invalid"
    api_key = _to_text((row or {}).get("api_key"))
    model_name = _to_text((row or {}).get("model_name"))
    updated_at = _to_text((row or {}).get("updated_at"))
    return {
        "configured": bool(row),
        "base_url": base_url,
        "api_key": api_key,
        "model_name": model_name,
        "updated_at": updated_at,
        "source": source,
    }


def load_model_api_config_from_db(user_id: int | None = None) -> None:
    # No-op: model-api config is resolved per request from user_model_config.
    _resolve_user_id(user_id)


def sync_model_api_config_from_db(user_id: int | None = None) -> None:
    # No-op: model-api config is resolved per request from user_model_config.
    _resolve_user_id(user_id)


@router.get("")
def get_model_api_config(current_user: dict[str, Any] = Depends(get_current_user)):
    config = get_effective_model_api_config(int(current_user.get("user_id") or 0))
    row = _fetch_model_api_config_row(int(current_user.get("user_id") or 0))
    return {
        "configured": bool(row),
        "base_url": config["base_url"],
        "api_key": config["api_key"],
        "api_key_masked": _mask_api_key(config["api_key"]),
        "model_name": config["model_name"],
        "updated_at": config["updated_at"],
        "source": config["source"],
        "user_id": int(current_user.get("user_id") or 0),
    }


@router.put("")
def save_model_api_config(
    payload: ModelApiConfigPayload,
    current_user: dict[str, Any] = Depends(get_current_user),
):
    user_id = int(current_user.get("user_id") or 0)
    base_url = _normalize_base_url(payload.base_url)
    api_key = _to_text(payload.api_key)
    model_name = _to_text(payload.model_name)
    if not api_key:
        raise HTTPException(status_code=400, detail="api_key is required")
    if not model_name:
        raise HTTPException(status_code=400, detail="model_name is required")

    updated_at = datetime.utcnow().isoformat()
    _save_model_api_config_row(
        user_id=user_id,
        base_url=base_url,
        api_key=api_key,
        model_name=model_name,
        updated_at=updated_at,
    )
    persisted = _fetch_model_api_config_row(user_id)
    if not persisted or int(persisted.get("user_id") or -1) != user_id:
        raise HTTPException(status_code=500, detail="save model api config failed: persisted row missing")

    persisted_base_url = _to_text(persisted.get("base_url"), base_url)
    persisted_api_key = _to_text(persisted.get("api_key"), api_key)
    persisted_model_name = _to_text(persisted.get("model_name"), model_name)
    persisted_updated_at = _to_text(persisted.get("updated_at"), updated_at)
    return {
        "configured": True,
        "base_url": persisted_base_url,
        "api_key": persisted_api_key,
        "api_key_masked": _mask_api_key(persisted_api_key),
        "model_name": persisted_model_name,
        "updated_at": persisted_updated_at,
        "source": "database",
        "user_id": user_id,
    }
