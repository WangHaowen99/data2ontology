from typing import Any

from fastapi import APIRouter, Depends, HTTPException
import httpx

from ..schemas import AIOptimizeRequest
from .auth import get_current_user
from .model_api import get_effective_model_api_config

router = APIRouter(prefix="/api/ai", tags=["ai"])

def _build_headers(api_key: str) -> dict[str, str]:
    if not api_key:
        raise HTTPException(status_code=500, detail="OPENAI_API_KEY is not set")
    return {
        "Authorization": f"Bearer {api_key}",
        "Content-Type": "application/json",
    }


@router.post("/optimize")
async def optimize(payload: AIOptimizeRequest, current_user: dict[str, Any] = Depends(get_current_user)):
    config = get_effective_model_api_config(int(current_user.get("user_id") or 0))
    api_key = str(config.get("api_key") or "")
    base_url = str(config.get("base_url") or "").rstrip("/")
    model_name = str(config.get("model_name") or "")
    if not api_key or not base_url or not model_name:
        raise HTTPException(status_code=400, detail="MODEL_API_CONFIG_ERROR: 模型API未配置或配置有误")

    body = payload.model_dump()
    if not body.get("model"):
        body["model"] = model_name

    url = f"{base_url}/chat/completions"

    body["stream"] = False

    async with httpx.AsyncClient(timeout=None) as client:
        try:
            resp = await client.post(url, headers=_build_headers(api_key), json=body)
        except httpx.HTTPError as exc:
            detail = f"{exc.__class__.__name__}: {repr(exc)}"
            raise HTTPException(status_code=502, detail=detail) from exc

        if resp.status_code >= 400:
            raise HTTPException(status_code=resp.status_code, detail=resp.text)

        return resp.json()
