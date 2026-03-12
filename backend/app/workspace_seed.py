from __future__ import annotations

import json
import os


def _to_text(value: object, fallback: str = "") -> str:
    text = str(value or "").strip()
    return text or fallback


def _load_json_file(path: str) -> dict:
    try:
        with open(path, "r", encoding="utf-8") as fh:
            data = json.load(fh)
        if isinstance(data, dict):
            return data
    except Exception:
        return {}
    return {}


def load_workspace_seed_config() -> dict:
    config_path = _to_text(
        os.getenv("DEFAULT_WORKSPACE_SEED_PATH", ""),
        os.path.join(os.path.dirname(__file__), "workspace_seed_defaults.json"),
    )
    data = _load_json_file(config_path)
    if not isinstance(data, dict):
        return {}
    return data
