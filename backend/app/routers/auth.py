from __future__ import annotations

from datetime import datetime, timedelta
from contextvars import ContextVar
import json
from typing import Any

from fastapi import APIRouter, Depends, HTTPException, status
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from jose import JWTError, jwt
from passlib.context import CryptContext
from pydantic import BaseModel

from ..config import JWT_ALGORITHM, JWT_EXPIRE_HOURS, JWT_SECRET
from ..config import (
    DEFAULT_DB_TYPE,
    DEFAULT_DB_HOST,
    DEFAULT_DB_PORT,
    DEFAULT_DB_USERNAME,
    DEFAULT_DB_PASSWORD,
    DEFAULT_DB_DATABASE,
    OPENAI_API_KEY,
    OPENAI_BASE_URL,
    OPENAI_MODEL,
)
from ..db import execute, fetch_one, get_connection
from ..workspace_seed import load_workspace_seed_config

router = APIRouter(prefix="/api/auth", tags=["auth"])

pwd_context = CryptContext(schemes=["bcrypt"], deprecated="auto")
bearer_scheme = HTTPBearer(auto_error=False)
_current_user_ctx: ContextVar[dict[str, Any] | None] = ContextVar("current_user", default=None)


class RegisterRequest(BaseModel):
    username: str
    password: str


class LoginRequest(BaseModel):
    username: str
    password: str


class TokenResponse(BaseModel):
    token: str
    user: dict[str, Any]


def _utc_now() -> str:
    return datetime.utcnow().isoformat()


def _default_model_api_seed() -> dict[str, str]:
    return {
        "base_url": str(OPENAI_BASE_URL or "https://api.openai.com/v1").strip().rstrip("/"),
        "api_key": str(OPENAI_API_KEY or "").strip(),
        "model_name": str(OPENAI_MODEL or "gpt-4o-mini").strip(),
    }


def _normalize_db_type(value: Any) -> str:
    db_type = str(value or "").strip().lower()
    if db_type == "postgres":
        return "postgresql"
    return db_type


def _create_token(user_id: int, workspace_id: int, username: str) -> str:
    payload = {
        "user_id": user_id,
        "workspace_id": workspace_id,
        "username": username,
        "exp": datetime.utcnow() + timedelta(hours=JWT_EXPIRE_HOURS),
    }
    return jwt.encode(payload, JWT_SECRET, algorithm=JWT_ALGORITHM)


def _decode_token(token: str) -> dict[str, Any]:
    try:
        return jwt.decode(token, JWT_SECRET, algorithms=[JWT_ALGORITHM])
    except JWTError as exc:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="无效或过期的令牌",
        ) from exc


def get_current_user(
    credentials: HTTPAuthorizationCredentials | None = Depends(bearer_scheme),
) -> dict[str, Any]:
    if not credentials:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="请先登录",
        )
    user = _decode_token(credentials.credentials)
    _current_user_ctx.set(user)
    return user


def get_current_user_context() -> dict[str, Any] | None:
    return _current_user_ctx.get()


def get_current_user_id_optional() -> int:
    current_user = get_current_user_context() or {}
    return int(current_user.get("user_id") or 0)


@router.post("/register", response_model=TokenResponse)
def register(payload: RegisterRequest):
    username = (payload.username or "").strip()
    password = (payload.password or "").strip()
    if not username or len(username) < 2:
        raise HTTPException(status_code=400, detail="用户名至少2个字符")
    if not password or len(password) < 4:
        raise HTTPException(status_code=400, detail="密码至少4个字符")

    existing = fetch_one("SELECT id FROM users WHERE lower(username) = lower(?)", (username,))
    if existing:
        raise HTTPException(status_code=400, detail="用户名已存在")

    password_hash = pwd_context.hash(password)
    now = _utc_now()

    seed_config = load_workspace_seed_config()
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            # Create user first (to get user_id)
            cur.execute(
                "INSERT INTO users (username, password_hash, workspace_id, created_at) VALUES (%s, %s, 0, %s) RETURNING id",
                (username, password_hash, now),
            )
            user_row = cur.fetchone()
            user_id = int(user_row["id"])

            # Create default workspace for user
            cur.execute(
                "INSERT INTO workspaces (name, user_id, is_active, created_at, updated_at) VALUES (%s, %s, 1, %s, %s) RETURNING id",
                ("默认工作空间", user_id, now, now),
            )
            ws_row = cur.fetchone()
            workspace_id = int(ws_row["id"])

            # Update user with workspace_id
            cur.execute(
                "UPDATE users SET workspace_id = %s WHERE id = %s",
                (workspace_id, user_id),
            )

            default_model_api = _default_model_api_seed()
            cur.execute(
                """
                INSERT INTO user_model_config (user_id, base_url, api_key, model_name, updated_at)
                VALUES (%s, %s, %s, %s, %s)
                ON CONFLICT (user_id) DO NOTHING
                """,
                (
                    user_id,
                    default_model_api["base_url"],
                    default_model_api["api_key"],
                    default_model_api["model_name"],
                    now,
                ),
            )

            # Ensure ontology_docs row
            cur.execute(
                "INSERT INTO ontology_docs (workspace_id, content, updated_at) VALUES (%s, '', %s) ON CONFLICT (workspace_id) DO NOTHING",
                (workspace_id, now),
            )

            # Seed default workspace data (server-configurable)
            competency_questions = seed_config.get("competency_questions") or []
            for item in competency_questions:
                question = str(item.get("question") or "").strip()
                if not question:
                    continue
                cur.execute(
                    """
                    INSERT INTO competency_questions
                        (workspace_id, question, solution_clue, is_compliant, compliance_reason, compliance_checked_at, created_at, updated_at)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                    """,
                    (
                        workspace_id,
                        question,
                        str(item.get("solution_clue") or ""),
                        item.get("is_compliant"),
                        str(item.get("compliance_reason") or ""),
                        str(item.get("compliance_checked_at") or ""),
                        now,
                        now,
                    ),
                )

            files = seed_config.get("files") or []
            for item in files:
                name = str(item.get("name") or "").strip()
                if not name:
                    continue
                content = str(item.get("content") or "")
                path = str(item.get("path") or "") or None
                size = len(content.encode("utf-8"))
                cur.execute(
                    """
                    INSERT INTO files (workspace_id, name, size, path, content, created_at)
                    VALUES (%s, %s, %s, %s, %s, %s)
                    """,
                    (workspace_id, name, size, path, content, now),
                )

            planning_state = seed_config.get("planning_state") or {}
            if planning_state:
                cur.execute(
                    """
                    INSERT INTO planning_state (workspace_id, selected_tables, selected_file_ids, concept_nodes, concept_graph, updated_at)
                    VALUES (%s, %s, %s, %s, %s, %s)
                    ON CONFLICT (workspace_id) DO NOTHING
                    """,
                    (
                        workspace_id,
                        json.dumps(planning_state.get("selected_tables") or []),
                        json.dumps(planning_state.get("selected_file_ids") or []),
                        json.dumps(planning_state.get("concept_nodes") or []),
                        json.dumps(planning_state.get("concept_graph") or {}),
                        now,
                    ),
                )

            ontology_doc = seed_config.get("ontology_doc")
            if isinstance(ontology_doc, str) and ontology_doc.strip():
                cur.execute(
                    "UPDATE ontology_docs SET content = %s, updated_at = %s WHERE workspace_id = %s",
                    (ontology_doc, now, workspace_id),
                )

            ontology_model = seed_config.get("ontology_model") or None
            if ontology_model:
                name = str(ontology_model.get("name") or "seed-ontology").strip()
                data = ontology_model.get("data") or {}
                model_data = data if isinstance(data, str) else json.dumps(data, ensure_ascii=False)
                cur.execute(
                    """
                    INSERT INTO ontology_models (workspace_id, name, data, created_at, updated_at)
                    VALUES (%s, %s, %s, %s, %s)
                    """,
                    (workspace_id, name, model_data, now, now),
                )

            ontology_version = seed_config.get("ontology_version") or None
            if ontology_version:
                name = str(ontology_version.get("name") or "seed-version").strip()
                data = ontology_version.get("data") or {}
                version_data = data if isinstance(data, str) else json.dumps(data, ensure_ascii=False)
                is_published = int(ontology_version.get("is_published") or 0)
                published_at = str(ontology_version.get("published_at") or "") or None
                cur.execute(
                    """
                    INSERT INTO ontology_versions (workspace_id, name, data, is_published, published_at, created_at)
                    VALUES (%s, %s, %s, %s, %s, %s)
                    """,
                    (workspace_id, name, version_data, is_published, published_at, now),
                )

            # Auto-create default db connection if configured
            seeded_db_connections = False
            seed_db_connections = seed_config.get("db_connections") or []
            if seed_db_connections:
                for item in seed_db_connections:
                    db_type = _normalize_db_type(item.get("db_type"))
                    host = str(item.get("host") or "").strip()
                    port = int(item.get("port") or 0)
                    username_val = str(item.get("username") or "").strip()
                    password_val = str(item.get("password") or "").strip()
                    database_name = str(item.get("database_name") or "").strip()
                    if not (db_type and host and database_name and port > 0):
                        continue
                    cur.execute(
                        """INSERT INTO db_connections
                           (workspace_id, db_type, host, port, username, password, database_name, created_at)
                           VALUES (%s, %s, %s, %s, %s, %s, %s, %s)""",
                        (
                            workspace_id,
                            db_type,
                            host,
                            port,
                            username_val,
                            password_val,
                            database_name,
                            now,
                        ),
                    )
                seeded_db_connections = True
            elif seed_config.get("use_default_db_connection"):
                if DEFAULT_DB_TYPE and DEFAULT_DB_HOST and DEFAULT_DB_DATABASE:
                    cur.execute(
                        """INSERT INTO db_connections
                           (workspace_id, db_type, host, port, username, password, database_name, created_at)
                           VALUES (%s, %s, %s, %s, %s, %s, %s, %s)""",
                        (
                            workspace_id,
                            _normalize_db_type(DEFAULT_DB_TYPE),
                            DEFAULT_DB_HOST,
                            DEFAULT_DB_PORT,
                            DEFAULT_DB_USERNAME or "",
                            DEFAULT_DB_PASSWORD or "",
                            DEFAULT_DB_DATABASE,
                            now,
                        ),
                    )
                    seeded_db_connections = True

            if not seeded_db_connections and DEFAULT_DB_TYPE and DEFAULT_DB_HOST and DEFAULT_DB_DATABASE:
                cur.execute(
                    """INSERT INTO db_connections
                       (workspace_id, db_type, host, port, username, password, database_name, created_at)
                       VALUES (%s, %s, %s, %s, %s, %s, %s, %s)""",
                    (
                        workspace_id,
                        _normalize_db_type(DEFAULT_DB_TYPE),
                        DEFAULT_DB_HOST,
                        DEFAULT_DB_PORT,
                        DEFAULT_DB_USERNAME or "",
                        DEFAULT_DB_PASSWORD or "",
                        DEFAULT_DB_DATABASE,
                        now,
                    ),
                )

        conn.commit()
    except HTTPException:
        conn.rollback()
        raise
    except Exception as exc:
        conn.rollback()
        import logging
        logging.getLogger(__name__).error("register failed: %s", exc)
        raise HTTPException(status_code=400, detail=f"注册失败: {exc}") from exc
    finally:
        conn.close()

    token = _create_token(user_id, workspace_id, username)
    return {
        "token": token,
        "user": {
            "id": user_id,
            "username": username,
            "workspace_id": workspace_id,
        },
    }


@router.post("/login", response_model=TokenResponse)
def login(payload: LoginRequest):
    username = (payload.username or "").strip()
    password = (payload.password or "").strip()
    if not username or not password:
        raise HTTPException(status_code=400, detail="请输入用户名和密码")

    row = fetch_one(
        "SELECT id, username, password_hash, workspace_id FROM users WHERE lower(username) = lower(?)",
        (username,),
    )
    if not row:
        raise HTTPException(status_code=401, detail="用户名或密码错误")
    if not pwd_context.verify(password, str(row["password_hash"])):
        raise HTTPException(status_code=401, detail="用户名或密码错误")

    user_id = int(row["id"])
    workspace_id = int(row["workspace_id"])
    real_username = str(row["username"])

    token = _create_token(user_id, workspace_id, real_username)
    return {
        "token": token,
        "user": {
            "id": user_id,
            "username": real_username,
            "workspace_id": workspace_id,
        },
    }


@router.get("/me")
def get_me(current_user: dict[str, Any] = Depends(get_current_user)):
    return {
        "id": current_user.get("user_id"),
        "username": current_user.get("username"),
        "workspace_id": current_user.get("workspace_id"),
    }
