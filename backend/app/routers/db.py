from datetime import datetime
from typing import Any
from urllib.parse import quote_plus

from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy import create_engine, text
from sqlalchemy.exc import SQLAlchemyError

from ..db import execute, fetch_all, fetch_one, resolve_ws
from ..schemas import (
    DBConfig,
    DBConnection,
    DBConnectionList,
    DBPreviewRequest,
    DBTablesResponse,
    TablePreviewResponse,
)
from .auth import get_current_user

router = APIRouter(prefix="/api/db", tags=["db"])


def _normalize_db_type_value(value: Any) -> str:
    db_type = str(value or "").strip().lower()
    if db_type == "postgres":
        return "postgresql"
    return db_type


def _connection_identity(
    *,
    db_type: Any,
    host: Any,
    port: Any,
    username: Any,
    database: Any,
) -> tuple[str, str, int, str, str]:
    try:
        normalized_port = int(port)
    except Exception:
        normalized_port = 0
    return (
        _normalize_db_type_value(db_type),
        str(host or "").strip().lower(),
        normalized_port,
        str(username or "").strip().lower(),
        str(database or "").strip().lower(),
    )


def _get_user_id_and_workspace(
    current_user: dict[str, Any],
    workspace_id: int | None = None,
) -> tuple[int, int]:
    """Extract user_id and resolve workspace_id from JWT payload.

    If workspace_id is explicitly provided, use it (after ownership check).
    Otherwise use the user's DB-active workspace.
    """
    user_id = int(current_user.get("user_id") or 0)
    ws_id = resolve_ws(current_user, workspace_id)
    if ws_id <= 0:
        raise HTTPException(status_code=400, detail="无法确定工作空间")
    # Verify that workspace belongs to user
    if user_id > 0:
        owner_row = fetch_one(
            "SELECT user_id FROM workspaces WHERE id = ? LIMIT 1",
            (ws_id,),
        )
        if not owner_row or int(owner_row.get("user_id") or 0) != user_id:
            raise HTTPException(status_code=403, detail="无权操作此工作空间的连接")
    return user_id, ws_id


def _build_url(cfg: DBConfig) -> str:
    db_type = _normalize_db_type_value(cfg.db_type)
    user_enc = quote_plus(cfg.username)
    pass_enc = quote_plus(cfg.password)
    if db_type == "mysql":
        return f"mysql+pymysql://{user_enc}:{pass_enc}@{cfg.host}:{cfg.port}/{cfg.database}"
    if db_type == "postgresql":
        return f"postgresql+psycopg2://{user_enc}:{pass_enc}@{cfg.host}:{cfg.port}/{cfg.database}"
    if db_type == "sqlite":
        return f"sqlite:///{cfg.database}"
    raise HTTPException(status_code=400, detail="Unsupported db_type")


def _list_tables_sql(db_type: str, database: str | None = None) -> str:
    db_type = _normalize_db_type_value(db_type)
    if db_type == "mysql":
        db_name = str(database or "").strip()
        if db_name:
            escaped = db_name.replace("`", "``")
            return f"SHOW FULL TABLES FROM `{escaped}`"
        return "SHOW FULL TABLES"
    if db_type == "postgresql":
        return "SELECT table_name FROM information_schema.tables WHERE table_schema = 'public'"
    if db_type == "sqlite":
        return "SELECT name AS table_name FROM sqlite_master WHERE type='table'"
    return ""


def _quote_table_name(table_name: str, db_type: str) -> str:
    kind = _normalize_db_type_value(db_type)
    if kind == "mysql":
        return f"`{table_name.replace('`', '``')}`"
    escaped = table_name.replace('"', '""')
    return f'"{escaped}"'


@router.post("/ping")
def ping_db(cfg: DBConfig):
    try:
        url = _build_url(cfg)
        engine = create_engine(url, pool_pre_ping=True)
        with engine.connect() as conn:
            conn.execute(text("SELECT 1"))
        return {"ok": True}
    except SQLAlchemyError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@router.post("/tables", response_model=DBTablesResponse)
def list_tables(cfg: DBConfig):
    try:
        url = _build_url(cfg)
        engine = create_engine(url, pool_pre_ping=True)
        sql = _list_tables_sql(cfg.db_type.lower(), cfg.database)
        if not sql:
            raise HTTPException(status_code=400, detail="Unsupported db_type")
        with engine.connect() as conn:
            rows = conn.execute(text(sql)).fetchall()
        return {"tables": [row[0] for row in rows]}
    except SQLAlchemyError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@router.post("/preview", response_model=TablePreviewResponse)
def preview_table(payload: DBPreviewRequest):
    try:
        url = _build_url(payload)
        engine = create_engine(url, pool_pre_ping=True)
        limit = max(1, min(payload.limit, 200))
        db_type = _normalize_db_type_value(payload.db_type)
        sql = _list_tables_sql(db_type, payload.database)
        if not sql:
            raise HTTPException(status_code=400, detail="Unsupported db_type")
        requested_name = str(payload.table_name or "").strip().casefold()
        if not requested_name:
            raise HTTPException(status_code=400, detail="Invalid table name")
        with engine.connect() as conn:
            table_rows = conn.execute(text(sql)).fetchall()
            table_lookup = {
                str(item[0]).casefold(): str(item[0])
                for item in table_rows
                if item and item[0] is not None
            }
            actual_name = table_lookup.get(requested_name)
            if not actual_name:
                raise HTTPException(status_code=404, detail=f"Table not found: {payload.table_name}")
            quoted_table = _quote_table_name(actual_name, db_type)
            result = conn.execute(text(f"SELECT * FROM {quoted_table} LIMIT {limit}"))
            columns = list(result.keys())
            data = [list(row) for row in result.fetchall()]
        return {"name": actual_name, "columns": columns, "data": data}
    except SQLAlchemyError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@router.get("/connections", response_model=DBConnectionList)
def list_connections(
    workspace_id: int | None = Query(default=None),
    current_user: dict[str, Any] = Depends(get_current_user),
):
    _user_id, ws_id = _get_user_id_and_workspace(current_user, workspace_id)
    rows = fetch_all(
        """
        SELECT id, db_type, host, port, username, password, database_name, created_at
        FROM db_connections
        WHERE workspace_id = ?
        ORDER BY created_at DESC, id DESC
        LIMIT 20
        """,
        (ws_id,),
    )
    return {
        "connections": [
            {
                "id": row["id"],
                "db_type": row["db_type"],
                "host": row["host"],
                "port": row["port"],
                "username": row["username"],
                "password": row["password"],
                "database": row["database_name"],
                "created_at": row["created_at"],
            }
            for row in rows
        ]
    }


@router.post("/connections", response_model=DBConnection)
def save_connection(
    cfg: DBConfig,
    workspace_id: int | None = Query(default=None),
    current_user: dict[str, Any] = Depends(get_current_user),
):
    _user_id, ws_id = _get_user_id_and_workspace(current_user, workspace_id)
    created_at = datetime.utcnow().isoformat()
    normalized_db_type = _normalize_db_type_value(cfg.db_type)
    normalized_host = str(cfg.host or "").strip()
    normalized_username = str(cfg.username or "").strip()
    normalized_database = str(cfg.database or "").strip()
    normalized_password = str(cfg.password or "")
    normalized_port = int(cfg.port)

    all_rows = fetch_all(
        """
        SELECT id, db_type, host, port, username, database_name
        FROM db_connections
        WHERE workspace_id = ?
        ORDER BY created_at DESC, id DESC
        """,
        (ws_id,),
    )
    target_key = _connection_identity(
        db_type=normalized_db_type,
        host=normalized_host,
        port=normalized_port,
        username=normalized_username,
        database=normalized_database,
    )
    matched_ids: list[int] = []
    for row in all_rows:
        row_key = _connection_identity(
            db_type=row.get("db_type"),
            host=row.get("host"),
            port=row.get("port"),
            username=row.get("username"),
            database=row.get("database_name"),
        )
        if row_key == target_key:
            try:
                matched_ids.append(int(row.get("id") or 0))
            except Exception:
                continue

    if matched_ids:
        connection_id = matched_ids[0]
        execute(
            """
            UPDATE db_connections
            SET db_type = ?, host = ?, port = ?, username = ?, password = ?, database_name = ?, created_at = ?
            WHERE id = ?
            """,
            (
                normalized_db_type,
                normalized_host,
                normalized_port,
                normalized_username,
                normalized_password,
                normalized_database,
                created_at,
                connection_id,
            ),
        )
        for stale_id in matched_ids[1:]:
            if stale_id <= 0:
                continue
            execute(
                """
                UPDATE history_sql_config_ws
                SET connection_id = ?, updated_at = ?
                WHERE workspace_id = ? AND connection_id = ?
                """,
                (connection_id, created_at, ws_id, stale_id),
            )
            execute("DELETE FROM db_connections WHERE id = ? AND workspace_id = ?", (stale_id, ws_id))
    else:
        connection_id = execute(
            """
            INSERT INTO db_connections (workspace_id, db_type, host, port, username, password, database_name, created_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            RETURNING id
            """,
            (
                ws_id,
                normalized_db_type,
                normalized_host,
                normalized_port,
                normalized_username,
                normalized_password,
                normalized_database,
                created_at,
            ),
        )
    return {
        "id": connection_id,
        "db_type": normalized_db_type,
        "host": normalized_host,
        "port": normalized_port,
        "username": normalized_username,
        "password": normalized_password,
        "database": normalized_database,
        "created_at": created_at,
    }


@router.delete("/connections/{connection_id}")
def delete_connection(
    connection_id: int,
    workspace_id: int | None = Query(default=None),
    current_user: dict[str, Any] = Depends(get_current_user),
):
    _user_id, ws_id = _get_user_id_and_workspace(current_user, workspace_id)
    row = fetch_one(
        "SELECT id FROM db_connections WHERE id = ? AND workspace_id = ? LIMIT 1",
        (connection_id, ws_id),
    )
    if not row:
        raise HTTPException(status_code=404, detail="Connection not found")
    execute("DELETE FROM db_connections WHERE id = ? AND workspace_id = ?", (connection_id, ws_id))
    execute(
        "DELETE FROM history_sql_config_ws WHERE workspace_id = ? AND connection_id = ?",
        (ws_id, connection_id),
    )
    return {"ok": True}

