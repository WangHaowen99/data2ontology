from __future__ import annotations

from typing import Any
from urllib.parse import quote_plus

from fastapi import HTTPException
from sqlalchemy import create_engine, text
from sqlalchemy.exc import SQLAlchemyError

from .db import fetch_all, fetch_one, resolve_workspace_id

def _normalize_db_type(db_type: str) -> str:
    value = str(db_type or "").strip().lower()
    if value == "postgres":
        return "postgresql"
    return value


def _build_url(conn: dict[str, Any]) -> str:
    db_type = _normalize_db_type(conn.get("db_type"))
    host = str(conn.get("host") or "")
    port = int(conn.get("port") or 0)
    username = str(conn.get("username") or "")
    password = str(conn.get("password") or "")
    database = str(conn.get("database_name") or "")
    user_enc = quote_plus(username)
    pwd_enc = quote_plus(password)
    if db_type == "mysql":
        return (
            f"mysql+pymysql://{user_enc}:{pwd_enc}@{host}:{port}/{database}"
            "?connect_timeout=5&read_timeout=10&write_timeout=10"
        )
    if db_type == "postgresql":
        stmt_timeout = quote_plus("-c statement_timeout=10000")
        return (
            f"postgresql+psycopg2://{user_enc}:{pwd_enc}@{host}:{port}/{database}"
            f"?connect_timeout=5&options={stmt_timeout}"
        )
    if db_type == "sqlite":
        return f"sqlite:///{database}"
    raise HTTPException(status_code=400, detail="Unsupported db_type")


def _list_tables_sql(db_type: str) -> str:
    kind = _normalize_db_type(db_type)
    if kind == "mysql":
        return "SHOW FULL TABLES"
    if kind == "postgresql":
        return "SELECT table_name FROM information_schema.tables WHERE table_schema = 'public'"
    if kind == "sqlite":
        return "SELECT name AS table_name FROM sqlite_master WHERE type='table'"
    raise HTTPException(status_code=400, detail="Unsupported db_type")


def _list_tables_sql_for_connection(row: dict[str, Any]) -> str:
    db_type = _normalize_db_type(row.get("db_type"))
    if db_type == "mysql":
        database = str(row.get("database_name") or "").strip()
        if database:
            escaped = database.replace("`", "``")
            return f"SHOW FULL TABLES FROM `{escaped}`"
    return _list_tables_sql(db_type)


def _quote_table_name(table_name: str, db_type: str) -> str:
    kind = _normalize_db_type(db_type)
    if kind == "mysql":
        return f"`{table_name.replace('`', '``')}`"
    escaped = table_name.replace('"', '""')
    return f'"{escaped}"'


def list_workspace_connections(
    workspace_id: int | None = None,
    connection_id: int | None = None,
) -> tuple[int, list[dict[str, Any]]]:
    ws_id = resolve_workspace_id(workspace_id)
    if connection_id and int(connection_id) > 0:
        rows = fetch_all(
            """
            SELECT id, db_type, host, port, username, password, database_name
            FROM db_connections
            WHERE workspace_id = ? AND id = ?
            ORDER BY created_at DESC, id DESC
            """,
            (ws_id, int(connection_id)),
        )
        return ws_id, list(rows or [])

    rows = fetch_all(
        """
        SELECT id, db_type, host, port, username, password, database_name
        FROM db_connections
        WHERE workspace_id = ?
        ORDER BY created_at DESC, id DESC
        """,
        (ws_id,),
    )
    return ws_id, list(rows or [])


def get_latest_workspace_connection(workspace_id: int | None = None) -> tuple[int, dict[str, Any] | None]:
    ws_id = resolve_workspace_id(workspace_id)
    row = fetch_one(
        """
        SELECT id, db_type, host, port, username, password, database_name
        FROM db_connections
        WHERE workspace_id = ?
        ORDER BY created_at DESC, id DESC
        LIMIT 1
        """,
        (ws_id,),
    )
    return ws_id, row


def _list_tables_from_connection(row: dict[str, Any]) -> list[str]:
    db_type = _normalize_db_type(row.get("db_type"))
    url = _build_url(row)
    engine = create_engine(url, pool_pre_ping=True)
    try:
        sql = _list_tables_sql_for_connection(row)
        with engine.connect() as conn:
            rows = conn.execute(text(sql)).fetchall()
        return [str(item[0]) for item in rows if item and item[0] is not None]
    finally:
        engine.dispose()


def _preview_table_from_connection(
    row: dict[str, Any],
    *,
    table_name: str,
    limit: int,
) -> dict[str, Any] | None:
    requested = str(table_name or "").strip().casefold()
    if not requested:
        return None

    db_type = _normalize_db_type(row.get("db_type"))
    sql = _list_tables_sql_for_connection(row)
    url = _build_url(row)
    engine = create_engine(url, pool_pre_ping=True)
    try:
        with engine.connect() as conn:
            table_rows = conn.execute(text(sql)).fetchall()
            table_lookup = {
                str(item[0]).casefold(): str(item[0])
                for item in table_rows
                if item and item[0] is not None
            }
            actual_name = table_lookup.get(requested)
            if not actual_name:
                return None
            quoted_table = _quote_table_name(actual_name, db_type)
            result = conn.execute(text(f"SELECT * FROM {quoted_table} LIMIT {limit}"))
            columns = list(result.keys())
            data = [list(record) for record in result.fetchall()]
            return {"name": actual_name, "columns": columns, "data": data}
    finally:
        engine.dispose()


def list_workspace_tables(
    workspace_id: int | None = None,
    *,
    raise_on_error: bool = False,
    connection_id: int | None = None,
) -> list[str]:
    _, rows = list_workspace_connections(workspace_id, connection_id)
    if not rows:
        return []

    tables: list[str] = []
    seen: set[str] = set()
    last_error: Exception | None = None
    had_success = False
    for row in rows:
        try:
            current_tables = _list_tables_from_connection(row)
            had_success = True
        except (SQLAlchemyError, HTTPException) as exc:
            last_error = exc
            continue

        for table_name in current_tables:
            key = table_name.casefold()
            if key in seen:
                continue
            seen.add(key)
            tables.append(table_name)

    if tables:
        return tables
    if raise_on_error and last_error is not None and not had_success:
        raise last_error
    return []


def list_workspace_tables_with_connection(
    workspace_id: int | None = None,
    *,
    raise_on_error: bool = False,
    connection_id: int | None = None,
) -> list[dict[str, Any]]:
    """返回带有connection_id的表列表"""
    _, rows = list_workspace_connections(workspace_id, connection_id)
    if not rows:
        return []

    tables: list[dict[str, Any]] = []
    seen: set[str] = set()
    last_error: Exception | None = None
    had_success = False

    for row in rows:
        if not isinstance(row, dict):
            continue
        conn_id = int(row.get("id") or 0)
        try:
            current_tables = _list_tables_from_connection(row)
            had_success = True
        except (SQLAlchemyError, HTTPException) as exc:
            last_error = exc
            continue

        for table_name in current_tables:
            key = table_name.casefold()
            if key in seen:
                continue
            seen.add(key)
            tables.append({
                "name": table_name,
                "connection_id": conn_id,
            })

    if tables:
        return tables
    if raise_on_error and last_error is not None and not had_success:
        raise last_error
    return []


def preview_workspace_table(
    table_name: str,
    *,
    workspace_id: int | None = None,
    limit: int = 50,
    connection_id: int | None = None,
) -> dict[str, Any]:
    _, rows = list_workspace_connections(workspace_id, connection_id)
    if not rows:
        raise HTTPException(
            status_code=400,
            detail="No structured data connection configured for current workspace",
        )
    if not str(table_name or "").strip():
        raise HTTPException(status_code=400, detail="Invalid table name")

    safe_limit = max(1, min(int(limit or 50), 200))
    last_error: Exception | None = None
    for row in rows:
        try:
            preview = _preview_table_from_connection(row, table_name=table_name, limit=safe_limit)
            if preview is not None:
                return preview
        except (SQLAlchemyError, HTTPException) as exc:
            last_error = exc
            continue

    if last_error is not None:
        if isinstance(last_error, HTTPException):
            raise last_error
        raise HTTPException(status_code=400, detail=str(last_error)) from last_error
    raise HTTPException(status_code=404, detail=f"Table not found: {table_name}")
