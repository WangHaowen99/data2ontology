from typing import Any

from fastapi import APIRouter, Depends, Query

from ..db import resolve_ws
from ..schemas import TableListResponse, TablePreviewResponse
from ..structured_source import list_workspace_tables, list_workspace_tables_with_connection, preview_workspace_table
from .auth import get_current_user

router = APIRouter(prefix="/api", tags=["data"])


@router.get("/tables", response_model=TableListResponse)
def list_tables(
    workspace_id: int | None = Query(default=None),
    connection_id: int | None = Query(default=None, ge=1),
    current_user: dict[str, Any] = Depends(get_current_user),
):
    ws_id = resolve_ws(current_user, workspace_id)
    return {"tables": list_workspace_tables(ws_id, connection_id=connection_id)}


@router.get("/tables-with-connection")
def list_tables_with_connection_info(
    workspace_id: int | None = Query(default=None),
    connection_id: int | None = Query(default=None, ge=1),
    current_user: dict[str, Any] = Depends(get_current_user),
):
    """返回带有connection_id的表列表，用于支持多数据库连接场景"""
    ws_id = resolve_ws(current_user, workspace_id)
    return {"tables": list_workspace_tables_with_connection(ws_id, connection_id=connection_id)}


@router.get("/tables/{table_name}/preview", response_model=TablePreviewResponse)
def preview_table(
    table_name: str,
    workspace_id: int | None = Query(default=None),
    connection_id: int | None = Query(default=None, ge=1),
    current_user: dict[str, Any] = Depends(get_current_user),
):
    ws_id = resolve_ws(current_user, workspace_id)
    return preview_workspace_table(table_name, workspace_id=ws_id, limit=50, connection_id=connection_id)

