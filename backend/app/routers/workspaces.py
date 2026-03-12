from __future__ import annotations

from datetime import datetime
import os

from fastapi import APIRouter, Depends, HTTPException
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from jose import JWTError, jwt

from ..config import JWT_ALGORITHM, JWT_SECRET
from ..db import execute, fetch_all, fetch_one, get_connection
from ..schemas import (
    WorkspaceCreateRequest,
    WorkspaceListResponse,
    WorkspaceResponse,
)

router = APIRouter(prefix="/api/workspaces", tags=["workspaces"])

bearer_scheme = HTTPBearer(auto_error=False)


def _get_user_id(credentials: HTTPAuthorizationCredentials | None = Depends(bearer_scheme)) -> int:
    """Extract user_id from JWT. Returns 0 if no token (backward compatible)."""
    if not credentials:
        return 0
    try:
        payload = jwt.decode(credentials.credentials, JWT_SECRET, algorithms=[JWT_ALGORITHM])
        return int(payload.get("user_id") or 0)
    except (JWTError, Exception):
        return 0


def _workspace_from_row(row) -> dict:
    return {
        "id": row["id"],
        "name": row["name"],
        "is_active": bool(row["is_active"]),
        "created_at": row["created_at"],
        "updated_at": row["updated_at"],
    }


@router.get("", response_model=WorkspaceListResponse)
def list_workspaces(user_id: int = Depends(_get_user_id)):
    if user_id > 0:
        rows = fetch_all(
            "SELECT id, name, is_active, created_at, updated_at FROM workspaces WHERE user_id = ? ORDER BY id",
            (user_id,),
        )
    else:
        rows = fetch_all(
            "SELECT id, name, is_active, created_at, updated_at FROM workspaces WHERE user_id = 0 ORDER BY id",
        )

    active_workspace_id = 0
    if rows:
        active_row = next(
            (row for row in rows if int(row["is_active"] or 0) == 1),
            None,
        )
        active_workspace_id = int(active_row["id"]) if active_row else int(rows[0]["id"])

    return {
        "workspaces": [_workspace_from_row(row) for row in rows],
        "active_workspace_id": active_workspace_id,
    }


@router.post("", response_model=WorkspaceResponse)
def create_workspace(payload: WorkspaceCreateRequest, user_id: int = Depends(_get_user_id)):
    name = (payload.name or "").strip()
    if not name:
        raise HTTPException(status_code=400, detail="Workspace name required")

    if user_id > 0:
        existing = fetch_one(
            "SELECT id FROM workspaces WHERE lower(name) = lower(?) AND user_id = ?",
            (name, user_id),
        )
    else:
        existing = fetch_one(
            "SELECT id FROM workspaces WHERE lower(name) = lower(?) AND user_id = 0",
            (name,),
        )
    if existing:
        raise HTTPException(status_code=400, detail="Workspace already exists")

    now = datetime.utcnow().isoformat()
    try:
        workspace_id = execute(
            "INSERT INTO workspaces (name, user_id, is_active, created_at, updated_at) VALUES (?, ?, 0, ?, ?) RETURNING id",
            (name, user_id, now, now),
        )
    except Exception as exc:
        raise HTTPException(status_code=400, detail="Workspace already exists") from exc

    # Ensure ontology_docs row
    execute(
        "INSERT INTO ontology_docs (workspace_id, content, updated_at) VALUES (?, '', ?) ON CONFLICT (workspace_id) DO NOTHING",
        (workspace_id, now),
    )

    row = fetch_one(
        "SELECT id, name, is_active, created_at, updated_at FROM workspaces WHERE id = ?",
        (workspace_id,),
    )
    if not row:
        raise HTTPException(status_code=500, detail="Workspace created but not found")
    return _workspace_from_row(row)


@router.put("/{workspace_id}/activate", response_model=WorkspaceResponse)
def activate_workspace(workspace_id: int, user_id: int = Depends(_get_user_id)):
    row = fetch_one(
        "SELECT id, name, is_active, created_at, updated_at FROM workspaces WHERE id = ?",
        (workspace_id,),
    )
    if not row:
        raise HTTPException(status_code=404, detail="Workspace not found")

    # Verify ownership
    ws_row = fetch_one("SELECT user_id FROM workspaces WHERE id = ?", (workspace_id,))
    if user_id > 0 and ws_row and int(ws_row.get("user_id") or 0) != user_id:
        raise HTTPException(status_code=403, detail="无权操作此工作空间")

    now = datetime.utcnow().isoformat()
    # Deactivate all user's workspaces, then activate this one
    if user_id > 0:
        execute("UPDATE workspaces SET is_active = 0 WHERE user_id = ?", (user_id,))
    else:
        execute("UPDATE workspaces SET is_active = 0 WHERE user_id = 0", ())
    execute(
        "UPDATE workspaces SET is_active = 1, updated_at = ? WHERE id = ?",
        (now, workspace_id),
    )

    updated = fetch_one(
        "SELECT id, name, is_active, created_at, updated_at FROM workspaces WHERE id = ?",
        (workspace_id,),
    )
    return _workspace_from_row(updated)


@router.delete("/{workspace_id}")
def delete_workspace(workspace_id: int, user_id: int = Depends(_get_user_id)):
    conn = get_connection()
    file_paths: list[str] = []
    active_workspace_id = None
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT id, is_active, user_id FROM workspaces WHERE id = %s",
                (workspace_id,),
            )
            target = cur.fetchone()
            if not target:
                raise HTTPException(status_code=404, detail="Workspace not found")

            # Verify ownership
            if user_id > 0 and int(target.get("user_id") or 0) != user_id:
                raise HTTPException(status_code=403, detail="无权操作此工作空间")

            # Count user's workspaces
            if user_id > 0:
                cur.execute("SELECT COUNT(1) AS cnt FROM workspaces WHERE user_id = %s", (user_id,))
            else:
                cur.execute("SELECT COUNT(1) AS cnt FROM workspaces WHERE user_id = 0")
            total_row = cur.fetchone()
            if total_row and int(total_row["cnt"] or 0) <= 1:
                raise HTTPException(status_code=400, detail="At least one workspace is required")

            cur.execute("SELECT path FROM files WHERE workspace_id = %s", (workspace_id,))
            file_rows = cur.fetchall()
            file_paths = [str(row["path"]) for row in file_rows if row.get("path")]

            cur.execute("DELETE FROM ontology_models WHERE workspace_id = %s", (workspace_id,))
            cur.execute("DELETE FROM ontology_versions WHERE workspace_id = %s", (workspace_id,))
            cur.execute("DELETE FROM ontology_docs WHERE workspace_id = %s", (workspace_id,))
            cur.execute("DELETE FROM files WHERE workspace_id = %s", (workspace_id,))
            cur.execute("DELETE FROM db_connections WHERE workspace_id = %s", (workspace_id,))
            cur.execute("DELETE FROM fusion_results WHERE workspace_id = %s", (workspace_id,))
            cur.execute("DELETE FROM fusion_state_ws WHERE workspace_id = %s", (workspace_id,))
            cur.execute("DELETE FROM fusion_docs_ws WHERE workspace_id = %s", (workspace_id,))
            cur.execute("DELETE FROM fusion_folders_ws WHERE workspace_id = %s", (workspace_id,))
            cur.execute("DELETE FROM competency_questions WHERE workspace_id = %s", (workspace_id,))
            cur.execute("DELETE FROM competency_chat_messages WHERE workspace_id = %s", (workspace_id,))
            cur.execute("DELETE FROM planning_state WHERE workspace_id = %s", (workspace_id,))
            cur.execute("DELETE FROM planning_chat_messages WHERE workspace_id = %s", (workspace_id,))
            cur.execute("DELETE FROM history_sql_config_ws WHERE workspace_id = %s", (workspace_id,))
            cur.execute("DELETE FROM ontology_deployments WHERE workspace_id = %s", (workspace_id,))
            cur.execute("DELETE FROM workspaces WHERE id = %s", (workspace_id,))

            if int(target["is_active"] or 0) == 1:
                now = datetime.utcnow().isoformat()
                if user_id > 0:
                    cur.execute("SELECT id FROM workspaces WHERE user_id = %s ORDER BY id LIMIT 1", (user_id,))
                else:
                    cur.execute("SELECT id FROM workspaces WHERE user_id = 0 ORDER BY id LIMIT 1")
                fallback = cur.fetchone()
                if fallback:
                    active_workspace_id = int(fallback["id"])
                    cur.execute(
                        "UPDATE workspaces SET is_active = 1, updated_at = %s WHERE id = %s",
                        (now, active_workspace_id),
                    )
            else:
                if user_id > 0:
                    cur.execute("SELECT id FROM workspaces WHERE user_id = %s AND is_active = 1 LIMIT 1", (user_id,))
                else:
                    cur.execute("SELECT id FROM workspaces WHERE user_id = 0 AND is_active = 1 LIMIT 1")
                active = cur.fetchone()
                if active:
                    active_workspace_id = int(active["id"])

        conn.commit()
    except HTTPException:
        conn.rollback()
        raise
    except Exception as exc:
        conn.rollback()
        raise HTTPException(status_code=500, detail="删除工作空间失败") from exc
    finally:
        conn.close()

    for file_path in file_paths:
        if file_path and os.path.exists(file_path):
            try:
                os.remove(file_path)
            except OSError:
                pass

    return {"success": True, "active_workspace_id": active_workspace_id}
