import glob
import os
import re
from datetime import datetime
from typing import Any

from fastapi import APIRouter, Depends, File, HTTPException, Query, UploadFile
from pydantic import BaseModel

from ..config import FILES_DIR
from ..db import execute, fetch_all, fetch_one, resolve_ws
from ..schemas import FileContentResponse, FileInfo, FileListResponse
from .auth import get_current_user

router = APIRouter(prefix="/api/files", tags=["files"])


def _count_chars(text: str | None) -> int:
    if not text:
        return 0
    return len(re.sub(r"\s+", "", text))


class FileUpdatePayload(BaseModel):
    content: str


@router.post("/upload", response_model=FileInfo)
async def upload_file(file: UploadFile = File(...), workspace_id: int | None = Query(default=None), current_user: dict[str, Any] = Depends(get_current_user)):
    ws_id = resolve_ws(current_user, workspace_id)
    if not file.filename:
        raise HTTPException(status_code=400, detail="Missing filename")

    content = await file.read()
    size = len(content)
    text_content = content.decode("utf-8", errors="replace")
    created_at = datetime.utcnow().isoformat()

    os.makedirs(FILES_DIR, exist_ok=True)
    safe_name = file.filename.replace("..", "_")
    path = os.path.join(FILES_DIR, f"ws{ws_id}_{int(datetime.utcnow().timestamp())}_{safe_name}")

    with open(path, "wb") as f:
        f.write(content)

    file_id = execute(
        "INSERT INTO files (workspace_id, name, size, path, content, created_at) VALUES (?, ?, ?, ?, ?, ?) RETURNING id",
        (ws_id, file.filename, size, path, text_content, created_at),
    )

    return {
        "id": file_id,
        "name": file.filename,
        "size": size,
        "created_at": created_at,
        "word_count": _count_chars(text_content),
    }


@router.get("", response_model=FileListResponse)
def list_files(workspace_id: int | None = Query(default=None), current_user: dict[str, Any] = Depends(get_current_user)):
    ws_id = resolve_ws(current_user, workspace_id)
    rows = fetch_all(
        "SELECT id, name, size, created_at, content FROM files WHERE workspace_id = ? ORDER BY id DESC",
        (ws_id,),
    )
    return {
        "files": [
            {
                "id": row["id"],
                "name": row["name"],
                "size": row["size"],
                "created_at": row["created_at"],
                "word_count": _count_chars(row.get("content")),
            }
            for row in rows
        ]
    }


@router.get("/{file_id}", response_model=FileContentResponse)
def get_file(file_id: int, workspace_id: int | None = Query(default=None), current_user: dict[str, Any] = Depends(get_current_user)):
    ws_id = resolve_ws(current_user, workspace_id)
    row = fetch_one("SELECT id, name, path, content FROM files WHERE id = ? AND workspace_id = ?", (file_id, ws_id))
    if not row:
        raise HTTPException(status_code=404, detail="File not found")

    db_content = row.get("content") or ""
    if db_content:
        return {
            "id": row["id"],
            "name": row["name"],
            "content": db_content,
        }

    file_path = row["path"]
    if not file_path or not os.path.exists(file_path):
        name = row["name"]
        candidates = []
        if name:
            candidates.append(os.path.join(FILES_DIR, name))
            candidates.extend(glob.glob(os.path.join(FILES_DIR, f"*_{name}")))
        file_path = next((p for p in candidates if os.path.exists(p)), None)
        if not file_path:
            raise HTTPException(status_code=404, detail="File content missing")
        size = os.path.getsize(file_path)
        with open(file_path, "r", encoding="utf-8", errors="replace") as f:
            content = f.read()
        execute(
            "UPDATE files SET path = ?, size = ?, content = ? WHERE id = ? AND workspace_id = ?",
            (file_path, size, content, file_id, ws_id),
        )
        return {
            "id": row["id"],
            "name": row["name"],
            "content": content,
        }

    with open(file_path, "r", encoding="utf-8", errors="replace") as f:
        content = f.read()

    return {
        "id": row["id"],
        "name": row["name"],
        "content": content,
    }


@router.put("/{file_id}")
def update_file(file_id: int, payload: FileUpdatePayload, workspace_id: int | None = Query(default=None), current_user: dict[str, Any] = Depends(get_current_user)):
    ws_id = resolve_ws(current_user, workspace_id)
    row = fetch_one("SELECT id, path FROM files WHERE id = ? AND workspace_id = ?", (file_id, ws_id))
    if not row:
        raise HTTPException(status_code=404, detail="File not found")

    content = payload.content or ""
    file_path = row["path"]
    if not file_path:
        raise HTTPException(status_code=500, detail="File path missing")

    os.makedirs(os.path.dirname(file_path), exist_ok=True)
    with open(file_path, "w", encoding="utf-8") as f:
        f.write(content)

    size = len(content.encode("utf-8"))
    execute("UPDATE files SET size = ?, content = ? WHERE id = ? AND workspace_id = ?", (size, content, file_id, ws_id))
    return {"id": file_id, "size": size}


@router.delete("/{file_id}")
def delete_file(file_id: int, workspace_id: int | None = Query(default=None), current_user: dict[str, Any] = Depends(get_current_user)):
    ws_id = resolve_ws(current_user, workspace_id)
    row = fetch_one("SELECT id, path FROM files WHERE id = ? AND workspace_id = ?", (file_id, ws_id))
    if not row:
        raise HTTPException(status_code=404, detail="File not found")

    file_path = row["path"]
    if file_path and os.path.exists(file_path):
        try:
            os.remove(file_path)
        except OSError:
            pass

    execute("DELETE FROM files WHERE id = ? AND workspace_id = ?", (file_id, ws_id))
    return {"success": True}
