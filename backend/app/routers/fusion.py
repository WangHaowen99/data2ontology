from datetime import datetime
import json
from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import BaseModel

from ..db import execute, fetch_all, fetch_one, resolve_ws
from .auth import get_current_user
from ..schemas import (
    FusionDoc,
    FusionDocList,
    FusionFolder,
    FusionFolderList,
    FusionResult,
    FusionResultCreate,
    FusionResultList,
    FusionStatePayload,
    FusionStateResponse,
)

router = APIRouter(prefix="/api/fusion", tags=["fusion"])


class FusionDocUpdate(BaseModel):
    content: str


class FusionDocCreate(BaseModel):
    folder: str
    name: str
    content: str = ""


class FusionFolderCreate(BaseModel):
    name: str


def _normalize_key(value: str) -> str:
    return (value or "").strip().lower()


def _dedupe_folders(rows):
    seen = set()
    result = []
    for row in rows:
        key = _normalize_key(row["name"])
        if not key or key in seen:
            continue
        seen.add(key)
        result.append(row)
    return result


def _dedupe_docs(rows):
    seen = {}
    for row in rows:
        key = f"{_normalize_key(row['folder'])}::{_normalize_key(row['name'])}"
        if key not in seen:
            seen[key] = row
            continue
        existing = seen[key]
        if (row["updated_at"] or "") > (existing["updated_at"] or ""):
            seen[key] = row
        elif (row["updated_at"] or "") == (existing["updated_at"] or "") and row["id"] > existing["id"]:
            seen[key] = row
    return list(seen.values())


def _ensure_folder_exists(workspace_id: int, name: str) -> None:
    if not name:
        return
    row = fetch_one(
        "SELECT id FROM fusion_folders_ws WHERE workspace_id = ? AND lower(name) = lower(?)",
        (workspace_id, name),
    )
    if row:
        return
    created_at = datetime.utcnow().isoformat()
    execute(
        "INSERT OR IGNORE INTO fusion_folders_ws (workspace_id, name, created_at) VALUES (?, ?, ?)",
        (workspace_id, name, created_at),
    )


@router.post("", response_model=FusionResult)
def create_fusion_result(payload: FusionResultCreate, workspace_id: int | None = Query(default=None), current_user: dict[str, Any] = Depends(get_current_user)):
    ws_id = resolve_ws(current_user, workspace_id)
    created_at = datetime.utcnow().isoformat()
    result_id = execute(
        "INSERT INTO fusion_results (workspace_id, summary, markdown, created_at) VALUES (?, ?, ?, ?) RETURNING id",
        (ws_id, payload.summary, payload.markdown, created_at),
    )
    return {
        "id": result_id,
        "summary": payload.summary,
        "markdown": payload.markdown,
        "created_at": created_at,
    }


@router.get("", response_model=FusionResultList)
def list_fusion_results(workspace_id: int | None = Query(default=None), current_user: dict[str, Any] = Depends(get_current_user)):
    ws_id = resolve_ws(current_user, workspace_id)
    rows = fetch_all(
        """
        SELECT id, summary, markdown, created_at
        FROM fusion_results
        WHERE workspace_id = ?
        ORDER BY id DESC
        LIMIT 20
        """,
        (ws_id,),
    )
    return {
        "results": [
            {
                "id": row["id"],
                "summary": row["summary"],
                "markdown": row["markdown"],
                "created_at": row["created_at"],
            }
            for row in rows
        ]
    }


@router.get("/state", response_model=FusionStateResponse)
def get_fusion_state(workspace_id: int | None = Query(default=None), current_user: dict[str, Any] = Depends(get_current_user)):
    ws_id = resolve_ws(current_user, workspace_id)
    row = fetch_one("SELECT * FROM fusion_state_ws WHERE workspace_id = ?", (ws_id,))
    if not row:
        return {
            "structured_entities": [],
            "structured_relations": [],
            "unstructured_entities": [],
            "unstructured_relations": [],
            "fusion_entities": [],
            "fusion_relations": [],
            "summary": "",
            "markdown": "",
            "updated_at": "",
        }
    return {
        "structured_entities": json.loads(row["structured_entities"] or "[]"),
        "structured_relations": json.loads(row["structured_relations"] or "[]"),
        "unstructured_entities": json.loads(row["unstructured_entities"] or "[]"),
        "unstructured_relations": json.loads(row["unstructured_relations"] or "[]"),
        "fusion_entities": json.loads(row["fusion_entities"] or "[]"),
        "fusion_relations": json.loads(row["fusion_relations"] or "[]"),
        "summary": row["summary"] or "",
        "markdown": row["markdown"] or "",
        "updated_at": row["updated_at"] or "",
    }


@router.put("/state", response_model=FusionStateResponse)
def update_fusion_state(payload: FusionStatePayload, workspace_id: int | None = Query(default=None), current_user: dict[str, Any] = Depends(get_current_user)):
    ws_id = resolve_ws(current_user, workspace_id)
    updated_at = datetime.utcnow().isoformat()
    data = {
        "structured_entities": json.dumps(payload.structured_entities or [], ensure_ascii=False),
        "structured_relations": json.dumps(payload.structured_relations or [], ensure_ascii=False),
        "unstructured_entities": json.dumps(payload.unstructured_entities or [], ensure_ascii=False),
        "unstructured_relations": json.dumps(payload.unstructured_relations or [], ensure_ascii=False),
        "fusion_entities": json.dumps(payload.fusion_entities or [], ensure_ascii=False),
        "fusion_relations": json.dumps(payload.fusion_relations or [], ensure_ascii=False),
        "summary": payload.summary or "",
        "markdown": payload.markdown or "",
        "updated_at": updated_at,
    }
    existing = fetch_one("SELECT workspace_id FROM fusion_state_ws WHERE workspace_id = ?", (ws_id,))
    if existing:
        execute(
            """
            UPDATE fusion_state_ws
            SET structured_entities = ?, structured_relations = ?, unstructured_entities = ?,
                unstructured_relations = ?, fusion_entities = ?, fusion_relations = ?,
                summary = ?, markdown = ?, updated_at = ?
            WHERE workspace_id = ?
            """,
            (
                data["structured_entities"],
                data["structured_relations"],
                data["unstructured_entities"],
                data["unstructured_relations"],
                data["fusion_entities"],
                data["fusion_relations"],
                data["summary"],
                data["markdown"],
                data["updated_at"],
                ws_id,
            ),
        )
    else:
        execute(
            """
            INSERT INTO fusion_state_ws (
                workspace_id, structured_entities, structured_relations, unstructured_entities,
                unstructured_relations, fusion_entities, fusion_relations,
                summary, markdown, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                ws_id,
                data["structured_entities"],
                data["structured_relations"],
                data["unstructured_entities"],
                data["unstructured_relations"],
                data["fusion_entities"],
                data["fusion_relations"],
                data["summary"],
                data["markdown"],
                data["updated_at"],
            ),
        )

    return {
        "structured_entities": payload.structured_entities or [],
        "structured_relations": payload.structured_relations or [],
        "unstructured_entities": payload.unstructured_entities or [],
        "unstructured_relations": payload.unstructured_relations or [],
        "fusion_entities": payload.fusion_entities or [],
        "fusion_relations": payload.fusion_relations or [],
        "summary": payload.summary or "",
        "markdown": payload.markdown or "",
        "updated_at": updated_at,
    }


@router.get("/folders", response_model=FusionFolderList)
def list_fusion_folders(workspace_id: int | None = Query(default=None), current_user: dict[str, Any] = Depends(get_current_user)):
    ws_id = resolve_ws(current_user, workspace_id)
    rows = fetch_all(
        "SELECT id, name, created_at FROM fusion_folders_ws WHERE workspace_id = ? ORDER BY id",
        (ws_id,),
    )
    rows = _dedupe_folders(rows)
    return {
        "folders": [
            {
                "id": row["id"],
                "name": row["name"],
                "created_at": row["created_at"],
            }
            for row in rows
        ]
    }


@router.post("/folders", response_model=FusionFolder)
def create_fusion_folder(payload: FusionFolderCreate, workspace_id: int | None = Query(default=None), current_user: dict[str, Any] = Depends(get_current_user)):
    ws_id = resolve_ws(current_user, workspace_id)
    name = payload.name.strip()
    if not name:
        raise HTTPException(status_code=400, detail="Folder name required")
    existing = fetch_one(
        "SELECT id FROM fusion_folders_ws WHERE workspace_id = ? AND lower(name) = lower(?)",
        (ws_id, name),
    )
    if existing:
        raise HTTPException(status_code=400, detail="Folder already exists")
    created_at = datetime.utcnow().isoformat()
    folder_id = execute(
        "INSERT INTO fusion_folders_ws (workspace_id, name, created_at) VALUES (?, ?, ?) RETURNING id",
        (ws_id, name, created_at),
    )
    return {"id": folder_id, "name": name, "created_at": created_at}


@router.delete("/folders/{folder_id}")
def delete_fusion_folder(folder_id: int, workspace_id: int | None = Query(default=None), current_user: dict[str, Any] = Depends(get_current_user)):
    ws_id = resolve_ws(current_user, workspace_id)
    row = fetch_one(
        "SELECT id, name FROM fusion_folders_ws WHERE id = ? AND workspace_id = ?",
        (folder_id, ws_id),
    )
    if not row:
        raise HTTPException(status_code=404, detail="Folder not found")
    folder_name = row["name"]
    execute("DELETE FROM fusion_docs_ws WHERE workspace_id = ? AND folder = ?", (ws_id, folder_name))
    execute("DELETE FROM fusion_folders_ws WHERE id = ? AND workspace_id = ?", (folder_id, ws_id))
    return {"success": True}


@router.get("/docs", response_model=FusionDocList)
def list_fusion_docs(workspace_id: int | None = Query(default=None), current_user: dict[str, Any] = Depends(get_current_user)):
    ws_id = resolve_ws(current_user, workspace_id)
    rows = fetch_all(
        """
        SELECT id, folder, name, content, size, created_at, updated_at
        FROM fusion_docs_ws
        WHERE workspace_id = ?
        ORDER BY folder, id
        """,
        (ws_id,),
    )
    rows = _dedupe_docs(rows)
    rows = sorted(rows, key=lambda r: ((r["folder"] or ""), (r["name"] or ""), r["id"]))
    return {
        "files": [
            {
                "id": row["id"],
                "folder": row["folder"],
                "name": row["name"],
                "content": row["content"],
                "size": row["size"],
                "created_at": row["created_at"],
                "updated_at": row["updated_at"],
            }
            for row in rows
        ]
    }


@router.post("/docs", response_model=FusionDoc)
def create_fusion_doc(payload: FusionDocCreate, workspace_id: int | None = Query(default=None), current_user: dict[str, Any] = Depends(get_current_user)):
    ws_id = resolve_ws(current_user, workspace_id)
    folder = payload.folder.strip()
    name = payload.name.strip()
    if not folder or not name:
        raise HTTPException(status_code=400, detail="Folder and name required")
    existing = fetch_one(
        "SELECT id FROM fusion_docs_ws WHERE workspace_id = ? AND lower(folder) = lower(?) AND lower(name) = lower(?)",
        (ws_id, folder, name),
    )
    if existing:
        raise HTTPException(status_code=400, detail="Doc already exists")
    content = payload.content or ""
    size = len(content.encode("utf-8"))
    created_at = datetime.utcnow().isoformat()
    doc_id = execute(
        """
        INSERT INTO fusion_docs_ws (workspace_id, folder, name, content, size, created_at, updated_at)
        VALUES (?, ?, ?, ?, ?, ?, ?)
        RETURNING id
        """,
        (ws_id, folder, name, content, size, created_at, created_at),
    )
    _ensure_folder_exists(ws_id, folder)
    return {
        "id": doc_id,
        "folder": folder,
        "name": name,
        "content": content,
        "size": size,
        "created_at": created_at,
        "updated_at": created_at,
    }


@router.get("/docs/{doc_id}", response_model=FusionDoc)
def get_fusion_doc(doc_id: int, workspace_id: int | None = Query(default=None), current_user: dict[str, Any] = Depends(get_current_user)):
    ws_id = resolve_ws(current_user, workspace_id)
    row = fetch_one(
        """
        SELECT id, folder, name, content, size, created_at, updated_at
        FROM fusion_docs_ws
        WHERE id = ? AND workspace_id = ?
        """,
        (doc_id, ws_id),
    )
    if not row:
        raise HTTPException(status_code=404, detail="Doc not found")
    return {
        "id": row["id"],
        "folder": row["folder"],
        "name": row["name"],
        "content": row["content"],
        "size": row["size"],
        "created_at": row["created_at"],
        "updated_at": row["updated_at"],
    }


@router.put("/docs/{doc_id}", response_model=FusionDoc)
def update_fusion_doc(doc_id: int, payload: FusionDocUpdate, workspace_id: int | None = Query(default=None), current_user: dict[str, Any] = Depends(get_current_user)):
    ws_id = resolve_ws(current_user, workspace_id)
    row = fetch_one(
        """
        SELECT id, folder, name, content, size, created_at, updated_at
        FROM fusion_docs_ws
        WHERE id = ? AND workspace_id = ?
        """,
        (doc_id, ws_id),
    )
    if not row:
        raise HTTPException(status_code=404, detail="Doc not found")

    content = payload.content or ""
    size = len(content.encode("utf-8"))
    updated_at = datetime.utcnow().isoformat()
    execute(
        "UPDATE fusion_docs_ws SET content = ?, size = ?, updated_at = ? WHERE id = ? AND workspace_id = ?",
        (content, size, updated_at, doc_id, ws_id),
    )
    return {
        "id": doc_id,
        "folder": row["folder"],
        "name": row["name"],
        "content": content,
        "size": size,
        "created_at": row["created_at"],
        "updated_at": updated_at,
    }


@router.delete("/docs/{doc_id}")
def delete_fusion_doc(doc_id: int, workspace_id: int | None = Query(default=None), current_user: dict[str, Any] = Depends(get_current_user)):
    ws_id = resolve_ws(current_user, workspace_id)
    row = fetch_one("SELECT id FROM fusion_docs_ws WHERE id = ? AND workspace_id = ?", (doc_id, ws_id))
    if not row:
        raise HTTPException(status_code=404, detail="Doc not found")
    execute("DELETE FROM fusion_docs_ws WHERE id = ? AND workspace_id = ?", (doc_id, ws_id))
    return {"success": True}
