import os
import io
import logging
import pathlib

try:
    import yaml as _yaml
except ImportError:
    _yaml = None

from fastapi import APIRouter, Depends, HTTPException, UploadFile, File
import httpx
import pypdf
import docx2txt
import tiktoken

from .. import schemas
from ..db import _utc_now, execute, fetch_all, fetch_one, resolve_ws
from .auth import get_current_user
from .model_api import get_effective_model_api_config

router = APIRouter(prefix="/api/rag", tags=["RAG Knowledge Base"])
logger = logging.getLogger(__name__)

# Path to the embedding models config file.
# Supports two layouts:
#   Layout A: backend/app/routers/rag.py  -> go up 3 levels -> backend/rag_models.yaml
#   Layout B: package/backend/app/routers/rag.py -> go up 3 levels -> package/rag_models.yaml (fallback to 4)
_here = pathlib.Path(__file__).resolve().parent  # .../app/routers
_candidate_a = _here.parent.parent / "rag_models.yaml"        # .../backend/rag_models.yaml
_candidate_b = _here.parent.parent.parent / "rag_models.yaml" # one level up from backend
_RAG_MODELS_CONFIG = _candidate_a if _candidate_a.exists() else _candidate_b


@router.get("/debug-info")
def debug_info():
    """Debug endpoint to inspect runtime paths. No auth required for diagnosis."""
    import sys
    return {
        "__file__": str(pathlib.Path(__file__).resolve()),
        "rag_models_path": str(_RAG_MODELS_CONFIG),
        "rag_models_exists": _RAG_MODELS_CONFIG.exists(),
        "yaml_installed": _yaml is not None,
        "python": sys.version,
    }

@router.get("/embedding-models")
def list_embedding_models(current_user: dict = Depends(get_current_user)):
    """Return the list of available embedding models from rag_models.yaml."""
    if _yaml is None:
        return {"models": [], "error": "PyYAML not installed"}
    
    if not _RAG_MODELS_CONFIG.exists():
        return {"models": [], "error": f"Config file not found: {_RAG_MODELS_CONFIG}"}
    
    try:
        with open(_RAG_MODELS_CONFIG, "r", encoding="utf-8") as f:
            data = _yaml.safe_load(f)
        models = data.get("models", []) if data else []
        return {"models": models}
    except Exception as e:
        logger.error(f"Failed to load rag_models.yaml: {e}")
        return {"models": [], "error": str(e)}


@router.post("/test-embedding")
async def test_embedding(
    payload: dict,
    current_user: dict = Depends(get_current_user),
):
    """Test an embedding model connection. Reads api_url and api_key from rag_models.yaml."""
    model_id = payload.get("model_id", "")
    if not model_id:
        return {"success": False, "error": "model_id is required"}

    # Load config
    if _yaml is None or not _RAG_MODELS_CONFIG.exists():
        return {"success": False, "error": "rag_models.yaml not found"}

    try:
        with open(_RAG_MODELS_CONFIG, "r", encoding="utf-8") as f:
            data = _yaml.safe_load(f)
        models = data.get("models", []) if data else []
        default_api_url = data.get("default_api_url", "") if data else ""
        default_api_key = data.get("default_api_key", "") if data else ""
    except Exception as e:
        return {"success": False, "error": f"Failed to read config: {e}"}

    model_config = next((m for m in models if m.get("model_id") == model_id), None)
    if not model_config:
        return {"success": False, "error": f"Model '{model_id}' not found in rag_models.yaml"}

    api_url = (model_config.get("api_url") or default_api_url).rstrip("/")
    api_key = model_config.get("api_key") or default_api_key

    if not api_url:
        return {"success": False, "error": "api_url not configured for this model or globally"}

    try:
        async with httpx.AsyncClient(timeout=15.0) as client:
            resp = await client.post(
                f"{api_url}/embeddings",
                headers={"Authorization": f"Bearer {api_key}", "Content-Type": "application/json"},
                json={"input": "Hello, embedding test.", "model": model_id}
            )
        if resp.status_code == 200:
            result = resp.json()
            vector = result.get("data", [{}])[0].get("embedding", [])
            return {"success": True, "dimension": len(vector), "status_code": resp.status_code}
        else:
            return {"success": False, "error": f"API error {resp.status_code}: {resp.text[:200]}"}
    except Exception as e:
        return {"success": False, "error": str(e)}



@router.get("/knowledge-bases", response_model=schemas.RagKnowledgeBaseListResponse)
def list_knowledge_bases(
    workspace_id: int | None = None,
    current_user: dict = Depends(get_current_user),
):
    ws_id = resolve_ws(current_user, workspace_id)
    rows = fetch_all(
        "SELECT * FROM rag_knowledge_bases WHERE workspace_id = %s ORDER BY id DESC",
        (ws_id,)
    )
    kbs = []
    for row in rows:
        # Get doc count
        doc_count_row = fetch_one("SELECT COUNT(*) as count FROM rag_documents WHERE kb_id = %s", (row["id"],))
        kbs.append(schemas.RagKnowledgeBaseResponse(
            id=row["id"],
            workspace_id=row["workspace_id"],
            name=row["name"],
            description=row["description"],
            model=row["model"],
            parse_strategy=row["parse_strategy"],
            chunk_size=row["chunk_size"],
            chunk_overlap=row["chunk_overlap"],
            top_k=row["top_k"],
            similarity_threshold=row["similarity_threshold"],
            doc_count=doc_count_row["count"] if doc_count_row else 0,
            created_at=row["created_at"],
        ))
    return {"knowledge_bases": kbs}


@router.post("/knowledge-bases", response_model=schemas.RagKnowledgeBaseResponse)
def create_knowledge_base(
    payload: schemas.RagKnowledgeBaseCreate,
    workspace_id: int | None = None,
    current_user: dict = Depends(get_current_user),
):
    ws_id = resolve_ws(current_user, workspace_id)
    now = _utc_now()
    kb_id = execute(
        """
        INSERT INTO rag_knowledge_bases (
            workspace_id, name, description, model, parse_strategy,
            chunk_size, chunk_overlap, top_k, similarity_threshold, created_at
        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s) RETURNING id
        """,
        (ws_id, payload.name, payload.description, payload.model, payload.parse_strategy,
         payload.chunk_size, payload.chunk_overlap, payload.top_k, payload.similarity_threshold, now)
    )
    
    return schemas.RagKnowledgeBaseResponse(
        id=kb_id,
        workspace_id=ws_id,
        name=payload.name,
        description=payload.description or "",
        model=payload.model,
        parse_strategy=payload.parse_strategy,
        chunk_size=payload.chunk_size,
        chunk_overlap=payload.chunk_overlap,
        top_k=payload.top_k,
        similarity_threshold=payload.similarity_threshold,
        doc_count=0,
        created_at=now
    )


@router.put("/knowledge-bases/{kb_id}", response_model=schemas.RagKnowledgeBaseResponse)
def update_knowledge_base(
    kb_id: int,
    payload: schemas.RagKnowledgeBaseUpdate,
    workspace_id: int | None = None,
    current_user: dict = Depends(get_current_user),
):
    ws_id = resolve_ws(current_user, workspace_id)
    row = fetch_one("SELECT * FROM rag_knowledge_bases WHERE id = %s AND workspace_id = %s", (kb_id, ws_id))
    if not row:
        raise HTTPException(status_code=404, detail="Knowledge base not found")
        
    updates = []
    params = []
    
    model_changed = (payload.model is not None and payload.model != row["model"])
    
    for field in ["name", "description", "model", "parse_strategy", "chunk_size", "chunk_overlap", "top_k", "similarity_threshold"]:
        val = getattr(payload, field)
        if val is not None:
            updates.append(f"{field} = %s")
            params.append(val)
            
    if updates:
        params.extend([kb_id, ws_id])
        execute(f"UPDATE rag_knowledge_bases SET {', '.join(updates)} WHERE id = %s AND workspace_id = %s", tuple(params))
        
        # Invalidate existing documents if the embedding model was changed
        if model_changed:
            execute("DELETE FROM rag_document_chunks WHERE kb_id = %s AND workspace_id = %s", (kb_id, ws_id))
            execute("UPDATE rag_documents SET status = 'needs_processing' WHERE kb_id = %s AND workspace_id = %s", (kb_id, ws_id))
            
    updated_row = fetch_one("SELECT * FROM rag_knowledge_bases WHERE id = %s AND workspace_id = %s", (kb_id, ws_id))
    doc_count_row = fetch_one("SELECT COUNT(*) as count FROM rag_documents WHERE kb_id = %s", (kb_id,))
    
    return schemas.RagKnowledgeBaseResponse(
        id=updated_row["id"],
        workspace_id=updated_row["workspace_id"],
        name=updated_row["name"],
        description=updated_row["description"],
        model=updated_row["model"],
        parse_strategy=updated_row["parse_strategy"],
        chunk_size=updated_row["chunk_size"],
        chunk_overlap=updated_row["chunk_overlap"],
        top_k=updated_row["top_k"],
        similarity_threshold=updated_row["similarity_threshold"],
        doc_count=doc_count_row["count"] if doc_count_row else 0,
        created_at=updated_row["created_at"],
    )


@router.delete("/knowledge-bases/{kb_id}")
def delete_knowledge_base(
    kb_id: int,
    workspace_id: int | None = None,
    current_user: dict = Depends(get_current_user),
):
    ws_id = resolve_ws(current_user, workspace_id)
    execute("DELETE FROM rag_document_chunks WHERE kb_id = %s AND workspace_id = %s", (kb_id, ws_id))
    execute("DELETE FROM rag_chat_messages WHERE kb_id = %s AND workspace_id = %s", (kb_id, ws_id))
    execute("DELETE FROM rag_documents WHERE kb_id = %s AND workspace_id = %s", (kb_id, ws_id))
    execute("DELETE FROM rag_mcp_services WHERE kb_id = %s AND workspace_id = %s", (kb_id, ws_id))
    execute("DELETE FROM rag_knowledge_bases WHERE id = %s AND workspace_id = %s", (kb_id, ws_id))
    return {"status": "ok"}


@router.get("/knowledge-bases/{kb_id}/documents", response_model=schemas.RagDocumentListResponse)
def list_knowledge_base_documents(
    kb_id: int,
    workspace_id: int | None = None,
    current_user: dict = Depends(get_current_user),
):
    ws_id = resolve_ws(current_user, workspace_id)
    rows = fetch_all(
        "SELECT * FROM rag_documents WHERE kb_id = %s AND workspace_id = %s ORDER BY id DESC",
        (kb_id, ws_id)
    )
    docs = []
    for row in rows:
        docs.append(schemas.RagDocumentResponse(
            id=row["id"],
            workspace_id=row["workspace_id"],
            kb_id=row["kb_id"],
            name=row["name"],
            size=row["size"],
            chunks=row["chunks"],
            status=row["status"],
            created_at=row["created_at"],
        ))
    return {"documents": docs}


@router.delete("/documents/{doc_id}")
def delete_document(
    doc_id: int,
    workspace_id: int | None = None,
    current_user: dict = Depends(get_current_user),
):
    import os
    ws_id = resolve_ws(current_user, workspace_id)
    
    # Get the file path before deleting the record
    doc = fetch_one("SELECT file_path FROM rag_documents WHERE id = %s AND workspace_id = %s", (doc_id, ws_id))
    
    execute("DELETE FROM rag_document_chunks WHERE doc_id = %s AND workspace_id = %s", (doc_id, ws_id))
    execute("DELETE FROM rag_documents WHERE id = %s AND workspace_id = %s", (doc_id, ws_id))
    
    # Remove the physical file if it exists
    if doc and doc.get("file_path"):
        file_path = doc["file_path"]
        if os.path.exists(file_path):
            try:
                os.remove(file_path)
            except Exception as e:
                logger.error(f"Failed to delete document file {file_path}: {e}")
                
    return {"status": "ok"}



async def _process_and_embed_document(ws_id: int, kb_id: int, doc_id: int, filename: str, content_bytes: bytes, kb: dict):
    import os
    import io
    import json as _json
    
    ext = os.path.splitext(filename)[1].lower()
    text = ""

    # Parse document
    if ext == ".pdf" and pypdf:
        try:
            reader = pypdf.PdfReader(io.BytesIO(content_bytes))
            text = "\n".join([page.extract_text() for page in reader.pages if page.extract_text()])
        except Exception as e:
            logger.error(f"Failed to parse PDF: {e}")
    elif ext in [".docx", ".doc"] and docx2txt:
        try:
            text = docx2txt.process(io.BytesIO(content_bytes))
        except Exception as e:
            logger.error(f"Failed to parse DOCX: {e}")
    else:
        text = content_bytes.decode("utf-8", errors="ignore")

    # Simple sliding window chunker
    chunk_size = kb["chunk_size"]
    chunk_overlap = kb["chunk_overlap"]
    try:
        encoding = tiktoken.encoding_for_model(kb["model"])
    except Exception:
        encoding = tiktoken.get_encoding("cl100k_base")

    tokens = encoding.encode(text)
    token_chunks = []
    if len(tokens) > 0:
        step = max(1, chunk_size - chunk_overlap)
        for i in range(0, len(tokens), step):
            token_chunks.append(tokens[i: i + chunk_size])
            if i + chunk_size >= len(tokens):
                break



    # --- Resolve embedding API config (yaml first) ---
    embed_model = kb["model"]
    api_base_url = ""
    api_key = ""

    if _yaml is not None and _RAG_MODELS_CONFIG.exists():
        try:
            with open(_RAG_MODELS_CONFIG, "r", encoding="utf-8") as f:
                model_cfg_data = _yaml.safe_load(f)
            model_list = model_cfg_data.get("models", []) if model_cfg_data else []
            default_api_url = model_cfg_data.get("default_api_url", "") if model_cfg_data else ""
            default_api_key = model_cfg_data.get("default_api_key", "") if model_cfg_data else ""
            
            model_entry = next((m for m in model_list if m.get("model_id") == embed_model), None)
            if model_entry:
                api_base_url = (model_entry.get("api_url") or default_api_url).rstrip("/")
                api_key = model_entry.get("api_key") or default_api_key
        except Exception as e:
            logger.error(f"Failed to read rag_models.yaml: {e}")

    if not api_base_url or not api_key:
        raise HTTPException(
            status_code=400, 
            detail=f"Embedding model '{embed_model}' not found in configuration. Please update the Knowledge Base settings."
        )



    # --- Embed each chunk and insert ---
    embed_url = f"{api_base_url}/embeddings"
    headers = {"Authorization": f"Bearer {api_key}", "Content-Type": "application/json"}
    now = _utc_now()

    async with httpx.AsyncClient(timeout=60.0) as client:
        for i, chunk_tokens in enumerate(token_chunks):
            chunk_text = encoding.decode(chunk_tokens)
            vector_str = None

            if chunk_text.strip() and api_base_url:
                try:
                    resp = await client.post(
                        embed_url, headers=headers,
                        json={"input": chunk_text, "model": embed_model}
                    )
                    if resp.status_code == 200:
                        vector = resp.json().get("data", [{}])[0].get("embedding", [])
                        if vector:
                            vector_str = _json.dumps(vector)
                        else:
                            logger.error(f"[RAG] Chunk {i}: empty vector. Response: {resp.text[:200]}")
                    else:
                        logger.error(f"[RAG] Chunk {i}: HTTP {resp.status_code}. Body: {resp.text[:200]}")
                except Exception as e:
                    logger.error(f"[RAG] Chunk {i}: embed failed: {e}")

            execute(
                """
                INSERT INTO rag_document_chunks (workspace_id, kb_id, doc_id, chunk_index, content, tokens, embedding_vector, created_at)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                """,
                (ws_id, kb_id, doc_id, i, chunk_text, len(chunk_tokens), vector_str, now)
            )

    # Update document status to completed
    execute(
        "UPDATE rag_documents SET status = 'completed', chunks = %s WHERE id = %s AND workspace_id = %s",
        (len(token_chunks), doc_id, ws_id)
    )
    return len(token_chunks)


@router.post("/knowledge-bases/{kb_id}/documents", response_model=schemas.RagDocumentResponse)
async def upload_document(
    kb_id: int,
    file: UploadFile = File(...),
    workspace_id: int | None = None,
    current_user: dict = Depends(get_current_user),
):

    ws_id = resolve_ws(current_user, workspace_id)
    kb = fetch_one("SELECT * FROM rag_knowledge_bases WHERE id = %s AND workspace_id = %s", (kb_id, ws_id))
    if not kb:
        raise HTTPException(status_code=404, detail="Knowledge base not found")

    content_bytes = await file.read()
    filename = file.filename or "unknown"
    now = _utc_now()
    
    # Save original file to disk for reprocessing
    upload_dir = os.path.join("uploads", "rag", f"ws_{ws_id}", f"kb_{kb_id}")
    os.makedirs(upload_dir, exist_ok=True)
    import uuid
    safe_filename = f"{uuid.uuid4()}_{filename}"
    file_path = os.path.join(upload_dir, safe_filename)
    
    with open(file_path, "wb") as f_out:
        f_out.write(content_bytes)

    doc_id = execute(
        """
        INSERT INTO rag_documents (workspace_id, kb_id, name, size, chunks, status, file_path, created_at)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s) RETURNING id
        """,
        (ws_id, kb_id, filename, f"{len(content_bytes)} B", 0, "processing", file_path, now)
    )


    # Process chunks and embed
    num_chunks = await _process_and_embed_document(ws_id, kb_id, doc_id, filename, content_bytes, kb)

    return schemas.RagDocumentResponse(
        id=doc_id,
        workspace_id=ws_id,
        kb_id=kb_id,
        name=filename,
        size=f"{len(content_bytes)} B",
        chunks=num_chunks,
        status="completed",
        created_at=now
    )

@router.post("/documents/{doc_id}/reprocess", response_model=schemas.RagDocumentResponse)
async def reprocess_document(
    doc_id: int,
    workspace_id: int | None = None,
    current_user: dict = Depends(get_current_user),
):
    ws_id = resolve_ws(current_user, workspace_id)
    doc = fetch_one("SELECT * FROM rag_documents WHERE id = %s AND workspace_id = %s", (doc_id, ws_id))
    if not doc:
        raise HTTPException(status_code=404, detail="Document not found")
        
    kb = fetch_one("SELECT * FROM rag_knowledge_bases WHERE id = %s AND workspace_id = %s", (doc["kb_id"], ws_id))
    if not kb:
        raise HTTPException(status_code=404, detail="Knowledge base not found")

    file_path = doc.get("file_path", "")
    if not file_path or not os.path.exists(file_path):
        raise HTTPException(status_code=400, detail="Original document file is missing from server storage. Please re-upload.")


    
    with open(file_path, "rb") as f_in:
        content_bytes = f_in.read()

    # Clear old chunks and reset status
    execute("DELETE FROM rag_document_chunks WHERE doc_id = %s AND workspace_id = %s", (doc_id, ws_id))
    execute("UPDATE rag_documents SET status = 'processing', chunks = 0 WHERE id = %s AND workspace_id = %s", (doc_id, ws_id))
    
    # Process chunks and embed
    num_chunks = await _process_and_embed_document(ws_id, kb["id"], doc_id, doc["name"], content_bytes, kb)

    updated_doc = fetch_one("SELECT * FROM rag_documents WHERE id = %s", (doc_id,))
    
    return schemas.RagDocumentResponse(
        id=updated_doc["id"],
        workspace_id=updated_doc["workspace_id"],
        kb_id=updated_doc["kb_id"],
        name=updated_doc["name"],
        size=updated_doc["size"],
        chunks=updated_doc["chunks"],
        status=updated_doc["status"],
        created_at=updated_doc["created_at"]
    )



@router.post("/knowledge-bases/{kb_id}/chat", response_model=schemas.RagChatResponse)
async def chat_with_knowledge_base(
    kb_id: int,
    payload: schemas.RagChatRequest,
    workspace_id: int | None = None,
    current_user: dict = Depends(get_current_user),
):
    import numpy as np
    import json
    
    ws_id = resolve_ws(current_user, workspace_id)
    kb = fetch_one("SELECT * FROM rag_knowledge_bases WHERE id = %s AND workspace_id = %s", (kb_id, ws_id))
    if not kb:
        raise HTTPException(status_code=404, detail="Knowledge base not found")

    user_message = payload.message
    now = _utc_now()

    # Save user message
    execute(
        "INSERT INTO rag_chat_messages (workspace_id, kb_id, role, content, created_at) VALUES (%s, %s, %s, %s, %s)",
        (ws_id, kb_id, "user", user_message, now)
    )

    # Fetch API Config
    model_config = get_effective_model_api_config(int(current_user.get("user_id") or 0))
    api_base_url = str(model_config.get("base_url") or "").rstrip('/')
    api_key = str(model_config.get("api_key") or "")
    chat_model = str(model_config.get("model_name") or "")
    if not api_base_url or not api_key or not chat_model:
        raise HTTPException(status_code=400, detail="MODEL_API_CONFIG_ERROR: 模型API未配置或配置有误")

    # 1. Embed query (using the KB model which shouldn't override the base LLM model for embedding if it's explicitly set to an embedding model like text-embedding-3-small)
    url = f"{api_base_url}/embeddings"
    headers = {
        "Authorization": f"Bearer {api_key}",
        "Content-Type": "application/json",
    }
    query_vector = None
    
    async with httpx.AsyncClient(timeout=60.0) as client:
        try:
            resp = await client.post(url, headers=headers, json={"input": user_message, "model": kb["model"]})
            if resp.status_code == 200:
                data = resp.json()
                query_vector = data.get("data", [{}])[0].get("embedding", [])
        except Exception as e:
            logger.error(f"Failed to embed chat query: {e}")
            raise HTTPException(status_code=500, detail="Failed to embed chat query")

    if not query_vector:
        raise HTTPException(status_code=500, detail="Empty embedding returned from model")

    # 2. Retrieve top-k chunks
    chunks_records = fetch_all("SELECT content, embedding_vector FROM rag_document_chunks WHERE kb_id = %s AND workspace_id = %s", (kb_id, ws_id))
    
    scored_chunks = []
    q_vec = np.array(query_vector)
    
    for row in chunks_records:
        vec_str = row.get("embedding_vector")
        if not vec_str:
            continue
        try:
            c_vec = np.array(json.loads(vec_str))
            # Cosine similarity assuming normalized vectors
            score = np.dot(q_vec, c_vec) / (np.linalg.norm(q_vec) * np.linalg.norm(c_vec))
            if score >= kb["similarity_threshold"]:
                scored_chunks.append((score, row["content"]))
        except Exception:
            continue

    # Sort descending
    scored_chunks.sort(key=lambda x: x[0], reverse=True)
    top_chunks = [c[1] for c in scored_chunks[:kb["top_k"]]]

    # 3. Build AI prompt
    context_text = "\n\n".join(top_chunks) if top_chunks else "无可用参考资料。"
    system_prompt = (
        f"你是一个有用的智能助手。请严格基于以下【参考资料】回答用户的问题。\n"
        f"如果参考资料中没有相关信息，请明确回答“根据已知参考资料无法回答该问题”。\n\n"
        f"【参考资料】\n{context_text}"
    )

    chat_url = f"{api_base_url}/chat/completions"
    chat_body = {
        "model": chat_model,
        "messages": [
            {"role": "system", "content": system_prompt},
            {"role": "user", "content": user_message}
        ],
        "temperature": 0.3
    }
    
    assistant_reply = ""
    async with httpx.AsyncClient(timeout=60.0) as client:
        try:
            resp = await client.post(chat_url, headers=headers, json=chat_body)
            if resp.status_code == 200:
                resp_data = resp.json()
                assistant_reply = resp_data.get("choices", [{}])[0].get("message", {}).get("content", "")
            else:
                logger.error(f"Chat completion failed: {resp.text}")
                assistant_reply = "抱歉，模型生成回答失败。"
        except Exception as e:
            logger.error(f"Chat completion error: {e}")
            assistant_reply = "抱歉，服务内部错误导致无法生成回答。"

    # Save assistant message
    execute(
        "INSERT INTO rag_chat_messages (workspace_id, kb_id, role, content, created_at) VALUES (%s, %s, %s, %s, %s)",
        (ws_id, kb_id, "assistant", assistant_reply, _utc_now())
    )

    return schemas.RagChatResponse(
        assistant_message=assistant_reply,
        retrieved_chunks=top_chunks
    )


# =========================================================
# MCP Service Publishing Endpoints
# =========================================================

@router.get("/knowledge-bases/{kb_id}/mcp", response_model=schemas.RagMcpServiceStatusResponse)
def get_mcp_status(
    kb_id: int,
    workspace_id: int | None = None,
    current_user: dict = Depends(get_current_user),
):
    """Get the MCP publish status for a Knowledge Base."""
    ws_id = resolve_ws(current_user, workspace_id)
    row = fetch_one(
        "SELECT * FROM rag_mcp_services WHERE kb_id = %s AND workspace_id = %s AND is_active = TRUE ORDER BY id DESC LIMIT 1",
        (kb_id, ws_id)
    )
    if not row:
        return schemas.RagMcpServiceStatusResponse(published=False)
    return schemas.RagMcpServiceStatusResponse(
        published=True,
        service=schemas.RagMcpServiceResponse(
            id=row["id"],
            workspace_id=row["workspace_id"],
            kb_id=row["kb_id"],
            name=row["name"],
            description=row["description"],
            token=row["token"],
            is_active=bool(row["is_active"]),
            created_at=row["created_at"],
        )
    )


@router.post("/knowledge-bases/{kb_id}/mcp", response_model=schemas.RagMcpServiceResponse)
def publish_mcp_service(
    kb_id: int,
    payload: schemas.RagMcpServiceCreate,
    workspace_id: int | None = None,
    current_user: dict = Depends(get_current_user),
):
    """Publish a Knowledge Base as an MCP service. Generates a unique token."""
    import secrets
    ws_id = resolve_ws(current_user, workspace_id)

    kb = fetch_one("SELECT * FROM rag_knowledge_bases WHERE id = %s AND workspace_id = %s", (kb_id, ws_id))
    if not kb:
        raise HTTPException(status_code=404, detail="Knowledge base not found")

    # Deactivate any existing MCP service for this KB
    execute(
        "DELETE FROM rag_mcp_services WHERE kb_id = %s AND workspace_id = %s",
        (kb_id, ws_id)
    )

    token = secrets.token_urlsafe(32)
    now = _utc_now()
    svc_id = execute(
        """
        INSERT INTO rag_mcp_services (workspace_id, kb_id, name, description, token, is_active, created_at)
        VALUES (%s, %s, %s, %s, %s, TRUE, %s) RETURNING id
        """,
        (ws_id, kb_id, payload.name, payload.description or "", token, now)
    )

    return schemas.RagMcpServiceResponse(
        id=svc_id,
        workspace_id=ws_id,
        kb_id=kb_id,
        name=payload.name,
        description=payload.description or "",
        token=token,
        is_active=True,
        created_at=now,
    )


@router.delete("/knowledge-bases/{kb_id}/mcp")
def unpublish_mcp_service(
    kb_id: int,
    workspace_id: int | None = None,
    current_user: dict = Depends(get_current_user),
):
    """Deactivate the MCP service for a Knowledge Base."""
    ws_id = resolve_ws(current_user, workspace_id)
    execute(
        "DELETE FROM rag_mcp_services WHERE kb_id = %s AND workspace_id = %s",
        (kb_id, ws_id)
    )
    return {"status": "ok"}


# =========================================================
# Public MCP JSON-RPC Endpoints (no auth — token IS the credential)
# =========================================================

@router.get("/mcp/{token}")
def mcp_manifest(token: str):
    """Return the MCP server manifest (capabilities). No auth required."""
    svc = fetch_one("SELECT * FROM rag_mcp_services WHERE token = %s AND is_active = TRUE", (token,))
    if not svc:
        raise HTTPException(status_code=404, detail="MCP service not found or inactive")

    return {
        "protocol": "mcp",
        "version": "2025-03-26",
        "name": svc["name"],
        "description": svc["description"],
        "capabilities": {
            "tools": {}
        },
        "tools": [
            {
                "name": "search_knowledge_base",
                "description": f"Search the '{svc['name']}' knowledge base using semantic similarity and return relevant text chunks.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "query": {
                            "type": "string",
                            "description": "The search query or question to look up in the knowledge base."
                        },
                        "top_k": {
                            "type": "integer",
                            "description": "Maximum number of chunks to return (default: 5).",
                            "default": 5
                        }
                    },
                    "required": ["query"]
                }
            }
        ]
    }


@router.post("/mcp/{token}")
async def mcp_rpc(token: str, request: dict):
    """Handle MCP JSON-RPC calls (tools/list, tools/call). No auth required."""
    import numpy as np
    import json as _json

    svc = fetch_one("SELECT * FROM rag_mcp_services WHERE token = %s AND is_active = TRUE", (token,))
    if not svc:
        raise HTTPException(status_code=404, detail="MCP service not found or inactive")

    method = request.get("method", "")
    params = request.get("params", {})

    # --- tools/list ---
    if method == "tools/list":
        return {
            "tools": [
                {
                    "name": "search_knowledge_base",
                    "description": f"Search '{svc['name']}' knowledge base.",
                    "inputSchema": {
                        "type": "object",
                        "properties": {
                            "query": {"type": "string"},
                            "top_k": {"type": "integer", "default": 5}
                        },
                        "required": ["query"]
                    }
                }
            ]
        }

    # --- tools/call ---
    if method == "tools/call":
        tool_name = params.get("name", "")
        tool_input = params.get("arguments", {})

        if tool_name != "search_knowledge_base":
            return {"error": {"code": -32601, "message": f"Unknown tool: {tool_name}"}}

        query = tool_input.get("query", "")
        top_k = int(tool_input.get("top_k", 5))
        kb_id = svc["kb_id"]
        ws_id = svc["workspace_id"]

        if not query:
            return {"error": {"code": -32602, "message": "query is required"}}

        # Fetch API config
        api_base_url = ""
        api_key = ""
        
        kb = fetch_one("SELECT * FROM rag_knowledge_bases WHERE id = %s AND workspace_id = %s", (kb_id, ws_id))
        if not kb:
            return {"error": {"code": -32602, "message": "Knowledge base not found"}}
            
        embed_model = kb["model"]

        if _yaml is not None and _RAG_MODELS_CONFIG.exists():
            try:
                with open(_RAG_MODELS_CONFIG, "r", encoding="utf-8") as f:
                    model_cfg_data = _yaml.safe_load(f)
                model_list = model_cfg_data.get("models", []) if model_cfg_data else []
                default_api_url = model_cfg_data.get("default_api_url", "") if model_cfg_data else ""
                default_api_key = model_cfg_data.get("default_api_key", "") if model_cfg_data else ""
                
                model_entry = next((m for m in model_list if m.get("model_id") == embed_model), None)
                if model_entry:
                    api_base_url = (model_entry.get("api_url") or default_api_url).rstrip("/")
                    api_key = model_entry.get("api_key") or default_api_key
            except Exception as e:
                logger.error(f"MCP failed to read rag_models.yaml: {e}")

        # Fallback to DB config if yaml didn't provide it
        if not api_base_url or not api_key:
            workspace_row = fetch_one("SELECT user_id FROM workspaces WHERE id = %s", (ws_id,))
            model_config = get_effective_model_api_config(int((workspace_row or {}).get("user_id") or 0))

            if (not model_config.get("base_url") and not api_base_url) or (not model_config.get("api_key") and not api_key):
                return {"error": {"code": -32603, "message": "Service not configured"}}

            if model_config:
                if not api_base_url:
                    api_base_url = (model_config.get("base_url") or "").rstrip("/")
                if not api_key:
                    api_key = model_config.get("api_key") or ""

        # Embed the query
        query_vector = None
        async with httpx.AsyncClient(timeout=30.0) as client:
            try:
                resp = await client.post(
                    f"{api_base_url}/embeddings",
                    headers={"Authorization": f"Bearer {api_key}", "Content-Type": "application/json"},
                    json={"input": query, "model": embed_model}
                )
                if resp.status_code == 200:
                    query_vector = resp.json().get("data", [{}])[0].get("embedding", [])
            except Exception as e:
                logger.error(f"MCP embed error: {e}")

        if not query_vector:
            return {
                "content": [{"type": "text", "text": "⚠️ 无法生成查询向量，请检查 Embedding 模型配置。"}],
                "isError": True
            }

        # Retrieve top-k chunks
        chunks = fetch_all(
            "SELECT content, embedding_vector FROM rag_document_chunks WHERE kb_id = %s AND workspace_id = %s",
            (kb_id, ws_id)
        )
        q_vec = np.array(query_vector)
        scored = []
        for row in chunks:
            vec_str = row.get("embedding_vector")
            if not vec_str:
                continue
            try:
                c_vec = np.array(_json.loads(vec_str))
                norm = np.linalg.norm(q_vec) * np.linalg.norm(c_vec)
                score = float(np.dot(q_vec, c_vec) / norm) if norm > 0 else 0.0
                scored.append((score, row["content"]))
            except Exception:
                continue

        scored.sort(key=lambda x: x[0], reverse=True)
        top_chunks = [c for _, c in scored[:top_k]]

        result_text = "\n\n---\n\n".join(top_chunks) if top_chunks else "未找到相关内容。"
        return {
            "content": [{"type": "text", "text": result_text}],
            "isError": False
        }

    # Unknown method
    return {"error": {"code": -32601, "message": f"Method not found: {method}"}}
