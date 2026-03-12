from __future__ import annotations

from datetime import datetime
import logging
import re
import time
from typing import Any

import psycopg2
from psycopg2.extras import RealDictCursor

from .config import (
    ONTOLOGY_DB_CONNECT_TIMEOUT,
    ONTOLOGY_DB_HOST,
    ONTOLOGY_DB_NAME,
    ONTOLOGY_DB_PASSWORD,
    ONTOLOGY_DB_PORT,
    ONTOLOGY_DB_STARTUP_MAX_RETRIES,
    ONTOLOGY_DB_STARTUP_RETRY_INTERVAL,
    ONTOLOGY_DB_SSLMODE,
    ONTOLOGY_DB_URL,
    ONTOLOGY_DB_USER,
)

DEFAULT_WORKSPACE_NAME = "默认工作空间"
INSERT_OR_IGNORE_RE = re.compile(r"\bINSERT\s+OR\s+IGNORE\s+INTO\b", re.IGNORECASE)
logger = logging.getLogger(__name__)


def _utc_now() -> str:
    return datetime.utcnow().isoformat()


def get_connection():
    if ONTOLOGY_DB_URL:
        return psycopg2.connect(
            ONTOLOGY_DB_URL,
            connect_timeout=ONTOLOGY_DB_CONNECT_TIMEOUT,
            cursor_factory=RealDictCursor,
        )
    conn_kwargs: dict[str, Any] = {
        "host": ONTOLOGY_DB_HOST,
        "port": ONTOLOGY_DB_PORT,
        "dbname": ONTOLOGY_DB_NAME,
        "user": ONTOLOGY_DB_USER,
        "sslmode": ONTOLOGY_DB_SSLMODE,
        "connect_timeout": ONTOLOGY_DB_CONNECT_TIMEOUT,
        "cursor_factory": RealDictCursor,
    }
    if ONTOLOGY_DB_PASSWORD:
        conn_kwargs["password"] = ONTOLOGY_DB_PASSWORD
    return psycopg2.connect(
        **conn_kwargs,
    )


def _adapt_query(query: str) -> str:
    sql = query.strip()
    if INSERT_OR_IGNORE_RE.search(sql):
        sql = INSERT_OR_IGNORE_RE.sub("INSERT INTO", sql)
        if "ON CONFLICT" not in sql.upper():
            sql = f"{sql.rstrip(';')} ON CONFLICT DO NOTHING"
    return sql.replace("?", "%s")


def _create_tables(cur) -> None:
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS workspaces (
            id BIGSERIAL PRIMARY KEY,
            name TEXT NOT NULL,
            user_id BIGINT NOT NULL DEFAULT 0,
            is_active SMALLINT NOT NULL DEFAULT 0,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        )
        """  
    )
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS ontology_models (
            id BIGSERIAL PRIMARY KEY,
            workspace_id BIGINT NOT NULL,
            name TEXT,
            data TEXT NOT NULL,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        )
        """
    )
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS ontology_versions (
            id BIGSERIAL PRIMARY KEY,
            workspace_id BIGINT NOT NULL,
            name TEXT NOT NULL,
            data TEXT NOT NULL,
            is_published SMALLINT NOT NULL DEFAULT 0,
            published_at TEXT,
            created_at TEXT NOT NULL
        )
        """
    )
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS ontology_docs (
            workspace_id BIGINT PRIMARY KEY,
            content TEXT NOT NULL,
            updated_at TEXT NOT NULL
        )
        """
    )
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS files (
            id BIGSERIAL PRIMARY KEY,
            workspace_id BIGINT NOT NULL,
            name TEXT NOT NULL,
            size BIGINT NOT NULL,
            path TEXT,
            content TEXT NOT NULL DEFAULT '',
            created_at TEXT NOT NULL
        )
        """
    )
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS db_connections (
            id BIGSERIAL PRIMARY KEY,
            workspace_id BIGINT NOT NULL,
            db_type TEXT NOT NULL,
            host TEXT NOT NULL,
            port INTEGER NOT NULL,
            username TEXT NOT NULL,
            password TEXT NOT NULL,
            database_name TEXT NOT NULL,
            created_at TEXT NOT NULL
        )
        """
    )
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS fusion_results (
            id BIGSERIAL PRIMARY KEY,
            workspace_id BIGINT NOT NULL,
            summary TEXT NOT NULL,
            markdown TEXT NOT NULL,
            created_at TEXT NOT NULL
        )
        """
    )
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS fusion_state_ws (
            workspace_id BIGINT PRIMARY KEY,
            structured_entities TEXT NOT NULL,
            structured_relations TEXT NOT NULL,
            unstructured_entities TEXT NOT NULL,
            unstructured_relations TEXT NOT NULL,
            fusion_entities TEXT NOT NULL,
            fusion_relations TEXT NOT NULL,
            summary TEXT NOT NULL,
            markdown TEXT NOT NULL,
            updated_at TEXT NOT NULL
        )
        """
    )
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS fusion_docs_ws (
            id BIGSERIAL PRIMARY KEY,
            workspace_id BIGINT NOT NULL,
            folder TEXT NOT NULL,
            name TEXT NOT NULL,
            content TEXT NOT NULL,
            size BIGINT NOT NULL,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            UNIQUE(workspace_id, folder, name)
        )
        """
    )
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS fusion_folders_ws (
            id BIGSERIAL PRIMARY KEY,
            workspace_id BIGINT NOT NULL,
            name TEXT NOT NULL,
            created_at TEXT NOT NULL,
            UNIQUE(workspace_id, name)
        )
        """
    )
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS competency_questions (
            id BIGSERIAL PRIMARY KEY,
            workspace_id BIGINT NOT NULL,
            question TEXT NOT NULL,
            solution_clue TEXT NOT NULL DEFAULT '',
            is_compliant SMALLINT,
            compliance_reason TEXT NOT NULL DEFAULT '',
            compliance_checked_at TEXT NOT NULL DEFAULT '',
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        )
        """
    )
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS competency_chat_messages (
            id BIGSERIAL PRIMARY KEY,
            workspace_id BIGINT NOT NULL,
            role TEXT NOT NULL,
            content TEXT NOT NULL,
            created_at TEXT NOT NULL
        )
        """
    )
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS planning_state (
            workspace_id BIGINT PRIMARY KEY,
            selected_tables TEXT NOT NULL,
            selected_file_ids TEXT NOT NULL,
            concept_nodes TEXT NOT NULL,
            concept_graph TEXT NOT NULL DEFAULT '{}',
            updated_at TEXT NOT NULL
        )
        """
    )
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS planning_chat_messages (
            id BIGSERIAL PRIMARY KEY,
            workspace_id BIGINT NOT NULL,
            role TEXT NOT NULL,
            content TEXT NOT NULL,
            created_at TEXT NOT NULL
        )
        """
    )
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS history_sql_config_ws (
            workspace_id BIGINT PRIMARY KEY,
            connection_id BIGINT NOT NULL,
            table_name TEXT NOT NULL,
            sql_column TEXT NOT NULL,
            updated_at TEXT NOT NULL
        )
        """
    )
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS ontology_execution_logs (
            id BIGSERIAL PRIMARY KEY,
            workspace_id BIGINT NOT NULL,
            connection_id BIGINT NOT NULL,
            payload TEXT NOT NULL,
            created_at TEXT NOT NULL
        )
        """
    )
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS ontology_deployments (
            id BIGSERIAL PRIMARY KEY,
            workspace_id BIGINT NOT NULL,
            version_id BIGINT NOT NULL,
            version_name TEXT NOT NULL,
            node_count BIGINT NOT NULL DEFAULT 0,
            edge_count BIGINT NOT NULL DEFAULT 0,
            deployed_at TEXT NOT NULL
        )
        """
    )
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS model_api_config (
            id SMALLINT PRIMARY KEY,
            base_url TEXT NOT NULL,
            api_key TEXT NOT NULL,
            model_name TEXT NOT NULL,
            updated_at TEXT NOT NULL
        )
        """
    )
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS user_model_config (
            user_id BIGINT PRIMARY KEY,
            base_url TEXT NOT NULL,
            api_key TEXT NOT NULL,
            model_name TEXT NOT NULL,
            updated_at TEXT NOT NULL
        )
        """
    )
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS users (
            id BIGSERIAL PRIMARY KEY,
            username TEXT NOT NULL,
            password_hash TEXT NOT NULL,
            workspace_id BIGINT NOT NULL,
            created_at TEXT NOT NULL
        )
        """
    )
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS rag_knowledge_bases (
            id BIGSERIAL PRIMARY KEY,
            workspace_id BIGINT NOT NULL,
            name TEXT NOT NULL,
            description TEXT NOT NULL DEFAULT '',
            model TEXT NOT NULL DEFAULT 'text-embedding-3-small',
            parse_strategy TEXT NOT NULL DEFAULT 'auto',
            chunk_size INTEGER NOT NULL DEFAULT 500,
            chunk_overlap INTEGER NOT NULL DEFAULT 50,
            top_k INTEGER NOT NULL DEFAULT 5,
            similarity_threshold FLOAT NOT NULL DEFAULT 0.75,
            created_at TEXT NOT NULL
        )
        """
    )
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS rag_documents (
            id BIGSERIAL PRIMARY KEY,
            workspace_id BIGINT NOT NULL,
            kb_id BIGINT NOT NULL,
            name TEXT NOT NULL,
            size TEXT NOT NULL,
            chunks INTEGER NOT NULL DEFAULT 0,
            status TEXT NOT NULL DEFAULT 'processing',
            created_at TEXT NOT NULL
        )
        """
    )
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS rag_chat_messages (
            id BIGSERIAL PRIMARY KEY,
            workspace_id BIGINT NOT NULL,
            kb_id BIGINT NOT NULL,
            role TEXT NOT NULL,
            content TEXT NOT NULL,
            created_at TEXT NOT NULL
        )
        """
    )

    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS rag_document_chunks (
            id BIGSERIAL PRIMARY KEY,
            workspace_id BIGINT NOT NULL,
            kb_id BIGINT NOT NULL,
            doc_id BIGINT NOT NULL,
            chunk_index INTEGER NOT NULL,
            content TEXT NOT NULL,
            tokens INTEGER NOT NULL DEFAULT 0,
            embedding_vector TEXT,
            created_at TEXT NOT NULL
        )
        """
    )

    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS rag_mcp_services (
            id BIGSERIAL PRIMARY KEY,
            workspace_id BIGINT NOT NULL,
            kb_id BIGINT NOT NULL,
            name TEXT NOT NULL,
            description TEXT NOT NULL DEFAULT '',
            token TEXT NOT NULL UNIQUE,
            is_active BOOLEAN NOT NULL DEFAULT TRUE,
            created_at TEXT NOT NULL
        )
        """
    )

    cur.execute("CREATE INDEX IF NOT EXISTS idx_workspaces_active ON workspaces(is_active)")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_ontology_models_ws ON ontology_models(workspace_id)")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_ontology_versions_ws ON ontology_versions(workspace_id)")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_files_ws ON files(workspace_id)")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_db_connections_ws ON db_connections(workspace_id)")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_fusion_results_ws ON fusion_results(workspace_id)")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_fusion_docs_ws ON fusion_docs_ws(workspace_id)")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_fusion_folders_ws ON fusion_folders_ws(workspace_id)")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_comp_questions_ws ON competency_questions(workspace_id)")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_comp_chat_ws ON competency_chat_messages(workspace_id)")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_planning_chat_ws ON planning_chat_messages(workspace_id)")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_history_sql_config_ws_conn ON history_sql_config_ws(connection_id)")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_ontology_exec_logs_ws ON ontology_execution_logs(workspace_id)")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_ontology_deployments_ws ON ontology_deployments(workspace_id)")
    cur.execute("CREATE UNIQUE INDEX IF NOT EXISTS idx_users_username_ci ON users (LOWER(username))")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_rag_kb_ws ON rag_knowledge_bases(workspace_id)")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_rag_docs_kb ON rag_documents(kb_id)")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_rag_chat_kb ON rag_chat_messages(kb_id)")


def _migrate_schema(cur) -> None:
    cur.execute("ALTER TABLE files ADD COLUMN IF NOT EXISTS content TEXT NOT NULL DEFAULT ''")
    cur.execute("ALTER TABLE files ADD COLUMN IF NOT EXISTS path TEXT")
    cur.execute("ALTER TABLE ontology_models ADD COLUMN IF NOT EXISTS workspace_id BIGINT NOT NULL DEFAULT 1")
    cur.execute("ALTER TABLE db_connections ADD COLUMN IF NOT EXISTS workspace_id BIGINT NOT NULL DEFAULT 1")
    cur.execute("ALTER TABLE fusion_results ADD COLUMN IF NOT EXISTS workspace_id BIGINT NOT NULL DEFAULT 1")
    cur.execute("ALTER TABLE planning_state ADD COLUMN IF NOT EXISTS concept_graph TEXT NOT NULL DEFAULT '{}'")
    cur.execute("ALTER TABLE competency_questions ADD COLUMN IF NOT EXISTS solution_clue TEXT NOT NULL DEFAULT ''")
    cur.execute("ALTER TABLE competency_questions ADD COLUMN IF NOT EXISTS is_compliant SMALLINT")
    cur.execute("ALTER TABLE competency_questions ADD COLUMN IF NOT EXISTS compliance_reason TEXT NOT NULL DEFAULT ''")
    cur.execute("ALTER TABLE competency_questions ADD COLUMN IF NOT EXISTS compliance_checked_at TEXT NOT NULL DEFAULT ''")
    cur.execute("ALTER TABLE workspaces ADD COLUMN IF NOT EXISTS user_id BIGINT NOT NULL DEFAULT 0")
    cur.execute("DROP INDEX IF EXISTS idx_workspaces_name_ci")
    cur.execute("ALTER TABLE workspaces DROP CONSTRAINT IF EXISTS workspaces_name_key")
    cur.execute("CREATE UNIQUE INDEX IF NOT EXISTS idx_workspaces_user_name_ci ON workspaces (user_id, LOWER(name))")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_workspaces_user_id ON workspaces(user_id)")
    cur.execute("ALTER TABLE rag_documents ADD COLUMN IF NOT EXISTS file_path TEXT NOT NULL DEFAULT ''")
    cur.execute(
        """
        INSERT INTO user_model_config (user_id, base_url, api_key, model_name, updated_at)
        SELECT 0, base_url, api_key, model_name, updated_at
        FROM model_api_config
        WHERE NOT EXISTS (SELECT 1 FROM user_model_config WHERE user_id = 0)
        ORDER BY updated_at DESC
        LIMIT 1
        """
    )


def _ensure_default_workspace(cur) -> int:
    # Only manage legacy (user_id=0) workspaces for backward compatibility
    cur.execute("SELECT id, is_active FROM workspaces WHERE user_id = 0 ORDER BY id")
    rows = cur.fetchall()
    now = _utc_now()
    if not rows:
        cur.execute(
            "INSERT INTO workspaces (name, user_id, is_active, created_at, updated_at) VALUES (%s, 0, 1, %s, %s) RETURNING id",
            (DEFAULT_WORKSPACE_NAME, now, now),
        )
        row = cur.fetchone()
        return int(row["id"])

    active_rows = [row for row in rows if int(row["is_active"] or 0) == 1]
    if len(active_rows) == 0:
        first_id = int(rows[0]["id"])
        cur.execute("UPDATE workspaces SET is_active = 0 WHERE user_id = 0")
        cur.execute("UPDATE workspaces SET is_active = 1, updated_at = %s WHERE id = %s", (now, first_id))
        return first_id
    if len(active_rows) > 1:
        keep_id = int(active_rows[0]["id"])
        cur.execute("UPDATE workspaces SET is_active = 0 WHERE user_id = 0")
        cur.execute("UPDATE workspaces SET is_active = 1, updated_at = %s WHERE id = %s", (now, keep_id))
        return keep_id
    return int(active_rows[0]["id"])


def _ensure_workspace_core_rows(cur, workspace_id: int) -> None:
    cur.execute(
        """
        INSERT INTO ontology_docs (workspace_id, content, updated_at)
        VALUES (%s, '', %s)
        ON CONFLICT (workspace_id) DO NOTHING
        """,
        (workspace_id, _utc_now()),
    )


def init_db() -> None:
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            _create_tables(cur)
            _migrate_schema(cur)
            _ensure_default_workspace(cur)
            cur.execute("SELECT id FROM workspaces ORDER BY id")
            workspace_rows = cur.fetchall()
            for row in workspace_rows:
                _ensure_workspace_core_rows(cur, int(row["id"]))
        conn.commit()
    finally:
        conn.close()


def init_db_with_retry() -> None:
    max_retries = ONTOLOGY_DB_STARTUP_MAX_RETRIES
    retry_interval = ONTOLOGY_DB_STARTUP_RETRY_INTERVAL
    attempt = 0
    while True:
        try:
            init_db()
            if attempt > 0:
                logger.info("Database init succeeded after %s retries.", attempt)
            return
        except psycopg2.OperationalError as exc:
            attempt += 1
            if attempt > max_retries:
                logger.error("Database init failed after %s retries: %s", max_retries, exc)
                raise
            logger.warning(
                "Database not ready (attempt %s/%s), retry in %.1fs: %s",
                attempt,
                max_retries,
                retry_interval,
                exc,
            )
            time.sleep(retry_interval)


def get_active_workspace_id() -> int:
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            _create_tables(cur)
            ws_id = _ensure_default_workspace(cur)
        conn.commit()
        return ws_id
    finally:
        conn.close()


def resolve_workspace_id(workspace_id: int | None = None) -> int:
    if workspace_id and int(workspace_id) > 0:
        return int(workspace_id)
    return get_active_workspace_id()


def resolve_ws(current_user: dict[str, Any], workspace_id: int | None = None) -> int:
    """Resolve workspace_id for the current user.

    Priority:
    1. Explicit ``workspace_id`` query-parameter (if provided and > 0).
    2. The user's *active* workspace from the DB (``is_active = 1``).
    3. The static ``workspace_id`` stored in the JWT (registration default).
    4. Legacy global fallback via ``get_active_workspace_id()``.
    """
    if workspace_id and int(workspace_id) > 0:
        return int(workspace_id)

    # Look up the user's active workspace from the DB
    user_id = int(current_user.get("user_id") or 0)
    if user_id > 0:
        row = fetch_one(
            "SELECT id FROM workspaces WHERE user_id = ? AND is_active = 1 ORDER BY id LIMIT 1",
            (user_id,),
        )
        if row:
            return int(row["id"])

    # Fallback to JWT-encoded workspace_id
    jwt_ws = int(current_user.get("workspace_id") or 0)
    if jwt_ws > 0:
        return jwt_ws

    return get_active_workspace_id()


def fetch_one(query: str, params: tuple[Any, ...] = ()) -> dict[str, Any] | None:
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(_adapt_query(query), params)
            row = cur.fetchone()
            return row
    finally:
        conn.close()


def fetch_all(query: str, params: tuple[Any, ...] = ()) -> list[dict[str, Any]]:
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(_adapt_query(query), params)
            rows = cur.fetchall()
            return list(rows)
    finally:
        conn.close()


def execute(query: str, params: tuple[Any, ...] = ()) -> int:
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(_adapt_query(query), params)
            row = cur.fetchone() if cur.description else None
        conn.commit()
        if isinstance(row, dict):
            if row.get("id") is not None:
                return int(row["id"])
            if len(row) > 0:
                first_value = next(iter(row.values()))
                if isinstance(first_value, int):
                    return first_value
        return 0
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()
