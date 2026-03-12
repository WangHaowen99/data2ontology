import json
import logging

logger = logging.getLogger(__name__)
import hashlib
import os
from datetime import datetime, timezone
import re
from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Query, UploadFile, File
from fastapi.responses import FileResponse
import httpx
from pydantic import BaseModel, Field
from sqlalchemy import create_engine, inspect, text
from sqlalchemy.exc import SQLAlchemyError

from ..db import execute, fetch_all, fetch_one, resolve_ws
from .. import config as app_config
from ..config import (
    ONTOLOGY_DB_HOST,
    ONTOLOGY_DB_PASSWORD,
    ONTOLOGY_DB_PORT,
    ONTOLOGY_DB_USER,
    UNSTRUCTURED_DATA_TARGET_DB_NAME,
)
from ..structured_source import _build_url, list_workspace_connections, list_workspace_tables
from .auth import get_current_user
from .model_api import get_effective_model_api_config
from ..ontology_deployment import (
    deploy_ontology_version_to_neo4j,
    extract_schema_graph,
    list_neo4j_instantiation_instances,
    query_neo4j_instantiation_graph,
)
from ..ontology_ttl import ensure_model_with_ttl
from ..markdown_template_adapter import (
    MarkdownTemplateConversionError,
    convert_markdown_to_ttl,
)
from ..schemas import (
    OntologyDeployRequest,
    OntologyDeployResponse,
    OntologyInstantiationGraphResponse,
    OntologyInstantiationInstanceListResponse,
    OntologyModelListResponse,
    OntologyModelRequest,
    OntologyModelResponse,
    OntologyVersionListResponse,
    OntologyVersionPublishRequest,
    OntologyVersionResponse,
)

router = APIRouter(prefix="/api/ontology", tags=["ontology"])
logger = logging.getLogger(__name__)

VERSION_NAME_MAX_LEN = 50
VERSION_NAME_PATTERN = re.compile(r"^[\u4e00-\u9fa5A-Za-z0-9][\u4e00-\u9fa5A-Za-z0-9 _-]{0,49}$")
ONTOLOGY_CONFIG = {
    "storage": "postgresql",
    "version_name_max_len": VERSION_NAME_MAX_LEN,
    "version_name_pattern": r"^[\u4e00-\u9fa5A-Za-z0-9][\u4e00-\u9fa5A-Za-z0-9 _-]{0,49}$",
}
UNSTRUCTURED_ENTITY_CORE_TABLE = "unstructured_data_entity_core"
UNSTRUCTURED_EVENT_CORE_TABLE = "unstructured_data_event_core"
UNSTRUCTURED_ACTION_CORE_TABLE = "unstructured_data_action_core"
UNSTRUCTURED_LOGIC_CORE_TABLE = "unstructured_data_logic_core"
LOGIC_CLASS_KINDS = {"logic", "rule"}
MAX_EXTRACT_DOC_CHARS = 12000
MAX_EXTRACTION_INSTANCE_COUNT = 200
MAX_EXTRACTION_ATTRIBUTE_COUNT = 80
FUSION_DOC_ID_OFFSET = 10_000_000_000


class OntologyDocPayload(BaseModel):
    content: str


class OntologyTtlExportPayload(BaseModel):
    model_id: int | None = None
    data: dict[str, Any] | None = None


class OntologyMdEntityExtractPayload(BaseModel):
    entity_name: str
    source_doc_ids: list[int]
    instance_names: list[str] = Field(default_factory=list)
    attributes: list[str]
    attribute_descriptions: dict[str, str] = Field(default_factory=dict)


def _to_text(value: Any) -> str:
    return "" if value is None else str(value).strip()


def _normalize_string_list(
    values: list[Any] | None,
    *,
    label: str,
    max_count: int,
    allow_empty: bool = False,
) -> list[str]:
    cleaned: list[str] = []
    seen: set[str] = set()
    for item in (values or []):
        text_value = _to_text(item)
        if not text_value:
            continue
        key = text_value.casefold()
        if key in seen:
            continue
        seen.add(key)
        cleaned.append(text_value)
    if not cleaned and not allow_empty:
        raise HTTPException(status_code=400, detail=f"{label} must not be empty")
    if len(cleaned) > max_count:
        raise HTTPException(status_code=400, detail=f"{label} must not exceed {max_count} items")
    return cleaned


def _load_workspace_table_candidates(workspace_id: int) -> list[str]:
    merged: list[str] = []
    seen: set[str] = set()

    def _append_table(value: Any) -> None:
        table_name = _to_text(value)
        if not table_name:
            return
        key = table_name.casefold()
        if key in seen:
            return
        seen.add(key)
        merged.append(table_name)

    try:
        for table_name in sorted(list_workspace_tables(workspace_id)):
            _append_table(table_name)
    except Exception:
        pass

    try:
        planning_row = fetch_one(
            "SELECT selected_tables FROM planning_state WHERE workspace_id = ? LIMIT 1",
            (workspace_id,),
        )
        if planning_row:
            selected_tables = json.loads(_to_text(planning_row.get("selected_tables")) or "[]")
            if isinstance(selected_tables, list):
                for table_name in selected_tables:
                    _append_table(table_name)
    except Exception:
        pass

    try:
        history_rows = fetch_all(
            """
            SELECT DISTINCT table_name
            FROM history_sql_config_ws
            WHERE workspace_id = ?
            ORDER BY table_name ASC
            """,
            (workspace_id,),
        )
        for row in history_rows:
            _append_table(row.get("table_name"))
    except Exception:
        pass

    try:
        latest_model_row = fetch_one(
            """
            SELECT data
            FROM ontology_models
            WHERE workspace_id = ?
            ORDER BY updated_at DESC, id DESC
            LIMIT 1
            """,
            (workspace_id,),
        )
        if latest_model_row:
            parsed = json.loads(_to_text(latest_model_row.get("data")) or "{}")
            if isinstance(parsed, dict):
                entities = parsed.get("entities")
                if isinstance(entities, list):
                    for entity in entities:
                        if not isinstance(entity, dict):
                            continue
                        _append_table(
                            entity.get("source_table")
                            or entity.get("table_name")
                            or entity.get("original_name")
                        )
    except Exception:
        pass

    return merged


def _normalize_doc_name(name: Any, path: Any = "") -> str:
    text_name = _to_text(name)
    if text_name:
        return text_name
    text_path = _to_text(path).replace("\\", "/")
    if text_path and "/" in text_path:
        return text_path.split("/")[-1].strip()
    return text_path


def _load_workspace_markdown_docs(workspace_id: int) -> list[dict[str, Any]]:
    docs: list[dict[str, Any]] = []
    seen: set[tuple[str, int]] = set()

    try:
        file_rows = fetch_all(
            """
            SELECT id, name, path
            FROM files
            WHERE workspace_id = ?
              AND (
                RIGHT(LOWER(COALESCE(name, '')), 3) = '.md'
                OR RIGHT(LOWER(COALESCE(path, '')), 3) = '.md'
              )
            ORDER BY id DESC
            """,
            (workspace_id,),
        )
    except Exception:
        file_rows = []

    for row in file_rows:
        file_id = int(row.get("id") or 0)
        if file_id <= 0:
            continue
        key = ("file", file_id)
        if key in seen:
            continue
        seen.add(key)
        name = _normalize_doc_name(row.get("name"), row.get("path"))
        if not name:
            continue
        docs.append(
            {
                "id": file_id,
                "name": name,
                "source": "file",
            }
        )

    try:
        fusion_rows = fetch_all(
            """
            SELECT id, folder, name
            FROM fusion_docs_ws
            WHERE workspace_id = ?
              AND RIGHT(LOWER(COALESCE(name, '')), 3) = '.md'
            ORDER BY id DESC
            """,
            (workspace_id,),
        )
    except Exception:
        fusion_rows = []

    for row in fusion_rows:
        fusion_id = int(row.get("id") or 0)
        if fusion_id <= 0:
            continue
        doc_id = FUSION_DOC_ID_OFFSET + fusion_id
        key = ("fusion", fusion_id)
        if key in seen:
            continue
        seen.add(key)
        folder = _to_text(row.get("folder"))
        name = _normalize_doc_name(row.get("name"))
        if not name:
            continue
        display_name = f"{folder}/{name}" if folder else name
        docs.append(
            {
                "id": doc_id,
                "name": display_name,
                "source": "fusion",
            }
        )

    return docs


def _split_workspace_doc_ids(doc_ids: list[int]) -> tuple[list[int], list[int]]:
    file_ids: list[int] = []
    fusion_ids: list[int] = []
    file_seen: set[int] = set()
    fusion_seen: set[int] = set()

    for raw_id in doc_ids:
        doc_id = int(raw_id)
        if doc_id <= 0:
            continue
        if doc_id >= FUSION_DOC_ID_OFFSET:
            fusion_doc_id = doc_id - FUSION_DOC_ID_OFFSET
            if fusion_doc_id <= 0 or fusion_doc_id in fusion_seen:
                continue
            fusion_seen.add(fusion_doc_id)
            fusion_ids.append(fusion_doc_id)
        else:
            if doc_id in file_seen:
                continue
            file_seen.add(doc_id)
            file_ids.append(doc_id)

    return file_ids, fusion_ids


def _load_workspace_markdown_contents(workspace_id: int, doc_ids: list[int]) -> list[dict[str, Any]]:
    if not doc_ids:
        return []

    file_ids, fusion_ids = _split_workspace_doc_ids(doc_ids)
    file_by_id: dict[int, dict[str, Any]] = {}
    fusion_by_id: dict[int, dict[str, Any]] = {}

    if file_ids:
        placeholders = ",".join(["?"] * len(file_ids))
        rows = fetch_all(
            f"""
            SELECT id, name, path, content
            FROM files
            WHERE workspace_id = ? AND id IN ({placeholders})
            ORDER BY id ASC
            """,
            (workspace_id, *file_ids),
        )
        file_by_id = {int(row["id"]): row for row in rows}

    if fusion_ids:
        placeholders = ",".join(["?"] * len(fusion_ids))
        rows = fetch_all(
            f"""
            SELECT id, folder, name, content
            FROM fusion_docs_ws
            WHERE workspace_id = ? AND id IN ({placeholders})
            ORDER BY id ASC
            """,
            (workspace_id, *fusion_ids),
        )
        fusion_by_id = {int(row["id"]): row for row in rows}

    missing_ids: list[int] = []
    for doc_id in doc_ids:
        if doc_id >= FUSION_DOC_ID_OFFSET:
            if (doc_id - FUSION_DOC_ID_OFFSET) not in fusion_by_id:
                missing_ids.append(doc_id)
        elif doc_id not in file_by_id:
            missing_ids.append(doc_id)

    if missing_ids:
        raise HTTPException(status_code=400, detail=f"Documents not found in current workspace: {missing_ids}")

    docs: list[dict[str, Any]] = []
    for doc_id in doc_ids:
        if doc_id >= FUSION_DOC_ID_OFFSET:
            fusion_doc_id = doc_id - FUSION_DOC_ID_OFFSET
            row = fusion_by_id.get(fusion_doc_id) or {}
            folder = _to_text(row.get("folder"))
            doc_name = _normalize_doc_name(row.get("name"))
            if not doc_name.lower().endswith(".md"):
                raise HTTPException(status_code=400, detail=f"Only .md documents are supported: {doc_name or doc_id}")
            display_name = f"{folder}/{doc_name}" if folder else doc_name
            docs.append(
                {
                    "id": int(doc_id),
                    "name": display_name,
                    "content": _to_text(row.get("content")),
            }
        )
            continue

        row = file_by_id.get(doc_id) or {}
        doc_name = _normalize_doc_name(row.get("name"), row.get("path"))
        if not doc_name.lower().endswith(".md"):
            raise HTTPException(status_code=400, detail=f"Only .md documents are supported: {doc_name or doc_id}")
        docs.append(
            {
                "id": int(doc_id),
                "name": doc_name,
                "content": _to_text(row.get("content")),
            }
        )
    return docs


def _normalize_structured_entity_columns(raw_columns: Any) -> list[str]:
    columns = raw_columns if isinstance(raw_columns, list) else []
    cleaned: list[str] = []
    seen: set[str] = set()
    for item in columns:
        column_name = _to_text(item)
        if not column_name:
            continue
        lower_name = column_name.lower()
        if lower_name.startswith("implementation_code:") or lower_name.startswith("semantic_type:"):
            continue
        if lower_name in {
            "constraints",
            "source_docs",
            "confidence",
            "table_name",
            "workspace_name",
            "user_id",
            "source_table",
            "record_key",
            "instance",
        }:
            continue
        if lower_name in seen:
            continue
        seen.add(lower_name)
        cleaned.append(column_name)
    return cleaned


def _infer_imported_model_table_connections(workspace_id: int, model_data: dict[str, Any]) -> dict[str, int]:
    if not isinstance(model_data, dict):
        return {}

    entities = model_data.get("entities") if isinstance(model_data.get("entities"), list) else []
    structured_entities: list[dict[str, Any]] = []
    for item in entities:
        if not isinstance(item, dict):
            continue
        source_table = _to_text(item.get("source_table"))
        source_type = _to_text(item.get("source_type")).lower()
        if not source_table:
            continue
        if source_type and source_type != "structured":
            continue
        columns = _normalize_structured_entity_columns(item.get("properties"))
        if not columns:
            continue
        structured_entities.append(
            {
                "source_table": source_table,
                "columns": columns,
            }
        )

    if not structured_entities:
        return {}

    _, connection_rows = list_workspace_connections(workspace_id)
    if not connection_rows:
        return {}

    inspection_cache: dict[int, dict[str, Any]] = {}

    def _inspect_connection(row: dict[str, Any]) -> dict[str, Any] | None:
        connection_id = int(row.get("id") or 0)
        if connection_id <= 0:
            return None
        if connection_id in inspection_cache:
            return inspection_cache[connection_id]

        engine = create_engine(_build_url(row), pool_pre_ping=True)
        try:
            inspector_obj = inspect(engine)
            table_lookup = {str(name).casefold(): str(name) for name in inspector_obj.get_table_names()}
            table_columns: dict[str, set[str]] = {}
            for table_name in table_lookup.values():
                try:
                    cols = inspector_obj.get_columns(table_name) or []
                except Exception:
                    cols = []
                table_columns[table_name.casefold()] = {
                    _to_text(col.get("name")).casefold()
                    for col in cols
                    if isinstance(col, dict) and _to_text(col.get("name"))
                }
            result = {
                "connection_id": connection_id,
                "table_lookup": table_lookup,
                "table_columns": table_columns,
            }
            inspection_cache[connection_id] = result
            return result
        except Exception:
            inspection_cache[connection_id] = {}
            return None
        finally:
            engine.dispose()

    resolved: dict[str, int] = {}
    for entity in structured_entities:
        source_table = _to_text(entity.get("source_table"))
        table_key = source_table.casefold()
        if not source_table or table_key in resolved:
            continue
        expected_columns = {_to_text(col).casefold() for col in entity.get("columns") or [] if _to_text(col)}
        if not expected_columns:
            continue

        exact_matches: list[int] = []
        subset_matches: list[int] = []
        for row in connection_rows:
            inspected = _inspect_connection(row)
            if not inspected:
                continue
            actual_table = _to_text((inspected.get("table_lookup") or {}).get(table_key))
            if not actual_table:
                continue
            actual_columns = (inspected.get("table_columns") or {}).get(actual_table.casefold()) or set()
            if not actual_columns:
                continue
            if actual_columns == expected_columns:
                exact_matches.append(int(inspected.get("connection_id") or 0))
                continue
            if expected_columns.issubset(actual_columns):
                subset_matches.append(int(inspected.get("connection_id") or 0))

        candidate_matches = exact_matches if len(exact_matches) == 1 else []
        if not candidate_matches and not exact_matches and len(subset_matches) == 1:
            candidate_matches = subset_matches
        if len(candidate_matches) == 1 and candidate_matches[0] > 0:
            resolved[table_key] = candidate_matches[0]

    return resolved


def _enrich_model_with_imported_table_connections(workspace_id: int, model_data: dict[str, Any]) -> dict[str, Any]:
    if not isinstance(model_data, dict):
        return model_data

    inferred_table_connection_ids = _infer_imported_model_table_connections(workspace_id, model_data)
    if not inferred_table_connection_ids:
        return model_data

    next_data = dict(model_data)
    entities = next_data.get("entities") if isinstance(next_data.get("entities"), list) else []
    next_entities: list[dict[str, Any]] = []
    for item in entities:
        if not isinstance(item, dict):
            next_entities.append(item)
            continue
        next_item = dict(item)
        source_table = _to_text(next_item.get("source_table"))
        connection_id = inferred_table_connection_ids.get(source_table.casefold(), 0) if source_table else 0
        if connection_id > 0:
            next_item["connection_id"] = connection_id
        next_entities.append(next_item)
    next_data["entities"] = next_entities

    source_mapping = next_data.get("source_mapping") if isinstance(next_data.get("source_mapping"), dict) else {}
    raw_table_sources = source_mapping.get("table_sources") if isinstance(source_mapping.get("table_sources"), list) else []
    table_source_by_key: dict[str, dict[str, Any]] = {}
    for row in raw_table_sources:
        if not isinstance(row, dict):
            continue
        table_name = _to_text(row.get("table_name"))
        if not table_name:
            continue
        table_source_by_key[table_name.casefold()] = dict(row)
    for entity in next_entities:
        if not isinstance(entity, dict):
            continue
        source_table = _to_text(entity.get("source_table"))
        if not source_table:
            continue
        table_key = source_table.casefold()
        connection_id = inferred_table_connection_ids.get(table_key, 0)
        if table_key not in table_source_by_key:
            table_source_by_key[table_key] = {
                "table_name": source_table,
                "related_fields": _normalize_structured_entity_columns(entity.get("properties")),
            }
        if connection_id > 0:
            table_source_by_key[table_key]["connection_id"] = connection_id

    next_source_mapping = dict(source_mapping)
    next_source_mapping["table_sources"] = list(table_source_by_key.values())
    next_data["source_mapping"] = next_source_mapping

    execution_json = next_data.get("ontology_execution_json") if isinstance(next_data.get("ontology_execution_json"), dict) else {}
    if execution_json:
        next_execution_json = dict(execution_json)
        entity_types = next_execution_json.get("entity_types") if isinstance(next_execution_json.get("entity_types"), list) else []
        next_entity_types: list[dict[str, Any]] = []
        for item in entity_types:
            if not isinstance(item, dict):
                next_entity_types.append(item)
                continue
            next_item = dict(item)
            table_name = _to_text(next_item.get("table_name") or next_item.get("source_ref"))
            connection_id = inferred_table_connection_ids.get(table_name.casefold(), 0) if table_name else 0
            if connection_id > 0:
                next_item["connection_id"] = connection_id
            next_entity_types.append(next_item)
        next_execution_json["entity_types"] = next_entity_types
        next_execution_json["table_connection_ids"] = {
            row.get("table_name"): int(row.get("connection_id") or 0)
            for row in next_source_mapping.get("table_sources", [])
            if isinstance(row, dict) and _to_text(row.get("table_name")) and int(row.get("connection_id") or 0) > 0
        }
        next_data["ontology_execution_json"] = next_execution_json

    return next_data


def _parse_llm_json_object(text_content: str) -> dict[str, Any]:
    content = _to_text(text_content)
    if not content:
        raise RuntimeError("LLM response is empty")
    try:
        parsed = json.loads(content)
        if isinstance(parsed, dict):
            return parsed
    except Exception:
        pass

    start = content.find("{")
    end = content.rfind("}")
    if start >= 0 and end > start:
        candidate = content[start : end + 1]
        try:
            parsed = json.loads(candidate)
            if isinstance(parsed, dict):
                return parsed
        except Exception:
            pass
    raise RuntimeError("LLM response is empty")


def _match_requested_key(raw_value: Any, request_list: list[str], request_map: dict[str, str]) -> str:
    value = _to_text(raw_value)
    if not value:
        return ""
    direct = request_map.get(value.casefold())
    if direct:
        return direct
    for request_item in request_list:
        if request_item == value:
            return request_item
    return ""


def _normalize_attribute_descriptions(
    raw_value: Any,
    *,
    attributes: list[str],
) -> dict[str, str]:
    if not isinstance(raw_value, dict):
        return {}
    attribute_map = {item.casefold(): item for item in attributes}
    normalized: dict[str, str] = {}
    for raw_key, raw_description in raw_value.items():
        matched_attr = _match_requested_key(raw_key, attributes, attribute_map)
        if not matched_attr:
            continue
        description = _to_text(raw_description)
        if not description:
            continue
        normalized[matched_attr] = description
    return normalized


def _normalize_extraction_result(
    raw_result: dict[str, Any],
    *,
    instance_names: list[str],
    attributes: list[str],
) -> list[dict[str, Any]]:
    has_requested_instances = len(instance_names) > 0
    instance_map = {item.casefold(): item for item in instance_names}
    attribute_map = {item.casefold(): item for item in attributes}
    normalized: dict[str, dict[str, Any]] = {}
    if has_requested_instances:
        for name in instance_names:
            normalized[name.casefold()] = {
                "instance_name": name,
                "attributes": {attr: "" for attr in attributes},
            }

    items: list[dict[str, Any]] = []
    instances_block = raw_result.get("instances")
    if isinstance(instances_block, list):
        items = [item for item in instances_block if isinstance(item, dict)]
    elif isinstance(raw_result.get("items"), list):
        items = [item for item in raw_result.get("items") if isinstance(item, dict)]
    else:
        for key, value in raw_result.items():
            if isinstance(value, dict):
                items.append({"instance_name": key, "attributes": value})

    for item in items:
        raw_instance_name = item.get("instance_name") or item.get("name") or item.get("instance")
        if has_requested_instances:
            instance_name = _match_requested_key(raw_instance_name, instance_names, instance_map)
            if not instance_name:
                continue
        else:
            instance_name = _to_text(raw_instance_name)
            if not instance_name:
                continue

        instance_key = instance_name.casefold()
        if instance_key not in normalized:
            normalized[instance_key] = {
                "instance_name": instance_name,
                "attributes": {attr: "" for attr in attributes},
            }

        attr_block = item.get("attributes")
        if not isinstance(attr_block, dict):
            attr_block = {}
        merged_source: dict[str, Any] = {}
        merged_source.update(item)
        merged_source.update(attr_block)

        for raw_key, raw_value in merged_source.items():
            matched_attr = _match_requested_key(raw_key, attributes, attribute_map)
            if not matched_attr:
                continue
            text_value = _to_text(raw_value)
            if text_value:
                normalized[instance_key]["attributes"][matched_attr] = text_value

    if has_requested_instances:
        return [
            normalized[name.casefold()]
            for name in instance_names
            if name.casefold() in normalized
        ]
    return list(normalized.values())




async def _call_md_entity_extract_llm(
    *,
    user_id: int | None = None,
    entity_name: str,
    instance_names: list[str],
    attributes: list[str],
    attribute_descriptions: dict[str, str],
    docs: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    model_config = get_effective_model_api_config(user_id)
    api_key = _to_text(model_config.get("api_key"))
    base_url = _to_text(model_config.get("base_url"))
    model_name = _to_text(model_config.get("model_name")) or "gpt-4o-mini"

    if not api_key or not base_url:
        raise HTTPException(status_code=400, detail="MODEL_API_CONFIG_ERROR: 模型API未配置或配置有误")

    docs_payload = [
        {
            "doc_id": int(doc.get("id") or 0),
            "doc_name": _to_text(doc.get("name")),
            "content": _to_text(doc.get("content"))[:MAX_EXTRACT_DOC_CHARS],
        }
        for doc in docs
    ]

    has_requested_instances = len(instance_names) > 0
    instance_requirement = (
        "1) instances 列表必须覆盖实例名单中的每个实例名称\n"
        if has_requested_instances
        else "1) instances 需包含文档中识别出的该实体类型实例；若未识别到实例，可返回 []\n"
    )
    instance_hint = ""
    if not has_requested_instances:
        instance_hint = "说明：实例名单为空时，需要根据文档内容识别属于该实体类型的实例\n"

    attribute_description_hint = ""
    if attribute_descriptions:
        normalized_descriptions: dict[str, str] = {}
        for attr in attributes:
            description = _to_text(attribute_descriptions.get(attr))
            if description:
                normalized_descriptions[attr] = description
        if normalized_descriptions:
            attribute_description_hint = (
                f"属性说明（可选，用于帮助理解属性含义）: "
                f"{json.dumps(normalized_descriptions, ensure_ascii=False)}\n"
            )

    system_prompt = (
        "你是信息抽取助手。"
        "请从给定 markdown 文档中抽取实体实例及其属性值。"
        "只返回一个 JSON 对象，不要输出 markdown、解释或额外文本。"
    )
    user_prompt = (
        "请为以下实体类型抽取实例及属性值。\n"
        f"实体类型: {entity_name}\n"
        f"实例名单: {json.dumps(instance_names, ensure_ascii=False)}\n"
        f"属性列表: {json.dumps(attributes, ensure_ascii=False)}\n"
        f"{instance_hint}"
        f"{attribute_description_hint}"
        f"文档内容: {json.dumps(docs_payload, ensure_ascii=False)}\n\n"
        "返回格式严格为：\n"
        "{\n"
        '  "instances": [\n'
        "    {\n"
        '      "instance_name": "实例名称",\n'
        '      "attributes": {\n'
        '        "属性A": "值",\n'
        '        "属性B": "值"\n'
        "      }\n"
        "    }\n"
        "  ]\n"
        "}\n"
        "要求：\n"
        f"{instance_requirement}"
        "2) attributes 必须覆盖属性列表中的每个属性；\n"
        "3) 若提供了属性说明，应按说明和文档证据进行匹配；\n"
        "4) 未找到值时填写空字符串；\n"
        "5) 禁止编造；\n"
        "6) 属性值需要尽量保留文档中的原始表述。"
    )

    request_payload = {
        "model": model_name,
        "temperature": 0,
        "max_tokens": 4000,
        "stream": False,
        "messages": [
            {"role": "system", "content": system_prompt},
            {"role": "user", "content": user_prompt},
        ],
    }
    url = f"{base_url.rstrip('/')}/chat/completions"
    headers = {
        "Authorization": f"Bearer {api_key}",
        "Content-Type": "application/json",
    }

    try:
        async with httpx.AsyncClient(timeout=120.0) as client:
            resp = await client.post(url, headers=headers, json=request_payload)
    except httpx.HTTPError as exc:
        raise HTTPException(status_code=502, detail=f"LLM请求失败: {exc}") from exc

    if resp.status_code >= 400:
        detail = _to_text(resp.text)[:1000] or "未知错误"
        raise HTTPException(status_code=502, detail=f"LLM请求失败: {detail}")

    try:
        payload = resp.json()
    except Exception as exc:
        raise HTTPException(status_code=502, detail="LLM响应不是合法JSON") from exc

    message_content = _to_text((((payload or {}).get("choices") or [{}])[0].get("message") or {}).get("content"))
    try:
        raw_result = _parse_llm_json_object(message_content)
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"LLM结果解析失败: {exc}") from exc

    return _normalize_extraction_result(raw_result, instance_names=instance_names, attributes=attributes)
def _persist_unstructured_entity_core_records(
    *,
    workspace_id: int,
    entity_name: str,
    model_name: str,
    docs: list[dict[str, Any]],
    records: list[dict[str, Any]],
    version_id: int | None = None,
) -> int:
    conn_payload = {
        "db_type": "postgresql",
        "host": _to_text(ONTOLOGY_DB_HOST) or "localhost",
        "port": int(ONTOLOGY_DB_PORT or 5432),
        "username": _to_text(ONTOLOGY_DB_USER),
        "password": _to_text(ONTOLOGY_DB_PASSWORD),
        "database_name": _to_text(UNSTRUCTURED_DATA_TARGET_DB_NAME) or "unstructured_data",
    }
    engine = create_engine(_build_url(conn_payload), pool_pre_ping=True)
    doc_ids_json = json.dumps([int(doc.get("id") or 0) for doc in docs], ensure_ascii=False)
    doc_names_json = json.dumps([_to_text(doc.get("name")) for doc in docs], ensure_ascii=False)
    now = datetime.utcnow().isoformat()
    version_scope_id: int | None = None
    if version_id is not None and int(version_id) > 0:
        version_scope_id = int(version_id)
    use_draft_version = version_scope_id is None
    saved = 0

    try:
        with engine.begin() as db_conn:
            db_conn.execute(
                text(
                    f"""
                    CREATE TABLE IF NOT EXISTS {UNSTRUCTURED_ENTITY_CORE_TABLE} (
                        id BIGSERIAL PRIMARY KEY,
                        workspace_id BIGINT NOT NULL,
                        version_id BIGINT DEFAULT NULL,
                        model_version_key TEXT NOT NULL DEFAULT '',
                        entity_type TEXT NOT NULL,
                        source_doc_ids_json TEXT NOT NULL DEFAULT '[]',
                        source_doc_names_json TEXT NOT NULL DEFAULT '[]',
                        instance_name TEXT NOT NULL,
                        attributes_json TEXT NOT NULL,
                        llm_model TEXT NOT NULL DEFAULT '',
                        created_at TEXT NOT NULL,
                        updated_at TEXT NOT NULL
                    )
                    """
                )
            )
            db_conn.execute(
                text(
                    f"ALTER TABLE {UNSTRUCTURED_ENTITY_CORE_TABLE} ADD COLUMN IF NOT EXISTS version_id BIGINT DEFAULT NULL"
                )
            )
            db_conn.execute(
                text(
                    f"ALTER TABLE {UNSTRUCTURED_ENTITY_CORE_TABLE} ALTER COLUMN version_id DROP NOT NULL"
                )
            )
            db_conn.execute(
                text(
                    f"ALTER TABLE {UNSTRUCTURED_ENTITY_CORE_TABLE} ADD COLUMN IF NOT EXISTS model_version_key TEXT NOT NULL DEFAULT ''"
                )
            )
            db_conn.execute(
                text(
                    f"ALTER TABLE {UNSTRUCTURED_ENTITY_CORE_TABLE} ADD COLUMN IF NOT EXISTS source_doc_ids_json TEXT NOT NULL DEFAULT '[]'"
                )
            )
            db_conn.execute(
                text(
                    f"ALTER TABLE {UNSTRUCTURED_ENTITY_CORE_TABLE} ADD COLUMN IF NOT EXISTS source_doc_names_json TEXT NOT NULL DEFAULT '[]'"
                )
            )
            db_conn.execute(
                text(
                    f"ALTER TABLE {UNSTRUCTURED_ENTITY_CORE_TABLE} ADD COLUMN IF NOT EXISTS llm_model TEXT NOT NULL DEFAULT ''"
                )
            )
            db_conn.execute(
                text(
                    f"ALTER TABLE {UNSTRUCTURED_ENTITY_CORE_TABLE} ADD COLUMN IF NOT EXISTS updated_at TEXT NOT NULL DEFAULT ''"
                )
            )
            db_conn.execute(
                text(
                    f"DROP INDEX IF EXISTS idx_{UNSTRUCTURED_ENTITY_CORE_TABLE}_ws_entity_instance"
                )
            )
            db_conn.execute(
                text(
                    f"""
                    CREATE UNIQUE INDEX IF NOT EXISTS idx_{UNSTRUCTURED_ENTITY_CORE_TABLE}_ws_ver_entity_instance
                    ON {UNSTRUCTURED_ENTITY_CORE_TABLE}(workspace_id, version_id, entity_type, instance_name)
                    """
                )
            )
            db_conn.execute(
                text(
                    f"""
                    CREATE INDEX IF NOT EXISTS idx_{UNSTRUCTURED_ENTITY_CORE_TABLE}_workspace_version
                    ON {UNSTRUCTURED_ENTITY_CORE_TABLE}(workspace_id, version_id)
                    """
                )
            )
            if use_draft_version:
                db_conn.execute(
                    text(
                        f"""
                        DELETE FROM {UNSTRUCTURED_ENTITY_CORE_TABLE}
                        WHERE workspace_id = :workspace_id
                          AND entity_type = :entity_type
                          AND (version_id IS NULL OR version_id = 0)
                        """
                    ),
                    {
                        "workspace_id": int(workspace_id),
                        "entity_type": entity_name,
                    },
                )
            else:
                db_conn.execute(
                    text(
                        f"""
                        DELETE FROM {UNSTRUCTURED_ENTITY_CORE_TABLE}
                        WHERE workspace_id = :workspace_id
                          AND entity_type = :entity_type
                          AND COALESCE(version_id, 0) = :version_id
                        """
                    ),
                    {
                        "workspace_id": int(workspace_id),
                        "entity_type": entity_name,
                        "version_id": int(version_scope_id or 0),
                    },
                )

            def _parse_json_if_possible(raw_value: Any) -> Any:
                if isinstance(raw_value, (dict, list)):
                    return raw_value
                raw_text = _to_text(raw_value)
                if not raw_text:
                    return None
                try:
                    return json.loads(raw_text)
                except Exception:
                    return None

            def _normalize_instance_names(raw_value: Any) -> list[str]:
                candidates: list[Any] = []
                if isinstance(raw_value, (list, tuple, set)):
                    candidates = list(raw_value)
                else:
                    parsed_value = _parse_json_if_possible(raw_value)
                    if isinstance(parsed_value, list):
                        candidates = parsed_value
                    else:
                        single = _to_text(raw_value)
                        if single:
                            candidates = [single]
                result: list[str] = []
                seen: set[str] = set()
                for item in candidates:
                    name = _to_text(item)
                    if not name:
                        continue
                    key = name.casefold()
                    if key in seen:
                        continue
                    seen.add(key)
                    result.append(name)
                return result

            def _build_attributes_json(raw_value: Any, *, instance_count: int) -> str:
                parsed_value = _parse_json_if_possible(raw_value)
                if instance_count > 1:
                    attr_list: list[dict[str, Any]] = []
                    source_list = parsed_value if isinstance(parsed_value, list) else (
                        raw_value if isinstance(raw_value, list) else []
                    )
                    for item in source_list:
                        attr_list.append(dict(item) if isinstance(item, dict) else {})
                    if not attr_list and isinstance(parsed_value, dict):
                        attr_list = [dict(parsed_value) for _ in range(instance_count)]
                    if not attr_list:
                        attr_list = [{} for _ in range(instance_count)]
                    if len(attr_list) < instance_count:
                        filler = dict(attr_list[-1]) if attr_list else {}
                        attr_list.extend([dict(filler) for _ in range(instance_count - len(attr_list))])
                    if len(attr_list) > instance_count:
                        attr_list = attr_list[:instance_count]
                    return json.dumps(attr_list, ensure_ascii=False)

                if isinstance(parsed_value, list):
                    first_obj = next((item for item in parsed_value if isinstance(item, dict)), {})
                    return json.dumps(first_obj if isinstance(first_obj, dict) else {}, ensure_ascii=False)
                if isinstance(parsed_value, dict):
                    return json.dumps(parsed_value, ensure_ascii=False)
                if isinstance(raw_value, dict):
                    return json.dumps(raw_value, ensure_ascii=False)
                if isinstance(raw_value, list):
                    first_obj = next((item for item in raw_value if isinstance(item, dict)), {})
                    return json.dumps(first_obj if isinstance(first_obj, dict) else {}, ensure_ascii=False)
                return json.dumps({}, ensure_ascii=False)

            for record in records:
                instance_names = _normalize_instance_names(record.get("instance_name"))
                if not instance_names:
                    continue
                instance_name_payload = (
                    instance_names[0]
                    if len(instance_names) == 1
                    else json.dumps(instance_names, ensure_ascii=False)
                )
                attributes_json_payload = _build_attributes_json(
                    record.get("attributes"),
                    instance_count=len(instance_names),
                )
                db_conn.execute(
                    text(
                        f"""
                        INSERT INTO {UNSTRUCTURED_ENTITY_CORE_TABLE} (
                            workspace_id,
                            version_id,
                            model_version_key,
                            entity_type,
                            source_doc_ids_json,
                            source_doc_names_json,
                            instance_name,
                            attributes_json,
                            llm_model,
                            created_at,
                            updated_at
                        )
                        VALUES (
                            :workspace_id,
                            :version_id,
                            '',
                            :entity_type,
                            :source_doc_ids_json,
                            :source_doc_names_json,
                            :instance_name,
                            :attributes_json,
                            :llm_model,
                            :created_at,
                            :updated_at
                        )
                        ON CONFLICT (workspace_id, version_id, entity_type, instance_name)
                        DO UPDATE SET
                            source_doc_ids_json = EXCLUDED.source_doc_ids_json,
                            source_doc_names_json = EXCLUDED.source_doc_names_json,
                            attributes_json = EXCLUDED.attributes_json,
                            llm_model = EXCLUDED.llm_model,
                            updated_at = EXCLUDED.updated_at
                        """
                    ),
                    {
                        "workspace_id": int(workspace_id),
                        "version_id": version_scope_id,
                        "entity_type": entity_name,
                        "source_doc_ids_json": doc_ids_json,
                        "source_doc_names_json": doc_names_json,
                        "instance_name": instance_name_payload,
                        "attributes_json": attributes_json_payload,
                        "llm_model": model_name,
                        "created_at": now,
                        "updated_at": now,
                    }
                )
                saved += 1
    except SQLAlchemyError as exc:
        raise HTTPException(status_code=500, detail=f"写入{UNSTRUCTURED_ENTITY_CORE_TABLE}失败: {exc}") from exc
    finally:
        engine.dispose()
    return saved


def _quote_pg_identifier(name: str) -> str:
    if not re.fullmatch(r"^[A-Za-z_][A-Za-z0-9_]*$", name):
        raise HTTPException(status_code=500, detail=f"非法SQL标识符: {name}")
    return f"\"{name}\""


def _extract_model_version_key(model_data: dict[str, Any]) -> str:
    if not isinstance(model_data, dict):
        return ""
    execution = model_data.get("ontology_execution_json")
    if not isinstance(execution, dict):
        return ""
    return _to_text(execution.get("model_version_key"))


def _collect_md_entity_type_names_from_model(model_data: dict[str, Any]) -> set[str]:
    if not isinstance(model_data, dict):
        return set()
    entities = model_data.get("entities") if isinstance(model_data.get("entities"), list) else []
    result: set[str] = set()
    for item in entities:
        if not isinstance(item, dict):
            continue
        class_kind = _to_text(item.get("class_kind")).strip().lower()
        if class_kind not in {"entity", "entity_from_md"}:
            continue
        source_type = _to_text(item.get("source_type")).strip().lower()
        source_table = _to_text(item.get("source_table")).strip()
        source_doc_id = _to_text(item.get("source_doc_id")).strip()
        source_doc_ids = item.get("source_doc_ids") if isinstance(item.get("source_doc_ids"), list) else []
        is_md_entity = (
            class_kind == "entity_from_md"
            or source_type == "unstructured"
            or source_table.casefold() == UNSTRUCTURED_ENTITY_CORE_TABLE.casefold()
            or (not source_table and (source_doc_id or len(source_doc_ids) > 0))
        )
        if not is_md_entity:
            continue
        entity_name = _to_text(item.get("name")) or _to_text(item.get("display_name_zh")) or _to_text(item.get("original_name"))
        if entity_name:
            result.add(entity_name)
    return result


def _parse_json_array_value(raw_value: Any) -> list[Any]:
    if isinstance(raw_value, list):
        return raw_value
    raw_text = _to_text(raw_value)
    if not raw_text:
        return []
    try:
        parsed = json.loads(raw_text)
    except Exception:
        return []
    return parsed if isinstance(parsed, list) else []


def _parse_json_object_value(raw_value: Any) -> dict[str, Any]:
    if isinstance(raw_value, dict):
        return raw_value
    raw_text = _to_text(raw_value)
    if not raw_text:
        return {}
    try:
        parsed = json.loads(raw_text)
    except Exception:
        return {}
    return parsed if isinstance(parsed, dict) else {}


def _split_text_values(raw_value: Any) -> list[str]:
    raw_text = _to_text(raw_value)
    if not raw_text:
        return []
    return [_to_text(item) for item in re.split(r"[\n,，;；]+", raw_text) if _to_text(item)]


def _normalize_unique_text_values(values: list[Any]) -> list[str]:
    normalized: list[str] = []
    seen: set[str] = set()
    for item in values:
        text_value = _to_text(item)
        if not text_value:
            continue
        key = text_value.casefold()
        if key in seen:
            continue
        seen.add(key)
        normalized.append(text_value)
    return normalized


def _pick_first_text(*values: Any) -> str:
    for item in values:
        text_value = _to_text(item)
        if text_value:
            return text_value
    return ""


def _normalize_entity_kind_token(raw_value: Any) -> str:
    text_value = _to_text(raw_value).lower()
    if text_value == "action":
        return "action"
    if text_value == "event":
        return "event"
    if text_value in LOGIC_CLASS_KINDS:
        return "logic"
    return "entity"


def _strip_entity_kind_suffix(raw_value: Any, kind: str = "") -> str:
    text_value = _to_text(raw_value)
    if not text_value:
        return ""
    suffixes_by_kind = {
        "action": ("Action", "动作", "行为"),
        "event": ("Event", "事件"),
        "logic": ("Logic", "Rule", "逻辑", "规则"),
    }
    suffixes = suffixes_by_kind.get(_normalize_entity_kind_token(kind), ())
    for suffix in suffixes:
        if text_value.endswith(suffix):
            return text_value[: -len(suffix)].strip()
    return text_value


def _normalize_entity_kind_label_suffix(raw_value: Any, kind: str = "") -> str:
    text_value = _to_text(raw_value)
    suffix_aliases = {
        "action": ("Action", "动作", "行为"),
        "event": ("Event", "事件"),
        "logic": ("Logic", "Rule", "逻辑", "规则"),
    }
    canonical_suffix = {
        "action": "Action",
        "event": "Event",
        "logic": "Logic",
    }.get(_normalize_entity_kind_token(kind), "")
    if not text_value or not canonical_suffix:
        return text_value
    if text_value.endswith(canonical_suffix):
        return text_value
    for suffix in suffix_aliases.get(_normalize_entity_kind_token(kind), ()):
        if suffix != canonical_suffix and text_value.endswith(suffix):
            return f"{text_value}{canonical_suffix}"
    return f"{text_value}{canonical_suffix}"


def _resolve_canonical_entity_label(kind: str, *candidates: Any) -> str:
    normalized_kind = _normalize_entity_kind_token(kind)
    canonical_suffix = {
        "action": "Action",
        "event": "Event",
        "logic": "Logic",
    }.get(normalized_kind, "")
    normalized_candidates = [_to_text(item) for item in candidates if _to_text(item)]
    if not canonical_suffix:
        return normalized_candidates[0] if normalized_candidates else ""
    for candidate in normalized_candidates:
        normalized = _normalize_entity_kind_label_suffix(candidate, normalized_kind)
        if normalized:
            return normalized
    return ""


def _build_entity_name_candidates(kind: str, *raw_values: Any) -> list[str]:
    candidates: list[str] = []
    seen: set[str] = set()
    normalized_kind = _normalize_entity_kind_token(kind)
    for raw_value in raw_values:
        text_value = _to_text(raw_value)
        if not text_value:
            continue
        for candidate in (
            text_value,
            _strip_entity_kind_suffix(text_value, normalized_kind),
            _normalize_entity_kind_label_suffix(text_value, normalized_kind),
        ):
            normalized = _to_text(candidate)
            if not normalized:
                continue
            marker = normalized.casefold()
            if marker in seen:
                continue
            seen.add(marker)
            candidates.append(normalized)
    return candidates


def _hash_token(value: str) -> str:
    text = str(value or "").encode("utf-8", errors="ignore")
    return hashlib.md5(text).hexdigest()[:12]


def _build_logic_record_key(
    *,
    workspace_id: int,
    source_doc_id: Any,
    title: Any,
    content: Any,
    involved_entities: list[str],
    dedup_hint: str = "",
) -> str:
    logic_seed = "|".join(
        [
            _to_text(workspace_id),
            _to_text(source_doc_id),
            _to_text(title),
            _to_text(content),
            "|".join(_normalize_unique_text_values(involved_entities)),
            _to_text(dedup_hint),
        ]
    )
    return f"logic::{_hash_token(logic_seed)}"


def _resolve_model_entity_name(entity: dict[str, Any], *, fallback: str) -> str:
    return (
        _to_text(entity.get("display_name_zh"))
        or _to_text(entity.get("name"))
        or _to_text(entity.get("original_name"))
        or fallback
    )


def _resolve_entity_doc_metadata(entity: dict[str, Any]) -> tuple[str, str]:
    source_doc_ids = _parse_json_array_value(entity.get("source_doc_ids"))
    source_doc_id = _to_text(entity.get("source_doc_id"))
    if not source_doc_id and source_doc_ids:
        source_doc_id = _to_text(source_doc_ids[0])

    source_doc_names = _parse_json_array_value(entity.get("source_doc_names"))
    source_doc_name = _to_text(entity.get("source_doc_name"))
    if not source_doc_name and source_doc_names:
        source_doc_name = _to_text(source_doc_names[0])
    return source_doc_id, source_doc_name


def _normalize_action_instance_pairs(
    raw_value: Any,
    *,
    agent_entity_type: str,
    target_entity_type: str,
) -> list[dict[str, str]]:
    raw_items: list[Any] = []
    if isinstance(raw_value, list):
        raw_items = raw_value
    elif isinstance(raw_value, dict):
        raw_items = [raw_value]
    else:
        parsed = _parse_json_array_value(raw_value)
        if parsed:
            raw_items = parsed

    result: list[dict[str, str]] = []
    seen: set[str] = set()

    def _append_pair(agent_value: Any, target_value: Any) -> None:
        agent_text = _to_text(agent_value)
        target_text = _to_text(target_value)
        if not agent_text or not target_text:
            return
        marker = f"{agent_entity_type.casefold()}::{target_entity_type.casefold()}::{agent_text.casefold()}::{target_text.casefold()}"
        if marker in seen:
            return
        seen.add(marker)
        result.append(
            {
                "agent_entity_type": agent_entity_type,
                "target_entity_type": target_entity_type,
                "agent": agent_text,
                "target": target_text,
            }
        )

    for item in raw_items:
        if isinstance(item, dict):
            agent_text = _to_text(item.get("agent")) or _to_text(item.get("agent_instance")) or _to_text(item.get("agent_value"))
            target_text = _to_text(item.get("target")) or _to_text(item.get("target_instance")) or _to_text(item.get("target_value"))
            if not agent_text and agent_entity_type:
                agent_text = _to_text(item.get(agent_entity_type))
            if not target_text and target_entity_type:
                target_text = _to_text(item.get(target_entity_type))
            if not agent_text or not target_text:
                scalar_values = [_to_text(value) for value in item.values() if _to_text(value)]
                if len(scalar_values) >= 2:
                    if not agent_text:
                        agent_text = scalar_values[0]
                    if not target_text:
                        target_text = scalar_values[1]
            _append_pair(agent_text, target_text)
            continue
        if isinstance(item, (list, tuple)) and len(item) >= 2:
            _append_pair(item[0], item[1])

    return result


def _normalize_event_instance_values(raw_value: Any, *, participant_entity_type: str) -> list[str]:
    raw_items: list[Any] = []
    if isinstance(raw_value, list):
        raw_items = raw_value
    elif isinstance(raw_value, dict):
        raw_items = [raw_value]
    else:
        parsed = _parse_json_array_value(raw_value)
        if parsed:
            raw_items = parsed

    values: list[str] = []
    if raw_items:
        for item in raw_items:
            if isinstance(item, dict):
                preferred = _to_text(item.get(participant_entity_type)) if participant_entity_type else ""
                if preferred:
                    values.append(preferred)
                    continue
                for sub_value in item.values():
                    text_value = _to_text(sub_value)
                    if text_value:
                        values.append(text_value)
            else:
                text_value = _to_text(item)
                if text_value:
                    values.append(text_value)
    else:
        values.extend(_split_text_values(raw_value))
    return _normalize_unique_text_values(values)


def _normalize_event_participant_entities(raw_value: Any) -> list[str]:
    if isinstance(raw_value, list):
        return _normalize_unique_text_values(raw_value)
    parsed = _parse_json_array_value(raw_value)
    if parsed:
        return _normalize_unique_text_values(parsed)
    return _normalize_unique_text_values(_split_text_values(raw_value))


def _normalize_event_instance_maps(
    raw_value: Any,
    *,
    participant_entity_types: list[str],
    alias_to_db_map: dict[str, str] | None = None,
) -> list[dict[str, str]]:
    raw_items: list[Any] = []
    if isinstance(raw_value, list):
        raw_items = raw_value
    elif isinstance(raw_value, dict):
        raw_items = [raw_value]
    else:
        parsed_arr = _parse_json_array_value(raw_value)
        if parsed_arr:
            raw_items = parsed_arr
        else:
            parsed_obj = _parse_json_object_value(raw_value)
            if parsed_obj:
                raw_items = [parsed_obj]

    normalized_participants = _normalize_unique_text_values(participant_entity_types or [])
    participant_lookup = {
        item.casefold(): item
        for item in normalized_participants
    }
    alias_lookup = {
        _to_text(raw_key).casefold(): _to_text(raw_value)
        for raw_key, raw_value in (alias_to_db_map or {}).items()
        if _to_text(raw_key) and _to_text(raw_value)
    }
    reserved_keys = {
        "participant_entity_type",
        "participant_type",
        "entity_type",
        "type",
        "has_participant",
        "participant",
        "participant_instance",
        "instance",
        "value",
        "name",
    }
    result: list[dict[str, str]] = []
    seen: set[str] = set()

    def _resolve_map_value(raw_map: dict[str, Any], participant_type: str) -> str:
        direct = _to_text(raw_map.get(participant_type))
        if direct:
            return direct
        target_key = participant_type.casefold()
        for raw_key, raw_sub_value in raw_map.items():
            raw_key_norm = _to_text(raw_key).casefold()
            if raw_key_norm == target_key:
                text_value = _to_text(raw_sub_value)
                if text_value:
                    return text_value
            mapped_alias = alias_lookup.get(raw_key_norm)
            if mapped_alias and mapped_alias.casefold() == target_key:
                text_value = _to_text(raw_sub_value)
                if text_value:
                    return text_value
        return ""

    def _append_row_map(row_map: dict[str, str]) -> None:
        normalized_row: dict[str, str] = {}
        for raw_key, raw_sub_value in row_map.items():
            key_text = _to_text(raw_key)
            value_text = _to_text(raw_sub_value)
            if not key_text or not value_text:
                continue
            canonical_key = (
                participant_lookup.get(key_text.casefold())
                or alias_lookup.get(key_text.casefold())
                or key_text
            )
            normalized_row[canonical_key] = value_text
        if not normalized_row:
            return
        marker = json.dumps(normalized_row, ensure_ascii=False, sort_keys=True)
        if marker in seen:
            return
        seen.add(marker)
        result.append(normalized_row)

    if not raw_items:
        fallback_values = _normalize_unique_text_values(_split_text_values(raw_value))
        if len(normalized_participants) >= 1:
            default_type = normalized_participants[0]
            for value in fallback_values:
                _append_row_map({default_type: value})
        return result

    for item in raw_items:
        if isinstance(item, dict):
            current_row: dict[str, str] = {}
            explicit_type = _to_text(
                item.get("participant_entity_type")
                or item.get("participant_type")
                or item.get("entity_type")
                or item.get("type")
                or item.get("has_participant")
            )
            explicit_value = _to_text(
                item.get("participant")
                or item.get("participant_instance")
                or item.get("instance")
                or item.get("value")
                or item.get("name")
            )
            if explicit_type and explicit_value:
                canonical_type = (
                    participant_lookup.get(explicit_type.casefold())
                    or alias_lookup.get(explicit_type.casefold())
                    or explicit_type
                )
                current_row[canonical_type] = explicit_value

            for participant_type in normalized_participants:
                candidate = _resolve_map_value(item, participant_type)
                if candidate:
                    current_row[participant_type] = candidate
            if current_row:
                _append_row_map(current_row)
                continue

            fallback_row: dict[str, str] = {}
            for raw_key, raw_sub_value in item.items():
                key_text = _to_text(raw_key)
                value_text = _to_text(raw_sub_value)
                if not key_text or not value_text:
                    continue
                if key_text.casefold() in reserved_keys:
                    continue
                canonical_key = (
                    participant_lookup.get(key_text.casefold())
                    or alias_lookup.get(key_text.casefold())
                    or key_text
                )
                fallback_row[canonical_key] = value_text
            if fallback_row:
                _append_row_map(fallback_row)
                continue

            scalar_values = [_to_text(value) for value in item.values() if _to_text(value)]
            if len(normalized_participants) >= 1 and scalar_values:
                for value in scalar_values:
                    _append_row_map({normalized_participants[0]: value})
            continue

        text_value = _to_text(item)
        if not text_value:
            continue
        if len(normalized_participants) >= 1:
            _append_row_map({normalized_participants[0]: text_value})

    return result


def _flatten_event_instance_map_values(instance_maps: list[dict[str, str]]) -> list[str]:
    flattened: list[str] = []
    for item in instance_maps:
        if not isinstance(item, dict):
            continue
        flattened.extend([_to_text(value) for value in item.values() if _to_text(value)])
    return _normalize_unique_text_values(flattened)


def _collect_unstructured_core_records_from_model(
    model_data: dict[str, Any],
    *,
    strict: bool = True,
    workspace_id: int = 0,
) -> dict[str, list[dict[str, Any]]]:
    entities = model_data.get("entities") if isinstance(model_data.get("entities"), list) else []
    entity_alias_to_display: dict[str, str] = {}
    entity_alias_to_db: dict[str, str] = {}

    def _register_entity_alias(alias: Any, *, display_name: str, db_name: str) -> None:
        alias_text = _to_text(alias)
        if not alias_text:
            return
        alias_key = alias_text.casefold()
        if alias_key not in entity_alias_to_display:
            entity_alias_to_display[alias_key] = display_name
        if alias_key not in entity_alias_to_db:
            entity_alias_to_db[alias_key] = db_name

    def _resolve_entity_db_name(alias: Any) -> str:
        alias_text = _to_text(alias)
        if not alias_text:
            return ""
        return _to_text(entity_alias_to_db.get(alias_text.casefold()))

    def _reject(detail: str) -> bool:
        if strict:
            raise HTTPException(status_code=400, detail=detail)
        logger.warning("Skip invalid AEL core record: %s", detail)
        return False

    for idx, item in enumerate(entities):
        if not isinstance(item, dict):
            continue
        if _normalize_entity_kind_token(item.get("class_kind")) != "entity":
            continue
        display_name = _resolve_model_entity_name(item, fallback=f"entity_{idx + 1}")
        db_name = _to_text(item.get("source_table")) or _to_text(item.get("original_name")) or display_name
        if not display_name:
            continue
        for alias in (
            item.get("id"),
            display_name,
            item.get("name"),
            item.get("display_name_zh"),
            item.get("original_name"),
            item.get("source_table"),
        ):
            _register_entity_alias(alias, display_name=display_name, db_name=db_name)

    action_records: list[dict[str, Any]] = []
    event_records: list[dict[str, Any]] = []
    logic_records: list[dict[str, Any]] = []
    used_record_keys: set[str] = set()

    for idx, item in enumerate(entities):
        if not isinstance(item, dict):
            continue
        kind = _normalize_entity_kind_token(item.get("class_kind"))
        if kind not in {"action", "event", "logic"}:
            continue
        entity_id = _to_text(item.get("id")) or f"e{idx + 1}"
        event_original_name = item.get("original_name")
        if kind == "event":
            event_original_name_text = _to_text(event_original_name)
            if event_original_name_text in {
                "unstructured_data_event_core",
                "unstructured_data_action_core",
                "unstructured_data_logic_core",
            }:
                event_original_name = ""
        canonical_candidates = (
            (
                event_original_name,
                item.get("display_name_zh"),
                item.get("name"),
                entity_id,
            )
            if kind == "event"
            else (
                item.get("display_name_zh"),
                item.get("name"),
                item.get("original_name"),
                entity_id,
            )
        )
        entity_canonical_name = _resolve_canonical_entity_label(kind, *canonical_candidates) or entity_id
        entity_display_name = entity_canonical_name
        entity_label_name = entity_canonical_name
        if kind == "event":
            entity_display_name = (
                _resolve_canonical_entity_label(
                    kind,
                    item.get("display_name_zh"),
                    item.get("name"),
                    event_original_name,
                    entity_id,
                )
                or entity_canonical_name
            )
        elif kind == "action":
            entity_display_name = entity_label_name or entity_display_name
        entity_name = entity_display_name or entity_label_name or entity_id
        source_doc_id, source_doc_name = _resolve_entity_doc_metadata(item)
        record_key = f"{kind}:{entity_id}"

        if kind == "logic":
            title = _to_text(item.get("title")) or _to_text(item.get("logic_title")) or entity_name
            content = _to_text(item.get("content")) or _to_text(item.get("logic_content"))
            involved_entities = _normalize_unique_text_values(
                _parse_json_array_value(item.get("involved_entities"))
                or _parse_json_array_value(item.get("involved_entity_list"))
                or _split_text_values(item.get("involved_entities"))
                or _split_text_values(item.get("involved_entity_list"))
            )
            if not title:
                if not _reject(f"Invalid Logic core record [{entity_name}]: title is empty"):
                    continue
            if not content:
                if not _reject(f"Invalid Logic core record [{entity_name}]: content is empty"):
                    continue
            if not involved_entities:
                if not _reject(f"Invalid Logic core record [{entity_name}]: involved_entities is empty"):
                    continue
            invalid_entities = [name for name in involved_entities if not _resolve_entity_db_name(name)]
            if invalid_entities:
                if not _reject(f"Invalid Logic core record [{entity_name}]: unknown entity types: {', ' .join(invalid_entities)}"):
                    continue
            involved_entities_db: list[str] = []
            involved_seen: set[str] = set()
            for raw_name in involved_entities:
                db_name = _resolve_entity_db_name(raw_name) or _to_text(raw_name)
                if not db_name:
                    continue
                db_key = db_name.casefold()
                if db_key in involved_seen:
                    continue
                involved_seen.add(db_key)
                involved_entities_db.append(db_name)
            record_key = _build_logic_record_key(
                workspace_id=workspace_id,
                source_doc_id=source_doc_id,
                title=title,
                content=content,
                involved_entities=involved_entities_db,
            )
            dedup_counter = 2
            while record_key in used_record_keys:
                record_key = _build_logic_record_key(
                    workspace_id=workspace_id,
                    source_doc_id=source_doc_id,
                    title=title,
                    content=content,
                    involved_entities=involved_entities_db,
                    dedup_hint=f"{entity_id}:{dedup_counter}",
                )
                dedup_counter += 1
            used_record_keys.add(record_key)
            item["record_key"] = record_key
            logic_records.append(
                {
                    "record_key": record_key,
                    "record_name": entity_label_name,
                    "record_zh_name": entity_display_name,
                    "source_doc_id": source_doc_id,
                    "source_doc_name": source_doc_name,
                    "title": title,
                    "content": content,
                    "involved_entities": involved_entities_db,
            }
        )
            continue

        if kind == "action":
            agent = _to_text(item.get("agent"))
            target = _to_text(item.get("target"))
            purpose = _to_text(item.get("purpose"))
            manner = _to_text(item.get("manner"))
            implementation_code = _to_text(item.get("implementation_code"))
            raw_pairs = item.get("instance_pairs")
            if raw_pairs in (None, ""):
                raw_pairs = item.get("instance")
            if raw_pairs in (None, ""):
                raw_pairs = item.get("instance_pairs_json")
            resolved_agent_db = _resolve_entity_db_name(agent)
            resolved_target_db = _resolve_entity_db_name(target)
            agent_db = resolved_agent_db or agent
            target_db = resolved_target_db or target
            instance_pairs_raw = _normalize_action_instance_pairs(
                raw_pairs,
                agent_entity_type=agent,
                target_entity_type=target,
            )
            instance_pairs: list[dict[str, str]] = []
            pair_seen: set[str] = set()
            for pair in instance_pairs_raw:
                agent_value = _to_text(pair.get("agent"))
                target_value = _to_text(pair.get("target"))
                if not agent_value or not target_value:
                    continue
                marker = f"{agent_db.casefold()}::{target_db.casefold()}::{agent_value.casefold()}::{target_value.casefold()}"
                if marker in pair_seen:
                    continue
                pair_seen.add(marker)
                instance_pairs.append(
                    {
                        "agent_entity_type": agent_db,
                        "target_entity_type": target_db,
                        "agent": agent_value,
                        "target": target_value,
            }
        )
            if not agent:
                if not _reject(f"Invalid Action core record [{entity_name}]: agent is empty"):
                    continue
            if not target:
                if not _reject(f"Invalid Action core record [{entity_name}]: target is empty"):
                    continue
            if not purpose:
                if not _reject(f"Invalid Action core record [{entity_name}]: purpose is empty"):
                    continue
            if not manner:
                if not _reject(f"Invalid Action core record [{entity_name}]: manner is empty"):
                    continue
            if not implementation_code:
                if not _reject(f"Invalid Action core record [{entity_name}]: implementation_code is empty"):
                    continue
            if not instance_pairs:
                if not _reject(f"Invalid Action core record [{entity_name}]: instance is empty"):
                    continue
            missing_types: list[str] = []
            if not resolved_agent_db:
                missing_types.append(agent)
            if not resolved_target_db:
                missing_types.append(target)
            if missing_types:
                if not _reject(f"Invalid Action core record [{entity_name}]: unknown entity types: {', ' .join(missing_types)}"):
                    continue
            action_records.append(
                {
                    "record_key": record_key,
                    "record_name": entity_label_name,
                    "record_zh_name": entity_display_name,
                    "source_doc_id": source_doc_id,
                    "source_doc_name": source_doc_name,
                    "action_class": entity_label_name,
                    "action_name": entity_display_name,
                    "action_zh_name": entity_display_name,
                    "agent": agent_db,
                    "target": target_db,
                    "instance_pairs": instance_pairs,
                    "purpose": purpose,
                    "manner": manner,
                    "implementation_code": implementation_code,
            }
        )
            used_record_keys.add(record_key)
            item["record_key"] = record_key
            continue

        at_time = _to_text(item.get("at_time"))
        at_place = _to_text(item.get("at_place"))
        participant_entities = _normalize_event_participant_entities(item.get("has_participant_list"))
        if not participant_entities:
            participant_entities = _normalize_event_participant_entities(item.get("has_participant"))
        if not participant_entities:
            participant_entities = _normalize_event_participant_entities(item.get("participants"))
        invalid_participants = [name for name in participant_entities if not _resolve_entity_db_name(name)]
        if invalid_participants:
            if not _reject(f"Invalid Event core record [{entity_name}]: unknown participant entity types: {', ' .join(invalid_participants)}"):
                continue
        participant_entities_db: list[str] = []
        participant_seen: set[str] = set()
        for raw_name in participant_entities:
            db_name = _resolve_entity_db_name(raw_name) or _to_text(raw_name)
            if not db_name:
                continue
            db_key = db_name.casefold()
            if db_key in participant_seen:
                continue
            participant_seen.add(db_key)
            participant_entities_db.append(db_name)
        participant_entities = participant_entities_db
        has_participant = participant_entities[0] if participant_entities else ""
        has_result = _to_text(item.get("has_result"))
        has_precondition = _to_text(item.get("has_precondition"))
        raw_instance = item.get("instance_values")
        if raw_instance in (None, ""):
            raw_instance = item.get("instance")
        instance_maps = _normalize_event_instance_maps(
            raw_instance,
            participant_entity_types=participant_entities,
            alias_to_db_map=entity_alias_to_db,
        )
        if not instance_maps:
            legacy_values = _normalize_event_instance_values(
                raw_instance,
                participant_entity_type=has_participant,
            )
            if legacy_values and has_participant:
                instance_maps = [{has_participant: value} for value in legacy_values if _to_text(value)]
        instance_values = _flatten_event_instance_map_values(instance_maps)
        if not at_time:
            if not _reject(f"Invalid Event core record [{entity_name}]: at_time is empty"):
                continue
        if not participant_entities:
            if not _reject(f"Invalid Event core record [{entity_name}]: has_participant is empty"):
                continue
        if not has_result:
            if not _reject(f"Invalid Event core record [{entity_name}]: has_result is empty"):
                continue
        if not has_precondition:
            if not _reject(f"Invalid Event core record [{entity_name}]: has_precondition is empty"):
                continue
        if not instance_maps:
            if not _reject(f"Invalid Event core record [{entity_name}]: instance is empty"):
                continue
        event_records.append(
            {
                "record_key": record_key,
                "record_name": entity_label_name,
                "record_zh_name": entity_label_name,
                "source_doc_id": source_doc_id,
                "source_doc_name": source_doc_name,
                "event_class": entity_display_name,
                "event_zh_name": entity_display_name,
                "at_time": at_time,
                "at_place": at_place,
                "has_participant": has_participant,
                "has_participant_list": participant_entities,
                "has_result": has_result,
                "has_precondition": has_precondition,
                "instance_values": instance_values,
                "instance_maps": instance_maps,
            }
        )
        used_record_keys.add(record_key)
        item["record_key"] = record_key

    return {
        "actions": action_records,
        "events": event_records,
        "logic": logic_records,
    }


def _ensure_unstructured_action_event_logic_tables(db_conn: Any) -> None:
    db_conn.execute(
        text(
            f"""
            CREATE TABLE IF NOT EXISTS {UNSTRUCTURED_EVENT_CORE_TABLE} (
                id BIGSERIAL PRIMARY KEY,
                workspace_id BIGINT NOT NULL,
                version_id BIGINT DEFAULT NULL,
                model_version_key TEXT NOT NULL DEFAULT '',
                source_doc_id TEXT NOT NULL DEFAULT '',
                source_doc_name TEXT NOT NULL DEFAULT '',
                record_key TEXT NOT NULL,
                record_name TEXT NOT NULL DEFAULT '',
                record_zh_name TEXT NOT NULL DEFAULT '',
                event_class TEXT NOT NULL DEFAULT '',
                event_zh_name TEXT NOT NULL DEFAULT '',
                at_time TEXT NOT NULL DEFAULT '',
                at_place TEXT NOT NULL DEFAULT '',
                has_participant TEXT NOT NULL DEFAULT '',
                has_result TEXT NOT NULL DEFAULT '',
                has_precondition TEXT NOT NULL DEFAULT '',
                instance TEXT NOT NULL DEFAULT '',
                created_at TEXT NOT NULL DEFAULT '',
                updated_at TEXT NOT NULL DEFAULT ''
            )
            """
        )
    )
    db_conn.execute(
        text(
            f"""
            CREATE TABLE IF NOT EXISTS {UNSTRUCTURED_ACTION_CORE_TABLE} (
                id BIGSERIAL PRIMARY KEY,
                workspace_id BIGINT NOT NULL,
                version_id BIGINT DEFAULT NULL,
                model_version_key TEXT NOT NULL DEFAULT '',
                source_doc_id TEXT NOT NULL DEFAULT '',
                source_doc_name TEXT NOT NULL DEFAULT '',
                record_key TEXT NOT NULL,
                record_name TEXT NOT NULL DEFAULT '',
                record_zh_name TEXT NOT NULL DEFAULT '',
                action_class TEXT NOT NULL DEFAULT '',
                action_name TEXT NOT NULL DEFAULT '',
                action_zh_name TEXT NOT NULL DEFAULT '',
                agent TEXT NOT NULL DEFAULT '',
                target TEXT NOT NULL DEFAULT '',
                instance TEXT NOT NULL DEFAULT '',
                purpose TEXT NOT NULL DEFAULT '',
                manner TEXT NOT NULL DEFAULT '',
                implementation_code TEXT NOT NULL DEFAULT '',
                created_at TEXT NOT NULL DEFAULT '',
                updated_at TEXT NOT NULL DEFAULT ''
            )
            """
        )
    )
    db_conn.execute(
        text(
            f"""
            CREATE TABLE IF NOT EXISTS {UNSTRUCTURED_LOGIC_CORE_TABLE} (
                id BIGSERIAL PRIMARY KEY,
                workspace_id BIGINT NOT NULL,
                version_id BIGINT DEFAULT NULL,
                model_version_key TEXT NOT NULL DEFAULT '',
                source_doc_id TEXT NOT NULL DEFAULT '',
                source_doc_name TEXT NOT NULL DEFAULT '',
                record_key TEXT NOT NULL,
                record_name TEXT NOT NULL DEFAULT '',
                record_zh_name TEXT NOT NULL DEFAULT '',
                title TEXT NOT NULL DEFAULT '',
                content TEXT NOT NULL DEFAULT '',
                involved_entities TEXT NOT NULL DEFAULT '',
                created_at TEXT NOT NULL DEFAULT '',
                updated_at TEXT NOT NULL DEFAULT ''
            )
            """
        )
    )
    for table_name, columns in (
        (
            UNSTRUCTURED_EVENT_CORE_TABLE,
            (
                ("version_id", "BIGINT DEFAULT NULL"),
                ("model_version_key", "TEXT NOT NULL DEFAULT ''"),
                ("source_doc_id", "TEXT NOT NULL DEFAULT ''"),
                ("source_doc_name", "TEXT NOT NULL DEFAULT ''"),
                ("record_name", "TEXT NOT NULL DEFAULT ''"),
                ("record_zh_name", "TEXT NOT NULL DEFAULT ''"),
                ("event_class", "TEXT NOT NULL DEFAULT ''"),
                ("event_zh_name", "TEXT NOT NULL DEFAULT ''"),
                ("instance", "TEXT NOT NULL DEFAULT ''"),
                ("updated_at", "TEXT NOT NULL DEFAULT ''"),
            ),
        ),
        (
            UNSTRUCTURED_ACTION_CORE_TABLE,
            (
                ("version_id", "BIGINT DEFAULT NULL"),
                ("model_version_key", "TEXT NOT NULL DEFAULT ''"),
                ("source_doc_id", "TEXT NOT NULL DEFAULT ''"),
                ("source_doc_name", "TEXT NOT NULL DEFAULT ''"),
                ("record_name", "TEXT NOT NULL DEFAULT ''"),
                ("record_zh_name", "TEXT NOT NULL DEFAULT ''"),
                ("action_class", "TEXT NOT NULL DEFAULT ''"),
                ("action_name", "TEXT NOT NULL DEFAULT ''"),
                ("action_zh_name", "TEXT NOT NULL DEFAULT ''"),
                ("instance", "TEXT NOT NULL DEFAULT ''"),
                ("updated_at", "TEXT NOT NULL DEFAULT ''"),
            ),
        ),
        (
            UNSTRUCTURED_LOGIC_CORE_TABLE,
            (
                ("version_id", "BIGINT DEFAULT NULL"),
                ("model_version_key", "TEXT NOT NULL DEFAULT ''"),
                ("source_doc_id", "TEXT NOT NULL DEFAULT ''"),
                ("source_doc_name", "TEXT NOT NULL DEFAULT ''"),
                ("record_name", "TEXT NOT NULL DEFAULT ''"),
                ("record_zh_name", "TEXT NOT NULL DEFAULT ''"),
                ("updated_at", "TEXT NOT NULL DEFAULT ''"),
            ),
        ),
    ):
        for col_name, col_def in columns:
            db_conn.execute(text(f"ALTER TABLE {table_name} ADD COLUMN IF NOT EXISTS {col_name} {col_def}"))
        db_conn.execute(text(f"ALTER TABLE {table_name} ALTER COLUMN version_id DROP NOT NULL"))
        db_conn.execute(
            text(
                f"""
                CREATE INDEX IF NOT EXISTS idx_{table_name}_workspace_version
                ON {table_name}(workspace_id, version_id)
                """
            )
        )
        db_conn.execute(
            text(
                f"""
                CREATE UNIQUE INDEX IF NOT EXISTS idx_{table_name}_ws_ver_record
                ON {table_name}(workspace_id, version_id, record_key)
                """
            )
        )

    for table_name, drop_columns in (
        (
            UNSTRUCTURED_EVENT_CORE_TABLE,
            ("core_elements_json", "attributes_json"),
        ),
        (
            UNSTRUCTURED_ACTION_CORE_TABLE,
            ("instance_pairs_json", "core_elements_json", "attributes_json"),
        ),
        (
            UNSTRUCTURED_LOGIC_CORE_TABLE,
            ("involved_entities_json", "core_elements_json", "attributes_json"),
        ),
    ):
        for col_name in drop_columns:
            db_conn.execute(text(f"ALTER TABLE {table_name} DROP COLUMN IF EXISTS {col_name}"))


def _sync_draft_unstructured_action_event_logic_records_for_model(
    *,
    workspace_id: int,
    model_data: dict[str, Any],
    sync_entity_id: str = "",
    sync_entity_kind: str = "",
) -> None:
    normalized_sync_entity_id = _to_text(sync_entity_id)
    normalized_sync_kind = _normalize_entity_kind_token(sync_entity_kind)
    sync_single_entity = bool(
        normalized_sync_entity_id
        and normalized_sync_kind in {"action", "event", "logic"}
    )

    if sync_single_entity:
        entities = model_data.get("entities") if isinstance(model_data.get("entities"), list) else []
        base_entities = [
            item for item in entities
            if isinstance(item, dict) and _normalize_entity_kind_token(item.get("class_kind")) == "entity"
        ]
        target_entity = next(
            (
                item for item in entities
                if isinstance(item, dict)
                and _normalize_entity_kind_token(item.get("class_kind")) == normalized_sync_kind
                and _to_text(item.get("id")) == normalized_sync_entity_id
            ),
            None,
        )
        if not target_entity:
            return
        partial_model_data = {
            "entities": [*base_entities, target_entity],
            "relations": [],
        }
        records_by_kind = _collect_unstructured_core_records_from_model(
            partial_model_data,
            strict=True,
            workspace_id=int(workspace_id),
        )
        explicit_target_record_key = _to_text(target_entity.get("record_key")) if isinstance(target_entity, dict) else ""
    else:
        records_by_kind = _collect_unstructured_core_records_from_model(
            model_data,
            strict=False,
            workspace_id=int(workspace_id),
        )
        explicit_target_record_key = ""
    conn_payload = {
        "db_type": "postgresql",
        "host": _to_text(ONTOLOGY_DB_HOST) or "localhost",
        "port": int(ONTOLOGY_DB_PORT or 5432),
        "username": _to_text(ONTOLOGY_DB_USER),
        "password": _to_text(ONTOLOGY_DB_PASSWORD),
        "database_name": _to_text(UNSTRUCTURED_DATA_TARGET_DB_NAME) or "unstructured_data",
    }
    engine = create_engine(_build_url(conn_payload), pool_pre_ping=True)
    model_version_key = _extract_model_version_key(model_data)
    now = datetime.utcnow().isoformat()
    try:
        with engine.begin() as db_conn:
            _ensure_unstructured_action_event_logic_tables(db_conn)

            if sync_single_entity:
                record_keys: list[str] = [
                    f"action:{normalized_sync_entity_id}",
                    f"event:{normalized_sync_entity_id}",
                    f"logic:{normalized_sync_entity_id}",
                ]
                if explicit_target_record_key:
                    record_keys.append(explicit_target_record_key)
                for key in (
                    [_to_text(item.get("record_key")) for item in records_by_kind.get("events", [])]
                    + [_to_text(item.get("record_key")) for item in records_by_kind.get("actions", [])]
                    + [_to_text(item.get("record_key")) for item in records_by_kind.get("logic", [])]
                ):
                    if key:
                        record_keys.append(key)
                deduped_keys: list[str] = []
                seen_record_key: set[str] = set()
                for key in record_keys:
                    if not key:
                        continue
                    low_key = key.casefold()
                    if low_key in seen_record_key:
                        continue
                    seen_record_key.add(low_key)
                    deduped_keys.append(key)

                for table_name in (
                    UNSTRUCTURED_EVENT_CORE_TABLE,
                    UNSTRUCTURED_ACTION_CORE_TABLE,
                    UNSTRUCTURED_LOGIC_CORE_TABLE,
                ):
                    if not deduped_keys:
                        continue
                    record_key_placeholders = ", ".join(f":rk{i}" for i in range(len(deduped_keys)))
                    sql_params: dict[str, Any] = {"workspace_id": int(workspace_id)}
                    for idx, key in enumerate(deduped_keys):
                        sql_params[f"rk{idx}"] = key
                    db_conn.execute(
                        text(
                            f"""
                            DELETE FROM {table_name}
                            WHERE workspace_id = :workspace_id
                              AND (version_id IS NULL OR version_id = 0)
                              AND record_key IN ({record_key_placeholders})
                            """
                        ),
                        sql_params,
                    )
            else:
                for table_name in (
                    UNSTRUCTURED_EVENT_CORE_TABLE,
                    UNSTRUCTURED_ACTION_CORE_TABLE,
                    UNSTRUCTURED_LOGIC_CORE_TABLE,
                ):
                    db_conn.execute(
                        text(
                            f"""
                            DELETE FROM {table_name}
                            WHERE workspace_id = :workspace_id
                              AND (version_id IS NULL OR version_id = 0)
                            """
                        ),
                        {"workspace_id": int(workspace_id)},
                    )

            event_insert_sql = text(
                f"""
                INSERT INTO {UNSTRUCTURED_EVENT_CORE_TABLE} (
                    workspace_id, version_id, model_version_key, source_doc_id, source_doc_name,
                    record_key, record_name, record_zh_name, event_class, event_zh_name,
                    at_time, at_place, has_participant, has_result, has_precondition, instance,
                    created_at, updated_at
                ) VALUES (
                    :workspace_id, NULL, :model_version_key, :source_doc_id, :source_doc_name,
                    :record_key, :record_name, :record_zh_name, :event_class, :event_zh_name,
                    :at_time, :at_place, :has_participant, :has_result, :has_precondition, :instance,
                    :created_at, :updated_at
                )
                """
            )
            action_insert_sql = text(
                f"""
                INSERT INTO {UNSTRUCTURED_ACTION_CORE_TABLE} (
                    workspace_id, version_id, model_version_key, source_doc_id, source_doc_name,
                    record_key, record_name, record_zh_name, action_class, action_name, action_zh_name,
                    agent, target, instance, purpose, manner, implementation_code,
                    created_at, updated_at
                ) VALUES (
                    :workspace_id, NULL, :model_version_key, :source_doc_id, :source_doc_name,
                    :record_key, :record_name, :record_zh_name, :action_class, :action_name, :action_zh_name,
                    :agent, :target, :instance, :purpose, :manner, :implementation_code,
                    :created_at, :updated_at
                )
                """
            )
            logic_insert_sql = text(
                f"""
                INSERT INTO {UNSTRUCTURED_LOGIC_CORE_TABLE} (
                    workspace_id, version_id, model_version_key, source_doc_id, source_doc_name,
                    record_key, record_name, record_zh_name, title, content, involved_entities,
                    created_at, updated_at
                ) VALUES (
                    :workspace_id, NULL, :model_version_key, :source_doc_id, :source_doc_name,
                    :record_key, :record_name, :record_zh_name, :title, :content, :involved_entities,
                    :created_at, :updated_at
                )
                """
            )

            for item in records_by_kind.get("events", []):
                event_record_name = _normalize_entity_kind_label_suffix(
                    _to_text(item.get("record_name")) or _to_text(item.get("event_class")),
                    "event",
                )
                event_record_zh_name = _normalize_entity_kind_label_suffix(
                    _to_text(item.get("record_zh_name")) or _to_text(item.get("event_zh_name")) or event_record_name,
                    "event",
                )
                event_class = _normalize_entity_kind_label_suffix(
                    _to_text(item.get("event_class")) or event_record_name,
                    "event",
                )
                event_zh_name = _normalize_entity_kind_label_suffix(
                    _to_text(item.get("event_zh_name")) or event_record_zh_name or event_class,
                    "event",
                )
                participant_list = _normalize_event_participant_entities(item.get("has_participant_list"))
                if not participant_list:
                    participant_list = _normalize_event_participant_entities(item.get("has_participant"))

                instance_maps = _normalize_event_instance_maps(
                    item.get("instance_maps")
                    if item.get("instance_maps") not in (None, "")
                    else (
                        item.get("instance_values")
                        if item.get("instance_values") not in (None, "")
                        else item.get("instance")
                    ),
                    participant_entity_types=participant_list,
                )
                if not instance_maps and participant_list:
                    legacy_values = _normalize_unique_text_values(item.get("instance_values") or [])
                    if legacy_values:
                        instance_maps = [{participant_list[0]: value} for value in legacy_values if _to_text(value)]
                instance_values = _flatten_event_instance_map_values(instance_maps)
                instance_payload: list[Any] = instance_maps if instance_maps else instance_values
                db_conn.execute(
                    event_insert_sql,
                    {
                        "workspace_id": int(workspace_id),
                        "model_version_key": model_version_key,
                        "source_doc_id": _to_text(item.get("source_doc_id")),
                        "source_doc_name": _to_text(item.get("source_doc_name")),
                        "record_key": _to_text(item.get("record_key")),
                        "record_name": event_record_name,
                        "record_zh_name": event_record_zh_name,
                        "event_class": event_class,
                        "event_zh_name": event_zh_name,
                        "at_time": _to_text(item.get("at_time")),
                        "at_place": _to_text(item.get("at_place")),
                        "has_participant": json.dumps(participant_list, ensure_ascii=False),
                        "has_result": _to_text(item.get("has_result")),
                        "has_precondition": _to_text(item.get("has_precondition")),
                        "instance": json.dumps(instance_payload, ensure_ascii=False),
                        "created_at": now,
                        "updated_at": now,
                    },
                )

            for item in records_by_kind.get("actions", []):
                action_record_name = _normalize_entity_kind_label_suffix(
                    _to_text(item.get("record_name")) or _to_text(item.get("action_class")),
                    "action",
                )
                action_record_zh_name = _normalize_entity_kind_label_suffix(
                    _to_text(item.get("record_zh_name")) or _to_text(item.get("action_name")) or action_record_name,
                    "action",
                )
                action_class = _normalize_entity_kind_label_suffix(
                    _to_text(item.get("action_class")) or action_record_name,
                    "action",
                )
                action_name = _normalize_entity_kind_label_suffix(
                    _to_text(item.get("action_name")) or action_record_zh_name or action_class,
                    "action",
                )
                action_zh_name = _normalize_entity_kind_label_suffix(
                    _to_text(item.get("action_zh_name")) or action_name,
                    "action",
                )
                instance_pairs = item.get("instance_pairs") if isinstance(item.get("instance_pairs"), list) else []
                instance_json = json.dumps(instance_pairs, ensure_ascii=False)
                db_conn.execute(
                    action_insert_sql,
                    {
                        "workspace_id": int(workspace_id),
                        "model_version_key": model_version_key,
                        "source_doc_id": _to_text(item.get("source_doc_id")),
                        "source_doc_name": _to_text(item.get("source_doc_name")),
                        "record_key": _to_text(item.get("record_key")),
                        "record_name": action_record_name,
                        "record_zh_name": action_record_zh_name,
                        "action_class": action_class,
                        "action_name": action_name,
                        "action_zh_name": action_zh_name,
                        "agent": _to_text(item.get("agent")),
                        "target": _to_text(item.get("target")),
                        "instance": instance_json,
                        "purpose": _to_text(item.get("purpose")),
                        "manner": _to_text(item.get("manner")),
                        "implementation_code": _to_text(item.get("implementation_code")),
                        "created_at": now,
                        "updated_at": now,
                    },
                )

            for item in records_by_kind.get("logic", []):
                involved_entities = item.get("involved_entities") if isinstance(item.get("involved_entities"), list) else []
                involved_json = json.dumps(involved_entities, ensure_ascii=False)
                db_conn.execute(
                    logic_insert_sql,
                    {
                        "workspace_id": int(workspace_id),
                        "model_version_key": model_version_key,
                        "source_doc_id": _to_text(item.get("source_doc_id")),
                        "source_doc_name": _to_text(item.get("source_doc_name")),
                        "record_key": _to_text(item.get("record_key")),
                        "record_name": _to_text(item.get("record_name")),
                        "record_zh_name": _to_text(item.get("record_zh_name")),
                        "title": _to_text(item.get("title")),
                        "content": _to_text(item.get("content")),
                        "involved_entities": involved_json,
                        "created_at": now,
                        "updated_at": now,
                    },
                )
    except SQLAlchemyError as exc:
        raise HTTPException(status_code=500, detail=f"同步Action/Event/Logic草稿记录失败: {exc}") from exc
    finally:
        engine.dispose()


def _sync_draft_unstructured_entity_core_records_for_model(
    *,
    workspace_id: int,
    model_data: dict[str, Any],
) -> None:
    conn_payload = {
        "db_type": "postgresql",
        "host": _to_text(ONTOLOGY_DB_HOST) or "localhost",
        "port": int(ONTOLOGY_DB_PORT or 5432),
        "username": _to_text(ONTOLOGY_DB_USER),
        "password": _to_text(ONTOLOGY_DB_PASSWORD),
        "database_name": _to_text(UNSTRUCTURED_DATA_TARGET_DB_NAME) or "unstructured_data",
    }
    engine = create_engine(_build_url(conn_payload), pool_pre_ping=True)
    keep_entity_names = sorted(_collect_md_entity_type_names_from_model(model_data))
    try:
        with engine.begin() as db_conn:
            inspector_obj = inspect(engine)
            table_map = {str(name).casefold(): str(name) for name in inspector_obj.get_table_names()}
            actual_table = table_map.get(UNSTRUCTURED_ENTITY_CORE_TABLE.casefold())
            if not actual_table:
                return
            cols = inspector_obj.get_columns(actual_table) or []
            column_lookup = {
                _to_text(item.get("name")).casefold(): _to_text(item.get("name"))
                for item in cols
                if isinstance(item, dict) and _to_text(item.get("name"))
            }

            workspace_col = column_lookup.get("workspace_id")
            version_col = column_lookup.get("version_id")
            if not workspace_col or not version_col:
                return
            name_col = (
                column_lookup.get("entity_type")
                or column_lookup.get("record_name")
                or column_lookup.get("canonical_name")
            )
            if not name_col:
                return
            quoted_table = _quote_pg_identifier(actual_table)
            quoted_workspace = _quote_pg_identifier(workspace_col)
            quoted_version = _quote_pg_identifier(version_col)
            quoted_name = _quote_pg_identifier(name_col)
            params: dict[str, Any] = {"workspace_id": int(workspace_id)}
            if keep_entity_names:
                bind_names: list[str] = []
                for idx, entity_name in enumerate(keep_entity_names):
                    bind_name = f"n{idx}"
                    bind_names.append(f":{bind_name}")
                    params[bind_name] = entity_name
                db_conn.execute(
                    text(
                        f"""
                        DELETE FROM {quoted_table}
                        WHERE {quoted_workspace} = :workspace_id
                          AND ({quoted_version} IS NULL OR {quoted_version} = 0)
                          AND {quoted_name} NOT IN ({", ".join(bind_names)})
                        """
                    ),
                    params,
                )
            else:
                db_conn.execute(
                    text(
                        f"""
                        DELETE FROM {quoted_table}
                        WHERE {quoted_workspace} = :workspace_id
                          AND ({quoted_version} IS NULL OR {quoted_version} = 0)
                        """
                    ),
                    params,
                )
    except SQLAlchemyError as exc:
        raise HTTPException(status_code=500, detail=f"同步{UNSTRUCTURED_ENTITY_CORE_TABLE}草稿记录失败: {exc}") from exc
    finally:
        engine.dispose()


def _find_unstructured_core_draft_row(
    *,
    db_conn: Any,
    inspector_obj: Any,
    workspace_id: int,
    kind: str,
    entity_id: str,
    entity_name: str,
    entity_names: list[str] | None = None,
) -> dict[str, Any] | None:
    kind_key = _normalize_entity_kind_token(kind)
    table_by_kind = {
        "action": UNSTRUCTURED_ACTION_CORE_TABLE,
        "event": UNSTRUCTURED_EVENT_CORE_TABLE,
        "logic": UNSTRUCTURED_LOGIC_CORE_TABLE,
    }
    table_aliases_by_kind: dict[str, tuple[str, ...]] = {
        "action": (UNSTRUCTURED_ACTION_CORE_TABLE, "unstructured_data_actions"),
        "event": (UNSTRUCTURED_EVENT_CORE_TABLE, "unstructured_data_events"),
        "logic": (UNSTRUCTURED_LOGIC_CORE_TABLE, "unstructured_data_logic"),
    }
    logical_table = table_by_kind.get(kind_key)
    if not logical_table:
        return None

    table_lookup = {str(name).casefold(): str(name) for name in inspector_obj.get_table_names()}
    actual_table = ""
    for candidate in table_aliases_by_kind.get(kind_key, (logical_table,)):
        actual_table = table_lookup.get(candidate.casefold()) or ""
        if actual_table:
            break
    if not actual_table:
        return None

    cols = inspector_obj.get_columns(actual_table) or []
    column_lookup = {
        _to_text(item.get("name")).casefold(): _to_text(item.get("name"))
        for item in cols
        if isinstance(item, dict) and _to_text(item.get("name"))
    }
    workspace_col = column_lookup.get("workspace_id")
    if not workspace_col:
        return None
    version_col = column_lookup.get("version_id")
    record_key_col = column_lookup.get("record_key")
    id_col = column_lookup.get("id")
    updated_col = column_lookup.get("updated_at") or column_lookup.get("created_at")

    search_name_columns_by_kind: dict[str, tuple[str, ...]] = {
        "action": ("record_name", "record_zh_name", "action_class", "action_name", "action_zh_name"),
        "event": ("record_name", "record_zh_name", "event_class", "event_zh_name"),
        "logic": ("record_name", "record_zh_name", "title"),
    }
    search_name_columns: list[str] = []
    seen_name_cols: set[str] = set()
    for col_key in search_name_columns_by_kind.get(kind_key, ("record_name", "record_zh_name")):
        actual_col = column_lookup.get(col_key.casefold())
        if not actual_col:
            continue
        marker = actual_col.casefold()
        if marker in seen_name_cols:
            continue
        seen_name_cols.add(marker)
        search_name_columns.append(actual_col)

    where_clauses = [f"{_quote_pg_identifier(workspace_col)} = :workspace_id"]
    if version_col:
        quoted_version_col = _quote_pg_identifier(version_col)
        where_clauses.append(f"({quoted_version_col} IS NULL OR {quoted_version_col} = 0)")

    match_clauses: list[str] = []
    params: dict[str, Any] = {"workspace_id": int(workspace_id)}
    record_key = ""
    if entity_id and record_key_col:
        record_key = f"{kind_key}:{entity_id}"
        params["record_key"] = record_key
        match_clauses.append(f"{_quote_pg_identifier(record_key_col)} = :record_key")

    normalized_name_candidates = _build_entity_name_candidates(
        kind_key,
        *(entity_names or []),
        entity_name,
    )
    if normalized_name_candidates:
        for idx, name_candidate in enumerate(normalized_name_candidates):
            bind_name = f"entity_name_{idx}"
            params[bind_name] = name_candidate
            for col_name in search_name_columns:
                match_clauses.append(f"{_quote_pg_identifier(col_name)} = :{bind_name}")

    if not match_clauses:
        return None

    where_clauses.append(f"({' OR '.join(match_clauses)})")

    order_clauses: list[str] = []
    if record_key and record_key_col:
        order_clauses.append(
            f"CASE WHEN {_quote_pg_identifier(record_key_col)} = :record_key THEN 0 ELSE 1 END"
        )
    if entity_name and search_name_columns:
        name_match_parts: list[str] = []
        for key in params.keys():
            if not key.startswith("entity_name_"):
                continue
            for col_name in search_name_columns:
                name_match_parts.append(f"{_quote_pg_identifier(col_name)} = :{key}")
        if name_match_parts:
            order_clauses.append(f"CASE WHEN {' OR '.join(name_match_parts)} THEN 0 ELSE 1 END")
    if updated_col:
        order_clauses.append(f"{_quote_pg_identifier(updated_col)} DESC")
    if id_col:
        order_clauses.append(f"{_quote_pg_identifier(id_col)} DESC")

    order_sql = ", ".join(order_clauses) if order_clauses else "1"
    sql = text(
        f"""
        SELECT *
        FROM {_quote_pg_identifier(actual_table)}
        WHERE {' AND '.join(where_clauses)}
        ORDER BY {order_sql}
        LIMIT 1
        """
    )
    row = db_conn.execute(sql, params).mappings().first()
    return dict(row) if row else None


def _normalize_unstructured_core_detail_row(kind: str, row: dict[str, Any]) -> dict[str, Any]:
    kind_key = _normalize_entity_kind_token(kind)
    core_elements = _parse_json_object_value(row.get("core_elements_json"))
    attributes = _parse_json_object_value(row.get("attributes_json"))

    if kind_key == "action":
        agent = _pick_first_text(
            row.get("agent"),
            row.get("actor"),
            core_elements.get("has_agent"),
            core_elements.get("agent"),
            core_elements.get("actor"),
            attributes.get("agent"),
            attributes.get("actionAgent"),
            attributes.get("actor"),
        )
        target = _pick_first_text(
            row.get("target"),
            core_elements.get("has_target"),
            core_elements.get("target"),
            attributes.get("target"),
            attributes.get("actionTarget"),
        )
        purpose = _pick_first_text(
            row.get("purpose"),
            core_elements.get("has_purpose"),
            core_elements.get("purpose"),
            attributes.get("purpose"),
            attributes.get("actionPurpose"),
        )
        manner = _pick_first_text(
            row.get("manner"),
            core_elements.get("has_manner"),
            core_elements.get("manner"),
            attributes.get("manner"),
            attributes.get("actionManner"),
        )
        implementation_code = _pick_first_text(
            row.get("implementation_code"),
            attributes.get("implementation_code"),
            attributes.get("actionImplementationCode"),
            core_elements.get("implementation_code"),
        )
        instance_raw = row.get("instance_pairs_json")
        if instance_raw in (None, ""):
            instance_raw = row.get("instance")
        if instance_raw in (None, ""):
            instance_raw = attributes.get("instance_pairs")
        if instance_raw in (None, ""):
            instance_raw = attributes.get("actionInstance")
        if instance_raw in (None, ""):
            instance_raw = core_elements.get("has_instance")
        if instance_raw in (None, ""):
            instance_raw = core_elements.get("instance")
        instance_pairs = _normalize_action_instance_pairs(
            instance_raw,
            agent_entity_type=agent,
            target_entity_type=target,
        )
        return {
            "kind": "action",
            "record_key": _to_text(row.get("record_key")),
            "record_name": _pick_first_text(
                row.get("record_name"),
                row.get("record_zh_name"),
                row.get("action_name"),
                row.get("action_class"),
            ),
            "data": {
                "agent": agent,
                "target": target,
                "purpose": purpose,
                "manner": manner,
                "implementation_code": implementation_code,
                "instance_pairs": instance_pairs,
                "instance": instance_pairs,
            }
        }

    if kind_key == "event":
        participant_raw = row.get("has_participant")
        if participant_raw in (None, ""):
            participant_raw = core_elements.get("has_participant")
        if participant_raw in (None, ""):
            participant_raw = (
                attributes.get("has_participant")
                or attributes.get("eventHasParticipant")
                or attributes.get("participants")
            )
        participant_values = _normalize_event_participant_entities(participant_raw)
        has_participant_primary = participant_values[0] if participant_values else _pick_first_text(participant_raw)

        instance_raw = row.get("instance")
        if instance_raw in (None, ""):
            instance_raw = attributes.get("instance_maps")
        if instance_raw in (None, ""):
            instance_raw = attributes.get("instance_values")
        if instance_raw in (None, ""):
            instance_raw = attributes.get("eventInstance")
        if instance_raw in (None, ""):
            instance_raw = core_elements.get("instance")
        if instance_raw in (None, ""):
            instance_raw = core_elements.get("has_instance")
        instance_maps = _normalize_event_instance_maps(
            instance_raw,
            participant_entity_types=participant_values,
        )
        if not instance_maps and has_participant_primary:
            legacy_values = _normalize_event_instance_values(
                instance_raw,
                participant_entity_type=has_participant_primary,
            )
            if legacy_values:
                instance_maps = [{has_participant_primary: value} for value in legacy_values if _to_text(value)]
        return {
            "kind": "event",
            "record_key": _to_text(row.get("record_key")),
            "record_name": _pick_first_text(
                row.get("record_name"),
                row.get("record_zh_name"),
                row.get("event_class"),
                row.get("event_zh_name"),
            ),
            "data": {
                "at_time": _pick_first_text(
                    row.get("at_time"),
                    row.get("atTime"),
                    core_elements.get("at_time"),
                    core_elements.get("atTime"),
                    attributes.get("at_time"),
                    attributes.get("atTime"),
                    attributes.get("eventAtTime"),
                ),
                "at_place": _pick_first_text(
                    row.get("at_place"),
                    row.get("atPlace"),
                    core_elements.get("at_place"),
                    core_elements.get("atPlace"),
                    attributes.get("at_place"),
                    attributes.get("atPlace"),
                    attributes.get("eventAtPlace"),
                ),
                "has_participant": participant_values,
                "has_participant_list": participant_values,
                "has_participant_primary": has_participant_primary,
                "has_result": _pick_first_text(
                    row.get("has_result"),
                    core_elements.get("has_result"),
                    core_elements.get("hasResult"),
                    attributes.get("has_result"),
                    attributes.get("hasResult"),
                    attributes.get("eventHasResult"),
                ),
                "has_precondition": _pick_first_text(
                    row.get("has_precondition"),
                    core_elements.get("has_precondition"),
                    core_elements.get("hasPrecondition"),
                    attributes.get("has_precondition"),
                    attributes.get("hasPrecondition"),
                    attributes.get("eventHasPrecondition"),
                ),
                "instance_values": instance_maps,
                "instance_maps": instance_maps,
                "instance": instance_maps,
            }
        }

    involved_raw = row.get("involved_entities")
    if involved_raw in (None, ""):
        involved_raw = row.get("involved_entities_json")
    if involved_raw in (None, ""):
        involved_raw = core_elements.get("involved_entities")
    if involved_raw in (None, ""):
        involved_raw = attributes.get("involved_entities")
    involved_entities = _normalize_unique_text_values(
        _parse_json_array_value(involved_raw) or _split_text_values(involved_raw)
    )
    return {
        "kind": "logic",
        "record_key": _to_text(row.get("record_key")),
        "record_name": _pick_first_text(
            row.get("record_name"),
            row.get("record_zh_name"),
            row.get("title"),
        ),
        "data": {
            "title": _pick_first_text(
                row.get("title"),
                attributes.get("logic_title"),
                row.get("record_name"),
                row.get("record_zh_name"),
            ),
            "content": _pick_first_text(
                row.get("content"),
                attributes.get("logic_content"),
            ),
            "involved_entities": involved_entities,
        },
    }


def _load_draft_unstructured_core_detail(
    *,
    workspace_id: int,
    kind: str,
    entity_id: str,
    entity_name: str,
    entity_names: list[str] | None = None,
) -> dict[str, Any] | None:
    kind_key = _normalize_entity_kind_token(kind)
    if kind_key not in {"action", "event", "logic"}:
        return None

    conn_payload = {
        "db_type": "postgresql",
        "host": _to_text(ONTOLOGY_DB_HOST) or "localhost",
        "port": int(ONTOLOGY_DB_PORT or 5432),
        "username": _to_text(ONTOLOGY_DB_USER),
        "password": _to_text(ONTOLOGY_DB_PASSWORD),
        "database_name": _to_text(UNSTRUCTURED_DATA_TARGET_DB_NAME) or "unstructured_data",
    }
    engine = create_engine(_build_url(conn_payload), pool_pre_ping=True)
    try:
        with engine.begin() as db_conn:
            inspector_obj = inspect(engine)
            row = _find_unstructured_core_draft_row(
                db_conn=db_conn,
                inspector_obj=inspector_obj,
                workspace_id=workspace_id,
                kind=kind_key,
                entity_id=entity_id,
                entity_name=entity_name,
                entity_names=entity_names,
            )
            if not row:
                return None
            return _normalize_unstructured_core_detail_row(kind_key, row)
    except SQLAlchemyError as exc:
        raise HTTPException(status_code=500, detail=f"读取{kind_key}草稿详情记录失败: {exc}") from exc
    finally:
        engine.dispose()


def _hydrate_model_with_draft_unstructured_core_details(
    *,
    workspace_id: int,
    model_data: dict[str, Any] | None,
) -> dict[str, Any]:
    if not isinstance(model_data, dict):
        return model_data or {}

    entities = model_data.get("entities")
    if not isinstance(entities, list) or not entities:
        return dict(model_data)

    hydrated_entities: list[dict[str, Any]] = []
    changed = False
    for entity in entities:
        if not isinstance(entity, dict):
            hydrated_entities.append(entity)
            continue

        class_kind = _normalize_entity_kind_token(entity.get("class_kind"))
        if class_kind not in {"action", "event", "logic"}:
            hydrated_entities.append(entity)
            continue

        entity_id = _to_text(entity.get("id"))
        entity_name = _pick_first_text(
            entity.get("name"),
            entity.get("display_name_zh"),
            entity.get("original_name"),
        )
        entity_names = _build_entity_name_candidates(
            class_kind,
            entity.get("name"),
            entity.get("display_name_zh"),
            entity.get("original_name"),
        )
        if not entity_id and not entity_name:
            hydrated_entities.append(entity)
            continue

        detail = _load_draft_unstructured_core_detail(
            workspace_id=workspace_id,
            kind=class_kind,
            entity_id=entity_id,
            entity_name=entity_name,
            entity_names=entity_names,
        )
        if not detail or not isinstance(detail.get("data"), dict):
            hydrated_entities.append(entity)
            continue

        merged = dict(entity)
        detail_data = detail["data"]
        merged["record_key"] = _to_text(detail.get("record_key")) or _to_text(merged.get("record_key"))

        if class_kind == "action":
            instance_pairs = detail_data.get("instance_pairs")
            if isinstance(instance_pairs, list):
                merged["instance_pairs"] = instance_pairs
                merged["instance"] = instance_pairs
            for field_name in ("agent", "target", "purpose", "manner", "implementation_code"):
                detail_value = detail_data.get(field_name)
                if detail_value not in (None, ""):
                    merged[field_name] = detail_value
        elif class_kind == "event":
            instance_values = detail_data.get("instance_values") or detail_data.get("instance_maps")
            if isinstance(instance_values, list):
                merged["instance_values"] = instance_values
                merged["instance_maps"] = instance_values
                merged["instance"] = instance_values
            participant_values = detail_data.get("has_participant_list") or detail_data.get("has_participant")
            if isinstance(participant_values, list) and participant_values:
                merged["has_participant"] = participant_values
                merged["has_participant_list"] = participant_values
            for field_name in ("at_time", "at_place", "has_result", "has_precondition"):
                detail_value = detail_data.get(field_name)
                if detail_value not in (None, ""):
                    merged[field_name] = detail_value
        else:
            involved_entities = detail_data.get("involved_entities")
            if isinstance(involved_entities, list):
                merged["involved_entities"] = involved_entities
            for source_field, target_field in (("title", "title"), ("content", "content")):
                detail_value = detail_data.get(source_field)
                if detail_value not in (None, ""):
                    merged[target_field] = detail_value
                    if source_field == "title":
                        merged["logic_title"] = detail_value
                    if source_field == "content":
                        merged["logic_content"] = detail_value

        if merged != entity:
            changed = True
        hydrated_entities.append(merged)

    if not changed:
        return dict(model_data)

    result = dict(model_data)
    result["entities"] = hydrated_entities
    return result


def _count_draft_unstructured_ael_rows(*, workspace_id: int) -> int:
    conn_payload = {
        "db_type": "postgresql",
        "host": _to_text(ONTOLOGY_DB_HOST) or "localhost",
        "port": int(ONTOLOGY_DB_PORT or 5432),
        "username": _to_text(ONTOLOGY_DB_USER),
        "password": _to_text(ONTOLOGY_DB_PASSWORD),
        "database_name": _to_text(UNSTRUCTURED_DATA_TARGET_DB_NAME) or "unstructured_data",
    }
    engine = create_engine(_build_url(conn_payload), pool_pre_ping=True)
    total = 0
    try:
        with engine.begin() as db_conn:
            inspector_obj = inspect(engine)
            table_map = {str(name).casefold(): str(name) for name in inspector_obj.get_table_names()}
            for logical_table in (
                UNSTRUCTURED_EVENT_CORE_TABLE,
                UNSTRUCTURED_ACTION_CORE_TABLE,
                UNSTRUCTURED_LOGIC_CORE_TABLE,
            ):
                actual_table = table_map.get(logical_table.casefold())
                if not actual_table:
                    continue
                cols = inspector_obj.get_columns(actual_table) or []
                column_lookup = {
                    _to_text(item.get("name")).casefold(): _to_text(item.get("name"))
                    for item in cols
                    if isinstance(item, dict) and _to_text(item.get("name"))
                }
                
                workspace_col = column_lookup.get("workspace_id")
                version_col = column_lookup.get("version_id")
                if not workspace_col or not version_col:
                    continue
                count_value = db_conn.execute(
                    text(
                        f"""
                        SELECT COUNT(*)
                        FROM {_quote_pg_identifier(actual_table)}
                        WHERE {_quote_pg_identifier(workspace_col)} = :workspace_id
                          AND ({_quote_pg_identifier(version_col)} IS NULL OR {_quote_pg_identifier(version_col)} = 0)
                        """
                    ),
                    {"workspace_id": int(workspace_id)},
                ).scalar()
                total += int(count_value or 0)
        return total
    except SQLAlchemyError as exc:
        raise HTTPException(status_code=500, detail=f"统计Action/Event/Logic草稿记录失败: {exc}") from exc
    finally:
        engine.dispose()


def _materialize_unstructured_records_for_version(
    *,
    workspace_id: int,
    version_id: int,
    model_data: dict[str, Any],
) -> None:
    conn_payload = {
        "db_type": "postgresql",
        "host": _to_text(ONTOLOGY_DB_HOST) or "localhost",
        "port": int(ONTOLOGY_DB_PORT or 5432),
        "username": _to_text(ONTOLOGY_DB_USER),
        "password": _to_text(ONTOLOGY_DB_PASSWORD),
        "database_name": _to_text(UNSTRUCTURED_DATA_TARGET_DB_NAME) or "unstructured_data",
    }
    engine = create_engine(_build_url(conn_payload), pool_pre_ping=True)
    model_version_key = _extract_model_version_key(model_data)
    version_scope_key = f"{model_version_key}::v{int(version_id)}" if model_version_key else f"v{int(version_id)}"
    workspace_scope_id = int(workspace_id)
    version_scope_id = max(0, int(version_id))
    table_names = (
        UNSTRUCTURED_EVENT_CORE_TABLE,
        UNSTRUCTURED_ACTION_CORE_TABLE,
        UNSTRUCTURED_LOGIC_CORE_TABLE,
        UNSTRUCTURED_ENTITY_CORE_TABLE,
    )
    table_aliases: dict[str, tuple[str, ...]] = {
        UNSTRUCTURED_EVENT_CORE_TABLE: (
            UNSTRUCTURED_EVENT_CORE_TABLE,
            "unstructured_data_events",
        ),
        UNSTRUCTURED_ACTION_CORE_TABLE: (
            UNSTRUCTURED_ACTION_CORE_TABLE,
            "unstructured_data_actions",
        ),
        UNSTRUCTURED_LOGIC_CORE_TABLE: (
            UNSTRUCTURED_LOGIC_CORE_TABLE,
            "unstructured_data_logic",
        ),
        UNSTRUCTURED_ENTITY_CORE_TABLE: (
            UNSTRUCTURED_ENTITY_CORE_TABLE,
            "unstructured_data_entities",
        ),
    }

    try:
        with engine.begin() as db_conn:
            inspector_obj = inspect(engine)
            table_map = {str(name).casefold(): str(name) for name in inspector_obj.get_table_names()}

            for logical_table in table_names:
                candidates = table_aliases.get(logical_table, (logical_table,))
                actual_table = ""
                for candidate in candidates:
                    actual_table = table_map.get(candidate.casefold()) or ""
                    if actual_table:
                        break
                if not actual_table:
                    continue
                quoted_table = _quote_pg_identifier(actual_table)
                cols_raw = inspector_obj.get_columns(actual_table) or []
                cols = [
                    _to_text(item.get("name"))
                    for item in cols_raw
                    if isinstance(item, dict) and _to_text(item.get("name"))
                ]
                column_lookup = {col.casefold(): col for col in cols}
                workspace_col = column_lookup.get("workspace_id")
                version_col = column_lookup.get("version_id")
                if not workspace_col or not version_col:
                    continue
                quoted_workspace_col = _quote_pg_identifier(workspace_col)
                quoted_version_col = _quote_pg_identifier(version_col)

                db_conn.execute(
                    text(
                        f"DELETE FROM {quoted_table} "
                        f"WHERE {quoted_workspace_col} = :workspace_id AND {quoted_version_col} = :version_id"
                    ),
                    {
                        "workspace_id": workspace_scope_id,
                        "version_id": version_scope_id,
                    },
                )

                source_where = (
                    f"{quoted_workspace_col} = :workspace_id "
                    f"AND ({quoted_version_col} IS NULL OR {quoted_version_col} = 0)"
                )
                query_params = {
                    "workspace_id": workspace_scope_id,
                    "version_id": version_scope_id,
                    "version_model_key": version_scope_key,
                }

                source_count = db_conn.execute(
                    text(f"SELECT COUNT(*) FROM {quoted_table} WHERE {source_where}"),
                    query_params,
                ).scalar()
                if int(source_count or 0) <= 0:
                    continue

                copy_columns = sorted([col for col in cols if col.casefold() != "id"])
                if not copy_columns:
                    continue
                quoted_insert_cols = ", ".join(_quote_pg_identifier(col) for col in copy_columns)
                select_exprs: list[str] = []
                for col in copy_columns:
                    if col.casefold() == "version_id":
                        select_exprs.append(":version_id AS " + _quote_pg_identifier(col))
                    elif col.casefold() == "model_version_key":
                        select_exprs.append(":version_model_key AS " + _quote_pg_identifier(col))
                    else:
                        select_exprs.append(_quote_pg_identifier(col))
                select_expr_sql = ", ".join(select_exprs)
                db_conn.execute(
                    text(
                        f"""
                        INSERT INTO {quoted_table} ({quoted_insert_cols})
                        SELECT {select_expr_sql}
                        FROM {quoted_table}
                        WHERE {source_where}
                        """
                    ),
                    query_params,
                )
                if logical_table == UNSTRUCTURED_ENTITY_CORE_TABLE:
                    copied_count = db_conn.execute(
                        text(
                            f"""
                            SELECT COUNT(*)
                            FROM {quoted_table}
                            WHERE {quoted_workspace_col} = :workspace_id
                              AND {quoted_version_col} = :version_id
                            """
                        ),
                        {
                            "workspace_id": workspace_scope_id,
                            "version_id": version_scope_id,
                        },
                    ).scalar()
                    if int(source_count or 0) > 0 and int(copied_count or 0) <= 0:
                        raise HTTPException(
                            status_code=500,
                            detail=f"{actual_table}版本数据复制失败: source={int(source_count or 0)} target=0",
                        )
    except SQLAlchemyError as exc:
        raise HTTPException(status_code=500, detail=f"绑定非结构化版本数据失败: {exc}") from exc
    finally:
        engine.dispose()


def _load_instantiation_context(workspace_id: int) -> dict[str, Any]:
    latest = fetch_one(
        """
        SELECT version_id, version_name, node_count, edge_count, deployed_at
        FROM ontology_deployments
        WHERE workspace_id = ?
        ORDER BY id DESC
        LIMIT 1
        """,
        (workspace_id,),
    )
    if not latest:
        return {
            "latest": None,
            "schema_entities": [],
            "schema_relations": [],
            "root_entity_id": "",
            "root_entity_name": "",
        }

    version_id = int(latest["version_id"])
    version_row = fetch_one(
        """
        SELECT data
        FROM ontology_versions
        WHERE id = ? AND workspace_id = ?
        """,
        (version_id, workspace_id),
    )
    model_data: dict[str, Any] = {}
    if version_row:
        try:
            parsed = json.loads(version_row["data"] or "{}")
            if isinstance(parsed, dict):
                model_data = parsed
        except Exception:
            model_data = {}
    schema = extract_schema_graph(model_data)
    return {
        "latest": latest,
        "schema_entities": schema.get("entities", []),
        "schema_relations": schema.get("relations", []),
        "root_entity_id": str(schema.get("root_entity_id") or ""),
        "root_entity_name": str(schema.get("root_entity_name") or ""),
    }


def _load_competency_question(workspace_id: int, question_id: int | None = None) -> dict[str, Any] | None:
    if question_id is not None:
        return fetch_one(
            """
            SELECT id, question, solution_clue
            FROM competency_questions
            WHERE id = ? AND workspace_id = ?
            """,
            (int(question_id), workspace_id),
        )
    return fetch_one(
        """
        SELECT id, question, solution_clue
        FROM competency_questions
        WHERE workspace_id = ?
        ORDER BY id DESC
        LIMIT 1
        """,
        (workspace_id,),
    )


def _validate_version_name(name: str) -> str:
    value = (name or "").strip()
    if not value:
        raise HTTPException(status_code=400, detail="版本名称不能为空")
    if len(value) > VERSION_NAME_MAX_LEN:
        raise HTTPException(status_code=400, detail=f"版本名称长度不能超过{VERSION_NAME_MAX_LEN}个字符")
    if not VERSION_NAME_PATTERN.fullmatch(value):
        raise HTTPException(
            status_code=400,
            detail="版本名称仅支持中文、英文、数字、空格、下划线(_)和短横线(-)，且必须以中文/英文/数字开头",
        )
    return value


def _ensure_doc_row(workspace_id: int) -> None:
    row = fetch_one("SELECT workspace_id FROM ontology_docs WHERE workspace_id = ?", (workspace_id,))
    if row:
        return
    execute(
        "INSERT OR IGNORE INTO ontology_docs (workspace_id, content, updated_at) VALUES (?, '', ?)",
        (workspace_id, datetime.utcnow().isoformat()),
    )


@router.get("/doc")
def get_doc(workspace_id: int | None = Query(default=None), current_user: dict[str, Any] = Depends(get_current_user)):
    ws_id = resolve_ws(current_user, workspace_id)
    _ensure_doc_row(ws_id)
    row = fetch_one("SELECT content FROM ontology_docs WHERE workspace_id = ?", (ws_id,))
    return {"content": row["content"] if row else ""}


@router.put("/doc")
def update_doc(payload: OntologyDocPayload, workspace_id: int | None = Query(default=None), current_user: dict[str, Any] = Depends(get_current_user)):
    ws_id = resolve_ws(current_user, workspace_id)
    _ensure_doc_row(ws_id)
    content = payload.content or ""
    updated_at = datetime.utcnow().isoformat()
    execute(
        "UPDATE ontology_docs SET content = ?, updated_at = ? WHERE workspace_id = ?",
        (content, updated_at, ws_id),
    )
    return {"content": content}


@router.get("/config")
def get_config():
    return ONTOLOGY_CONFIG


@router.get("/entity-binding/options")
def get_entity_binding_options(
    workspace_id: int | None = Query(default=None),
    current_user: dict[str, Any] = Depends(get_current_user),
):
    ws_id = resolve_ws(current_user, workspace_id)
    return {
        "tables": _load_workspace_table_candidates(ws_id),
        "markdown_docs": _load_workspace_markdown_docs(ws_id),
    }


@router.get("/entity-core/detail")
def get_entity_core_detail(
    kind: str = Query(..., description="action/event/logic"),
    entity_id: str | None = Query(default=None),
    entity_name: str | None = Query(default=None),
    workspace_id: int | None = Query(default=None),
    current_user: dict[str, Any] = Depends(get_current_user),
):
    ws_id = resolve_ws(current_user, workspace_id)
    normalized_kind = _normalize_entity_kind_token(kind)
    if normalized_kind not in {"action", "event", "logic"}:
        raise HTTPException(status_code=400, detail="kind仅支持action/event/logic")

    normalized_entity_id = _to_text(entity_id)
    normalized_entity_name = _to_text(entity_name)
    if not normalized_entity_id and not normalized_entity_name:
        raise HTTPException(status_code=400, detail="entity_id和entity_name必须提供一个")

    detail = _load_draft_unstructured_core_detail(
        workspace_id=ws_id,
        kind=normalized_kind,
        entity_id=normalized_entity_id,
        entity_name=normalized_entity_name,
    )
    if not detail:
        raise HTTPException(status_code=404, detail="未找到对应的草稿详情记录")
    return detail


@router.post("/entity-binding/extract-md")
async def extract_entity_from_markdown(
    payload: OntologyMdEntityExtractPayload,
    workspace_id: int | None = Query(default=None),
    version_id: int | None = Query(default=None),
    current_user: dict[str, Any] = Depends(get_current_user),
):
    ws_id = resolve_ws(current_user, workspace_id)
    entity_name = _to_text(payload.entity_name)
    if not entity_name:
        raise HTTPException(status_code=400, detail="Entity name must not be empty")

    source_doc_ids = [int(item) for item in payload.source_doc_ids if int(item) > 0]
    if not source_doc_ids:
        raise HTTPException(status_code=400, detail="At least one .md document must be selected")
    ordered_doc_ids = list(dict.fromkeys(source_doc_ids))

    instance_names = _normalize_string_list(
        payload.instance_names,
        label="实例名称",
        max_count=MAX_EXTRACTION_INSTANCE_COUNT,
        allow_empty=True,
    )
    attributes = _normalize_string_list(
        payload.attributes,
        label="属性",
        max_count=MAX_EXTRACTION_ATTRIBUTE_COUNT,
    )
    attribute_descriptions = _normalize_attribute_descriptions(
        payload.attribute_descriptions,
        attributes=attributes,
    )
    docs = _load_workspace_markdown_contents(ws_id, ordered_doc_ids)

    extraction_records = await _call_md_entity_extract_llm(
        user_id=int(current_user.get("user_id") or 0),
        entity_name=entity_name,
        instance_names=instance_names,
        attributes=attributes,
        attribute_descriptions=attribute_descriptions,
        docs=docs,
    )
    records_for_persist: list[dict[str, Any]] = []
    seen_instance_names: set[str] = set()
    for idx, record in enumerate(extraction_records, start=1):
        if not isinstance(record, dict):
            continue
        attrs = record.get("attributes") if isinstance(record.get("attributes"), dict) else {}
        instance_name = _to_text(record.get("instance_name")) or f"{entity_name}_{idx}"
        instance_key = instance_name.casefold()
        if instance_key in seen_instance_names:
            continue
        seen_instance_names.add(instance_key)
        records_for_persist.append(
            {
                "instance_name": instance_name,
                "attributes": attrs,
            }
        )
    if not records_for_persist:
        # Ensure md-bound entity type is persisted even when LLM extracts no concrete instances.
        records_for_persist.append(
            {
                "instance_name": entity_name,
                "attributes": {attr: "" for attr in attributes},
            }
        )
    version_scope_id: int | None = None
    if version_id is not None and int(version_id) > 0:
        version_scope_id = int(version_id)
    model_name = _to_text(get_effective_model_api_config(int(current_user.get("user_id") or 0)).get("model_name"))
    records_for_storage: list[dict[str, Any]] = list(records_for_persist)
    if len(records_for_persist) > 1:
        records_for_storage = [
            {
                "instance_name": [item.get("instance_name") for item in records_for_persist],
                "attributes": [item.get("attributes") for item in records_for_persist],
            }
        ]
    saved_row_count = _persist_unstructured_entity_core_records(
        workspace_id=ws_id,
        entity_name=entity_name,
        model_name=model_name,
        docs=docs,
        records=records_for_storage,
        version_id=version_scope_id,
    )

    return {
        "workspace_id": ws_id,
        "version_id": version_scope_id,
        "entity_name": entity_name,
        "source_doc_ids": ordered_doc_ids,
        "attributes": attributes,
        "attribute_descriptions": attribute_descriptions,
        "saved_count": len(records_for_persist),
        "saved_row_count": int(saved_row_count),
        "records": records_for_persist,
    }


@router.get("/graph")
def get_graph(workspace_id: int | None = Query(default=None), current_user: dict[str, Any] = Depends(get_current_user)):
    ws_id = resolve_ws(current_user, workspace_id)
    row = fetch_one(
        """
        SELECT data
        FROM ontology_models
        WHERE workspace_id = ?
        ORDER BY updated_at DESC
        LIMIT 1
        """,
        (ws_id,),
    )
    if not row:
        return {"entities": [], "relations": []}
    try:
        data = json.loads(row["data"] or "{}")
    except Exception:
        data = {}
    entities = data.get("entities") if isinstance(data.get("entities"), list) else []
    relations = data.get("relations") if isinstance(data.get("relations"), list) else []
    return {"entities": entities, "relations": relations}


@router.get("/md-template")
async def get_md_template():
    """Download the simplified Markdown template for Ontology Import"""
    template_path = os.path.join(
        os.path.dirname(os.path.dirname(os.path.dirname(__file__))),
        "template_md",
        "ttl_user_template_zh.md",
    )
    if not os.path.exists(template_path):
        raise HTTPException(status_code=404, detail="Template not found")
    return FileResponse(template_path, filename="ttl_user_template_zh.md")


@router.get("/md-template-example")
async def get_md_template_example():
    """Download the example Markdown template for Ontology Import"""
    template_path = os.path.join(
        os.path.dirname(os.path.dirname(os.path.dirname(__file__))),
        "template_md",
        "ttl_user_example_zh.md",
    )
    if not os.path.exists(template_path):
        raise HTTPException(status_code=404, detail="Example template not found")
    return FileResponse(template_path, filename="ttl_user_example_zh.md")

@router.post("/import-md")
async def import_ontology_from_md(
    file: UploadFile = File(...),
):
    """Import ontology from the fixed Markdown template via code conversion."""
    if not file.filename.endswith(".md"):
        raise HTTPException(status_code=400, detail="Only .md files are supported")

    content = await file.read()
    try:
        markdown_text = content.decode("utf-8")
    except Exception:
        raise HTTPException(status_code=400, detail="Invalid UTF-8 encoding in file")

    try:
        ttl_content = convert_markdown_to_ttl(markdown_text)
        return {"ttl_content": ttl_content}
    except MarkdownTemplateConversionError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except Exception as exc:
        logger.exception("import_ontology_from_md failed")
        raise HTTPException(status_code=500, detail=f"Markdown transformation failed: {exc}") from exc


@router.post("/model", response_model=OntologyModelResponse)
def save_model(payload: OntologyModelRequest, workspace_id: int | None = Query(default=None), current_user: dict[str, Any] = Depends(get_current_user)):
    ws_id = resolve_ws(current_user, workspace_id)
    now = datetime.utcnow().isoformat()
    normalized_data = ensure_model_with_ttl(payload.data, filename_prefix="ontology_model")
    normalized_data = _enrich_model_with_imported_table_connections(ws_id, normalized_data)
    sync_entity_id = _to_text(getattr(payload, "sync_entity_id", ""))
    sync_entity_kind = _normalize_entity_kind_token(getattr(payload, "sync_entity_kind", ""))
    if sync_entity_id and sync_entity_kind in {"action", "event", "logic"}:
        _sync_draft_unstructured_action_event_logic_records_for_model(
            workspace_id=ws_id,
            model_data=normalized_data,
            sync_entity_id=sync_entity_id,
            sync_entity_kind=sync_entity_kind,
        )
    else:
        # Full model save/import should refresh draft A/E/L core rows (version_id NULL/0 scope).
        _sync_draft_unstructured_action_event_logic_records_for_model(
            workspace_id=ws_id,
            model_data=normalized_data,
        )
    _sync_draft_unstructured_entity_core_records_for_model(
        workspace_id=ws_id,
        model_data=normalized_data,
    )
    data_json = json.dumps(normalized_data, ensure_ascii=False)
    model_id = execute(
        "INSERT INTO ontology_models (workspace_id, name, data, created_at, updated_at) VALUES (?, ?, ?, ?, ?) RETURNING id",
        (ws_id, payload.name, data_json, now, now),
    )
    return {
        "id": model_id,
        "name": payload.name,
        "data": normalized_data,
        "created_at": now,
        "updated_at": now,
    }


@router.get("/model", response_model=OntologyModelResponse)
def get_latest_model(workspace_id: int | None = Query(default=None), current_user: dict[str, Any] = Depends(get_current_user)):
    ws_id = resolve_ws(current_user, workspace_id)
    row = fetch_one(
        """
        SELECT id, name, data, created_at, updated_at
        FROM ontology_models
        WHERE workspace_id = ?
        ORDER BY updated_at DESC
        LIMIT 1
        """,
        (ws_id,),
    )
    if not row:
        raise HTTPException(status_code=404, detail="No models found")
    model_data = _hydrate_model_with_draft_unstructured_core_details(
        workspace_id=ws_id,
        model_data=json.loads(row["data"]),
    )
    return {
        "id": row["id"],
        "name": row["name"],
        "data": model_data,
        "created_at": row["created_at"],
        "updated_at": row["updated_at"],
    }


@router.get("/model/{model_id}", response_model=OntologyModelResponse)
def get_model(model_id: int, workspace_id: int | None = Query(default=None), current_user: dict[str, Any] = Depends(get_current_user)):
    ws_id = resolve_ws(current_user, workspace_id)
    row = fetch_one(
        "SELECT id, name, data, created_at, updated_at FROM ontology_models WHERE id = ? AND workspace_id = ?",
        (model_id, ws_id),
    )
    if not row:
        raise HTTPException(status_code=404, detail="Model not found")
    model_data = _hydrate_model_with_draft_unstructured_core_details(
        workspace_id=ws_id,
        model_data=json.loads(row["data"]),
    )
    return {
        "id": row["id"],
        "name": row["name"],
        "data": model_data,
        "created_at": row["created_at"],
        "updated_at": row["updated_at"],
    }


@router.get("/models", response_model=OntologyModelListResponse)
def list_models(workspace_id: int | None = Query(default=None), current_user: dict[str, Any] = Depends(get_current_user)):
    ws_id = resolve_ws(current_user, workspace_id)
    rows = fetch_all(
        """
        SELECT id, name, data, created_at, updated_at
        FROM ontology_models
        WHERE workspace_id = ?
        ORDER BY updated_at DESC
        """,
        (ws_id,),
    )
    return {
        "models": [
            {
                "id": row["id"],
                "name": row["name"],
                "data": json.loads(row["data"]),
                "created_at": row["created_at"],
                "updated_at": row["updated_at"],
            }
            for row in rows
        ]
    }


@router.get("/versions", response_model=OntologyVersionListResponse)
def list_versions(workspace_id: int | None = Query(default=None), current_user: dict[str, Any] = Depends(get_current_user)):
    ws_id = resolve_ws(current_user, workspace_id)
    rows = fetch_all(
        """
        SELECT id, name, data, is_published, published_at, created_at
        FROM ontology_versions
        WHERE workspace_id = ?
        ORDER BY id DESC
        """,
        (ws_id,),
    )
    result_versions = []
    for row in rows:
        try:
            data = json.loads(row["data"])
        except Exception:
            logger.warning("list_versions: json.loads failed for version id=%s, using empty dict", row.get("id"))
            data = {}
        result_versions.append({
            "id": row["id"],
            "name": row["name"],
            "data": data,
            "is_published": bool(row["is_published"]),
            "published_at": row["published_at"],
            "created_at": row["created_at"],
        })
    return {"versions": result_versions}


@router.get("/versions/{version_id}", response_model=OntologyVersionResponse)
def get_version(version_id: int, workspace_id: int | None = Query(default=None), current_user: dict[str, Any] = Depends(get_current_user)):
    ws_id = resolve_ws(current_user, workspace_id)
    row = fetch_one(
        """
        SELECT id, name, data, is_published, published_at, created_at
        FROM ontology_versions
        WHERE id = ? AND workspace_id = ?
        """,
        (version_id, ws_id),
    )
    if not row:
        raise HTTPException(status_code=404, detail="Version not found")
    try:
        data = json.loads(row["data"])
    except Exception:
        logger.warning("get_version: json.loads failed for version id=%s, using empty dict", row.get("id"))
        data = {}
    return {
        "id": row["id"],
        "name": row["name"],
        "data": data,
        "is_published": bool(row["is_published"]),
        "published_at": row["published_at"],
        "created_at": row["created_at"],
    }


@router.post("/versions/publish", response_model=OntologyVersionResponse)
def publish_version(payload: OntologyVersionPublishRequest, workspace_id: int | None = Query(default=None), current_user: dict[str, Any] = Depends(get_current_user)):
    try:
        ws_id = resolve_ws(current_user, workspace_id)
        name = _validate_version_name(payload.name)

        now = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
        enriched_payload_data = _enrich_model_with_imported_table_connections(
            ws_id,
            payload.data if isinstance(payload.data, dict) else {},
        )
        normalized_data = ensure_model_with_ttl(
            enriched_payload_data,
            filename_prefix="ontology_version",
            ontology_metadata={"version_name": name, "published_at": now},
        )
        # Preserve extracted draft A/E/L records from ontology modeling run. Only fallback
        # to model-based sync when draft records are absent (e.g. direct TTL import path).
        if _count_draft_unstructured_ael_rows(workspace_id=ws_id) <= 0:
            _sync_draft_unstructured_action_event_logic_records_for_model(
                workspace_id=ws_id,
                model_data=normalized_data,
            )
        data_json = json.dumps(normalized_data, ensure_ascii=False)

        version_id = execute(
            """
            INSERT INTO ontology_versions (workspace_id, name, data, is_published, published_at, created_at)
            VALUES (?, ?, ?, 0, ?, ?)
            RETURNING id
            """,
            (ws_id, name, data_json, now, now),
        )
        normalized_data = ensure_model_with_ttl(
            normalized_data,
            filename_prefix="ontology_version",
            ontology_metadata={"version_id": int(version_id), "version_name": name, "published_at": now},
        )
        data_json = json.dumps(normalized_data, ensure_ascii=False)
        execute(
            "UPDATE ontology_versions SET data = ? WHERE id = ? AND workspace_id = ?",
            (data_json, int(version_id), ws_id),
        )
        try:
            _materialize_unstructured_records_for_version(
                workspace_id=ws_id,
                version_id=int(version_id),
                model_data=normalized_data,
            )
        except Exception:
            logger.exception("publish_version: _materialize_unstructured_records_for_version failed for version_id=%s, keeping version anyway", version_id)

        execute("UPDATE ontology_versions SET is_published = 0 WHERE workspace_id = ?", (ws_id,))
        execute(
            "UPDATE ontology_versions SET is_published = 1, published_at = ? WHERE id = ? AND workspace_id = ?",
            (now, int(version_id), ws_id),
        )

        return {
            "id": version_id,
            "name": name,
            "data": normalized_data,
            "is_published": True,
            "published_at": now,
            "created_at": now,
        }
    except Exception:
        logger.exception("publish_version failed")
        raise


@router.post("/export-ttl")
def export_model_ttl(payload: OntologyTtlExportPayload, workspace_id: int | None = Query(default=None), current_user: dict[str, Any] = Depends(get_current_user)):
    ws_id = resolve_ws(current_user, workspace_id)

    model_data: dict[str, Any] | None = None
    if isinstance(payload.data, dict):
        model_data = payload.data
    else:
        row = None
        if payload.model_id:
            row = fetch_one(
                "SELECT data FROM ontology_models WHERE id = ? AND workspace_id = ?",
                (int(payload.model_id), ws_id),
            )
        if row is None:
            row = fetch_one(
                """
                SELECT data
                FROM ontology_models
                WHERE workspace_id = ?
                ORDER BY updated_at DESC
                LIMIT 1
                """,
                (ws_id,),
            )
        if not row:
            raise HTTPException(status_code=404, detail="未找到可导出的本体模型")
        try:
            model_data = json.loads(row["data"] or "{}")
        except Exception:
            model_data = {}

    if not isinstance(model_data, dict):
        raise HTTPException(status_code=400, detail="模型数据格式不正确")

    model_data = _hydrate_model_with_draft_unstructured_core_details(
        workspace_id=ws_id,
        model_data=model_data,
    )
    normalized = ensure_model_with_ttl(model_data, filename_prefix="ontology_model")
    ttl_content = str(normalized.get("ttl_content") or "").strip()
    if not ttl_content:
        raise HTTPException(status_code=400, detail="当前模型缺少实体，无法导出TTL")

    filename = str(normalized.get("ttl_filename") or "").strip()
    if not filename:
        filename = f"ontology_model_{datetime.utcnow().strftime('%Y%m%d_%H%M%S')}.ttl"

    return {
        "filename": filename,
        "content": ttl_content,
        "format": "text/turtle",
    }


@router.delete("/versions/{version_id}")
def delete_version(version_id: int, workspace_id: int | None = Query(default=None), current_user: dict[str, Any] = Depends(get_current_user)):
    ws_id = resolve_ws(current_user, workspace_id)
    row = fetch_one(
        "SELECT id FROM ontology_versions WHERE id = ? AND workspace_id = ?",
        (version_id, ws_id),
    )
    if not row:
        raise HTTPException(status_code=404, detail="版本不存在")
    execute("DELETE FROM ontology_versions WHERE id = ? AND workspace_id = ?", (version_id, ws_id))
    return {"success": True, "deleted_id": version_id}


@router.post("/versions/{version_id}/rollback", response_model=OntologyModelResponse)
def rollback_version(version_id: int, workspace_id: int | None = Query(default=None), current_user: dict[str, Any] = Depends(get_current_user)):
    ws_id = resolve_ws(current_user, workspace_id)
    row = fetch_one(
        """
        SELECT id, name, data
        FROM ontology_versions
        WHERE id = ? AND workspace_id = ?
        """,
        (version_id, ws_id),
    )
    if not row:
        raise HTTPException(status_code=404, detail="Version not found")

    model_data = json.loads(row["data"])
    now = datetime.utcnow().isoformat()
    model_id = execute(
        "INSERT INTO ontology_models (workspace_id, name, data, created_at, updated_at) VALUES (?, ?, ?, ?, ?) RETURNING id",
        (
            ws_id,
            f"rollback-{row['name']}",
            row["data"],
            now,
            now,
        ),
    )

    return {
        "id": model_id,
        "name": f"rollback-{row['name']}",
        "data": model_data,
        "created_at": now,
        "updated_at": now,
    }


@router.post("/deploy", response_model=OntologyDeployResponse)
def deploy_version(payload: OntologyDeployRequest, workspace_id: int | None = Query(default=None), current_user: dict[str, Any] = Depends(get_current_user)):
    ws_id = resolve_ws(current_user, workspace_id)
    version_id = int(payload.version_id)
    row = fetch_one(
        """
        SELECT id, name, data
        FROM ontology_versions
        WHERE id = ? AND workspace_id = ?
        """,
        (version_id, ws_id),
    )
    if not row:
        raise HTTPException(status_code=404, detail="版本不存在")

    try:
        model_data = json.loads(row["data"] or "{}")
    except Exception:
        logger.warning("deploy_version: json.loads failed for version id=%s, using empty dict", row.get("id"))
        model_data = {}

    result = deploy_ontology_version_to_neo4j(
        workspace_id=ws_id,
        version_id=int(row["id"]),
        version_name=str(row["name"] or f"version-{row['id']}"),
        model_data=model_data if isinstance(model_data, dict) else {},
    )
    deployed_at = result.get("deployed_at") or datetime.utcnow().isoformat()
    execute(
        """
        INSERT INTO ontology_deployments (workspace_id, version_id, version_name, node_count, edge_count, deployed_at)
        VALUES (?, ?, ?, ?, ?, ?)
        """,
        (
            ws_id,
            int(result["version_id"]),
            str(result["version_name"]),
            int(result["node_count"]),
            int(result["edge_count"]),
            str(deployed_at),
        ),
    )
    return result


@router.get("/instantiation/graph", response_model=OntologyInstantiationGraphResponse)
def get_instantiation_graph(
    workspace_id: int | None = Query(default=None),
    instance_key: str | None = Query(default=None),
    question_id: int | None = Query(default=None),
    k_hop: int = Query(default=1, ge=1, le=3),
    current_user: dict[str, Any] = Depends(get_current_user),
):
    ws_id = resolve_ws(current_user, workspace_id)
    context = _load_instantiation_context(ws_id)
    latest = context.get("latest")
    root_entity_id = str(context.get("root_entity_id") or "")
    root_entity_name = str(context.get("root_entity_name") or "")
    question_row = _load_competency_question(ws_id, question_id=question_id)
    if question_id is not None and not question_row:
        raise HTTPException(status_code=404, detail="胜任力问题不存在")

    question_text = str(question_row.get("question") or "").strip() if question_row else ""
    solution_clue = str(question_row.get("solution_clue") or "").strip() if question_row else ""
    graph = query_neo4j_instantiation_graph(
        ws_id,
        instance_key=instance_key,
        question_text=question_text,
        solution_clue=solution_clue,
        k_hop=k_hop,
        schema_entities=context.get("schema_entities", []),
        schema_relations=context.get("schema_relations", []),
        root_entity_id=root_entity_id,
    )
    matched_entity_names = [
        str(item).strip()
        for item in (graph.get("matched_entity_names") if isinstance(graph.get("matched_entity_names"), list) else [])
        if str(item).strip()
    ]
    seed_instance_count = int(graph.get("seed_instance_count") or 0)
    if question_row:
        instance_total = seed_instance_count
    else:
        instances = list_neo4j_instantiation_instances(ws_id)
        instance_total = len(instances)
    summary = {
        "workspace_id": ws_id,
        "version_id": int(latest["version_id"]) if latest else 0,
        "version_name": str(latest["version_name"]) if latest else "",
        "deployed_at": str(latest["deployed_at"]) if latest else "",
        "node_count": len(graph.get("nodes", [])),
        "edge_count": len(graph.get("edges", [])),
        "instance_key": str(graph.get("instance_key") or ""),
        "instance_name": str(graph.get("instance_name") or ""),
        "instance_total": instance_total,
        "root_entity_id": str(graph.get("root_entity_id") or root_entity_id),
        "root_entity_name": str(graph.get("root_entity_name") or root_entity_name),
        "question_id": int(question_row["id"]) if question_row else 0,
        "question_text": question_text,
        "k_hop": int(k_hop),
        "matched_entity_count": len(matched_entity_names),
        "matched_entity_names": matched_entity_names,
        "seed_instance_count": seed_instance_count,
    }
    return {
        "nodes": graph.get("nodes", []),
        "edges": graph.get("edges", []),
        "summary": summary,
    }


@router.get("/instantiation/instances", response_model=OntologyInstantiationInstanceListResponse)
def list_instantiation_instances(workspace_id: int | None = Query(default=None), current_user: dict[str, Any] = Depends(get_current_user)):
    ws_id = resolve_ws(current_user, workspace_id)
    return {"instances": list_neo4j_instantiation_instances(ws_id)}
