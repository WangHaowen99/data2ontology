from __future__ import annotations

from collections import defaultdict
from datetime import date, datetime, time
from decimal import Decimal
import json
import re
from typing import Any

from fastapi import HTTPException
from sqlalchemy import create_engine, inspect, text
from sqlalchemy.exc import SQLAlchemyError

from .config import (
    NEO4J_CONNECT_TIMEOUT,
    NEO4J_DATABASE,
    NEO4J_PASSWORD,
    NEO4J_URI,
    NEO4J_USER,
    NEO4J_WRITE_BATCH_SIZE,
    ONTOLOGY_DB_HOST,
    ONTOLOGY_DB_PASSWORD,
    ONTOLOGY_DB_PORT,
    ONTOLOGY_DB_USER,
    UNSTRUCTURED_DATA_TARGET_DB_NAME,
)
from .db import fetch_one
from .structured_source import _build_url, get_latest_workspace_connection, list_workspace_connections

try:
    from neo4j import GraphDatabase
except Exception:
    GraphDatabase = None

VALID_TABLE_RE = re.compile(r"^[A-Za-z0-9_]+$")
ENTITY_START_RE = re.compile(r"^:(Entity_[A-Za-z0-9_]+)\s+a\s+owl:Class\b")
REL_START_RE = re.compile(r"^:(Rel_[A-Za-z0-9_]+)\s+a\s+owl:ObjectProperty\b")
LITERAL_RE = re.compile(r'([A-Za-z0-9_]+):([A-Za-z0-9_]+)\s+"((?:\\.|[^"\\])*)"')
DOMAIN_RE = re.compile(r"rdfs:domain\s+:(Entity_[A-Za-z0-9_]+)")
RANGE_RE = re.compile(r"rdfs:range\s+:(Entity_[A-Za-z0-9_]+)")
FIELD_HINT_RE = re.compile(r"[（(]([A-Za-z0-9_]+)[）)]")
SAFE_KEY_RE = re.compile(r"[^A-Za-z0-9_]")
TEXT_NORMALIZE_RE = re.compile(r"[^0-9A-Za-z\u4e00-\u9fff]+")
TEXT_TOKEN_SPLIT_RE = re.compile(r"[^0-9A-Za-z\u4e00-\u9fff]+")
LEGACY_INSTANCE_TITLE_RE = re.compile(r"^(?P<entity>.+)_对象ID[:：]\{(?P<pk>.*)\}$")
RELATION_SEMANTICS_SET = {"static", "action", "role"}
ACTION_ALIAS_SET = {"dynamic", "behavior", "action", "动作", "行为"}
ROLE_RELATION_TYPES = {
    "has_participant",
    "has_actor",
    "has_target",
    "has_buyer",
    "has_seller",
    "has_product",
    "participant_in",
    "occurs_at",
}
SCHEMA_FALLBACK_JOIN_TOKEN = "__schema__"
MAX_VIRTUAL_EDGE_FANOUT = 2000
UNSTRUCTURED_DATA_EVENTS_TABLE = "unstructured_data_event_core"
UNSTRUCTURED_DATA_ACTIONS_TABLE = "unstructured_data_action_core"
UNSTRUCTURED_DATA_LOGIC_TABLE = "unstructured_data_logic_core"
UNSTRUCTURED_DATA_ENTITY_CORE_TABLE = "unstructured_data_entity_core"
UNSTRUCTURED_RECORD_TABLES = (
    UNSTRUCTURED_DATA_EVENTS_TABLE,
    UNSTRUCTURED_DATA_ACTIONS_TABLE,
    UNSTRUCTURED_DATA_LOGIC_TABLE,
    UNSTRUCTURED_DATA_ENTITY_CORE_TABLE,
)


def _txt(value: Any) -> str:
    return "" if value is None else str(value).strip()


def _clean_properties(items: Any) -> list[str]:
    values = items if isinstance(items, list) else []
    cleaned: list[str] = []
    seen: set[str] = set()
    for item in values:
        text = _txt(item)
        if not text or text.lower().startswith("semantic_type:"):
            continue
        if text in seen:
            continue
        seen.add(text)
        cleaned.append(text)
    return cleaned


def _norm(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, bool):
        return "1" if value else "0"
    if isinstance(value, (int, float, Decimal)):
        return str(value).strip().lower()
    if isinstance(value, (datetime, date, time)):
        return value.isoformat().strip().lower()
    return str(value).strip().lower()


def _safe_key(raw: Any) -> str:
    key = SAFE_KEY_RE.sub("_", _txt(raw))
    key = re.sub(r"_+", "_", key).strip("_").lower() or "field"
    if key[:1].isdigit():
        key = f"f_{key}"
    return key


def _safe_val(value: Any) -> Any:
    if value is None:
        return None
    if isinstance(value, (str, int, bool)):
        return value
    if isinstance(value, float):
        return None if value != value else value
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, (datetime, date, time)):
        return value.isoformat()
    if isinstance(value, bytes):
        return value.decode("utf-8", errors="ignore")
    if isinstance(value, (list, tuple)):
        return [_safe_val(item) for item in value]
    if isinstance(value, dict):
        return json.dumps(value, ensure_ascii=False)
    return str(value)


def _as_int(value: Any, default: int = 0) -> int:
    try:
        return int(value)
    except Exception:
        return default


def _workspace_scope(workspace_id: int) -> tuple[str, int]:
    row = fetch_one(
        "SELECT name, user_id FROM workspaces WHERE id = ? LIMIT 1",
        (_as_int(workspace_id, 0),),
    )
    if not row:
        raise HTTPException(status_code=404, detail="工作空间不存在")
    workspace_name = _txt(row.get("name"))
    if not workspace_name:
        raise HTTPException(status_code=400, detail="工作空间名称不能为空")
    user_id = _as_int(row.get("user_id"), 0)
    return workspace_name, user_id


def _workspace_instance_label(workspace_id: int) -> str:
    ws = _as_int(workspace_id, 0)
    if ws <= 0:
        raise HTTPException(status_code=400, detail="Invalid workspace id")
    return f"Workspace_{ws}"


def _workspace_display_label(workspace_id: int) -> str:
    ws = _as_int(workspace_id, 0)
    if ws <= 0:
        raise HTTPException(status_code=400, detail="Invalid workspace id")
    return f"Workspace: {ws}"


def _entity_instance_label(entity_name: Any) -> str:
    name = _txt(entity_name) or "unknown"
    return f"OntologyInstance: {name}"


def _is_unstructured_core_table_name(value: Any) -> bool:
    token = _txt(value).strip().casefold()
    return token in {
        UNSTRUCTURED_DATA_ACTIONS_TABLE.casefold(),
        UNSTRUCTURED_DATA_EVENTS_TABLE.casefold(),
        UNSTRUCTURED_DATA_LOGIC_TABLE.casefold(),
        UNSTRUCTURED_DATA_ENTITY_CORE_TABLE.casefold(),
    }


def _neo4j_entity_label(entity: dict[str, Any] | None, fallback: Any = "") -> str:
    if not isinstance(entity, dict):
        return _txt(fallback)
    ttl_label = _txt(entity.get("ttl_label"))
    if ttl_label:
        return ttl_label
    class_kind = _infer_class_kind(
        entity.get("class_kind"),
        fallback_name=_pick_text(ttl_label, entity.get("original_name"), entity.get("name"), fallback),
    )
    if class_kind == "entity":
        return _pick_text(
            entity.get("name"),
            entity.get("display_name_zh"),
            entity.get("original_name"),
            fallback,
        )
    if class_kind in {"action", "event", "logic", "rule"}:
        if ttl_label and not _is_unstructured_core_table_name(ttl_label):
            return ttl_label
        original_name = _txt(entity.get("original_name"))
        if original_name and not _is_unstructured_core_table_name(original_name):
            return original_name
        return _pick_text(
            ttl_label,
            entity.get("name"),
            entity.get("display_name_zh"),
            fallback,
        )
    return _pick_text(
        ttl_label,
        entity.get("original_name"),
        entity.get("name"),
        fallback,
    )


def _cypher_label_token(label: Any) -> str:
    text = _txt(label)
    if not text:
        return ""
    return ":`" + text.replace("`", "``") + "`"


def _json_obj(value: Any) -> dict[str, Any]:
    if isinstance(value, dict):
        return value
    text = _txt(value)
    if not text:
        return {}
    try:
        parsed = json.loads(text)
    except Exception:
        return {}
    return parsed if isinstance(parsed, dict) else {}


def _json_arr(value: Any) -> list[Any]:
    if isinstance(value, list):
        return value
    text = _txt(value)
    if not text:
        return []
    try:
        parsed = json.loads(text)
    except Exception:
        return []
    return parsed if isinstance(parsed, list) else []


def _pick_text(*values: Any) -> str:
    for value in values:
        text = _txt(value)
        if text:
            return text
    return ""


def _dedup_text_list(values: Any) -> list[str]:
    items = values if isinstance(values, list) else []
    result: list[str] = []
    seen: set[str] = set()
    for item in items:
        text = _txt(item)
        if not text:
            continue
        key = text.casefold()
        if key in seen:
            continue
        seen.add(key)
        result.append(text)
    return result


def _entity_property_tokens(entity: dict[str, Any] | None) -> list[str]:
    if not isinstance(entity, dict):
        return []
    raw_properties = _dedup_text_list(entity.get("properties"))
    result: list[str] = []
    seen: set[str] = set()
    for raw in raw_properties:
        variants = [raw]
        if ":" in raw:
            head = _txt(raw.split(":", 1)[0])
            if head:
                variants.append(head)
        if raw.lower().startswith("implementation_code:"):
            variants.append("implementation_code")
        for item in variants:
            token = _txt(item)
            if not token:
                continue
            key = token.casefold()
            if key in seen:
                continue
            seen.add(key)
            result.append(token)
    return result


def _as_bool(value: Any) -> bool:
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return bool(value)
    text = _txt(value).lower()
    return text in {"1", "true", "yes", "y", "on"}


def _safe_float(value: Any) -> float | None:
    try:
        if value is None:
            return None
        return float(str(value).strip())
    except Exception:
        return None


def _normalize_relation_semantics(value: Any) -> str:
    text = _txt(value).strip().lower()
    if text in RELATION_SEMANTICS_SET:
        return text
    if text in ACTION_ALIAS_SET:
        return "action"
    return ""


def _infer_relation_semantics(*, provided: Any = "", action: Any = "", relation_type: Any = "") -> str:
    semantics = _normalize_relation_semantics(provided)
    if semantics:
        return semantics
    if _txt(action):
        return "action"
    if _txt(relation_type).strip().lower() in ROLE_RELATION_TYPES:
        return "role"
    return "static"


def _relation_semantics_rank(value: Any) -> int:
    text = _normalize_relation_semantics(value)
    if text == "action":
        return 3
    if text == "role":
        return 2
    if text == "static":
        return 1
    return 0


def _infer_class_kind(value: Any, *, fallback_name: Any = "") -> str:
    text = _txt(value).strip().lower()
    alias_map = {
        "entity": "entity",
        "实体": "entity",
        "event": "event",
        "事件": "event",
        "action": "action",
        "动作": "action",
        "行为": "action",
        "logic": "logic",
        "rule": "logic",
        "规则": "logic",
        "逻辑": "logic",
        "metric": "metric",
        "指标": "metric",
        "other": "other",
        "其他": "other",
    }
    mapped = alias_map.get(text)
    if mapped:
        return mapped
    name = _txt(fallback_name).strip().lower()
    if any(name.endswith(token) for token in ("action", "动作", "行为")):
        return "action"
    if any(name.endswith(token) for token in ("event", "事件")):
        return "event"
    if any(name.endswith(token) for token in ("logic", "rule", "规则", "逻辑")):
        return "logic"
    return "entity"


def _infer_unstructured_core_source_table(source_table: Any, class_kind: Any) -> str:
    explicit = _txt(source_table).strip()
    if explicit:
        return explicit
    kind = _infer_class_kind(class_kind)
    if kind == "action":
        return UNSTRUCTURED_DATA_ACTIONS_TABLE
    if kind == "event":
        return UNSTRUCTURED_DATA_EVENTS_TABLE
    if kind == "logic":
        return UNSTRUCTURED_DATA_LOGIC_TABLE
    return ""


def _entity_from_subject(subject: str) -> str:
    s = _txt(subject)
    return s.replace("Entity_", "", 1) if s.startswith("Entity_") else s


def _parse_ttl(ttl: str) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    content = _txt(ttl)
    if not content:
        return [], []

    blocks: list[dict[str, Any]] = []
    kind, subject, lines = "", "", []

    def flush() -> None:
        nonlocal kind, subject, lines
        if kind and subject and lines:
            blocks.append({"kind": kind, "subject": subject, "lines": list(lines)})
        kind, subject, lines = "", "", []

    for raw in content.splitlines():
        line = raw.strip()
        if not line:
            continue
        em = ENTITY_START_RE.match(line)
        rm = REL_START_RE.match(line)
        if em:
            flush()
            kind, subject, lines = "entity", em.group(1), [line]
            if line.endswith("."):
                flush()
            continue
        if rm:
            flush()
            kind, subject, lines = "relation", rm.group(1), [line]
            if line.endswith("."):
                flush()
            continue
        if kind:
            lines.append(line)
            if line.endswith("."):
                flush()
    flush()

    entities: list[dict[str, Any]] = []
    relations: list[dict[str, Any]] = []
    subject_to_entity: dict[str, str] = {}

    for block in blocks:
        if block["kind"] != "entity":
            continue
        props: dict[str, str] = {}
        for line in block["lines"]:
            for m in LITERAL_RE.finditer(line):
                _, key, val = m.groups()
                props[key] = val.replace('\\"', '"').replace("\\n", "\n").replace("\\\\", "\\").strip()
        eid = _txt(props.get("entityId")) or _entity_from_subject(block["subject"])
        if not eid:
            continue
        source_doc_ids = [_txt(item) for item in _json_arr(props.get("sourceDocIdsJson")) if _txt(item)]
        if not source_doc_ids and _txt(props.get("sourceDocId")):
            source_doc_ids = [_txt(props.get("sourceDocId"))]
        entity_properties = _clean_properties(_json_arr(props.get("propertiesJson")))
        subject_to_entity[block["subject"]] = eid
        class_kind = _txt(props.get("classKind"))
        normalized_source_table = _infer_unstructured_core_source_table(
            props.get("sourceTable"),
            class_kind,
        )

        entity_dict: dict[str, Any] = {
            "id": eid,
            "name": _txt(props.get("label")) or eid,
            "source_table": normalized_source_table,
            "ttl_label": _txt(props.get("label")),
            "original_name": (
                (_txt(props.get("label")) if _is_unstructured_core_table_name(normalized_source_table) else normalized_source_table)
                or _txt(props.get("label"))
                or eid
            ),
            "color": "#5DAEFF",
            "class_kind": class_kind,
            "source_type": _txt(props.get("sourceType")),
            "source_doc_id": _txt(props.get("sourceDocId")),
            "source_doc_ids": source_doc_ids,
            "properties": entity_properties,
            "implementation_code": _txt(props.get("actionImplementationCode")),
        }

        # --- action-specific fields ---
        if class_kind == "action":
            entity_dict["agent"] = _txt(props.get("actionAgent"))
            entity_dict["target"] = _txt(props.get("actionTarget"))
            raw_action_instance = _txt(props.get("actionInstance"))
            parsed_action_instance = _json_arr(raw_action_instance)
            entity_dict["instance"] = parsed_action_instance if parsed_action_instance else raw_action_instance
            entity_dict["purpose"] = _txt(props.get("actionPurpose"))
            entity_dict["manner"] = _txt(props.get("actionManner"))
            entity_dict["implementation_code"] = _txt(props.get("actionImplementationCode"))

        # --- event-specific fields ---
        elif class_kind == "event":
            entity_dict["at_time"] = _txt(props.get("eventAtTime"))
            entity_dict["at_place"] = _txt(props.get("eventAtPlace"))
            raw_event_participant = _txt(props.get("eventHasParticipant"))
            parsed_event_participant = _json_arr(raw_event_participant)
            entity_dict["has_participant"] = parsed_event_participant if parsed_event_participant else raw_event_participant
            entity_dict["has_result"] = _txt(props.get("eventHasResult"))
            entity_dict["has_precondition"] = _txt(props.get("eventHasPrecondition"))
            raw_event_instance = _txt(props.get("eventInstance"))
            parsed_event_instance = _json_arr(raw_event_instance)
            entity_dict["instance"] = parsed_event_instance if parsed_event_instance else raw_event_instance

        # --- logic-specific fields ---
        elif class_kind in ("logic", "rule"):
            entity_dict["title"] = _txt(props.get("logicTitle"))
            entity_dict["content"] = _txt(props.get("logicContent"))
            raw_involved = _txt(props.get("involvedEntitiesJson"))
            parsed_involved = _json_arr(raw_involved)
            entity_dict["involved_entities"] = parsed_involved if parsed_involved else []

        entities.append(entity_dict)

    for block in blocks:
        if block["kind"] != "relation":
            continue
        props: dict[str, str] = {}
        domain, rng = "", ""
        for line in block["lines"]:
            for m in LITERAL_RE.finditer(line):
                _, key, val = m.groups()
                props[key] = val.replace('\\"', '"').replace("\\n", "\n").replace("\\\\", "\\").strip()
            d = DOMAIN_RE.search(line)
            r = RANGE_RE.search(line)
            if d:
                domain = d.group(1)
            if r:
                rng = r.group(1)
        sid = _txt(subject_to_entity.get(domain)) or _entity_from_subject(domain)
        tid = _txt(subject_to_entity.get(rng)) or _entity_from_subject(rng)
        rid = _txt(props.get("relationId")) or block["subject"].replace("Rel_", "", 1)
        if not rid or not sid or not tid:
            continue
        name = _txt(props.get("displayNameZh")) or _txt(props.get("label")) or "关联"
        rtype = _txt(props.get("relationType")) or name
        relation_semantics = _infer_relation_semantics(
            provided="",
            action="",
            relation_type=rtype,
        )
        join_col = _txt(props.get("joinColumn")) or _txt(props.get("joinSourceColumn")) or _txt(props.get("joinTargetColumn"))
        relations.append(
            {
                "id": rid,
                "name": name,
                "source": sid,
                "target": tid,
                "relation_type": rtype,
                "original_name": rtype,
                "relation_family": "owl:ObjectProperty",
                "relation_semantics": relation_semantics,
                "action": "",
                "is_action": relation_semantics == "action",
                "confidence": None,
                "join_source_column": join_col,
                "join_target_column": join_col,
                "is_foreign_key": _as_bool(props.get("isForeignKey") or False),
                "color": "#5E7FA2",
            }
        )
    return entities, relations


def _schema(model_data: dict[str, Any]) -> tuple[dict[str, dict[str, Any]], list[dict[str, Any]]]:
    model_entities = model_data.get("entities") if isinstance(model_data.get("entities"), list) else []
    model_relations = model_data.get("relations") if isinstance(model_data.get("relations"), list) else []
    ttl_entities, ttl_relations = _parse_ttl(_txt(model_data.get("ttl_content")))

    entity_map: dict[str, dict[str, Any]] = {}
    for item in model_entities + ttl_entities:
        if not isinstance(item, dict):
            continue
        attrs = item.get("attributes") if isinstance(item.get("attributes"), dict) else {}
        impl_from_properties = ""
        props = item.get("properties") if isinstance(item.get("properties"), list) else []
        attrs_props = attrs.get("properties") if isinstance(attrs.get("properties"), list) else []
        incoming_properties = _clean_properties(_dedup_text_list(props + attrs_props))
        for prop_item in incoming_properties:
            prop_text = _txt(prop_item)
            if not prop_text:
                continue
            if prop_text.lower().startswith("implementation_code:"):
                impl_from_properties = _txt(prop_text.split(":", 1)[1])
                break
        source_doc_ids_raw = item.get("source_doc_ids") if isinstance(item.get("source_doc_ids"), list) else []
        attrs_source_doc_ids_raw = attrs.get("source_doc_ids") if isinstance(attrs.get("source_doc_ids"), list) else []
        source_doc_ids_candidates = source_doc_ids_raw + attrs_source_doc_ids_raw
        source_doc_ids = [_txt(doc_id) for doc_id in source_doc_ids_candidates if _txt(doc_id)]
        if not source_doc_ids:
            source_doc_ids = [_txt(doc_id) for doc_id in _json_arr(item.get("source_doc_ids_json")) if _txt(doc_id)]
        eid = _txt(item.get("id"))
        if not eid:
            continue
        current = entity_map.get(eid, {"id": eid})
        incoming_name = _pick_text(item.get("display_name_zh"), item.get("name"), eid)
        incoming_ttl_label = _pick_text(item.get("ttl_label"))
        incoming_original_name = _pick_text(item.get("original_name"), item.get("name"), eid)
        current["source_table"] = current.get("source_table") or _pick_text(item.get("source_table"), item.get("table_name"))
        current["connection_id"] = _as_int(current.get("connection_id"), 0) or _as_int(item.get("connection_id"), 0)
        current["ttl_label"] = current.get("ttl_label") or incoming_ttl_label
        current_name = _txt(current.get("name"))
        current_source_table = _txt(current.get("source_table"))
        if not current_name:
            current["name"] = incoming_name
        elif (
            incoming_name
            and incoming_name != current_name
            and current_name in {_txt(current.get("original_name")), current_source_table, eid}
        ):
            # Prefer TTL displayNameZh over fallback names derived from source table,
            # original_name, or entity id.
            current["name"] = incoming_name
        current_original_name = _txt(current.get("original_name"))
        current_name = _txt(current.get("name"))
        if not current_original_name:
            current["original_name"] = incoming_original_name
        elif (
            incoming_original_name
            and incoming_original_name != current_original_name
            and current_original_name in {current_name, current_source_table, eid}
        ):
            # Prefer TTL rdfs:label over display name when the current original_name
            # is only a fallback copied from the visible name, source table, or entity id.
            current["original_name"] = incoming_original_name
        current["color"] = current.get("color") or _txt(item.get("color")) or "#5DAEFF"
        current["class_kind"] = current.get("class_kind") or _pick_text(item.get("class_kind"), attrs.get("class_kind"))
        current["source_type"] = current.get("source_type") or _pick_text(item.get("source_type"), attrs.get("source_type"), attrs.get("semantic_type"))
        current_properties = current.get("properties") if isinstance(current.get("properties"), list) else []
        current["properties"] = _dedup_text_list(current_properties + incoming_properties)
        current["source_doc_id"] = current.get("source_doc_id") or _pick_text(
            item.get("source_doc_id"),
            attrs.get("source_doc_id"),
            attrs.get("source_ref"),
        )
        current_source_doc_ids = current.get("source_doc_ids") if isinstance(current.get("source_doc_ids"), list) else []
        if source_doc_ids:
            merged_doc_ids = []
            seen_doc_ids: set[str] = set()
            for doc_id in current_source_doc_ids + source_doc_ids:
                text_doc_id = _txt(doc_id)
                if not text_doc_id or text_doc_id in seen_doc_ids:
                    continue
                seen_doc_ids.add(text_doc_id)
                merged_doc_ids.append(text_doc_id)
            current["source_doc_ids"] = merged_doc_ids
        elif current_source_doc_ids:
            current["source_doc_ids"] = [_txt(doc_id) for doc_id in current_source_doc_ids if _txt(doc_id)]
        else:
            current["source_doc_ids"] = []
        if not _txt(current.get("source_doc_id")) and current.get("source_doc_ids"):
            current["source_doc_id"] = _txt((current.get("source_doc_ids") or [""])[0])
        current["implementation_code"] = current.get("implementation_code") or _pick_text(
            item.get("implementation_code"),
            attrs.get("implementation_code"),
            impl_from_properties,
        )
        current["source_table"] = _infer_unstructured_core_source_table(
            current.get("source_table"),
            current.get("class_kind"),
        )
        normalized_source_type = _txt(current.get("source_type")).lower()
        if normalized_source_type not in {"structured", "unstructured"}:
            normalized_source_type = "structured" if _txt(current.get("source_table")) else "unstructured"
        current["source_type"] = normalized_source_type
        current["class_kind"] = _infer_class_kind(
            current.get("class_kind"),
            fallback_name=_pick_text(current.get("ttl_label"), current.get("original_name"), current.get("name"), eid),
        )
        entity_map[eid] = current

    relation_map: dict[str, dict[str, Any]] = {}
    for idx, item in enumerate(model_relations + ttl_relations):
        if not isinstance(item, dict):
            continue
        attrs = item.get("attributes") if isinstance(item.get("attributes"), dict) else {}
        rid = _txt(item.get("id")) or f"r{idx + 1}"
        name = _txt(item.get("name")) or _txt(item.get("relation_type")) or "关联"
        relation_type = _pick_text(item.get("relation_type"), item.get("original_name"), attrs.get("relation_type"), name)
        relation_family = _pick_text(item.get("relation_family"), attrs.get("relation_family"), "owl:ObjectProperty")
        relation_action_raw = _pick_text(item.get("action"), attrs.get("action"))
        relation_semantics = _infer_relation_semantics(
            provided=_pick_text(item.get("relation_semantics"), attrs.get("relation_semantics")),
            action=relation_action_raw,
            relation_type=relation_type,
        )
        relation_is_action = _as_bool(item.get("is_action")) or _as_bool(attrs.get("is_action")) or relation_semantics == "action"
        if relation_is_action:
            relation_semantics = "action"
        relation_action = relation_action_raw if relation_semantics == "action" else ""
        confidence = _safe_float(item.get("confidence"))
        if confidence is None:
            confidence = _safe_float(attrs.get("confidence"))
        evidence = _pick_text(
            item.get("evidence"),
            attrs.get("evidence"),
            attrs.get("definition"),
            item.get("definition"),
        )
        join_source_column = _pick_text(
            item.get("join_source_column"),
            attrs.get("join_source_column"),
            item.get("foreign_key_column"),
            attrs.get("foreign_key_column"),
            item.get("evidence_field"),
            attrs.get("evidence_field"),
        )
        join_target_column = _pick_text(
            item.get("join_target_column"),
            attrs.get("join_target_column"),
            item.get("referenced_column"),
            attrs.get("referenced_column"),
            item.get("target_field"),
            attrs.get("target_field"),
        )
        is_foreign_key = (
            _as_bool(item.get("is_foreign_key"))
            or _as_bool(attrs.get("is_foreign_key"))
            or bool(join_source_column and join_target_column)
        )
        current = relation_map.get(rid, {"id": rid})
        current["name"] = current.get("name") or name
        current["source"] = current.get("source") or _txt(item.get("source"))
        current["target"] = current.get("target") or _txt(item.get("target"))
        current["relation_type"] = current.get("relation_type") or relation_type
        current["original_name"] = current.get("original_name") or _txt(item.get("original_name")) or current["relation_type"]
        current["relation_family"] = current.get("relation_family") or relation_family
        current_semantics = _infer_relation_semantics(
            provided=current.get("relation_semantics"),
            action=current.get("action"),
            relation_type=current.get("relation_type"),
        )
        if _relation_semantics_rank(relation_semantics) > _relation_semantics_rank(current_semantics):
            current["relation_semantics"] = relation_semantics
        else:
            current["relation_semantics"] = current_semantics
        current["action"] = current.get("action") or relation_action
        current["is_action"] = bool(current.get("is_action")) or relation_is_action or _txt(current.get("relation_semantics")) == "action"
        if _txt(current.get("relation_semantics")) == "action" and not _txt(current.get("action")):
            current["action"] = relation_action_raw
        if _txt(current.get("relation_semantics")) != "action":
            current["action"] = ""
        old_confidence = _safe_float(current.get("confidence"))
        if confidence is not None and (old_confidence is None or confidence > old_confidence):
            current["confidence"] = confidence
        if not current.get("evidence") and evidence:
            current["evidence"] = evidence
        if join_source_column and not _txt(current.get("join_source_column")):
            current["join_source_column"] = join_source_column
        if join_target_column and not _txt(current.get("join_target_column")):
            current["join_target_column"] = join_target_column
        current["is_foreign_key"] = bool(current.get("is_foreign_key")) or bool(is_foreign_key)
        current["color"] = current.get("color") or _txt(item.get("color")) or "#5E7FA2"
        relation_map[rid] = current

    relations = [item for item in relation_map.values() if _txt(item.get("source")) and _txt(item.get("target"))]
    return entity_map, relations


def _normalize_schema_entities(raw_entities: list[dict[str, Any]] | None) -> list[dict[str, Any]]:
    entities = raw_entities if isinstance(raw_entities, list) else []
    result: list[dict[str, Any]] = []
    for item in entities:
        if not isinstance(item, dict):
            continue
        eid = _txt(item.get("id"))
        if not eid:
            continue
        source_table = _txt(item.get("source_table"))
        source_type = _txt(item.get("source_type")).lower()
        if source_type not in {"structured", "unstructured"}:
            source_type = "structured" if source_table else "unstructured"
        class_kind = _infer_class_kind(
            item.get("class_kind"),
            fallback_name=_pick_text(item.get("original_name"), item.get("name"), eid),
        )
        result.append(
            {
                "id": eid,
                "name": _txt(item.get("name")) or eid,
                "source_table": source_table,
                "connection_id": _as_int(item.get("connection_id"), 0),
                "original_name": _txt(item.get("original_name")) or _txt(item.get("name")) or eid,
                "color": _txt(item.get("color")) or "#5DAEFF",
                "class_kind": class_kind,
                "source_type": source_type,
                "source_doc_id": _txt(item.get("source_doc_id")),
                "source_doc_ids": [
                    _txt(doc_id)
                    for doc_id in (item.get("source_doc_ids") if isinstance(item.get("source_doc_ids"), list) else [])
                    if _txt(doc_id)
                ],
                "properties": _dedup_text_list(item.get("properties")),
                "implementation_code": _txt(item.get("implementation_code")),
            }
        )
    return result


def _normalize_schema_relations(raw_relations: list[dict[str, Any]] | None) -> list[dict[str, Any]]:
    relations = raw_relations if isinstance(raw_relations, list) else []
    result: list[dict[str, Any]] = []
    for idx, item in enumerate(relations, start=1):
        if not isinstance(item, dict):
            continue
        sid = _txt(item.get("source"))
        tid = _txt(item.get("target"))
        if not sid or not tid:
            continue
        rid = _txt(item.get("id")) or f"r{idx}"
        name = _txt(item.get("name")) or _txt(item.get("relation_type")) or "关联"
        relation_semantics = _infer_relation_semantics(
            provided=item.get("relation_semantics"),
            action=item.get("action"),
            relation_type=item.get("relation_type"),
        )
        is_action = _as_bool(item.get("is_action")) or relation_semantics == "action"
        result.append(
            {
                "id": rid,
                "name": name,
                "source": sid,
                "target": tid,
                "relation_type": _txt(item.get("relation_type")) or _txt(item.get("original_name")) or name,
                "original_name": _txt(item.get("original_name")) or _txt(item.get("relation_type")) or name,
                "relation_family": _pick_text(item.get("relation_family"), "owl:ObjectProperty"),
                "relation_semantics": relation_semantics,
                "is_action": is_action,
                "action": _txt(item.get("action")) if is_action else "",
                "confidence": _safe_float(item.get("confidence")),
                "evidence": _txt(item.get("evidence")),
                "join_source_column": _txt(item.get("join_source_column")),
                "join_target_column": _txt(item.get("join_target_column")),
                "is_foreign_key": _as_bool(item.get("is_foreign_key")),
                "color": _txt(item.get("color")) or "#5E7FA2",
            }
        )
    return result


def _pick_schema_root_entity_id(
    entities: list[dict[str, Any]],
    relations: list[dict[str, Any]],
    preferred: str | None = None,
) -> str:
    entity_ids = [_txt(item.get("id")) for item in entities if _txt(item.get("id"))]
    if not entity_ids:
        return ""

    preferred_id = _txt(preferred)
    if preferred_id and preferred_id in entity_ids:
        return preferred_id

    indegree = {eid: 0 for eid in entity_ids}
    outdegree = {eid: 0 for eid in entity_ids}
    for rel in relations:
        sid = _txt(rel.get("source"))
        tid = _txt(rel.get("target"))
        if sid in outdegree:
            outdegree[sid] += 1
        if tid in indegree:
            indegree[tid] += 1

    roots = [eid for eid in entity_ids if indegree.get(eid, 0) == 0]
    if roots:
        roots.sort(key=lambda eid: (-outdegree.get(eid, 0), entity_ids.index(eid)))
        return roots[0]
    return entity_ids[0]


def extract_schema_graph(model_data: dict[str, Any] | None) -> dict[str, Any]:
    payload = model_data if isinstance(model_data, dict) else {}
    entity_map, relations = _schema(payload)
    entities = _normalize_schema_entities(list(entity_map.values()))
    rels = _normalize_schema_relations(relations)
    root_entity_id = _pick_schema_root_entity_id(entities, rels)
    root_entity_name = ""
    for item in entities:
        if _txt(item.get("id")) == root_entity_id:
            root_entity_name = _txt(item.get("name"))
            break
    return {
        "entities": entities,
        "relations": rels,
        "root_entity_id": root_entity_id,
        "root_entity_name": root_entity_name,
    }


def _pk_col(table_name: str, cols: list[str]) -> str:
    m = {_txt(c).lower(): _txt(c) for c in cols if _txt(c)}
    t = _txt(table_name).lower()
    candidates = ["id", f"{t}_id"]
    if t.endswith("s") and len(t) > 1:
        candidates.append(f"{t[:-1]}_id")
    for token in [p for p in t.split("_") if p]:
        candidates.append(f"{token}_id")
    for c in candidates:
        if c in m:
            return m[c]
    for low, origin in m.items():
        if low.endswith("_id"):
            return origin
    return next(iter(m.values())) if m else "id"


def _compose_instance_title(entity_name: Any, pk_value: Any) -> str:
    entity_label = _txt(entity_name) or "实体"
    pk_text = _txt(pk_value) or "?"
    return f"{entity_label}_实例ID：{{{pk_text}}}"


def _normalize_instance_title(value: Any) -> str:
    text = _txt(value)
    if not text:
        return ""
    match = LEGACY_INSTANCE_TITLE_RE.match(text)
    if not match:
        return text
    entity_label = _txt(match.group("entity")) or "实体"
    pk_text = _txt(match.group("pk")) or "?"
    return _compose_instance_title(entity_label, pk_text)


def _is_action_or_event_class_kind(value: Any) -> bool:
    return _txt(value).strip().lower() in {"action", "event"}


def _compose_entity_label(workspace_id: Any, entity_name: Any) -> str:
    ws_text = _txt(workspace_id) or "0"
    entity_label = _txt(entity_name) or "entity"
    return f"ws{ws_text}:{entity_label}"


def _is_mostly_numeric_text(value: Any) -> bool:
    text = _txt(value)
    if not text:
        return False
    cleaned = (
        text.replace("-", "")
        .replace("_", "")
        .replace("/", "")
        .replace(":", "")
        .replace(".", "")
        .replace(" ", "")
    )
    return bool(cleaned) and cleaned.isdigit()


def _title(row: dict[str, Any], pk: str, entity_name: str) -> str:
    km = {_txt(k).lower(): k for k in row.keys()}
    pk_low = _txt(pk).lower()
    entity_label = _txt(entity_name) or "瀹炰緥"

    def read(low_key: str) -> str:
        real = km.get(low_key)
        return _txt(row.get(real)) if real else ""

    name_priority_keys = (
        "name",
        "full_name",
        "display_name",
        "real_name",
        "customer_name",
        "company_name",
        "person_name",
        "cust_name",
        "user_name",
        "username",
        "title",
        "label",
        "caption",
        "subject",
        "name_zh",
        "zh_name",
        "cn_name",
        "名称",
        "姓名",
        "标题",
    )
    for key in name_priority_keys:
        value = read(key)
        if value and not _is_mostly_numeric_text(value):
            return value

    name_hint_tokens = (
        "name",
        "title",
        "label",
        "caption",
        "subject",
        "名称",
        "姓名",
        "标题",
    )
    name_candidates: list[tuple[int, str]] = []
    for low, real in km.items():
        if low == pk_low or low == "id" or low.endswith("_id"):
            continue
        if not any(token in low for token in name_hint_tokens):
            continue
        value = _txt(row.get(real))
        if not value:
            continue
        score = 60
        if not _is_mostly_numeric_text(value):
            score += 18
        score += min(22, len(value))
        name_candidates.append((score, value))
    if name_candidates:
        name_candidates.sort(key=lambda item: item[0], reverse=True)
        return name_candidates[0][1]

    code_keys = ("contract_no", "acct_no", "cust_no", "code", "number", "编号", "编码", "账号")
    for key in code_keys:
        value = read(key)
        if value:
            return f"{entity_label}: {value}"

    text_candidates: list[tuple[int, str]] = []
    for low, real in km.items():
        if low == pk_low or low == "id" or low.endswith("_id"):
            continue
        value = _txt(row.get(real))
        if not value:
            continue
        if _is_mostly_numeric_text(value):
            continue
        score = 20 + min(28, len(value))
        text_candidates.append((score, value))
    if text_candidates:
        text_candidates.sort(key=lambda item: item[0], reverse=True)
        return text_candidates[0][1]

    return f"{entity_label}#{_txt(row.get(pk)) or '?'}"


def _load_records(
    workspace_id: int,
    version_id: int,
    entity_map: dict[str, dict[str, Any]],
    *,
    workspace_name: str,
    user_id: int,
    model_version_key: str = "",
) -> tuple[dict[str, dict[str, Any]], list[dict[str, str]]]:
    workspace_scope_id = _as_int(workspace_id, 0)
    workspace_scope_name = _txt(workspace_name)
    workspace_scope_user_id = _as_int(user_id, 0)
    _, all_connections = list_workspace_connections(workspace_scope_id)
    _, latest_conn = get_latest_workspace_connection(workspace_scope_id)
    if not latest_conn and all_connections:
        latest_conn = all_connections[0]
    if not latest_conn:
        raise HTTPException(status_code=400, detail="褰撳墠宸ヤ綔绌洪棿鏈厤缃粨鏋勫寲鏁版嵁搴撹繛鎺ワ紝鏃犳硶閮ㄧ讲鏈綋瀹炰緥")
    connection_by_id = {
        _as_int(row.get("id"), 0): row
        for row in all_connections
        if isinstance(row, dict) and _as_int(row.get("id"), 0) > 0
    }
    structured_contexts: dict[int, dict[str, Any]] = {}

    runtime: dict[str, dict[str, Any]] = {}
    skipped: list[dict[str, str]] = []
    unstructured_index: dict[str, list[dict[str, Any]]] = defaultdict(list)
    unstructured_records_all: list[dict[str, Any]] = []
    unstructured_load_error = ""
    _ = _txt(model_version_key)
    structured_fk_cache: dict[tuple[int, str], list[dict[str, str]]] = {}

    def get_structured_context(conn_row: dict[str, Any]) -> dict[str, Any]:
        connection_id = _as_int(conn_row.get("id"), 0)
        cache_key = connection_id if connection_id > 0 else -1
        cached = structured_contexts.get(cache_key)
        if cached:
            return cached
        try:
            structured_engine = create_engine(_build_url(conn_row), pool_pre_ping=True)
            db_inspector = inspect(structured_engine)
            tables = {str(n).lower(): str(n) for n in db_inspector.get_table_names()}
        except (SQLAlchemyError, HTTPException) as exc:
            raise HTTPException(status_code=400, detail=f"连接源数据库失败：{exc}") from exc
        context = {
            "engine": structured_engine,
            "inspector": db_inspector,
            "tables": tables,
            "connection_id": cache_key,
        }
        structured_contexts[cache_key] = context
        return context

    def load_structured_foreign_keys(table_name: str, structured_context: dict[str, Any]) -> list[dict[str, str]]:
        key = _txt(table_name).casefold()
        if not key:
            return []
        context_id = _as_int(structured_context.get("connection_id"), -1)
        cache_key = (context_id, key)
        if cache_key in structured_fk_cache:
            return structured_fk_cache[cache_key]
        tables = structured_context.get("tables") if isinstance(structured_context.get("tables"), dict) else {}
        if key not in tables:
            structured_fk_cache[cache_key] = []
            return []
        actual_table = _txt(tables.get(key) or table_name)
        fk_pairs: list[dict[str, str]] = []
        try:
            db_inspector = structured_context.get("inspector")
            fk_items = db_inspector.get_foreign_keys(actual_table) or []
        except Exception:
            fk_items = []
        for fk_item in fk_items:
            if not isinstance(fk_item, dict):
                continue
            referred_table_raw = _txt(fk_item.get("referred_table"))
            referred_table = _txt(tables.get(referred_table_raw.casefold()) or referred_table_raw)
            if not referred_table:
                continue
            constrained_columns = (
                fk_item.get("constrained_columns")
                if isinstance(fk_item.get("constrained_columns"), list)
                else []
            )
            referred_columns = (
                fk_item.get("referred_columns")
                if isinstance(fk_item.get("referred_columns"), list)
                else []
            )
            if not constrained_columns:
                continue
            for idx, source_column_raw in enumerate(constrained_columns):
                source_column = _txt(source_column_raw)
                if not source_column:
                    continue
                target_column = _txt(referred_columns[idx] if idx < len(referred_columns) else "") or "id"
                fk_pairs.append(
                    {
                        "source_column": source_column,
                        "target_table": referred_table,
                        "target_column": target_column,
                    }
                )
        structured_fk_cache[cache_key] = fk_pairs
        return fk_pairs

    def resolve_entity_source_type(entity: dict[str, Any]) -> str:
        source_type = _txt(entity.get("source_type")).strip().lower()
        if source_type in {"structured", "unstructured"}:
            return source_type
        return "structured" if _txt(entity.get("source_table")) else "unstructured"

    def include_selected_props(
        target: dict[str, Any],
        values: dict[str, Any],
        selected_lookup: set[str],
    ) -> None:
        for key, value in values.items():
            key_text = _txt(key)
            if not key_text:
                continue
            if selected_lookup and key_text.casefold() not in selected_lookup:
                continue
            safe_value = _safe_val(value)
            # Neo4j 不保留 null；为空时写入空字符串，确保字段键稳定存在
            target[key_text] = "" if safe_value is None else safe_value

    def record_category_default(table_name: str) -> str:
        low = _txt(table_name).lower()
        if low == UNSTRUCTURED_DATA_ACTIONS_TABLE:
            return "action"
        if low == UNSTRUCTURED_DATA_EVENTS_TABLE:
            return "event"
        if low == UNSTRUCTURED_DATA_LOGIC_TABLE:
            return "rule"
        return "entity"

    def derive_unstructured_class_name(attrs: dict[str, Any], row: dict[str, Any]) -> str:
        return _pick_text(
            attrs.get("entity_type"),
            attrs.get("event_class"),
            attrs.get("action_class"),
            row.get("entity_type"),
            row.get("record_name"),
            row.get("record_zh_name"),
        )

    def iter_lookup_values(attrs: dict[str, Any], row: dict[str, Any], class_name: str) -> list[str]:
        values: list[str] = []
        instance_name_raw = row.get("instance_name")
        instance_name_arr = _json_arr(instance_name_raw)
        if instance_name_arr:
            values.extend([_txt(item) for item in instance_name_arr if _txt(item)])
        else:
            values.append(_txt(instance_name_raw))
        values.extend(
            [
                class_name,
                row.get("record_name"),
                row.get("record_zh_name"),
                attrs.get("entity_type"),
                attrs.get("entity_type_zh"),
                attrs.get("event_class"),
                attrs.get("event_name"),
                attrs.get("event_label"),
                attrs.get("action_class"),
                attrs.get("action_name"),
                row.get("entity_type"),
            ]
        )
        involved_entities = attrs.get("involved_entities")
        if isinstance(involved_entities, list):
            values.extend([_txt(item) for item in involved_entities if _txt(item)])
        else:
            involved_entities_arr = _json_arr(involved_entities)
            if involved_entities_arr:
                values.extend([_txt(item) for item in involved_entities_arr if _txt(item)])
            else:
                values.append(_txt(involved_entities))
        values.extend(
            [
                attrs.get("logic_title"),
                row.get("title"),
            ]
        )
        aliases = attrs.get("aliases") if isinstance(attrs.get("aliases"), list) else []
        values.extend([_txt(alias) for alias in aliases if _txt(alias)])
        return [_txt(item) for item in values if _txt(item)]

    def index_unstructured_record(item: dict[str, Any]) -> None:
        unstructured_records_all.append(item)
        lookup_set: set[str] = set()
        for raw_value in iter_lookup_values(item.get("attributes", {}), item.get("row", {}), _txt(item.get("class_name"))):
            for form in _keyword_forms(raw_value):
                lookup_set.add(form)
        for key in lookup_set:
            unstructured_index[key].append(item)

    def load_unstructured_records() -> None:
        nonlocal unstructured_load_error
        target_db = _txt(UNSTRUCTURED_DATA_TARGET_DB_NAME) or "unstructured_data"
        unstructured_conn = {
            "db_type": "postgresql",
            "host": _txt(ONTOLOGY_DB_HOST) or "localhost",
            "port": int(ONTOLOGY_DB_PORT or 5432),
            "username": _txt(ONTOLOGY_DB_USER),
            "password": _txt(ONTOLOGY_DB_PASSWORD),
            "database_name": target_db,
        }
        engine = None
        try:
            engine = create_engine(_build_url(unstructured_conn), pool_pre_ping=True)
            inspector_obj = inspect(engine)
            table_map = {str(name).lower(): str(name) for name in inspector_obj.get_table_names()}
            table_columns_cache: dict[str, set[str]] = {}

            def table_has_column(table_name: str, column_name: str) -> bool:
                key = _txt(table_name)
                if not key:
                    return False
                if key not in table_columns_cache:
                    try:
                        columns = inspector_obj.get_columns(key) or []
                    except Exception:
                        columns = []
                    table_columns_cache[key] = {
                        _txt(item.get("name")).casefold()
                        for item in columns
                        if isinstance(item, dict) and _txt(item.get("name"))
                    }
                return _txt(column_name).casefold() in table_columns_cache.get(key, set())

            with engine.connect() as db:
                for logical_name in UNSTRUCTURED_RECORD_TABLES:
                    actual_name = table_map.get(logical_name.lower())
                    if not actual_name or not VALID_TABLE_RE.fullmatch(actual_name):
                        continue
                    if not table_has_column(actual_name, "version_id"):
                        continue
                    if logical_name == UNSTRUCTURED_DATA_EVENTS_TABLE:
                        where_sql = "workspace_id = :workspace_id AND version_id = :version_id"
                        params: dict[str, Any] = {
                            "workspace_id": workspace_scope_id,
                            "version_id": version_id,
                        }
                        rows = db.execute(
                            text(
                                f"SELECT * FROM {actual_name} WHERE {where_sql}"
                            ),
                            params,
                        ).fetchall()
                        for row_obj in rows:
                            row_raw = dict(row_obj._mapping)
                            legacy_core_elements = _json_obj(row_raw.get("core_elements_json"))
                            at_time = _pick_text(
                                row_raw.get("at_time"),
                                legacy_core_elements.get("at_time"),
                                legacy_core_elements.get("atTime"),
                                row_raw.get("occurs_at"),
                                row_raw.get("start_time"),
                            )
                            at_place = _pick_text(
                                row_raw.get("at_place"),
                                legacy_core_elements.get("at_place"),
                                legacy_core_elements.get("atPlace"),
                                row_raw.get("located_at"),
                            )
                            has_participant_raw = _pick_text(
                                row_raw.get("has_participant"),
                                legacy_core_elements.get("has_participant"),
                                legacy_core_elements.get("hasParticipant"),
                                row_raw.get("participants_json"),
                            )
                            has_participant_arr = _json_arr(has_participant_raw)
                            has_participant_value: Any = has_participant_arr if has_participant_arr else _txt(has_participant_raw)
                            has_result = _pick_text(
                                row_raw.get("has_result"),
                                legacy_core_elements.get("has_result"),
                                legacy_core_elements.get("hasResult"),
                                row_raw.get("result_text"),
                            )
                            has_precondition = _pick_text(
                                row_raw.get("has_precondition"),
                                legacy_core_elements.get("has_precondition"),
                                legacy_core_elements.get("hasPrecondition"),
                                row_raw.get("precondition_text"),
                            )
                            instance_text = _pick_text(row_raw.get("instance"))
                            instance_values = _json_arr(instance_text)
                            core_elements = {
                                "at_time": at_time,
                                "at_place": at_place,
                                "has_participant": has_participant_value,
                                "has_result": has_result,
                                "has_precondition": has_precondition,
                            }
                            attrs = {
                                "category": "event",
                                "event_class": _txt(row_raw.get("event_class")),
                                "event_name": _txt(row_raw.get("event_class")),
                                "event_label": _txt(row_raw.get("event_zh_name")),
                                "event_nature": "event",
                                "core_elements": core_elements,
                                "at_time": at_time,
                                "at_place": at_place,
                                "has_participant": has_participant_value,
                                "has_result": has_result,
                                "has_precondition": has_precondition,
                                "instance": instance_text,
                                "instance_values": instance_values,
                            }
                            row = row_raw
                            item = {
                                "table": actual_name,
                                "row": row,
                                "attributes_json": _pick_text(row_raw.get("attributes_json"), json.dumps(attrs, ensure_ascii=False)),
                                "attributes": attrs,
                                "category": "event",
                                "class_name": _pick_text(
                                    row_raw.get("event_class"),
                                    row_raw.get("record_name"),
                                    row_raw.get("record_zh_name"),
                                    row_raw.get("event_zh_name"),
                                ),
                            }
                            index_unstructured_record(item)
                        continue

                    if logical_name == UNSTRUCTURED_DATA_ACTIONS_TABLE:
                        where_sql = "workspace_id = :workspace_id AND version_id = :version_id"
                        params = {
                            "workspace_id": workspace_scope_id,
                            "version_id": version_id,
                        }
                        rows = db.execute(
                            text(
                                f"SELECT * FROM {actual_name} WHERE {where_sql}"
                            ),
                            params,
                        ).fetchall()
                        for row_obj in rows:
                            row_raw = dict(row_obj._mapping)
                            legacy_core_elements = _json_obj(row_raw.get("core_elements_json"))
                            agent_text = _pick_text(
                                row_raw.get("agent"),
                                legacy_core_elements.get("has_agent"),
                                legacy_core_elements.get("hasAgent"),
                                legacy_core_elements.get("performed_by"),
                                legacy_core_elements.get("performedBy"),
                            )
                            target_text = _pick_text(
                                row_raw.get("target"),
                                legacy_core_elements.get("has_target"),
                                legacy_core_elements.get("hasTarget"),
                                legacy_core_elements.get("object_of_action"),
                                legacy_core_elements.get("objectOfAction"),
                            )
                            purpose_text = _pick_text(
                                row_raw.get("purpose"),
                                legacy_core_elements.get("has_purpose"),
                                legacy_core_elements.get("hasPurpose"),
                                legacy_core_elements.get("motivation"),
                            )
                            manner_text = _pick_text(
                                row_raw.get("manner"),
                                legacy_core_elements.get("has_manner"),
                                legacy_core_elements.get("hasManner"),
                            )
                            instance_text = _pick_text(
                                row_raw.get("instance"),
                                legacy_core_elements.get("has_instance"),
                                legacy_core_elements.get("hasInstance"),
                            )
                            instance_pairs_raw = _json_arr(row_raw.get("instance_pairs_json"))
                            instance_pairs: list[dict[str, Any]] = []
                            if instance_pairs_raw and all(isinstance(item, dict) for item in instance_pairs_raw):
                                instance_pairs = [dict(item) for item in instance_pairs_raw if isinstance(item, dict)]
                            if not instance_pairs:
                                parsed_instance = _json_arr(instance_text)
                                if parsed_instance and all(isinstance(item, dict) for item in parsed_instance):
                                    instance_pairs = [dict(item) for item in parsed_instance if isinstance(item, dict)]
                            core_elements: dict[str, Any] = {
                                "has_agent": agent_text,
                                "has_target": target_text,
                                "has_purpose": purpose_text,
                                "has_manner": manner_text,
                            }
                            if instance_pairs:
                                core_elements["has_instance"] = instance_pairs
                            elif instance_text:
                                core_elements["has_instance"] = instance_text
                            attrs = {
                                "category": "action",
                                "action_class": _txt(row_raw.get("action_class")),
                                "action_name": _txt(row_raw.get("action_name")),
                                "event_label": _txt(row_raw.get("action_zh_name")),
                                "event_nature": "action",
                                "core_elements": core_elements,
                                "agent": agent_text,
                                "target": target_text,
                                "instance": instance_text,
                                "instance_pairs": instance_pairs,
                                "purpose": purpose_text,
                                "manner": manner_text,
                                "implementation_code": _txt(row_raw.get("implementation_code")),
                            }
                            row = row_raw
                            item = {
                                "table": actual_name,
                                "row": row,
                                "attributes_json": _pick_text(row_raw.get("attributes_json"), json.dumps(attrs, ensure_ascii=False)),
                                "attributes": attrs,
                                "category": "action",
                                "class_name": _pick_text(
                                    row_raw.get("action_class"),
                                    row_raw.get("action_name"),
                                    row_raw.get("record_name"),
                                    row_raw.get("record_zh_name"),
                                    row_raw.get("action_zh_name"),
                                ),
                            }
                            index_unstructured_record(item)
                        continue

                    if logical_name == UNSTRUCTURED_DATA_LOGIC_TABLE:
                        where_sql = "workspace_id = :workspace_id AND version_id = :version_id"
                        params = {
                            "workspace_id": workspace_scope_id,
                            "version_id": version_id,
                        }
                        rows = db.execute(
                            text(
                                f"SELECT * FROM {actual_name} WHERE {where_sql}"
                            ),
                            params,
                        ).fetchall()
                        for row_obj in rows:
                            row_raw = dict(row_obj._mapping)
                            involved_entities_raw = _pick_text(
                                row_raw.get("involved_entities"),
                                row_raw.get("involved_entities_json"),
                            )
                            involved_entities_arr = _json_arr(involved_entities_raw)
                            involved_entities_value: Any = (
                                involved_entities_arr
                                if involved_entities_arr
                                else _txt(involved_entities_raw)
                            )
                            attrs = {
                                "category": "rule",
                                "logic_title": _txt(row_raw.get("title")),
                                "logic_content": _txt(row_raw.get("content")),
                                "involved_entities": involved_entities_value,
                                "involved_entity_list": involved_entities_arr,
                            }
                            row = row_raw
                            item = {
                                "table": actual_name,
                                "row": row,
                                "attributes_json": _pick_text(
                                    row_raw.get("attributes_json"),
                                    json.dumps(attrs, ensure_ascii=False),
                                ),
                                "attributes": attrs,
                                "category": "rule",
                                "class_name": _pick_text(
                                    row_raw.get("title"),
                                    row_raw.get("record_name"),
                                    row_raw.get("record_zh_name"),
                                    "业务规则",
                                ),
                            }
                            index_unstructured_record(item)
                        continue

                    rows = db.execute(
                        text(
                            f"SELECT * FROM {actual_name} WHERE workspace_id = :workspace_id AND version_id = :version_id"
                        ),
                        {
                            "workspace_id": workspace_scope_id,
                            "version_id": version_id,
                        },
                    ).fetchall()
                    for row_obj in rows:
                        row = dict(row_obj._mapping)
                        attrs = _json_obj(row.get("attributes_json"))
                        category = _pick_text(attrs.get("category"), record_category_default(logical_name)).lower()
                        class_name = derive_unstructured_class_name(attrs, row)
                        table_name_for_item = (
                            UNSTRUCTURED_DATA_ENTITY_CORE_TABLE
                            if logical_name == UNSTRUCTURED_DATA_ENTITY_CORE_TABLE
                            else actual_name
                        )
                        item = {
                            "table": table_name_for_item,
                            "row": row,
                            "attributes_json": _txt(row.get("attributes_json")),
                            "attributes": attrs,
                            "category": category,
                            "class_name": class_name,
                        }
                        index_unstructured_record(item)
        except (SQLAlchemyError, HTTPException, Exception) as exc:
            unstructured_load_error = str(exc)
        finally:
            if engine is not None:
                try:
                    engine.dispose()
                except Exception:
                    pass

    def candidate_lookup_keys(entity: dict[str, Any]) -> set[str]:
        keys: set[str] = set()
        for raw in (
            entity.get("name"),
            entity.get("original_name"),
            entity.get("source_table"),
        ):
            for form in _keyword_forms(raw):
                keys.add(form)
        return keys

    def candidate_category_filter(entity: dict[str, Any]) -> set[str]:
        kind = _txt(entity.get("class_kind")).lower()
        if kind == "action":
            return {"action"}
        if kind == "event":
            return {"event", "action"}
        if kind in {"rule", "logic"}:
            return {"rule"}
        if kind in {"entity", "metric", "other"}:
            return {"entity", "entity_type", "rule"}
        return set()

    def match_unstructured_records(entity: dict[str, Any]) -> list[dict[str, Any]]:
        lookup_keys = candidate_lookup_keys(entity)
        class_kind = _txt(entity.get("class_kind")).lower()
        is_logic_target = class_kind in {"rule", "logic"}
        source_type = resolve_entity_source_type(entity)
        preferred_doc_ids: set[str] = {
            _txt(doc_id)
            for doc_id in (entity.get("source_doc_ids") if isinstance(entity.get("source_doc_ids"), list) else [])
            if _txt(doc_id)
        }
        preferred_doc_id = _txt(entity.get("source_doc_id"))
        if preferred_doc_id:
            preferred_doc_ids.add(preferred_doc_id)
        category_filter = candidate_category_filter(entity)
        selected_property_lookup = {
            token.casefold()
            for token in _entity_property_tokens(entity)
            if token
        }
        seen: set[str] = set()
        matched: list[dict[str, Any]] = []

        def _extract_rule_codes(value: Any) -> set[str]:
            text = _txt(value)
            if not text:
                return set()
            return {
                _txt(code).upper()
                for code in re.findall(r"\b([A-Za-z][A-Za-z0-9]*(?:-[A-Za-z0-9]+)+)\b", text)
                if _txt(code)
            }

        def _normalize_logic_title(value: Any) -> str:
            raw = _txt(value)
            if not raw:
                return ""
            lowered = raw.lower().strip()
            lowered = re.sub(r"(logic|rule)\s*$", "", lowered).strip()
            return _normalize_match_text(lowered)

        entity_raw_titles = [
            entity.get("name"),
            entity.get("original_name"),
        ]
        entity_codes: set[str] = set()
        for raw in entity_raw_titles:
            entity_codes.update(_extract_rule_codes(raw))
        entity_titles = {
            _normalize_logic_title(raw)
            for raw in entity_raw_titles
            if _normalize_logic_title(raw)
        }

        def logic_item_matches(item: dict[str, Any]) -> bool:
            if not is_logic_target:
                return True
            category = _txt(item.get("category")).lower()
            if category and category != "rule":
                return False
            row = item.get("row") if isinstance(item.get("row"), dict) else {}
            attrs = item.get("attributes") if isinstance(item.get("attributes"), dict) else _json_obj(item.get("attributes_json"))
            item_raw_titles = [
                row.get("title"),
                attrs.get("logic_title"),
                row.get("record_name"),
                row.get("record_zh_name"),
                item.get("class_name"),
            ]
            item_codes: set[str] = set()
            for raw in item_raw_titles:
                item_codes.update(_extract_rule_codes(raw))
            item_titles = {
                _normalize_logic_title(raw)
                for raw in item_raw_titles
                if _normalize_logic_title(raw)
            }

            if entity_codes and item_codes:
                return bool(entity_codes.intersection(item_codes))
            if entity_codes and not item_codes:
                return False
            if item_codes and not entity_codes:
                return False
            if entity_titles and item_titles:
                return bool(entity_titles.intersection(item_titles))
            return False

        def derive_row_record_key(row: dict[str, Any], table_name: str, fallback_key: str) -> str:
            table_token = _txt(table_name) or "unstructured_data"
            explicit = _txt(row.get("record_key"))
            if explicit:
                return explicit
            row_id = _txt(row.get("id"))
            if row_id:
                return f"{table_token}:{row_id}"
            instance_name_raw = row.get("instance_name")
            instance_name_arr = _json_arr(instance_name_raw)
            instance_name = _txt(instance_name_arr[0]) if instance_name_arr else _txt(instance_name_raw)
            if instance_name:
                return f"{table_token}:instance:{instance_name}"
            return fallback_key

        def row_doc_id_set(row: dict[str, Any]) -> set[str]:
            values: set[str] = set()
            single = _txt(row.get("source_doc_id"))
            if single:
                values.add(single)
            for item in _json_arr(row.get("source_doc_ids_json")):
                token = _txt(item)
                if token:
                    values.add(token)
            return values

        def item_matches_fallback(item: dict[str, Any]) -> bool:
            row = item.get("row") if isinstance(item.get("row"), dict) else {}
            table_name = _txt(item.get("table")).casefold()
            if table_name != UNSTRUCTURED_DATA_ENTITY_CORE_TABLE.casefold():
                return False
            if preferred_doc_ids:
                row_docs = row_doc_id_set(row)
                if row_docs and row_docs.isdisjoint(preferred_doc_ids):
                    return False
            category = _txt(item.get("category")).lower()
            if category_filter and category and category not in category_filter:
                return False
            if selected_property_lookup:
                attrs = item.get("attributes") if isinstance(item.get("attributes"), dict) else _json_obj(item.get("attributes_json"))
                attr_keys = { _txt(key).casefold() for key in attrs.keys() if _txt(key) }
                if attr_keys and selected_property_lookup.isdisjoint(attr_keys):
                    return False
            return True

        def collect(*, strict_category: bool) -> None:
            for key in lookup_keys:
                for item in unstructured_index.get(key, []):
                    row = item.get("row") if isinstance(item.get("row"), dict) else {}
                    rec_key = derive_row_record_key(
                        row,
                        _txt(item.get("table")),
                        fallback_key=f"unstructured:{key}:{len(seen) + 1}",
                    )
                    if not rec_key or rec_key in seen:
                        continue
                    row_doc_id = _txt(row.get("source_doc_id"))
                    if preferred_doc_ids and row_doc_id and row_doc_id not in preferred_doc_ids:
                        continue
                    category = _txt(item.get("category")).lower()
                    if strict_category and category_filter and category and category not in category_filter:
                        continue
                    if not logic_item_matches(item):
                        continue
                    seen.add(rec_key)
                    matched.append(item)

        def collect_fallback_by_docs() -> None:
            for item in unstructured_records_all:
                if not item_matches_fallback(item):
                    continue
                row = item.get("row") if isinstance(item.get("row"), dict) else {}
                rec_key = derive_row_record_key(
                    row,
                    _txt(item.get("table")),
                    fallback_key=f"unstructured:fallback:{len(seen) + 1}",
                )
                if not rec_key or rec_key in seen:
                    continue
                seen.add(rec_key)
                matched.append(item)

        if lookup_keys:
            collect(strict_category=True)
            if not matched and category_filter:
                collect(strict_category=False)
        if is_logic_target and matched:
            def _logic_score(item: dict[str, Any]) -> tuple[int, int, str, str]:
                row = item.get("row") if isinstance(item.get("row"), dict) else {}
                attrs = item.get("attributes") if isinstance(item.get("attributes"), dict) else _json_obj(item.get("attributes_json"))
                raw_titles = [
                    row.get("title"),
                    attrs.get("logic_title"),
                    row.get("record_name"),
                    row.get("record_zh_name"),
                    item.get("class_name"),
                ]
                item_codes: set[str] = set()
                for raw in raw_titles:
                    item_codes.update(_extract_rule_codes(raw))
                item_titles = {
                    _normalize_logic_title(raw)
                    for raw in raw_titles
                    if _normalize_logic_title(raw)
                }
                code_hit = 1 if (entity_codes and item_codes and entity_codes.intersection(item_codes)) else 0
                title_hit = 1 if (entity_titles and item_titles and entity_titles.intersection(item_titles)) else 0
                return (code_hit, title_hit, _txt(row.get("created_at")), _txt(row.get("record_key")))

            matched.sort(key=_logic_score, reverse=True)
            matched = [matched[0]]
        if not matched and source_type == "unstructured" and preferred_doc_ids and not is_logic_target:
            # 允许实体重命名后，仍可按文档绑定回查 entity_core 实例
            collect_fallback_by_docs()
        matched.sort(key=lambda item: (_txt((item.get("row") or {}).get("created_at")), _txt((item.get("row") or {}).get("record_key"))))
        return matched

    def build_unstructured_runtime(
        eid: str,
        entity: dict[str, Any],
        records: list[dict[str, Any]],
    ) -> dict[str, Any] | None:
        if not records:
            return None
        entity_name = _txt(entity.get("original_name")) or _txt(entity.get("name")) or eid
        class_kind_token = _infer_class_kind(
            entity.get("class_kind"),
            fallback_name=entity_name,
        )
        selected_property_lookup = {
            token.casefold()
            for token in _entity_property_tokens(entity)
            if token
        }
        columns: set[str] = set()
        idx_map: dict[str, defaultdict[str, list[str]]] = {}
        used_record_keys: set[str] = set()
        runtime_records: list[dict[str, Any]] = []
        runtime_table = _txt(records[0].get("table")) or "unstructured_data"

        def _extract_instance_maps_for_runtime(row_data: dict[str, Any], props: dict[str, Any]) -> list[dict[str, str]]:
            candidate_values: list[Any] = [
                row_data.get("instance"),
                props.get("instance"),
                row_data.get("instance_pairs_json"),
                props.get("instance_pairs_json"),
                row_data.get("has_instance"),
                props.get("has_instance"),
                props.get("hasInstance"),
            ]
            row_core = _json_obj(row_data.get("core_elements_json"))
            if row_core:
                candidate_values.extend(
                    [
                        row_core.get("instance"),
                        row_core.get("has_instance"),
                        row_core.get("hasInstance"),
                    ]
                )
            prop_core = _json_obj(props.get("core_elements"))
            if prop_core:
                candidate_values.extend(
                    [
                        prop_core.get("instance"),
                        prop_core.get("has_instance"),
                        prop_core.get("hasInstance"),
                    ]
                )
            maps: list[dict[str, str]] = []
            seen_map: set[str] = set()
            for raw in candidate_values:
                for mapped in _normalize_typed_instance_maps(raw):
                    marker = json.dumps(mapped, ensure_ascii=False, sort_keys=True)
                    if marker in seen_map:
                        continue
                    seen_map.add(marker)
                    maps.append(mapped)
            return maps

        def _compose_unstructured_instance_key(base_record_key: str, instance_index: int) -> str:
            entity_prefix = _txt(entity_name) or eid or "unstructured"
            base_token = re.sub(r"[^A-Za-z0-9_\-\u4e00-\u9fff]+", "_", _txt(base_record_key)).strip("_")
            if not base_token:
                base_token = "record"
            return f"{entity_prefix}::{base_token}::{instance_index}"

        def _parse_json_any(raw_value: Any) -> Any:
            if isinstance(raw_value, (dict, list)):
                return raw_value
            raw_text = _txt(raw_value)
            if not raw_text:
                return None
            try:
                return json.loads(raw_text)
            except Exception:
                return None

        def _normalize_entity_core_instance_names(raw_value: Any) -> list[str]:
            values: list[Any] = []
            parsed = _parse_json_any(raw_value)
            if isinstance(parsed, list):
                values = parsed
            elif _txt(raw_value):
                values = [_txt(raw_value)]
            result: list[str] = []
            seen: set[str] = set()
            for item in values:
                name = _txt(item)
                if not name:
                    continue
                key = name.casefold()
                if key in seen:
                    continue
                seen.add(key)
                result.append(name)
            return result

        def _normalize_entity_core_attribute_rows(*raw_values: Any) -> list[dict[str, Any]]:
            for raw in raw_values:
                parsed = _parse_json_any(raw)
                if isinstance(parsed, dict):
                    return [dict(parsed)]
                if isinstance(parsed, list):
                    items = [dict(item) for item in parsed if isinstance(item, dict)]
                    if items:
                        return items
            return []

        for index, item in enumerate(records, start=1):
            row_raw = item.get("row") if isinstance(item.get("row"), dict) else {}
            row_data: dict[str, Any] = {}
            for col, value in row_raw.items():
                col_name = _txt(col)
                if col_name:
                    row_data[col_name] = value
            rec_key_raw = _txt(row_data.get("record_key")) or f"unstructured:{eid}:{index}"
            if class_kind_token in {"rule", "logic"}:
                rec_key_raw = f"{eid}::{rec_key_raw}"
            current_table = _txt(item.get("table")) or runtime_table
            source_table_name = (
                UNSTRUCTURED_DATA_ENTITY_CORE_TABLE
                if current_table.casefold() == UNSTRUCTURED_DATA_ENTITY_CORE_TABLE.casefold()
                else current_table
            )
            entity_core_attr_rows = _normalize_entity_core_attribute_rows(
                row_data.get("attributes_json"),
                item.get("attributes"),
                item.get("attributes_json"),
            )
            attr_props = (
                dict(entity_core_attr_rows[0])
                if entity_core_attr_rows
                else (item.get("attributes") if isinstance(item.get("attributes"), dict) else _json_obj(item.get("attributes_json")))
            )
            entity_core_instance_names = _normalize_entity_core_instance_names(row_data.get("instance_name"))
            value_source = attr_props if source_table_name == UNSTRUCTURED_DATA_ENTITY_CORE_TABLE else row_data
            props: dict[str, Any] = {
                "source_table": source_table_name or runtime_table,
                "workspace_name": workspace_scope_name,
                "user_id": workspace_scope_user_id,
            }
            if source_table_name == UNSTRUCTURED_DATA_ENTITY_CORE_TABLE:
                # .md 抽取实例必须写入 attributes_json 的全部属性，不受实体 properties 过滤
                include_selected_props(props, value_source, set())
            else:
                include_selected_props(props, value_source, selected_property_lookup)
            props["source_table"] = source_table_name or runtime_table
            props["workspace_name"] = workspace_scope_name
            props["user_id"] = workspace_scope_user_id
            if source_table_name.casefold() == UNSTRUCTURED_DATA_ENTITY_CORE_TABLE.casefold() and entity_core_instance_names:
                props["instance_name"] = entity_core_instance_names[0]
            is_logic_record = (
                class_kind_token == "rule"
                or source_table_name.casefold() == UNSTRUCTURED_DATA_LOGIC_TABLE.casefold()
            )
            if is_logic_record:
                logic_title = _pick_text(
                    row_data.get("title"),
                    attr_props.get("logic_title"),
                    attr_props.get("title"),
                )
                logic_content = _pick_text(
                    row_data.get("content"),
                    attr_props.get("logic_content"),
                    attr_props.get("content"),
                )
                involved_entities_value: Any = _pick_text(
                    row_data.get("involved_entities"),
                    row_data.get("involved_entities_json"),
                )
                if not _txt(involved_entities_value):
                    involved_entities_value = attr_props.get("involved_entities")
                safe_involved_entities = _safe_val(involved_entities_value)
                props["title"] = logic_title
                props["content"] = logic_content
                props["involved_entities"] = "" if safe_involved_entities is None else safe_involved_entities
                props["class_kind"] = "logic"

            is_action_record = (
                class_kind_token == "action"
                or source_table_name.casefold() == UNSTRUCTURED_DATA_ACTIONS_TABLE.casefold()
            )
            if is_action_record:
                for a_key in ["agent", "target", "instance", "purpose", "manner", "implementation_code"]:
                    a_val = row_data.get(a_key)
                    if not _txt(a_val):
                        a_val = attr_props.get(a_key)
                    safe_a_val = _safe_val(a_val)
                    props[a_key] = "" if safe_a_val is None else safe_a_val

            is_event_record = (
                class_kind_token == "event"
                or source_table_name.casefold() == UNSTRUCTURED_DATA_EVENTS_TABLE.casefold()
            )
            if is_event_record:
                row_attr_props = _json_obj(row_data.get("attributes_json"))
                row_core_props = _json_obj(row_data.get("core_elements_json"))
                prop_attr_props = _json_obj(props.get("attributes_json"))
                prop_core_props = _json_obj(props.get("core_elements"))
                event_field_aliases = {
                    "at_time": ["at_time", "event_at_time", "atTime", "eventAtTime"],
                    "at_place": ["at_place", "event_at_place", "atPlace", "eventAtPlace"],
                    "has_participant": ["has_participant", "has_participant_list", "event_has_participant", "eventHasParticipant"],
                    "has_result": ["has_result", "event_has_result", "hasResult", "eventHasResult"],
                    "has_precondition": ["has_precondition", "event_has_precondition", "hasPrecondition", "eventHasPrecondition"],
                    "instance": ["instance", "event_instance", "instance_values", "instance_maps", "eventInstance"],
                }
                for e_key, aliases in event_field_aliases.items():
                    e_val: Any = ""
                    for alias in aliases:
                        e_val = row_data.get(alias)
                        if _txt(e_val) or isinstance(e_val, (list, dict)):
                            break
                        e_val = row_attr_props.get(alias)
                        if _txt(e_val) or isinstance(e_val, (list, dict)):
                            break
                        e_val = row_core_props.get(alias)
                        if _txt(e_val) or isinstance(e_val, (list, dict)):
                            break
                        e_val = attr_props.get(alias)
                        if _txt(e_val) or isinstance(e_val, (list, dict)):
                            break
                        e_val = prop_attr_props.get(alias)
                        if _txt(e_val) or isinstance(e_val, (list, dict)):
                            break
                        e_val = prop_core_props.get(alias)
                        if _txt(e_val) or isinstance(e_val, (list, dict)):
                            break
                    safe_e_val = _safe_val(e_val)
                    props[e_key] = "" if safe_e_val is None else safe_e_val

            expanded_records: list[tuple[str, dict[str, Any], dict[str, Any]]] = []
            if (
                source_table_name.casefold() == UNSTRUCTURED_DATA_ENTITY_CORE_TABLE.casefold()
                and class_kind_token == "entity"
            ):
                split_count = max(len(entity_core_instance_names), len(entity_core_attr_rows))
                if split_count > 1:
                    for split_idx in range(split_count):
                        instance_name = (
                            entity_core_instance_names[split_idx]
                            if split_idx < len(entity_core_instance_names)
                            else (
                                entity_core_instance_names[0]
                                if entity_core_instance_names
                                else f"{entity_name}_{split_idx + 1}"
                            )
                        )
                        attr_row = (
                            dict(entity_core_attr_rows[split_idx])
                            if split_idx < len(entity_core_attr_rows)
                            else (
                                dict(entity_core_attr_rows[0])
                                if entity_core_attr_rows
                                else {}
                            )
                        )
                        split_key = _compose_unstructured_instance_key(rec_key_raw, split_idx + 1)
                        split_row = dict(row_data)
                        split_row["record_key"] = split_key
                        split_row["instance_name"] = instance_name
                        if attr_row:
                            try:
                                split_row["attributes_json"] = json.dumps(attr_row, ensure_ascii=False)
                            except Exception:
                                split_row["attributes_json"] = row_data.get("attributes_json")
                        split_props: dict[str, Any] = {
                            "source_table": source_table_name or runtime_table,
                            "workspace_name": workspace_scope_name,
                            "user_id": workspace_scope_user_id,
                            "instance_name": instance_name,
                        }
                        include_selected_props(split_props, attr_row, set())
                        split_props["source_table"] = source_table_name or runtime_table
                        split_props["workspace_name"] = workspace_scope_name
                        split_props["user_id"] = workspace_scope_user_id
                        split_props["instance_name"] = instance_name
                        expanded_records.append((split_key, split_row, split_props))
            elif class_kind_token in {"action", "event"}:
                instance_maps = _extract_instance_maps_for_runtime(row_data, props)
                for map_idx, instance_map in enumerate(instance_maps, start=1):
                    try:
                        instance_text = json.dumps([instance_map], ensure_ascii=False)
                    except Exception:
                        instance_text = _txt(row_data.get("instance"))
                    split_key = _compose_unstructured_instance_key(rec_key_raw, map_idx)
                    split_row = dict(row_data)
                    split_props = dict(props)
                    split_row["record_key"] = split_key
                    split_props["record_key"] = split_key
                    split_row["instance"] = instance_text
                    split_props["instance"] = instance_text
                    if class_kind_token == "action":
                        split_props["has_instance"] = instance_text
                        split_props["hasInstance"] = instance_text
                    expanded_records.append((split_key, split_row, split_props))
            if not expanded_records:
                expanded_records.append((rec_key_raw, row_data, props))

            for rec_key_seed, row_for_record, props_for_record in expanded_records:
                rec_key = rec_key_seed
                counter = 2
                while rec_key in used_record_keys:
                    rec_key = f"{rec_key_seed}#{counter}"
                    counter += 1
                used_record_keys.add(rec_key)

                row_current = dict(row_for_record)
                props_current = dict(props_for_record)
                row_current["record_key"] = rec_key
                props_current["record_key"] = rec_key

                for col, value in row_current.items():
                    columns.add(col)
                    idx_bucket = idx_map.setdefault(col, defaultdict(list))
                    norm_value = _norm(value)
                    if norm_value:
                        idx_bucket[norm_value].append(rec_key)

                runtime_records.append(
                    {
                        "record_key": rec_key,
                        "row": row_current,
                        "props": props_current,
                        "is_virtual_instance": False,
                    }
                )

        if not runtime_records:
            return None

        ordered_columns = sorted(columns)
        pk_column = ""
        for col in ordered_columns:
            if _txt(col).lower() == "record_key":
                pk_column = col
                break
        return {
            "entity": entity,
            "table": runtime_table,
            "columns": ordered_columns,
            "column_map": {_txt(col).lower(): _txt(col) for col in ordered_columns},
            "pk": pk_column,
            "indexes": idx_map,
            "records": runtime_records,
            "virtual": False,
            "unstructured": True,
            "foreign_keys": [],
        }

    load_unstructured_records()

    def register_virtual_entity(entity_id: str, entity: dict[str, Any], reason: str) -> None:
        eid = _txt(entity_id)
        if not eid:
            return
        if eid in runtime and runtime[eid].get("records"):
            return
        record_key = f"virtual:{eid}"
        props = {
            "source_table": "",
            "workspace_name": workspace_scope_name,
            "user_id": workspace_scope_user_id,
        }
        
        entity_name = _txt(entity.get("original_name")) or _txt(entity.get("name")) or eid
        class_kind_token = _infer_class_kind(
            entity.get("class_kind"),
            fallback_name=entity_name,
        )
        if class_kind_token == "action":
            for a_key in ["agent", "target", "instance", "purpose", "manner", "implementation_code"]:
                props[a_key] = ""
        elif class_kind_token == "event":
            for e_key in ["at_time", "at_place", "has_participant", "has_result", "has_precondition", "instance"]:
                props[e_key] = ""
        elif class_kind_token == "rule" or class_kind_token == "logic":
            props["title"] = ""
            props["content"] = ""
            props["involved_entities"] = ""
            props["class_kind"] = "logic"

        runtime[eid] = {
            "entity": entity,
            "table": "",
            "columns": [],
            "column_map": {},
            "pk": "",
            "indexes": {},
            "records": [{"record_key": record_key, "row": {}, "props": props, "is_virtual_instance": True}],
            "virtual": True,
            "virtual_reason": _txt(reason),
            "foreign_keys": [],
        }

    used_logic_source_record_keys: set[str] = set()

    try:
        for eid, entity in entity_map.items():
            table = _txt(entity.get("source_table"))
            source_type = resolve_entity_source_type(entity)
            selected_property_lookup = {
                token.casefold()
                for token in _entity_property_tokens(entity)
                if token
            }
            structured_failure_reason = ""
            loaded_from_structured = False

            if table:
                if not VALID_TABLE_RE.fullmatch(table):
                    structured_failure_reason = "source_table invalid"
                else:
                    entity_connection_id = _as_int(entity.get("connection_id"), 0)
                    if entity_connection_id > 0 and entity_connection_id not in connection_by_id:
                        structured_failure_reason = f"connection_id not found: {entity_connection_id}"
                    else:
                        conn_row = connection_by_id.get(entity_connection_id) if entity_connection_id > 0 else latest_conn
                        structured_context = get_structured_context(conn_row)
                        tables = structured_context.get("tables") if isinstance(structured_context.get("tables"), dict) else {}
                        actual = tables.get(table.lower())
                        if not actual:
                            structured_failure_reason = f"source_table not found: {table}"
                        else:
                            try:
                                with structured_context["engine"].connect() as db:
                                    result = db.execute(text(f"SELECT * FROM {actual}"))
                                    cols = [str(c) for c in result.keys()]
                                    rows = [dict(r._mapping) for r in result]
                                workspace_col = next((col for col in cols if _txt(col).lower() == "workspace_id"), "")
                                if workspace_col:
                                    rows = [
                                        row
                                        for row in rows
                                        if _as_int(row.get(workspace_col), -1) == workspace_scope_id
                                    ]
                            except SQLAlchemyError as exc:
                                structured_failure_reason = f"table read failed: {exc}"
                                cols = []
                                rows = []
                            if cols:
                                pk = _pk_col(actual, cols)
                                idx_map = {col: defaultdict(list) for col in cols}
                                used, records = set(), []
                                for i, row in enumerate(rows, start=1):
                                    pk_text = _txt(row.get(pk)) or str(i)
                                    base = f"{actual}:{pk_text}"
                                    key = base
                                    n = 2
                                    while key in used:
                                        key = f"{base}#{n}"
                                        n += 1
                                    used.add(key)
                                    props = {
                                        "source_table": actual,
                                        "workspace_name": workspace_scope_name,
                                        "user_id": workspace_scope_user_id,
                                    }
                                    for col in cols:
                                        col_text = _txt(col)
                                        col_value = row.get(col)
                                        if not selected_property_lookup or col_text.casefold() in selected_property_lookup:
                                            safe_value = _safe_val(col_value)
                                            props[col_text] = "" if safe_value is None else safe_value
                                        nv = _norm(col_value)
                                        if nv:
                                            idx_map[col][nv].append(key)
                                    props["source_table"] = actual
                                    props["workspace_name"] = workspace_scope_name
                                    props["user_id"] = workspace_scope_user_id
                                    records.append(
                                        {
                                            "record_key": key,
                                            "row": row,
                                            "props": props,
                                            "is_virtual_instance": False,
                                        }
                                    )
                                if records:
                                    runtime[eid] = {
                                        "entity": entity,
                                        "table": actual,
                                        "columns": cols,
                                        "column_map": {_txt(c).lower(): _txt(c) for c in cols},
                                        "pk": pk,
                                        "indexes": idx_map,
                                        "records": records,
                                        "virtual": False,
                                        "foreign_keys": load_structured_foreign_keys(actual, structured_context),
                                    }
                                    loaded_from_structured = True
                                else:
                                    structured_failure_reason = f"table has no rows: {actual}"
                            elif not structured_failure_reason:
                                structured_failure_reason = f"table has no columns: {actual}"
            elif source_type == "structured":
                structured_failure_reason = "source_table empty"

            if loaded_from_structured:
                continue

            unstructured_records = match_unstructured_records(entity)
            entity_kind = _infer_class_kind(
                entity.get("class_kind"),
                fallback_name=_txt(entity.get("original_name")) or _txt(entity.get("name")) or eid,
            )
            if entity_kind in {"rule", "logic"} and unstructured_records:
                filtered_logic_records: list[dict[str, Any]] = []
                for item in unstructured_records:
                    row_obj = item.get("row") if isinstance(item.get("row"), dict) else {}
                    source_logic_key = (
                        _txt(row_obj.get("record_key"))
                        or (_txt(row_obj.get("id")) and f"logic_id:{_txt(row_obj.get('id'))}")
                        or ""
                    )
                    if source_logic_key and source_logic_key in used_logic_source_record_keys:
                        continue
                    filtered_logic_records.append(item)
                unstructured_records = filtered_logic_records
                if unstructured_records:
                    row_obj = unstructured_records[0].get("row") if isinstance(unstructured_records[0].get("row"), dict) else {}
                    source_logic_key = (
                        _txt(row_obj.get("record_key"))
                        or (_txt(row_obj.get("id")) and f"logic_id:{_txt(row_obj.get('id'))}")
                        or ""
                    )
                    if source_logic_key:
                        used_logic_source_record_keys.add(source_logic_key)
            unstructured_runtime = build_unstructured_runtime(eid, entity, unstructured_records)
            if unstructured_runtime is not None:
                runtime[eid] = unstructured_runtime
                continue

            if not structured_failure_reason:
                if table:
                    structured_failure_reason = f"no records matched for source_table: {table}"
                else:
                    structured_failure_reason = "source_table empty"
            if unstructured_load_error:
                reason = f"{structured_failure_reason}; unstructured load failed: {unstructured_load_error}"
            else:
                reason = f"{structured_failure_reason}; no unstructured records matched"
            skipped.append({"entity_id": eid, "reason": reason})
            register_virtual_entity(eid, entity, reason)
    finally:
        for structured_context in structured_contexts.values():
            engine = structured_context.get("engine") if isinstance(structured_context, dict) else None
            if engine is None:
                continue
            try:
                engine.dispose()
            except Exception:
                pass
    return runtime, skipped


def _table_alias_keys(raw_table_name: Any) -> set[str]:
    text = _txt(raw_table_name).lower()
    if not text:
        return set()
    parts = [item for item in re.split(r"[_\-\s]+", text) if item]
    aliases = {text}
    if parts:
        aliases.add(parts[-1])
        aliases.add("".join(parts))
    if text.endswith("s") and len(text) > 3:
        aliases.add(text[:-1])
    for part in parts:
        aliases.add(part)
        if part.endswith("s") and len(part) > 3:
            aliases.add(part[:-1])
    normalized: set[str] = set()
    for alias in aliases:
        compact = re.sub(r"[^a-z0-9]+", "", alias)
        if compact:
            normalized.add(compact)
    return normalized


def _join_pairs(source_meta: dict[str, Any], target_meta: dict[str, Any], rel: dict[str, Any]) -> list[tuple[str, str]]:
    sm = source_meta.get("column_map", {}) if isinstance(source_meta.get("column_map"), dict) else {}
    tm = target_meta.get("column_map", {}) if isinstance(target_meta.get("column_map"), dict) else {}
    spk = _txt(source_meta.get("pk"))
    tpk = _txt(target_meta.get("pk"))
    source_table = _txt(source_meta.get("table"))
    target_table = _txt(target_meta.get("table"))
    weighted: dict[tuple[str, str], int] = {}

    def add(src: Any, tgt: Any, weight: int) -> None:
        src_col = sm.get(_txt(src).lower())
        tgt_col = tm.get(_txt(tgt).lower())
        if not src_col or not tgt_col:
            return
        key = (src_col, tgt_col)
        if key not in weighted or weight > weighted[key]:
            weighted[key] = weight

    explicit_source = _pick_text(
        rel.get("join_source_column"),
        rel.get("foreign_key_column"),
        rel.get("evidence_field"),
    )
    explicit_target = _pick_text(
        rel.get("join_target_column"),
        rel.get("referenced_column"),
        rel.get("target_field"),
    )
    if explicit_source and explicit_target:
        add(explicit_source, explicit_target, 140)
    elif explicit_source and tpk:
        add(explicit_source, tpk, 136)

    source_fks = source_meta.get("foreign_keys") if isinstance(source_meta.get("foreign_keys"), list) else []
    target_fks = target_meta.get("foreign_keys") if isinstance(target_meta.get("foreign_keys"), list) else []
    source_table_key = source_table.casefold()
    target_table_key = target_table.casefold()

    for fk in source_fks:
        if not isinstance(fk, dict):
            continue
        fk_target_table = _txt(fk.get("target_table")).casefold()
        if not fk_target_table or fk_target_table != target_table_key:
            continue
        add(fk.get("source_column"), _pick_text(fk.get("target_column"), tpk, "id"), 130)

    for fk in target_fks:
        if not isinstance(fk, dict):
            continue
        fk_target_table = _txt(fk.get("target_table")).casefold()
        if not fk_target_table or fk_target_table != source_table_key:
            continue
        if spk:
            add(spk, fk.get("source_column"), 128)

    hint = ""
    for key in (
        "join_source_column",
        "evidence_field",
        "name",
        "relation_type",
        "original_name",
        "action",
    ):
        m = FIELD_HINT_RE.search(_txt(rel.get(key)))
        if m:
            hint = _txt(m.group(1)).lower()
            break
    if hint:
        if tpk:
            add(hint, tpk, 120)
        add(hint, hint, 116)

    target_aliases: set[str] = set()
    target_aliases.update(_table_alias_keys(target_table))
    target_entity = target_meta.get("entity") if isinstance(target_meta.get("entity"), dict) else {}
    target_aliases.update(_table_alias_keys(target_entity.get("source_table")))
    target_aliases.update(_table_alias_keys(target_entity.get("original_name")))
    target_aliases.update(_table_alias_keys(target_entity.get("name")))

    source_columns = source_meta.get("columns") if isinstance(source_meta.get("columns"), list) else []
    spk_key = spk.lower()
    tpk_key = tpk.lower()
    for source_col_raw in source_columns:
        source_col = _txt(source_col_raw)
        source_low = source_col.lower()
        if not source_col or source_low in {"id", "pk", "key"} or source_low == spk_key:
            continue
        if not source_low.endswith("id"):
            continue
        if source_low.endswith("_id"):
            base = source_low[:-3]
        else:
            base = source_low[:-2]
        base_key = re.sub(r"[^a-z0-9]+", "", base)
        if not base_key:
            continue
        alias_hit = any(
            alias == base_key or alias.endswith(base_key) or base_key.endswith(alias)
            for alias in target_aliases
            if alias
        )
        if alias_hit and tpk:
            add(source_col, tpk, 110)
        if source_low in tm and (source_low == tpk_key or (hint and source_low == hint)):
            add(source_col, source_col, 106)

    return [pair for pair, _ in sorted(weighted.items(), key=lambda item: item[1], reverse=True)]


def _normalize_typed_instance_maps(raw: Any) -> list[dict[str, str]]:
    raw_items: list[Any] = []
    if isinstance(raw, list):
        raw_items = list(raw)
    elif isinstance(raw, dict):
        raw_items = [raw]
    else:
        text = _txt(raw)
        if text:
            try:
                parsed = json.loads(text)
            except Exception:
                parsed = None
            if isinstance(parsed, list):
                raw_items = parsed
            elif isinstance(parsed, dict):
                raw_items = [parsed]

    reserved_keys = {
        "agent",
        "agent_instance",
        "agent_value",
        "agent_entity_type",
        "agent_entity",
        "agent_type",
        "agent_class",
        "target",
        "target_instance",
        "target_value",
        "target_entity_type",
        "target_entity",
        "target_type",
        "target_class",
        "source",
        "from",
        "object",
        "to",
    }
    maps: list[dict[str, str]] = []
    seen: set[str] = set()
    for item in raw_items:
        if not isinstance(item, dict):
            continue
        mapped: dict[str, str] = {}

        agent_entity_type = _pick_text(
            item.get("agent_entity_type"),
            item.get("agent_entity"),
            item.get("agent_type"),
            item.get("agent_class"),
        )
        target_entity_type = _pick_text(
            item.get("target_entity_type"),
            item.get("target_entity"),
            item.get("target_type"),
            item.get("target_class"),
        )
        agent_value = _pick_text(
            item.get("agent"),
            item.get("agent_instance"),
            item.get("source"),
            item.get("from"),
        )
        target_value = _pick_text(
            item.get("target"),
            item.get("target_instance"),
            item.get("object"),
            item.get("to"),
        )
        if agent_entity_type and agent_value and not _is_mostly_numeric_text(agent_value):
            mapped[_txt(agent_entity_type)] = _txt(agent_value)
        if target_entity_type and target_value and not _is_mostly_numeric_text(target_value):
            key = _txt(target_entity_type)
            if key in mapped and _norm(mapped.get(key)) != _norm(target_value):
                mapped[f"{key}_target"] = _txt(target_value)
            else:
                mapped[key] = _txt(target_value)

        for raw_key, raw_value in item.items():
            key_text = _txt(raw_key)
            if not key_text:
                continue
            if key_text.casefold() in reserved_keys:
                continue
            value_text = _txt(raw_value)
            if not value_text or _is_mostly_numeric_text(value_text):
                continue
            if key_text not in mapped:
                mapped[key_text] = value_text

        if not mapped:
            continue
        marker = json.dumps(mapped, ensure_ascii=False, sort_keys=True)
        if marker in seen:
            continue
        seen.add(marker)
        maps.append(mapped)
    return maps


def _instance_entity_key_forms(value: Any) -> set[str]:
    text = _txt(value)
    if not text:
        return set()
    forms: set[str] = set()
    for token in _keyword_forms(text):
        if token:
            forms.add(token)
    normalized = _norm(text)
    if normalized:
        forms.add(normalized)
    compact = _normalize_match_text(text)
    if compact:
        forms.add(compact)

    suffixes = ("_target", "_agent", "target", "agent", "实体类型", "实体", "类型", "类", "table")
    expanded = set(forms)
    for form in list(forms):
        for suffix in suffixes:
            if form.endswith(suffix) and len(form) > len(suffix):
                stripped = form[: -len(suffix)].strip("_- ")
                if stripped:
                    expanded.add(stripped)
    return {item for item in expanded if item}


def _meta_entity_alias_forms(meta: dict[str, Any] | None) -> set[str]:
    if not isinstance(meta, dict):
        return set()
    entity = meta.get("entity") if isinstance(meta.get("entity"), dict) else {}
    raw_aliases = [
        entity.get("name"),
        entity.get("original_name"),
        entity.get("source_table"),
        entity.get("id"),
        meta.get("table"),
    ]
    forms: set[str] = set()
    for raw_alias in raw_aliases:
        forms.update(_instance_entity_key_forms(raw_alias))
        forms.update(_table_alias_keys(raw_alias))
    return forms


def _instance_map_values_for_meta(instance_map: dict[str, str], meta: dict[str, Any] | None) -> list[tuple[str, str]]:
    if not isinstance(instance_map, dict):
        return []
    alias_forms = _meta_entity_alias_forms(meta)
    result: list[tuple[str, str]] = []
    seen: set[tuple[str, str]] = set()
    for raw_key, raw_value in instance_map.items():
        key_text = _txt(raw_key)
        value_text = _txt(raw_value)
        if not key_text or not value_text or _is_mostly_numeric_text(value_text):
            continue
        key_forms = _instance_entity_key_forms(key_text)
        if alias_forms and not key_forms.intersection(alias_forms):
            continue
        marker = (_norm(key_text), _norm(value_text))
        if marker in seen:
            continue
        seen.add(marker)
        result.append((key_text, value_text))
    return result


def _normalize_action_instance_pairs(raw: Any) -> list[dict[str, str]]:
    raw_items: list[Any] = []
    if isinstance(raw, list):
        raw_items = list(raw)
    elif isinstance(raw, dict):
        raw_items = [raw]
    else:
        text = _txt(raw)
        if text:
            try:
                parsed = json.loads(text)
            except Exception:
                parsed = None
            if isinstance(parsed, list):
                raw_items = parsed
            elif isinstance(parsed, dict):
                raw_items = [parsed]

    pairs: list[dict[str, str]] = []
    seen: set[tuple[str, str, str, str]] = set()
    for item in raw_items:
        if not isinstance(item, dict):
            continue
        agent_entity = _pick_text(
            item.get("agent_entity_type"),
            item.get("agent_entity"),
            item.get("agent_type"),
            item.get("agent_class"),
        )
        target_entity = _pick_text(
            item.get("target_entity_type"),
            item.get("target_entity"),
            item.get("target_type"),
            item.get("target_class"),
        )
        agent_value = _pick_text(
            item.get("agent"),
            item.get("agent_instance"),
            item.get("source"),
            item.get("from"),
        )
        target_value = _pick_text(
            item.get("target"),
            item.get("target_instance"),
            item.get("object"),
            item.get("to"),
        )
        if agent_value and target_value:
            pair_key = (_norm(agent_entity), _norm(target_entity), _norm(agent_value), _norm(target_value))
            if pair_key not in seen:
                seen.add(pair_key)
                pairs.append(
                    {
                        "agent_entity_type": _txt(agent_entity),
                        "target_entity_type": _txt(target_entity),
                        "agent": _txt(agent_value),
                        "target": _txt(target_value),
                    }
                )

    for mapped in _normalize_typed_instance_maps(raw):
        keys = list(mapped.keys())
        if len(keys) < 2:
            continue
        for idx in range(0, len(keys) - 1):
            key_a = _txt(keys[idx])
            key_b = _txt(keys[idx + 1])
            val_a = _txt(mapped.get(key_a))
            val_b = _txt(mapped.get(key_b))
            if not val_a or not val_b:
                continue
            pair_key = (_norm(key_a), _norm(key_b), _norm(val_a), _norm(val_b))
            if pair_key in seen:
                continue
            seen.add(pair_key)
            pairs.append(
                {
                    "agent_entity_type": key_a,
                    "target_entity_type": key_b,
                    "agent": val_a,
                    "target": val_b,
                }
            )
    return pairs


def _extract_action_record_instance_pairs(record: dict[str, Any]) -> list[dict[str, str]]:
    row = record.get("row") if isinstance(record.get("row"), dict) else {}
    props = record.get("props") if isinstance(record.get("props"), dict) else {}

    candidate_values: list[Any] = [
        row.get("instance"),
        props.get("instance"),
        row.get("instance_pairs_json"),
        props.get("instance_pairs_json"),
        props.get("has_instance"),
        props.get("hasInstance"),
    ]
    row_core = _json_obj(row.get("core_elements_json"))
    if row_core:
        candidate_values.extend(
            [
                row_core.get("has_instance"),
                row_core.get("hasInstance"),
                row_core.get("instance"),
            ]
        )
    prop_core = _json_obj(props.get("core_elements"))
    if prop_core:
        candidate_values.extend(
            [
                prop_core.get("has_instance"),
                prop_core.get("hasInstance"),
                prop_core.get("instance"),
            ]
        )

    result: list[dict[str, str]] = []
    seen: set[tuple[str, str, str, str]] = set()
    for value in candidate_values:
        for pair in _normalize_action_instance_pairs(value):
            pair_key = (
                _norm(pair.get("agent_entity_type")),
                _norm(pair.get("target_entity_type")),
                _norm(pair.get("agent")),
                _norm(pair.get("target")),
            )
            if pair_key in seen:
                continue
            seen.add(pair_key)
            result.append(pair)
    return result


def _extract_action_record_instance_maps(record: dict[str, Any]) -> list[dict[str, str]]:
    row = record.get("row") if isinstance(record.get("row"), dict) else {}
    props = record.get("props") if isinstance(record.get("props"), dict) else {}

    candidate_values: list[Any] = [
        row.get("instance"),
        props.get("instance"),
        row.get("instance_pairs_json"),
        props.get("instance_pairs_json"),
        props.get("has_instance"),
        props.get("hasInstance"),
    ]
    row_core = _json_obj(row.get("core_elements_json"))
    if row_core:
        candidate_values.extend(
            [
                row_core.get("has_instance"),
                row_core.get("hasInstance"),
                row_core.get("instance"),
            ]
        )
    prop_core = _json_obj(props.get("core_elements"))
    if prop_core:
        candidate_values.extend(
            [
                prop_core.get("has_instance"),
                prop_core.get("hasInstance"),
                prop_core.get("instance"),
            ]
        )

    result: list[dict[str, str]] = []
    seen: set[str] = set()
    for value in candidate_values:
        for mapped in _normalize_typed_instance_maps(value):
            marker = json.dumps(mapped, ensure_ascii=False, sort_keys=True)
            if marker in seen:
                continue
            seen.add(marker)
            result.append(mapped)
    return result


def _resolve_action_instance_role(rel: dict[str, Any]) -> str:
    relation_text = " ".join(
        [
            _txt(rel.get("relation_type")).lower(),
            _txt(rel.get("original_name")).lower(),
            _txt(rel.get("name")).lower(),
            _txt(rel.get("action")).lower(),
        ]
    )
    if not relation_text:
        return "both"

    agent_tokens = (
        "has_agent",
        "has_actor",
        "performed_by",
        "agent",
        "actor",
        "buyer",
        "seller",
        "initiator",
        "creator",
        "发起",
        "发起者",
        "执行",
        "执行者",
        "主体",
        "买方",
        "卖方",
        "负责人",
    )
    target_tokens = (
        "has_target",
        "object_of_action",
        "target",
        "object",
        "product",
        "affected",
        "participant",
        "recipient",
        "受影响",
        "对象",
        "客体",
        "标的",
        "目标",
        "产物",
        "参与者",
    )

    agent_hit = any(token in relation_text for token in agent_tokens)
    target_hit = any(token in relation_text for token in target_tokens)
    if agent_hit and not target_hit:
        return "agent"
    if target_hit and not agent_hit:
        return "target"
    return "both"


def _normalize_event_instance_values(raw: Any) -> list[str]:
    values: list[str] = []
    seen: set[str] = set()

    def _append_value(value: Any) -> None:
        text = _txt(value)
        if not text or _is_mostly_numeric_text(text):
            return
        key = _norm(text)
        if not key or key in seen:
            return
        seen.add(key)
        values.append(text)

    def _walk(item: Any) -> None:
        if item is None:
            return
        if isinstance(item, (list, tuple, set)):
            for child in item:
                _walk(child)
            return
        if isinstance(item, dict):
            candidate = _pick_text(
                item.get("instance"),
                item.get("target_instance"),
                item.get("participant_instance"),
                item.get("target"),
                item.get("participant"),
                item.get("name"),
                item.get("value"),
                item.get("text"),
                item.get("agent"),
                item.get("actor"),
                item.get("object"),
            )
            if candidate:
                _append_value(candidate)
            else:
                for value in item.values():
                    if not isinstance(value, (dict, list, tuple, set)):
                        _append_value(value)
            return
        if isinstance(item, str):
            parsed_arr = _json_arr(item)
            if parsed_arr:
                _walk(parsed_arr)
                return
            parsed_obj = _json_obj(item)
            if parsed_obj:
                _walk(parsed_obj)
                return
        _append_value(item)

    _walk(raw)
    return values


def _resolve_event_instance_role(rel: dict[str, Any]) -> str:
    relation_text = " ".join(
        [
            _txt(rel.get("relation_type")).lower(),
            _txt(rel.get("original_name")).lower(),
            _txt(rel.get("name")).lower(),
            _txt(rel.get("action")).lower(),
        ]
    )
    if not relation_text:
        return "participant"
    if any(token in relation_text for token in ("at_time", "occurs_at", "time", "happens_on", "发生时间", "时间")):
        return "time"
    if any(token in relation_text for token in ("at_place", "located_at", "place", "location", "happens_at", "地点", "位置")):
        return "place"
    return "participant"


def _extract_event_record_instance_values(record: dict[str, Any], role: str, peer_meta: dict[str, Any] | None = None) -> list[str]:
    row = record.get("row") if isinstance(record.get("row"), dict) else {}
    props = record.get("props") if isinstance(record.get("props"), dict) else {}
    values: list[str] = []
    seen: set[str] = set()

    def _append_values(raw: Any) -> None:
        for value in _normalize_event_instance_values(raw):
            key = _norm(value)
            if not key or key in seen:
                continue
            seen.add(key)
            values.append(value)

    if role == "time":
        _append_values(
            _pick_text(
                row.get("at_time"),
                props.get("at_time"),
                row.get("occurs_at"),
                props.get("occurs_at"),
                row.get("start_time"),
                props.get("start_time"),
            )
        )
    elif role == "place":
        _append_values(
            _pick_text(
                row.get("at_place"),
                props.get("at_place"),
                row.get("located_at"),
                props.get("located_at"),
            )
        )
    else:
        instance_maps: list[dict[str, str]] = []
        for raw in (
            row.get("instance"),
            props.get("instance"),
            row.get("has_instance"),
            props.get("has_instance"),
        ):
            instance_maps.extend(_normalize_typed_instance_maps(raw))
        if instance_maps:
            for mapped in instance_maps:
                for _, value in _instance_map_values_for_meta(mapped, peer_meta):
                    _append_values(value)
        if values:
            return values

        _append_values(row.get("instance"))
        _append_values(props.get("instance"))
        _append_values(row.get("participants_json"))
        _append_values(props.get("participants_json"))

    # 兜底：若角色位未提取到值，回退到 instance/participants，仍保持“指定实例值匹配”。
    if not values:
        _append_values(row.get("instance"))
        _append_values(props.get("instance"))

    return values


def _build_record_value_index_for_action(meta: dict[str, Any]) -> tuple[dict[str, list[tuple[str, str]]], dict[str, bool]]:
    value_index: dict[str, list[tuple[str, str]]] = defaultdict(list)
    virtual_by_record_key: dict[str, bool] = {}
    seen: set[tuple[str, str, str]] = set()

    records = meta.get("records") if isinstance(meta.get("records"), list) else []
    for item in records:
        if not isinstance(item, dict):
            continue
        record_key = _txt(item.get("record_key"))
        if not record_key:
            continue
        virtual_by_record_key[record_key] = bool(item.get("is_virtual_instance"))
        row = item.get("row") if isinstance(item.get("row"), dict) else {}
        props = item.get("props") if isinstance(item.get("props"), dict) else {}

        def add_value(raw_value: Any, column_name: Any) -> None:
            text_value = _txt(raw_value)
            if not text_value or _is_mostly_numeric_text(text_value):
                return
            forms: set[str] = set()
            norm_text = _norm(text_value)
            if norm_text:
                forms.add(norm_text)
            compact_text = _normalize_match_text(text_value)
            if compact_text:
                forms.add(compact_text)
            forms.update(_keyword_forms(text_value))

            col = _txt(column_name) or "value"
            for form in forms:
                key = _txt(form).lower()
                if not key:
                    continue
                if len(key) < 2 and not re.search(r"[\u4e00-\u9fff]", key):
                    continue
                dedup_key = (key, record_key, col)
                if dedup_key in seen:
                    continue
                seen.add(dedup_key)
                value_index[key].append((record_key, col))

        for col, value in row.items():
            if isinstance(value, (dict, list, tuple, set)):
                continue
            add_value(value, col)
        for col, value in props.items():
            col_key = _txt(col).casefold()
            if col_key in {"workspace_name", "user_id", "source_table", "record_key"}:
                continue
            if isinstance(value, (dict, list, tuple, set)):
                continue
            add_value(value, col)

    return value_index, virtual_by_record_key


def _match_action_instance_value(
    value: Any,
    value_index: dict[str, list[tuple[str, str]]],
) -> list[tuple[str, str]]:
    text_value = _txt(value)
    if not text_value:
        return []

    # Instance-driven joins should be precise: prefer normalized exact forms
    # and avoid token-level fanout that can create pseudo full-connect edges.
    forms: list[str] = []
    norm_text = _norm(text_value)
    if norm_text:
        forms.append(norm_text)
    compact_text = _normalize_match_text(text_value)
    if compact_text and compact_text != norm_text:
        forms.append(compact_text)

    result: list[tuple[str, str]] = []
    seen: set[tuple[str, str]] = set()
    for form in forms:
        key = _txt(form).lower()
        if not key:
            continue
        for row in value_index.get(key, []):
            if row in seen:
                continue
            seen.add(row)
            result.append(row)
    return result


def _edges(workspace_id: int, version_id: int, relations: list[dict[str, Any]], runtime: dict[str, dict[str, Any]]) -> tuple[list[dict[str, Any]], dict[str, int]]:
    edges, counts = [], defaultdict(int)
    seen: set[str] = set()

    def _runtime_scope(meta: dict[str, Any]) -> tuple[str, int]:
        records = meta.get("records") if isinstance(meta.get("records"), list) else []
        for item in records:
            if not isinstance(item, dict):
                continue
            props = item.get("props") if isinstance(item.get("props"), dict) else {}
            row = item.get("row") if isinstance(item.get("row"), dict) else {}
            ws_name = _pick_text(props.get("workspace_name"), row.get("workspace_name"))
            uid_raw: Any = props.get("user_id")
            if uid_raw is None or (isinstance(uid_raw, str) and not uid_raw.strip()):
                uid_raw = row.get("user_id")
            uid = _as_int(uid_raw, 0)
            if ws_name or uid:
                return ws_name, uid
        return "", 0

    for rel in relations:
        rid, sid, tid = _txt(rel.get("id")), _txt(rel.get("source")), _txt(rel.get("target"))
        if not rid or sid not in runtime or tid not in runtime:
            continue
        sm, tm = runtime[sid], runtime[tid]
        name = _txt(rel.get("name")) or "关联"
        rtype = _txt(rel.get("relation_type")) or _txt(rel.get("original_name")) or name
        relation_semantics = _infer_relation_semantics(
            provided=rel.get("relation_semantics"),
            action=rel.get("action"),
            relation_type=rtype,
        )
        if _as_bool(rel.get("is_action")):
            relation_semantics = "action"
        source_entity = sm.get("entity") if isinstance(sm.get("entity"), dict) else {}
        target_entity = tm.get("entity") if isinstance(tm.get("entity"), dict) else {}
        source_kind = _txt(source_entity.get("class_kind")).lower()
        target_kind = _txt(target_entity.get("class_kind")).lower()
        source_is_action = source_kind == "action"
        target_is_action = target_kind == "action"
        source_is_event = source_kind == "event"
        target_is_event = target_kind == "event"
        source_is_logic = source_kind in {"rule", "logic"}
        target_is_logic = target_kind in {"rule", "logic"}
        # Logic/rule instances are materialized as standalone nodes in Neo4j.
        # Do not create any runtime relation edges that involve logic/rule nodes.
        if source_is_logic or target_is_logic:
            continue
        relation_join_mode = (
            "dynamic_semantics"
            if (source_is_action or target_is_action or source_is_event or target_is_event or source_is_logic or target_is_logic)
            else "foreign_key"
        )
        source_workspace_name, source_user_id = _runtime_scope(sm)
        target_workspace_name, target_user_id = _runtime_scope(tm)
        scoped_workspace_name = _pick_text(source_workspace_name, target_workspace_name)
        scoped_user_id = _as_int(source_user_id or target_user_id, 0)

        def append_edge(
            *,
            source_key: str,
            target_key: str,
            join_source_column: str,
            join_target_column: str,
            join_mode: str,
            source_virtual: bool,
            target_virtual: bool,
        ) -> None:
            skey = _txt(source_key)
            tkey = _txt(target_key)
            if not skey or not tkey:
                return
            if sid == tid and skey == tkey:
                return
            rkey = f"{rid}:{skey}->{tkey}:{join_source_column}->{join_target_column}"
            if rkey in seen:
                return
            seen.add(rkey)
            join_source_text = _txt(join_source_column)
            join_target_text = _txt(join_target_column)
            join_column = ""
            if join_source_text and join_target_text:
                join_column = join_source_text if join_source_text == join_target_text else f"{join_source_text}->{join_target_text}"
            else:
                join_column = join_source_text or join_target_text
            props: dict[str, Any] = {
                "relation_type": rtype,
                "join_column": join_column,
                "workspace_name": scoped_workspace_name,
                "user_id": scoped_user_id,
                "source_key": skey,
                "target_key": tkey,
                "relation_name": name,
                "join_mode": relation_join_mode,
                "relation_key": rkey,
            }
            edges.append(
                {
                    "workspace_id": workspace_id,
                    "version_id": version_id,
                    "source_key": skey,
                    "target_key": tkey,
                    "relation_key": rkey,
                    "props": props,
                }
            )
            counts[name] += 1

        if (source_is_event and target_kind not in {"action", "event"}) or (
            target_is_event and source_kind not in {"action", "event"}
        ):
            event_is_source = source_is_event
            event_meta = sm if event_is_source else tm
            peer_meta = tm if event_is_source else sm
            event_records = event_meta.get("records", []) if isinstance(event_meta.get("records"), list) else []
            peer_records = peer_meta.get("records", []) if isinstance(peer_meta.get("records"), list) else []
            if not event_records or not peer_records:
                # Event 关系必须由 instance 指定实例值驱动；未命中时不做全连接兜底。
                continue
            role = _resolve_event_instance_role(rel)
            peer_value_index, peer_virtual_lookup = _build_record_value_index_for_action(peer_meta)
            if not peer_value_index:
                continue

            if role == "time":
                event_join_col = "at_time"
            elif role == "place":
                event_join_col = "at_place"
            else:
                event_join_col = "instance.participant"

            for event_item in event_records:
                if not isinstance(event_item, dict):
                    continue
                event_key = _txt(event_item.get("record_key"))
                if not event_key:
                    continue
                event_virtual = bool(event_item.get("is_virtual_instance"))
                instance_values = _extract_event_record_instance_values(event_item, role, peer_meta)
                if not instance_values:
                    continue
                for raw_value in instance_values:
                    for peer_key, peer_col in _match_action_instance_value(raw_value, peer_value_index):
                        peer_virtual = bool(peer_virtual_lookup.get(peer_key))
                        if event_is_source:
                            append_edge(
                                source_key=event_key,
                                target_key=peer_key,
                                join_source_column=event_join_col,
                                join_target_column=peer_col,
                                join_mode="event_instance",
                                source_virtual=event_virtual,
                                target_virtual=peer_virtual,
                            )
                        else:
                            append_edge(
                                source_key=peer_key,
                                target_key=event_key,
                                join_source_column=peer_col,
                                join_target_column=event_join_col,
                                join_mode="event_instance",
                                source_virtual=peer_virtual,
                                target_virtual=event_virtual,
                            )
            # Event 关系必须严格按 instance 匹配；禁止语义兜底全连接。
            continue

        if (source_is_action and target_kind not in {"action", "event"}) or (
            target_is_action and source_kind not in {"action", "event"}
        ):
            action_is_source = source_is_action
            action_meta = sm if action_is_source else tm
            peer_meta = tm if action_is_source else sm
            action_records = action_meta.get("records", []) if isinstance(action_meta.get("records"), list) else []
            peer_records = peer_meta.get("records", []) if isinstance(peer_meta.get("records"), list) else []
            if not action_records or not peer_records:
                # Action 关系必须由 instance 指定实例对驱动；未命中时不做全连接兜底。
                continue
            role = _resolve_action_instance_role(rel)
            peer_value_index, peer_virtual_lookup = _build_record_value_index_for_action(peer_meta)
            if not peer_value_index:
                continue

            for action_item in action_records:
                if not isinstance(action_item, dict):
                    continue
                action_key = _txt(action_item.get("record_key"))
                if not action_key:
                    continue
                action_virtual = bool(action_item.get("is_virtual_instance"))
                instance_maps = _extract_action_record_instance_maps(action_item)
                instance_pairs = _extract_action_record_instance_pairs(action_item)
                if not instance_maps and not instance_pairs:
                    continue
                matched_from_typed_map = False
                for instance_map in instance_maps:
                    typed_values = _instance_map_values_for_meta(instance_map, peer_meta)
                    if not typed_values:
                        ordered_values = [
                            (_txt(k), _txt(v))
                            for k, v in instance_map.items()
                            if _txt(k) and _txt(v) and not _is_mostly_numeric_text(v)
                        ]
                        if role == "agent" and ordered_values:
                            typed_values = [ordered_values[0]]
                        elif role == "target" and ordered_values:
                            typed_values = [ordered_values[1] if len(ordered_values) > 1 else ordered_values[-1]]
                        elif role == "both":
                            typed_values = ordered_values
                    if not typed_values:
                        continue
                    matched_from_typed_map = True
                    for entity_key, raw_value in typed_values:
                        for peer_key, peer_col in _match_action_instance_value(raw_value, peer_value_index):
                            peer_virtual = bool(peer_virtual_lookup.get(peer_key))
                            if action_is_source:
                                append_edge(
                                    source_key=action_key,
                                    target_key=peer_key,
                                    join_source_column=f"instance.{entity_key}",
                                    join_target_column=peer_col,
                                    join_mode="action_instance",
                                    source_virtual=action_virtual,
                                    target_virtual=peer_virtual,
                                )
                            else:
                                append_edge(
                                    source_key=peer_key,
                                    target_key=action_key,
                                    join_source_column=peer_col,
                                    join_target_column=f"instance.{entity_key}",
                                    join_mode="action_instance",
                                    source_virtual=peer_virtual,
                                    target_virtual=action_virtual,
                                )
                if matched_from_typed_map:
                    continue

                # 兼容旧格式：[{agent: "...", target: "..."}]（无实体类型键）
                for pair in instance_pairs:
                    match_inputs: list[tuple[str, str]] = []
                    if role in {"agent", "both"}:
                        match_inputs.append(("agent", _txt(pair.get("agent"))))
                    if role in {"target", "both"}:
                        match_inputs.append(("target", _txt(pair.get("target"))))
                    for role_name, raw_value in match_inputs:
                        if not raw_value:
                            continue
                        for peer_key, peer_col in _match_action_instance_value(raw_value, peer_value_index):
                            peer_virtual = bool(peer_virtual_lookup.get(peer_key))
                            if action_is_source:
                                append_edge(
                                    source_key=action_key,
                                    target_key=peer_key,
                                    join_source_column=f"instance.{role_name}",
                                    join_target_column=peer_col,
                                    join_mode="action_instance",
                                    source_virtual=action_virtual,
                                    target_virtual=peer_virtual,
                                )
                            else:
                                append_edge(
                                    source_key=peer_key,
                                    target_key=action_key,
                                    join_source_column=peer_col,
                                    join_target_column=f"instance.{role_name}",
                                    join_mode="action_instance",
                                    source_virtual=peer_virtual,
                                    target_virtual=action_virtual,
                                )
            # Action 关系必须严格按 instance 配对；禁止语义兜底全连接。
            continue

        if source_is_action or target_is_action or source_is_event or target_is_event:
            # Any remaining relation that still involves action/event must not
            # fall back to semantic/schema fanout. Keep it instance-driven only.
            continue

        pairs = _join_pairs(sm, tm, rel)
        matched = False
        if pairs:
            for src in sm.get("records", []):
                source_row = src.get("row", {}) if isinstance(src.get("row"), dict) else {}
                source_virtual = bool(src.get("is_virtual_instance"))
                for sc, tc in pairs:
                    nv = _norm(source_row.get(sc))
                    if not nv:
                        continue
                    target_keys = tm.get("indexes", {}).get(tc, {}).get(nv, [])
                    for target_key in target_keys:
                        append_edge(
                            source_key=_txt(src.get("record_key")),
                            target_key=_txt(target_key),
                            join_source_column=sc,
                            join_target_column=tc,
                            join_mode="value_match",
                            source_virtual=source_virtual,
                            target_virtual=False,
                        )
                        matched = True
        if matched:
            continue

        source_records = sm.get("records", []) if isinstance(sm.get("records"), list) else []
        target_records = tm.get("records", []) if isinstance(tm.get("records"), list) else []
        if not source_records or not target_records:
            continue

        def append_semantic_fallback_edges(join_mode: str) -> bool:
            appended = False
            target_by_doc: dict[str, list[dict[str, Any]]] = defaultdict(list)
            for target_item in target_records:
                target_row = target_item.get("row") if isinstance(target_item.get("row"), dict) else {}
                target_doc_id = _txt(target_row.get("source_doc_id"))
                if target_doc_id:
                    target_by_doc[target_doc_id].append(target_item)

            emitted = 0
            for source_item in source_records:
                if emitted >= MAX_VIRTUAL_EDGE_FANOUT:
                    break
                source_row = source_item.get("row") if isinstance(source_item.get("row"), dict) else {}
                source_doc_id = _txt(source_row.get("source_doc_id"))
                candidate_targets = target_by_doc.get(source_doc_id, []) if source_doc_id else []
                if not candidate_targets:
                    candidate_targets = target_records[:1]
                for target_item in candidate_targets[:3]:
                    append_edge(
                        source_key=_txt(source_item.get("record_key")),
                        target_key=_txt(target_item.get("record_key")),
                        join_source_column="source_doc_id",
                        join_target_column="source_doc_id",
                        join_mode=join_mode,
                        source_virtual=bool(source_item.get("is_virtual_instance")),
                        target_virtual=bool(target_item.get("is_virtual_instance")),
                    )
                    emitted += 1
                    appended = True
                    if emitted >= MAX_VIRTUAL_EDGE_FANOUT:
                        break
            return appended

        source_virtual_meta = bool(sm.get("virtual"))
        target_virtual_meta = bool(tm.get("virtual"))
        source_unstructured_meta = bool(sm.get("unstructured")) or _txt(source_entity.get("source_type")).lower() == "unstructured"
        target_unstructured_meta = bool(tm.get("unstructured")) or _txt(target_entity.get("source_type")).lower() == "unstructured"
        should_semantic_fallback = relation_semantics == "action" or source_unstructured_meta or target_unstructured_meta

        if not source_virtual_meta and not target_virtual_meta:
            if should_semantic_fallback:
                append_semantic_fallback_edges("semantic_fallback")
            continue

        if not should_semantic_fallback:
            # Structured/object relations must rely on explicit FK/value joins; do not expand virtual fanout.
            continue

        # Keep schema-level relations when one/both entities only have virtual instances.
        if source_virtual_meta and target_virtual_meta:
            append_edge(
                source_key=_txt(source_records[0].get("record_key")),
                target_key=_txt(target_records[0].get("record_key")),
                join_source_column=SCHEMA_FALLBACK_JOIN_TOKEN,
                join_target_column=SCHEMA_FALLBACK_JOIN_TOKEN,
                join_mode="schema_fallback",
                source_virtual=True,
                target_virtual=True,
            )
            continue

        if source_virtual_meta:
            source_key = _txt(source_records[0].get("record_key"))
            for target in target_records[:MAX_VIRTUAL_EDGE_FANOUT]:
                append_edge(
                    source_key=source_key,
                    target_key=_txt(target.get("record_key")),
                    join_source_column=SCHEMA_FALLBACK_JOIN_TOKEN,
                    join_target_column=SCHEMA_FALLBACK_JOIN_TOKEN,
                    join_mode="schema_fallback",
                    source_virtual=True,
                    target_virtual=False,
                )
            continue

        target_key = _txt(target_records[0].get("record_key"))
        for source in source_records[:MAX_VIRTUAL_EDGE_FANOUT]:
            append_edge(
                source_key=_txt(source.get("record_key")),
                target_key=target_key,
                join_source_column=SCHEMA_FALLBACK_JOIN_TOKEN,
                join_target_column=SCHEMA_FALLBACK_JOIN_TOKEN,
                join_mode="schema_fallback",
                source_virtual=False,
                target_virtual=True,
            )
    return edges, counts


def _driver():
    if GraphDatabase is None:
        raise HTTPException(status_code=500, detail="缺少 neo4j 依赖，请先安装 backend/requirements.txt 中的 neo4j")
    if not _txt(NEO4J_URI) or not _txt(NEO4J_USER) or not _txt(NEO4J_PASSWORD):
        raise HTTPException(status_code=400, detail="Neo4j 连接配置不完整，请检查 NEO4J_URI/NEO4J_USER/NEO4J_PASSWORD")
    try:
        return GraphDatabase.driver(NEO4J_URI, auth=(NEO4J_USER, NEO4J_PASSWORD), connection_timeout=NEO4J_CONNECT_TIMEOUT)
    except Exception as exc:
        raise HTTPException(status_code=400, detail=f"连接 Neo4j 失败：{exc}") from exc


def _chunks(rows: list[dict[str, Any]], size: int) -> list[list[dict[str, Any]]]:
    return [rows[i : i + size] for i in range(0, len(rows), size)] if rows else []


def _persist(
    workspace_id: int,
    nodes: list[dict[str, Any]],
    edges: list[dict[str, Any]],
    *,
    workspace_name: str,
    user_id: int,
) -> None:
    d = _driver()
    db = _txt(NEO4J_DATABASE) or None
    batch = max(100, int(NEO4J_WRITE_BATCH_SIZE or 500))
    scoped_workspace_name = _txt(workspace_name)
    scoped_user_id = _as_int(user_id, 0)

    grouped_nodes: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for row in nodes:
        if not isinstance(row, dict):
            continue
        neo4j_label = _txt(row.get("neo4j_label")) or _txt(row.get("entity_name")) or "unknown"
        grouped_nodes[neo4j_label].append(row)

    try:
        with d.session(database=db) as s:
            s.run(
                (
                    "MATCH (n) "
                    "WHERE (coalesce(n.workspace_name, '') = $workspace_name "
                    "AND coalesce(n.user_id, 0) = $user_id) "
                    "OR coalesce(n.d2o_workspace_id, n.workspace_id) = $workspace_id "
                    "DETACH DELETE n"
                ),
                workspace_name=scoped_workspace_name,
                user_id=scoped_user_id,
                workspace_id=workspace_id,
            ).consume()
            for entity_label, grouped_rows in grouped_nodes.items():
                entity_label_token = _cypher_label_token(entity_label)
                if not entity_label_token:
                    entity_label_token = _cypher_label_token("unknown")
                for chunk in _chunks(grouped_rows, batch):
                    s.run(
                        (
                            f"UNWIND $rows AS row "
                            f"CREATE (n{entity_label_token}) "
                            "SET n += row.props, "
                            "n.workspace_name = row.workspace_name, "
                            "n.user_id = row.user_id, "
                            "n._d2o_record_key = row.record_key"
                        ),
                        rows=chunk,
                    ).consume()
            for chunk in _chunks(edges, batch):
                s.run(
                    (
                        f"UNWIND $rows AS row "
                        "MATCH (s {workspace_name: $workspace_name, user_id: $user_id, _d2o_record_key: row.source_key}) "
                        "MATCH (t {workspace_name: $workspace_name, user_id: $user_id, _d2o_record_key: row.target_key}) "
                        "MERGE (s)-[r:D2O_RELATION {workspace_name: $workspace_name, user_id: $user_id, relation_key: row.relation_key}]->(t) "
                        "SET r += row.props, "
                        "r.workspace_name = $workspace_name, "
                        "r.user_id = $user_id, "
                        "r.relation_key = row.relation_key, "
                        "r.source_key = row.source_key, "
                        "r.target_key = row.target_key"
                    ),
                    rows=chunk,
                    workspace_name=scoped_workspace_name,
                    user_id=scoped_user_id,
                ).consume()
            s.run(
                (
                    "MATCH (n) "
                    "WHERE coalesce(n.workspace_name, '') = $workspace_name "
                    "AND coalesce(n.user_id, 0) = $user_id "
                    "REMOVE n._d2o_record_key"
                ),
                workspace_name=scoped_workspace_name,
                user_id=scoped_user_id,
            ).consume()
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"写入 Neo4j 失败：{exc}") from exc
    finally:
        d.close()


def deploy_ontology_version_to_neo4j(*, workspace_id: int, version_id: int, version_name: str, model_data: dict[str, Any]) -> dict[str, Any]:
    if not isinstance(model_data, dict):
        raise HTTPException(status_code=400, detail="版本模型数据格式错误")
    entity_map, relations = _schema(model_data)
    if not entity_map:
        raise HTTPException(status_code=400, detail="所选版本缺少可部署实体")

    execution_meta = (
        model_data.get("ontology_execution_json")
        if isinstance(model_data.get("ontology_execution_json"), dict)
        else {}
    )
    workspace_scope_name, workspace_scope_user_id = _workspace_scope(workspace_id)
    model_version_key = _txt(execution_meta.get("model_version_key"))
    runtime, skipped = _load_records(
        workspace_id,
        version_id,
        entity_map,
        workspace_name=workspace_scope_name,
        user_id=workspace_scope_user_id,
        model_version_key=model_version_key,
    )
    nodes, entity_counts = [], {}
    seen_logic_instance_keys: set[str] = set()
    for eid, meta in runtime.items():
        rs = meta.get("records", [])
        if not rs:
            continue
        entity_obj = meta.get("entity", {}) if isinstance(meta.get("entity"), dict) else {}
        entity_name = _txt(entity_obj.get("name")) or eid
        entity_original_name = _txt(entity_obj.get("original_name")) or entity_name
        neo4j_label = _neo4j_entity_label(entity_obj, eid) or eid
        class_kind = _infer_class_kind(
            entity_obj.get("class_kind"),
            fallback_name=entity_original_name or entity_name,
        )
        source_type = _txt(entity_obj.get("source_type")).lower()
        if source_type not in {"structured", "unstructured"}:
            source_type = "structured" if _txt(entity_obj.get("source_table")) else "unstructured"
        entity_color = _txt(entity_obj.get("color")) or "#5DAEFF"
        implementation_code = _txt(entity_obj.get("implementation_code"))
        class_kind_token = class_kind.casefold()
        records_to_write = rs
        if class_kind_token in {"rule", "logic"}:
            # Logic/rule should be materialized as a single standalone instance node.
            records_to_write = rs[:1]
        entity_counts[neo4j_label] = 0
        for r in records_to_write:
            rec_props = r.get("props") if isinstance(r.get("props"), dict) else {}
            row_data = r.get("row") if isinstance(r.get("row"), dict) else {}
            record_key = _txt(rec_props.get("record_key")) or _txt(row_data.get("record_key")) or _txt(r.get("record_key"))
            record_source_table = _pick_text(rec_props.get("source_table"), row_data.get("source_table"), meta.get("table"))
            record_source_table_token = record_source_table.casefold()
            record_class_kind = _infer_class_kind(
                _pick_text(rec_props.get("class_kind"), row_data.get("class_kind")),
                fallback_name=entity_original_name or entity_name,
            )
            is_action_node = (
                class_kind_token == "action"
                or record_class_kind == "action"
                or record_source_table_token == UNSTRUCTURED_DATA_ACTIONS_TABLE.casefold()
            )
            is_event_node = (
                class_kind_token == "event"
                or record_class_kind == "event"
                or record_source_table_token == UNSTRUCTURED_DATA_EVENTS_TABLE.casefold()
            )
            is_logic_node = (
                class_kind_token in {"rule", "logic"}
                or record_class_kind in {"rule", "logic"}
                or record_source_table_token == UNSTRUCTURED_DATA_LOGIC_TABLE.casefold()
            )
            node_props: dict[str, Any] = dict(rec_props)
            def _first_present(*values: Any) -> Any:
                for value in values:
                    if isinstance(value, (list, tuple, dict)):
                        if value:
                            return value
                        continue
                    if value is None:
                        continue
                    if isinstance(value, str):
                        if value.strip():
                            return value
                        continue
                    if _txt(value):
                        return value
                return ""
            # 普通实体（用户新增实体类型）仅保留业务属性 + workspace/user/source_table
            # Action 节点仅暴露固定字段，避免属性噪声影响下游逻辑。
            if is_action_node:
                node_props = {
                    "record_key": record_key,
                    "instance": _pick_text(rec_props.get("instance"), row_data.get("instance")),
                    "user_id": workspace_scope_user_id,
                    "source_table": record_source_table,
                    "workspace_name": workspace_scope_name,
                    "implementation_code": _pick_text(
                        rec_props.get("implementation_code"),
                        row_data.get("implementation_code"),
                        implementation_code,
                    ),
                    "class_kind": "action",
                    "agent": _pick_text(rec_props.get("agent"), row_data.get("agent")),
                    "target": _pick_text(rec_props.get("target"), row_data.get("target")),
                    "purpose": _pick_text(rec_props.get("purpose"), row_data.get("purpose")),
                    "manner": _pick_text(rec_props.get("manner"), row_data.get("manner")),
                }
            # Event 节点仅暴露固定字段，避免属性噪声影响下游逻辑。
            elif is_event_node:
                row_attr_props = _json_obj(row_data.get("attributes_json"))
                row_core_props = _json_obj(row_data.get("core_elements_json"))
                prop_attr_props = _json_obj(rec_props.get("attributes_json"))
                prop_core_props = _json_obj(rec_props.get("core_elements"))
                has_participant_raw = _first_present(
                    rec_props.get("has_participant"),
                    row_data.get("has_participant"),
                    rec_props.get("has_participant_list"),
                    row_data.get("has_participant_list"),
                    rec_props.get("event_has_participant"),
                    row_data.get("event_has_participant"),
                    rec_props.get("eventHasParticipant"),
                    row_data.get("eventHasParticipant"),
                    row_attr_props.get("has_participant"),
                    row_attr_props.get("eventHasParticipant"),
                    row_core_props.get("has_participant"),
                    row_core_props.get("hasParticipant"),
                    prop_attr_props.get("has_participant"),
                    prop_attr_props.get("eventHasParticipant"),
                    prop_core_props.get("has_participant"),
                    prop_core_props.get("hasParticipant"),
                )
                safe_has_participant = _safe_val(has_participant_raw)
                node_props = {
                    "record_key": record_key,
                    "instance": _pick_text(
                        rec_props.get("instance"),
                        row_data.get("instance"),
                        rec_props.get("event_instance"),
                        row_data.get("event_instance"),
                        rec_props.get("eventInstance"),
                        row_data.get("eventInstance"),
                        rec_props.get("instance_values"),
                        row_data.get("instance_values"),
                        rec_props.get("instance_maps"),
                        row_data.get("instance_maps"),
                        row_attr_props.get("instance"),
                        row_attr_props.get("eventInstance"),
                        row_core_props.get("instance"),
                        row_core_props.get("has_instance"),
                        prop_attr_props.get("instance"),
                        prop_attr_props.get("eventInstance"),
                        prop_core_props.get("instance"),
                        prop_core_props.get("has_instance"),
                    ),
                    "user_id": workspace_scope_user_id,
                    "source_table": record_source_table,
                    "workspace_name": workspace_scope_name,
                    "has_precondition": _pick_text(
                        rec_props.get("has_precondition"),
                        row_data.get("has_precondition"),
                        rec_props.get("event_has_precondition"),
                        row_data.get("event_has_precondition"),
                        rec_props.get("hasPrecondition"),
                        row_data.get("hasPrecondition"),
                        rec_props.get("eventHasPrecondition"),
                        row_data.get("eventHasPrecondition"),
                        row_attr_props.get("has_precondition"),
                        row_attr_props.get("eventHasPrecondition"),
                        row_core_props.get("has_precondition"),
                        row_core_props.get("hasPrecondition"),
                        prop_attr_props.get("has_precondition"),
                        prop_attr_props.get("eventHasPrecondition"),
                        prop_core_props.get("has_precondition"),
                        prop_core_props.get("hasPrecondition"),
                    ),
                    "has_result": _pick_text(
                        rec_props.get("has_result"),
                        row_data.get("has_result"),
                        rec_props.get("event_has_result"),
                        row_data.get("event_has_result"),
                        rec_props.get("hasResult"),
                        row_data.get("hasResult"),
                        rec_props.get("eventHasResult"),
                        row_data.get("eventHasResult"),
                        row_attr_props.get("has_result"),
                        row_attr_props.get("eventHasResult"),
                        row_core_props.get("has_result"),
                        row_core_props.get("hasResult"),
                        prop_attr_props.get("has_result"),
                        prop_attr_props.get("eventHasResult"),
                        prop_core_props.get("has_result"),
                        prop_core_props.get("hasResult"),
                    ),
                    "has_participant": "" if safe_has_participant is None else safe_has_participant,
                    "at_time": _pick_text(
                        rec_props.get("at_time"),
                        row_data.get("at_time"),
                        rec_props.get("event_at_time"),
                        row_data.get("event_at_time"),
                        rec_props.get("atTime"),
                        row_data.get("atTime"),
                        rec_props.get("eventAtTime"),
                        row_data.get("eventAtTime"),
                        row_attr_props.get("at_time"),
                        row_attr_props.get("eventAtTime"),
                        row_core_props.get("at_time"),
                        row_core_props.get("atTime"),
                        prop_attr_props.get("at_time"),
                        prop_attr_props.get("eventAtTime"),
                        prop_core_props.get("at_time"),
                        prop_core_props.get("atTime"),
                    ),
                    "at_place": _pick_text(
                        rec_props.get("at_place"),
                        row_data.get("at_place"),
                        rec_props.get("event_at_place"),
                        row_data.get("event_at_place"),
                        rec_props.get("atPlace"),
                        row_data.get("atPlace"),
                        rec_props.get("eventAtPlace"),
                        row_data.get("eventAtPlace"),
                        row_attr_props.get("at_place"),
                        row_attr_props.get("eventAtPlace"),
                        row_core_props.get("at_place"),
                        row_core_props.get("atPlace"),
                        prop_attr_props.get("at_place"),
                        prop_attr_props.get("eventAtPlace"),
                        prop_core_props.get("at_place"),
                        prop_core_props.get("atPlace"),
                    ),
                    "class_kind": "event",
                }
            elif is_logic_node:
                involved_entities_raw = _first_present(
                    rec_props.get("involved_entities"),
                    row_data.get("involved_entities"),
                    row_data.get("involved_entities_json"),
                )
                safe_involved_entities = _safe_val(involved_entities_raw)
                node_props = {
                    "record_key": record_key,
                    "user_id": workspace_scope_user_id,
                    "source_table": record_source_table,
                    "workspace_name": workspace_scope_name,
                    "title": _pick_text(
                        rec_props.get("title"),
                        row_data.get("title"),
                        rec_props.get("logic_title"),
                        row_data.get("logic_title"),
                    ),
                    "content": _pick_text(
                        rec_props.get("content"),
                        row_data.get("content"),
                        rec_props.get("logic_content"),
                        row_data.get("logic_content"),
                    ),
                    "involved_entities": "" if safe_involved_entities is None else safe_involved_entities,
                    "class_kind": "logic",
                }
                logic_identity = _pick_text(
                    node_props.get("title"),
                    rec_props.get("record_key"),
                    row_data.get("record_key"),
                    row_data.get("id"),
                    neo4j_label,
                )
                logic_identity = logic_identity.casefold()
                if logic_identity in seen_logic_instance_keys:
                    continue
                seen_logic_instance_keys.add(logic_identity)
            else:
                is_md_entity = record_source_table_token == UNSTRUCTURED_DATA_ENTITY_CORE_TABLE.casefold()
                node_props["class_kind"] = "entity_from_md" if is_md_entity else "entity"
                node_props["record_key"] = record_key
                node_props["workspace_name"] = workspace_scope_name
                node_props["user_id"] = workspace_scope_user_id
                if is_md_entity:
                    node_props["source_table"] = UNSTRUCTURED_DATA_ENTITY_CORE_TABLE
                elif record_source_table:
                    node_props["source_table"] = record_source_table
            nodes.append(
                {
                    "workspace_id": workspace_id,
                    "workspace_name": workspace_scope_name,
                    "user_id": workspace_scope_user_id,
                    "entity_name": neo4j_label,
                    "neo4j_label": neo4j_label,
                    "record_key": r["record_key"],
                    "props": node_props,
                }
            )
            entity_counts[neo4j_label] = entity_counts.get(neo4j_label, 0) + 1
    if not nodes:
        raise HTTPException(status_code=400, detail="当前版本未匹配到可实例化的数据记录")

    edges, rel_counts = _edges(workspace_id, version_id, relations, runtime)
    _persist(
        workspace_id,
        nodes,
        edges,
        workspace_name=workspace_scope_name,
        user_id=workspace_scope_user_id,
    )
    return {
        "workspace_id": workspace_id,
        "version_id": version_id,
        "version_name": _txt(version_name) or f"version-{version_id}",
        "deployed_at": datetime.utcnow().isoformat(),
        "node_count": len(nodes),
        "edge_count": len(edges),
        "entity_counts": entity_counts,
        "relation_counts": dict(rel_counts),
        "skipped_entities": skipped,
    }


def _node_labels(props: dict[str, Any]) -> list[str]:
    labels: list[str] = []
    raw_labels = props.get("__labels")
    if isinstance(raw_labels, (list, tuple)):
        for item in raw_labels:
            label = _txt(item)
            if label:
                labels.append(label)
    filtered = [
        label
        for label in labels
        if not label.startswith("Workspace_")
        and not label.startswith("Workspace:")
        and not label.startswith("OntologyInstance:")
    ]
    if filtered:
        return [filtered[0]]
    if labels:
        return [labels[0]]
    fallback = _txt(props.get("entity_name"))
    return [fallback] if fallback else []


def _node_entity_name(props: dict[str, Any]) -> str:
    labels = _node_labels(props)
    if labels:
        return labels[0]
    return _txt(props.get("entity_name"))


def _record_pk_text(props: dict[str, Any]) -> str:
    explicit = _txt(props.get("record_pk"))
    if explicit:
        return explicit
    class_kind = _txt(props.get("class_kind")).strip().lower()
    record_key = _txt(props.get("record_key"))
    if _is_action_or_event_class_kind(class_kind):
        if record_key:
            return record_key
        return _txt(props.get("__node_id"))
    direct_id = _txt(props.get("id")) or _txt(props.get("ID"))
    if direct_id:
        return direct_id
    if not record_key:
        return _txt(props.get("__node_id"))
    if ":" in record_key:
        return record_key.split(":", 1)[1] or record_key
    return record_key


def _public_node_props(props: dict[str, Any]) -> dict[str, Any]:
    public_props = {
        str(key): value
        for key, value in props.items()
        if _txt(key) and _txt(key) not in {"__labels", "__node_id"}
    }
    if "record_title" in public_props:
        public_props["record_title"] = _normalize_instance_title(public_props.get("record_title"))
    return public_props


def _instance_display_name(props: dict[str, Any]) -> str:
    explicit = _normalize_instance_title(props.get("record_title"))
    if explicit:
        return explicit
    entity_label = _node_entity_name(props)
    class_kind = _txt(props.get("class_kind")).strip().lower()
    pk_text = _record_pk_text(props)
    if entity_label and pk_text:
        if _is_action_or_event_class_kind(class_kind):
            return f"{entity_label}_{pk_text}"
        return _compose_instance_title(entity_label, pk_text)
    return entity_label or pk_text or _txt(props.get("__node_id")) or _txt(props.get("record_key"))


def _to_graph_node(props: dict[str, Any]) -> dict[str, Any]:
    node_id = _txt(props.get("__node_id")) or _txt(props.get("record_key"))
    labels = _node_labels(props)
    entity_name = labels[0] if labels else _node_entity_name(props)
    public_props = _public_node_props(props)
    source_table = _txt(public_props.get("source_table"))
    class_kind = _txt(public_props.get("class_kind")) or _infer_class_kind("", fallback_name=entity_name)
    source_type = _txt(public_props.get("source_type")).lower()
    if source_type not in {"structured", "unstructured"}:
        source_type = "structured" if source_table else "unstructured"
    return {
        "id": node_id,
        "labels": labels,
        "name": _instance_display_name(props) or node_id,
        "entity_id": _txt(public_props.get("entity_id")),
        "entity_name": entity_name,
        "class_kind": class_kind,
        "source_type": source_type,
        "source_table": source_table,
        "record_pk": _record_pk_text(props),
        "implementation_code": _txt(public_props.get("implementation_code")),
        "is_virtual_instance": source_table == "",
        "color": _txt(public_props.get("entity_color")) or "#5DAEFF",
        "properties": public_props,
    }


def _to_graph_edge(*, source: str, target: str, props: dict[str, Any]) -> dict[str, Any]:
    relation_semantics = _infer_relation_semantics(
        provided=props.get("relation_semantics"),
        action=props.get("action"),
        relation_type=props.get("relation_type"),
    )
    is_action = _as_bool(props.get("is_action")) or relation_semantics == "action"
    return {
        "id": _txt(props.get("relation_key")) or f"{source}->{target}",
        "source": source,
        "target": target,
        "name": _txt(props.get("relation_name")) or _txt(props.get("relation_type")) or "关联",
        "relation_type": _txt(props.get("relation_type")),
        "relation_family": _pick_text(props.get("relation_family"), "owl:ObjectProperty"),
        "relation_semantics": relation_semantics,
        "is_action": is_action,
        "action": _txt(props.get("action")) if is_action else "",
        "color": _txt(props.get("relation_color")) or "#5E7FA2",
        "properties": props,
    }


def list_neo4j_instantiation_instances(workspace_id: int, root_entity_id: str | None = None) -> list[dict[str, Any]]:
    d = _driver()
    db = _txt(NEO4J_DATABASE) or None
    workspace_scope_name, workspace_scope_user_id = _workspace_scope(workspace_id)
    items: list[dict[str, Any]] = []
    root_entity_label = _txt(root_entity_id)
    try:
        with d.session(database=db) as s:
            query = (
                "MATCH (n) "
                "WHERE coalesce(n.workspace_name, '') = $workspace_name "
                "AND coalesce(n.user_id, 0) = $user_id "
                "AND ($root_entity_label = '' OR $root_entity_label IN labels(n)) "
                "RETURN n, labels(n) AS labels, elementId(n) AS element_id "
                "ORDER BY element_id"
            )
            for row in s.run(
                query,
                workspace_name=workspace_scope_name,
                user_id=workspace_scope_user_id,
                root_entity_label=root_entity_label,
            ):
                props = dict(row["n"])
                labels_raw = row["labels"] if isinstance(row.get("labels"), list) else []
                props["__labels"] = [_txt(label) for label in labels_raw if _txt(label)]
                node_id = _txt(row.get("element_id")) or _txt(props.get("record_key"))
                props["__node_id"] = node_id
                if not node_id:
                    continue
                entity_name = _node_entity_name(props)
                source_table = _txt(props.get("source_table"))
                class_kind = _txt(props.get("class_kind")) or _infer_class_kind("", fallback_name=entity_name)
                source_type = _txt(props.get("source_type")).lower()
                if source_type not in {"structured", "unstructured"}:
                    source_type = "structured" if source_table else "unstructured"
                items.append(
                    {
                        "id": node_id,
                        "name": _instance_display_name(props) or node_id,
                        "entity_id": _txt(props.get("entity_id")),
                        "entity_name": entity_name,
                        "class_kind": class_kind,
                        "source_type": source_type,
                        "source_table": source_table,
                        "record_pk": _record_pk_text(props),
                        "implementation_code": _txt(props.get("implementation_code")),
                        "is_virtual_instance": source_table == "",
                        "color": _txt(props.get("entity_color")) or "#5DAEFF",
                        "properties": _public_node_props(props),
                    }
                )
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"查询 Neo4j 实例列表失败：{exc}") from exc
    finally:
        d.close()
    return items


def _normalize_match_text(value: Any) -> str:
    return TEXT_NORMALIZE_RE.sub("", _txt(value).lower())


def _keyword_forms(value: Any) -> set[str]:
    base = _txt(value).lower()
    if not base:
        return set()
    forms: set[str] = set()
    if len(base) >= 2:
        forms.add(base)
    compact = _normalize_match_text(base)
    if len(compact) >= 2:
        forms.add(compact)
    for part in re.split(r"[_\-\s/]+", base):
        token = part.strip()
        if len(token) >= 2:
            forms.add(token)
        token_compact = _normalize_match_text(token)
        if len(token_compact) >= 2:
            forms.add(token_compact)
    return forms


def _contains_keyword(text_raw: str, text_compact: str, token_set: set[str], keyword: str) -> bool:
    kw = _txt(keyword).lower()
    if not kw:
        return False
    if len(kw) >= 2 and (kw in text_raw or kw in token_set):
        return True
    compact_kw = _normalize_match_text(kw)
    return len(compact_kw) >= 2 and compact_kw in text_compact


def _match_schema_entities_for_question(
    question_text: str,
    solution_clue: str,
    schema_entities: list[dict[str, Any]] | None,
    schema_relations: list[dict[str, Any]] | None,
    preferred_root_id: str,
) -> list[str]:
    entities = _normalize_schema_entities(schema_entities)
    relations = _normalize_schema_relations(schema_relations)
    if not entities:
        return [preferred_root_id] if preferred_root_id else []

    # 实例化语义匹配仅面向“普通实体类型”，排除 Action/Event。
    plain_entities = [
        item
        for item in entities
        if _txt(item.get("class_kind")).lower() not in {"action", "event"}
    ]
    candidate_entities = plain_entities if plain_entities else entities

    source_text = "\n".join([_txt(question_text), _txt(solution_clue)]).strip()
    source_raw = source_text.lower()
    source_compact = _normalize_match_text(source_raw)
    source_tokens = {token for token in TEXT_TOKEN_SPLIT_RE.split(source_raw) if len(token) >= 2}

    entity_ids = {str(item.get("id") or "") for item in candidate_entities}
    matched: list[str] = []
    seen: set[str] = set()

    def append_entity(entity_id: Any) -> None:
        eid = _txt(entity_id)
        if not eid or eid in seen or eid not in entity_ids:
            return
        seen.add(eid)
        matched.append(eid)

    if source_raw:
        for entity in candidate_entities:
            eid = _txt(entity.get("id"))
            keywords = set()
            keywords.update(_keyword_forms(entity.get("id")))
            keywords.update(_keyword_forms(entity.get("name")))
            keywords.update(_keyword_forms(entity.get("original_name")))
            keywords.update(_keyword_forms(entity.get("source_table")))
            if any(_contains_keyword(source_raw, source_compact, source_tokens, kw) for kw in keywords):
                append_entity(eid)

        for relation in relations:
            source_id = _txt(relation.get("source"))
            target_id = _txt(relation.get("target"))
            if source_id not in entity_ids and target_id not in entity_ids:
                continue
            relation_keywords = set()
            relation_keywords.update(_keyword_forms(relation.get("id")))
            relation_keywords.update(_keyword_forms(relation.get("name")))
            relation_keywords.update(_keyword_forms(relation.get("relation_type")))
            relation_keywords.update(_keyword_forms(relation.get("original_name")))
            if any(_contains_keyword(source_raw, source_compact, source_tokens, kw) for kw in relation_keywords):
                append_entity(source_id)
                append_entity(target_id)

    if not matched and preferred_root_id and preferred_root_id in entity_ids:
        matched.append(preferred_root_id)
    if not matched:
        first_id = _txt(candidate_entities[0].get("id")) if candidate_entities else ""
        if not first_id and entities:
            first_id = _txt(entities[0].get("id"))
        if first_id:
            matched.append(first_id)
    return matched


def _fetch_seed_instance_props(
    session: Any,
    workspace_name: str,
    user_id: int,
    entity_names: list[str],
) -> dict[str, dict[str, Any]]:
    if not entity_names:
        return {}
    result: dict[str, dict[str, Any]] = {}
    names = [_txt(name) for name in entity_names if _txt(name)]
    if not names:
        return {}
    query = (
        "MATCH (n) "
        "WHERE coalesce(n.workspace_name, '') = $workspace_name "
        "AND coalesce(n.user_id, 0) = $user_id "
        "AND any(label IN labels(n) WHERE label IN $entity_names) "
        "RETURN n, labels(n) AS labels, elementId(n) AS element_id "
        "ORDER BY element_id"
    )
    for row in session.run(
        query,
        workspace_name=_txt(workspace_name),
        user_id=_as_int(user_id, 0),
        entity_names=names,
    ):
        props = dict(row["n"])
        labels_raw = row["labels"] if isinstance(row.get("labels"), list) else []
        props["__labels"] = [_txt(label) for label in labels_raw if _txt(label)]
        node_id = _txt(row.get("element_id"))
        if node_id:
            props["__node_id"] = node_id
        key = node_id or _txt(props.get("record_key"))
        if not key:
            continue
        result[key] = props
    return result


def _collect_k_hop_subgraph(
    session: Any,
    workspace_name: str,
    user_id: int,
    seeds_by_key: dict[str, dict[str, Any]],
    k_hop: int,
) -> tuple[dict[str, dict[str, Any]], dict[str, dict[str, Any]]]:
    node_props_by_key = dict(seeds_by_key)
    edge_map: dict[str, dict[str, Any]] = {}
    if not seeds_by_key:
        return node_props_by_key, edge_map

    frontier = set(seeds_by_key.keys())
    visited = set(seeds_by_key.keys())
    max_hop = max(0, int(k_hop))
    hop_query = (
        "MATCH (source)-[r:D2O_RELATION]-(target) "
        "WHERE elementId(source) IN $frontier "
        "AND coalesce(source.workspace_name, '') = $workspace_name "
        "AND coalesce(source.user_id, 0) = $user_id "
        "AND coalesce(target.workspace_name, '') = $workspace_name "
        "AND coalesce(target.user_id, 0) = $user_id "
        "RETURN source AS source_node, labels(source) AS source_labels, "
        "elementId(source) AS source_id, "
        "target AS target_node, labels(target) AS target_labels, "
        "elementId(target) AS target_id, r, "
        "elementId(startNode(r)) AS rel_source_key, "
        "elementId(endNode(r)) AS rel_target_key"
    )

    for _ in range(max_hop):
        if not frontier:
            break
        frontier_snapshot = set(frontier)
        next_frontier: set[str] = set()
        for row in session.run(
            hop_query,
            workspace_name=_txt(workspace_name),
            user_id=_as_int(user_id, 0),
            frontier=list(frontier_snapshot),
        ):
            source_props = dict(row["source_node"]) if row["source_node"] is not None else {}
            target_props = dict(row["target_node"]) if row["target_node"] is not None else {}
            source_labels = row["source_labels"] if isinstance(row.get("source_labels"), list) else []
            target_labels = row["target_labels"] if isinstance(row.get("target_labels"), list) else []
            source_key = _txt(row.get("source_id"))
            target_key = _txt(row.get("target_id"))
            if source_props:
                source_props["__labels"] = [_txt(label) for label in source_labels if _txt(label)]
                if source_key:
                    source_props["__node_id"] = source_key
            if target_props:
                target_props["__labels"] = [_txt(label) for label in target_labels if _txt(label)]
                if target_key:
                    target_props["__node_id"] = target_key

            if source_key:
                node_props_by_key[source_key] = source_props
            if target_key:
                node_props_by_key[target_key] = target_props

            rel = row["r"]
            rel_source = _txt(row["rel_source_key"]) or source_key
            rel_target = _txt(row["rel_target_key"]) or target_key
            if rel is not None and rel_source and rel_target:
                rel_props = dict(rel)
                edge_id = _txt(rel_props.get("relation_key")) or f"{rel_source}->{rel_target}"
                if edge_id not in edge_map:
                    edge_map[edge_id] = {
                        "source": rel_source,
                        "target": rel_target,
                        "props": rel_props,
                    }

            if source_key in frontier_snapshot and target_key and target_key not in visited:
                next_frontier.add(target_key)
            if target_key in frontier_snapshot and source_key and source_key not in visited:
                next_frontier.add(source_key)

        visited.update(next_frontier)
        frontier = next_frontier

    return node_props_by_key, edge_map


def _build_graph_payload(
    *,
    node_props_by_key: dict[str, dict[str, Any]],
    edge_map: dict[str, dict[str, Any]],
    focus_key: str,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    ordered_node_keys: list[str] = []
    if focus_key and focus_key in node_props_by_key:
        ordered_node_keys.append(focus_key)

    ordered_node_keys.extend(
        sorted(
            [key for key in node_props_by_key.keys() if key != focus_key],
            key=lambda key: (
                _node_entity_name(node_props_by_key[key])
                or key,
                key,
            ),
        )
    )

    nodes = [_to_graph_node(node_props_by_key[key]) for key in ordered_node_keys]
    node_key_set = set(ordered_node_keys)
    ordered_edges = sorted(
        [
            row
            for row in edge_map.values()
            if _txt(row.get("source")) in node_key_set and _txt(row.get("target")) in node_key_set
        ],
        key=lambda row: (
            _txt(row.get("source")),
            _txt(row.get("target")),
            _txt(row.get("props", {}).get("relation_key")),
        ),
    )
    edges = [
        _to_graph_edge(
            source=_txt(row.get("source")),
            target=_txt(row.get("target")),
            props=row.get("props", {}),
        )
        for row in ordered_edges
    ]
    return nodes, edges


def query_neo4j_instantiation_graph(
    workspace_id: int,
    instance_key: str | None = None,
    question_text: str | None = None,
    solution_clue: str | None = None,
    k_hop: int = 1,
    schema_entities: list[dict[str, Any]] | None = None,
    schema_relations: list[dict[str, Any]] | None = None,
    root_entity_id: str | None = None,
) -> dict[str, Any]:
    d = _driver()
    db = _txt(NEO4J_DATABASE) or None
    workspace_scope_name, workspace_scope_user_id = _workspace_scope(workspace_id)
    focus_key = _txt(instance_key)
    focus_name = ""
    root_id = ""
    root_name = ""
    preferred_root_id = _txt(root_entity_id)
    max_k_hop = max(1, min(int(k_hop or 1), 3))
    question_value = _txt(question_text)
    solution_value = _txt(solution_clue)
    normalized_entities = _normalize_schema_entities(schema_entities)
    entity_name_by_id = {_txt(item.get("id")): _txt(item.get("name")) for item in normalized_entities}
    entity_id_by_name = {
        _txt(name): _txt(entity_id)
        for entity_id, name in entity_name_by_id.items()
        if _txt(name) and _txt(entity_id)
    }
    preferred_root_name = entity_name_by_id.get(preferred_root_id, "")
    matched_entity_ids: list[str] = []
    matched_entity_names: list[str] = []
    seed_instance_count = 0

    try:
        with d.session(database=db) as s:
            if question_value or solution_value:
                matched_entity_ids = _match_schema_entities_for_question(
                    question_text=question_value,
                    solution_clue=solution_value,
                    schema_entities=schema_entities,
                    schema_relations=schema_relations,
                    preferred_root_id=preferred_root_id,
                )
                matched_entity_names = [entity_name_by_id.get(eid) or eid for eid in matched_entity_ids if eid]
                seed_entity_names = [
                    _txt(name)
                    for name in matched_entity_names
                    if _txt(name)
                ]
                seeds_by_key = _fetch_seed_instance_props(
                    session=s,
                    workspace_name=workspace_scope_name,
                    user_id=workspace_scope_user_id,
                    entity_names=seed_entity_names,
                )
                seed_instance_count = len(seeds_by_key)
                if not seeds_by_key:
                    return {
                        "nodes": [],
                        "edges": [],
                        "instance_key": "",
                        "instance_name": "",
                        "root_entity_id": matched_entity_ids[0] if matched_entity_ids else preferred_root_id,
                        "root_entity_name": entity_name_by_id.get(matched_entity_ids[0], "") if matched_entity_ids else "",
                        "matched_entity_ids": matched_entity_ids,
                        "matched_entity_names": matched_entity_names,
                        "seed_instance_count": 0,
                    }

                if focus_key and focus_key in seeds_by_key:
                    seeds_scope = {focus_key: seeds_by_key[focus_key]}
                else:
                    seeds_scope = dict(seeds_by_key)
                    focus_key = next(iter(seeds_scope.keys()))

                focus_props = seeds_scope.get(focus_key) or next(iter(seeds_scope.values()))
                focus_key = _txt(focus_props.get("__node_id")) or _txt(focus_props.get("record_key")) or focus_key
                focus_name = _instance_display_name(focus_props) or focus_key
                root_name = _node_entity_name(focus_props) or focus_name
                root_id = entity_id_by_name.get(root_name) or (matched_entity_ids[0] if matched_entity_ids else preferred_root_id)
                root_name = (
                    root_name
                    or entity_name_by_id.get(root_id, "")
                    or focus_name
                )

                node_props_by_key, edge_map = _collect_k_hop_subgraph(
                    session=s,
                    workspace_name=workspace_scope_name,
                    user_id=workspace_scope_user_id,
                    seeds_by_key=seeds_scope,
                    k_hop=max_k_hop,
                )
                nodes, edges = _build_graph_payload(
                    node_props_by_key=node_props_by_key,
                    edge_map=edge_map,
                    focus_key=focus_key,
                )
                return {
                    "nodes": nodes,
                    "edges": edges,
                    "instance_key": focus_key,
                    "instance_name": focus_name,
                    "root_entity_id": root_id,
                    "root_entity_name": root_name,
                    "matched_entity_ids": matched_entity_ids,
                    "matched_entity_names": matched_entity_names,
                    "seed_instance_count": seed_instance_count,
                }

            focus_row = None
            if focus_key:
                focus_row = s.run(
                    (
                        "MATCH (n) "
                        "WHERE elementId(n) = $instance_key "
                        "AND coalesce(n.workspace_name, '') = $workspace_name "
                        "AND coalesce(n.user_id, 0) = $user_id "
                        "RETURN n, labels(n) AS labels, elementId(n) AS element_id LIMIT 1"
                    ),
                    instance_key=focus_key,
                    workspace_name=workspace_scope_name,
                    user_id=workspace_scope_user_id,
                ).single()

            if not focus_row and preferred_root_name:
                focus_row = s.run(
                    (
                        "MATCH (n) "
                        "WHERE coalesce(n.workspace_name, '') = $workspace_name "
                        "AND coalesce(n.user_id, 0) = $user_id "
                        "AND $root_entity_name IN labels(n) "
                        "RETURN n, labels(n) AS labels, elementId(n) AS element_id "
                        "ORDER BY element_id LIMIT 1"
                    ),
                    workspace_name=workspace_scope_name,
                    user_id=workspace_scope_user_id,
                    root_entity_name=preferred_root_name,
                ).single()

            if not focus_row:
                focus_row = s.run(
                    (
                        "MATCH (n) "
                        "WHERE coalesce(n.workspace_name, '') = $workspace_name "
                        "AND coalesce(n.user_id, 0) = $user_id "
                        "RETURN n, labels(n) AS labels, elementId(n) AS element_id "
                        "ORDER BY element_id LIMIT 1"
                    ),
                    workspace_name=workspace_scope_name,
                    user_id=workspace_scope_user_id,
                ).single()

            if not focus_row:
                return {
                    "nodes": [],
                    "edges": [],
                    "instance_key": "",
                    "instance_name": "",
                    "root_entity_id": preferred_root_id,
                    "root_entity_name": "",
                    "matched_entity_ids": [],
                    "matched_entity_names": [],
                    "seed_instance_count": 0,
                }

            focus_props = dict(focus_row["n"])
            labels_raw = focus_row["labels"] if isinstance(focus_row.get("labels"), list) else []
            focus_props["__labels"] = [_txt(label) for label in labels_raw if _txt(label)]
            focus_props["__node_id"] = _txt(focus_row.get("element_id"))
            focus_key = _txt(focus_row.get("element_id")) or _txt(focus_props.get("record_key"))
            focus_name = _instance_display_name(focus_props) or focus_key
            root_name = _node_entity_name(focus_props) or focus_name
            root_id = entity_id_by_name.get(root_name) or preferred_root_id

            node_props_by_key: dict[str, dict[str, Any]] = {}
            if focus_key:
                node_props_by_key[focus_key] = focus_props

            edge_map: dict[str, dict[str, Any]] = {}
            one_hop_query = (
                "MATCH (center) "
                "WHERE elementId(center) = $instance_key "
                "AND coalesce(center.workspace_name, '') = $workspace_name "
                "AND coalesce(center.user_id, 0) = $user_id "
                "OPTIONAL MATCH (center)-[r:D2O_RELATION]-(neighbor) "
                "WHERE neighbor IS NULL OR (coalesce(neighbor.workspace_name, '') = $workspace_name "
                "AND coalesce(neighbor.user_id, 0) = $user_id) "
                "RETURN center, labels(center) AS center_labels, "
                "elementId(center) AS center_id, "
                "neighbor, labels(neighbor) AS neighbor_labels, elementId(neighbor) AS neighbor_id, r, "
                "CASE WHEN r IS NULL THEN '' ELSE elementId(startNode(r)) END AS source_key, "
                "CASE WHEN r IS NULL THEN '' ELSE elementId(endNode(r)) END AS target_key "
                "ORDER BY source_key, target_key"
            )
            for row in s.run(
                one_hop_query,
                instance_key=focus_key,
                workspace_name=workspace_scope_name,
                user_id=workspace_scope_user_id,
            ):
                center_props = dict(row["center"])
                center_labels = row["center_labels"] if isinstance(row.get("center_labels"), list) else []
                center_props["__labels"] = [_txt(label) for label in center_labels if _txt(label)]
                center_key = _txt(row.get("center_id")) or _txt(center_props.get("record_key"))
                center_props["__node_id"] = center_key
                if center_key:
                    node_props_by_key[center_key] = center_props

                neighbor = row["neighbor"]
                if neighbor is not None:
                    neighbor_props = dict(neighbor)
                    neighbor_labels = row["neighbor_labels"] if isinstance(row.get("neighbor_labels"), list) else []
                    neighbor_props["__labels"] = [_txt(label) for label in neighbor_labels if _txt(label)]
                    neighbor_key = _txt(row.get("neighbor_id")) or _txt(neighbor_props.get("record_key"))
                    neighbor_props["__node_id"] = neighbor_key
                    if neighbor_key:
                        node_props_by_key[neighbor_key] = neighbor_props

                rel = row["r"]
                if rel is None:
                    continue
                source_key = _txt(row["source_key"])
                target_key = _txt(row["target_key"])
                if not source_key or not target_key:
                    continue

                rel_props = dict(rel)
                edge_id = _txt(rel_props.get("relation_key")) or f"{source_key}->{target_key}"
                if edge_id not in edge_map:
                    edge_map[edge_id] = {
                        "source": source_key,
                        "target": target_key,
                        "props": rel_props,
                    }

            if focus_key and focus_key not in node_props_by_key:
                node_props_by_key[focus_key] = focus_props

            schema_nodes, schema_edges = _build_graph_payload(
                node_props_by_key=node_props_by_key,
                edge_map=edge_map,
                focus_key=focus_key,
            )

    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"查询 Neo4j 实例图失败：{exc}") from exc
    finally:
        d.close()

    return {
        "nodes": schema_nodes,
        "edges": schema_edges,
        "instance_key": focus_key,
        "instance_name": focus_name,
        "root_entity_id": root_id,
        "root_entity_name": root_name,
        "matched_entity_ids": matched_entity_ids,
        "matched_entity_names": matched_entity_names,
        "seed_instance_count": seed_instance_count,
    }

