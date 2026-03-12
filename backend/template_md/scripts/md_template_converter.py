from __future__ import annotations

import importlib.util
import json
from pathlib import Path
import re
from typing import Any


_ONTOLOGY_TTL_PATH = Path(__file__).resolve().parents[2] / "app" / "ontology_ttl.py"
_ONTOLOGY_TTL_SPEC = importlib.util.spec_from_file_location("app_ontology_ttl_for_md_converter", _ONTOLOGY_TTL_PATH)
if _ONTOLOGY_TTL_SPEC is None or _ONTOLOGY_TTL_SPEC.loader is None:
    raise ImportError(f"Unable to load ontology_ttl from {_ONTOLOGY_TTL_PATH}")
_ONTOLOGY_TTL_MODULE = importlib.util.module_from_spec(_ONTOLOGY_TTL_SPEC)
_ONTOLOGY_TTL_SPEC.loader.exec_module(_ONTOLOGY_TTL_MODULE)
build_ontology_ttl = _ONTOLOGY_TTL_MODULE.build_ontology_ttl


class MarkdownTemplateConversionError(ValueError):
    pass


_HEADER_RE = re.compile(r"^###\s+.*?\b([er]\d+)\b", re.IGNORECASE)
_BULLET_RE = re.compile(r"^\s*-\s+\*\*(.+?)\*\*:\s*(.*)$")

_ENTITY_PROPERTY_DEFAULTS = {
    "action": [
        "has_agent",
        "has_target",
        "instance",
        "has_purpose",
        "has_manner",
        "implementation_code",
    ],
    "event": [
        "instance",
        "has_participant",
        "has_result",
        "has_precondition",
    ],
    "logic": [
        "logic_content",
        "involved_entities",
    ],
}


def _to_text(value: Any) -> str:
    return "" if value is None else str(value).strip()


def _strip_wrapping_marker(value: str) -> str:
    text = _to_text(value)
    if len(text) >= 2 and text.startswith("`") and text.endswith("`"):
        return text[1:-1].strip()
    return text


def _normalize_optional_text(value: Any) -> str:
    text = _strip_wrapping_marker(_to_text(value))
    if text == '""':
        return ""
    return text


def _parse_json_field(raw_value: str, *, fallback: Any) -> Any:
    text = _strip_wrapping_marker(raw_value)
    if not text:
        return fallback
    try:
        return json.loads(text)
    except json.JSONDecodeError as exc:
        raise MarkdownTemplateConversionError(f"JSON 字段解析失败: {text}") from exc


def _collect_blocks(markdown_text: str) -> tuple[list[list[str]], list[list[str]]]:
    entity_blocks: list[list[str]] = []
    relation_blocks: list[list[str]] = []
    current_block: list[str] | None = None
    current_kind = ""

    for raw_line in markdown_text.replace("\r\n", "\n").replace("\r", "\n").split("\n"):
        header_match = _HEADER_RE.match(raw_line)
        if header_match:
            if current_block:
                if current_kind == "entity":
                    entity_blocks.append(current_block)
                elif current_kind == "relation":
                    relation_blocks.append(current_block)
            current_block = [raw_line]
            current_kind = "entity" if header_match.group(1).lower().startswith("e") else "relation"
            continue
        if current_block is not None:
            current_block.append(raw_line)

    if current_block:
        if current_kind == "entity":
            entity_blocks.append(current_block)
        elif current_kind == "relation":
            relation_blocks.append(current_block)

    return entity_blocks, relation_blocks


def _extract_bullet_items(block_lines: list[str]) -> list[tuple[str, str]]:
    items: list[tuple[str, str]] = []
    current_label = ""
    current_lines: list[str] = []

    for line in block_lines[1:]:
        if line.startswith("## ") or line.startswith("### "):
            if current_label:
                items.append((current_label, "\n".join(current_lines).strip()))
                current_label = ""
                current_lines = []
            break
        if line.strip() == "---":
            if current_label:
                items.append((current_label, "\n".join(current_lines).strip()))
                current_label = ""
                current_lines = []
            break
        match = _BULLET_RE.match(line)
        if match:
            if current_label:
                items.append((current_label, "\n".join(current_lines).strip()))
            current_label = _to_text(match.group(1))
            current_lines = [match.group(2)]
            continue
        if current_label:
            current_lines.append(line)

    if current_label:
        items.append((current_label, "\n".join(current_lines).strip()))
    return items


def _normalize_entity(entity_items: list[tuple[str, str]], *, index: int) -> dict[str, Any]:
    if len(entity_items) < 5:
        raise MarkdownTemplateConversionError(f"实体块字段不足，至少需要 5 个字段: e{index + 1}")

    values = [_strip_wrapping_marker(raw_value) for _, raw_value in entity_items]
    entity_id = _to_text(values[0]) or f"e{index + 1}"

    # Supported layouts:
    # 9 fields: [实体ID, 中文显示名, 实体类型名称, 类别, 来源类型, 来源表, 来源文档ID, 来源文档ID列表, 属性/属性字典]
    # 8 fields: [实体ID, 实体类型名称, 类别, 来源类型, 来源表, 来源文档ID, 来源文档ID列表, 属性/属性字典]
    # 7 fields: [实体ID, 中文显示名, 实体类型名称, 类别, 来源类型, 来源表, 属性列表]  entity only
    # 6 fields: [实体ID, 实体类型名称, 类别, 来源类型, 来源表, 属性列表]          entity only
    # 6 fields: [实体ID, 中文显示名, 实体类型名称, 类别, 来源类型, 属性字典]      action/event/logic
    # 5 fields: [实体ID, 实体类型名称, 类别, 来源类型, 属性字典]                  action/event/logic
    display_name_zh = ""
    entity_type_name = ""
    class_kind = "entity"
    source_type = ""
    source_table = ""
    source_doc_id = ""
    source_doc_ids: list[str] | Any = []
    payload_value = ""

    if len(entity_items) >= 9:
        display_name_zh = _to_text(values[1])
        entity_type_name = _to_text(values[2])
        class_kind = _to_text(values[3]).lower() or "entity"
        source_type = _to_text(values[4]).lower() or ("structured" if class_kind == "entity" else "unstructured")
        source_table = _normalize_optional_text(values[5])
        source_doc_id = _normalize_optional_text(values[6])
        source_doc_ids = _parse_json_field(values[7], fallback=[])
        payload_value = values[8]
    elif len(entity_items) == 8:
        entity_type_name = _to_text(values[1])
        class_kind = _to_text(values[2]).lower() or "entity"
        source_type = _to_text(values[3]).lower() or ("structured" if class_kind == "entity" else "unstructured")
        source_table = _normalize_optional_text(values[4])
        source_doc_id = _normalize_optional_text(values[5])
        source_doc_ids = _parse_json_field(values[6], fallback=[])
        payload_value = values[7]
    elif len(entity_items) == 7:
        display_name_zh = _to_text(values[1])
        entity_type_name = _to_text(values[2])
        class_kind = _to_text(values[3]).lower() or "entity"
        source_type = _to_text(values[4]).lower() or ("structured" if class_kind == "entity" else "unstructured")
        if class_kind == "entity":
            source_table = _normalize_optional_text(values[5])
            payload_value = values[6]
        else:
            source_table = ""
            payload_value = values[6]
    elif len(entity_items) == 6:
        possible_kind = _to_text(values[2]).lower()
        if possible_kind == "entity":
            entity_type_name = _to_text(values[1])
            class_kind = possible_kind
            source_type = _to_text(values[3]).lower() or "structured"
            source_table = _normalize_optional_text(values[4])
            payload_value = values[5]
        else:
            display_name_zh = _to_text(values[1])
            entity_type_name = _to_text(values[2])
            class_kind = _to_text(values[3]).lower() or "entity"
            source_type = _to_text(values[4]).lower() or ("structured" if class_kind == "entity" else "unstructured")
            payload_value = values[5]
    else:
        entity_type_name = _to_text(values[1])
        class_kind = _to_text(values[2]).lower() or "entity"
        source_type = _to_text(values[3]).lower() or ("structured" if class_kind == "entity" else "unstructured")
        payload_value = values[4]

    if not isinstance(source_doc_ids, list):
        raise MarkdownTemplateConversionError(f"实体 {entity_id} 的来源文档ID列表必须是 JSON 数组")
    source_doc_ids = [_to_text(item) for item in source_doc_ids if _to_text(item)]
    if not source_doc_ids and source_doc_id:
        source_doc_ids = [source_doc_id]

    entity: dict[str, Any] = {
        "id": entity_id,
        "name": entity_type_name or display_name_zh or entity_id,
        "display_name_zh": display_name_zh or entity_type_name or entity_id,
        "original_name": entity_type_name or display_name_zh or entity_id,
        "class_kind": class_kind,
        "source_type": source_type,
        "source_table": source_table,
        "source_doc_id": source_doc_id,
        "source_doc_ids": source_doc_ids,
    }

    if class_kind == "entity":
        properties = _parse_json_field(payload_value, fallback=[])
        if not isinstance(properties, list):
            raise MarkdownTemplateConversionError(f"实体 {entity_id} 的属性列表必须是 JSON 数组")
        entity["properties"] = [_to_text(item) for item in properties if _to_text(item)]
        if not entity["source_table"]:
            entity["source_table"] = entity_type_name
        return entity

    attributes = _parse_json_field(payload_value, fallback={})
    if not isinstance(attributes, dict):
        raise MarkdownTemplateConversionError(f"实体 {entity_id} 的属性字典必须是 JSON 对象")

    entity["properties"] = list(
        dict.fromkeys(
            _ENTITY_PROPERTY_DEFAULTS.get(class_kind, [])
            + [_to_text(key) for key in attributes.keys() if _to_text(key)]
        )
    )

    if class_kind == "action":
        entity["agent"] = _to_text(attributes.get("has_agent"))
        entity["target"] = _to_text(attributes.get("has_target"))
        entity["instance"] = attributes.get("instance", "")
        entity["purpose"] = _to_text(attributes.get("has_purpose"))
        entity["manner"] = _to_text(attributes.get("has_manner"))
        entity["implementation_code"] = _to_text(attributes.get("implementation_code"))
    elif class_kind == "event":
        entity["instance"] = attributes.get("instance", "")
        entity["has_participant"] = attributes.get("has_participant", "")
        entity["has_result"] = _to_text(attributes.get("has_result"))
        entity["has_precondition"] = _to_text(attributes.get("has_precondition"))
        entity["at_time"] = _to_text(attributes.get("at_time") or attributes.get("event_at_time"))
        entity["at_place"] = _to_text(attributes.get("at_place") or attributes.get("event_at_place"))
    elif class_kind == "logic":
        entity["title"] = entity_type_name or display_name_zh or entity_id
        entity["logic_content"] = _to_text(attributes.get("logic_content"))
        entity["involved_entities"] = attributes.get("involved_entities", [])

    return entity


def _normalize_relation(relation_items: list[tuple[str, str]], *, index: int) -> dict[str, Any]:
    if len(relation_items) < 5:
        raise MarkdownTemplateConversionError(f"关系块字段不足，至少需要 5 个字段: r{index + 1}")

    values = [_strip_wrapping_marker(raw_value) for _, raw_value in relation_items]
    relation_id = _to_text(values[0]) or f"r{index + 1}"
    display_name_zh = _to_text(values[1])
    source = _to_text(values[2])
    target = _to_text(values[3])
    relation_type = _to_text(values[4])

    return {
        "id": relation_id,
        "name": display_name_zh or relation_type or relation_id,
        "display_name_zh": display_name_zh or relation_type or relation_id,
        "source": source,
        "target": target,
        "relation_type": relation_type or display_name_zh or relation_id,
        "original_name": relation_type or display_name_zh or relation_id,
    }


def parse_markdown_template_to_model(markdown_text: str) -> dict[str, Any]:
    entity_blocks, relation_blocks = _collect_blocks(markdown_text)
    if not entity_blocks:
        raise MarkdownTemplateConversionError("未识别到实体定义，请确认使用的是系统提供的 .md 模板")

    entities = [
        _normalize_entity(_extract_bullet_items(block_lines), index=index)
        for index, block_lines in enumerate(entity_blocks)
    ]
    relations = [
        _normalize_relation(_extract_bullet_items(block_lines), index=index)
        for index, block_lines in enumerate(relation_blocks)
    ]

    return {
        "entities": entities,
        "relations": relations,
    }


def convert_markdown_to_ttl(markdown_text: str) -> str:
    model_data = parse_markdown_template_to_model(markdown_text)
    return build_ontology_ttl(model_data.get("entities", []), model_data.get("relations", []))
