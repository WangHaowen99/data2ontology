from __future__ import annotations

from datetime import datetime
import json
import re
from typing import Any


DEFAULT_TTL_NAMESPACE = "http://data2ontology.local/ontology#"
RELATION_SEMANTICS_SET = {"static", "action", "role"}
GENERIC_UNSTRUCTURED_PROPERTIES = {"source_docs", "confidence", "table_name"}
ACTION_DEFAULT_PROPERTIES = [
    "has_agent",
    "has_target",
    "instance",
    "has_purpose",
    "has_manner",
    "implementation_code",
]
EVENT_DEFAULT_PROPERTIES = [
    "instance",
    "has_participant",
    "has_result",
    "has_precondition",
]
LOGIC_DEFAULT_PROPERTIES = ["logic_content", "involved_entities"]


def _to_text(value: Any) -> str:
    if value is None:
        return ""
    return str(value).strip()


def _escape_literal(value: Any) -> str:
    text = _to_text(value)
    text = text.replace("\\", "\\\\")
    text = text.replace('"', '\\"')
    text = text.replace("\n", "\\n")
    text = text.replace("\r", "")
    return text


def _safe_token(value: Any, fallback: str) -> str:
    text = _to_text(value)
    if not text:
        text = fallback
    token = re.sub(r"[^A-Za-z0-9_]", "_", text)
    token = re.sub(r"_+", "_", token).strip("_")
    return token or fallback


def _sanitize_technical_name(value: Any) -> str:
    text = _to_text(value).replace("\\", "/").strip()
    if not text:
        return ""
    if "/" in text:
        text = text.rsplit("/", 1)[-1].strip()
    text = text.lstrip("/").strip()
    trim_chars = "\"'`“”‘’‚‛„‟‹›«»「」『』《》〈〉"
    while text and text[:1] in trim_chars:
        text = text[1:].lstrip()
    while text and text[-1:] in trim_chars:
        text = text[:-1].rstrip()
    return text.strip()


def _normalize_relation_semantics(value: Any, *, action: Any = "") -> str:
    text = _to_text(value).strip().lower()
    if text in RELATION_SEMANTICS_SET:
        return text
    if text in {"dynamic", "behavior", "动作", "行为"}:
        return "action"
    if _to_text(action):
        return "action"
    return "static"


def _json_array(value: Any) -> list[Any]:
    if isinstance(value, list):
        return value
    text = _to_text(value)
    if text.startswith("[") and text.endswith("]"):
        try:
            parsed = json.loads(text)
        except Exception:
            parsed = []
        if isinstance(parsed, list):
            return parsed
    return []


def _pick_instance_payload(entity: dict[str, Any], *keys: str) -> str:
    for key in keys:
        raw_value = entity.get(key)
        if isinstance(raw_value, list):
            return json.dumps(raw_value, ensure_ascii=False)
        text_value = _to_text(raw_value)
        if text_value:
            return text_value
    return ""


def _pick_first_text(entity: dict[str, Any], *keys: str) -> str:
    for key in keys:
        text_value = _to_text(entity.get(key))
        if text_value:
            return text_value
    return ""


def _pick_first_list_or_text(entity: dict[str, Any], *keys: str) -> Any:
    for key in keys:
        raw_value = entity.get(key)
        if isinstance(raw_value, list):
            return raw_value
        text_value = _to_text(raw_value)
        if text_value:
            return text_value
    return []


def _normalize_properties(properties: list[Any]) -> list[str]:
    result: list[str] = []
    seen: set[str] = set()
    for item in properties:
        text = _to_text(item)
        if not text or text.lower().startswith("semantic_type:"):
            continue
        if text in seen:
            continue
        seen.add(text)
        result.append(text)
    return result


def _default_properties_for_kind(kind: str) -> list[str]:
    if kind == "action":
        return ACTION_DEFAULT_PROPERTIES[:]
    if kind == "event":
        return EVENT_DEFAULT_PROPERTIES[:]
    if kind == "logic":
        return LOGIC_DEFAULT_PROPERTIES[:]
    return []


def _looks_like_action_label(value: Any) -> bool:
    text = _to_text(value).strip()
    if not text:
        return False
    lowered = text.lower()
    return lowered.endswith("action") or text.endswith("动作") or text.endswith("行为")


def _looks_like_event_label(value: Any) -> bool:
    text = _to_text(value).strip()
    if not text:
        return False
    lowered = text.lower()
    return lowered.endswith("event") or text.endswith("事件")


def _looks_like_logic_label(value: Any) -> bool:
    text = _to_text(value).strip()
    if not text:
        return False
    lowered = text.lower()
    return lowered.endswith("logic") or lowered.endswith("rule") or text.endswith("逻辑") or text.endswith("规则")


def _infer_class_kind(
    entity: dict[str, Any],
    current_kind: str,
    properties: list[str],
    source_table: str,
    original_name: str,
    ttl_label: str,
) -> str:
    if current_kind in {"action", "event", "logic"}:
        return current_kind
    source_table_key = source_table.casefold()
    if source_table_key == "unstructured_data_action_core":
        return "action"
    if source_table_key == "unstructured_data_event_core":
        return "event"
    if source_table_key == "unstructured_data_logic_core":
        return "logic"

    property_keys = {item.casefold() for item in properties if _to_text(item)}
    if property_keys & {"has_agent", "has_target", "has_purpose", "has_manner", "implementation_code"}:
        return "action"
    if property_keys & {"has_participant", "has_result", "has_precondition", "at_time", "at_place"}:
        return "event"
    if property_keys & {"logic_content", "involved_entities"}:
        return "logic"

    for candidate in (
        original_name,
        ttl_label,
        entity.get("name"),
        entity.get("display_name_zh"),
    ):
        if _looks_like_action_label(candidate):
            return "action"
        if _looks_like_event_label(candidate):
            return "event"
        if _looks_like_logic_label(candidate):
            return "logic"

    return current_kind or "entity"


def _build_entity_name_lookup(entities: list[dict[str, Any]]) -> dict[str, str]:
    lookup: dict[str, str] = {}
    for entity in entities:
        if not isinstance(entity, dict):
            continue
        display_name = _to_text(entity.get("display_name_zh")) or _to_text(entity.get("name"))
        if not display_name:
            continue
        for candidate in (
            entity.get("id"),
            entity.get("original_name"),
            entity.get("source_table"),
            entity.get("table_name"),
            entity.get("name"),
        ):
            key = _to_text(candidate).casefold()
            if key and key not in lookup:
                lookup[key] = display_name
    return lookup


def _resolve_entity_display_name(value: Any, lookup: dict[str, str]) -> str:
    text = _to_text(value)
    if not text:
        return ""
    return lookup.get(text.casefold(), text)


def _strip_entity_kind_suffix(raw_value: Any, class_kind: str = "") -> str:
    text_value = _to_text(raw_value)
    kind_value = _to_text(class_kind).lower()
    if not text_value:
        return ""

    suffix_aliases = {
        "action": ("Action", "动作", "行为"),
        "event": ("Event", "事件"),
        "logic": ("Logic", "Rule", "逻辑", "规则"),
    }
    for suffix in suffix_aliases.get(kind_value, ()):
        if text_value.endswith(suffix):
            return text_value[: -len(suffix)].strip()
    return text_value


def _normalize_entity_kind_label_suffix(raw_value: Any, class_kind: str = "") -> str:
    kind_value = _to_text(class_kind).lower()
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
    }.get(kind_value, "")
    if not text_value or not canonical_suffix:
        return text_value
    if text_value.endswith(canonical_suffix):
        return text_value
    for suffix in suffix_aliases.get(kind_value, ()):
        if suffix != canonical_suffix and text_value.endswith(suffix):
            return f"{text_value}{canonical_suffix}"
    return f"{text_value}{canonical_suffix}"


def _resolve_canonical_entity_label(
    class_kind: str,
    *candidates: Any,
) -> str:
    normalized_kind = _to_text(class_kind).lower()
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


def build_ontology_ttl(
    entities: list[dict[str, Any]],
    relations: list[dict[str, Any]],
    *,
    namespace: str = DEFAULT_TTL_NAMESPACE,
    ontology_metadata: dict[str, Any] | None = None,
) -> str:
    entity_list = entities if isinstance(entities, list) else []
    relation_list = relations if isinstance(relations, list) else []
    entity_name_lookup = _build_entity_name_lookup(entity_list)
    metadata = ontology_metadata if isinstance(ontology_metadata, dict) else {}
    ontology_label = _to_text(metadata.get("ontology_label")) or "Data2Ontology Ontology Model"
    version_id = _to_text(metadata.get("version_id"))
    version_name = _to_text(metadata.get("version_name"))
    published_at = _to_text(metadata.get("published_at"))
    version_token = version_name or (f"v{version_id}" if version_id else "")
    version_iri = _to_text(metadata.get("version_iri"))
    if not version_iri and version_token:
        safe_version_token = re.sub(r"[^A-Za-z0-9._-]+", "_", version_token).strip("_")
        if safe_version_token:
            version_iri = f"{namespace.rstrip('#/')}/version/{safe_version_token}"

    lines: list[str] = [
        f"@prefix : <{namespace}> .",
        "@prefix d2o: <http://data2ontology.local/vocab#> .",
        "@prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .",
        "@prefix rdfs: <http://www.w3.org/2000/01/rdf-schema#> .",
        "@prefix owl: <http://www.w3.org/2002/07/owl#> .",
        "@prefix xsd: <http://www.w3.org/2001/XMLSchema#> .",
        "",
        ":OntologyModel a owl:Ontology ;",
        f'  rdfs:label "{_escape_literal(ontology_label)}" ;',
    ]
    if version_iri:
        lines.append(f'  owl:versionIRI <{version_iri}> ;')
    if version_token:
        lines.append(f'  owl:versionInfo "{_escape_literal(version_token)}" ;')
    if version_name:
        lines.append(f'  d2o:versionName "{_escape_literal(version_name)}" ;')
    if version_id:
        lines.append(f'  d2o:versionId "{_escape_literal(version_id)}" ;')
    if published_at:
        lines.append(f'  d2o:publishedAt "{_escape_literal(published_at)}" ;')
    lines.extend(
        [
            f'  d2o:generatedAt "{datetime.utcnow().isoformat()}"^^xsd:dateTime .',
            "",
        ]
    )

    subject_by_entity_id: dict[str, str] = {}
    for idx, entity in enumerate(entity_list):
        if not isinstance(entity, dict):
            continue
        entity_id = _to_text(entity.get("id")) or f"e{idx + 1}"
        subject = f"Entity_{_safe_token(entity_id, f'e{idx + 1}')}"
        subject_by_entity_id[entity_id] = subject

        display_name_zh = (
            _to_text(entity.get("display_name_zh"))
            or _to_text(entity.get("name"))
            or f"实体类型{idx + 1}"
        )
        source_table_raw = _to_text(entity.get("source_table") or entity.get("table_name"))
        source_table = _sanitize_technical_name(source_table_raw) or source_table_raw
        original_name_raw = _to_text(entity.get("original_name")) or source_table or _to_text(entity.get("name"))
        original_name = _sanitize_technical_name(original_name_raw) or original_name_raw
        ttl_label = display_name_zh or _to_text(entity.get("name")) or original_name or source_table or f"Entity_{idx + 1}"
        class_kind = _to_text(entity.get("class_kind")).lower()
        if not class_kind:
            class_kind = "entity"
        source_type = _to_text(entity.get("source_type")).lower()
        if source_type not in {"structured", "unstructured"}:
            source_type = "structured" if source_table else "unstructured"
        source_doc_id = _to_text(entity.get("source_doc_id"))
        source_doc_ids_raw = entity.get("source_doc_ids") if isinstance(entity.get("source_doc_ids"), list) else []
        source_doc_ids = [_to_text(item) for item in source_doc_ids_raw if _to_text(item)]
        if not source_doc_ids and source_doc_id:
            source_doc_ids = [source_doc_id]
        source_doc_ids_json = json.dumps(source_doc_ids, ensure_ascii=False)
        color = _to_text(entity.get("color")) or "#5DAEFF"
        properties_raw = entity.get("properties") if isinstance(entity.get("properties"), list) else []
        properties = _normalize_properties(properties_raw)
        class_kind = _infer_class_kind(entity, class_kind, properties, source_table, original_name, ttl_label)
        original_name_for_label = entity.get("original_name")
        if class_kind == "event":
            original_name_text = _to_text(original_name_for_label)
            if original_name_text in {"unstructured_data_event_core", "unstructured_data_action_core", "unstructured_data_logic_core"}:
                original_name_for_label = ""
        canonical_candidates = (
            (
                original_name_for_label,
                entity.get("display_name_zh"),
                entity.get("name"),
                ttl_label,
            )
            if class_kind == "event"
            else (
                entity.get("display_name_zh"),
                entity.get("name"),
                entity.get("original_name"),
                ttl_label,
            )
        )
        canonical_label = _resolve_canonical_entity_label(class_kind, *canonical_candidates)
        if class_kind in {"action", "event", "logic"} and canonical_label:
            ttl_label = canonical_label
            display_name_zh = canonical_label
        else:
            ttl_label = _normalize_entity_kind_label_suffix(ttl_label, class_kind) or ttl_label
            display_name_zh = _normalize_entity_kind_label_suffix(display_name_zh, class_kind) or display_name_zh
        if class_kind in {"action", "event", "logic"}:
            source_type = "unstructured"
            default_properties = _default_properties_for_kind(class_kind)
            property_keys = {item.casefold() for item in properties}
            default_property_keys = {item.casefold() for item in default_properties}
            if (not properties) or property_keys.issubset(GENERIC_UNSTRUCTURED_PROPERTIES):
                properties = default_properties
            elif property_keys & default_property_keys:
                properties = list(dict.fromkeys(default_properties + properties))
        implementation_code = _pick_first_text(
            entity,
            "implementation_code",
            "action_implementation_code",
            "actionImplementationCode",
        )
        if not implementation_code:
            for prop_text in properties:
                low = prop_text.lower()
                if low.startswith("implementation_code:"):
                    implementation_code = _to_text(prop_text.split(":", 1)[1])
                    break
        properties_json = json.dumps(properties, ensure_ascii=False)
        logic_content = _to_text(entity.get("logic_content") or entity.get("content"))
        logic_title = _to_text(entity.get("title") or entity.get("logic_title"))
        involved_entities_raw = entity.get("involved_entities")
        if isinstance(involved_entities_raw, list):
            involved_entities = [_to_text(item) for item in involved_entities_raw if _to_text(item)]
        else:
            involved_entities = [_to_text(item) for item in _json_array(involved_entities_raw) if _to_text(item)]
        involved_entities_json = json.dumps(involved_entities, ensure_ascii=False)
        # --- action-specific fields ---
        action_agent = _resolve_entity_display_name(
            _pick_first_text(entity, "agent", "action_agent", "actionAgent", "actor", "actionActor"),
            entity_name_lookup,
        )
        action_target = _resolve_entity_display_name(
            _pick_first_text(entity, "target", "action_target", "actionTarget"),
            entity_name_lookup,
        )
        action_purpose = _pick_first_text(entity, "purpose", "action_purpose", "actionPurpose")
        action_manner = _pick_first_text(entity, "manner", "action_manner", "actionManner")
        action_instance_json = _pick_instance_payload(
            entity,
            "instance",
            "action_instance",
            "actionInstance",
            "instance_pairs",
            "instancePairs",
        )
        # --- event-specific fields ---
        event_at_time = _pick_first_text(entity, "at_time", "atTime", "event_at_time", "eventAtTime")
        event_at_place = _pick_first_text(entity, "at_place", "atPlace", "event_at_place", "eventAtPlace")
        event_has_result = _pick_first_text(entity, "has_result", "hasResult", "event_has_result", "eventHasResult")
        event_has_precondition = _pick_first_text(
            entity,
            "has_precondition",
            "hasPrecondition",
            "event_has_precondition",
            "eventHasPrecondition",
        )
        event_has_participant_raw = _pick_first_list_or_text(
            entity,
            "has_participant",
            "has_participant_list",
            "event_has_participant",
            "eventHasParticipant",
            "participants",
        )
        if isinstance(event_has_participant_raw, list):
            event_has_participant_json = json.dumps(event_has_participant_raw, ensure_ascii=False)
        else:
            event_has_participant_json = _to_text(event_has_participant_raw)
        event_instance_json = _pick_instance_payload(
            entity,
            "instance",
            "event_instance",
            "eventInstance",
            "instance_maps",
            "instanceMaps",
            "instance_values",
            "instanceValues",
        )

        if class_kind == "action":
            source_table = "unstructured_data_action_core"
        elif class_kind == "event":
            source_table = "unstructured_data_event_core"
        elif class_kind == "logic":
            source_table = "unstructured_data_logic_core"

        entity_lines = [
            f":{subject} a owl:Class ;",
            f'  rdfs:label "{_escape_literal(ttl_label)}" ;',
            f'  d2o:entityId "{_escape_literal(entity_id)}" ;',
            f'  d2o:propertiesJson "{_escape_literal(properties_json)}" ;',
            (
                f'  d2o:sourceTable "{_escape_literal(source_table)}" ;'
                if source_table
                else '  d2o:sourceTable "" ;'
            ),
            f'  d2o:classKind "{_escape_literal(class_kind)}" ;',
            f'  d2o:sourceType "{_escape_literal(source_type)}" ;',
        ]
        
        if class_kind != "entity":
            entity_lines.extend([
                f'  d2o:sourceDocId "{_escape_literal(source_doc_id)}" ;',
                f'  d2o:sourceDocIdsJson "{_escape_literal(source_doc_ids_json)}" ;'
            ])
        if class_kind == "action":
            entity_lines.append(f'  d2o:actionAgent "{_escape_literal(action_agent)}" ;')
            entity_lines.append(f'  d2o:actionTarget "{_escape_literal(action_target)}" ;')
            entity_lines.append(f'  d2o:actionInstance "{_escape_literal(action_instance_json)}" ;')
            entity_lines.append(f'  d2o:actionPurpose "{_escape_literal(action_purpose)}" ;')
            entity_lines.append(f'  d2o:actionManner "{_escape_literal(action_manner)}" ;')
            entity_lines.append(f'  d2o:actionImplementationCode "{_escape_literal(implementation_code)}" ;')
        elif class_kind == "event":
            entity_lines.append(f'  d2o:eventAtTime "{_escape_literal(event_at_time)}" ;')
            entity_lines.append(f'  d2o:eventAtPlace "{_escape_literal(event_at_place)}" ;')
            entity_lines.append(f'  d2o:eventHasParticipant "{_escape_literal(event_has_participant_json)}" ;')
            entity_lines.append(f'  d2o:eventHasResult "{_escape_literal(event_has_result)}" ;')
            entity_lines.append(f'  d2o:eventHasPrecondition "{_escape_literal(event_has_precondition)}" ;')
            entity_lines.append(f'  d2o:eventInstance "{_escape_literal(event_instance_json)}" ;')
        elif class_kind == "logic":
            entity_lines.append(f'  d2o:logicTitle "{_escape_literal(logic_title)}" ;')
            entity_lines.append(f'  d2o:logicContent "{_escape_literal(logic_content)}" ;')
            entity_lines.append(f'  d2o:involvedEntitiesJson "{_escape_literal(involved_entities_json)}" ;')

        if entity_lines:
            last_line = entity_lines[-1]
            if last_line.endswith(" ;"):
                entity_lines[-1] = last_line[:-2] + " ."

        entity_lines.append("")
        lines.extend(entity_lines)

    for idx, relation in enumerate(relation_list):
        if not isinstance(relation, dict):
            continue
        relation_id = _to_text(relation.get("id")) or f"r{idx + 1}"
        source_entity_id = _to_text(relation.get("source"))
        target_entity_id = _to_text(relation.get("target"))
        source_subject = subject_by_entity_id.get(source_entity_id)
        target_subject = subject_by_entity_id.get(target_entity_id)
        if not source_subject or not target_subject:
            continue

        relation_subject = f"Rel_{_safe_token(relation_id, f'r{idx + 1}')}"
        relation_display_name_zh = (
            _to_text(relation.get("display_name_zh"))
            or _to_text(relation.get("name"))
            or _to_text(relation.get("zh_name"))
            or "关联"
        )
        relation_original_name_raw = (
            _to_text(relation.get("original_name"))
            or _to_text(relation.get("relation_type"))
            or relation_display_name_zh
        )
        relation_original_name = _sanitize_technical_name(relation_original_name_raw) or relation_original_name_raw
        relation_type = _to_text(relation.get("relation_type")) or relation_original_name
        relation_family = _to_text(relation.get("relation_family")) or "owl:ObjectProperty"
        relation_semantics = _normalize_relation_semantics(relation.get("relation_semantics"), action=relation.get("action"))
        action = _to_text(relation.get("action")) if relation_semantics == "action" else ""
        is_action = "true" if relation_semantics == "action" else "false"
        join_source_column = _to_text(relation.get("join_source_column"))
        join_target_column = _to_text(relation.get("join_target_column"))
        join_column = join_source_column or join_target_column
        evidence = _to_text(relation.get("evidence"))

        relation_lines = [
            f":{relation_subject} a owl:ObjectProperty ;",
            f'  rdfs:label "{_escape_literal(relation_display_name_zh)}"@zh ;',
            f"  rdfs:domain :{source_subject} ;",
            f"  rdfs:range :{target_subject} ;",
            f'  d2o:relationId "{_escape_literal(relation_id)}" ;',
            f'  d2o:displayNameZh "{_escape_literal(relation_display_name_zh)}"@zh ;',
            f'  d2o:relationType "{_escape_literal(relation_type)}" ;',
        ]
        
        if join_column:
            relation_lines.append(f'  d2o:joinColumn "{_escape_literal(join_column)}" ;')
        if evidence:
            relation_lines.append(f'  d2o:evidence "{_escape_literal(evidence)}" ;')

        if relation_lines:
            last_line = relation_lines[-1]
            if last_line.endswith(" ;"):
                relation_lines[-1] = last_line[:-2] + " ."

        relation_lines.extend(
            [
                f":{source_subject} :{relation_subject} :{target_subject} .",
                "",
            ]
        )
        lines.extend(relation_lines)

    return "\n".join(lines).strip() + "\n"


def ensure_model_with_ttl(
    data: Any,
    *,
    filename_prefix: str = "ontology_model",
    ontology_metadata: dict[str, Any] | None = None,
) -> Any:
    if not isinstance(data, dict):
        return data

    entities = data.get("entities") if isinstance(data.get("entities"), list) else []
    relations = data.get("relations") if isinstance(data.get("relations"), list) else []
    if not entities:
        return data

    merged_metadata: dict[str, Any] = {}
    existing_metadata = data.get("ontology_metadata")
    if isinstance(existing_metadata, dict):
        merged_metadata.update(existing_metadata)
    if isinstance(ontology_metadata, dict):
        merged_metadata.update({key: value for key, value in ontology_metadata.items() if value not in (None, "")})

    ttl_content = build_ontology_ttl(entities, relations, ontology_metadata=merged_metadata)
    result = dict(data)

    existing_filename = _to_text(result.get("ttl_filename"))
    if existing_filename and existing_filename.lower().endswith(".ttl"):
        filename = existing_filename
    else:
        filename = f"{filename_prefix}_{datetime.utcnow().strftime('%Y%m%d_%H%M%S')}.ttl"

    result["ttl_content"] = ttl_content
    result["ttl_filename"] = filename
    result["ttl_format"] = "text/turtle"
    result["ttl_generated_at"] = datetime.utcnow().isoformat()
    if merged_metadata:
        result["ontology_metadata"] = merged_metadata
    return result

