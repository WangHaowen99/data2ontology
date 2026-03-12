from __future__ import annotations

import asyncio
import io
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

from _test_utils import ensure_backend_on_path

ensure_backend_on_path()

from fastapi import HTTPException
from starlette.datastructures import UploadFile

from app.markdown_template_adapter import (
    convert_markdown_to_ttl,
    parse_markdown_template_to_model,
)
from app import ontology_deployment
from app.ontology_deployment import _parse_ttl
from app.ontology_ttl import build_ontology_ttl
from app.routers import ontology
from app.schemas import OntologyDeployRequest, OntologyModelRequest, OntologyVersionPublishRequest


class OntologyApiTests(unittest.TestCase):
    def test_enrich_model_with_imported_table_connections_matches_by_table_and_properties(self) -> None:
        class FakeInspector:
            def __init__(self, tables: dict[str, list[str]]) -> None:
                self.tables = tables

            def get_table_names(self) -> list[str]:
                return list(self.tables.keys())

            def get_columns(self, table_name: str) -> list[dict[str, str]]:
                return [{"name": column_name} for column_name in self.tables.get(table_name, [])]

        model_data = {
            "entities": [
                {
                    "id": "e1",
                    "name": "用户",
                    "source_table": "users",
                    "source_type": "structured",
                    "properties": ["id", "name"],
                }
            ],
            "relations": [],
        }
        conn_rows = [
            {"id": 1, "db_type": "postgresql", "host": "h1", "port": 5432, "username": "u", "password": "p", "database_name": "db1"},
            {"id": 2, "db_type": "postgresql", "host": "h2", "port": 5432, "username": "u", "password": "p", "database_name": "db2"},
        ]
        fake_engines = [Mock(), Mock()]
        with patch("app.routers.ontology.list_workspace_connections", return_value=(10, conn_rows)), patch(
            "app.routers.ontology.create_engine",
            side_effect=fake_engines,
        ), patch(
            "app.routers.ontology.inspect",
            side_effect=[
                FakeInspector({"users": ["id", "name", "email"]}),
                FakeInspector({"users": ["id", "name"]}),
            ],
        ):
            enriched = ontology._enrich_model_with_imported_table_connections(10, model_data)

        entity = enriched["entities"][0]
        self.assertEqual(entity["connection_id"], 2)
        table_sources = enriched["source_mapping"]["table_sources"]
        self.assertEqual(table_sources[0]["table_name"], "users")
        self.assertEqual(table_sources[0]["connection_id"], 2)

    def test_markdown_template_converter_parses_and_renders_ttl(self) -> None:
        markdown_text = """
## 1. 本体信息
- **本体名称**: `测试本体`
- **生成时间**: `2026-03-09T07:55:32`

## 2. 实体类型定义

### 类 e1
- **实体ID**: `e1`
- **中文显示名**: `客户经理`
- **技术名称**: `relationship_manager`
- **类别**: `entity`
- **来源类型**: `structured`
- **来源表**: `relationship_manager`
- **来源文档ID**: `""`
- **来源文档ID列表**: `[]`
- **属性列表**: `["rm_id","rm_name"]`

### 类 e2
- **实体ID**: `e2`
- **中文显示名**: `存款合同`
- **技术名称**: `deposit_contract`
- **类别**: `entity`
- **来源类型**: `structured`
- **来源表**: `deposit_contract`
- **来源文档ID**: `""`
- **来源文档ID列表**: `[]`
- **属性列表**: `["contract_id","contract_no"]`

### 类 e3
- **实体ID**: `e3`
- **中文显示名**: `审核动作Action`
- **技术名称**: `审核动作Action`
- **类别**: `action`
- **来源类型**: `unstructured`
- **来源表**: `""`
- **来源文档ID**: `37`
- **来源文档ID列表**: `["37"]`
- **属性字典**: `{
  "has_agent": "e1",
  "has_target": "deposit_contract",
  "instance": [{"agent":"张三","target":"DCT001"}],
  "has_purpose": "审核合同",
  "has_manner": "系统审核",
  "implementation_code": "ACT_001"
}`

### 类 e4
- **实体ID**: `e4`
- **中文显示名**: `回流事件Event`
- **技术名称**: `回流事件Event`
- **类别**: `event`
- **来源类型**: `unstructured`
- **来源表**: `""`
- **来源文档ID**: `31`
- **来源文档ID列表**: `["31"]`
- **属性字典**: `{
  "instance": [],
  "has_participant": ["e2", "客户经理"],
  "has_result": "已回流",
  "has_precondition": "合同已关闭",
  "at_time": "2026-03-01",
  "at_place": "上海"
}`

### 类 e5
- **实体ID**: `e5`
- **中文显示名**: `回流约束Logic`
- **技术名称**: `回流约束Logic`
- **类别**: `logic`
- **来源类型**: `unstructured`
- **来源表**: `""`
- **来源文档ID**: `31`
- **来源文档ID列表**: `["31"]`
- **属性字典**: `{
  "logic_content": "仅允许回流后重新开户",
  "involved_entities": ["e2"]
}`

## 3. 关系定义

### 关系 r1
- **关系ID**: `r1`
- **中文关系名**: `创建`
- **起点实体ID**: `e1`
- **终点实体ID**: `e2`
- **关系类型**: `creates`
""".strip()

        model_data = parse_markdown_template_to_model(markdown_text)
        self.assertEqual(len(model_data["entities"]), 5)
        self.assertEqual(model_data["entities"][2]["agent"], "e1")
        self.assertEqual(model_data["entities"][2]["target"], "deposit_contract")
        self.assertEqual(model_data["entities"][3]["has_participant"], ["e2", "客户经理"])
        self.assertEqual(model_data["entities"][4]["involved_entities"], ["e2"])

        ttl = convert_markdown_to_ttl(markdown_text)
        self.assertIn('d2o:actionAgent "客户经理"', ttl)
        self.assertIn('d2o:actionTarget "存款合同"', ttl)
        self.assertIn('d2o:eventHasParticipant "[\\"e2\\", \\"客户经理\\"]"', ttl)
        self.assertIn('d2o:eventAtTime "2026-03-01"', ttl)
        self.assertIn('d2o:eventAtPlace "上海"', ttl)
        self.assertIn('d2o:logicTitle "回流约束Logic"', ttl)
        self.assertIn('d2o:involvedEntitiesJson "[\\"e2\\"]"', ttl)
        self.assertIn(':Entity_e1 :Rel_r1 :Entity_e2 .', ttl)

    def test_import_md_endpoint_uses_code_converter(self) -> None:
        markdown_text = """
## 2. 实体类型定义
### 类 e1
- **实体ID**: `e1`
- **中文显示名**: `客户`
- **技术名称**: `customer`
- **类别**: `entity`
- **来源类型**: `structured`
- **来源表**: `customer`
- **来源文档ID**: `""`
- **来源文档ID列表**: `[]`
- **属性列表**: `["id"]`
""".strip()
        upload = UploadFile(filename="test.md", file=io.BytesIO(markdown_text.encode("utf-8")))
        result = asyncio.run(ontology.import_ontology_from_md(file=upload))
        self.assertIn("ttl_content", result)
        self.assertIn(':Entity_e1 a owl:Class ;', result["ttl_content"])

    def test_markdown_template_converter_supports_template_without_display_name(self) -> None:
        markdown_text = """
## 2. 实体类型定义

### 类 e1
- **实体ID**: `e1`
- **实体类型名称**: `deposit_contract`
- **类别**: `entity`
- **来源类型**: `structured`
- **来源表**: `deposit_contract`
- **来源文档ID**: `""`
- **来源文档ID列表**: `[]`
- **属性列表**: `["contract_id","contract_no"]`
""".strip()

        model_data = parse_markdown_template_to_model(markdown_text)
        self.assertEqual(len(model_data["entities"]), 1)
        self.assertEqual(model_data["entities"][0]["name"], "deposit_contract")
        self.assertEqual(model_data["entities"][0]["original_name"], "deposit_contract")
        self.assertEqual(model_data["entities"][0]["source_doc_id"], "")
        self.assertEqual(model_data["entities"][0]["source_doc_ids"], [])

    def test_markdown_template_converter_supports_entity_without_doc_fields(self) -> None:
        markdown_text = """
## 2. 实体类型定义

### 类 e1
- **实体ID**: `e1`
- **实体类型名称**: `deposit_contract`
- **类别**: `entity`
- **来源类型**: `structured`
- **来源表**: `deposit_contract`
- **属性列表**: `["contract_id","contract_no"]`
""".strip()

        model_data = parse_markdown_template_to_model(markdown_text)
        self.assertEqual(len(model_data["entities"]), 1)
        self.assertEqual(model_data["entities"][0]["source_table"], "deposit_contract")
        self.assertEqual(model_data["entities"][0]["source_doc_id"], "")
        self.assertEqual(model_data["entities"][0]["source_doc_ids"], [])

    def test_markdown_template_converter_allows_empty_unstructured_source_fields(self) -> None:
        markdown_text = (
            Path(__file__).resolve().parents[1] / "template_md" / "ttl_user_example_zh.md"
        ).read_text(encoding="utf-8")

        model_data = parse_markdown_template_to_model(markdown_text)
        entity = next(item for item in model_data["entities"] if item["class_kind"] == "entity")
        action = next(item for item in model_data["entities"] if item["class_kind"] == "action")
        event = next(item for item in model_data["entities"] if item["class_kind"] == "event")
        logic = next(item for item in model_data["entities"] if item["class_kind"] == "logic")

        self.assertEqual(entity["source_doc_id"], "")
        self.assertEqual(entity["source_doc_ids"], [])
        self.assertEqual(action["source_table"], "")
        self.assertEqual(action["source_doc_id"], "")
        self.assertEqual(action["source_doc_ids"], [])
        self.assertEqual(event["source_table"], "")
        self.assertEqual(event["source_doc_id"], "")
        self.assertEqual(event["source_doc_ids"], [])
        self.assertEqual(logic["source_table"], "")
        self.assertEqual(logic["source_doc_id"], "")
        self.assertEqual(logic["source_doc_ids"], [])

        ttl = convert_markdown_to_ttl(markdown_text)
        self.assertIn('d2o:sourceTable "unstructured_data_action_core"', ttl)
        self.assertIn('d2o:sourceTable "unstructured_data_event_core"', ttl)
        self.assertIn('d2o:sourceTable "unstructured_data_logic_core"', ttl)
        self.assertIn('d2o:sourceDocId ""', ttl)
        self.assertIn('d2o:sourceDocIdsJson "[]"', ttl)

    def test_markdown_template_converter_supports_unstructured_without_source_fields(self) -> None:
        markdown_text = """
## 2. 实体类型定义

### 类 e1
- **实体ID**: `e1`
- **实体类型名称**: `审核动作Action`
- **类别**: `action`
- **来源类型**: `unstructured`
- **属性字典**: `{
  "has_agent": "客户经理",
  "has_target": "存款合同",
  "instance": [],
  "has_purpose": "审核合同",
  "has_manner": "系统审核",
  "implementation_code": "ACT_001"
}`

### 类 e2
- **实体ID**: `e2`
- **实体类型名称**: `签约事件Event`
- **类别**: `event`
- **来源类型**: `unstructured`
- **属性字典**: `{
  "instance": [],
  "has_participant": ["存款合同"],
  "has_result": "已签约",
  "has_precondition": "审批通过"
}`

### 类 e3
- **实体ID**: `e3`
- **实体类型名称**: `审批规则Logic`
- **类别**: `logic`
- **来源类型**: `unstructured`
- **属性字典**: `{
  "logic_content": "先审批再签约",
  "involved_entities": ["存款合同"]
}`
""".strip()

        model_data = parse_markdown_template_to_model(markdown_text)
        self.assertEqual(len(model_data["entities"]), 3)
        self.assertEqual(model_data["entities"][0]["source_table"], "")
        self.assertEqual(model_data["entities"][0]["source_doc_id"], "")
        self.assertEqual(model_data["entities"][0]["source_doc_ids"], [])

        ttl = convert_markdown_to_ttl(markdown_text)
        self.assertIn('d2o:sourceTable "unstructured_data_action_core"', ttl)
        self.assertIn('d2o:sourceTable "unstructured_data_event_core"', ttl)
        self.assertIn('d2o:sourceTable "unstructured_data_logic_core"', ttl)

    def test_build_ttl_omits_semantic_type_properties_and_parse_strips_legacy_tokens(self) -> None:
        ttl = build_ontology_ttl(
            [
                {"id": "e1", "name": "Customer", "class_kind": "entity", "properties": ["id", "semantic_type:entity"]},
                {"id": "a1", "name": "ApproveAction", "class_kind": "action", "properties": ["implementation_code", "semantic_type:action"]},
                {"id": "ev1", "name": "SignedEvent", "class_kind": "event", "properties": ["instance", "semantic_type:event"]},
                {"id": "l1", "name": "Rule", "class_kind": "logic", "properties": ["logic_content", "semantic_type:rule"]},
            ],
            [],
        )
        self.assertNotIn("semantic_type:", ttl)

        legacy_ttl = """
@prefix : <http://data2ontology.local/ontology#> .
@prefix d2o: <http://data2ontology.local/vocab#> .
@prefix owl: <http://www.w3.org/2002/07/owl#> .
@prefix rdfs: <http://www.w3.org/2000/01/rdf-schema#> .

:Entity_e1 a owl:Class ;
  rdfs:label "customer" ;
  d2o:displayNameZh "客户"@zh ;
  d2o:entityId "e1" ;
  d2o:propertiesJson "[\\"id\\", \\"semantic_type:entity\\"]" ;
  d2o:classKind "entity" ;
  d2o:sourceType "structured" .
""".strip()
        entities, _ = _parse_ttl(legacy_ttl)
        self.assertEqual(entities[0]["properties"], ["id"])

    def test_build_ttl_uses_event_and_action_instance_fallback_fields(self) -> None:
        ttl = build_ontology_ttl(
            [
                {
                    "id": "a1",
                    "name": "ApproveAction",
                    "class_kind": "action",
                    "instance_pairs": [{"agent": "Alice", "target": "C001"}],
                },
                {
                    "id": "ev1",
                    "name": "SignedEvent",
                    "class_kind": "event",
                    "instance_values": [{"Customer": "Alice", "Contract": "C001"}],
                },
            ],
            [],
        )
        self.assertIn('d2o:actionInstance "[{\\"agent\\": \\"Alice\\", \\"target\\": \\"C001\\"}]"', ttl)
        self.assertIn('d2o:eventInstance "[{\\"Customer\\": \\"Alice\\", \\"Contract\\": \\"C001\\"}]"', ttl)

    def test_build_ttl_supports_legacy_action_event_field_aliases_and_normalizes_kind_suffixes(self) -> None:
        ttl = build_ontology_ttl(
            [
                {
                    "id": "a1",
                    "name": "审批Action",
                    "display_name_zh": "审批动作",
                    "class_kind": "action",
                    "actor": "Customer",
                    "actionTarget": "Contract",
                    "actionPurpose": "审批合同",
                    "actionManner": "线上",
                    "actionImplementationCode": "approve()",
                    "actionInstance": [{"agent": "张三", "target": "DCT001"}],
                },
                {
                    "id": "ev1",
                    "name": "签约Event",
                    "display_name_zh": "签约事件",
                    "class_kind": "event",
                    "atTime": "2026-03-09",
                    "eventAtPlace": "上海",
                    "eventHasParticipant": ["客户", "合同"],
                    "eventHasResult": "签约成功",
                    "eventHasPrecondition": "审批通过",
                    "eventInstance": [{"客户": "张三", "合同": "DCT001"}],
                },
            ],
            [],
        )
        self.assertIn('rdfs:label "审批动作Action" ;', ttl)
        self.assertIn('d2o:displayNameZh "审批动作Action"@zh', ttl)
        self.assertIn('d2o:actionAgent "Customer"', ttl)
        self.assertIn('d2o:actionTarget "Contract"', ttl)
        self.assertIn('d2o:actionPurpose "审批合同"', ttl)
        self.assertIn('d2o:actionManner "线上"', ttl)
        self.assertIn('d2o:actionImplementationCode "approve()"', ttl)
        self.assertIn('rdfs:label "签约事件Event" ;', ttl)
        self.assertIn('d2o:displayNameZh "签约事件Event"@zh', ttl)
        self.assertIn('d2o:eventAtTime "2026-03-09"', ttl)
        self.assertIn('d2o:eventAtPlace "上海"', ttl)
        self.assertIn('d2o:eventHasParticipant "[\\"客户\\", \\"合同\\"]"', ttl)
        self.assertIn('d2o:eventHasResult "签约成功"', ttl)
        self.assertIn('d2o:eventHasPrecondition "审批通过"', ttl)

    def test_build_ttl_action_event_label_aligns_with_display_name_zh_instead_of_source_table(self) -> None:
        ttl = build_ontology_ttl(
            [
                {
                    "id": "a1",
                    "display_name_zh": "审批Action",
                    "original_name": "unstructured_data_action_core",
                    "source_table": "unstructured_data_action_core",
                    "class_kind": "action",
                    "agent": "Customer",
                    "target": "Contract",
                    "purpose": "审批合同",
                    "manner": "线上",
                    "implementation_code": "approve()",
                    "instance_pairs": [{"agent": "张三", "target": "DCT001"}],
                },
                {
                    "id": "ev1",
                    "display_name_zh": "签约Event",
                    "original_name": "unstructured_data_event_core",
                    "source_table": "unstructured_data_event_core",
                    "class_kind": "event",
                    "at_time": "2026-03-09",
                    "at_place": "上海",
                    "has_participant": ["客户"],
                    "has_result": "签约成功",
                    "has_precondition": "审批通过",
                    "instance_values": [{"客户": "张三"}],
                },
            ],
            [],
        )
        self.assertIn('rdfs:label "审批Action" ;', ttl)
        self.assertIn('d2o:displayNameZh "审批Action"@zh', ttl)
        self.assertIn('rdfs:label "签约Event" ;', ttl)
        self.assertIn('d2o:displayNameZh "签约Event"@zh', ttl)
        self.assertNotIn('rdfs:label "unstructured_data_action_coreAction" ;', ttl)
        self.assertNotIn('rdfs:label "unstructured_data_event_coreEvent" ;', ttl)

    def test_build_ttl_logic_label_aligns_with_display_name_zh_instead_of_source_table(self) -> None:
        ttl = build_ontology_ttl(
            [
                {
                    "id": "l1",
                    "display_name_zh": "审批规则Logic",
                    "original_name": "unstructured_data_logic_core",
                    "source_table": "unstructured_data_logic_core",
                    "class_kind": "logic",
                    "title": "审批规则Logic",
                    "content": "approved first",
                    "involved_entities": ["contract"],
                },
            ],
            [],
        )
        self.assertIn('rdfs:label "审批规则Logic" ;', ttl)
        self.assertIn('d2o:displayNameZh "审批规则Logic"@zh', ttl)
        self.assertNotIn('rdfs:label "unstructured_data_logic_coreLogic" ;', ttl)

    def test_build_ttl_includes_published_version_metadata(self) -> None:
        ttl = build_ontology_ttl(
            [{"id": "e1", "name": "customer", "class_kind": "entity", "properties": ["id"]}],
            [],
            ontology_metadata={
                "version_id": 12,
                "version_name": "v1",
                "published_at": "2026-03-10T12:00:00Z",
            },
        )
        self.assertIn('owl:versionInfo "v1" ;', ttl)
        self.assertIn('d2o:versionId "12" ;', ttl)
        self.assertIn('d2o:versionName "v1" ;', ttl)
        self.assertIn('d2o:publishedAt "2026-03-10T12:00:00Z" ;', ttl)

    def test_build_ttl_prefers_existing_event_canonical_name(self) -> None:
        ttl = build_ontology_ttl(
            [
                {
                    "id": "ev1",
                    "name": "咨询事件",
                    "display_name_zh": "咨询事件",
                    "original_name": "咨询Event",
                    "class_kind": "event",
                    "at_time": "2026-03-09",
                    "at_place": "上海",
                    "has_participant": ["客户"],
                    "has_result": "完成",
                    "has_precondition": "受理",
                    "instance_values": [{"客户": "张三"}],
                },
            ],
            [],
        )
        self.assertIn('rdfs:label "咨询Event" ;', ttl)
        self.assertIn('d2o:displayNameZh "咨询Event"@zh', ttl)
        self.assertNotIn('rdfs:label "咨询事件Event" ;', ttl)

    def test_build_ttl_infers_action_and_event_from_labels_when_class_kind_is_stale(self) -> None:
        ttl = build_ontology_ttl(
            [
                {
                    "id": "e12",
                    "name": "稽核动作Action",
                    "display_name_zh": "稽核动作",
                    "class_kind": "entity",
                    "source_type": "unstructured",
                    "properties": ["source_docs", "confidence", "table_name"],
                },
                {
                    "id": "e13",
                    "name": "咨询Event",
                    "display_name_zh": "客户咨询",
                    "class_kind": "entity",
                    "source_type": "unstructured",
                    "properties": ["source_docs", "confidence", "table_name"],
                },
            ],
            [],
        )
        self.assertIn(':Entity_e12 a owl:Class ;', ttl)
        self.assertIn('d2o:classKind "action"', ttl)
        self.assertIn('d2o:sourceTable "unstructured_data_action_core"', ttl)
        self.assertIn('d2o:propertiesJson "[\\"has_agent\\", \\"has_target\\", \\"instance\\", \\"has_purpose\\", \\"has_manner\\", \\"implementation_code\\"]"', ttl)
        self.assertIn(':Entity_e13 a owl:Class ;', ttl)
        self.assertIn('d2o:classKind "event"', ttl)
        self.assertIn('d2o:sourceTable "unstructured_data_event_core"', ttl)
        self.assertIn('d2o:propertiesJson "[\\"instance\\", \\"has_participant\\", \\"has_result\\", \\"has_precondition\\"]"', ttl)

    def test_doc_get_put_and_auto_init(self) -> None:
        with patch("app.routers.ontology.resolve_ws", return_value=10), patch(
            "app.routers.ontology.fetch_one",
            side_effect=[None, {"content": ""}, {"workspace_id": 10}],
        ), patch("app.routers.ontology.execute", return_value=0):
            got = ontology.get_doc(workspace_id=None, current_user={"workspace_id": 10})
            upd = ontology.update_doc(ontology.OntologyDocPayload(content="hello"), workspace_id=None, current_user={"workspace_id": 10})
        self.assertEqual(got["content"], "")
        self.assertEqual(upd["content"], "hello")

    def test_get_config_and_graph_variants(self) -> None:
        cfg = ontology.get_config()
        self.assertIn("version_name_pattern", cfg)
        with patch("app.routers.ontology.resolve_ws", return_value=10), patch(
            "app.routers.ontology.fetch_one",
            return_value=None,
        ):
            graph = ontology.get_graph(workspace_id=None, current_user={"workspace_id": 10})
        self.assertEqual(graph["entities"], [])

    def test_model_crud_like_endpoints(self) -> None:
        row = {"id": 2, "name": "m1", "data": '{"entities":[],"relations":[]}', "created_at": "t", "updated_at": "t"}
        with patch("app.routers.ontology.resolve_ws", return_value=10), patch(
            "app.routers.ontology.ensure_model_with_ttl",
            return_value={"entities": [], "relations": [], "ttl_content": "@prefix : <> ."},
        ), patch(
            "app.routers.ontology._sync_draft_unstructured_action_event_logic_records_for_model",
            return_value=None,
        ) as sync_ael, patch(
            "app.routers.ontology._sync_draft_unstructured_entity_core_records_for_model",
            return_value=None,
        ), patch("app.routers.ontology.execute", return_value=2), patch(
            "app.routers.ontology.fetch_one",
            return_value=row,
        ), patch("app.routers.ontology.fetch_all", return_value=[row]):
            created = ontology.save_model(OntologyModelRequest(name="m1", data={"entities": [], "relations": []}), workspace_id=None, current_user={"workspace_id": 10})
            ontology.save_model(
                OntologyModelRequest(
                    name="m1",
                    data={"entities": [], "relations": []},
                    sync_entity_id="a1",
                    sync_entity_kind="action",
                ),
                workspace_id=None,
                current_user={"workspace_id": 10},
            )
            latest = ontology.get_latest_model(workspace_id=None, current_user={"workspace_id": 10})
            listed = ontology.list_models(workspace_id=None, current_user={"workspace_id": 10})
        self.assertEqual(created["id"], 2)
        self.assertEqual(latest["name"], "m1")
        self.assertEqual(len(listed["models"]), 1)
        self.assertEqual(sync_ael.call_count, 2)

    def test_schema_preserves_entity_connection_id(self) -> None:
        model_data = {
            "entities": [
                {
                    "id": "e1",
                    "name": "用户",
                    "source_table": "users",
                    "source_type": "structured",
                    "connection_id": 9,
                    "properties": ["id", "name"],
                }
            ],
            "relations": [],
        }

        entity_map, _ = ontology_deployment._schema(model_data)
        self.assertEqual(entity_map["e1"]["connection_id"], 9)

    def test_publish_version_enriches_imported_table_connections(self) -> None:
        conn_rows = [
            {"id": 1, "db_type": "postgresql", "host": "h1", "port": 5432, "username": "u", "password": "p", "database_name": "db1"},
            {"id": 2, "db_type": "postgresql", "host": "h2", "port": 5432, "username": "u", "password": "p", "database_name": "db2"},
        ]

        class FakeInspector:
            def __init__(self, tables: dict[str, list[str]]) -> None:
                self.tables = tables

            def get_table_names(self) -> list[str]:
                return list(self.tables.keys())

            def get_columns(self, table_name: str) -> list[dict[str, str]]:
                return [{"name": column_name} for column_name in self.tables.get(table_name, [])]

        fake_engines = [Mock(), Mock()]
        with patch("app.routers.ontology.resolve_ws", return_value=10), patch(
            "app.routers.ontology.list_workspace_connections",
            return_value=(10, conn_rows),
        ), patch(
            "app.routers.ontology.create_engine",
            side_effect=fake_engines,
        ), patch(
            "app.routers.ontology.inspect",
            side_effect=[
                FakeInspector({"users": ["id", "name", "email"]}),
                FakeInspector({"users": ["id", "name"]}),
            ],
        ), patch(
            "app.routers.ontology.ensure_model_with_ttl",
            side_effect=lambda data, **kwargs: data,
        ), patch(
            "app.routers.ontology.execute",
            side_effect=[5, None, None, None],
        ), patch(
            "app.routers.ontology._count_draft_unstructured_ael_rows",
            return_value=1,
        ), patch(
            "app.routers.ontology._materialize_unstructured_records_for_version",
            return_value=None,
        ):
            result = ontology.publish_version(
                OntologyVersionPublishRequest(
                    name="v1",
                    data={
                        "entities": [
                            {
                                "id": "e1",
                                "name": "用户",
                                "source_table": "users",
                                "source_type": "structured",
                                "properties": ["id", "name"],
                            }
                        ],
                        "relations": [],
                    },
                ),
                workspace_id=None,
                current_user={"workspace_id": 10},
            )

        self.assertEqual(result["data"]["entities"][0]["connection_id"], 2)

    def test_load_records_uses_entity_connection_id_instead_of_latest_connection(self) -> None:
        class FakeRow:
            def __init__(self, mapping: dict[str, object]) -> None:
                self._mapping = mapping

        class FakeResult:
            def __init__(self, columns: list[str], rows: list[dict[str, object]]) -> None:
                self._columns = columns
                self._rows = rows

            def keys(self) -> list[str]:
                return self._columns

            def __iter__(self):
                for row in self._rows:
                    yield FakeRow(row)

            def fetchall(self):
                return [FakeRow(row) for row in self._rows]

        class FakeConnection:
            def __init__(self, engine_kind: str) -> None:
                self.engine_kind = engine_kind

            def __enter__(self):
                return self

            def __exit__(self, exc_type, exc, tb):
                return False

            def execute(self, stmt, params=None):
                sql = str(stmt)
                if self.engine_kind == "unstructured":
                    return FakeResult([], [])
                if self.engine_kind == "conn2" and "SELECT * FROM users" in sql:
                    return FakeResult(["id", "name"], [{"id": 1, "name": "Alice"}])
                return FakeResult([], [])

        class FakeEngine:
            def __init__(self, kind: str) -> None:
                self.kind = kind

            def connect(self):
                return FakeConnection(self.kind)

            def dispose(self) -> None:
                return None

        class FakeInspector:
            def __init__(self, kind: str) -> None:
                self.kind = kind

            def get_table_names(self) -> list[str]:
                if self.kind == "conn1":
                    return ["orders"]
                if self.kind == "conn2":
                    return ["users"]
                return []

            def get_columns(self, table_name: str) -> list[dict[str, str]]:
                if self.kind == "conn2" and table_name == "users":
                    return [{"name": "id"}, {"name": "name"}]
                return []

            def get_foreign_keys(self, table_name: str) -> list[dict[str, object]]:
                return []

        def fake_create_engine(url, pool_pre_ping=True):
            if "unstructured_data" in str(url):
                return FakeEngine("unstructured")
            if "db2" in str(url):
                return FakeEngine("conn2")
            return FakeEngine("conn1")

        def fake_inspect(engine):
            return FakeInspector(engine.kind)

        conn_rows = [
            {"id": 1, "db_type": "postgresql", "host": "h1", "port": 5432, "username": "u", "password": "p", "database_name": "db1"},
            {"id": 2, "db_type": "postgresql", "host": "h2", "port": 5432, "username": "u", "password": "p", "database_name": "db2"},
        ]
        entity_map = {
            "e1": {
                "id": "e1",
                "name": "用户",
                "original_name": "users",
                "source_table": "users",
                "source_type": "structured",
                "connection_id": 2,
                "properties": ["id", "name"],
                "class_kind": "entity",
            }
        }

        with patch.object(ontology_deployment, "list_workspace_connections", return_value=(10, conn_rows)), patch.object(
            ontology_deployment,
            "get_latest_workspace_connection",
            return_value=(10, conn_rows[0]),
        ), patch.object(
            ontology_deployment,
            "create_engine",
            side_effect=fake_create_engine,
        ), patch.object(
            ontology_deployment,
            "inspect",
            side_effect=fake_inspect,
        ):
            runtime, skipped = ontology_deployment._load_records(
                workspace_id=10,
                version_id=20,
                entity_map=entity_map,
                workspace_name="ws",
                user_id=7,
                model_version_key="",
            )

        self.assertEqual(skipped, [])
        self.assertEqual(runtime["e1"]["table"], "users")
        self.assertEqual(runtime["e1"]["records"][0]["props"]["name"], "Alice")

    def test_export_ttl_hydrates_action_event_core_details(self) -> None:
        payload = ontology.OntologyTtlExportPayload(
            data={
                "entities": [
                    {
                        "id": "a1",
                        "name": "审批动作Action",
                        "class_kind": "action",
                        "properties": ["has_agent", "has_target", "instance", "has_purpose", "has_manner", "implementation_code"],
                    },
                    {
                        "id": "ev1",
                        "name": "签约事件Event",
                        "class_kind": "event",
                        "properties": ["instance", "has_participant", "has_result", "has_precondition"],
                    },
                ],
                "relations": [],
            }
        )
        with patch("app.routers.ontology.resolve_ws", return_value=10), patch(
            "app.routers.ontology._load_draft_unstructured_core_detail",
            side_effect=[
                {
                    "record_key": "action:a1",
                    "data": {
                        "agent": "客户",
                        "target": "合同",
                        "purpose": "审批合同",
                        "manner": "线上",
                        "implementation_code": "run_approval()",
                        "instance_pairs": [{"agent": "张三", "target": "DCT001"}],
                    },
                },
                {
                    "record_key": "event:ev1",
                    "data": {
                        "at_time": "2026-03-09",
                        "at_place": "上海",
                        "has_participant_list": ["客户"],
                        "has_result": "签约成功",
                        "has_precondition": "审批通过",
                        "instance_values": [{"客户": "张三"}],
                    },
                },
            ],
        ):
            result = ontology.export_model_ttl(payload, workspace_id=None, current_user={"workspace_id": 10})
        ttl = result["content"]
        self.assertIn('d2o:actionAgent "客户"', ttl)
        self.assertIn('d2o:actionTarget "合同"', ttl)
        self.assertIn('d2o:actionPurpose "审批合同"', ttl)
        self.assertIn('d2o:actionManner "线上"', ttl)
        self.assertIn('d2o:actionImplementationCode "run_approval()"', ttl)
        self.assertIn('d2o:eventAtTime "2026-03-09"', ttl)
        self.assertIn('d2o:eventAtPlace "上海"', ttl)
        self.assertIn('d2o:eventHasParticipant "[\\"客户\\"]"', ttl)
        self.assertIn('d2o:eventHasResult "签约成功"', ttl)
        self.assertIn('d2o:eventHasPrecondition "审批通过"', ttl)

    def test_get_latest_model_hydrates_core_details(self) -> None:
        row = {
            "id": 2,
            "name": "m1",
            "data": '{"entities":[{"id":"a1","name":"审批动作Action","class_kind":"action","properties":["has_agent"]}],"relations":[]}',
            "created_at": "t",
            "updated_at": "t",
        }
        with patch("app.routers.ontology.resolve_ws", return_value=10), patch(
            "app.routers.ontology.fetch_one",
            return_value=row,
        ), patch(
            "app.routers.ontology._load_draft_unstructured_core_detail",
            return_value={
                "record_key": "action:a1",
                "data": {
                    "agent": "客户",
                    "target": "合同",
                    "purpose": "审批合同",
                    "manner": "线上",
                    "implementation_code": "run_approval()",
                    "instance_pairs": [{"agent": "张三", "target": "DCT001"}],
                },
            },
        ):
            result = ontology.get_latest_model(workspace_id=None, current_user={"workspace_id": 10})
        entity = result["data"]["entities"][0]
        self.assertEqual(entity["agent"], "客户")
        self.assertEqual(entity["target"], "合同")
        self.assertEqual(entity["implementation_code"], "run_approval()")
        self.assertEqual(entity["instance_pairs"], [{"agent": "张三", "target": "DCT001"}])

    def test_versions_list_get_publish_delete(self) -> None:
        version_row = {"id": 3, "name": "v1", "data": '{"entities":[],"relations":[]}', "is_published": 1, "published_at": "t", "created_at": "t"}
        with patch("app.routers.ontology.resolve_ws", return_value=10), patch(
            "app.routers.ontology.fetch_all",
            return_value=[version_row],
        ), patch("app.routers.ontology.fetch_one", return_value=version_row), patch(
            "app.routers.ontology.ensure_model_with_ttl",
            return_value={"entities": [], "relations": [], "ttl_content": "x"},
        ), patch(
            "app.routers.ontology._count_draft_unstructured_ael_rows",
            return_value=5,
        ), patch(
            "app.routers.ontology._sync_draft_unstructured_action_event_logic_records_for_model",
            return_value=None,
        ) as sync_ael, patch(
            "app.routers.ontology._materialize_unstructured_records_for_version",
            return_value=None,
        ), patch("app.routers.ontology.execute", return_value=3):
            listed = ontology.list_versions(workspace_id=None, current_user={"workspace_id": 10})
            one = ontology.get_version(3, workspace_id=None, current_user={"workspace_id": 10})
            pub = ontology.publish_version(OntologyVersionPublishRequest(name="v1", data={"entities": [], "relations": []}), workspace_id=None, current_user={"workspace_id": 10})
            dele = ontology.delete_version(3, workspace_id=None, current_user={"workspace_id": 10})
        self.assertEqual(len(listed["versions"]), 1)
        self.assertEqual(one["id"], 3)
        self.assertTrue(pub["is_published"])
        self.assertTrue(dele["success"])
        sync_ael.assert_not_called()

    def test_publish_version_syncs_when_draft_records_absent(self) -> None:
        with patch("app.routers.ontology.resolve_ws", return_value=10), patch(
            "app.routers.ontology.ensure_model_with_ttl",
            return_value={"entities": [], "relations": [], "ttl_content": "x"},
        ), patch(
            "app.routers.ontology._count_draft_unstructured_ael_rows",
            return_value=0,
        ), patch(
            "app.routers.ontology._sync_draft_unstructured_action_event_logic_records_for_model",
            return_value=None,
        ) as sync_ael, patch(
            "app.routers.ontology._materialize_unstructured_records_for_version",
            return_value=None,
        ), patch("app.routers.ontology.execute", return_value=7):
            result = ontology.publish_version(
                OntologyVersionPublishRequest(name="v1", data={"entities": [], "relations": []}),
                workspace_id=None,
                current_user={"workspace_id": 10},
            )
        self.assertEqual(result["id"], 7)
        sync_ael.assert_called_once()

    def test_publish_version_rewrites_ttl_with_version_metadata(self) -> None:
        execute_calls: list[tuple[str, tuple]] = []

        def fake_execute(sql: str, params: tuple):
            execute_calls.append((sql, params))
            if "INSERT INTO ontology_versions" in sql:
                return 7
            return 0

        with patch("app.routers.ontology.resolve_ws", return_value=10), patch(
            "app.routers.ontology._count_draft_unstructured_ael_rows",
            return_value=5,
        ), patch(
            "app.routers.ontology._materialize_unstructured_records_for_version",
            return_value=None,
        ), patch("app.routers.ontology.execute", side_effect=fake_execute):
            result = ontology.publish_version(
                OntologyVersionPublishRequest(
                    name="v1",
                    data={"entities": [{"id": "e1", "name": "customer", "class_kind": "entity", "properties": ["id"]}], "relations": []},
                ),
                workspace_id=None,
                current_user={"workspace_id": 10},
            )

        self.assertEqual(result["id"], 7)
        self.assertIn('owl:versionInfo "v1" ;', result["data"]["ttl_content"])
        self.assertIn('d2o:versionId "7" ;', result["data"]["ttl_content"])
        update_data_calls = [params for sql, params in execute_calls if "UPDATE ontology_versions SET data = ?" in sql]
        self.assertEqual(len(update_data_calls), 1)
        self.assertIn('"version_id": 7', update_data_calls[0][0])

    def test_versions_rollback(self) -> None:
        row = {"id": 3, "name": "v1", "data": '{"entities":[],"relations":[]}'}
        with patch("app.routers.ontology.resolve_ws", return_value=10), patch(
            "app.routers.ontology.fetch_one",
            return_value=row,
        ), patch("app.routers.ontology.execute", return_value=6):
            result = ontology.rollback_version(3, workspace_id=None, current_user={"workspace_id": 10})
        self.assertEqual(result["id"], 6)

    def test_export_ttl_with_data_model_and_error_paths(self) -> None:
        with patch("app.routers.ontology.resolve_ws", return_value=10), patch(
            "app.routers.ontology.ensure_model_with_ttl",
            return_value={"ttl_content": "@prefix : <> .", "ttl_filename": "x.ttl"},
        ):
            result = ontology.export_model_ttl(ontology.OntologyTtlExportPayload(data={"entities": [{"id": "e1"}]}), workspace_id=None, current_user={"workspace_id": 10})
        self.assertEqual(result["format"], "text/turtle")

    def test_deploy_success_and_not_found(self) -> None:
        with patch("app.routers.ontology.resolve_ws", return_value=10), patch(
            "app.routers.ontology.fetch_one",
            return_value={"id": 3, "name": "v1", "data": '{"entities":[],"relations":[]}'},
        ), patch(
            "app.routers.ontology.deploy_ontology_version_to_neo4j",
            return_value={"workspace_id": 10, "version_id": 3, "version_name": "v1", "deployed_at": "t", "node_count": 0, "edge_count": 0, "entity_counts": {}, "relation_counts": {}, "skipped_entities": []},
        ), patch("app.routers.ontology.execute", return_value=0):
            ok = ontology.deploy_version(OntologyDeployRequest(version_id=3), workspace_id=None, current_user={"workspace_id": 10})
        self.assertEqual(ok["version_id"], 3)

        with patch("app.routers.ontology.resolve_ws", return_value=10), patch(
            "app.routers.ontology.fetch_one",
            return_value=None,
        ):
            with self.assertRaises(HTTPException):
                ontology.deploy_version(OntologyDeployRequest(version_id=999), workspace_id=None, current_user={"workspace_id": 10})

    def test_instantiation_graph_success_not_found_and_k_hop_bounds(self) -> None:
        with patch("app.routers.ontology.resolve_ws", return_value=10), patch(
            "app.routers.ontology._load_instantiation_context",
            return_value={"latest": None, "schema_entities": [], "schema_relations": [], "root_entity_id": "", "root_entity_name": ""},
        ), patch("app.routers.ontology._load_competency_question", return_value=None), patch(
            "app.routers.ontology.query_neo4j_instantiation_graph",
            return_value={"nodes": [], "edges": [], "matched_entity_names": [], "seed_instance_count": 0, "instance_key": "", "instance_name": "", "root_entity_id": "", "root_entity_name": ""},
        ), patch("app.routers.ontology.list_neo4j_instantiation_instances", return_value=[]):
            result = ontology.get_instantiation_graph(workspace_id=None, instance_key=None, question_id=None, k_hop=1, current_user={"workspace_id": 10})
        self.assertEqual(result["summary"]["node_count"], 0)

    def test_instantiation_instances_success_and_empty(self) -> None:
        with patch("app.routers.ontology.resolve_ws", return_value=10), patch(
            "app.routers.ontology.list_neo4j_instantiation_instances",
            return_value=[],
        ):
            result = ontology.list_instantiation_instances(workspace_id=None, current_user={"workspace_id": 10})
        self.assertEqual(result["instances"], [])

    def test_collect_unstructured_core_records_from_model_success(self) -> None:
        model_data = {
            "entities": [
                {"id": "e1", "name": "客户", "class_kind": "entity"},
                {"id": "e2", "name": "合同", "class_kind": "entity"},
                {
                    "id": "a1",
                    "name": "审批动作",
                    "display_name_zh": "审批动作",
                    "original_name": "审批Action",
                    "class_kind": "action",
                    "agent": "客户",
                    "target": "合同",
                    "instance_pairs": [{"agent": "张三", "target": "DCT001"}],
                    "purpose": "审批合同",
                    "manner": "线上",
                    "implementation_code": "run_approval()",
                },
                {
                    "id": "ev1",
                    "name": "签约事件",
                    "display_name_zh": "签约事件",
                    "original_name": "签约Event",
                    "class_kind": "event",
                    "at_time": "2026-03-04",
                    "at_place": "上海",
                    "has_participant": "客户",
                    "has_result": "签约成功",
                    "has_precondition": "审批通过",
                    "instance_values": ["张三"],
                },
                {
                    "id": "l1",
                    "name": "审批规则",
                    "class_kind": "logic",
                    "title": "审批规则",
                    "content": "审批前需校验额度",
                    "involved_entities": ["客户", "合同"],
                },
            ]
        }
        records = ontology._collect_unstructured_core_records_from_model(model_data)
        self.assertEqual(len(records["actions"]), 1)
        self.assertEqual(len(records["events"]), 1)
        self.assertEqual(len(records["logic"]), 1)
        self.assertEqual(records["actions"][0]["agent"], "客户")
        self.assertEqual(records["actions"][0]["action_class"], "审批动作Action")
        self.assertEqual(records["actions"][0]["action_name"], "审批动作Action")
        self.assertEqual(records["events"][0]["has_participant"], "客户")
        self.assertEqual(records["events"][0]["event_class"], "签约事件Event")
        self.assertEqual(records["events"][0]["event_zh_name"], "签约事件Event")
        self.assertEqual(records["logic"][0]["title"], "审批规则")

    def test_collect_unstructured_core_event_names_align_with_ttl_labels(self) -> None:
        model_data = {
            "entities": [
                {"id": "e1", "name": "客户", "class_kind": "entity"},
                {
                    "id": "ev1",
                    "name": "签约事件",
                    "display_name_zh": "签约事件",
                    "original_name": "签约Event",
                    "class_kind": "event",
                    "at_time": "2026-03-04",
                    "at_place": "上海",
                    "has_participant": "客户",
                    "has_result": "签约成功",
                    "has_precondition": "审批通过",
                    "instance_values": [{"客户": "张三"}],
                },
            ]
        }
        records = ontology._collect_unstructured_core_records_from_model(model_data)
        self.assertEqual(len(records["events"]), 1)
        self.assertEqual(records["events"][0]["record_name"], "签约Event")
        self.assertEqual(records["events"][0]["record_zh_name"], "签约Event")
        self.assertEqual(records["events"][0]["event_class"], "签约Event")
        self.assertEqual(records["events"][0]["event_zh_name"], "签约Event")

    def test_collect_unstructured_core_prefers_existing_event_canonical_name(self) -> None:
        model_data = {
            "entities": [
                {"id": "e1", "name": "客户", "class_kind": "entity"},
                {
                    "id": "ev1",
                    "name": "咨询事件",
                    "display_name_zh": "咨询事件",
                    "original_name": "咨询Event",
                    "class_kind": "event",
                    "at_time": "2026-03-04",
                    "at_place": "上海",
                    "has_participant": "客户",
                    "has_result": "咨询完成",
                    "has_precondition": "客户到访",
                    "instance_values": [{"客户": "张三"}],
                },
            ]
        }
        records = ontology._collect_unstructured_core_records_from_model(model_data)
        self.assertEqual(records["events"][0]["record_name"], "咨询Event")
        self.assertEqual(records["events"][0]["record_zh_name"], "咨询Event")
        self.assertEqual(records["events"][0]["event_class"], "咨询Event")
        self.assertEqual(records["events"][0]["event_zh_name"], "咨询Event")

    def test_collect_unstructured_core_action_names_align_with_ttl_labels(self) -> None:
        model_data = {
            "entities": [
                {"id": "e1", "name": "客户", "class_kind": "entity"},
                {"id": "e2", "name": "合同", "class_kind": "entity"},
                {
                    "id": "a1",
                    "name": "稽核动作",
                    "display_name_zh": "稽核动作",
                    "original_name": "稽核Action",
                    "class_kind": "action",
                    "agent": "客户",
                    "target": "合同",
                    "instance_pairs": [{"agent": "张三", "target": "DCT001"}],
                    "purpose": "稽核合同",
                    "manner": "线上",
                    "implementation_code": "audit()",
                },
            ]
        }
        records = ontology._collect_unstructured_core_records_from_model(model_data)
        self.assertEqual(len(records["actions"]), 1)
        self.assertEqual(records["actions"][0]["record_name"], "稽核动作Action")
        self.assertEqual(records["actions"][0]["record_zh_name"], "稽核动作Action")
        self.assertEqual(records["actions"][0]["action_class"], "稽核动作Action")
        self.assertEqual(records["actions"][0]["action_name"], "稽核动作Action")

    def test_collect_unstructured_core_records_from_model_allows_empty_event_place(self) -> None:
        model_data = {
            "entities": [
                {"id": "e1", "name": "客户", "class_kind": "entity"},
                {
                    "id": "ev1",
                    "name": "签约事件",
                    "class_kind": "event",
                    "at_time": "2026-03-04",
                    "at_place": "",
                    "has_participant": "客户",
                    "has_result": "签约成功",
                    "has_precondition": "审批通过",
                    "instance_values": ["张三"],
                },
            ]
        }
        records = ontology._collect_unstructured_core_records_from_model(model_data)
        self.assertEqual(len(records["events"]), 1)
        self.assertEqual(records["events"][0]["at_place"], "")
        self.assertEqual(records["events"][0]["instance_values"], ["张三"])

    def test_collect_unstructured_core_records_from_model_validation(self) -> None:
        model_data = {
            "entities": [
                {"id": "e1", "name": "客户", "class_kind": "entity"},
                {
                    "id": "a1",
                    "name": "审批动作",
                    "class_kind": "action",
                    "agent": "不存在实体",
                    "target": "客户",
                    "instance_pairs": [{"agent": "A", "target": "B"}],
                    "purpose": "审批",
                    "manner": "线上",
                    "implementation_code": "run()",
                },
            ]
        }
        with self.assertRaises(HTTPException):
            ontology._collect_unstructured_core_records_from_model(model_data)

    def test_normalize_unstructured_core_detail_row_supports_legacy_attribute_aliases(self) -> None:
        detail = ontology._normalize_unstructured_core_detail_row(
            "action",
            {
                "record_key": "action:a1",
                "attributes_json": '{"actor":"客户","actionTarget":"合同","actionPurpose":"审批合同","actionManner":"线上","actionImplementationCode":"approve()","actionInstance":[{"agent":"张三","target":"DCT001"}]}',
            },
        )
        self.assertEqual(detail["data"]["agent"], "客户")
        self.assertEqual(detail["data"]["target"], "合同")
        self.assertEqual(detail["data"]["purpose"], "审批合同")
        self.assertEqual(detail["data"]["manner"], "线上")
        self.assertEqual(detail["data"]["implementation_code"], "approve()")
        self.assertEqual(len(detail["data"]["instance_pairs"]), 1)
        self.assertEqual(detail["data"]["instance_pairs"][0]["agent"], "张三")
        self.assertEqual(detail["data"]["instance_pairs"][0]["target"], "DCT001")

        event_detail = ontology._normalize_unstructured_core_detail_row(
            "event",
            {
                "record_key": "event:ev1",
                "attributes_json": '{"atTime":"2026-03-09","eventAtPlace":"上海","eventHasParticipant":["客户"],"eventHasResult":"签约成功","eventHasPrecondition":"审批通过","eventInstance":[{"客户":"张三"}]}',
            },
        )
        self.assertEqual(event_detail["data"]["at_time"], "2026-03-09")
        self.assertEqual(event_detail["data"]["at_place"], "上海")
        self.assertEqual(event_detail["data"]["has_participant_list"], ["客户"])
        self.assertEqual(event_detail["data"]["has_result"], "签约成功")
        self.assertEqual(event_detail["data"]["has_precondition"], "审批通过")
        self.assertEqual(event_detail["data"]["instance_maps"], [{"客户": "张三"}])

    def test_collect_unstructured_core_records_resolves_structured_entity_ids(self) -> None:
        model_data = {
            "entities": [
                {"id": "e1", "name": "customer", "display_name_zh": "customer", "source_table": "corp_customer", "class_kind": "entity"},
                {"id": "e2", "name": "contract", "display_name_zh": "contract", "source_table": "deposit_contract", "class_kind": "entity"},
                {
                    "id": "ev1",
                    "name": "SignedEvent",
                    "display_name_zh": "SignedEvent",
                    "class_kind": "event",
                    "at_time": "2026-03-04",
                    "at_place": "",
                    "has_participant": ["e1", "e2"],
                    "has_result": "done",
                    "has_precondition": "approved",
                    "instance": [{"e1": "Alice", "e2": "DCT001"}],
                },
                {
                    "id": "l1",
                    "name": "SignedLogic",
                    "display_name_zh": "SignedLogic",
                    "class_kind": "logic",
                    "title": "SignedLogic",
                    "content": "approved first",
                    "involved_entities": ["e2"],
                },
            ]
        }
        records = ontology._collect_unstructured_core_records_from_model(model_data)
        self.assertEqual(records["events"][0]["has_participant"], "corp_customer")
        self.assertEqual(records["events"][0]["has_participant_list"], ["corp_customer", "deposit_contract"])
        self.assertEqual(records["events"][0]["instance_maps"], [{"corp_customer": "Alice", "deposit_contract": "DCT001"}])
        self.assertEqual(records["logic"][0]["involved_entities"], ["deposit_contract"])

    def test_strip_entity_kind_suffix(self) -> None:
        self.assertEqual(ontology._strip_entity_kind_suffix("审批Action", "action"), "审批")
        self.assertEqual(ontology._strip_entity_kind_suffix("签约Event", "event"), "签约")
        self.assertEqual(ontology._strip_entity_kind_suffix("规则Logic", "logic"), "规则")

    def test_build_entity_name_candidates_includes_event_aliases(self) -> None:
        candidates = ontology._build_entity_name_candidates(
            "event",
            "签约Event",
            "签约事件",
            "unstructured_data_event_core",
        )
        self.assertIn("签约Event", candidates)
        self.assertIn("签约", candidates)
        self.assertIn("unstructured_data_event_coreEvent", candidates)
    def test_deploy_ontology_version_uses_ttl_rdfs_label_as_neo4j_label(self) -> None:
        model_data = {
            "entities": [
                {
                    "id": "e1",
                    "name": "客户经理",
                    "original_name": "relationship_manager",
                    "class_kind": "entity",
                    "source_type": "structured",
                    "source_table": "relationship_manager",
                }
            ],
            "relations": [],
        }
        runtime = {
            "e1": {
                "entity": model_data["entities"][0],
                "records": [
                    {
                        "record_key": "relationship_manager:1",
                        "row": {"rm_id": "1"},
                        "props": {"record_key": "relationship_manager:1", "rm_id": "1"},
                    }
                ],
            }
        }

        with patch.object(ontology_deployment, "_workspace_scope", return_value=("ws", 7)), patch.object(
            ontology_deployment,
            "_load_records",
            return_value=(runtime, []),
        ), patch.object(ontology_deployment, "_edges", return_value=([], {})), patch.object(
            ontology_deployment,
            "_persist",
        ) as persist_mock:
            result = ontology_deployment.deploy_ontology_version_to_neo4j(
                workspace_id=10,
                version_id=20,
                version_name="v1",
                model_data=model_data,
            )

        persisted_nodes = persist_mock.call_args.args[1]
        self.assertEqual(result["entity_counts"]["relationship_manager"], 1)
        self.assertEqual(persisted_nodes[0]["neo4j_label"], "relationship_manager")
        self.assertEqual(persisted_nodes[0]["entity_name"], "relationship_manager")

    def test_deploy_ontology_version_deduplicates_logic_instances(self) -> None:
        model_data = {
            "entities": [
                {
                    "id": "e20",
                    "name": "审批规则",
                    "original_name": "approval_logic",
                    "class_kind": "logic",
                    "source_type": "unstructured",
                    "source_table": "unstructured_data_logic_core",
                },
                {
                    "id": "e21",
                    "name": "审批规则副本",
                    "original_name": "approval_logic_copy",
                    "class_kind": "logic",
                    "source_type": "unstructured",
                    "source_table": "unstructured_data_logic_core",
                },
            ],
            "relations": [],
        }
        runtime = {
            "e20": {
                "entity": model_data["entities"][0],
                "records": [
                    {
                        "record_key": "logic:1",
                        "row": {"id": "1", "title": "审批规则", "content": "A"},
                        "props": {"record_key": "logic:1", "title": "审批规则", "content": "A"},
                    }
                ],
            },
            "e21": {
                "entity": model_data["entities"][1],
                "records": [
                    {
                        "record_key": "logic:2",
                        "row": {"id": "2", "title": "审批规则", "content": "B"},
                        "props": {"record_key": "logic:2", "title": "审批规则", "content": "B"},
                    }
                ],
            },
        }

        with patch.object(ontology_deployment, "_workspace_scope", return_value=("ws", 7)), patch.object(
            ontology_deployment,
            "_load_records",
            return_value=(runtime, []),
        ), patch.object(ontology_deployment, "_edges", return_value=([], {})), patch.object(
            ontology_deployment,
            "_persist",
        ) as persist_mock:
            result = ontology_deployment.deploy_ontology_version_to_neo4j(
                workspace_id=10,
                version_id=20,
                version_name="v1",
                model_data=model_data,
            )

        persisted_nodes = persist_mock.call_args.args[1]
        self.assertEqual(len(persisted_nodes), 1)
        self.assertEqual(result["entity_counts"]["approval_logic"], 1)
        self.assertEqual(result["entity_counts"]["approval_logic_copy"], 0)
        self.assertEqual(persisted_nodes[0]["props"]["class_kind"], "logic")

    def test_deploy_ontology_version_logic_label_prefers_ttl_rdfs_label(self) -> None:
        model_data = {
            "entities": [
                {
                    "id": "e20",
                    "name": "审批规则",
                    "class_kind": "logic",
                    "source_type": "unstructured",
                    "source_table": "unstructured_data_logic_core",
                }
            ],
            "relations": [],
            "ttl_content": """
@prefix : <http://data2ontology.local/ontology#> .
@prefix d2o: <http://data2ontology.local/vocab#> .
@prefix owl: <http://www.w3.org/2002/07/owl#> .
@prefix rdfs: <http://www.w3.org/2000/01/rdf-schema#> .

:Entity_e20 a owl:Class ;
  rdfs:label "approval_rule_logic" ;
  d2o:displayNameZh "审批规则"@zh ;
  d2o:entityId "e20" ;
  d2o:propertiesJson "[\\"logic_content\\", \\"involved_entities\\"]" ;
  d2o:sourceTable "unstructured_data_logic_core" ;
  d2o:classKind "logic" ;
  d2o:sourceType "unstructured" .
            """.strip(),
        }
        runtime = {
            "e20": {
                "entity": ontology_deployment._schema(model_data)[0]["e20"],
                "records": [
                    {
                        "record_key": "logic:1",
                        "row": {"id": "1", "title": "审批规则", "content": "A"},
                        "props": {"record_key": "logic:1", "title": "审批规则", "content": "A"},
                    }
                ],
            }
        }

        with patch.object(ontology_deployment, "_workspace_scope", return_value=("ws", 7)), patch.object(
            ontology_deployment,
            "_load_records",
            return_value=(runtime, []),
        ), patch.object(ontology_deployment, "_edges", return_value=([], {})), patch.object(
            ontology_deployment,
            "_persist",
        ) as persist_mock:
            result = ontology_deployment.deploy_ontology_version_to_neo4j(
                workspace_id=10,
                version_id=20,
                version_name="v1",
                model_data=model_data,
            )

        persisted_nodes = persist_mock.call_args.args[1]
        self.assertEqual(result["entity_counts"]["approval_rule_logic"], 1)
        self.assertEqual(persisted_nodes[0]["neo4j_label"], "approval_rule_logic")

    def test_deploy_ontology_version_logic_label_uses_ttl_label_when_entity_fields_are_polluted(self) -> None:
        model_data = {
            "entities": [
                {
                    "id": "e20",
                    "name": "atomic_financial_need",
                    "original_name": "atomic_financial_need",
                    "class_kind": "logic",
                    "source_type": "unstructured",
                    "source_table": "unstructured_data_logic_core",
                }
            ],
            "relations": [],
            "ttl_content": """
@prefix : <http://data2ontology.local/ontology#> .
@prefix d2o: <http://data2ontology.local/vocab#> .
@prefix owl: <http://www.w3.org/2002/07/owl#> .
@prefix rdfs: <http://www.w3.org/2000/01/rdf-schema#> .

:Entity_e20 a owl:Class ;
  rdfs:label "approval_rule_logic" ;
  d2o:displayNameZh "瀹℃壒瑙勫垯"@zh ;
  d2o:entityId "e20" ;
  d2o:propertiesJson "[\\"logic_content\\", \\"involved_entities\\"]" ;
  d2o:sourceTable "unstructured_data_logic_core" ;
  d2o:classKind "logic" ;
  d2o:sourceType "unstructured" .
            """.strip(),
        }
        entity_map, _ = ontology_deployment._schema(model_data)
        runtime = {
            "e20": {
                "entity": entity_map["e20"],
                "records": [
                    {
                        "record_key": "logic:1",
                        "row": {"id": "1", "title": "瀹℃壒瑙勫垯", "content": "A"},
                        "props": {"record_key": "logic:1", "title": "瀹℃壒瑙勫垯", "content": "A"},
                    }
                ],
            }
        }

        with patch.object(ontology_deployment, "_workspace_scope", return_value=("ws", 7)), patch.object(
            ontology_deployment,
            "_load_records",
            return_value=(runtime, []),
        ), patch.object(ontology_deployment, "_edges", return_value=([], {})), patch.object(
            ontology_deployment,
            "_persist",
        ) as persist_mock:
            result = ontology_deployment.deploy_ontology_version_to_neo4j(
                workspace_id=10,
                version_id=20,
                version_name="v1",
                model_data=model_data,
            )

        persisted_nodes = persist_mock.call_args.args[1]
        self.assertEqual(result["entity_counts"]["approval_rule_logic"], 1)
        self.assertEqual(persisted_nodes[0]["neo4j_label"], "approval_rule_logic")

    def test_deploy_ontology_version_logic_label_does_not_use_unstructured_core_table_name(self) -> None:
        model_data = {
            "entities": [
                {
                    "id": "l1",
                    "name": "审批规则Logic",
                    "original_name": "unstructured_data_logic_core",
                    "class_kind": "logic",
                    "source_type": "unstructured",
                    "source_table": "unstructured_data_logic_core",
                }
            ],
            "relations": [],
            "ttl_content": """
@prefix : <http://data2ontology.local/ontology#> .
@prefix d2o: <http://data2ontology.local/vocab#> .
@prefix owl: <http://www.w3.org/2002/07/owl#> .
@prefix rdfs: <http://www.w3.org/2000/01/rdf-schema#> .

:Entity_l1 a owl:Class ;
  rdfs:label "approval_logic_label" ;
  d2o:displayNameZh "审批规则Logic"@zh ;
  d2o:entityId "l1" ;
  d2o:propertiesJson "[\\"logic_content\\", \\"involved_entities\\"]" ;
  d2o:sourceTable "unstructured_data_logic_core" ;
  d2o:classKind "logic" ;
  d2o:sourceType "unstructured" .
            """.strip(),
        }
        entity_map, _ = ontology_deployment._schema(model_data)
        runtime = {
            "l1": {
                "entity": entity_map["l1"],
                "records": [
                    {
                        "record_key": "logic:1",
                        "row": {"id": "1", "title": "审批规则Logic", "content": "A"},
                        "props": {"record_key": "logic:1", "title": "审批规则Logic", "content": "A"},
                    }
                ],
            }
        }

        with patch.object(ontology_deployment, "_workspace_scope", return_value=("ws", 7)), patch.object(
            ontology_deployment,
            "_load_records",
            return_value=(runtime, []),
        ), patch.object(ontology_deployment, "_edges", return_value=([], {})), patch.object(
            ontology_deployment,
            "_persist",
        ) as persist_mock:
            ontology_deployment.deploy_ontology_version_to_neo4j(
                workspace_id=10,
                version_id=20,
                version_name="v1",
                model_data=model_data,
            )

        persisted_nodes = persist_mock.call_args.args[1]
        self.assertEqual(persisted_nodes[0]["neo4j_label"], "approval_logic_label")

    def test_deploy_ontology_version_action_event_logic_labels_prefer_ttl_rdfs_label(self) -> None:
        model_data = {
            "entities": [
                {
                    "id": "a1",
                    "name": "审批动作",
                    "class_kind": "action",
                    "source_type": "unstructured",
                    "source_table": "unstructured_data_action_core",
                },
                {
                    "id": "ev1",
                    "name": "签约事件",
                    "class_kind": "event",
                    "source_type": "unstructured",
                    "source_table": "unstructured_data_event_core",
                },
                {
                    "id": "l1",
                    "name": "审批规则",
                    "class_kind": "logic",
                    "source_type": "unstructured",
                    "source_table": "unstructured_data_logic_core",
                },
            ],
            "relations": [],
            "ttl_content": """
@prefix : <http://data2ontology.local/ontology#> .
@prefix d2o: <http://data2ontology.local/vocab#> .
@prefix owl: <http://www.w3.org/2002/07/owl#> .
@prefix rdfs: <http://www.w3.org/2000/01/rdf-schema#> .

:Entity_a1 a owl:Class ;
  rdfs:label "approval_action_label" ;
  d2o:displayNameZh "审批动作"@zh ;
  d2o:entityId "a1" ;
  d2o:propertiesJson "[\\"has_agent\\", \\"has_target\\"]" ;
  d2o:sourceTable "unstructured_data_action_core" ;
  d2o:classKind "action" ;
  d2o:sourceType "unstructured" .

:Entity_ev1 a owl:Class ;
  rdfs:label "signed_event_label" ;
  d2o:displayNameZh "签约事件"@zh ;
  d2o:entityId "ev1" ;
  d2o:propertiesJson "[\\"instance\\", \\"has_participant\\"]" ;
  d2o:sourceTable "unstructured_data_event_core" ;
  d2o:classKind "event" ;
  d2o:sourceType "unstructured" .

:Entity_l1 a owl:Class ;
  rdfs:label "approval_logic_label" ;
  d2o:displayNameZh "审批规则"@zh ;
  d2o:entityId "l1" ;
  d2o:propertiesJson "[\\"logic_content\\", \\"involved_entities\\"]" ;
  d2o:sourceTable "unstructured_data_logic_core" ;
  d2o:classKind "logic" ;
  d2o:sourceType "unstructured" .
            """.strip(),
        }
        entity_map, _ = ontology_deployment._schema(model_data)
        runtime = {
            "a1": {
                "entity": entity_map["a1"],
                "records": [
                    {
                        "record_key": "action:1",
                        "row": {"id": "1", "instance": "[]"},
                        "props": {"record_key": "action:1", "instance": "[]"},
                    }
                ],
            },
            "ev1": {
                "entity": entity_map["ev1"],
                "records": [
                    {
                        "record_key": "event:1",
                        "row": {"id": "1", "instance": "[]"},
                        "props": {"record_key": "event:1", "instance": "[]"},
                    }
                ],
            },
            "l1": {
                "entity": entity_map["l1"],
                "records": [
                    {
                        "record_key": "logic:1",
                        "row": {"id": "1", "title": "审批规则", "content": "A"},
                        "props": {"record_key": "logic:1", "title": "审批规则", "content": "A"},
                    }
                ],
            },
        }

        with patch.object(ontology_deployment, "_workspace_scope", return_value=("ws", 7)), patch.object(
            ontology_deployment,
            "_load_records",
            return_value=(runtime, []),
        ), patch.object(ontology_deployment, "_edges", return_value=([], {})), patch.object(
            ontology_deployment,
            "_persist",
        ) as persist_mock:
            result = ontology_deployment.deploy_ontology_version_to_neo4j(
                workspace_id=10,
                version_id=20,
                version_name="v1",
                model_data=model_data,
            )

        persisted_nodes = persist_mock.call_args.args[1]
        labels = {row["record_key"]: row["neo4j_label"] for row in persisted_nodes}
        self.assertEqual(result["entity_counts"]["approval_action_label"], 1)
        self.assertEqual(result["entity_counts"]["signed_event_label"], 1)
        self.assertEqual(result["entity_counts"]["approval_logic_label"], 1)
        self.assertEqual(labels["action:1"], "approval_action_label")
        self.assertEqual(labels["event:1"], "signed_event_label")
        self.assertEqual(labels["logic:1"], "approval_logic_label")

    def test_schema_prefers_ttl_rdfs_label_over_unstructured_core_table_name(self) -> None:
        model_data = {
            "entities": [
                {
                    "id": "a1",
                    "name": "审批动作",
                    "original_name": "unstructured_data_action_core",
                    "class_kind": "action",
                    "source_type": "unstructured",
                    "source_table": "unstructured_data_action_core",
                },
                {
                    "id": "ev1",
                    "name": "签约事件",
                    "original_name": "unstructured_data_event_core",
                    "class_kind": "event",
                    "source_type": "unstructured",
                    "source_table": "unstructured_data_event_core",
                },
                {
                    "id": "l1",
                    "name": "审批规则",
                    "original_name": "unstructured_data_logic_core",
                    "class_kind": "logic",
                    "source_type": "unstructured",
                    "source_table": "unstructured_data_logic_core",
                },
            ],
            "relations": [],
            "ttl_content": """
@prefix : <http://data2ontology.local/ontology#> .
@prefix d2o: <http://data2ontology.local/vocab#> .
@prefix owl: <http://www.w3.org/2002/07/owl#> .
@prefix rdfs: <http://www.w3.org/2000/01/rdf-schema#> .

:Entity_a1 a owl:Class ;
  rdfs:label "approval_action_label" ;
  d2o:entityId "a1" ;
  d2o:sourceTable "unstructured_data_action_core" ;
  d2o:classKind "action" ;
  d2o:sourceType "unstructured" .

:Entity_ev1 a owl:Class ;
  rdfs:label "signed_event_label" ;
  d2o:entityId "ev1" ;
  d2o:sourceTable "unstructured_data_event_core" ;
  d2o:classKind "event" ;
  d2o:sourceType "unstructured" .

:Entity_l1 a owl:Class ;
  rdfs:label "approval_logic_label" ;
  d2o:entityId "l1" ;
  d2o:sourceTable "unstructured_data_logic_core" ;
  d2o:classKind "logic" ;
  d2o:sourceType "unstructured" .
            """.strip(),
        }

        entity_map, _ = ontology_deployment._schema(model_data)
        self.assertEqual(entity_map["a1"]["original_name"], "approval_action_label")
        self.assertEqual(entity_map["ev1"]["original_name"], "signed_event_label")
        self.assertEqual(entity_map["l1"]["original_name"], "approval_logic_label")

    def test_schema_infers_unstructured_core_source_table_from_class_kind_when_ttl_source_table_empty(self) -> None:
        model_data = {
            "entities": [],
            "relations": [],
            "ttl_content": """
@prefix : <http://data2ontology.local/ontology#> .
@prefix d2o: <http://data2ontology.local/vocab#> .
@prefix owl: <http://www.w3.org/2002/07/owl#> .
@prefix rdfs: <http://www.w3.org/2000/01/rdf-schema#> .

:Entity_a1 a owl:Class ;
  rdfs:label "approval_action_label" ;
  d2o:entityId "a1" ;
  d2o:sourceTable "" ;
  d2o:classKind "action" ;
  d2o:sourceType "unstructured" .

:Entity_ev1 a owl:Class ;
  rdfs:label "signed_event_label" ;
  d2o:entityId "ev1" ;
  d2o:sourceTable "" ;
  d2o:classKind "event" ;
  d2o:sourceType "unstructured" .

:Entity_l1 a owl:Class ;
  rdfs:label "approval_logic_label" ;
  d2o:entityId "l1" ;
  d2o:sourceTable "" ;
  d2o:classKind "logic" ;
  d2o:sourceType "unstructured" .
            """.strip(),
        }

        entity_map, _ = ontology_deployment._schema(model_data)
        self.assertEqual(entity_map["a1"]["source_table"], "unstructured_data_action_core")
        self.assertEqual(entity_map["ev1"]["source_table"], "unstructured_data_event_core")
        self.assertEqual(entity_map["l1"]["source_table"], "unstructured_data_logic_core")

    def test_schema_infers_unstructured_core_source_table_from_class_kind_when_ttl_source_table_missing(self) -> None:
        model_data = {
            "entities": [],
            "relations": [],
            "ttl_content": """
@prefix : <http://data2ontology.local/ontology#> .
@prefix d2o: <http://data2ontology.local/vocab#> .
@prefix owl: <http://www.w3.org/2002/07/owl#> .
@prefix rdfs: <http://www.w3.org/2000/01/rdf-schema#> .

:Entity_a1 a owl:Class ;
  rdfs:label "approval_action_label" ;
  d2o:entityId "a1" ;
  d2o:classKind "action" ;
  d2o:sourceType "unstructured" .

:Entity_ev1 a owl:Class ;
  rdfs:label "signed_event_label" ;
  d2o:entityId "ev1" ;
  d2o:classKind "event" ;
  d2o:sourceType "unstructured" .

:Entity_l1 a owl:Class ;
  rdfs:label "approval_logic_label" ;
  d2o:entityId "l1" ;
  d2o:classKind "logic" ;
  d2o:sourceType "unstructured" .
            """.strip(),
        }

        entity_map, _ = ontology_deployment._schema(model_data)
        self.assertEqual(entity_map["a1"]["source_table"], "unstructured_data_action_core")
        self.assertEqual(entity_map["ev1"]["source_table"], "unstructured_data_event_core")
        self.assertEqual(entity_map["l1"]["source_table"], "unstructured_data_logic_core")

    def test_deploy_ontology_version_entity_label_prefers_ttl_display_name_zh(self) -> None:
        model_data = {
            "entities": [
                {
                    "id": "e1",
                    "name": "branch",
                    "original_name": "branch",
                    "class_kind": "entity",
                    "source_type": "structured",
                    "source_table": "branch",
                }
            ],
            "relations": [],
            "ttl_content": """
@prefix : <http://data2ontology.local/ontology#> .
@prefix d2o: <http://data2ontology.local/vocab#> .
@prefix owl: <http://www.w3.org/2002/07/owl#> .
@prefix rdfs: <http://www.w3.org/2000/01/rdf-schema#> .

:Entity_e1 a owl:Class ;
  rdfs:label "branch" ;
  d2o:displayNameZh "分行"@zh ;
  d2o:entityId "e1" ;
  d2o:sourceTable "branch" ;
  d2o:classKind "entity" ;
  d2o:sourceType "structured" .
            """.strip(),
        }
        entity_map, _ = ontology_deployment._schema(model_data)
        runtime = {
            "e1": {
                "entity": entity_map["e1"],
                "records": [
                    {
                        "record_key": "branch:1",
                        "row": {"branch_id": "1"},
                        "props": {"record_key": "branch:1", "branch_id": "1"},
                    }
                ],
            }
        }

        with patch.object(ontology_deployment, "_workspace_scope", return_value=("ws", 7)), patch.object(
            ontology_deployment,
            "_load_records",
            return_value=(runtime, []),
        ), patch.object(ontology_deployment, "_edges", return_value=([], {})), patch.object(
            ontology_deployment,
            "_persist",
        ) as persist_mock:
            result = ontology_deployment.deploy_ontology_version_to_neo4j(
                workspace_id=10,
                version_id=20,
                version_name="v1",
                model_data=model_data,
            )

        persisted_nodes = persist_mock.call_args.args[1]
        self.assertEqual(entity_map["e1"]["name"], "分行")
        self.assertEqual(result["entity_counts"]["分行"], 1)
        self.assertEqual(persisted_nodes[0]["neo4j_label"], "分行")

    def test_deploy_ontology_version_event_props_support_legacy_event_aliases(self) -> None:
        model_data = {
            "entities": [
                {
                    "id": "ev1",
                    "name": "签约事件",
                    "original_name": "signed_event_label",
                    "class_kind": "event",
                    "source_type": "unstructured",
                    "source_table": "unstructured_data_event_core",
                }
            ],
            "relations": [],
        }
        runtime = {
            "ev1": {
                "entity": model_data["entities"][0],
                "records": [
                    {
                        "record_key": "event:1",
                        "row": {
                            "id": "1",
                            "eventAtTime": "2026-03-10 09:00",
                            "eventAtPlace": "上海",
                            "eventHasParticipant": '["corp_customer","deposit_contract"]',
                            "eventHasResult": "签约成功",
                            "eventHasPrecondition": "审批通过",
                            "eventInstance": '[{"corp_customer":"张三公司","deposit_contract":"DCT001"}]',
                        },
                        "props": {"record_key": "event:1"},
                    }
                ],
            }
        }

        with patch.object(ontology_deployment, "_workspace_scope", return_value=("ws", 7)), patch.object(
            ontology_deployment,
            "_load_records",
            return_value=(runtime, []),
        ), patch.object(ontology_deployment, "_edges", return_value=([], {})), patch.object(
            ontology_deployment,
            "_persist",
        ) as persist_mock:
            ontology_deployment.deploy_ontology_version_to_neo4j(
                workspace_id=10,
                version_id=20,
                version_name="v1",
                model_data=model_data,
            )

        persisted_nodes = persist_mock.call_args.args[1]
        props = persisted_nodes[0]["props"]
        self.assertEqual(props["at_time"], "2026-03-10 09:00")
        self.assertEqual(props["at_place"], "上海")
        self.assertEqual(props["has_participant"], '["corp_customer","deposit_contract"]')
        self.assertEqual(props["has_result"], "签约成功")
        self.assertEqual(props["has_precondition"], "审批通过")
        self.assertEqual(props["instance"], '[{"corp_customer":"张三公司","deposit_contract":"DCT001"}]')

    def test_deploy_ontology_version_event_props_support_attributes_json_fallback(self) -> None:
        model_data = {
            "entities": [
                {
                    "id": "ev1",
                    "name": "签约事件",
                    "original_name": "signed_event_label",
                    "class_kind": "event",
                    "source_type": "unstructured",
                    "source_table": "unstructured_data_event_core",
                }
            ],
            "relations": [],
        }
        runtime = {
            "ev1": {
                "entity": model_data["entities"][0],
                "records": [
                    {
                        "record_key": "event:1",
                        "row": {
                            "id": "1",
                            "attributes_json": '{"eventAtTime":"2026-03-10 10:00","eventAtPlace":"北京","eventHasParticipant":["corp_customer"],"eventHasResult":"已完成","eventHasPrecondition":"已审批","eventInstance":[{"corp_customer":"李四公司"}]}',
                        },
                        "props": {"record_key": "event:1"},
                    }
                ],
            }
        }

        with patch.object(ontology_deployment, "_workspace_scope", return_value=("ws", 7)), patch.object(
            ontology_deployment,
            "_load_records",
            return_value=(runtime, []),
        ), patch.object(ontology_deployment, "_edges", return_value=([], {})), patch.object(
            ontology_deployment,
            "_persist",
        ) as persist_mock:
            ontology_deployment.deploy_ontology_version_to_neo4j(
                workspace_id=10,
                version_id=20,
                version_name="v1",
                model_data=model_data,
            )

        props = persist_mock.call_args.args[1][0]["props"]
        self.assertEqual(props["at_time"], "2026-03-10 10:00")
        self.assertEqual(props["at_place"], "北京")
        self.assertEqual(props["has_participant"], ["corp_customer"])
        self.assertEqual(props["has_result"], "已完成")
        self.assertEqual(props["has_precondition"], "已审批")
