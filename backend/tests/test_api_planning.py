from __future__ import annotations

import unittest
from unittest.mock import patch

from _test_utils import ensure_backend_on_path

ensure_backend_on_path()

from fastapi import HTTPException

from app.routers import competency
from app.schemas import ConceptNodesRequest, PlanningChatRequest, PlanningStatePayload


class PlanningApiTests(unittest.TestCase):
    def test_build_external_db_url_supports_postgres_alias(self) -> None:
        url = competency._build_external_db_url(
            {
                "db_type": "postgres",
                "host": "h",
                "port": 5432,
                "username": "u",
                "password": "p",
                "database_name": "d",
            }
        )
        self.assertIn("postgresql+psycopg2://", url)

    def test_planning_state_get_put(self) -> None:
        with patch("app.routers.competency.resolve_ws", return_value=10), patch(
            "app.routers.competency.fetch_one",
            return_value=None,
        ), patch("app.routers.competency._save_planning_state", return_value=None):
            got = competency.get_planning_state(workspace_id=None, current_user={"workspace_id": 10})
            upd = competency.update_planning_state(PlanningStatePayload(selected_tables=["users"]), workspace_id=None, current_user={"workspace_id": 10})
        self.assertEqual(got["selected_tables"], [])
        self.assertEqual(upd["selected_tables"], ["users"])

    def test_planning_chat_messages_list_and_clear(self) -> None:
        with patch("app.routers.competency.resolve_ws", return_value=10), patch(
            "app.routers.competency.fetch_all",
            return_value=[{"id": 1, "role": "user", "content": "hi", "created_at": "t"}],
        ), patch("app.routers.competency.execute", return_value=0):
            listed = competency.list_planning_chat_messages(workspace_id=None, current_user={"workspace_id": 10})
            cleared = competency.clear_planning_chat_messages(workspace_id=None, current_user={"workspace_id": 10})
        self.assertEqual(len(listed["messages"]), 1)
        self.assertTrue(cleared["success"])

    def test_planning_history_sql_config_get_put(self) -> None:
        conn_row = {"db_type": "postgres", "host": "h", "port": 5432, "username": "u", "database_name": "d"}
        with patch("app.routers.competency.resolve_ws", return_value=10), patch(
            "app.routers.competency._load_history_sql_config",
            return_value=None,
        ):
            got = competency.get_history_sql_config(workspace_id=None, current_user={"workspace_id": 10})
        self.assertFalse(got["configured"])

        with patch("app.routers.competency.resolve_ws", return_value=10), patch(
            "app.routers.competency._get_workspace_connection",
            return_value=conn_row,
        ), patch("app.routers.competency._external_list_tables", return_value={"history_sql"}), patch(
            "app.routers.competency._get_external_table_columns",
            return_value=[{"name": "sql_text"}],
        ), patch("app.routers.competency.execute", return_value=0):
            saved = competency.save_history_sql_config(
                {"connection_id": 1, "table_name": "history_sql", "sql_column": "sql_text"},
                workspace_id=None,
                current_user={"workspace_id": 10},
            )
        self.assertTrue(saved["configured"])

    def test_planning_history_sql_tables_and_stats(self) -> None:
        conn_row = {"db_type": "postgres", "database_name": "d"}
        with patch("app.routers.competency.resolve_ws", return_value=10), patch(
            "app.routers.competency._get_workspace_connection",
            return_value=conn_row,
        ), patch("app.routers.competency._external_list_tables", return_value={"t1", "t2"}), patch(
            "app.routers.competency._collect_history_sql_context",
            return_value={"configured": True, "connection_id": 1, "table_name": "t1", "sql_column": "sql", "total_query_count": 3, "matched_query_count": 2, "queries": ["select 1"], "updated_at": "t", "error": ""},
        ):
            tables = competency.list_history_sql_tables(connection_id=1, workspace_id=None, current_user={"workspace_id": 10})
            stats = competency.get_history_sql_stats({"selected_tables": ["users"]}, workspace_id=None, current_user={"workspace_id": 10})
        self.assertEqual(tables["connection_id"], 1)
        self.assertEqual(stats["matched_query_count"], 2)

    def test_planning_chat_success_and_validation(self) -> None:
        with patch("app.routers.competency.resolve_ws", return_value=10), patch(
            "app.routers.competency.fetch_one",
            return_value=None,
        ), patch("app.routers.competency._get_questions", return_value=[]), patch(
            "app.routers.competency.list_workspace_tables",
            return_value=["users"],
        ), patch("app.routers.competency._load_available_table_field_names", return_value={}), patch(
            "app.routers.competency._get_files_for_workspace",
            return_value=[],
        ), patch("app.routers.competency._call_planning_llm", return_value=("assistant", ["users"], [], ["User"])), patch(
            "app.routers.competency._save_planning_state",
            return_value=None,
        ), patch("app.routers.competency.execute", return_value=0):
            ok = competency.planning_chat(PlanningChatRequest(message="优化"), workspace_id=None, current_user={"workspace_id": 10})
        self.assertIn("assistant_message", ok)
        with self.assertRaises(HTTPException):
            competency.planning_chat(PlanningChatRequest(message=""), workspace_id=None, current_user={"workspace_id": 10})

    def test_planning_chat_stream_success_and_error_event(self) -> None:
        with patch("app.routers.competency.resolve_ws", return_value=10), patch(
            "app.routers.competency.fetch_one",
            return_value=None,
        ), patch("app.routers.competency._get_questions", return_value=[]), patch(
            "app.routers.competency.list_workspace_tables",
            return_value=[],
        ), patch("app.routers.competency._load_available_table_field_names", return_value={}), patch(
            "app.routers.competency._get_files_for_workspace",
            return_value=[],
        ), patch("app.routers.competency.execute", return_value=0), patch(
            "app.routers.competency.OPENAI_API_KEY",
            "",
        ):
            response = competency.planning_chat_stream(PlanningChatRequest(message="优化"), workspace_id=None, current_user={"workspace_id": 10})
        self.assertEqual(response.media_type, "application/x-ndjson")

    def test_planning_concept_nodes(self) -> None:
        with patch("app.routers.competency.resolve_ws", return_value=10), patch(
            "app.routers.competency._get_files_for_workspace",
            return_value=[],
        ), patch("app.routers.competency._save_planning_state", return_value=None):
            resp = competency.generate_concept_nodes(
                ConceptNodesRequest(selected_tables=["users"]),
                workspace_id=None,
                current_user={"workspace_id": 10},
            )
        self.assertIn("concept_nodes", resp)

    def test_planning_build_ontology_success_and_validation(self) -> None:
        with self.assertRaises(HTTPException):
            competency.build_ontology_from_planning(
                ConceptNodesRequest(selected_tables=[], selected_file_ids=[]),
                workspace_id=None,
                current_user={"workspace_id": 10},
            )

        draft = {"table_sources": [], "selected_files": [], "history_sql_context": {}, "entity_types": []}
        model = {"entities": [{"id": "e1"}], "relations": []}
        with patch("app.routers.competency.resolve_ws", return_value=10), patch(
            "app.routers.competency._prepare_ontology_execution_draft",
            return_value=draft,
        ), patch("app.routers.competency._build_model_from_execution_draft", return_value=model), patch(
            "app.routers.competency.ensure_model_with_ttl",
            return_value=model | {"ttl_content": "x"},
        ), patch("app.routers.competency.execute", return_value=8), patch(
            "app.routers.competency._save_planning_state",
            return_value=None,
        ):
            ok = competency.build_ontology_from_planning(
                ConceptNodesRequest(selected_tables=["users"]),
                workspace_id=None,
                current_user={"workspace_id": 10},
            )
        self.assertEqual(ok["id"], 8)

    def test_planning_build_ontology_passes_table_connection_ids(self) -> None:
        draft = {"table_sources": [], "selected_files": [], "history_sql_context": {}, "entity_types": []}
        model = {"entities": [{"id": "e1"}], "relations": []}
        with patch("app.routers.competency.resolve_ws", return_value=10), patch(
            "app.routers.competency._prepare_ontology_execution_draft",
            return_value=draft,
        ) as mock_prepare, patch(
            "app.routers.competency._build_model_from_execution_draft",
            return_value=model,
        ), patch(
            "app.routers.competency.ensure_model_with_ttl",
            return_value=model | {"ttl_content": "x"},
        ), patch(
            "app.routers.competency.execute",
            return_value=8,
        ), patch(
            "app.routers.competency._save_planning_state",
            return_value=None,
        ):
            ok = competency.build_ontology_from_planning(
                ConceptNodesRequest(
                    selected_tables=["users"],
                    table_connection_ids={"users": 3},
                ),
                workspace_id=None,
                current_user={"workspace_id": 10},
            )
        self.assertEqual(ok["id"], 8)
        self.assertEqual(
            mock_prepare.call_args.kwargs.get("table_connection_ids"),
            {"users": 3},
        )

    def test_planning_modeling_draft(self) -> None:
        with patch("app.routers.competency.resolve_ws", return_value=10), patch(
            "app.routers.competency._prepare_ontology_execution_draft",
            return_value={"entity_types": []},
        ), patch("app.routers.competency.fetch_all", return_value=[]):
            with self.assertRaises(HTTPException):
                competency.create_modeling_draft({}, workspace_id=None, current_user={"workspace_id": 10})
            ok = competency.create_modeling_draft({"selected_tables": ["users"]}, workspace_id=None, current_user={"workspace_id": 10})
        self.assertIn("draft", ok)

    def test_planning_modeling_table_existence(self) -> None:
        conn_row = {"db_type": "postgres", "database_name": "d"}
        with patch("app.routers.competency.resolve_ws", return_value=10), patch(
            "app.routers.competency._get_workspace_connection",
            return_value=conn_row,
        ), patch("app.routers.competency._external_list_tables", return_value={"users"}):
            with self.assertRaises(HTTPException):
                competency.check_modeling_table_existence({"connection_id": 0}, workspace_id=None, current_user={"workspace_id": 10})
            ok = competency.check_modeling_table_existence({"connection_id": 1, "table_names": ["users"]}, workspace_id=None, current_user={"workspace_id": 10})
        self.assertEqual(ok["connection_id"], 1)

    def test_planning_modeling_execute_success_and_error_paths(self) -> None:
        with patch("app.routers.competency.resolve_ws", return_value=10), patch(
            "app.routers.competency._prepare_ontology_execution_draft",
            return_value={"entity_types": []},
        ), patch(
            "app.routers.competency._load_history_sql_config",
            return_value={},
        ), patch(
            "app.routers.competency.get_latest_workspace_connection",
            return_value=(0, {}),
        ):
            with self.assertRaises(HTTPException):
                competency.execute_ontology_modeling({"selected_tables": ["users"], "connection_id": 1}, workspace_id=None, current_user={"workspace_id": 10})

    def test_infer_table_relations_merges_fk_and_field_inference(self) -> None:
        table_sources = [
            {
                "table_name": "orders",
                "related_fields": [
                    {"field_name": "id"},
                    {"field_name": "customer_id"},
                    {"field_name": "channel_id"},
                ],
            },
            {"table_name": "customers", "related_fields": [{"field_name": "id"}]},
            {"table_name": "channels", "related_fields": [{"field_name": "channel_id"}]},
        ]
        fk_relations = [
            {
                "source_table": "orders",
                "target_table": "customers",
                "predicate": "related_by_customer",
                "zh_name": "归属客户",
                "evidence_field": "customer_id",
                "target_field": "id",
                "is_foreign_key": True,
            }
        ]

        with patch("app.routers.competency._collect_schema_foreign_keys", return_value=fk_relations):
            relations = competency._infer_table_relations(10, table_sources)

        inferred_keys = {
            (
                str(item.get("source_table") or ""),
                str(item.get("target_table") or ""),
                str(item.get("evidence_field") or ""),
                str(item.get("target_field") or ""),
            )
            for item in relations
            if isinstance(item, dict)
        }
        self.assertIn(("orders", "customers", "customer_id", "id"), inferred_keys)
        self.assertIn(("orders", "channels", "channel_id", "channel_id"), inferred_keys)

    def test_infer_table_relations_supports_shared_identifier_field_without_fk(self) -> None:
        table_sources = [
            {
                "table_name": "orders",
                "related_fields": [
                    {"field_name": "id"},
                    {"field_name": "customer_no"},
                ],
            },
            {
                "table_name": "customers",
                "related_fields": [
                    {"field_name": "id"},
                    {"field_name": "customer_no"},
                ],
            },
        ]

        with patch("app.routers.competency._collect_schema_foreign_keys", return_value=[]):
            relations = competency._infer_table_relations(10, table_sources)

        matched = [
            item
            for item in relations
            if isinstance(item, dict)
            and str(item.get("source_table") or "") == "orders"
            and str(item.get("target_table") or "") == "customers"
            and str(item.get("evidence_field") or "") == "customer_no"
            and str(item.get("target_field") or "") == "customer_no"
        ]
        self.assertTrue(matched)
        self.assertFalse(bool(matched[0].get("is_foreign_key")))

    def test_normalize_structured_relation_zh_name_rejects_placeholder_and_keeps_predicate_only(self) -> None:
        self.assertEqual(
            competency._normalize_structured_relation_zh_name(
                "归属",
                source_entity_zh="存款合同",
                target_entity_zh="客户",
            ),
            "归属",
        )
        self.assertEqual(
            competency._normalize_structured_relation_zh_name(
                "XX关联XX",
                source_entity_zh="存款合同",
                target_entity_zh="客户",
            ),
            "",
        )


    def test_normalize_structured_relation_zh_name_rejects_passive_placeholder_forms(self) -> None:
        self.assertEqual(
            competency._normalize_structured_relation_zh_name(
                "由...创建",
                source_entity_zh="存款合同",
                target_entity_zh="客户经理",
            ),
            "",
        )
        self.assertEqual(
            competency._normalize_structured_relation_zh_name(
                "被客户经理管理",
                source_entity_zh="客户",
                target_entity_zh="客户经理",
            ),
            "",
        )
        self.assertEqual(
            competency._normalize_structured_relation_zh_name(
                "创建",
                source_entity_zh="存款合同",
                target_entity_zh="客户经理",
            ),
            "创建",
        )

    def test_prepare_execution_draft_keeps_structured_fk_fallback(self) -> None:
        normalized_entities = [
            {
                "entity_id": "ent_orders",
                "canonical_name": "orders",
                "aliases": ["orders"],
                "provenance": {"source_type": "structured", "source_name": "orders"},
                "attributes": {"class_kind": "entity", "source_ref": "orders", "source_fields": ["id", "customer_id"]},
                "external_ids": {"source_table": "orders"},
            },
            {
                "entity_id": "ent_customers",
                "canonical_name": "customers",
                "aliases": ["customers"],
                "provenance": {"source_type": "structured", "source_name": "customers"},
                "attributes": {"class_kind": "entity", "source_ref": "customers", "source_fields": ["id"]},
                "external_ids": {"source_table": "customers"},
            },
        ]
        normalized_relations = [
            {
                "relation_id": "rel_orders_customers_fk",
                "type": "related_by_customer",
                "head": "ent_orders",
                "tail": "ent_customers",
                "confidence": 0.91,
                "is_foreign_key": True,
                "join_source_column": "customer_id",
                "join_target_column": "id",
                "provenance": {"source_type": "structured", "source_name": "orders"},
            }
        ]
        fk_relations = [
            {
                "source_table": "orders",
                "target_table": "customers",
                "predicate": "related_by_customer",
                "zh_name": "关联",
                "evidence_field": "customer_id",
                "target_field": "id",
                "is_foreign_key": True,
            }
        ]

        def _mock_extract_fields(
            _ws_id: int,
            table_name: str,
            *,
            connection_id: int | None = None,
        ) -> list[dict[str, str]]:
            del connection_id
            if table_name == "orders":
                return [{"field_name": "id"}, {"field_name": "customer_id"}]
            if table_name == "customers":
                return [{"field_name": "id"}]
            return []

        with patch("app.routers.competency._get_files_for_workspace", return_value=[]), patch(
            "app.routers.competency._collect_history_sql_context",
            return_value={"queries": []},
        ), patch(
            "app.routers.competency._compact_history_sql_for_llm",
            return_value=[],
        ), patch(
            "app.routers.competency._extract_fields_for_table",
            side_effect=_mock_extract_fields,
        ) as mock_extract_fields, patch(
            "app.routers.competency._infer_table_relations",
            return_value=fk_relations,
        ) as mock_infer_relations, patch(
            "app.routers.competency._get_questions",
            return_value=[],
        ), patch(
            "app.routers.competency._call_execution_modeling_multistage_llm",
            return_value=([], [], {}),
        ), patch(
            "app.routers.competency._normalize_llm_entities_relations",
            return_value=(normalized_entities, normalized_relations),
        ), patch(
            "app.routers.competency._infer_entity_zh_names_with_llm",
            return_value={},
        ), patch(
            "app.routers.competency._infer_structured_relation_names_with_llm",
            return_value={},
        ):
            draft = competency._prepare_ontology_execution_draft(
                10,
                ["orders", "customers"],
                [],
                connection_id=9,
            )

        structured_keys = {
            (
                str(item.get("source_table") or ""),
                str(item.get("target_table") or ""),
                str(item.get("evidence_field") or ""),
                str(item.get("target_field") or ""),
            )
            for item in (draft.get("structured_relations") or [])
            if isinstance(item, dict)
        }
        self.assertIn(("orders", "customers", "customer_id", "id"), structured_keys)
        self.assertEqual(mock_infer_relations.call_args.kwargs.get("connection_id"), 9)
        self.assertTrue(mock_extract_fields.call_args_list)
        for call in mock_extract_fields.call_args_list:
            self.assertEqual(call.kwargs.get("connection_id"), 9)

    def test_prepare_execution_draft_keeps_structured_field_matched_relation_for_naming(self) -> None:
        normalized_entities = [
            {
                "entity_id": "ent_orders",
                "canonical_name": "orders",
                "aliases": ["orders"],
                "provenance": {"source_type": "structured", "source_name": "orders"},
                "attributes": {"class_kind": "entity", "source_ref": "orders", "source_fields": ["id", "customer_no"]},
                "external_ids": {"source_table": "orders"},
            },
            {
                "entity_id": "ent_customers",
                "canonical_name": "customers",
                "aliases": ["customers"],
                "provenance": {"source_type": "structured", "source_name": "customers"},
                "attributes": {"class_kind": "entity", "source_ref": "customers", "source_fields": ["id", "customer_no"]},
                "external_ids": {"source_table": "customers"},
            },
        ]
        normalized_relations = [
            {
                "relation_id": "rel_orders_customers_match",
                "type": "belongs_to_customer",
                "zh_name": "归属客户",
                "head": "ent_orders",
                "tail": "ent_customers",
                "confidence": 0.91,
                "is_foreign_key": False,
                "provenance": {"source_type": "structured", "source_name": "orders"},
            }
        ]
        inferred_relations = [
            {
                "source_table": "orders",
                "target_table": "customers",
                "predicate": "belongs_to_customer",
                "zh_name": "归属客户",
                "evidence_field": "customer_no",
                "target_field": "customer_no",
                "is_foreign_key": False,
            }
        ]

        def _mock_extract_fields(
            _ws_id: int,
            table_name: str,
            *,
            connection_id: int | None = None,
        ) -> list[dict[str, str]]:
            del connection_id
            if table_name == "orders":
                return [{"field_name": "id"}, {"field_name": "customer_no"}]
            if table_name == "customers":
                return [{"field_name": "id"}, {"field_name": "customer_no"}]
            return []

        with patch("app.routers.competency._get_files_for_workspace", return_value=[]), patch(
            "app.routers.competency._collect_history_sql_context",
            return_value={"queries": []},
        ), patch(
            "app.routers.competency._compact_history_sql_for_llm",
            return_value=[],
        ), patch(
            "app.routers.competency._extract_fields_for_table",
            side_effect=_mock_extract_fields,
        ), patch(
            "app.routers.competency._infer_table_relations",
            return_value=inferred_relations,
        ), patch(
            "app.routers.competency._get_questions",
            return_value=[],
        ), patch(
            "app.routers.competency._call_execution_modeling_multistage_llm",
            return_value=([], [], {}),
        ), patch(
            "app.routers.competency._normalize_llm_entities_relations",
            return_value=(normalized_entities, normalized_relations),
        ), patch(
            "app.routers.competency._infer_entity_zh_names_with_llm",
            return_value={},
        ), patch(
            "app.routers.competency._infer_structured_relation_names_with_llm",
            return_value={"orders|customers|customer_no|customer_no": {"zh_name": "归属客户", "predicate": "belongs_to_customer"}},
        ):
            draft = competency._prepare_ontology_execution_draft(
                10,
                ["orders", "customers"],
                [],
                connection_id=9,
            )

        matched = [
            item
            for item in (draft.get("relations") or [])
            if isinstance(item, dict)
            and str(item.get("head") or "") == "orders"
            and str(item.get("tail") or "") == "customers"
        ]
        self.assertTrue(matched)
        self.assertEqual(str(matched[0].get("join_source_column") or ""), "customer_no")
        self.assertEqual(str(matched[0].get("join_target_column") or ""), "customer_no")
        self.assertFalse(bool(matched[0].get("is_foreign_key")))

    def test_prepare_execution_draft_uses_table_connection_ids(self) -> None:
        extracted_connections: dict[str, int | None] = {}

        def _mock_extract_fields(
            _ws_id: int,
            table_name: str,
            *,
            connection_id: int | None = None,
        ) -> list[dict[str, str]]:
            extracted_connections[table_name] = connection_id
            return [{"field_name": "id"}]

        with patch("app.routers.competency._get_files_for_workspace", return_value=[]), patch(
            "app.routers.competency._collect_history_sql_context",
            return_value={"queries": []},
        ), patch(
            "app.routers.competency._compact_history_sql_for_llm",
            return_value=[],
        ), patch(
            "app.routers.competency._extract_fields_for_table",
            side_effect=_mock_extract_fields,
        ), patch(
            "app.routers.competency._infer_table_relations",
            return_value=[],
        ) as mock_infer_relations, patch(
            "app.routers.competency._get_questions",
            return_value=[],
        ), patch(
            "app.routers.competency._call_execution_modeling_multistage_llm",
            return_value=([], [], {}),
        ), patch(
            "app.routers.competency._normalize_llm_entities_relations",
            return_value=([], []),
        ), patch(
            "app.routers.competency._infer_entity_zh_names_with_llm",
            return_value={},
        ), patch(
            "app.routers.competency._infer_structured_relation_names_with_llm",
            return_value={},
        ):
            competency._prepare_ontology_execution_draft(
                10,
                ["orders", "customers"],
                [],
                table_connection_ids={"orders": 11, "customers": 22},
            )

        self.assertEqual(extracted_connections.get("orders"), 11)
        self.assertEqual(extracted_connections.get("customers"), 22)
        self.assertIsNone(mock_infer_relations.call_args.kwargs.get("connection_id"))

    def test_collect_action_instance_candidates_uses_entity_connection_ids(self) -> None:
        class _FakeConn:
            def __enter__(self):
                return self

            def __exit__(self, exc_type, exc, tb):
                return False

        class _FakeEngine:
            def connect(self):
                return _FakeConn()

            def dispose(self):
                return None

        class _FakeInspector:
            def get_table_names(self):
                return []

        resolved_connection_ids: list[int | None] = []

        def _mock_resolve_connection(_ws_id: int, preferred_connection_id: int | None = None):
            resolved_connection_ids.append(preferred_connection_id)
            return {
                "id": preferred_connection_id or 0,
                "db_type": "postgresql",
                "host": "localhost",
                "port": 5432,
                "username": "u",
                "password": "p",
                "database_name": "demo",
            }

        draft = {
            "table_sources": [
                {"table_name": "orders", "connection_id": 11, "related_fields": []},
                {"table_name": "customers", "connection_id": 22, "related_fields": []},
            ],
            "entity_types": [
                {
                    "entity_type": "Order",
                    "entity_type_zh": "订单",
                    "table_name": "orders",
                    "source_kind": "table",
                    "source_fields": ["order_no"],
                    "connection_id": 11,
                },
                {
                    "entity_type": "Customer",
                    "entity_type_zh": "客户",
                    "table_name": "customers",
                    "source_kind": "table",
                    "source_fields": ["customer_name"],
                    "connection_id": 22,
                },
            ],
        }

        with patch("app.routers.competency._resolve_modeling_connection_row", side_effect=_mock_resolve_connection), patch(
            "app.routers.competency._build_external_db_url",
            return_value="postgresql://demo",
        ), patch(
            "app.routers.competency.create_engine",
            return_value=_FakeEngine(),
        ), patch(
            "app.routers.competency.inspect",
            return_value=_FakeInspector(),
        ):
            got = competency._collect_structured_entity_instance_candidates_for_action(
                ws_id=10,
                draft=draft,
            )

        self.assertEqual(got, [])
        self.assertEqual(resolved_connection_ids, [11, 22])

    def test_ensure_draft_structured_fk_relations_adds_missing_fk(self) -> None:
        draft = {
            "selected_tables": ["orders", "customers"],
            "table_sources": [
                {"table_name": "orders", "related_fields": [{"field_name": "id"}, {"field_name": "customer_id"}]},
                {"table_name": "customers", "related_fields": [{"field_name": "id"}]},
            ],
            "structured_relations": [],
        }
        inferred_relations = [
            {
                "source_table": "orders",
                "target_table": "customers",
                "predicate": "related_by_customer",
                "zh_name": "关联",
                "evidence_field": "customer_id",
                "target_field": "id",
                "is_foreign_key": True,
            }
        ]

        with patch("app.routers.competency._infer_table_relations", return_value=inferred_relations) as mock_infer:
            next_draft = competency._ensure_draft_structured_fk_relations(
                10,
                draft,
                selected_tables=["orders", "customers"],
                connection_id=7,
            )

        structured_keys = {
            (
                str(item.get("source_table") or ""),
                str(item.get("target_table") or ""),
                str(item.get("evidence_field") or ""),
                str(item.get("target_field") or ""),
            )
            for item in (next_draft.get("structured_relations") or [])
            if isinstance(item, dict)
        }
        self.assertIn(("orders", "customers", "customer_id", "id"), structured_keys)
        self.assertEqual(mock_infer.call_args.kwargs.get("connection_id"), 7)

    def test_table_alias_keys_support_schema_qualified_table(self) -> None:
        aliases = competency._table_alias_keys('public.relationship_manager')
        self.assertIn("relationshipmanager", aliases)
        self.assertIn("relationship", aliases)
        self.assertIn("manager", aliases)
