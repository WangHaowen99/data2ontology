from __future__ import annotations

import copy
import unittest
from unittest.mock import patch

from _test_utils import ensure_backend_on_path

ensure_backend_on_path()

from fastapi import HTTPException

from app.ontology_ttl import ensure_model_with_ttl
from app.routers import competency
from app.schemas import CompetencyChatRequest, CompetencyQuestionCreateRequest, CompetencyQuestionUpdateRequest


class CompetencyApiTests(unittest.TestCase):
    def test_competency_questions_crud(self) -> None:
        created = {"id": 1, "question": "q1", "solution_clue": "", "is_compliant": True, "compliance_reason": "", "compliance_checked_at": "", "created_at": "t", "updated_at": "t"}
        with patch("app.routers.competency.resolve_ws", return_value=10), patch(
            "app.routers.competency._get_questions",
            return_value=[created],
        ), patch("app.routers.competency._find_duplicate_question", return_value=None), patch(
            "app.routers.competency._evaluate_question_compliance",
            return_value=(True, "", "t", ""),
        ), patch("app.routers.competency.execute", return_value=1), patch(
            "app.routers.competency.fetch_one",
            return_value=created,
        ):
            listed = competency.list_competency_questions(workspace_id=None, current_user={"workspace_id": 10})
            c = competency.create_competency_question(CompetencyQuestionCreateRequest(question="q1"), workspace_id=None, current_user={"workspace_id": 10})
            u = competency.update_competency_question(1, CompetencyQuestionUpdateRequest(solution_clue="s"), workspace_id=None, current_user={"workspace_id": 10})
            d = competency.delete_competency_question(1, workspace_id=None, current_user={"workspace_id": 10})
        self.assertEqual(len(listed["questions"]), 1)
        self.assertEqual(c["id"], 1)
        self.assertEqual(u["id"], 1)
        self.assertTrue(d["success"])

    def test_competency_questions_validation_and_duplicate(self) -> None:
        with patch("app.routers.competency.resolve_ws", return_value=10), patch(
            "app.routers.competency._find_duplicate_question",
            return_value={"id": 1},
        ):
            with self.assertRaises(HTTPException):
                competency.create_competency_question(CompetencyQuestionCreateRequest(question="q1"), workspace_id=None, current_user={"workspace_id": 10})

    def test_competency_chat_messages_list_and_clear(self) -> None:
        with patch("app.routers.competency.resolve_ws", return_value=10), patch(
            "app.routers.competency.fetch_all",
            return_value=[{"id": 1, "role": "user", "content": "hi", "created_at": "t"}],
        ), patch("app.routers.competency.execute", return_value=0):
            listed = competency.list_competency_chat_messages(workspace_id=None, current_user={"workspace_id": 10})
            cleared = competency.clear_competency_chat_messages(workspace_id=None, current_user={"workspace_id": 10})
        self.assertEqual(len(listed["messages"]), 1)
        self.assertTrue(cleared["success"])

    def test_competency_chat_success_and_validation(self) -> None:
        question_row = {"id": 1, "question": "q1", "solution_clue": "", "created_at": "t"}
        with patch("app.routers.competency.resolve_ws", return_value=10), patch(
            "app.routers.competency.fetch_one",
            return_value=question_row,
        ), patch("app.routers.competency.execute", return_value=0), patch(
            "app.routers.competency._get_questions",
            return_value=[],
        ), patch(
            "app.routers.competency._call_competency_llm",
            return_value=("question", "优化后问题", "", "assistant"),
        ):
            ok = competency.competency_chat(CompetencyChatRequest(message="优化", referenced_question_ids=[1]), workspace_id=None, current_user={"workspace_id": 10})
        self.assertIn("assistant_message", ok)
        with self.assertRaises(HTTPException):
            competency.competency_chat(CompetencyChatRequest(message="", referenced_question_ids=[1]), workspace_id=None, current_user={"workspace_id": 10})

    def test_competency_chat_confirm_branch(self) -> None:
        question_row = {"id": 1, "question": "q1", "solution_clue": "", "created_at": "t", "updated_at": "t"}
        with patch("app.routers.competency.resolve_ws", return_value=10), patch(
            "app.routers.competency.fetch_one",
            side_effect=[question_row, question_row],
        ), patch("app.routers.competency.execute", return_value=0), patch(
            "app.routers.competency._get_questions",
            return_value=[],
        ), patch(
            "app.routers.competency._find_duplicate_question",
            return_value=None,
        ), patch(
            "app.routers.competency._evaluate_question_compliance",
            return_value=(True, "", "t", ""),
        ):
            resp = competency.competency_chat(
                CompetencyChatRequest(message="确认", referenced_question_ids=[1], draft_question="new q"),
                workspace_id=None,
                current_user={"workspace_id": 10},
            )
        self.assertIn("assistant_message", resp)

    def test_competency_chat_llm_error(self) -> None:
        question_row = {"id": 1, "question": "q1", "solution_clue": "", "created_at": "t"}
        with patch("app.routers.competency.resolve_ws", return_value=10), patch(
            "app.routers.competency.fetch_one",
            return_value=question_row,
        ), patch("app.routers.competency.execute", return_value=0), patch(
            "app.routers.competency._call_competency_llm",
            side_effect=RuntimeError("boom"),
        ):
            with self.assertRaises(HTTPException):
                competency.competency_chat(CompetencyChatRequest(message="优化", referenced_question_ids=[1]), workspace_id=None, current_user={"workspace_id": 10})

    def test_competency_chat_stream_success_and_error_event(self) -> None:
        question_row = {"id": 1, "question": "q1", "solution_clue": "", "created_at": "t"}
        with patch("app.routers.competency.resolve_ws", return_value=10), patch(
            "app.routers.competency.fetch_one",
            return_value=question_row,
        ), patch("app.routers.competency.execute", return_value=0), patch(
            "app.routers.competency._get_questions",
            return_value=[],
        ), patch(
            "app.routers.competency._find_duplicate_question",
            return_value=None,
        ), patch(
            "app.routers.competency._evaluate_question_compliance",
            return_value=(True, "", "t", ""),
        ):
            response = competency.competency_chat_stream(
                CompetencyChatRequest(message="确认", referenced_question_ids=[1], draft_question="new q"),
                workspace_id=None,
                current_user={"workspace_id": 10},
            )
        self.assertEqual(response.media_type, "application/x-ndjson")


class CompetencyEventActionPruneTests(unittest.TestCase):
    def _build_draft_and_model(self) -> tuple[dict, dict]:
        draft = {
            "entity_types": [
                {"entity_type": "FundFlowEvent", "entity_type_zh": "", "class_kind": "event"},
                {"entity_type": "ConsultEvent", "entity_type_zh": "", "class_kind": "event"},
                {"entity_type": "AuditAction", "entity_type_zh": "", "class_kind": "action"},
                {"entity_type": "SuggestAction", "entity_type_zh": "", "class_kind": "action"},
                {"entity_type": "Customer", "entity_type_zh": "Customer", "class_kind": "entity"},
            ],
            "relations": [
                {"head": "FundFlowEvent", "tail": "Customer", "relation_type": "has_participant"},
                {"head": "ConsultEvent", "tail": "Customer", "relation_type": "has_participant"},
                {"head": "AuditAction", "tail": "Customer", "relation_type": "has_target"},
                {"head": "SuggestAction", "tail": "Customer", "relation_type": "has_target"},
            ],
        }
        model = {
            "entities": [
                {"id": "1", "name": "FundFlowEvent", "display_name_zh": "", "class_kind": "event"},
                {"id": "2", "name": "ConsultEvent", "display_name_zh": "", "class_kind": "event"},
                {"id": "3", "name": "AuditAction", "display_name_zh": "", "class_kind": "action"},
                {"id": "4", "name": "SuggestAction", "display_name_zh": "", "class_kind": "action"},
                {"id": "5", "name": "Customer", "display_name_zh": "Customer", "class_kind": "entity"},
            ],
            "relations": [
                {"source": "1", "target": "5", "relation_type": "has_participant"},
                {"source": "2", "target": "5", "relation_type": "has_participant"},
                {"source": "3", "target": "5", "relation_type": "has_target"},
                {"source": "4", "target": "5", "relation_type": "has_target"},
            ],
        }
        return draft, model

    def test_filters_keep_when_records_empty(self) -> None:
        draft, model = self._build_draft_and_model()
        next_draft, removed_event_types, removed_event_relations = competency._filter_execution_draft_events_by_records(
            copy.deepcopy(draft),
            [],
        )
        next_draft, removed_action_types, removed_action_relations = competency._filter_execution_draft_actions_by_records(
            next_draft,
            [],
        )
        next_model, dropped_event_entities, dropped_event_relations = competency._filter_model_graph_events_by_records(
            copy.deepcopy(model),
            [],
        )
        next_model, dropped_action_entities, dropped_action_relations = competency._filter_model_graph_actions_by_records(
            next_model,
            [],
        )
        self.assertEqual(removed_event_types, 0)
        self.assertEqual(removed_event_relations, 0)
        self.assertEqual(removed_action_types, 0)
        self.assertEqual(removed_action_relations, 0)
        self.assertEqual(dropped_event_entities, 0)
        self.assertEqual(dropped_event_relations, 0)
        self.assertEqual(dropped_action_entities, 0)
        self.assertEqual(dropped_action_relations, 0)
        self.assertEqual(len(next_draft.get("entity_types", [])), len(draft["entity_types"]))
        self.assertEqual(len(next_draft.get("relations", [])), len(draft["relations"]))
        self.assertEqual(len(next_model.get("entities", [])), len(model["entities"]))
        self.assertEqual(len(next_model.get("relations", [])), len(model["relations"]))

    def test_filters_prune_all_when_records_empty_with_prune_flag(self) -> None:
        draft, model = self._build_draft_and_model()
        next_draft, removed_event_types, removed_event_relations = competency._filter_execution_draft_events_by_records(
            copy.deepcopy(draft),
            [],
            prune_when_no_records=True,
        )
        next_draft, removed_action_types, removed_action_relations = competency._filter_execution_draft_actions_by_records(
            next_draft,
            [],
            prune_when_no_records=True,
        )
        next_model, dropped_event_entities, dropped_event_relations = competency._filter_model_graph_events_by_records(
            copy.deepcopy(model),
            [],
            prune_when_no_records=True,
        )
        next_model, dropped_action_entities, dropped_action_relations = competency._filter_model_graph_actions_by_records(
            next_model,
            [],
            prune_when_no_records=True,
        )
        self.assertEqual(removed_event_types, 2)
        self.assertEqual(removed_event_relations, 2)
        self.assertEqual(removed_action_types, 2)
        self.assertEqual(removed_action_relations, 2)
        self.assertEqual(dropped_event_entities, 2)
        self.assertEqual(dropped_event_relations, 2)
        self.assertEqual(dropped_action_entities, 2)
        self.assertEqual(dropped_action_relations, 2)
        self.assertEqual(len(next_draft.get("entity_types", [])), 1)
        self.assertEqual(len(next_draft.get("relations", [])), 0)
        self.assertEqual(len(next_model.get("entities", [])), 1)
        self.assertEqual(len(next_model.get("relations", [])), 0)

    def test_filters_keep_when_record_keys_do_not_match_any_node(self) -> None:
        draft, model = self._build_draft_and_model()
        event_records = [{"event_class": "UnknownEvent", "event_zh_name": ""}]
        action_records = [{"action_class": "UnknownAction", "action_name": "UnknownAction", "action_zh_name": ""}]
        next_draft, removed_event_types, removed_event_relations = competency._filter_execution_draft_events_by_records(
            copy.deepcopy(draft),
            event_records,
        )
        next_draft, removed_action_types, removed_action_relations = competency._filter_execution_draft_actions_by_records(
            next_draft,
            action_records,
        )
        next_model, dropped_event_entities, dropped_event_relations = competency._filter_model_graph_events_by_records(
            copy.deepcopy(model),
            event_records,
        )
        next_model, dropped_action_entities, dropped_action_relations = competency._filter_model_graph_actions_by_records(
            next_model,
            action_records,
        )
        self.assertEqual(removed_event_types, 0)
        self.assertEqual(removed_event_relations, 0)
        self.assertEqual(removed_action_types, 0)
        self.assertEqual(removed_action_relations, 0)
        self.assertEqual(dropped_event_entities, 0)
        self.assertEqual(dropped_event_relations, 0)
        self.assertEqual(dropped_action_entities, 0)
        self.assertEqual(dropped_action_relations, 0)
        self.assertEqual(len(next_draft.get("entity_types", [])), len(draft["entity_types"]))
        self.assertEqual(len(next_draft.get("relations", [])), len(draft["relations"]))
        self.assertEqual(len(next_model.get("entities", [])), len(model["entities"]))
        self.assertEqual(len(next_model.get("relations", [])), len(model["relations"]))

    def test_filters_prune_unmatched_when_some_records_match(self) -> None:
        draft, model = self._build_draft_and_model()
        event_records = [{"event_class": "FundFlowEvent", "event_zh_name": ""}]
        action_records = [{"action_class": "AuditAction", "action_name": "AuditAction", "action_zh_name": ""}]
        next_draft, removed_event_types, removed_event_relations = competency._filter_execution_draft_events_by_records(
            copy.deepcopy(draft),
            event_records,
        )
        next_draft, removed_action_types, removed_action_relations = competency._filter_execution_draft_actions_by_records(
            next_draft,
            action_records,
        )
        next_model, dropped_event_entities, dropped_event_relations = competency._filter_model_graph_events_by_records(
            copy.deepcopy(model),
            event_records,
        )
        next_model, dropped_action_entities, dropped_action_relations = competency._filter_model_graph_actions_by_records(
            next_model,
            action_records,
        )
        self.assertEqual(removed_event_types, 1)
        self.assertEqual(removed_event_relations, 1)
        self.assertEqual(removed_action_types, 1)
        self.assertEqual(removed_action_relations, 1)
        self.assertEqual(dropped_event_entities, 1)
        self.assertEqual(dropped_event_relations, 1)
        self.assertEqual(dropped_action_entities, 1)
        self.assertEqual(dropped_action_relations, 1)
        self.assertEqual(len(next_draft.get("entity_types", [])), len(draft["entity_types"]) - 2)
        self.assertEqual(len(next_draft.get("relations", [])), len(draft["relations"]) - 2)
        self.assertEqual(len(next_model.get("entities", [])), len(model["entities"]) - 2)
        self.assertEqual(len(next_model.get("relations", [])), len(model["relations"]) - 2)


class CompetencyClassKindNormalizationTests(unittest.TestCase):
    def test_build_model_and_ttl_normalize_chinese_action_event_kinds(self) -> None:
        model = competency._build_model_from_execution_draft(
            {
                "selected_tables": [],
                "entity_types": [
                    {
                        "entity_type": "AuditAction",
                        "entity_type_zh": "稽核动作",
                        "source_kind": "document",
                        "source_ref": "37",
                        "source_fields": [],
                        "class_kind": "动作",
                    },
                    {
                        "entity_type": "FundFlowEvent",
                        "entity_type_zh": "资金回流事件",
                        "source_kind": "document",
                        "source_ref": "31",
                        "source_fields": [],
                        "class_kind": "事件",
                    },
                ],
                "table_sources": [],
                "relations": [],
                "structured_relations": [],
                "entity_zh_name_map": {},
            }
        )

        entities = model.get("entities", [])
        self.assertEqual(entities[0]["class_kind"], "action")
        self.assertEqual(entities[1]["class_kind"], "event")

        ttl_model = ensure_model_with_ttl(model)
        ttl = ttl_model.get("ttl_content", "")
        self.assertIn('d2o:classKind "action"', ttl)
        self.assertIn('d2o:sourceTable "unstructured_data_action_core"', ttl)
        self.assertIn('d2o:classKind "event"', ttl)
        self.assertIn('d2o:sourceTable "unstructured_data_event_core"', ttl)
