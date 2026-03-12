from __future__ import annotations

import concurrent.futures
from datetime import datetime
import hashlib
import json
import logging
import math
import os
import re
import time
import asyncio
import threading
from typing import Any
from urllib.parse import quote_plus

import httpx
from fastapi import APIRouter, Depends, HTTPException, Query
from fastapi.responses import StreamingResponse
from sqlalchemy import create_engine, inspect, text
from sqlalchemy.exc import SQLAlchemyError

from ..config import (
    ONTOLOGY_DB_HOST,
    ONTOLOGY_DB_PASSWORD,
    ONTOLOGY_DB_PORT,
    ONTOLOGY_DB_USER,
    UNSTRUCTURED_DATA_TARGET_DB_NAME,
)
from ..db import execute, fetch_all, fetch_one, resolve_ws
from .auth import get_current_user
from ..ontology_ttl import ensure_model_with_ttl
from .model_api import get_effective_model_api_config
from ..schemas import (
    CompetencyChatMessageListResponse,
    CompetencyChatRequest,
    CompetencyChatResponse,
    CompetencyQuestionCreateRequest,
    CompetencyQuestionListResponse,
    CompetencyQuestionResponse,
    CompetencyQuestionUpdateRequest,
    ConceptNodesRequest,
    PlanningChatMessageListResponse,
    PlanningChatRequest,
    PlanningChatResponse,
    PlanningStatePayload,
    PlanningStateResponse,
)
from ..structured_source import get_latest_workspace_connection, list_workspace_tables, preview_workspace_table

router = APIRouter(prefix="/api", tags=["competency"])
logger = logging.getLogger(__name__)

CONFIRM_RE = re.compile(r"(确认|确定|采用|保存|就这个|用这个)")


def _get_current_llm_config(user_id: int | None = None) -> dict[str, str]:
    config = get_effective_model_api_config(user_id)
    return {
        "api_key": _to_text(config.get("api_key")),
        "base_url": _to_text(config.get("base_url")),
        "model_name": _to_text(config.get("model_name")) or "gpt-4o-mini",
    }


def _require_current_llm_config(user_id: int | None = None) -> dict[str, str]:
    config = _get_current_llm_config(user_id)
    if not config["api_key"]:
        raise RuntimeError("OPENAI_API_KEY is not set")
    if not config["base_url"]:
        raise RuntimeError("OPENAI_BASE_URL is not set")
    return config


def _has_current_llm_config(user_id: int | None = None) -> bool:
    config = _get_current_llm_config(user_id)
    return bool(config["api_key"] and config["base_url"])


def _env_int(name: str, default: int) -> int:
    raw = os.getenv(name)
    try:
        return int(str(raw).strip())
    except Exception:
        return int(default)

EXECUTION_MODELING_LLM_MAX_TOKENS = max(2048, _env_int("EXECUTION_MODELING_LLM_MAX_TOKENS", 128000))
EXECUTION_MODELING_JSON_REPAIR_MAX_TOKENS = max(1024, _env_int("EXECUTION_MODELING_JSON_REPAIR_MAX_TOKENS", 128000))
EXECUTION_MODELING_PROVIDER_MAX_TOKENS = max(0, _env_int("EXECUTION_MODELING_PROVIDER_MAX_TOKENS", 0))

def _resolve_execution_modeling_max_tokens(requested: int) -> int:
    value = max(256, int(requested or 0))
    if EXECUTION_MODELING_PROVIDER_MAX_TOKENS > 0:
        return min(value, EXECUTION_MODELING_PROVIDER_MAX_TOKENS)
    base_url = _get_current_llm_config().get("base_url", "").lower()
    # ModelArts MAAS commonly rejects overly large max_tokens values.
    if "modelarts" in base_url or "maas" in base_url:
        return min(value, 4096)
    return value

GENERIC_ENTITY_ZH_LABELS = {"实体类型", "实体类", "实体", "类型"}

GRAPH_NODE_COLORS = ["#5DAEFF", "#43BF4D", "#FFB366", "#A854A8", "#00B3A4", "#D99E0B"]
HISTORY_SQL_CANDIDATE_COLUMNS = (
    "sql",
    "sql_text",
    "query",
    "query_text",
    "statement",
    "statement_text",
    "sql_query",
    "executed_sql",
    "raw_sql",
)
RDF_RDFS_OWL2_REL_FAMILIES = {
    "rdf:Property",
    "rdfs:subClassOf",
    "rdfs:subPropertyOf",
    "rdfs:domain",
    "rdfs:range",
    "owl:ObjectProperty",
    "owl:DatatypeProperty",
    "owl:TransitiveProperty",
    "owl:SymmetricProperty",
    "owl:AsymmetricProperty",
    "owl:FunctionalProperty",
    "owl:InverseFunctionalProperty",
    "owl:inverseOf",
    "owl:equivalentProperty",
    "owl:equivalentClass",
    "owl:disjointWith",
    "owl:sameAs",
    "owl:differentFrom",
    "custom:ObjectProperty",
}
ACTION_ROLE_RELATION_TYPES = {
    "has_actor",
    "has_target",
    "has_buyer",
    "has_seller",
    "has_product",
    "has_participant",
    "happens_at",
    "happens_on",
}
RELATION_SEMANTICS_ALIASES = {
    "action": "action",
    "dynamic": "action",
    "行为": "action",
    "动作": "action",
    "role": "role",
    "participant_role": "role",
    "participant": "role",
    "角色": "role",
    "static": "static",
    "structural": "static",
    "静态": "static",
}
DIRECTION_EXPECT_TAIL_ACTOR_REL_TYPES = {
    "managed_by",
    "owned_by",
    "assigned_to",
    "reports_to",
}
DIRECTION_EXPECT_HEAD_ACTOR_REL_TYPES = {
    "manages",
    "owns",
    "creates",
    "uses",
    "works_for",
}
ENTITY_ACTOR_HINT_TOKENS = (
    "person",
    "user",
    "customer",
    "client",
    "owner",
    "manager",
    "staff",
    "employee",
    "operator",
    "agent",
    "actor",
    "member",
    "buyer",
    "seller",
    "participant",
    "org",
    "organization",
    "company",
    "team",
    "个人",
    "人员",
    "用户",
    "客户",
    "员工",
    "经理",
    "运营",
    "主体",
    "执行者",
    "代理",
    "买方",
    "卖方",
    "参与者",
    "机构",
    "组织",
    "公司",
)
ZH_DISPLAY_QUOTE_CHARS = "\"'`“”‘’‚‛„‟‹›«»「」『』《》〈〉"
ZH_DISPLAY_QUOTE_TRANSLATION = str.maketrans("", "", ZH_DISPLAY_QUOTE_CHARS)
TECHNICAL_NAME_TRIM_CHARS = "\"'`“”‘’‚‛„‟‹›«»「」『』《》〈〉"
COMPETENCY_OPTIMIZE_SYSTEM_PROMPT = """
你是“知识工程与本体建模”专家，负责优化胜任力问题定义。

请严格遵循“本体建模场景下的胜任力问题定义规范”：
1) 明确业务场景与流程环节（在什么业务活动中评估）。
2) 明确评价对象（岗位/角色/组织/人员群体）。
3) 明确胜任力维度及可量化指标（如时效、准确率、合规率、风险水平）。
4) 明确证据数据来源（结构化表/字段，非结构化文档/规则条款）。
5) 明确判定标准（阈值、时间窗口、比较基准或分级标准）。
6) 问题表达必须可检验、可落地、单句问句，并以“？”结尾。
7) 仅围绕“唯一引用的胜任力问题”做优化，不要发散到其他问题。

你必须先判断用户本轮输入意图是：
- 优化“胜任力问题本身”；
- 还是优化“解决线索”（思路、步骤、概念/关系/属性结构说明）。

如果意图是优化胜任力问题，则输出 optimized_type="question" 且填写 optimized_question。
如果意图是优化解决线索，则输出 optimized_type="solution_clue" 且填写 optimized_solution_clue。
不允许同时输出两者。
当输出 optimized_solution_clue 时必须满足：
- 单段文本（不要分点、不要换行）；
- 精简，建议 60~130 字；
- 不出现“思路：/步骤：/建模：”这类标签前缀。
- 开头必须直接进入业务内容，禁止任何“开头语/引导语/标签前缀”，包括但不限于：
  “回复思路：”“答复：”“建议：”“说明：”“解决线索：”“思路：”“步骤：”“建模：”“如下：”“以下：”及其同义表达。
- 解决线索文本中不得出现“xx：”这种段落标签式写法（允许正常中文标点，但不允许标签+冒号开头）。

输出必须是 JSON（不要输出 markdown，不要输出额外解释）：
{
  "optimized_type": "question|solution_clue",
  "optimized_question": "当 optimized_type=question 时必填，否则为空字符串",
  "optimized_solution_clue": "当 optimized_type=solution_clue 时必填，否则为空字符串",
  "optimization_points": ["优化点1", "优化点2"],
  "next_suggestions": ["建议1", "建议2"],
  "ask_user": "你是否希望我继续修改？如果是，请补充xxx。",
  "assistant_reply": "可选；若提供，将被系统作为补充说明"
}
"""
COMPETENCY_OPTIMIZE_STREAM_SYSTEM_PROMPT = """
你是“知识工程与本体建模”专家，负责优化胜任力问题定义。

请严格遵循本体建模场景下的胜任力问题定义规范：
1) 明确业务场景与流程环节；
2) 明确评价对象；
3) 明确胜任力维度及可量化指标；
4) 明确证据数据来源；
5) 明确判定标准；
6) 问题表达必须可检验、可落地、单句问句，并以“？”结尾；
7) 仅围绕唯一引用问题优化，不发散。

你必须根据用户输入意图二选一：
1) 优化胜任力问题：使用标题【优化后胜任力问题】并且不要输出【优化后解决线索】。
2) 优化解决线索：使用标题【优化后解决线索】并且不要输出【优化后胜任力问题】。
若输出【优化后解决线索】，内容必须是单段精简文本（建议 60~130 字），不要分点、不要换行、不要“思路：/步骤：/建模：”标签。
并且该段文本必须直接进入业务内容，禁止任何开头语/引导语/标签前缀（如“回复思路：”“答复：”“建议：”“说明：”“解决线索：”“如下：”“以下：”等）。

请以纯文本直接回复，格式必须如下（不要 JSON，不要 markdown 代码块）：
<仅保留以下两个标题之一：>
【优化后胜任力问题】 或 【优化后解决线索】
<对应内容>

【本次优化点】
1. ...
2. ...

【继续优化建议】
1. ...
2. ...

【交互确认】
你是否希望我继续修改？如果需要，请告诉我你希望加强的方向。
"""
COMPETENCY_COMPLIANCE_SYSTEM_PROMPT = """
你是“知识工程与本体建模”专家，负责判断胜任力问题是否符合标准，并给出精简的解决线索。

请根据以下规范判断：
1) 问题应明确业务场景与流程环节；
2) 应明确评价对象（岗位/角色/组织/人员群体）；
3) 应包含可衡量的胜任力维度或指标；
4) 应可落地验证，具备数据证据来源与判定依据；
5) 表达为可检验的单句问句，且语义清晰。

同时生成“解决线索”，要求：
- 单段文本（不要分点、不要换行）；
- 开头必须直接进入业务内容，禁止任何开头语/引导语/标签前缀（如“回复思路：”“答复：”“建议：”“说明：”“解决线索：”“思路：”“步骤：”“建模：”“如下：”“以下：”等）；
- 文本中不得使用“xx：”式小标题；
- 内容仍需覆盖回答思路、实施步骤要点和建模结构要点，但以自然一句到两句连贯表达。

输出必须是 JSON（不要 markdown）：
{
  "is_compliant": true,
  "reason": "若不符合，给出1-3条具体原因；若符合，给出简短通过说明。",
  "solution_clue": "精简解决线索"
}
补充强约束：
- is_compliant 必须是 JSON 布尔值 true 或 false（不能是字符串、数字、中文词语）。
"""
PLANNING_OPTIMIZE_SYSTEM_PROMPT = """
你是“知识工程与本体建模”专家，负责根据胜任力问题为数据选择规划提供建议。

要求：
1) 必须基于用户输入和当前胜任力问题进行推荐，不得使用固定模板话术。
2) 只能从给定“可选数据表”和“可选.md文档”中选择，不能虚构新数据源。
3) 选表时必须同时参考“表名”和“字段名”语义，优先选择字段与问题对象/指标直接匹配的数据表。
4) 若用户表达“加入/删除/替换”意图，优先反映到选择结果中。
5) 回复要简洁、可执行，说明为什么这样选，以及下一步建议。
6) 输出必须是 JSON（不要 markdown）。

输出格式：
{
  "assistant_reply": "给用户的自然语言回复",
  "selected_tables": ["表名1", "表名2"],
  "selected_file_ids": [1, 2, 3],
  "concept_nodes": ["实体类型A", "实体类型B"]
}
"""
PLANNING_OPTIMIZE_STREAM_SYSTEM_PROMPT = """
你是“知识工程与本体建模”专家，负责根据胜任力问题优化“数据导入与选择”中的数据选择规划。

请严格遵守：
1) 必须基于“当前胜任力问题集合”和“用户本轮输入”给出建议，不能空泛。
2) 选表必须同时依据“表名”和“字段名”做语义匹配，禁止只按表名做泛化推荐。
3) 只能从给定的“可选数据表”和“可选.md文档”中选择，不能虚构新名称。
4) 如果用户表达加入/移除/替换意图，优先反映到建议里。
5) 回复必须清晰、可执行，且使用以下固定结构与标题，不能缺失任何一段；并在最后一行输出固定结尾句。
6) 不要输出 JSON、不要输出 markdown 代码块、不要输出多余前后缀。

输出格式必须严格如下：
【当前胜任力问题集合】
<逐行列出，必须使用1. 2. 3.编号；若为空写“暂无”>

【相关联的结构化数据】
<仅输出表名，多个用“、”分隔；若无写“暂无”>

【相关联的非结构化数据】
<仅输出.md文件名，每行一个；若无写“暂无”>

【选择理由】
<1-3行，说明为什么建议选择这些结构化数据和非结构化数据>

【继续优化建议】
<仅给出“本次相关联数据”之外的候选建议；必须明确写出未被当前推荐选中的数据库表名或.md文件名；.md 文档必须写“文件名”，禁止仅写 id/编号；禁止重复已选项。若无额外候选，写“暂无额外可推荐数据源”。>

已为您勾选了建议的结构化数据和非结构化数据。
"""

EXECUTION_MODELING_EXTRACTOR_SYSTEM_PROMPT = """
你是知识工程与本体建模专家。任务：基于结构化数据表、Markdown 文档内容、历史 SQL 与胜任力问题集合，抽取可用于 RDF/OWL 的本体类与关系。

输入 JSON 包含：
1) structured_tables: [{ table_name, field_names, fields:[{field_name,sample_value}] }]
2) markdown_docs: [{ doc_id, title, content_excerpt, entity_hints, relation_hints, event_hints }]
3) history_sql_queries: [{ id, sql, matched_tables }]
4) competency_questions: [{ question, solution_clue }]

必须遵守：
1) 结构化抽取必须基于字段级语义，不允许仅按“表名=实体类型”机械映射。
   - 一个表可以拆分出多个业务实体类型；
   - 多个表的字段可共同支撑同一个实体类型；
   - 仅当表整体就是一个稳定业务对象时，才可直接将表映射为实体。
2) 对每个 source_type=structured 的 class，必须给出 source_table 或 source_tables，并给出 source_fields（来自哪些字段）。
3) 非结构化数据必须基于 markdown_docs.content_excerpt 抽取实体类型（source_type=unstructured）、实体关系、Event/Action，以及实体约束/规则。
4) 关系必须参考 RDF 1.1 + RDFS + OWL 2 DL，为每条关系填写 relation_family。
5) 关系必须是有向三元组 (domain, relation, range)；若语义不确定，name 用 related_to，relation_family 用 owl:ObjectProperty。
   - domain 必须是关系箭头起点（语义主语/施事方），range 必须是箭头终点（受事方/归属对象）。
   - 动作关系（action 非空）必须满足“谁做了什么”：domain=动作发起方，range=动作作用对象。
   - 优先输出主动语态关系；不要用“由…创建 / 被…管理 / created_by / managed_by”这类被动表达。
   - 方向示例：
     * A part_of B => A -> B
     * A has_part B => A -> B
     * A managed_by B => A -> B（B 管理 A）
     * A owned_by B => A -> B（B 拥有 A）
     * A depends_on B => A -> B（A 依赖 B）
     * Event has_actor Person => Event -> Person
6) 严格区分 Event 与 Action：
   - Event（事件）：客观发生的状态变化/过程，强调“发生了什么”；
   - Action（行动）：由主体有意实施的行为，强调“谁做了什么”。
7) events.event_nature 必须是 event 或 action：
   - 若 event_nature=event，则 action 必须为空字符串；
   - 若 event_nature=action，则 action 必须是行为动词（如购买、审批、提交）。
8) structured 来源的“静态关系”通常 action 为空字符串；unstructured 来源关系可为静态关系或动作关系。
9) 若关系体现动作语义，relations.action 必须填写动作；并尽量将 name 设为动作关系（而非 related_to）。
10) 对事件请尽量补足参与者与时间角色（如 has_actor / has_participant / happens_at / happens_on）。
11) 请抽取实体自身约束和规则（entity_constraints），用于描述业务规则、校验约束、时序约束、合规限制等。
12) 每条关系提供 evidence（最多3条，优先不同 doc_id）和 confidence(0~1)。
13) 只输出 JSON，不输出 markdown，不输出解释文字。

输出 JSON 格式（严格遵守）：
{
  "classes": [
    {
      "name": "ClassName",
      "zh_name": "中文类名",
      "source_type": "structured|unstructured",
      "class_kind": "entity|event|action|rule|metric|other",
      "source_table": "table_name(可空)",
      "source_tables": ["table1","table2"],
      "source_fields": ["field_a","field_b"],
      "source_doc_id": "doc_id(可空)",
      "aliases": ["别名1", "别名2"]
    }
  ],
  "relations": [
    {
      "key": "Domain#relation#Range",
      "name": "relationName",
      "zh_name": "中文关系名",
      "relation_semantics": "static|action|role",
      "action": "动作/行为（无则空字符串）",
      "relation_family": "rdf:Property|rdfs:subClassOf|rdfs:subPropertyOf|rdfs:domain|rdfs:range|owl:ObjectProperty|owl:DatatypeProperty|owl:TransitiveProperty|owl:SymmetricProperty|owl:AsymmetricProperty|owl:FunctionalProperty|owl:InverseFunctionalProperty|owl:inverseOf|owl:equivalentProperty|owl:equivalentClass|owl:disjointWith|owl:sameAs|owl:differentFrom|custom:ObjectProperty",
      "domain": "ClassName",
      "range": "ClassName",
      "cardinality": "1:1|1:N|N:M|unknown",
      "definition": "一句话定义",
      "support": {
        "doc_count": 0,
        "mentions": 0,
        "evidence": [
          { "doc_id": "doc1", "quote": "<=30字" }
        ]
      },
      "confidence": 0.0
    }
  ],
  "events": [
    {
      "event_name": "Event_001",
      "event_zh_name": "事件中文名",
      "event_class": "PurchaseAction|ExceptionEvent",
      "event_nature": "event|action",
      "action": "当 event_nature=action 时填写，否则为空字符串",
      "source_doc_id": "doc1",
      "participants": [
        { "role": "has_buyer", "role_zh_name": "购买方", "target_class": "Person" },
        { "role": "has_product", "role_zh_name": "商品", "target_class": "Product" },
        { "role": "happens_at", "role_zh_name": "发生时间", "target_class": "TimePoint" }
      ],
      "support": {
        "evidence": [{ "doc_id": "doc1", "quote": "<=30字" }]
      },
      "confidence": 0.0
    }
  ],
  "entity_constraints": [
    {
      "entity": "ClassName",
      "constraint_name": "规则名称",
      "constraint_type": "business_rule|validation|temporal|cardinality|status|compliance|other",
      "description": "规则描述",
      "rule_expression": "可空，规则表达式",
      "applies_when": "可空，触发条件",
      "action": "可空，规则动作",
      "source_doc_id": "doc1",
      "support": {
        "evidence": [{ "doc_id": "doc1", "quote": "<=30字" }]
      },
      "confidence": 0.0
    }
  ],
  "alignment_notes": [
    { "doc_id": "doc1", "mention": "原文提及", "mapped_to": "ClassName|ignored", "rationale": "<=30字" }
  ],
  "conflicts": [
    { "triple": "A#rel#B", "issue": "direction|predicate|mapping", "resolution": "<=30字" }
  ],
  "notes": ["<=30字"]
}
"""
ENTITY_ZH_NAME_INFERENCE_SYSTEM_PROMPT = """
你是知识工程和本体建模专家。任务：根据输入的技术名（数据库表名/实体名）与上下文，为每个实体生成“人类可读”的中文名称。

要求：
1) 结合表名、字段名、胜任力问题和文档摘要进行语义判断，不要机械直译。
2) 中文名称要简洁清晰，通常 2-10 个字，避免“实体类型(...)”“类(...)”这类占位表达。
3) 同一语义对象在不同来源中命名要尽量一致。
4) 如置信度不足，返回最稳妥的业务中性名称，但仍必须是中文。
5) 必须覆盖输入 entities 的全部 key，且每个 key 恰好出现一次，不能遗漏、不能重复、不能新增。
6) 仅输出一个 JSON 对象，禁止 markdown 代码块、解释、注释、前后缀文本。
7) 输出 JSON 必须可被标准 json.loads 直接解析：仅使用双引号、无尾逗号、无注释。
8) 顶层只能包含 "items"；items 内每个对象只能包含 "key" 与 "zh_name" 两个字符串字段。

输出格式：
{
  "items": [
    { "key": "table::deposit_contract", "zh_name": "存款合同" },
    { "key": "entity::corp_customer", "zh_name": "企业客户" }
  ]
}
"""

STRUCTURED_RELATION_NAME_INFERENCE_SYSTEM_PROMPT = """
你是本体建模专家。任务：为结构化数据中的实体关系生成有业务语义的关系名。

输入会提供关系方向（source -> target）、实体名称、表名以及连接字段（外键字段）。

要求：
1) 必须依据 source/target 语义和字段语义生成“有实际意义”的关系名。
2) relation_name_zh 必须是中文谓语短语，只保留关系边本身，不要包含 source/target 实体名。
   例如：“产生”“归属”“负责”“来源于”“隶属”。
3) 禁止输出泛化占位词：关联、相关、关系、外键关联、字段关联、连接、对应。
4) relation_name_zh 中不要包含字段名本身（例如 campaign_id、user_id）。
5) 禁止使用被动/半句式/占位式表达，尤其不要输出“由...创建”“由XX创建”“被...管理”“为...请求审批”“由某方发起”这类形式。
6) relation_name_zh 必须是可直接落在边上的简洁谓语，优先改写为主动表达，如“创建”“管理”“发起审批”“归属”。
7) relation_type 必须是英文 snake_case 机器名，与 relation_name_zh 语义一致（如 produces / belongs_to / originates_from）。
8) 禁止使用通用占位 relation_type：related_to、has_assoc、links_to。
9) 必须严格遵守输入方向：source 是关系起点，target 是关系终点。
10) 必须覆盖输入 relations 的全部 key，且每个 key 恰好一次，不得遗漏、重复、增删。
11) 禁止使用占位模板或未填充示例，例如“XX关联XX”“某实体管理某对象”“A作用于B”。
12) 仅输出 JSON 对象，不要 markdown、不要解释。

输出格式：
{
  "items": [
    {
      "key": "唯一键",
      "relation_name_zh": "中文关系名",
      "relation_type": "snake_case_relation_type"
    }
  ]
}
"""

EXECUTION_MODELING_STRUCTURED_ENTITY_SYSTEM_PROMPT = """
你是本体建模专家。请仅基于结构化数据表抽取实体类型。

输入包含：
1) structured_tables: [{ table_name, field_names, fields:[{field_name,sample_value}] }]
2) competency_questions: [{ question, solution_clue }]

要求：
1) 一张表可以抽取多个实体类型，禁止机械“一表一实体”。
2) 不同数据表的实体类型命名必须可区分，禁止把多个表命名成同一个 entity_name。
   - 若语义接近，也必须给出不同 entity_name（可加表语义后缀）。
   - 每个实体的 source_tables 只允许包含一个表名。
3) 实体名 entity_name 使用技术标识（建议英文/下划线）；entity_zh_name 必须是中文业务名称。
4) entity_zh_name 必须根据表名+字段语义直接推断，不得输出“实体类型/类型/类”这类泛化词。
5) 每个实体必须给出 source_tables 与 source_fields；source_fields 必须来自输入字段名。
6) 只抽取结构化实体，不要输出关系，不要输出 Action/Event。
7) 仅输出 JSON，不要 markdown、不要解释。

输出格式：
{
  "entities": [
    {
      "entity_name": "deposit_contract",
      "entity_zh_name": "存款合同",
      "source_tables": ["deposit_contract"],
      "source_fields": ["contract_no", "principal"],
      "aliases": ["合同"],
      "class_kind": "entity|metric|other",
      "confidence": 0.0
    }
  ]
}
"""

EXECUTION_MODELING_STRUCTURED_RELATION_SYSTEM_PROMPT = """
你是本体建模专家。请基于结构化实体抽取实体之间关系。

输入包含：
1) structured_entities: [{ entity_name, entity_zh_name, source_tables, source_fields }]
2) structured_tables: [{ table_name, field_names, fields }]
3) history_sql_queries: [{ id, sql, matched_tables }]
4) competency_questions: [{ question, solution_clue }]

要求：
1) 关系必须符合两端语义逻辑（主语->宾语）。
2) 必须参考实体名称与实体属性字段（source_fields），必要时结合历史SQL证据。
3) relation_name_zh 必须是中文业务关系名，优先主动语态谓语或谓宾短语（如“负责”“管理”“创建”“归属”）。
4) 明确禁止被动/半句式/占位式关系名，例如“由...发起”“由XX创建”“被...管理”“为...请求审批”“由某方拥有”。
5) relation_type 必须与 relation_name_zh 语义一致，并优先使用主动语态机器名；不要输出 created_by、managed_by、owned_by 这类被动型 relation_type。
6) 无需输出 RDF 关系族字段（relation_family）。
7) 仅输出结构化实体之间关系，不要输出 Action/Event 实体。
8) 仅输出 JSON，不要 markdown、不要解释。

输出格式：
{
  "relations": [
    {
      "source_entity": "entity_a",
      "target_entity": "entity_b",
      "relation_name_zh": "中文关系名",
      "relation_type": "optional_machine_name",
      "relation_semantics": "static|action|role",
      "action": "",
      "evidence": "可含SQL片段或字段依据",
      "confidence": 0.0
    }
  ]
}
"""

EXECUTION_MODELING_DOC_ACTION_EVENT_SYSTEM_PROMPT = """
你是本体建模专家。请针对“单个 markdown 文档”补充 Action/Event 实体、关系以及业务规则约束（Logic）。

输入包含：
1) markdown_doc: { doc_id, title, content_excerpt }
2) structured_entities: 第一步结构化实体结果
3) structured_relations: 第二步结构化关系结果

抽取目标（高召回）：
1) 只补充 Action/Event（不要重复输出通用结构化实体）。
2) Action/Event 都必须作为实体节点输出。
3) 识别时必须兼容三种文本形态：
   - 完整自然语言句子；
   - 表格/流水行（空格、制表符分隔）；
   - 短语或半句。
4) 事件/动作名称必须是“类型名”，不得包含具体实例值（人名、合同号、客户号、金额等）。
   - 例如：不能输出“稽核动作_赵飞Action”，应输出“稽核动作Action”。
5) 不要因为字段缺失而放弃识别：先识别 Action/Event，再补全必填字段。
6) 同时抽取实体约束/业务规则（entity_constraints），用于后续 Logic 入库。

Action 识别规则：
1) 满足以下任一模式即可识别为 action：
   - [主体实例] [动作词] [目标实例/编号]
   - [主体实例] 对 [目标实例] [动作词]
   - [主体实例] [动作词] [目标编号]
2) 示例："赵飞 稽核 DCT202500006" 必须识别为 action（动作=稽核，主体=赵飞，目标=DCT202500006）。
3) core_elements 必填并非空：has_agent、has_target、has_purpose、has_manner。
4) 若文档未明确 purpose/manner，必须补默认值：
   - has_purpose="业务处理"
   - has_manner="常规流程"

Event 识别规则：
1) 满足以下任一模式即可识别为 event：
   - [时间] ... [实例A] ... [实例B] ... 发生/出现/完成/失败/回流/异常 ...
   - [实例] 出现/发生 [事件词]
2) core_elements 必填并非空：at_time、has_result、has_precondition。
3) event.instance 必须非空，且可映射为“实体类型 -> 实例值”集合。
4) 不允许用“待补充/待确认/未提及/未知”等占位文本填充上述必填字段。
5) at_place 可选；无明确地点可留空字符串。

participants 与 instance 规则：
1) participants 中 role 必须是关系语义（如 has_agent / has_target / has_participant / at_time / at_place）。
2) 每个参与者尽量给出：
   - target_entity：实体类型名（优先用 structured_entities 中已存在实体类型名）
   - target_instance：原文出现的具体实例值（一个值）
3) action/event 的 instance 必须是“实体类型 -> 实例值”的映射线索，后续会按数据库逐字段校验。
   - event.instance 推荐：[{ "实体类型A":"实例值A", "实体类型B":"实例值B" }]
   - action 可在 core_elements.has_instance 中提供同类线索。

关系输出规则：
1) relation_name_zh 必须是中文业务关系名（不要“关联/相关/通过xx_id关联”）。
2) 关系只输出能由当前文档证据支持的内容。

输出硬约束：
1) 必须返回顶层键 event_action_entities、relations、entity_constraints、business_logic；没有结果时返回空数组 []，不要省略键。
2) 每条 event_action_entities 必须包含：entity_name、entity_zh_name、event_nature、participants、core_elements、evidence、confidence。
3) 每条 entity_constraints 必须包含：entity、constraint_name、constraint_type、description、rule_expression、applies_when、action、source_doc_id、support、confidence。
4) constraint_type 取值限定：business_rule|validation|temporal|cardinality|status|compliance|other。
5) 每条 business_logic 必须包含：title、content、involved_entities、source_doc_id、support、confidence。
6) business_logic 表示“业务流程/业务逻辑描述”，不要求是硬性规则；content 要用一句到数句描述逻辑。
7) confidence 取 0~1；evidence 尽量给原文片段（<=120字）。
8) 仅输出 JSON，不要 markdown、不要解释。

输出格式：
{
  "event_action_entities": [
    {
      "entity_name": "technical_name",
      "entity_zh_name": "中文名",
      "event_nature": "event|action",
      "action": "",
      "participants": [
        {
          "role": "has_agent",
          "role_zh_name": "执行主体",
          "target_entity": "entity_x",
          "target_instance": "具体实例值"
        }
      ],
      "core_elements": {
        "at_time": "",
        "at_place": "",
        "has_participant": [],
        "has_result": "event 时必填且非空",
        "has_precondition": "event 时必填且非空",
        "has_agent": "action 时必填且非空",
        "has_target": "action 时必填且非空",
        "has_instance": "action 可选；建议填写可映射到agent/target实例对的线索",
        "has_purpose": "action 时必填且非空",
        "has_manner": "action 时必填且非空"
      },
      "evidence": "",
      "confidence": 0.0
    }
  ],
  "relations": [
    {
      "source_entity": "entity_a",
      "target_entity": "entity_b",
      "relation_name_zh": "中文关系名",
      "relation_type": "optional_machine_name",
      "relation_semantics": "static|action|role",
      "action": "",
      "evidence": "",
      "confidence": 0.0
    }
  ],
  "entity_constraints": [
    {
      "entity": "EntityOrClassName",
      "constraint_name": "规则名称",
      "constraint_type": "business_rule|validation|temporal|cardinality|status|compliance|other",
      "description": "规则描述",
      "rule_expression": "可空，规则表达式",
      "applies_when": "可空，触发条件",
      "action": "可空，规则动作",
      "source_doc_id": "doc1",
      "support": {
        "evidence": [{ "doc_id": "doc1", "quote": "<=30字" }]
      },
      "confidence": 0.0
    }
  ],
  "business_logic": [
    {
      "title": "业务逻辑标题",
      "content": "业务逻辑描述文本",
      "involved_entities": ["EntityA", "EntityB"],
      "source_doc_id": "doc1",
      "support": {
        "evidence": [{ "doc_id": "doc1", "quote": "<=30字" }]
      },
      "confidence": 0.0
    }
  ]
}
"""

ACTION_INSTRUMENT_PAIR_INFERENCE_SYSTEM_PROMPT = """
你是本体建模专家。任务：为每条 Action 记录识别“agent/target 对应的数据库实例对”。

输入会提供：
1) normal_entity_instances: 普通实体类型及其数据库候选实例（均来自真实表数据）
2) action_items: Action 记录（含 action_name/agent/target/purpose/manner/source_excerpt）

要求：
1) instance 必须输出为一对或多对 {agent, target}，每对都应来自数据库候选实例。
2) 每对都要同时给出 agent_entity_type 与 target_entity_type，并与实例值匹配。
3) 仅基于输入判断，禁止编造不存在于 normal_entity_instances 的数据。
4) 优先选择在 action 的 source_excerpt / agent / target / purpose 中能语义对应的实例值。
5) 禁止把纯数字ID(如 1、2、3、1001)当作 agent/target；除非该实体候选值几乎全是编号且上下文明确提及该编号。
6) 若无法识别，pairs 返回 []。
7) 必须覆盖输入 action_items 的全部 record_key，且每个 key 恰好一次。
8) 仅输出 JSON 对象，不要 markdown、不要解释。

输出格式：
{
  "items": [
    {
      "record_key": "action_record_key",
      "pairs": [
        {
          "agent_entity_type": "entity_a",
          "target_entity_type": "entity_b",
          "agent": "具体数据A",
          "target": "具体数据B"
        }
      ]
    }
  ]
}
"""

EVENT_INSTANCE_INFERENCE_SYSTEM_PROMPT = """
你是本体建模专家。任务：为每条 Event 记录识别“参与实体类型对应的数据库实例”。

输入会提供：
1) normal_entity_instances: 普通实体类型及其数据库候选实例（均来自真实表数据）
2) event_items: Event 记录（含 event_class/event_zh_name/has_participant/has_result/has_precondition/at_time/at_place/source_excerpt）

要求：
1) 每条 Event 输出 instances 列表，元素格式为 {"entity_type":"...","instance":"..."}。
2) entity_type 与 instance 都必须非空，且 instance 必须来自 normal_entity_instances 的真实候选值。
3) 仅基于输入判断，禁止编造不存在于 normal_entity_instances 的数据。
4) 优先选择在 event 的 source_excerpt / has_participant / has_result / has_precondition 中可语义对应的实例值。
5) 禁止把纯数字ID(如 1、2、3、1001)当作 instance；除非该实体候选值几乎全是编号且上下文明确提及该编号。
6) 若无法识别，instances 返回 []。
7) 必须覆盖输入 event_items 的全部 record_key，且每个 key 恰好一次。
8) 仅输出 JSON 对象，不要 markdown、不要解释。

输出格式：
{
  "items": [
    {
      "record_key": "event_record_key",
      "instances": [
        {
          "entity_type": "entity_a",
          "instance": "具体数据A"
        }
      ]
    }
  ]
}
"""


def _json_loads(value: str | None, default: Any):
    if not value:
        return default
    try:
        return json.loads(value)
    except Exception:
        return default


def _now() -> str:
    return datetime.utcnow().isoformat()


def _strip_code_fence(text: str) -> str:
    value = (text or "").strip()
    if value.startswith("```"):
        value = re.sub(r"^```(?:json)?\s*", "", value, flags=re.IGNORECASE)
        value = re.sub(r"\s*```$", "", value)
    return value.strip()


def _normalize_json_text(text: str) -> str:
    value = str(text or "")
    if not value:
        return ""
    value = value.replace("\ufeff", "")
    value = value.replace("“", '"').replace("”", '"')
    value = value.replace("‘", "'").replace("’", "'")
    # 移除会破坏 JSON 解析的不可见控制字符（保留常见空白符）
    value = "".join(ch for ch in value if ch in {"\n", "\r", "\t"} or ord(ch) >= 32)
    return value.strip()


def _strip_json_trailing_commas(text: str) -> str:
    value = str(text or "")
    if not value:
        return ""
    pattern = re.compile(r",\s*([}\]])")
    prev = None
    current = value
    while current != prev:
        prev = current
        current = pattern.sub(r"\1", current)
    return current


def _escape_invalid_json_backslashes(text: str) -> str:
    value = str(text or "")
    if not value:
        return ""
    # JSON 仅允许特定转义，其他反斜杠需要再转义
    return re.sub(r'\\(?!["\\/bfnrtu])', r"\\\\", value)


def _extract_balanced_json_objects(text: str) -> list[str]:
    value = str(text or "")
    if not value:
        return []
    objects: list[str] = []
    depth = 0
    start = -1
    in_string = False
    escaped = False

    for idx, ch in enumerate(value):
        if in_string:
            if escaped:
                escaped = False
            elif ch == "\\":
                escaped = True
            elif ch == '"':
                in_string = False
            continue

        if ch == '"':
            in_string = True
            continue
        if ch == "{":
            if depth == 0:
                start = idx
            depth += 1
            continue
        if ch == "}" and depth > 0:
            depth -= 1
            if depth == 0 and start >= 0:
                objects.append(value[start : idx + 1])
                start = -1
    return objects


def _parse_llm_json(content: str) -> dict[str, Any] | None:
    raw = _normalize_json_text(_strip_code_fence(content))
    if not raw:
        return None

    candidates: list[str] = []
    seen_candidates: set[str] = set()

    def _push_candidate(value: str):
        text_value = _normalize_json_text(value)
        if not text_value:
            return
        if text_value in seen_candidates:
            return
        seen_candidates.add(text_value)
        candidates.append(text_value)

    _push_candidate(raw)

    for block in re.findall(r"```(?:json)?\s*([\s\S]*?)```", raw, flags=re.IGNORECASE):
        _push_candidate(block)

    start = raw.find("{")
    end = raw.rfind("}")
    if start != -1 and end != -1 and end > start:
        _push_candidate(raw[start : end + 1])

    balanced_objects = _extract_balanced_json_objects(raw)
    # 优先尝试更长对象，减少命中局部 JSON 片段
    for item in sorted(balanced_objects, key=len, reverse=True):
        _push_candidate(item)

    for candidate in candidates:
        variants: list[str] = []
        seen_variants: set[str] = set()

        def _push_variant(value: str):
            text_value = _normalize_json_text(value)
            if not text_value or text_value in seen_variants:
                return
            seen_variants.add(text_value)
            variants.append(text_value)

        _push_variant(candidate)
        _push_variant(_strip_json_trailing_commas(candidate))
        _push_variant(_escape_invalid_json_backslashes(candidate))
        _push_variant(_escape_invalid_json_backslashes(_strip_json_trailing_commas(candidate)))

        for variant in variants:
            try:
                parsed = json.loads(variant)
                if isinstance(parsed, dict):
                    return parsed
            except Exception:
                continue

    return None


def _extract_stream_delta_content(chunk_obj: Any) -> str:
    if not isinstance(chunk_obj, dict):
        return ""
    choices = chunk_obj.get("choices")
    if not isinstance(choices, list) or not choices:
        return ""
    first_choice = choices[0] if isinstance(choices[0], dict) else {}
    delta_obj = first_choice.get("delta")
    if not isinstance(delta_obj, dict):
        return ""
    content = delta_obj.get("content", "")
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        parts: list[str] = []
        for item in content:
            if isinstance(item, dict):
                text_value = item.get("text")
                if isinstance(text_value, str) and text_value:
                    parts.append(text_value)
            elif item is not None:
                parts.append(str(item))
        return "".join(parts)
    return str(content or "")


def _normalize_competency_draft_type(value: Any) -> str:
    text = str(value or "").strip().lower()
    if text in {"solution_clue", "clue", "hint", "solution", "解决线索", "线索"}:
        return "solution_clue"
    if text in {"question", "competency_question", "q", "问题", "胜任力问题"}:
        return "question"
    return ""


def _normalize_solution_clue(value: Any) -> str:
    text = str(value or "").replace("\r\n", "\n").replace("\r", "\n").strip()
    if not text:
        return ""
    # 用户要求：解决线索中不出现“业务专家”字样。
    text = text.replace("业务专家", "").replace("  ", " ").strip()
    lines = [line.strip() for line in text.split("\n")]
    cleaned_lines: list[str] = []
    label_pattern = re.compile(
        r"^(\s*(?:\d+[\.\)、]\s*)?)(?:思路|步骤|建模|方案|说明|建议|方向|要点|结论)\s*[：:]\s*",
        flags=re.IGNORECASE,
    )
    list_prefix_pattern = re.compile(r"^\s*(?:[-*•]+|\d+[\.\)、])\s*")
    for line in lines:
        if not line or line in {"：", ":"}:
            continue
        line = label_pattern.sub(r"\1", line).strip()
        line = list_prefix_pattern.sub("", line).strip()
        line = re.sub(r"\s+", " ", line).strip()
        if line and line not in {"：", ":"}:
            cleaned_lines.append(line)
    if not cleaned_lines:
        return ""

    paragraph = ""
    for item in cleaned_lines:
        part = item.strip()
        if not part:
            continue
        if not paragraph:
            paragraph = part
            continue
        if paragraph.endswith(("。", "！", "？", "；", ";")):
            paragraph = f"{paragraph}{part}"
        else:
            paragraph = f"{paragraph}；{part}"

    paragraph = re.sub(r"[；;，,\s]+$", "", paragraph).strip()
    if not paragraph:
        return ""

    # 仅做单段化和格式清洗，不做长度裁剪。
    if paragraph and not paragraph.endswith(("。", "！", "？")):
        paragraph = f"{paragraph}。"
    return paragraph


def _build_competency_assistant_reply(
    *,
    draft_type: str,
    draft_question: str,
    draft_solution_clue: str,
    optimization_points: list[str],
    next_suggestions: list[str],
    ask_user: str,
    raw_assistant_reply: str = "",
) -> str:
    if draft_type == "solution_clue":
        optimized_block = f"【优化后解决线索】\n{draft_solution_clue}"
    else:
        optimized_block = f"【优化后胜任力问题】\n{draft_question}"

    points_text = "\n".join([f"{idx + 1}. {item}" for idx, item in enumerate(optimization_points)])
    suggestions_text = "\n".join([f"{idx + 1}. {item}" for idx, item in enumerate(next_suggestions)])
    assistant_reply = (
        f"{optimized_block}\n\n"
        f"【本次优化点】\n{points_text}\n\n"
        f"【继续优化建议】\n{suggestions_text}\n\n"
        f"【交互确认】\n{ask_user}"
    )
    if raw_assistant_reply:
        assistant_reply = f"{assistant_reply}\n\n【补充说明】\n{raw_assistant_reply}"
    return assistant_reply


def _call_competency_llm(
    *,
    user_id: int | None = None,
    referenced_question: str,
    referenced_solution_clue: str,
    user_message: str,
    previous_draft_question: str,
    previous_draft_solution_clue: str,
) -> tuple[str, str, str, str]:
    llm_config = _require_current_llm_config(user_id)

    user_prompt = (
        f"唯一引用的胜任力问题：\n{referenced_question}\n\n"
        f"当前解决线索（可能为空）：\n{referenced_solution_clue or '无'}\n\n"
        f"用户本轮输入：\n{user_message}\n\n"
        f"上一轮问题草案（可能为空）：\n{previous_draft_question or '无'}\n\n"
        f"上一轮解决线索草案（可能为空）：\n{previous_draft_solution_clue or '无'}\n\n"
        "请按系统规范优化并输出 JSON。"
    )

    body = {
        "model": llm_config["model_name"],
        "messages": [
            {"role": "system", "content": COMPETENCY_OPTIMIZE_SYSTEM_PROMPT.strip()},
            {"role": "user", "content": user_prompt},
        ],
        "temperature": 0.3,
        "max_tokens": 1200,
        "stream": False,
    }
    url = f"{llm_config['base_url'].rstrip('/')}/chat/completions"
    headers = {
        "Authorization": f"Bearer {llm_config['api_key']}",
        "Content-Type": "application/json",
    }

    with httpx.Client(timeout=90.0) as client:
        resp = client.post(url, headers=headers, json=body)
    if resp.status_code >= 400:
        raise RuntimeError(f"LLM request failed: {resp.status_code}")

    data = resp.json()
    content = (
        data.get("choices", [{}])[0]
        .get("message", {})
        .get("content", "")
    )
    parsed = _parse_llm_json(content)
    if not parsed:
        raise RuntimeError("LLM response is not valid JSON")

    draft_type = _normalize_competency_draft_type(parsed.get("optimized_type"))
    optimized_question = str(parsed.get("optimized_question") or "").strip()
    optimized_solution_clue = _normalize_solution_clue(parsed.get("optimized_solution_clue"))

    if not draft_type:
        if optimized_solution_clue and not optimized_question:
            draft_type = "solution_clue"
        else:
            draft_type = "question"

    if draft_type == "solution_clue" and not optimized_solution_clue:
        raise RuntimeError("LLM optimized_solution_clue is empty")
    if draft_type == "question" and not optimized_question:
        raise RuntimeError("LLM optimized_question is empty")

    optimization_points = _normalize_str_list(parsed.get("optimization_points"))
    next_suggestions = _normalize_str_list(parsed.get("next_suggestions"))
    ask_user = str(parsed.get("ask_user") or "").strip()
    raw_assistant_reply = str(parsed.get("assistant_reply") or "").strip()

    if not optimization_points:
        optimization_points = [
            "补齐了业务场景、评价对象与可量化评估目标。",
            "增强了问题的可检验性与落地性，避免表述空泛。",
        ]
    if not next_suggestions:
        next_suggestions = [
            "补充可用的数据证据来源（表/字段或文档条款）。",
            "明确判定阈值、时间窗口或分级标准。",
        ]
    if not ask_user:
        ask_user = "你是否希望我继续修改？如果需要，请告诉我你想加强的方向（如指标、数据来源、阈值）。"

    assistant_reply = _build_competency_assistant_reply(
        draft_type=draft_type,
        draft_question=optimized_question,
        draft_solution_clue=optimized_solution_clue,
        optimization_points=optimization_points,
        next_suggestions=next_suggestions,
        ask_user=ask_user,
        raw_assistant_reply=raw_assistant_reply,
    )
    return draft_type, optimized_question, optimized_solution_clue, assistant_reply


def _as_bool(value: Any) -> bool | None:
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        if int(value) == 1:
            return True
        if int(value) == 0:
            return False
    if isinstance(value, dict):
        for key in (
            "is_compliant",
            "isCompliant",
            "compliant",
            "compliance",
            "passed",
            "pass",
            "result",
            "verdict",
            "conclusion",
            "label",
            "status",
            "value",
        ):
            if key in value:
                nested = _as_bool(value.get(key))
                if nested is not None:
                    return nested
        return None
    if isinstance(value, list):
        for item in value:
            nested = _as_bool(item)
            if nested is not None:
                return nested
        return None

    text_raw = str(value or "").strip()
    text = text_raw.lower()
    if text in {"true", "1", "yes", "y", "是", "符合", "符合规范", "合规", "通过", "通过评估"}:
        return True
    if text in {"false", "0", "no", "n", "否", "不符合", "不符合规范", "不合规", "不通过", "未通过"}:
        return False

    compact = re.sub(r"[\s\-_:/：,，;；。.!！？?（）()\[\]{}\"'`]+", "", text)
    if compact in {"true", "1", "yes", "y", "是", "符合", "符合规范", "合规", "通过", "通过评估"}:
        return True
    if compact in {"false", "0", "no", "n", "否", "不符合", "不符合规范", "不合规", "不通过", "未通过"}:
        return False

    negative_markers = (
        "不符合",
        "不符合规范",
        "不合规",
        "不通过",
        "未通过",
        "不达标",
        "不满足",
        "不合格",
        "部分符合",
        "基本符合",
        "较符合",
        "需完善",
        "待完善",
        "待补充",
        "fail",
        "failed",
        "not compliant",
        "non-compliant",
        "noncompliant",
    )
    positive_markers = (
        "符合",
        "符合规范",
        "合规",
        "通过",
        "达标",
        "满足",
        "合格",
        "pass",
        "passed",
        "compliant",
    )
    if any(marker in text for marker in negative_markers):
        return False
    if any(marker in text for marker in positive_markers):
        return True
    return None


def _resolve_compliance_bool(parsed: Any, raw_text: str = "") -> bool | None:
    if isinstance(parsed, dict):
        for key in (
            "is_compliant",
            "isCompliant",
            "compliant",
            "compliance",
            "pass",
            "passed",
            "result",
            "verdict",
            "conclusion",
            "label",
            "status",
        ):
            if key in parsed:
                normalized = _as_bool(parsed.get(key))
                if normalized is not None:
                    return normalized

        for key in ("reason", "reasons", "detail", "message"):
            if key in parsed:
                normalized = _as_bool(parsed.get(key))
                if normalized is not None:
                    return normalized

        for key in ("compliance_score", "score", "confidence", "probability"):
            if key not in parsed:
                continue
            raw_score = parsed.get(key)
            try:
                score = float(raw_score)
            except Exception:
                text_score = _to_text(raw_score).replace("%", "").strip()
                try:
                    score = float(text_score)
                except Exception:
                    score = None
            if score is None:
                continue
            if score <= 1:
                return score >= 0.5
            return score >= 60

    text = _to_text(raw_text)
    if text:
        match = re.search(
            r'(?:^|[,{]\s*)"?is_compliant"?\s*[:=]\s*(true|false|1|0|"[^"]+"|\'[^\']+\')',
            text,
            flags=re.IGNORECASE,
        )
        if match:
            candidate = match.group(1).strip().strip('"').strip("'")
            normalized = _as_bool(candidate)
            if normalized is not None:
                return normalized
        normalized = _as_bool(text)
        if normalized is not None:
            return normalized
    return None


def _flatten_reason_items(value: Any) -> list[str]:
    def _clean_text(text: Any) -> str:
        return str(text or "").strip()

    if value is None:
        return []
    if isinstance(value, list):
        items: list[str] = []
        for item in value:
            items.extend(_flatten_reason_items(item))
        return [item for item in items if item]
    if isinstance(value, dict):
        for key in ("reason", "reasons", "detail", "message"):
            if key in value:
                return _flatten_reason_items(value.get(key))
        return []

    text = _clean_text(value)
    if not text:
        return []

    # LLM may return a JSON-like string for reason/reasons.
    if (text.startswith("[") and text.endswith("]")) or (text.startswith("{") and text.endswith("}")):
        try:
            parsed = json.loads(text)
            nested = _flatten_reason_items(parsed)
            if nested:
                return nested
        except Exception:
            pass

    return [text]


def _call_competency_compliance_llm(*, question: str, user_id: int | None = None) -> tuple[bool, str, str]:
    llm_config = _require_current_llm_config(user_id)

    user_prompt = (
        f"待判断的胜任力问题：\n{question}\n\n"
        "请严格按系统要求输出 JSON。"
    )
    body = {
        "model": llm_config["model_name"],
        "messages": [
            {"role": "system", "content": COMPETENCY_COMPLIANCE_SYSTEM_PROMPT.strip()},
            {"role": "user", "content": user_prompt},
        ],
        "temperature": 0.1,
        "max_tokens": 900,
        "stream": False,
    }
    url = f"{llm_config['base_url'].rstrip('/')}/chat/completions"
    headers = {
        "Authorization": f"Bearer {llm_config['api_key']}",
        "Content-Type": "application/json",
    }

    with httpx.Client(timeout=1800) as client:
        resp = client.post(url, headers=headers, json=body)
    if resp.status_code >= 400:
        raise RuntimeError(f"LLM request failed: {resp.status_code}")

    data = resp.json()
    content = (
        data.get("choices", [{}])[0]
        .get("message", {})
        .get("content", "")
    )
    parsed = _parse_llm_json(content)
    if not parsed:
        raise RuntimeError("LLM response is not valid JSON")

    is_compliant = _resolve_compliance_bool(parsed, content)
    raw_reason = parsed.get("reason")
    if raw_reason is None:
        raw_reason = parsed.get("reasons")
    reason_items = _flatten_reason_items(raw_reason)
    if reason_items:
        reason = "\n".join([f"{idx + 1}. {item}" for idx, item in enumerate(reason_items)])
    else:
        reason = ""
    solution_clue = _normalize_solution_clue(parsed.get("solution_clue"))
    if is_compliant is None:
        raise RuntimeError("LLM is_compliant is invalid")
    if not reason:
        reason = "评估完成。"
    if not solution_clue:
        solution_clue = "先锚定业务场景、评价对象与核心指标口径，结合结构化字段与规则文档形成可验证证据链，并围绕核心对象建立概念、关系与关键属性及判定阈值。"
    return is_compliant, reason, solution_clue


MODEL_API_CONFIG_ERROR_PREFIX = "MODEL_API_CONFIG_ERROR:"


def _is_model_api_config_error_text(value: str) -> bool:
    text = str(value or "").strip().lower()
    if not text:
        return False
    keywords = (
        "openai_api_key is not set",
        "openai_base_url is not set",
        "llm request failed: 401",
        "llm request failed: 403",
        "llm request failed: 404",
        "llm request failed[",
        "llm stream request failed: 401",
        "llm stream request failed: 403",
        "llm stream request failed: 404",
        "api request failed: 401",
        "api request failed: 403",
        "api request failed: 404",
        "invalid api key",
        "invalid model",
        "\"type\":\"notfound\"",
        "modelarts.81009",
        "incorrect api key",
        "invalid authentication",
        "authentication_error",
        "unauthorized",
        "not found",
        "all connection attempts failed",
        "connection refused",
        "name or service not known",
        "temporary failure in name resolution",
        "nodename nor servname provided",
        "server disconnected without sending a response",
    )
    return any(keyword in text for keyword in keywords)


def _evaluate_question_compliance(question: str, user_id: int | None = None) -> tuple[int | None, str, str, str]:
    checked_at = _now()
    try:
        is_compliant, reason, solution_clue = _call_competency_compliance_llm(question=question, user_id=user_id)
        return (1 if is_compliant else 0), reason, checked_at, solution_clue
    except Exception as exc:
        fallback_solution_clue = "先明确业务问题的评价对象与评估口径，再补充可量化指标、数据来源和判定标准，并将对象、关系、属性组织为可验证的本体结构。"
        detail = str(exc or "").strip()
        if _is_model_api_config_error_text(detail):
            return None, f"{MODEL_API_CONFIG_ERROR_PREFIX} {detail}", checked_at, fallback_solution_clue
        return None, "暂未完成自动评估，请稍后重试。", checked_at, fallback_solution_clue


def _normalize_str_list(values: Any) -> list[str]:
    if not isinstance(values, list):
        return []
    result = []
    seen = set()
    for item in values:
        text = str(item or "").strip()
        if not text:
            continue
        key = text.lower()
        if key in seen:
            continue
        seen.add(key)
        result.append(text)
    return result


def _normalize_int_list(values: Any) -> list[int]:
    if not isinstance(values, list):
        return []
    result = []
    seen = set()
    for item in values:
        try:
            value = int(item)
        except Exception:
            continue
        if value in seen:
            continue
        seen.add(value)
        result.append(value)
    return result


def _load_available_table_field_names(ws_id: int, table_names: list[str]) -> dict[str, list[str]]:
    normalized_tables = _normalize_str_list(table_names)
    if not normalized_tables:
        return {}

    fields_map: dict[str, list[str]] = {name: [] for name in normalized_tables}
    seen_map: dict[str, set[str]] = {name: set() for name in normalized_tables}
    table_lookup = {name.casefold(): name for name in normalized_tables}

    _, conn_row = get_latest_workspace_connection(ws_id)
    if not conn_row:
        return fields_map

    db_type = _normalize_db_type(conn_row.get("db_type"))
    try:
        url = _build_external_db_url(conn_row)
    except Exception:
        return fields_map

    engine = create_engine(url, pool_pre_ping=True)
    try:
        with engine.connect() as conn:
            if db_type == "mysql":
                rows = conn.execute(
                    text(
                        """
                        SELECT table_name, column_name
                        FROM information_schema.columns
                        WHERE table_schema = DATABASE()
                        ORDER BY table_name, ordinal_position
                        """
                    )
                ).fetchall()
                for row in rows:
                    table_name = _to_text(row[0]).casefold()
                    column_name = _to_text(row[1])
                    if not table_name or not column_name:
                        continue
                    actual_name = table_lookup.get(table_name)
                    if not actual_name:
                        continue
                    column_key = column_name.casefold()
                    if column_key in seen_map[actual_name]:
                        continue
                    seen_map[actual_name].add(column_key)
                    fields_map[actual_name].append(column_name)
            elif db_type == "postgresql":
                rows = conn.execute(
                    text(
                        """
                        SELECT table_name, column_name
                        FROM information_schema.columns
                        WHERE table_schema = 'public'
                        ORDER BY table_name, ordinal_position
                        """
                    )
                ).fetchall()
                for row in rows:
                    table_name = _to_text(row[0]).casefold()
                    column_name = _to_text(row[1])
                    if not table_name or not column_name:
                        continue
                    actual_name = table_lookup.get(table_name)
                    if not actual_name:
                        continue
                    column_key = column_name.casefold()
                    if column_key in seen_map[actual_name]:
                        continue
                    seen_map[actual_name].add(column_key)
                    fields_map[actual_name].append(column_name)
            elif db_type == "sqlite":
                for table_name in normalized_tables:
                    try:
                        quoted_table = _quote_sql_identifier(table_name, db_type)
                    except Exception:
                        continue
                    rows = conn.execute(text(f"PRAGMA table_info({quoted_table})")).fetchall()
                    for row in rows:
                        column_name = _to_text(row[1]) if len(row) > 1 else ""
                        if not column_name:
                            continue
                        column_key = column_name.casefold()
                        if column_key in seen_map[table_name]:
                            continue
                        seen_map[table_name].add(column_key)
                        fields_map[table_name].append(column_name)
    except Exception:
        pass
    finally:
        engine.dispose()

    # Fallback to lightweight preview for tables still missing field info.
    for table_name in normalized_tables:
        if fields_map.get(table_name):
            continue
        field_items = _extract_fields_for_table(ws_id, table_name)
        for item in field_items:
            field_name = _to_text(item.get("field_name"))
            if not field_name:
                continue
            key = field_name.casefold()
            if key in seen_map[table_name]:
                continue
            seen_map[table_name].add(key)
            fields_map[table_name].append(field_name)
    return fields_map


def _build_table_field_block(
    table_names: list[str],
    table_fields_map: dict[str, list[str]] | None = None,
    *,
    max_tables: int = 120,
    max_fields_per_table: int = 24,
) -> str:
    normalized_tables = _normalize_str_list(table_names)
    if not normalized_tables:
        return "无"

    lookup = {}
    if isinstance(table_fields_map, dict):
        for name, fields in table_fields_map.items():
            key = _to_text(name).casefold()
            if key:
                lookup[key] = _normalize_str_list(fields if isinstance(fields, list) else [])

    lines: list[str] = []
    for table_name in normalized_tables[:max_tables]:
        fields = lookup.get(table_name.casefold(), [])
        if fields:
            shown_fields = fields[:max_fields_per_table]
            extra = len(fields) - len(shown_fields)
            suffix = f" ...(+{extra})" if extra > 0 else ""
            lines.append(f"- {table_name} | 字段: {', '.join(shown_fields)}{suffix}")
        else:
            lines.append(f"- {table_name} | 字段: （暂无字段信息）")

    omitted = len(normalized_tables) - min(len(normalized_tables), max_tables)
    if omitted > 0:
        lines.append(f"- ...其余 {omitted} 张表已省略")

    return "\n".join(lines)


def _build_planning_user_prompt(
    *,
    competency_questions: list[Any],
    message: str,
    current_tables: list[str],
    current_file_ids: list[int],
    available_tables: list[str],
    files: list[dict[str, Any]],
    table_fields_map: dict[str, list[str]] | None = None,
    output_instruction: str = "选表时请同时依据表名与字段名进行语义匹配。请输出 JSON。",
) -> str:
    file_catalog_lines = [f"- {item['name']} (id={item['id']})" for item in files]
    current_table_block = _build_table_field_block(current_tables, table_fields_map)
    available_table_block = _build_table_field_block(available_tables, table_fields_map)
    return (
        f"当前胜任力问题集合：\n{_format_competency_context_block(competency_questions)}\n\n"
        f"用户本轮输入：\n{message}\n\n"
        f"当前已选数据表（含字段）：\n{current_table_block}\n"
        f"当前已选.md文档ID：\n{', '.join(str(fid) for fid in current_file_ids) if current_file_ids else '无'}\n\n"
        f"可选数据表（含字段）：\n{available_table_block}\n\n"
        f"可选.md文档：\n{chr(10).join(file_catalog_lines) if file_catalog_lines else '无'}\n\n"
        f"{output_instruction}"
    )


def _call_planning_llm(
    *,
    user_id: int | None = None,
    message: str,
    competency_questions: list[dict],
    current_tables: list[str],
    current_file_ids: list[int],
    available_tables: list[str],
    files: list[dict],
    table_fields_map: dict[str, list[str]] | None = None,
) -> tuple[str, list[str], list[int], list[str]]:
    llm_config = _require_current_llm_config(user_id)

    user_prompt = _build_planning_user_prompt(
        competency_questions=competency_questions,
        message=message,
        current_tables=current_tables,
        current_file_ids=current_file_ids,
        available_tables=available_tables,
        files=files,
        table_fields_map=table_fields_map,
    )

    body = {
        "model": llm_config["model_name"],
        "messages": [
            {"role": "system", "content": PLANNING_OPTIMIZE_SYSTEM_PROMPT.strip()},
            {"role": "user", "content": user_prompt},
        ],
        "temperature": 0.3,
        "max_tokens": 1400,
        "stream": False,
    }
    url = f"{llm_config['base_url'].rstrip('/')}/chat/completions"
    headers = {
        "Authorization": f"Bearer {llm_config['api_key']}",
        "Content-Type": "application/json",
    }

    with httpx.Client(timeout=90.0) as client:
        resp = client.post(url, headers=headers, json=body)
    if resp.status_code >= 400:
        raise RuntimeError(f"LLM request failed: {resp.status_code}")

    data = resp.json()
    content = (
        data.get("choices", [{}])[0]
        .get("message", {})
        .get("content", "")
    )
    parsed = _parse_llm_json(content)
    if not parsed:
        raise RuntimeError("LLM response is not valid JSON")

    assistant_reply = str(
        parsed.get("assistant_reply")
        or parsed.get("assistant_message")
        or ""
    ).strip()
    if not assistant_reply:
        raise RuntimeError("LLM assistant_reply is empty")

    selected_tables = _normalize_str_list(parsed.get("selected_tables"))
    selected_file_ids = _normalize_int_list(parsed.get("selected_file_ids"))
    concept_nodes = _normalize_str_list(parsed.get("concept_nodes"))
    return assistant_reply, selected_tables, selected_file_ids, concept_nodes


def _extract_planning_sections(reply_text: str) -> dict[str, str]:
    text = str(reply_text or "").strip()
    if not text:
        return {}
    matches = list(re.finditer(r"【([^】]+)】", text))
    if not matches:
        return {}
    sections: dict[str, str] = {}
    for idx, m in enumerate(matches):
        title = str(m.group(1) or "").strip()
        start = m.end()
        end = matches[idx + 1].start() if idx + 1 < len(matches) else len(text)
        body = text[start:end].strip()
        sections[title] = body
    return sections


def _normalize_item_token(token: str) -> str:
    value = str(token or "").strip()
    value = re.sub(r"^[\-\*\d\.\)\]、\s]+", "", value)
    value = value.strip("，,。；;：:、 \t\r\n")
    return value.strip()


def _split_candidate_items(raw_text: str) -> list[str]:
    value = str(raw_text or "").strip()
    if not value:
        return []
    chunks: list[str] = []
    for line in value.splitlines():
        line = line.strip()
        if not line:
            continue
        parts = re.split(r"[、，,；;/\|]+", line)
        for part in parts:
            token = _normalize_item_token(part)
            if token:
                chunks.append(token)
    deduped: list[str] = []
    seen = set()
    for token in chunks:
        key = token.casefold()
        if key in seen:
            continue
        seen.add(key)
        deduped.append(token)
    return deduped


def _is_explicit_empty_text(raw_text: str) -> bool:
    text = str(raw_text or "").strip().lower()
    if not text:
        return False
    return any(k in text for k in ["暂无", "无", "none", "没有", "未选择"])


def _parse_tables_from_reply(raw_text: str, available_tables: list[str]) -> tuple[list[str], bool]:
    if not available_tables:
        return [], _is_explicit_empty_text(raw_text)

    lookup = {str(name).casefold(): str(name) for name in available_tables}
    tokens = _split_candidate_items(raw_text)
    selected: list[str] = []
    seen = set()

    for token in tokens:
        direct = lookup.get(token.casefold())
        candidate = direct
        if not candidate:
            m = re.search(r"\(([^()]+)\)", token)
            if m:
                candidate = lookup.get(str(m.group(1)).strip().casefold())
        if not candidate:
            for table in available_tables:
                table_text = str(table)
                if table_text and table_text.casefold() in token.casefold():
                    candidate = table_text
                    break
        if not candidate:
            continue
        key = candidate.casefold()
        if key in seen:
            continue
        seen.add(key)
        selected.append(candidate)

    explicit_empty = _is_explicit_empty_text(raw_text) and len(selected) == 0
    return selected, explicit_empty


def _parse_file_ids_from_reply(raw_text: str, files: list[dict[str, Any]]) -> tuple[list[int], bool]:
    if not files:
        return [], _is_explicit_empty_text(raw_text)

    id_set = {int(item["id"]) for item in files}
    by_name: dict[str, int] = {}
    by_stem: dict[str, int] = {}
    for item in files:
        fid = int(item["id"])
        name = str(item.get("name") or "").strip()
        if not name:
            continue
        by_name[name.casefold()] = fid
        stem = name.rsplit(".", 1)[0].strip()
        if stem and stem.casefold() not in by_stem:
            by_stem[stem.casefold()] = fid

    tokens = _split_candidate_items(raw_text)
    selected: list[int] = []
    seen = set()

    for token in tokens:
        matched_id: int | None = None
        id_match = re.search(r"(?:id\s*=\s*|#)\s*(\d+)", token, flags=re.IGNORECASE)
        if id_match:
            fid = int(id_match.group(1))
            if fid in id_set:
                matched_id = fid
        if matched_id is None:
            key = token.casefold()
            matched_id = by_name.get(key)
            if matched_id is None and not key.endswith(".md"):
                matched_id = by_name.get(f"{key}.md")
            if matched_id is None:
                matched_id = by_stem.get(key)
        if matched_id is None:
            continue
        if matched_id in seen:
            continue
        seen.add(matched_id)
        selected.append(matched_id)

    explicit_empty = _is_explicit_empty_text(raw_text) and len(selected) == 0
    return selected, explicit_empty


def _build_additional_data_source_suggestions(
    *,
    raw_suggest_block: str,
    selected_tables: list[str],
    selected_files: list[dict[str, Any]],
    available_tables: list[str],
    available_files: list[dict[str, Any]],
) -> str:
    selected_table_keys = {
        _to_text(name).casefold()
        for name in selected_tables
        if _to_text(name)
    }
    remaining_tables: list[str] = []
    seen_table = set()
    for table_name in available_tables:
        table_text = _to_text(table_name)
        if not table_text:
            continue
        key = table_text.casefold()
        if key in selected_table_keys or key in seen_table:
            continue
        seen_table.add(key)
        remaining_tables.append(table_text)

    selected_file_ids = {
        _safe_int(item.get("id"), 0)
        for item in selected_files
        if isinstance(item, dict) and _safe_int(item.get("id"), 0) > 0
    }
    selected_file_keys = set()
    for item in selected_files:
        if not isinstance(item, dict):
            continue
        name = _to_text(item.get("name"))
        if not name:
            continue
        selected_file_keys.add(name.casefold())
        stem = name.rsplit(".", 1)[0].strip()
        if stem:
            selected_file_keys.add(stem.casefold())

    remaining_files: list[dict[str, Any]] = []
    seen_file = set()
    for item in available_files:
        if not isinstance(item, dict):
            continue
        fid = _safe_int(item.get("id"), 0)
        name = _to_text(item.get("name"))
        if not name:
            continue
        name_key = name.casefold()
        stem_key = name.rsplit(".", 1)[0].strip().casefold()
        if (fid > 0 and fid in selected_file_ids) or name_key in selected_file_keys or (stem_key and stem_key in selected_file_keys):
            continue
        dedupe_key = f"{fid}::{name_key}"
        if dedupe_key in seen_file:
            continue
        seen_file.add(dedupe_key)
        remaining_files.append({"id": fid, "name": name})

    suggest_tokens = _split_candidate_items(raw_suggest_block)
    suggested_tables: list[str] = []
    suggested_table_keys = set()
    suggested_files: list[str] = []
    suggested_file_keys = set()

    for token in suggest_tokens:
        token_text = _to_text(token)
        if not token_text:
            continue
        token_case = token_text.casefold()
        token_stem_case = token_case.rsplit(".", 1)[0]

        matched_table = ""
        for table_name in remaining_tables:
            table_case = table_name.casefold()
            if table_case == token_case or table_case in token_case or token_case in table_case:
                matched_table = table_name
                break
        if matched_table:
            table_key = matched_table.casefold()
            if table_key not in suggested_table_keys:
                suggested_table_keys.add(table_key)
                suggested_tables.append(matched_table)
            continue

        matched_file = ""
        matched_file_id = 0
        id_match = re.search(r"(?:id\s*=\s*|#)\s*(\d+)", token_text, flags=re.IGNORECASE)
        if id_match:
            candidate_id = _safe_int(id_match.group(1), 0)
            for file_item in remaining_files:
                if _safe_int(file_item.get("id"), 0) == candidate_id:
                    matched_file = _to_text(file_item.get("name"))
                    matched_file_id = candidate_id
                    break
        if not matched_file:
            for file_item in remaining_files:
                name = _to_text(file_item.get("name"))
                if not name:
                    continue
                name_case = name.casefold()
                stem_case = name_case.rsplit(".", 1)[0]
                if (
                    name_case == token_case
                    or stem_case == token_case
                    or token_case in name_case
                    or token_stem_case in name_case
                ):
                    matched_file = name
                    matched_file_id = _safe_int(file_item.get("id"), 0)
                    break
        if matched_file:
            file_key = f"{matched_file_id}::{matched_file.casefold()}"
            if file_key not in suggested_file_keys:
                suggested_file_keys.add(file_key)
                suggested_files.append(matched_file)

    if not suggested_tables:
        suggested_tables = remaining_tables[:2]
    if not suggested_files:
        suggested_files = [_to_text(item.get("name")) for item in remaining_files[:2] if _to_text(item.get("name"))]

    lines: list[str] = []
    line_no = 1
    if suggested_tables:
        lines.append(f"{line_no}. 可补充结构化数据表：{'、'.join(suggested_tables)}（均为当前未选）")
        line_no += 1
    if suggested_files:
        lines.append(f"{line_no}. 可补充非结构化文档：{'、'.join(suggested_files)}（均为当前未选）")
    if not lines:
        lines.append("1. 暂无额外可推荐数据源。")
    return "\n".join(lines)


def _format_planning_reply(
    *,
    raw_reply: str,
    questions: list[str],
    selected_tables: list[str],
    selected_files: list[dict[str, Any]],
    available_tables: list[str] | None = None,
    available_files: list[dict[str, Any]] | None = None,
) -> str:
    planning_confirmation_line = "已为您勾选了建议的结构化数据和非结构化数据。"

    def _format_numbered_lines(values: list[str]) -> str:
        cleaned = [str(item or "").strip() for item in values]
        cleaned = [item for item in cleaned if item]
        if not cleaned:
            return "暂无"
        return "\n".join([f"{idx + 1}. {item}" for idx, item in enumerate(cleaned)])

    def _format_plain_lines(values: list[str]) -> str:
        cleaned = [str(item or "").strip() for item in values]
        cleaned = [item for item in cleaned if item]
        if not cleaned:
            return "暂无"
        return "\n".join(cleaned)

    def _strip_tail_confirmation_line(text: str) -> str:
        value = str(text or "").strip()
        if not value:
            return ""
        return re.sub(
            r"(?:\r?\n)?\s*已为您勾选了建议的结构化数据和非结构化数据。?\s*$",
            "",
            value,
        ).strip()

    def _replace_md_doc_ids_with_names(text: str, file_catalog: list[dict[str, Any]]) -> str:
        value = str(text or "").strip()
        if not value:
            return ""
        id_to_name: dict[str, str] = {}
        for item in file_catalog:
            if not isinstance(item, dict):
                continue
            fid = _safe_int(item.get("id"), 0)
            name = _to_text(item.get("name"))
            if fid > 0 and name:
                id_to_name[str(fid)] = name
        if not id_to_name:
            return value

        token_pattern = re.compile(r"(?i)(?<![\w\.])(?:id\s*=\s*|#\s*)?(\d+)(?=\s*(?:[、，,；;]|$|[（(]))")

        normalized_lines: list[str] = []
        for line in value.splitlines():
            current = str(line or "")
            line_lower = current.lower()
            if "文档" in current and ("md" in line_lower or "可选" in current):
                current = token_pattern.sub(lambda m: id_to_name.get(m.group(1), m.group(0)), current)
                for name in set(id_to_name.values()):
                    escaped = re.escape(name)
                    duplicate_pattern = re.compile(rf"{escaped}\s*([（(])\s*{escaped}\s*[，,]?")
                    current = duplicate_pattern.sub(lambda m: f"{name}{m.group(1)}", current)
            normalized_lines.append(current)
        return "\n".join(normalized_lines).strip()

    sections = _extract_planning_sections(raw_reply)
    question_block = _format_numbered_lines(questions)
    analysis_block = sections.get("选择理由", "").strip()
    if not analysis_block:
        analysis_block = sections.get("胜任力问题集合内容解析", "").strip()
    table_block = sections.get("相关联的结构化数据", "").strip()
    file_block = sections.get("相关联的非结构化数据", "").strip()
    suggest_block = sections.get("继续优化建议", "").strip()
    available_files_safe = available_files if isinstance(available_files, list) else []

    if not analysis_block:
        if questions:
            analysis_block = "当前问题集合聚焦于业务场景下的可量化评估，需要结构化指标与非结构化规则共同支撑。"
        else:
            analysis_block = "当前未设置胜任力问题，建议先补充问题定义后再进行数据选择优化。"
    if not table_block:
        table_block = "、".join(selected_tables) if selected_tables else "暂无"
    selected_file_names = [str(item.get("name") or "").strip() for item in selected_files]
    selected_file_names = [name for name in selected_file_names if name]
    if selected_file_names:
        file_block = _format_plain_lines(selected_file_names)
    elif file_block:
        normalized_file_block = _replace_md_doc_ids_with_names(file_block, available_files_safe)
        file_block = _format_plain_lines(_split_candidate_items(normalized_file_block))
    else:
        file_block = "暂无"
    suggest_block = _strip_tail_confirmation_line(suggest_block)
    suggest_block = _replace_md_doc_ids_with_names(suggest_block, available_files_safe)
    if not suggest_block:
        suggest_block = "暂无额外可推荐数据源。"

    return (
        "【当前胜任力问题集合】\n"
        f"{question_block}\n\n"
        "【相关联的结构化数据】\n"
        f"{table_block}\n\n"
        "【相关联的非结构化数据】\n"
        f"{file_block}\n\n"
        "【选择理由】\n"
        f"{analysis_block}\n\n"
        "【继续优化建议】\n"
        f"{suggest_block}\n\n"
        f"{planning_confirmation_line}"
    ).strip()


def _question_row_to_dict(row) -> dict:
    raw_compliant = row.get("is_compliant")
    is_compliant = None if raw_compliant is None else bool(int(raw_compliant))
    return {
        "id": row["id"],
        "question": row["question"],
        "solution_clue": _normalize_solution_clue(row.get("solution_clue")),
        "is_compliant": is_compliant,
        "compliance_reason": str(row.get("compliance_reason") or ""),
        "compliance_checked_at": str(row.get("compliance_checked_at") or ""),
        "created_at": row["created_at"],
        "updated_at": row["updated_at"],
    }


def _get_questions(ws_id: int) -> list[dict]:
    rows = fetch_all(
        """
        SELECT id, question, solution_clue, is_compliant, compliance_reason, compliance_checked_at, created_at, updated_at
        FROM competency_questions
        WHERE workspace_id = ?
        ORDER BY id DESC
        """,
        (ws_id,),
    )
    return [_question_row_to_dict(row) for row in rows]


def _normalize_competency_context_items(
    competency_questions: list[Any] | None,
    *,
    limit: int | None = None,
) -> list[dict[str, str]]:
    items: list[dict[str, str]] = []
    if not isinstance(competency_questions, list):
        return items
    for raw_item in competency_questions:
        question = ""
        solution_clue = ""
        if isinstance(raw_item, dict):
            question = _to_text(raw_item.get("question"))
            solution_clue = _normalize_solution_clue(raw_item.get("solution_clue"))
        else:
            question = _to_text(raw_item)
        if not question:
            continue
        items.append(
            {
                "question": question,
                "solution_clue": solution_clue,
            }
        )
        if limit and len(items) >= limit:
            break
    return items


def _format_competency_context_block(competency_questions: list[Any] | None, *, limit: int | None = None) -> str:
    items = _normalize_competency_context_items(competency_questions, limit=limit)
    if not items:
        return "暂无"
    lines: list[str] = []
    for idx, item in enumerate(items, start=1):
        question = _to_text(item.get("question"))
        solution_clue = _normalize_solution_clue(item.get("solution_clue"))
        if solution_clue:
            lines.append(f"{idx}. 问题：{question}")
            lines.append(f"   解决线索：{solution_clue}")
        else:
            lines.append(f"{idx}. 问题：{question}")
            lines.append("   解决线索：无")
    return "\n".join(lines)


def _get_files_for_workspace(ws_id: int) -> list[dict]:
    rows = fetch_all(
        "SELECT id, name, path, content FROM files WHERE workspace_id = ? ORDER BY id DESC",
        (ws_id,),
    )
    files = []
    for row in rows:
        content = str(row.get("content") or "")
        path = row["path"]
        if not content and path and os.path.exists(path):
            try:
                with open(path, "r", encoding="utf-8", errors="replace") as f:
                    content = f.read()
            except OSError:
                content = ""
        raw_name = _to_text(row.get("name"))
        safe_name = _sanitize_technical_name(raw_name) or raw_name
        files.append({"id": row["id"], "name": safe_name, "content": content})
    return files


def _get_file_refs_for_workspace(ws_id: int) -> list[dict]:
    rows = fetch_all(
        "SELECT id, name FROM files WHERE workspace_id = ? ORDER BY id DESC",
        (ws_id,),
    )
    refs = []
    for row in rows:
        raw_name = _to_text(row.get("name"))
        safe_name = _sanitize_technical_name(raw_name) or raw_name
        refs.append({"id": row["id"], "name": safe_name})
    return refs


def _normalize_question(message: str, refs: list[str]) -> str:
    text = (message or "").strip()
    if not text:
        return ""

    if text.endswith("？") or text.endswith("?"):
        return text

    if len(text) >= 10 and any(keyword in text for keyword in ["能力", "指标", "评估", "胜任", "场景"]):
        return f"{text}？"

    ref_part = "；".join(refs[:2])
    if ref_part:
        return f"在业务场景中，参考“{ref_part}”，如何定义可量化的胜任力评估问题？"

    return f"在目标业务场景下，如何定义“{text}”相关的可量化胜任力评估问题？"


def _normalize_question_key(value: str) -> str:
    text = str(value or "").replace("\u3000", " ").strip()
    text = re.sub(r"\s+", " ", text)
    return text.casefold()


def _extract_optimized_question_from_reply(reply_text: str) -> str:
    text = str(reply_text or "").strip()
    if not text:
        return ""

    patterns = [
        r"【优化后胜任力问题】\s*[:：]?\s*(.+?)(?:\n\s*【|$)",
        r"优化后(?:的)?胜任力问题\s*[:：]\s*(.+?)(?:\n|$)",
    ]
    for pattern in patterns:
        match = re.search(pattern, text, flags=re.DOTALL)
        if match:
            candidate = match.group(1).strip()
            candidate = re.sub(r"^[\-\*\d\.\)\]、\s]+", "", candidate).strip()
            first_line = candidate.splitlines()[0].strip() if candidate else ""
            if first_line:
                return first_line

    for line in text.splitlines():
        candidate = line.strip()
        if not candidate:
            continue
        if "优化后胜任力问题" in candidate:
            continue
        if candidate.endswith("？") or candidate.endswith("?"):
            return candidate
    return ""


def _extract_optimized_solution_clue_from_reply(reply_text: str) -> str:
    text = str(reply_text or "").strip()
    if not text:
        return ""
    patterns = [
        r"【优化后解决线索】\s*[:：]?\s*(.+?)(?:\n\s*【|$)",
        r"优化后(?:的)?解决线索\s*[:：]\s*(.+?)(?:\n|$)",
    ]
    for pattern in patterns:
        match = re.search(pattern, text, flags=re.DOTALL)
        if match:
            candidate = _normalize_solution_clue(match.group(1))
            if candidate:
                return candidate
    return ""


def _extract_competency_draft_from_reply(reply_text: str) -> tuple[str, str, str]:
    text = str(reply_text or "").strip()
    if not text:
        return "", "", ""

    question_match = re.search(r"【优化后胜任力问题】", text)
    clue_match = re.search(r"【优化后解决线索】", text)
    if clue_match and (not question_match or clue_match.start() < question_match.start()):
        clue = _extract_optimized_solution_clue_from_reply(text)
        return ("solution_clue", "", clue)

    question = _extract_optimized_question_from_reply(text)
    if question:
        return ("question", question, "")

    clue = _extract_optimized_solution_clue_from_reply(text)
    if clue:
        return ("solution_clue", "", clue)

    return "", "", ""


def _find_duplicate_question(ws_id: int, question: str, exclude_id: int | None = None) -> dict[str, Any] | None:
    target_key = _normalize_question_key(question)
    if not target_key:
        return None
    rows = fetch_all(
        "SELECT id, question FROM competency_questions WHERE workspace_id = ?",
        (ws_id,),
    )
    exclude = int(exclude_id) if exclude_id else None
    for row in rows:
        row_id = int(row["id"])
        if exclude is not None and row_id == exclude:
            continue
        current_key = _normalize_question_key(str(row.get("question") or ""))
        if current_key and current_key == target_key:
            return {
                "id": row_id,
                "question": str(row.get("question") or ""),
            }
    return None


def _derive_concept_nodes(selected_tables: list[str], selected_files: list[dict]) -> list[str]:
    nodes = []
    for table in selected_tables:
        nodes.append(table)

    for item in selected_files:
        name = str(item.get("name") or "")
        stem = name
        if "." in stem:
            stem = stem.rsplit(".", 1)[0]
        stem = stem.replace("_", " ").strip()
        if stem:
            nodes.append(stem)

    deduped = []
    seen = set()
    for node in nodes:
        key = node.lower().strip()
        if not key or key in seen:
            continue
        seen.add(key)
        deduped.append(node)
    return deduped


def _to_text(value: Any) -> str:
    if value is None:
        return ""
    text = str(value).strip()
    return text


def _normalize_db_type(value: Any) -> str:
    db_type = _to_text(value).lower()
    if db_type == "postgres":
        return "postgresql"
    return db_type


def _safe_sample_value(value: Any) -> str:
    text = _to_text(value)
    if len(text) <= 80:
        return text
    return f"{text[:77]}..."


def _normalize_nodes(nodes: list[str]) -> list[str]:
    result = []
    seen = set()
    for node in nodes:
        text = _to_text(node)
        key = text.lower()
        if not text or key in seen:
            continue
        seen.add(key)
        result.append(text)
    return result


def _extract_fields_for_table(
    ws_id: int,
    table_name: str,
    *,
    connection_id: int | None = None,
) -> list[dict[str, Any]]:
    try:
        preview = preview_workspace_table(
            table_name,
            workspace_id=ws_id,
            limit=1,
            connection_id=connection_id,
        )
        columns = [str(item) for item in (preview.get("columns") or [])]
        first_row = []
        data_rows = preview.get("data") or []
        if data_rows and isinstance(data_rows[0], list):
            first_row = data_rows[0]
        fields: list[dict[str, Any]] = []
        for idx, column_name in enumerate(columns):
            sample_value = first_row[idx] if idx < len(first_row) else None
            fields.append(
                {
                    "field_name": column_name,
                    "sample_value": _safe_sample_value(sample_value),
                }
            )
        return fields
    except Exception:
        return []


def _normalize_lookup_key(value: Any) -> str:
    text = str(value or "").strip().lower()
    text = text.replace("（", "(").replace("）", ")")
    text = re.sub(r"[^a-z0-9一-龥]+", "", text)
    return text


def _normalize_table_connection_ids(table_connection_ids: Any) -> dict[str, int]:
    if not isinstance(table_connection_ids, dict):
        return {}
    normalized: dict[str, int] = {}
    for table_name, raw_connection_id in table_connection_ids.items():
        table_key = _normalize_lookup_key(table_name)
        connection_id = _safe_int(raw_connection_id, 0)
        if not table_key or connection_id <= 0:
            continue
        normalized[table_key] = connection_id
    return normalized


def _resolve_connection_id_for_table(
    table_name: str,
    *,
    default_connection_id: int | None = None,
    normalized_table_connection_ids: dict[str, int] | None = None,
) -> int | None:
    table_key = _normalize_lookup_key(table_name)
    if table_key and isinstance(normalized_table_connection_ids, dict):
        resolved_connection_id = _safe_int(normalized_table_connection_ids.get(table_key), 0)
        if resolved_connection_id > 0:
            return resolved_connection_id
    fallback_connection_id = _safe_int(default_connection_id, 0)
    return fallback_connection_id if fallback_connection_id > 0 else None


def _resolve_relation_connection_id(
    selected_tables: list[str],
    *,
    default_connection_id: int | None = None,
    normalized_table_connection_ids: dict[str, int] | None = None,
) -> int | None:
    if not selected_tables:
        fallback_connection_id = _safe_int(default_connection_id, 0)
        return fallback_connection_id if fallback_connection_id > 0 else None

    resolved_connection_ids: set[int] = set()
    for table_name in selected_tables:
        resolved_connection_id = _resolve_connection_id_for_table(
            table_name,
            default_connection_id=default_connection_id,
            normalized_table_connection_ids=normalized_table_connection_ids,
        )
        if resolved_connection_id and resolved_connection_id > 0:
            resolved_connection_ids.add(resolved_connection_id)

    if len(resolved_connection_ids) == 1:
        return next(iter(resolved_connection_ids))
    if len(resolved_connection_ids) > 1:
        return None

    fallback_connection_id = _safe_int(default_connection_id, 0)
    return fallback_connection_id if fallback_connection_id > 0 else None


def _table_alias_keys(table_name: str) -> set[str]:
    raw = str(table_name or "").strip()
    if not raw:
        return set()
    lower = raw.lower().replace('"', "").replace("`", "").replace("[", "").replace("]", "")
    if "." in lower:
        lower = lower.split(".")[-1]
    parts = [part for part in re.split(r"[._\-\s]+", lower) if part]
    aliases = {lower, "".join(parts), parts[-1] if parts else lower}
    if lower.endswith("s") and len(lower) > 3:
        aliases.add(lower[:-1])
    for part in parts:
        aliases.add(part)
        if part.endswith("s") and len(part) > 3:
            aliases.add(part[:-1])
    return {_normalize_lookup_key(item) for item in aliases if item}


def _structured_relation_naming_key(
    source_table: Any,
    target_table: Any,
    source_field: Any,
    target_field: Any = "",
) -> str:
    source_key = _normalize_lookup_key(source_table)
    target_key = _normalize_lookup_key(target_table)
    source_field_key = _normalize_lookup_key(source_field)
    target_field_key = _normalize_lookup_key(target_field) or "id"
    if not source_key or not target_key or not source_field_key:
        return ""
    return "|".join([source_key, target_key, source_field_key, target_field_key])


def _structured_relation_type_by_field(
    source_entity_name: Any,
    target_entity_name: Any,
    field_name: Any,
) -> str:
    del source_entity_name, target_entity_name
    field_text = _sanitize_technical_name(field_name) or _to_text(field_name)
    token = re.sub(r"[^a-z0-9_]+", "_", field_text.lower()).strip("_")
    if token.endswith("_id") and len(token) > 3:
        token = token[:-3].strip("_")
    elif token.endswith("id") and len(token) > 2:
        token = token[:-2].strip("_")
    if not token:
        return "related_to"
    return _normalize_relation_type(f"related_by_{token}")


def _structured_relation_name_by_field(
    source_entity_name: Any,
    target_entity_name: Any,
    field_name: Any,
) -> str:
    del source_entity_name, target_entity_name, field_name
    return "关联"


STRUCTURED_RELATION_COMMON_FIELDS = {
    "id",
    "pk",
    "key",
    "name",
    "code",
    "status",
    "type",
    "remark",
    "comment",
    "description",
    "created_at",
    "updated_at",
    "deleted_at",
    "create_time",
    "update_time",
    "create_by",
    "created_by",
    "update_by",
    "updated_by",
    "source_docs",
    "confidence",
    "table_name",
}


def _is_identifier_like_field(field_name: Any) -> bool:
    field_text = (_sanitize_technical_name(field_name) or _to_text(field_name)).strip().lower()
    if not field_text:
        return False
    if field_text in {"id", "pk", "key"}:
        return True
    return any(
        field_text.endswith(suffix)
        for suffix in ("_id", "id", "_code", "code", "_no", "no", "_num", "num", "_number", "number", "_key", "key")
    )


def _resolve_modeling_connection_row(
    ws_id: int,
    preferred_connection_id: int | None = None,
) -> dict[str, Any] | None:
    preferred_id = _safe_int(preferred_connection_id, 0)
    if preferred_id > 0:
        try:
            return _get_workspace_connection(ws_id, preferred_id)
        except Exception:
            pass
    history_sql_config = _load_history_sql_config(ws_id)
    history_preferred_connection_id = _safe_int((history_sql_config or {}).get("connection_id"), 0)
    if history_preferred_connection_id > 0:
        try:
            return _get_workspace_connection(ws_id, history_preferred_connection_id)
        except Exception:
            pass
    try:
        _, latest_conn = get_latest_workspace_connection(ws_id)
    except Exception:
        latest_conn = None
    return latest_conn if isinstance(latest_conn, dict) else None


def _collect_schema_foreign_keys(
    ws_id: int,
    table_names: list[str],
    *,
    connection_id: int | None = None,
) -> list[dict[str, Any]]:
    requested_tables = [_to_text(name) for name in table_names if _to_text(name)]
    if not requested_tables:
        return []

    # 如果指定了connection_id，使用单一连接（原有逻辑）
    if connection_id and int(connection_id) > 0:
        conn_row = _resolve_modeling_connection_row(ws_id, preferred_connection_id=connection_id)
        if not conn_row:
            return []
        return _collect_fk_from_single_connection(conn_row, requested_tables)

    # 如果没有指定connection_id，尝试所有可用的连接
    try:
        from app.structured_source import list_workspace_connections
        _, conn_rows = list_workspace_connections(ws_id, connection_id=None)
    except Exception:
        conn_rows = []

    if not conn_rows:
        # 回退到原有逻辑
        conn_row = _resolve_modeling_connection_row(ws_id, preferred_connection_id=None)
        if not conn_row:
            return []
        return _collect_fk_from_single_connection(conn_row, requested_tables)

    # 尝试从所有连接收集外键
    result: list[dict[str, Any]] = []
    seen: set[tuple[str, str, str, str]] = set()
    tables_found: set[str] = set()

    for conn_row in conn_rows:
        if not isinstance(conn_row, dict):
            continue
        try:
            fk_items = _collect_fk_from_single_connection(conn_row, requested_tables)
            for fk_item in fk_items:
                if not isinstance(fk_item, dict):
                    continue
                source_table = _to_text(fk_item.get("source_table"))
                target_table = _to_text(fk_item.get("target_table"))
                evidence_field = _to_text(fk_item.get("evidence_field"))
                target_field = _to_text(fk_item.get("target_field")) or "id"
                if not source_table or not target_table or not evidence_field:
                    continue
                rel_key = (
                    source_table.casefold(),
                    target_table.casefold(),
                    evidence_field.casefold(),
                    target_field.casefold(),
                )
                if rel_key in seen:
                    continue
                seen.add(rel_key)
                tables_found.add(source_table.casefold())
                tables_found.add(target_table.casefold())
                result.append(fk_item)
        except Exception:
            continue

    return result


def _collect_fk_from_single_connection(
    conn_row: dict[str, Any],
    requested_tables: list[str],
) -> list[dict[str, Any]]:
    """从单个数据库连接收集外键关系"""
    url = _build_external_db_url(conn_row)
    engine = create_engine(url, pool_pre_ping=True)
    result: list[dict[str, Any]] = []
    seen: set[tuple[str, str, str, str]] = set()
    try:
        db_inspector = inspect(engine)
        table_lookup = {
            _to_text(name).casefold(): _to_text(name)
            for name in (db_inspector.get_table_names() or [])
            if _to_text(name)
        }
        requested_actual_to_name: dict[str, str] = {}

        def _table_name_variants(raw_value: Any) -> list[str]:
            text_value = _to_text(raw_value).strip()
            if not text_value:
                return []
            variants: list[str] = []

            def _append(value: str) -> None:
                candidate = _to_text(value).strip()
                if candidate and candidate not in variants:
                    variants.append(candidate)

            _append(text_value)
            stripped = text_value.strip().strip('"').strip("`").strip("[]")
            _append(stripped)
            if "." in stripped:
                parts = [part.strip().strip('"').strip("`").strip("[]") for part in stripped.split(".") if part.strip()]
                if parts:
                    _append(parts[-1])
            return variants

        def _resolve_table_name(raw_value: Any) -> str:
            for candidate in _table_name_variants(raw_value):
                actual = _to_text(table_lookup.get(candidate.casefold()))
                if actual:
                    return actual
            return ""

        for requested_name in requested_tables:
            actual_name = _resolve_table_name(requested_name)
            if not actual_name:
                continue
            requested_actual_to_name.setdefault(actual_name.casefold(), _to_text(requested_name))

        requested_lookup = set(requested_actual_to_name.keys())

        for source_name_raw in requested_tables:
            source_table = _resolve_table_name(source_name_raw)
            if not source_table:
                continue
            source_output_name = _to_text(requested_actual_to_name.get(source_table.casefold())) or source_table
            try:
                fk_items = db_inspector.get_foreign_keys(source_table) or []
            except Exception:
                fk_items = []
            for fk in fk_items:
                if not isinstance(fk, dict):
                    continue
                target_name_raw = _to_text(fk.get("referred_table"))
                target_table = _resolve_table_name(target_name_raw) or _to_text(table_lookup.get(target_name_raw.casefold()) or target_name_raw)
                if not target_table:
                    continue
                if requested_lookup and target_table.casefold() not in requested_lookup:
                    continue
                target_output_name = _to_text(requested_actual_to_name.get(target_table.casefold())) or target_table
                source_columns = fk.get("constrained_columns") if isinstance(fk.get("constrained_columns"), list) else []
                target_columns = fk.get("referred_columns") if isinstance(fk.get("referred_columns"), list) else []
                if not source_columns:
                    continue
                for idx, source_col_raw in enumerate(source_columns):
                    source_col = _to_text(source_col_raw)
                    if not source_col:
                        continue
                    target_col = _to_text(target_columns[idx] if idx < len(target_columns) else "") or "id"
                    rel_key = (
                        source_table.casefold(),
                        target_table.casefold(),
                        source_col.casefold(),
                        target_col.casefold(),
                    )
                    if rel_key in seen:
                        continue
                    seen.add(rel_key)
                    result.append(
                        {
                            "source_table": source_output_name,
                            "target_table": target_output_name,
                            "predicate": _structured_relation_type_by_field(source_table, target_table, source_col),
                            "zh_name": _structured_relation_name_by_field(source_table, target_table, source_col),
                            "evidence_field": source_col,
                            "target_field": target_col,
                            "is_foreign_key": True,
                        }
                    )
    except Exception:
        return []
    finally:
        engine.dispose()
    return result


def _infer_table_relations(
    ws_id: int,
    table_sources: list[dict[str, Any]],
    *,
    connection_id: int | None = None,
) -> list[dict[str, Any]]:
    table_names = [str(item.get("table_name") or "").strip() for item in table_sources if str(item.get("table_name") or "").strip()]
    if not table_names:
        return []

    fk_relations = _collect_schema_foreign_keys(ws_id, table_names, connection_id=connection_id)
    relations: list[dict[str, Any]] = []
    seen: set[tuple[str, str, str, str]] = set()

    for fk_item in fk_relations:
        if not isinstance(fk_item, dict):
            continue
        source_table = _to_text(fk_item.get("source_table"))
        target_table = _to_text(fk_item.get("target_table"))
        evidence_field = _to_text(fk_item.get("evidence_field"))
        target_field = _to_text(fk_item.get("target_field")) or "id"
        if not source_table or not target_table or source_table == target_table or not evidence_field:
            continue
        relation_key = (
            source_table.casefold(),
            target_table.casefold(),
            evidence_field.casefold(),
            target_field.casefold(),
        )
        if relation_key in seen:
            continue
        seen.add(relation_key)
        relations.append(
            {
                "source_table": source_table,
                "target_table": target_table,
                "predicate": _to_text(fk_item.get("predicate")) or _structured_relation_type_by_field(source_table, target_table, evidence_field),
                "zh_name": _to_text(fk_item.get("zh_name")) or _structured_relation_name_by_field(source_table, target_table, evidence_field),
                "evidence_field": evidence_field,
                "target_field": target_field,
                "is_foreign_key": True,
            }
        )

    alias_to_table: dict[str, str] = {}
    table_columns: dict[str, set[str]] = {}
    table_pk: dict[str, str] = {}

    for item in table_sources:
        table_name = _to_text(item.get("table_name"))
        if not table_name:
            continue
        fields = item.get("related_fields") if isinstance(item.get("related_fields"), list) else []
        cols: list[str] = []
        for field in fields:
            if isinstance(field, dict):
                col = _to_text(field.get("field_name"))
            else:
                col = _to_text(field)
            if col:
                cols.append(col)
        lowered_cols = {_to_text(col).lower() for col in cols if _to_text(col)}
        table_columns[table_name] = lowered_cols

        detected_pk = ""
        if "id" in lowered_cols:
            detected_pk = "id"
        else:
            for alias in _table_alias_keys(table_name):
                token = _to_text(alias)
                if token and f"{token}_id" in lowered_cols:
                    detected_pk = f"{token}_id"
                    break
        table_pk[table_name] = detected_pk or "id"

        for alias in _table_alias_keys(table_name):
            alias_to_table.setdefault(alias, table_name)

    for table_item in table_sources:
        source_table = str(table_item.get("table_name") or "").strip()
        if not source_table:
            continue
        fields = table_item.get("related_fields") if isinstance(table_item.get("related_fields"), list) else []
        for field in fields:
            field_name = str((field or {}).get("field_name") or "").strip() if isinstance(field, dict) else _to_text(field)
            if not field_name:
                continue
            lowered = field_name.lower()
            if lowered in {"id", "pk", "key"}:
                continue
            if not lowered.endswith("id"):
                continue

            candidates = []
            if lowered.endswith("_id"):
                candidates.append(lowered[:-3])
            if lowered.endswith("id") and len(lowered) > 4:
                candidates.append(lowered[:-2])
            if "_" in lowered:
                candidates.extend([part for part in lowered.split("_") if part and part != "id"])
            candidates.append(lowered)

            target_table = ""
            for candidate in candidates:
                key = _normalize_lookup_key(candidate)
                if not key:
                    continue
                table_match = alias_to_table.get(key)
                if table_match and table_match != source_table:
                    target_table = table_match
                    break
            if not target_table:
                continue

            target_pk = _to_text(table_pk.get(target_table)) or "id"
            target_cols = table_columns.get(target_table, set())
            if target_cols and target_pk.lower() not in target_cols and lowered not in target_cols:
                continue
            target_field = lowered if lowered in target_cols else target_pk

            relation_key = (
                source_table.lower(),
                target_table.lower(),
                lowered,
                target_field.lower(),
            )
            if relation_key in seen:
                continue
            seen.add(relation_key)
            relations.append(
                {
                    "source_table": source_table,
                    "target_table": target_table,
                    "predicate": _structured_relation_type_by_field(source_table, target_table, field_name),
                    "zh_name": _structured_relation_name_by_field(source_table, target_table, field_name),
                    "evidence_field": field_name,
                    "target_field": target_field,
                    "is_foreign_key": False,
                }
            )

    for source_item in table_sources:
        source_table = _to_text(source_item.get("table_name"))
        source_cols = table_columns.get(source_table, set())
        if not source_table or not source_cols:
            continue
        for target_item in table_sources:
            target_table = _to_text(target_item.get("table_name"))
            target_cols = table_columns.get(target_table, set())
            if not target_table or source_table == target_table or not target_cols:
                continue
            shared_cols = sorted(source_cols & target_cols)
            if not shared_cols:
                continue
            for shared_col in shared_cols:
                if shared_col in STRUCTURED_RELATION_COMMON_FIELDS:
                    continue
                if not _is_identifier_like_field(shared_col):
                    continue
                relation_key = (
                    source_table.lower(),
                    target_table.lower(),
                    shared_col,
                    shared_col,
                )
                if relation_key in seen:
                    continue
                seen.add(relation_key)
                relations.append(
                    {
                        "source_table": source_table,
                        "target_table": target_table,
                        "predicate": _structured_relation_type_by_field(source_table, target_table, shared_col),
                        "zh_name": _structured_relation_name_by_field(source_table, target_table, shared_col),
                        "evidence_field": shared_col,
                        "target_field": shared_col,
                        "is_foreign_key": False,
                    }
                )
    return relations


def _normalize_candidate_entity(value: Any) -> str:
    text = str(value or "").strip()
    text = re.sub(r"^[\-\*\d\.\)\]、\s]+", "", text).strip()
    text = text.strip("，,。；;：:!?！？")
    text = re.sub(r"\s+", "", text)
    if len(text) < 2:
        return ""
    return text


def _extract_doc_entities_and_relations(content: str) -> tuple[list[str], list[dict[str, str]]]:
    text = str(content or "")
    if not text.strip():
        return [], []

    entity_score: dict[str, int] = {}
    entity_seen = set()

    def _add_entity(raw: Any, weight: int = 1):
        token = _normalize_candidate_entity(raw)
        if not token:
            return
        token_key = _normalize_lookup_key(token)
        if not token_key:
            return
        # 过滤明显非实体词
        if token_key in {
            "数据",
            "文档",
            "字段",
            "模型",
            "系统",
            "分析",
            "能力",
            "流程",
            "问题",
            "信息",
            "内容",
        }:
            return
        if token_key in entity_seen:
            entity_score[token] = entity_score.get(token, 0) + max(1, int(weight))
            return
        entity_seen.add(token_key)
        entity_score[token] = entity_score.get(token, 0) + max(1, int(weight))

    for token in re.findall(r"[《【]([^》】]{2,24})[》】]", text):
        _add_entity(token, 3)

    for token in re.findall(r"\b[A-Za-z][A-Za-z0-9_]{2,30}\b", text):
        _add_entity(token, 1)

    for token in re.findall(r"[一-龥]{2,16}", text):
        _add_entity(token, 1)

    generic_tokens = re.findall(r"[A-Za-z][A-Za-z0-9_]{2,30}|[一-龥]{2,12}", text)
    for token in generic_tokens:
        normalized = _normalize_candidate_entity(token)
        if not normalized:
            continue
        _add_entity(normalized, 1)

    sorted_entities = sorted(
        entity_score.items(),
        key=lambda item: (-item[1], len(item[0]), item[0]),
    )
    entities = [item[0] for item in sorted_entities[:12]]

    relation_matches = re.findall(
        r"([A-Za-z0-9_一-龥]{2,24})\s*(?:与|和|及|关联到|映射到|映射|依赖|驱动|影响|连接|对应|->|→|到|至)\s*([A-Za-z0-9_一-龥]{2,24})",
        text,
    )
    relations: list[dict[str, str]] = []
    seen_rel = set()
    for left_raw, right_raw in relation_matches:
        left = _normalize_candidate_entity(left_raw)
        right = _normalize_candidate_entity(right_raw)
        if not left or not right or left == right:
            continue
        rel_key = (left.lower(), right.lower())
        if rel_key in seen_rel:
            continue
        seen_rel.add(rel_key)
        relations.append({"source": left, "target": right, "predicate": "文本关联"})
    return entities, relations


def _semantic_key(value: Any) -> str:
    text = _to_text(value).lower()
    if not text:
        return ""
    return re.sub(r"[\s\-_]+", "", text)


def _semantic_contains(value: Any, tokens: tuple[str, ...]) -> bool:
    text_key = _semantic_key(value)
    if not text_key:
        return False
    for token in tokens:
        token_key = _semantic_key(token)
        if token_key and token_key in text_key:
            return True
    return False


def _normalize_event_nature(value: Any, *, action_text: Any = "", event_label: Any = "") -> str:
    nature_key = _semantic_key(value)
    if nature_key in {"action", "行为", "行动", "intentional", "intentionalaction"}:
        return "action"
    if nature_key in {"event", "事件", "objective", "objectiveevent", "statechange"}:
        return "event"

    if _to_text(action_text):
        return "action"
    if _to_text(event_label):
        return "event"
    return "event"


def _infer_event_class(event_nature: str, *, action_text: Any = "", event_label: Any = "") -> str:
    if event_nature == "action":
        return "Action"
    return "Event"


def _derive_event_semantics(*, action_text: Any = "", event_label: Any = "", event_nature: Any = "") -> dict[str, str]:
    clean_action = _sanitize_zh_display_name(action_text) or _to_text(action_text)
    clean_event_label = _sanitize_zh_display_name(event_label) or _to_text(event_label)
    normalized_nature = _normalize_event_nature(
        event_nature,
        action_text=clean_action,
        event_label=clean_event_label,
    )
    event_class = _infer_event_class(
        normalized_nature,
        action_text=clean_action,
        event_label=clean_event_label,
    )
    if normalized_nature == "action":
        final_action = clean_action
    else:
        final_action = ""
    final_event_label = clean_event_label or (clean_action if normalized_nature == "event" else clean_action)
    return {
        "event_nature": normalized_nature,
        "event_class": event_class,
        "action": final_action,
        "event_label": final_event_label,
    }


def _event_relation_roles_by_nature(event_nature: Any) -> tuple[str, str]:
    normalized_nature = _normalize_event_nature(event_nature)
    if normalized_nature == "action":
        return ("has_actor", "has_target")
    return ("has_participant", "has_participant")


def _clean_event_subject(value: Any) -> str:
    text = _normalize_candidate_entity(value)
    if not text:
        return ""
    text = re.sub(r"(发生|出现|产生|形成|触发|引发|导致)$", "", text)
    text = re.sub(
        r"(occur(?:s|red)?|happen(?:s|ed)?|become(?:s)?|trigger(?:s|ed)?)$",
        "",
        text,
        flags=re.IGNORECASE,
    )
    return _normalize_candidate_entity(text)


def _extract_doc_event_candidates(content: str) -> list[dict[str, str]]:
    text = str(content or "")
    if not text.strip():
        return []

    action_patterns = [
        # 中文主谓宾，如：张三购买手机
        re.compile(
            r"([A-Za-z0-9_一-龥]{2,24}?)\s*(购买|买|下单|申请|审批|支付|签约|提交|开户|转账|退款|投诉|授信|交易|登录|注册|调用|执行)\s*([A-Za-z0-9_一-龥]{2,24}?)"
        ),
        # 英文主谓宾，如：ZhangSan buy phone
        re.compile(
            r"([A-Za-z][A-Za-z0-9_]{1,30})\s*(buy|purchase|apply|approve|submit|pay|sign|open|transfer|refund|trade|login|register|call|execute)\s*([A-Za-z][A-Za-z0-9_]{1,30})",
            flags=re.IGNORECASE,
        ),
    ]
    objective_event_patterns = [
        # 中文客观事件，如：账户发生逾期
        re.compile(
            r"([A-Za-z0-9_一-龥]{2,24}?)\s*(?:发生|出现|产生|形成|触发|引发|导致)\s*([A-Za-z0-9_一-龥]{1,24})"
        ),
        # 中文状态变化，如：交易异常 / 合同到期
        re.compile(
            r"([A-Za-z0-9_一-龥]{2,24}?)\s*(异常|逾期|到期|违约|故障|告警|预警|波动|变化|中断|完成|失败|成功)"
        ),
        # 英文客观事件，如：account occurs overdue
        re.compile(
            r"([A-Za-z][A-Za-z0-9_]{1,30})\s*(?:occur(?:s|red)?|happen(?:s|ed)?|become(?:s)?|trigger(?:s|ed)?|fail(?:s|ed)?|succeed(?:s|ed)?)\s*([A-Za-z][A-Za-z0-9_]{1,30})",
            flags=re.IGNORECASE,
        ),
    ]

    results: list[dict[str, str]] = []
    seen = set()

    def _append_candidate(
        *,
        subject_raw: Any,
        action_raw: Any = "",
        object_raw: Any = "",
        event_label_raw: Any = "",
        event_nature_hint: str = "",
        quote_raw: Any = "",
    ) -> None:
        subject = _clean_event_subject(subject_raw)
        obj = _normalize_candidate_entity(object_raw)
        semantics = _derive_event_semantics(
            action_text=action_raw,
            event_label=event_label_raw,
            event_nature=event_nature_hint,
        )
        event_nature = _to_text(semantics.get("event_nature")) or "event"
        action = _to_text(semantics.get("action"))
        event_label = _to_text(semantics.get("event_label"))
        event_class = _to_text(semantics.get("event_class"))
        if not subject and not obj and not event_label:
            return
        if not event_class:
            return
        quote = _to_text(quote_raw)
        if len(quote) > 36:
            quote = quote[:36]
        dedupe_key = "::".join(
            [
                event_nature.lower(),
                subject.lower(),
                action.lower(),
                obj.lower(),
                event_class.lower(),
                event_label.lower(),
            ]
        )
        if dedupe_key in seen:
            return
        seen.add(dedupe_key)
        results.append(
            {
                "subject": subject,
                "action": action,
                "object": obj,
                "event_label": event_label,
                "event_nature": event_nature,
                "event_class": event_class,
                "quote": quote,
            }
        )

    for pattern in action_patterns:
        for match in pattern.finditer(text):
            _append_candidate(
                subject_raw=match.group(1),
                action_raw=match.group(2),
                object_raw=match.group(3),
                event_label_raw=match.group(2),
                event_nature_hint="action",
                quote_raw=match.group(0),
            )
            if len(results) >= 16:
                return results

    for pattern in objective_event_patterns:
        for match in pattern.finditer(text):
            _append_candidate(
                subject_raw=match.group(1),
                action_raw="",
                object_raw="",
                event_label_raw=match.group(2),
                event_nature_hint="event",
                quote_raw=match.group(0),
            )
            if len(results) >= 16:
                return results
    return results


def _normalize_event_role_relation_type(role: Any) -> str:
    text = _to_text(role).lower()
    normalized = re.sub(r"[\s\-_/]+", "", text)
    role_map = {
        "buyer": "has_buyer",
        "purchaser": "has_buyer",
        "购买方": "has_buyer",
        "买方": "has_buyer",
        "seller": "has_seller",
        "销售方": "has_seller",
        "卖方": "has_seller",
        "product": "has_product",
        "goods": "has_product",
        "item": "has_product",
        "商品": "has_product",
        "产品": "has_product",
        "actor": "has_actor",
        "agent": "has_actor",
        "主体": "has_actor",
        "执行者": "has_actor",
        "object": "has_target",
        "target": "has_target",
        "对象": "has_target",
        "目标": "has_target",
        "participant": "has_participant",
        "参与者": "has_participant",
        "time": "happens_at",
        "timestamp": "happens_at",
        "datetime": "happens_at",
        "date": "happens_on",
        "when": "happens_at",
        "发生时间": "happens_at",
        "时间": "happens_at",
        "发生日期": "happens_on",
        "日期": "happens_on",
    }
    mapped = role_map.get(normalized)
    if mapped:
        return mapped
    return "has_participant"


def _hash_token(value: str) -> str:
    text = str(value or "").encode("utf-8", errors="ignore")
    return hashlib.md5(text).hexdigest()[:12]


def _clamp_confidence(value: Any, default: float = 0.6) -> float:
    try:
        num = float(value)
    except Exception:
        num = float(default)
    if num < 0:
        num = 0.0
    if num > 1:
        num = 1.0
    return round(num, 4)


def _normalize_source_type(value: Any) -> str:
    text = _to_text(value).lower()
    if text in {"structured", "unstructured"}:
        return text
    return ""


def _normalize_entity_type(value: Any) -> str:
    text = _to_text(value)
    if not text:
        return "Concept"
    normalized = text.strip()
    if not normalized:
        return "Concept"
    normalized_lower = normalized.lower()
    if normalized_lower in {"concept", "entity", "person", "organization", "product", "location", "event", "document", "time", "metric", "attribute"}:
        return normalized[:1].upper() + normalized[1:] if normalized_lower != "concept" else "Concept"
    return "Concept"


def _normalize_relation_type(value: Any) -> str:
    text = _to_text(value)
    if not text:
        return "related_to"
    normalized = re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", text)
    normalized = re.sub(r"[\s\-]+", "_", normalized).strip("_").lower()
    alias_map = {
        "isa": "is_a",
        "is_a": "is_a",
        "partof": "part_of",
        "managedby": "managed_by",
        "ownedby": "owned_by",
        "assignedto": "assigned_to",
        "dependson": "depends_on",
        "hassoc": "has_assoc",
        "linksto": "links_to",
        "relatesto": "related_to",
        "hasbuyer": "has_buyer",
        "hasseller": "has_seller",
        "hasproduct": "has_product",
        "hasactor": "has_actor",
        "hastarget": "has_target",
        "hasparticipant": "has_participant",
    }
    normalized = alias_map.get(normalized, normalized)
    if not normalized:
        return "related_to"
    return normalized


def _normalize_relation_semantics(value: Any) -> str:
    text_value = _to_text(value).strip().lower()
    if not text_value:
        return ""
    return RELATION_SEMANTICS_ALIASES.get(text_value, "")


def _normalize_class_kind(value: Any, *, fallback: str = "entity") -> str:
    text_value = _to_text(value).strip()
    if not text_value:
        return fallback
    normalized = _semantic_key(text_value)
    alias_map = {
        "entity": "entity",
        "实体": "entity",
        "concept": "entity",
        "class": "entity",
        "event": "event",
        "事件": "event",
        "objective": "event",
        "objectiveevent": "event",
        "statechange": "event",
        "action": "action",
        "动作": "action",
        "行为": "action",
        "行动": "action",
        "intentional": "action",
        "intentionalaction": "action",
        "logic": "logic",
        "rule": "logic",
        "规则": "logic",
        "逻辑": "logic",
        "metric": "metric",
        "指标": "metric",
        "other": "other",
        "其他": "other",
    }
    if normalized in alias_map:
        return alias_map[normalized]
    lowered = text_value.lower()
    if lowered in {"entity", "event", "action", "logic", "metric", "other"}:
        return lowered
    return fallback


def _infer_relation_semantics(
    rel_type: Any,
    *,
    action: Any = "",
    event_nature: Any = "",
    provided: Any = "",
) -> str:
    provided_semantics = _normalize_relation_semantics(provided)
    if provided_semantics == "action":
        return "static"
    if provided_semantics in {"role", "static"}:
        return provided_semantics

    normalized_rel_type = _normalize_relation_type(rel_type)
    if normalized_rel_type in ACTION_ROLE_RELATION_TYPES:
        return "role"
    return "static"


def _is_degraded_relation(
    *,
    relation_type: Any,
    relation_zh_name: Any = "",
    action: Any = "",
    relation_semantics: Any = "",
) -> bool:
    # Keep explicit action/role relations.
    if _to_text(action):
        return False
    semantics = _normalize_relation_semantics(relation_semantics)
    normalized_type = _normalize_relation_type(relation_type)
    if semantics == "role" or normalized_type in ACTION_ROLE_RELATION_TYPES:
        return False

    zh_name = _sanitize_zh_display_name(relation_zh_name)
    zh_compact = re.sub(r"[\s:：_\-()（）\[\]{}]+", "", _to_text(zh_name))
    normalized_type_key = _normalize_lookup_key(normalized_type)

    generic_type = normalized_type in {"related_to", "has_assoc", "links_to"} or normalized_type_key in {
        "relatedto",
        "关联",
        "相关",
        "文本关联",
        "字段关联",
    }
    generic_name = (
        zh_compact in {"", "关联", "相关", "有关", "关联关系", "相关关系", "字段关联", "文本关联"}
        or zh_compact.startswith("关联")
        or zh_compact.startswith("相关")
        or zh_compact.endswith("关联")
        or zh_compact.endswith("相关")
    )
    if generic_name:
        return True
    return generic_type and not zh_compact


def _entity_direction_hint_text(entity: dict[str, Any] | None) -> str:
    if not isinstance(entity, dict):
        return ""
    attrs = entity.get("attributes") if isinstance(entity.get("attributes"), dict) else {}
    parts: list[str] = [
        _to_text(entity.get("canonical_name")),
        _to_text(entity.get("zh_name")),
        _to_text(attrs.get("zh_name")),
        _to_text(attrs.get("class_kind")),
    ]
    aliases = entity.get("aliases") if isinstance(entity.get("aliases"), list) else []
    for alias in aliases[:12]:
        alias_text = _to_text(alias)
        if alias_text:
            parts.append(alias_text)
    return " ".join([item for item in parts if item]).strip()


def _is_event_like_entity_for_direction(entity: dict[str, Any] | None) -> bool:
    if not isinstance(entity, dict):
        return False
    attrs = entity.get("attributes") if isinstance(entity.get("attributes"), dict) else {}
    class_kind = _to_text(attrs.get("class_kind")).strip().lower()
    if class_kind in {"event", "action"}:
        return True
    text_value = _entity_direction_hint_text(entity).lower()
    if not text_value:
        return False
    if "事件" in text_value or "动作" in text_value or "行为" in text_value:
        return True
    return text_value.endswith("event") or text_value.endswith("action")


def _looks_actor_like_entity_for_direction(entity: dict[str, Any] | None) -> bool:
    text_value = _entity_direction_hint_text(entity).lower()
    if not text_value:
        return False
    for token in ENTITY_ACTOR_HINT_TOKENS:
        token_text = _to_text(token).lower()
        if token_text and token_text in text_value:
            return True
    return False


def _should_swap_relation_direction(
    *,
    rel_type: Any,
    relation_semantics: Any = "",
    head_entity: dict[str, Any] | None = None,
    tail_entity: dict[str, Any] | None = None,
) -> tuple[bool, str]:
    normalized_rel_type = _normalize_relation_type(rel_type)
    semantics = _normalize_relation_semantics(relation_semantics)
    head_is_event = _is_event_like_entity_for_direction(head_entity)
    tail_is_event = _is_event_like_entity_for_direction(tail_entity)

    # Event role edges should point from event/action entity to participant/target/time.
    if normalized_rel_type in ACTION_ROLE_RELATION_TYPES and not head_is_event and tail_is_event:
        return True, "event_role_direction"

    # participant_in should point from participant entity to event entity.
    if normalized_rel_type == "participant_in" and head_is_event and not tail_is_event:
        return True, "participant_in_direction"

    # occurs_at should point from event entity to location/time entity.
    if normalized_rel_type == "occurs_at" and not head_is_event and tail_is_event:
        return True, "occurs_at_direction"

    head_is_actor = _looks_actor_like_entity_for_direction(head_entity)
    tail_is_actor = _looks_actor_like_entity_for_direction(tail_entity)

    # managed_by/owned_by/... should point from object to actor.
    if normalized_rel_type in DIRECTION_EXPECT_TAIL_ACTOR_REL_TYPES and head_is_actor and not tail_is_actor:
        return True, "tail_actor_expected"

    # manages/owns/... should point from actor to object.
    if normalized_rel_type in DIRECTION_EXPECT_HEAD_ACTOR_REL_TYPES and tail_is_actor and not head_is_actor:
        return True, "head_actor_expected"

    # Action edges usually should not start from event node.
    if semantics == "action" and head_is_event and not tail_is_event:
        return True, "action_subject_direction"

    return False, ""


def _relation_priority_score_for_bidirectional(item: dict[str, Any]) -> tuple[int, int, float, int]:
    attrs = item.get("attributes") if isinstance(item.get("attributes"), dict) else {}
    rel_type = _to_text(item.get("type") or item.get("relation_type") or item.get("original_name") or item.get("name"))
    relation_action = _to_text(item.get("action") or attrs.get("action"))
    relation_semantics = _infer_relation_semantics(
        rel_type,
        action=relation_action,
        event_nature=_to_text(item.get("event_nature") or attrs.get("event_nature")),
        provided=_to_text(item.get("relation_semantics") or attrs.get("relation_semantics")),
    )
    is_action = bool(item.get("is_action") or attrs.get("is_action")) or relation_semantics == "action"
    normalized_rel_type = _normalize_relation_type(rel_type)
    non_generic = normalized_rel_type not in {"related_to"}
    confidence = _clamp_confidence(item.get("confidence"), 0.0)
    has_evidence = 1 if _to_text(item.get("evidence")) else 0
    return (
        1 if is_action else 0,
        1 if non_generic else 0,
        float(confidence),
        has_evidence,
    )


def _collapse_bidirectional_relations(
    relations: list[dict[str, Any]],
    *,
    source_field: str,
    target_field: str,
) -> tuple[list[dict[str, Any]], int]:
    if not isinstance(relations, list) or not relations:
        return [], 0

    pair_groups: dict[tuple[str, str], list[tuple[int, dict[str, Any]]]] = {}
    for idx, item in enumerate(relations):
        if not isinstance(item, dict):
            continue
        source_id = _to_text(item.get(source_field))
        target_id = _to_text(item.get(target_field))
        if not source_id or not target_id or source_id == target_id:
            continue
        pair_key = (source_id, target_id) if source_id <= target_id else (target_id, source_id)
        pair_groups.setdefault(pair_key, []).append((idx, item))

    removed_indexes: set[int] = set()
    for pair_key, entries in pair_groups.items():
        if len(entries) <= 1:
            continue
        left, right = pair_key
        directions = set()
        for _, item in entries:
            source_id = _to_text(item.get(source_field))
            target_id = _to_text(item.get(target_field))
            if source_id == left and target_id == right:
                directions.add("lr")
            elif source_id == right and target_id == left:
                directions.add("rl")
        if len(directions) < 2:
            continue

        best_idx = -1
        best_score: tuple[int, int, float, int] | None = None
        for idx, item in entries:
            score = _relation_priority_score_for_bidirectional(item)
            if best_score is None or score > best_score:
                best_score = score
                best_idx = idx

        for idx, _ in entries:
            if idx != best_idx:
                removed_indexes.add(idx)

    if not removed_indexes:
        return list(relations), 0

    filtered = [item for idx, item in enumerate(relations) if idx not in removed_indexes]
    return filtered, len(removed_indexes)


def _build_entity_id(entity_type: str, canonical_name: str, external_ids: dict[str, Any] | None = None) -> str:
    ext = ""
    if isinstance(external_ids, dict):
        for key in sorted(external_ids.keys()):
            value = _to_text(external_ids.get(key))
            if value:
                ext = f"{key}:{value}"
                break
    seed = f"{entity_type}|{canonical_name}|{ext}"
    return f"{entity_type.lower()}:{_hash_token(seed)}"


def _build_relation_id(rel_type: str, head: str, tail: str, source_name: str) -> str:
    seed = f"{rel_type}|{head}|{tail}|{source_name}"
    return f"{rel_type}:{_hash_token(seed)}"


def _normalize_execution_cardinality(value: Any) -> str:
    raw = _to_text(value).upper().replace(" ", "")
    if raw in {"1:1", "ONE_TO_ONE"}:
        return "1:1"
    if raw in {"1:N", "1:M", "ONE_TO_MANY"}:
        return "1:N"
    if raw in {"N:M", "M:N", "MANY_TO_MANY"}:
        return "N:M"
    return "unknown"


def _contains_chinese(text: str) -> bool:
    return bool(re.search(r"[一-龥]", text or ""))


def _sanitize_zh_display_name(value: Any) -> str:
    text_value = _to_text(value)
    if not text_value:
        return ""
    cleaned = text_value.translate(ZH_DISPLAY_QUOTE_TRANSLATION)
    cleaned = re.sub(r"\s+", " ", cleaned).strip()
    cleaned = re.sub(r"^[\s:：,，;；.!！?？·]+", "", cleaned)
    cleaned = re.sub(r"[\s:：,，;；.!！?？·]+$", "", cleaned)
    return cleaned.strip()


def _ensure_action_event_zh_suffix(value: Any, class_kind: Any) -> str:
    label = _sanitize_zh_display_name(value) or _to_text(value)
    kind = _to_text(class_kind).strip().lower()
    if kind == "action":
        suffix = "Action"
    elif kind == "event":
        suffix = "Event"
    else:
        return label
    if not label:
        return suffix
    if re.search(r"(Action|Event)$", label, flags=re.IGNORECASE):
        if label.endswith(suffix):
            return label
        return re.sub(r"(Action|Event)$", suffix, label, flags=re.IGNORECASE)
    return f"{label}{suffix}"


def _ensure_logic_suffix(value: Any) -> str:
    label = _sanitize_zh_display_name(value) or _to_text(value)
    if not label:
        return "业务逻辑Logic"
    if re.search(r"logic$", label, flags=re.IGNORECASE):
        return label
    return f"{label}Logic"


def _sanitize_technical_name(value: Any) -> str:
    text_value = _to_text(value)
    if not text_value:
        return ""
    cleaned = text_value.replace("\\", "/").strip()
    if "/" in cleaned:
        cleaned = cleaned.rsplit("/", 1)[-1].strip()
    cleaned = cleaned.lstrip("/").strip()
    while cleaned and cleaned[:1] in TECHNICAL_NAME_TRIM_CHARS:
        cleaned = cleaned[1:].lstrip()
    while cleaned and cleaned[-1:] in TECHNICAL_NAME_TRIM_CHARS:
        cleaned = cleaned[:-1].rstrip()
    return cleaned.strip()


def _collect_event_action_instance_tokens(participants: list[dict[str, Any]] | None) -> list[str]:
    tokens: list[str] = []
    seen: set[str] = set()
    rows = participants if isinstance(participants, list) else []
    for row in rows:
        if not isinstance(row, dict):
            continue
        for key in (
            "target_instance",
            "instance",
            "target",
            "name",
            "value",
            "text",
            "agent",
            "actor",
            "subject",
            "object",
        ):
            value = _normalize_instrument_pair_value(row.get(key))
            if not value:
                continue
            token_key = _normalize_lookup_key(value)
            if not token_key or token_key in seen:
                continue
            seen.add(token_key)
            tokens.append(value)
    return tokens


def _strip_instance_tokens_from_text(text_raw: Any, instance_tokens: list[str] | None) -> str:
    text_value = _sanitize_zh_display_name(text_raw) or _to_text(text_raw)
    if not text_value:
        return ""
    stripped = text_value
    for token in sorted(instance_tokens or [], key=len, reverse=True):
        token_text = _to_text(token)
        token_key = _normalize_lookup_key(token_text)
        if not token_text or not token_key or len(token_key) < 2:
            continue
        try:
            stripped = re.sub(re.escape(token_text), " ", stripped, flags=re.IGNORECASE)
        except re.error:
            continue
    stripped = re.sub(r"[_\-]{2,}", " ", stripped)
    stripped = re.sub(r"\s+", " ", stripped).strip()
    stripped = stripped.strip(" _-:：,，。;；()（）[]【】\"'“”‘’")
    return stripped


def _canonicalize_event_action_entity_name(
    *,
    event_nature: Any,
    entity_name: Any = "",
    event_class: Any = "",
    event_name: Any = "",
    event_label: Any = "",
    action_text: Any = "",
    participants: list[dict[str, Any]] | None = None,
) -> str:
    nature = "action" if _to_text(event_nature).strip().lower() == "action" else "event"
    instance_tokens = _collect_event_action_instance_tokens(participants)
    if nature == "action":
        candidates = [action_text, event_label, event_name, event_class, entity_name]
    else:
        candidates = [event_class, event_label, event_name, entity_name, action_text]

    fallback = ""
    for raw in candidates:
        candidate = _sanitize_zh_display_name(raw) or _to_text(raw)
        if not candidate:
            continue
        if not fallback:
            fallback = candidate
        stripped = _strip_instance_tokens_from_text(candidate, instance_tokens) or candidate
        with_suffix = _ensure_action_event_zh_suffix(stripped, nature) or stripped
        technical = _sanitize_technical_name(with_suffix) or with_suffix
        technical = re.sub(r"\s+", " ", technical).strip()
        if technical and technical.casefold() not in {"action", "event"}:
            return technical

    if fallback:
        fallback_with_suffix = _ensure_action_event_zh_suffix(fallback, nature) or fallback
        fallback_technical = _sanitize_technical_name(fallback_with_suffix) or fallback_with_suffix
        if _to_text(fallback_technical):
            return _to_text(fallback_technical)
    return "Action" if nature == "action" else "Event"


def _extract_zh_from_mixed_label(value: str) -> str:
    text_value = _to_text(value)
    if not text_value:
        return ""
    head = text_value.split("(", 1)[0].strip()
    if head and _contains_chinese(head):
        return head
    if _contains_chinese(text_value):
        return text_value
    return ""


def _is_generic_entity_zh_name(value: Any) -> bool:
    text_value = _to_text(value)
    if not text_value:
        return True
    if text_value in GENERIC_ENTITY_ZH_LABELS:
        return True
    return bool(re.match(r"^实体类型\s*[（(].+[)）]$", text_value))


def _is_generic_relation_zh_name(value: Any) -> bool:
    text_value = _sanitize_zh_display_name(value)
    if not text_value:
        return True
    compact = re.sub(r"[\s:：_\-()（）\[\]{}]+", "", text_value)
    if compact in {"关联", "相关", "关系", "关联关系", "外键关联", "字段关联", "连接", "对应"}:
        return True
    return compact.startswith("关联") or compact.startswith("相关")


def _is_generic_relation_type_name(value: Any) -> bool:
    normalized = _normalize_relation_type(value)
    return normalized in {"related_to", "has_assoc", "links_to"}


def _is_field_leaking_relation_zh_name(
    value: Any,
    *,
    join_source_column: Any = "",
    join_target_column: Any = "",
) -> bool:
    text_value = _sanitize_zh_display_name(value)
    if not text_value:
        return False

    source_key = _normalize_lookup_key(join_source_column)
    target_key = _normalize_lookup_key(join_target_column)
    compact_name = _normalize_lookup_key(text_value)
    for field_key in (source_key, target_key):
        if field_key and len(field_key) >= 3 and field_key in compact_name:
            return True

    ascii_tokens = re.findall(r"[A-Za-z][A-Za-z0-9_]*", text_value)
    for token in ascii_tokens:
        token_lower = token.lower()
        if "_" in token_lower or token_lower.endswith("id"):
            return True
        token_key = _normalize_lookup_key(token_lower)
        if token_key and token_key in {source_key, target_key}:
            return True

    if "通过" in text_value and ascii_tokens:
        return True
    return False


def _is_placeholder_relation_zh_name(value: Any) -> bool:
    text_value = _sanitize_zh_display_name(value)
    if not text_value:
        return True
    compact = re.sub(r"[\s:：_\-()（）\[\]{}<>《》/\\]+", "", text_value).casefold()
    if not compact:
        return True
    if re.fullmatch(r"[xX×]{1,20}", compact):
        return True
    if re.search(r"(xx|x…+x|x\.\.\.x|某某|某实体|某对象|某表|某字段|实体a|实体b)", compact, re.IGNORECASE):
        return True
    if compact in {"a到b", "a作用于b", "a关联b", "xx关联xx", "xx到xx"}:
        return True
    return False


def _is_passive_or_placeholder_relation_zh_name(value: Any) -> bool:
    text_value = _sanitize_zh_display_name(value)
    if not text_value:
        return True
    compact = re.sub(r"\s+", "", text_value)
    if "..." in compact or "…" in compact or "⋯" in compact:
        return True
    if re.match(r"^(由|被)", compact):
        return True
    if re.match(r"^为(?:\.\.\.|…|⋯)", compact):
        return True
    return False


def _normalize_structured_relation_zh_name(
    relation_name_zh: Any,
    *,
    source_entity_zh: Any = "",
    target_entity_zh: Any = "",
) -> str:
    relation_text = _sanitize_zh_display_name(relation_name_zh)
    if (
        not relation_text
        or _is_placeholder_relation_zh_name(relation_text)
        or _is_passive_or_placeholder_relation_zh_name(relation_text)
    ):
        return ""
    del source_entity_zh, target_entity_zh
    return relation_text


def _infer_structured_relation_names_with_llm(
    *,
    user_id: int | None = None,
    ws_id: int,
    competency_questions: list[Any],
    candidates: list[dict[str, Any]],
) -> dict[str, dict[str, str]]:
    llm_config = _require_current_llm_config(user_id)

    normalized_candidates: list[dict[str, Any]] = []
    seen: set[str] = set()
    for item in candidates:
        if not isinstance(item, dict):
            continue
        key = _to_text(item.get("key"))
        if not key or key in seen:
            continue
        seen.add(key)
        normalized_candidates.append(
            {
                "key": key,
                "source_entity_name": _to_text(item.get("source_entity_name")),
                "source_entity_zh": _to_text(item.get("source_entity_zh")),
                "target_entity_name": _to_text(item.get("target_entity_name")),
                "target_entity_zh": _to_text(item.get("target_entity_zh")),
                "source_table": _to_text(item.get("source_table")),
                "target_table": _to_text(item.get("target_table")),
                "join_source_column": _to_text(item.get("join_source_column")),
                "join_target_column": _to_text(item.get("join_target_column")) or "id",
            }
        )
        if len(normalized_candidates) >= 300:
            break

    if not normalized_candidates:
        return {}

    candidate_by_key = {
        _to_text(item.get("key")): item
        for item in normalized_candidates
        if _to_text(item.get("key"))
    }

    payload = {
        "workspace_id": ws_id,
        "competency_questions": _normalize_competency_context_items(competency_questions, limit=30),
        "relations": normalized_candidates,
    }
    payload_json = json.dumps(payload, ensure_ascii=False)
    requested_completion_max_tokens = max(
        1800,
        min(
            EXECUTION_MODELING_LLM_MAX_TOKENS,
            900 + len(normalized_candidates) * 45,
        ),
    )
    completion_max_tokens = _resolve_execution_modeling_max_tokens(requested_completion_max_tokens)
    if completion_max_tokens != requested_completion_max_tokens:
        logger.warning(
            "structured_relation_name_llm: max_tokens clamped ws=%s requested=%s effective=%s",
            ws_id,
            requested_completion_max_tokens,
            completion_max_tokens,
        )
    logger.warning(
        "structured_relation_name_llm: start ws=%s candidates=%s prompt_chars=%s prompt_tokens_est=%s max_tokens=%s",
        ws_id,
        len(normalized_candidates),
        len(payload_json),
        _estimate_token_count(payload_json),
        completion_max_tokens,
    )
    started_at = time.perf_counter()
    body = {
        "model": llm_config["model_name"],
        "messages": [
            {"role": "system", "content": STRUCTURED_RELATION_NAME_INFERENCE_SYSTEM_PROMPT.strip()},
            {
                "role": "user",
                "content": (
                    "请严格遵守系统约束生成结构化关系语义名。"
                    "再次强调：只输出可直接被 json.loads 解析的 JSON 对象，禁止输出 ```json 代码块。\n"
                    f"输出前请自检：items 长度必须等于 {len(normalized_candidates)}，且 key 集合与输入 relations 完全一致。\n"
                    "输入如下：\n"
                    + payload_json
                ),
            },
        ],
        "temperature": 0.0,
        "max_tokens": completion_max_tokens,
        "stream": False,
    }
    url = f"{llm_config['base_url'].rstrip('/')}/chat/completions"
    headers = {
        "Authorization": f"Bearer {llm_config['api_key']}",
        "Content-Type": "application/json",
    }

    try:
        with httpx.Client(timeout=httpx.Timeout(120.0, connect=20.0, read=120.0, write=20.0)) as client:
            resp = client.post(url, headers=headers, json=body)
    except Exception as exc:
        elapsed = round(time.perf_counter() - started_at, 3)
        logger.error("structured_relation_name_llm: request failed ws=%s elapsed=%ss error=%s", ws_id, elapsed, exc)
        raise RuntimeError(f"Structured relation name inference request failed: {exc}") from exc

    elapsed = round(time.perf_counter() - started_at, 3)
    logger.warning("structured_relation_name_llm: response ws=%s status=%s elapsed=%ss", ws_id, resp.status_code, elapsed)
    if resp.status_code >= 400:
        detail = _to_text(resp.text)[:600]
        raise RuntimeError(f"Structured relation name inference failed: {resp.status_code} {detail}")

    data = resp.json()
    content = (
        data.get("choices", [{}])[0]
        .get("message", {})
        .get("content", "")
    )
    logger.warning(
        "structured_relation_name_llm: parsed ws=%s response_chars=%s response_tokens_est=%s",
        ws_id,
        len(_to_text(content)),
        _estimate_token_count(_to_text(content)),
    )
    parsed = _parse_llm_json(content)
    if not parsed:
        raise RuntimeError("Structured relation name inference output is not valid JSON")

    items = parsed.get("items") if isinstance(parsed.get("items"), list) else []
    result: dict[str, dict[str, str]] = {}
    for item in items:
        if not isinstance(item, dict):
            continue
        key = _to_text(item.get("key"))
        relation_name_zh = _sanitize_zh_display_name(item.get("relation_name_zh"))
        relation_type = _normalize_relation_type(item.get("relation_type"))
        if not key:
            continue
        candidate_row = candidate_by_key.get(key) if isinstance(candidate_by_key.get(key), dict) else {}
        join_source_column = _to_text(candidate_row.get("join_source_column"))
        join_target_column = _to_text(candidate_row.get("join_target_column")) or "id"
        relation_name_zh = _normalize_structured_relation_zh_name(
            relation_name_zh,
            source_entity_zh=_to_text(candidate_row.get("source_entity_zh")) or _to_text(candidate_row.get("source_entity_name")),
            target_entity_zh=_to_text(candidate_row.get("target_entity_zh")) or _to_text(candidate_row.get("target_entity_name")),
        )
        valid_name = (
            bool(relation_name_zh)
            and not _is_generic_relation_zh_name(relation_name_zh)
            and not _is_placeholder_relation_zh_name(relation_name_zh)
            and not _is_field_leaking_relation_zh_name(
                relation_name_zh,
                join_source_column=join_source_column,
                join_target_column=join_target_column,
            )
        )
        valid_type = bool(relation_type) and not _is_generic_relation_type_name(relation_type)
        if valid_name and valid_type:
            result[key] = {
                "relation_name_zh": relation_name_zh,
                "relation_type": relation_type,
            }

    invalid_keys: list[str] = []
    for candidate in normalized_candidates:
        key = _to_text(candidate.get("key"))
        if not key:
            continue
        row = result.get(key) if isinstance(result.get(key), dict) else {}
        if not _to_text(row.get("relation_name_zh")) or not _to_text(row.get("relation_type")):
            invalid_keys.append(key)
    if invalid_keys:
        preview = ",".join(invalid_keys[:10])
        suffix = "..." if len(invalid_keys) > 10 else ""
        logger.warning(
            "structured_relation_name_llm: incomplete or invalid for keys ws=%s keys=%s",
            ws_id,
            f"{preview}{suffix}",
        )
    return result


def _normalize_instrument_pair_value(value: Any) -> str:
    text_value = _sanitize_zh_display_name(value) or _to_text(value)
    if not text_value:
        return ""
    text_value = re.sub(r"\s+", " ", text_value).strip()
    if not text_value:
        return ""
    blocked = {"none", "null", "n/a", "未知", "无", "暂无", "不详", "未提及"}
    if text_value.casefold() in blocked:
        return ""
    if len(text_value) > 120:
        text_value = text_value[:120].rstrip()
    return text_value


def _is_low_signal_instrument_instance_value(value: Any) -> bool:
    text_value = _normalize_instrument_pair_value(value)
    if not text_value:
        return True
    normalized = _normalize_lookup_key(text_value)
    if not normalized or len(normalized) < 2:
        return True
    lowered = text_value.casefold()
    if lowered in {"0", "1", "none", "null", "true", "false", "yes", "no"}:
        return True
    if re.fullmatch(r"\d{1,4}", text_value):
        return True
    compact = re.sub(r"[\s\-_]+", "", text_value)
    if compact and re.fullmatch(r"[a-zA-Z]{0,2}\d{1,4}", compact):
        return True
    return False


def _is_identifier_like_column(column_name: Any) -> bool:
    token = _to_text(column_name).strip().lower()
    if not token:
        return False
    if token in {"id", "pk", "uid", "uuid", "guid", "row_id", "record_id"}:
        return True
    return bool(re.search(r"(?:^|_)(?:id|uid|uuid|guid)$", token))


def _is_instance_value_grounded_in_action_context(value: Any, action_item: dict[str, Any] | None) -> bool:
    if not isinstance(action_item, dict):
        return False
    candidate_value = _normalize_instrument_pair_value(value)
    if not candidate_value or _is_low_signal_instrument_instance_value(candidate_value):
        return False
    context_text = " ".join(
        _to_text(action_item.get(field))
        for field in (
            "source_excerpt",
            "agent",
            "target",
            "action_name",
            "action_class",
            "action_zh_name",
            "purpose",
            "manner",
        )
        if _to_text(action_item.get(field))
    ).strip()
    if not context_text:
        return False

    if candidate_value in context_text:
        return True
    if candidate_value.casefold() in context_text.casefold():
        return True

    candidate_key = _normalize_lookup_key(candidate_value)
    context_key = _normalize_lookup_key(context_text)
    if not candidate_key or not context_key:
        return False
    if candidate_key in context_key:
        return True

    # 容忍“租房合同/租房类合同”这类局部差异，要求至少两个2-gram重叠。
    overlap_hits = 0
    if len(candidate_key) >= 4 and len(context_key) >= 4:
        seen_grams: set[str] = set()
        for idx in range(0, len(candidate_key) - 1):
            gram = candidate_key[idx : idx + 2]
            if gram in seen_grams:
                continue
            seen_grams.add(gram)
            if gram and gram in context_key:
                overlap_hits += 1
                if overlap_hits >= 2:
                    return True
    return False


def _normalize_instrument_pair_list(raw: Any) -> list[dict[str, str]]:
    parsed_items: list[Any] = []
    if isinstance(raw, list):
        parsed_items = raw
    elif isinstance(raw, dict):
        parsed_items = [raw]
    elif isinstance(raw, str):
        text_value = raw.strip()
        if text_value.startswith("[") and text_value.endswith("]"):
            try:
                parsed = json.loads(text_value)
                if isinstance(parsed, list):
                    parsed_items = parsed
            except Exception:
                parsed_items = []
    result: list[dict[str, str]] = []
    seen: set[tuple[str, str, str, str]] = set()
    for item in parsed_items:
        if not isinstance(item, dict):
            continue
        agent_entity_type = _sanitize_technical_name(
            item.get("agent_entity_type")
            or item.get("agent_entity")
            or item.get("agent_type")
            or item.get("agent_class")
        ) or _to_text(
            item.get("agent_entity_type")
            or item.get("agent_entity")
            or item.get("agent_type")
            or item.get("agent_class")
        )
        target_entity_type = _sanitize_technical_name(
            item.get("target_entity_type")
            or item.get("target_entity")
            or item.get("target_type")
            or item.get("target_class")
        ) or _to_text(
            item.get("target_entity_type")
            or item.get("target_entity")
            or item.get("target_type")
            or item.get("target_class")
        )
        agent_value = _normalize_instrument_pair_value(
            item.get("agent")
            or item.get("agent_instance")
            or item.get("agent_value")
        )
        target_value = _normalize_instrument_pair_value(
            item.get("target")
            or item.get("target_instance")
            or item.get("target_value")
        )
        if (
            not agent_entity_type
            or not target_entity_type
            or not agent_value
            or not target_value
            or _is_low_signal_instrument_instance_value(agent_value)
            or _is_low_signal_instrument_instance_value(target_value)
        ):
            continue
        pair_key = (
            _normalize_lookup_key(agent_entity_type),
            _normalize_lookup_key(target_entity_type),
            _normalize_lookup_key(agent_value),
            _normalize_lookup_key(target_value),
        )
        if not pair_key[0] or not pair_key[1] or not pair_key[2] or not pair_key[3] or pair_key in seen:
            continue
        seen.add(pair_key)
        result.append(
            {
                "agent_entity_type": agent_entity_type,
                "target_entity_type": target_entity_type,
                "agent": agent_value,
                "target": target_value,
            }
        )
        if len(result) >= 30:
            break
    return result


def _normalize_instance_map_list(raw: Any) -> list[dict[str, str]]:
    parsed_items: list[Any] = []
    if isinstance(raw, list):
        parsed_items = raw
    elif isinstance(raw, dict):
        parsed_items = [raw]
    elif isinstance(raw, str):
        text_value = raw.strip()
        if text_value.startswith("[") and text_value.endswith("]"):
            try:
                parsed = json.loads(text_value)
                if isinstance(parsed, list):
                    parsed_items = parsed
            except Exception:
                parsed_items = []

    result: list[dict[str, str]] = []
    seen: set[str] = set()
    for item in parsed_items:
        if not isinstance(item, dict):
            continue
        mapped: dict[str, str] = {}
        for raw_key, raw_value in item.items():
            key = _sanitize_technical_name(raw_key) or _to_text(raw_key)
            value = _normalize_instrument_pair_value(raw_value)
            if not key or not value or _is_low_signal_instrument_instance_value(value):
                continue
            if key in mapped:
                continue
            mapped[key] = value
        if not mapped:
            continue
        marker = json.dumps(mapped, ensure_ascii=False, sort_keys=True)
        if marker in seen:
            continue
        seen.add(marker)
        result.append(mapped)
        if len(result) >= 60:
            break
    return result


def _build_action_instance_maps_from_pairs(pairs: list[dict[str, str]]) -> list[dict[str, str]]:
    normalized_pairs = _normalize_instrument_pair_list(pairs)
    result: list[dict[str, str]] = []
    seen: set[str] = set()
    for item in normalized_pairs:
        agent_entity = _sanitize_technical_name(item.get("agent_entity_type")) or _to_text(item.get("agent_entity_type"))
        target_entity = _sanitize_technical_name(item.get("target_entity_type")) or _to_text(item.get("target_entity_type"))
        agent_value = _normalize_instrument_pair_value(item.get("agent"))
        target_value = _normalize_instrument_pair_value(item.get("target"))
        if not agent_entity or not target_entity or not agent_value or not target_value:
            continue
        if _is_low_signal_instrument_instance_value(agent_value) or _is_low_signal_instrument_instance_value(target_value):
            continue
        mapped: dict[str, str] = {}
        mapped[agent_entity] = agent_value
        if target_entity == agent_entity:
            mapped[f"{target_entity}_target"] = target_value
        else:
            mapped[target_entity] = target_value
        marker = json.dumps(mapped, ensure_ascii=False, sort_keys=True)
        if marker in seen:
            continue
        seen.add(marker)
        result.append(mapped)
        if len(result) >= 30:
            break
    return result


def _collect_structured_entity_instance_candidates_for_action(
    *,
    ws_id: int,
    draft: dict[str, Any],
    max_entities: int = 30,
    max_rows_per_entity: int = 0,
    max_instances_per_entity: int = 0,
) -> list[dict[str, Any]]:
    entity_types = draft.get("entity_types") if isinstance(draft.get("entity_types"), list) else []
    if not entity_types:
        return []

    table_connection_lookup: dict[str, int] = {}
    for source_item in (draft.get("table_sources") if isinstance(draft.get("table_sources"), list) else []):
        if not isinstance(source_item, dict):
            continue
        table_name = _sanitize_technical_name(source_item.get("table_name")) or _to_text(source_item.get("table_name"))
        if not table_name:
            continue
        connection_id = _safe_int(source_item.get("connection_id"), 0)
        if connection_id > 0:
            table_connection_lookup[_normalize_lookup_key(table_name)] = connection_id

    candidates_meta: list[dict[str, Any]] = []
    seen_meta: set[str] = set()
    for item in entity_types:
        if not isinstance(item, dict):
            continue
        source_kind = _to_text(item.get("source_kind")).lower()
        if source_kind != "table":
            continue
        class_kind = _to_text(item.get("class_kind")).lower()
        if class_kind in {"action", "event"}:
            continue
        table_name = _sanitize_technical_name(item.get("table_name")) or _to_text(item.get("table_name"))
        entity_name = _sanitize_technical_name(item.get("entity_type")) or _to_text(item.get("entity_type")) or table_name
        entity_zh_name = _sanitize_zh_display_name(item.get("entity_type_zh"))
        source_fields = _normalize_str_list(item.get("source_fields"))
        if not table_name or not entity_name:
            continue
        meta_key = "|".join([_normalize_lookup_key(entity_name), _normalize_lookup_key(table_name)])
        if not meta_key or meta_key in seen_meta:
            continue
        seen_meta.add(meta_key)
        candidates_meta.append(
            {
                "entity_name": entity_name,
                "entity_zh_name": entity_zh_name,
                "table_name": table_name,
                "source_fields": source_fields,
                "connection_id": _safe_int(item.get("connection_id"), 0)
                or _safe_int(table_connection_lookup.get(_normalize_lookup_key(table_name)), 0),
            }
        )
        if len(candidates_meta) >= max(1, min(int(max_entities or 30), 80)):
            break

    if not candidates_meta:
        return []

    result: list[dict[str, Any]] = []
    candidates_by_connection: dict[int, list[dict[str, Any]]] = {}
    for meta in candidates_meta:
        connection_id = _safe_int(meta.get("connection_id"), 0)
        candidates_by_connection.setdefault(connection_id, []).append(meta)

    try:
        for preferred_connection_id, grouped_meta in candidates_by_connection.items():
            conn_row = _resolve_modeling_connection_row(
                ws_id,
                preferred_connection_id=preferred_connection_id if preferred_connection_id > 0 else None,
            )
            if not isinstance(conn_row, dict):
                continue

            db_type = _normalize_db_type(conn_row.get("db_type"))
            url = _build_external_db_url(conn_row)
            engine = create_engine(url, pool_pre_ping=True)
            try:
                db_inspector = inspect(engine)
                table_lookup = {
                    _to_text(name).casefold(): _to_text(name)
                    for name in (db_inspector.get_table_names() or [])
                    if _to_text(name)
                }
                with engine.connect() as db:
                    for meta in grouped_meta:
                        table_name = _to_text(meta.get("table_name"))
                        actual_table = _to_text(table_lookup.get(table_name.casefold()) or table_name)
                        if not actual_table or not SQL_IDENTIFIER_RE.fullmatch(actual_table):
                            continue
                        try:
                            columns_info = db_inspector.get_columns(actual_table) or []
                        except Exception:
                            columns_info = []
                        column_names = [
                            _to_text(col.get("name"))
                            for col in columns_info
                            if _to_text(col.get("name")) and SQL_IDENTIFIER_RE.fullmatch(_to_text(col.get("name")))
                        ]
                        if not column_names:
                            continue
                        workspace_column = next((col for col in column_names if _to_text(col).lower() == "workspace_id"), "")
                        source_fields = [
                            _to_text(field)
                            for field in (_normalize_str_list(meta.get("source_fields")) if isinstance(meta.get("source_fields"), list) else [])
                            if _to_text(field) in column_names
                        ]
                        meta_columns = {"workspace_id", "created_at", "updated_at", "deleted_at"}
                        candidate_columns: list[str] = []
                        if source_fields:
                            for col in source_fields:
                                col_text = _to_text(col)
                                if not col_text or col_text in candidate_columns:
                                    continue
                                if col_text.lower() in meta_columns:
                                    continue
                                candidate_columns.append(col_text)
                        else:
                            for col in column_names:
                                col_text = _to_text(col)
                                if not col_text or col_text in candidate_columns:
                                    continue
                                if col_text.lower() in meta_columns:
                                    continue
                                candidate_columns.append(col_text)
                        if not candidate_columns:
                            continue

                        instances: list[str] = []
                        seen_instances: set[str] = set()
                        max_instances = max(0, int(max_instances_per_entity or 0))
                        max_rows = max(0, int(max_rows_per_entity or 0))
                        for col in candidate_columns:
                            col_quoted = _quote_sql_identifier(col, db_type)
                            query_sql = (
                                f"SELECT DISTINCT {col_quoted} AS {_quote_sql_identifier('instance_value', db_type)} "
                                f"FROM {_quote_sql_identifier(actual_table, db_type)}"
                            )
                            params: dict[str, Any] = {}
                            where_clauses = [f"{col_quoted} IS NOT NULL"]
                            if workspace_column:
                                where_clauses.append(f"{_quote_sql_identifier(workspace_column, db_type)} = :workspace_id")
                                params["workspace_id"] = _safe_int(ws_id, 0)
                            if where_clauses:
                                query_sql += " WHERE " + " AND ".join(where_clauses)
                            if max_rows > 0:
                                query_sql += " LIMIT :limit_count"
                                params["limit_count"] = max_rows
                            try:
                                rows = db.execute(text(query_sql), params).fetchall()
                            except Exception:
                                continue
                            for row in rows:
                                row_map = dict(row._mapping) if hasattr(row, "_mapping") else {}
                                raw_value = row_map.get("instance_value")
                                if raw_value is None and row_map:
                                    raw_value = next(iter(row_map.values()), None)
                                if raw_value is None:
                                    try:
                                        raw_value = row[0]  # type: ignore[index]
                                    except Exception:
                                        raw_value = None
                                value_text = _normalize_instrument_pair_value(raw_value)
                                if not value_text or _is_low_signal_instrument_instance_value(value_text):
                                    continue
                                value_key = _normalize_lookup_key(value_text)
                                if not value_key or value_key in seen_instances:
                                    continue
                                seen_instances.add(value_key)
                                instances.append(value_text)
                                if max_instances > 0 and len(instances) >= max_instances:
                                    break
                            if max_instances > 0 and len(instances) >= max_instances:
                                break
                        if not instances:
                            continue
                        result.append(
                            {
                                "entity_name": _to_text(meta.get("entity_name")),
                                "entity_zh_name": _to_text(meta.get("entity_zh_name")),
                                "table_name": actual_table,
                                "source_fields": candidate_columns[:160],
                                "instances": instances,
                                "connection_id": preferred_connection_id,
                            }
                        )
            finally:
                engine.dispose()
    except Exception as exc:
        logger.warning(
            "collect_structured_entity_instance_candidates_for_action: failed ws=%s error=%s",
            ws_id,
            exc,
        )
        return []
    return result


def _build_entity_sql_validation_context(
    *,
    ws_id: int,
    entity_by_key: dict[str, dict[str, Any]],
) -> tuple[dict[int, dict[str, Any]], dict[str, dict[str, Any]]]:
    if not entity_by_key:
        return {}, {}

    connection_context_by_key: dict[int, dict[str, Any]] = {}
    entity_meta_by_key: dict[str, dict[str, Any]] = {}

    entity_groups: dict[int, list[tuple[str, dict[str, Any]]]] = {}
    for entity_key, entity_row in entity_by_key.items():
        if not isinstance(entity_row, dict):
            continue
        connection_key = _safe_int(entity_row.get("connection_id"), 0)
        entity_groups.setdefault(connection_key, []).append((entity_key, entity_row))

    meta_columns = {"workspace_id", "created_at", "updated_at", "deleted_at"}
    for connection_key, grouped_rows in entity_groups.items():
        conn_row = _resolve_modeling_connection_row(
            ws_id,
            preferred_connection_id=connection_key if connection_key > 0 else None,
        )
        if not isinstance(conn_row, dict):
            continue

        db_type = _normalize_db_type(conn_row.get("db_type"))
        try:
            url = _build_external_db_url(conn_row)
        except Exception:
            continue

        engine = create_engine(url, pool_pre_ping=True)
        try:
            db_inspector = inspect(engine)
            table_lookup = {
                _to_text(name).casefold(): _to_text(name)
                for name in (db_inspector.get_table_names() or [])
                if _to_text(name)
            }
            connection_context_by_key[connection_key] = {
                "db_type": db_type,
                "engine": engine,
            }
            for entity_key, entity_row in grouped_rows:
                table_name = _sanitize_technical_name(entity_row.get("table_name")) or _to_text(entity_row.get("table_name"))
                actual_table = _to_text(table_lookup.get(table_name.casefold()) or table_name)
                if not actual_table or not SQL_IDENTIFIER_RE.fullmatch(actual_table):
                    continue
                try:
                    columns_info = db_inspector.get_columns(actual_table) or []
                except Exception:
                    columns_info = []
                column_names = [
                    _to_text(col.get("name"))
                    for col in columns_info
                    if _to_text(col.get("name")) and SQL_IDENTIFIER_RE.fullmatch(_to_text(col.get("name")))
                ]
                if not column_names:
                    continue
                workspace_column = next((col for col in column_names if _to_text(col).lower() == "workspace_id"), "")
                query_fields = [col for col in column_names if _to_text(col).lower() not in meta_columns]
                if not query_fields:
                    continue
                preferred_fields = [
                    _to_text(field)
                    for field in _normalize_str_list(entity_row.get("source_fields"))
                    if _to_text(field) in query_fields
                ]
                if preferred_fields:
                    query_fields = preferred_fields + [col for col in query_fields if col not in preferred_fields]
                entity_meta_by_key[entity_key] = {
                    "table_name": actual_table,
                    "workspace_column": workspace_column,
                    "query_fields": query_fields,
                    "connection_key": connection_key,
                }
        except Exception as exc:
            logger.warning(
                "build_entity_sql_validation_context: failed ws=%s connection_id=%s error=%s",
                ws_id,
                connection_key,
                exc,
            )
            engine.dispose()
            connection_context_by_key.pop(connection_key, None)
    return connection_context_by_key, entity_meta_by_key


def _open_entity_sql_validation_connections(
    connection_context_by_key: dict[int, dict[str, Any]],
) -> dict[int, dict[str, Any]]:
    handles: dict[int, dict[str, Any]] = {}
    for connection_key, context in connection_context_by_key.items():
        if not isinstance(context, dict):
            continue
        engine = context.get("engine")
        if engine is None:
            continue
        try:
            db_conn = engine.connect()
        except Exception:
            continue
        handles[connection_key] = {
            "db_type": _to_text(context.get("db_type")),
            "db_conn": db_conn,
            "engine": engine,
        }
    return handles


def _close_entity_sql_validation_connections(
    handles: dict[int, dict[str, Any]],
) -> None:
    for context in handles.values():
        if not isinstance(context, dict):
            continue
        db_conn = context.get("db_conn")
        if db_conn is not None:
            try:
                db_conn.close()
            except Exception:
                pass
        engine = context.get("engine")
        if engine is not None:
            try:
                engine.dispose()
            except Exception:
                pass


def _entity_value_exists_in_sql_fields(
    *,
    ws_id: int,
    table_meta: dict[str, Any] | None,
    candidate_value: Any,
    cache: dict[tuple[str, str], bool],
    db_conn: Any = None,
    db_type: str = "",
    connection_handles: dict[int, dict[str, Any]] | None = None,
) -> bool:
    if not isinstance(table_meta, dict):
        return False
    table_name = _to_text(table_meta.get("table_name"))
    if not table_name or not SQL_IDENTIFIER_RE.fullmatch(table_name):
        return False

    candidate_text = _normalize_instrument_pair_value(candidate_value)
    if not candidate_text or _is_low_signal_instrument_instance_value(candidate_text):
        return False
    candidate_cmp = candidate_text.casefold().strip()
    if not candidate_cmp:
        return False

    connection_key = _safe_int(table_meta.get("connection_key"), 0)
    if isinstance(connection_handles, dict):
        context = connection_handles.get(connection_key) or connection_handles.get(0) or {}
        db_conn = context.get("db_conn")
        db_type = _to_text(context.get("db_type"))
    if db_conn is None:
        return False

    cache_key = (f"{connection_key}:{table_name.casefold()}", candidate_cmp)
    if cache_key in cache:
        return bool(cache.get(cache_key))

    query_fields = [
        _to_text(field)
        for field in _normalize_str_list(table_meta.get("query_fields"))
        if _to_text(field) and SQL_IDENTIFIER_RE.fullmatch(_to_text(field))
    ]
    if not query_fields:
        cache[cache_key] = False
        return False
    workspace_column = _to_text(table_meta.get("workspace_column"))
    table_quoted = _quote_sql_identifier(table_name, db_type)
    for field_name in query_fields:
        field_quoted = _quote_sql_identifier(field_name, db_type)
        where_parts = [f"{_sql_text_expr(db_type, field_quoted)} = :candidate_value"]
        params: dict[str, Any] = {"candidate_value": candidate_cmp}
        if workspace_column and SQL_IDENTIFIER_RE.fullmatch(workspace_column):
            where_parts.append(f"{_quote_sql_identifier(workspace_column, db_type)} = :workspace_id")
            params["workspace_id"] = _safe_int(ws_id, 0)
        query_sql = f"SELECT 1 FROM {table_quoted} WHERE {' AND '.join(where_parts)} LIMIT 1"
        try:
            row = db_conn.execute(text(query_sql), params).fetchone()
        except Exception:
            continue
        if row:
            cache[cache_key] = True
            return True
    cache[cache_key] = False
    return False


def _infer_action_instrument_pairs_with_llm(
    *,
    user_id: int | None = None,
    ws_id: int,
    normal_entity_instances: list[dict[str, Any]],
    action_items: list[dict[str, Any]],
) -> dict[str, list[dict[str, str]]]:
    llm_config = _require_current_llm_config(user_id)

    normalized_entities: list[dict[str, Any]] = []
    entity_by_key: dict[str, dict[str, Any]] = {}
    entity_alias_to_key: dict[str, str] = {}
    entity_seen: set[str] = set()
    for item in normal_entity_instances:
        if not isinstance(item, dict):
            continue
        entity_name = _sanitize_technical_name(item.get("entity_name")) or _to_text(item.get("entity_name"))
        entity_zh_name = _sanitize_zh_display_name(item.get("entity_zh_name"))
        table_name = _sanitize_technical_name(item.get("table_name")) or _to_text(item.get("table_name"))
        instances_raw = item.get("instances") if isinstance(item.get("instances"), list) else []
        instance_values: list[str] = []
        instance_key_set: set[str] = set()
        for raw in instances_raw:
            value = _normalize_instrument_pair_value(raw)
            key = _normalize_lookup_key(value)
            if not value or not key or key in instance_key_set:
                continue
            instance_key_set.add(key)
            instance_values.append(value)
            if len(instance_values) >= 200:
                break
        entity_key = _normalize_lookup_key(entity_name or entity_zh_name or table_name)
        if not entity_key or entity_key in entity_seen or not instance_values:
            continue
        entity_seen.add(entity_key)
        row = {
            "entity_name": entity_name,
            "entity_zh_name": entity_zh_name,
            "table_name": table_name,
            "source_fields": _normalize_str_list(item.get("source_fields"))[:160],
            "connection_id": _safe_int(item.get("connection_id"), 0),
            "instances": instance_values,
        }
        normalized_entities.append(row)
        entity_by_key[entity_key] = row
        for alias in (entity_name, entity_zh_name, table_name):
            alias_key = _normalize_lookup_key(alias)
            if alias_key and alias_key not in entity_alias_to_key:
                entity_alias_to_key[alias_key] = entity_key
        if len(normalized_entities) >= 120:
            break

    normalized_actions: list[dict[str, str]] = []
    action_seen: set[str] = set()
    for item in action_items:
        if not isinstance(item, dict):
            continue
        record_key = _to_text(item.get("record_key"))
        if not record_key or record_key in action_seen:
            continue
        action_seen.add(record_key)
        normalized_actions.append(
            {
                "record_key": record_key,
                "source_doc_id": _to_text(item.get("source_doc_id")),
                "action_name": _to_text(item.get("action_name")),
                "action_class": _to_text(item.get("action_class")),
                "action_zh_name": _to_text(item.get("action_zh_name")),
                "agent": _to_text(item.get("agent")),
                "target": _to_text(item.get("target")),
                "purpose": _to_text(item.get("purpose")),
                "manner": _to_text(item.get("manner")),
                "source_excerpt": _build_content_excerpt(item.get("source_excerpt"), limit=900),
            }
        )
        if len(normalized_actions) >= 240:
            break

    if not normalized_actions:
        return {}
    if not normalized_entities:
        return {item.get("record_key", ""): [] for item in normalized_actions if _to_text(item.get("record_key"))}

    payload = {
        "workspace_id": ws_id,
        "normal_entity_instances": normalized_entities,
        "action_items": normalized_actions,
    }
    payload_json = json.dumps(payload, ensure_ascii=False)
    requested_completion_max_tokens = max(
        1200,
        min(
            EXECUTION_MODELING_LLM_MAX_TOKENS,
            900 + len(normalized_actions) * 85,
        ),
    )
    completion_max_tokens = _resolve_execution_modeling_max_tokens(requested_completion_max_tokens)
    logger.warning(
        "action_instrument_pair_llm: start ws=%s actions=%s entities=%s prompt_chars=%s prompt_tokens_est=%s max_tokens=%s",
        ws_id,
        len(normalized_actions),
        len(normalized_entities),
        len(payload_json),
        _estimate_token_count(payload_json),
        completion_max_tokens,
    )
    started_at = time.perf_counter()
    body = {
        "model": llm_config["model_name"],
        "messages": [
            {"role": "system", "content": ACTION_INSTRUMENT_PAIR_INFERENCE_SYSTEM_PROMPT.strip()},
            {
                "role": "user",
                "content": (
                    "请仅输出可直接被 json.loads 解析的 JSON 对象，不要输出 markdown。\n"
                    f"输出前请自检：items 长度必须等于 {len(normalized_actions)}，record_key 集合必须与输入 action_items 完全一致。\n"
                    "输入如下：\n"
                    + payload_json
                ),
            },
        ],
        "temperature": 0.0,
        "max_tokens": completion_max_tokens,
        "stream": False,
    }
    url = f"{llm_config['base_url'].rstrip('/')}/chat/completions"
    headers = {
        "Authorization": f"Bearer {llm_config['api_key']}",
        "Content-Type": "application/json",
    }
    try:
        with httpx.Client(timeout=httpx.Timeout(120.0, connect=20.0, read=120.0, write=20.0)) as client:
            resp = client.post(url, headers=headers, json=body)
    except Exception as exc:
        elapsed = round(time.perf_counter() - started_at, 3)
        logger.error("action_instrument_pair_llm: request failed ws=%s elapsed=%ss error=%s", ws_id, elapsed, exc)
        raise RuntimeError(f"Action instrument pair inference request failed: {exc}") from exc

    elapsed = round(time.perf_counter() - started_at, 3)
    logger.warning("action_instrument_pair_llm: response ws=%s status=%s elapsed=%ss", ws_id, resp.status_code, elapsed)
    if resp.status_code >= 400:
        detail = _to_text(resp.text)[:600]
        raise RuntimeError(f"Action instrument pair inference failed: {resp.status_code} {detail}")

    data = resp.json()
    content = (
        data.get("choices", [{}])[0]
        .get("message", {})
        .get("content", "")
    )
    parsed = _parse_llm_json(content)
    if not parsed:
        raise RuntimeError("Action instrument pair inference output is not valid JSON")

    items = parsed.get("items") if isinstance(parsed.get("items"), list) else []
    result: dict[str, list[dict[str, str]]] = {}
    action_context_by_key: dict[str, dict[str, str]] = {
        _to_text(item.get("record_key")): item
        for item in normalized_actions
        if isinstance(item, dict) and _to_text(item.get("record_key"))
    }
    sql_connection_context_by_key: dict[int, dict[str, Any]] = {}
    entity_sql_meta_by_key: dict[str, dict[str, Any]] = {}
    try:
        sql_connection_context_by_key, entity_sql_meta_by_key = _build_entity_sql_validation_context(
            ws_id=ws_id,
            entity_by_key=entity_by_key,
        )
    except Exception as exc:
        logger.warning("action_instrument_pair_llm: build sql validation context failed ws=%s error=%s", ws_id, exc)
    sql_exists_cache: dict[tuple[str, str], bool] = {}
    sql_connection_handles = _open_entity_sql_validation_connections(sql_connection_context_by_key)
    try:
        for item in items:
            if not isinstance(item, dict):
                continue
            record_key = _to_text(item.get("record_key"))
            if not record_key:
                continue
            pairs = _normalize_instrument_pair_list(item.get("pairs"))
            valid_pairs: list[dict[str, str]] = []
            valid_seen: set[tuple[str, str, str, str]] = set()
            for pair in pairs:
                agent_entity_key = entity_alias_to_key.get(_normalize_lookup_key(pair.get("agent_entity_type")))
                target_entity_key = entity_alias_to_key.get(_normalize_lookup_key(pair.get("target_entity_type")))
                if not agent_entity_key or not target_entity_key:
                    continue
                agent_row = entity_by_key.get(agent_entity_key) if isinstance(entity_by_key.get(agent_entity_key), dict) else {}
                target_row = entity_by_key.get(target_entity_key) if isinstance(entity_by_key.get(target_entity_key), dict) else {}
                agent_value = _normalize_instrument_pair_value(pair.get("agent"))
                target_value = _normalize_instrument_pair_value(pair.get("target"))
                if (
                    not agent_row
                    or not target_row
                    or not agent_value
                    or not target_value
                    or _is_low_signal_instrument_instance_value(agent_value)
                    or _is_low_signal_instrument_instance_value(target_value)
                ):
                    continue
                agent_table_meta = entity_sql_meta_by_key.get(agent_entity_key) if isinstance(entity_sql_meta_by_key.get(agent_entity_key), dict) else {}
                target_table_meta = entity_sql_meta_by_key.get(target_entity_key) if isinstance(entity_sql_meta_by_key.get(target_entity_key), dict) else {}
                if not _entity_value_exists_in_sql_fields(
                    ws_id=ws_id,
                    table_meta=agent_table_meta,
                    candidate_value=agent_value,
                    cache=sql_exists_cache,
                    connection_handles=sql_connection_handles,
                ):
                    continue
                if not _entity_value_exists_in_sql_fields(
                    ws_id=ws_id,
                    table_meta=target_table_meta,
                    candidate_value=target_value,
                    cache=sql_exists_cache,
                    connection_handles=sql_connection_handles,
                ):
                    continue
                action_context = action_context_by_key.get(record_key, {})
                agent_grounded = _is_instance_value_grounded_in_action_context(agent_value, action_context)
                target_grounded = _is_instance_value_grounded_in_action_context(target_value, action_context)
                if not agent_grounded or not target_grounded:
                    continue
                pair_key = (
                    agent_entity_key,
                    target_entity_key,
                    _normalize_lookup_key(agent_value),
                    _normalize_lookup_key(target_value),
                )
                if not pair_key[2] or not pair_key[3] or pair_key in valid_seen:
                    continue
                valid_seen.add(pair_key)
                valid_pairs.append(
                    {
                        "agent_entity_type": _to_text(agent_row.get("entity_name")) or _to_text(pair.get("agent_entity_type")),
                        "target_entity_type": _to_text(target_row.get("entity_name")) or _to_text(pair.get("target_entity_type")),
                        "agent": agent_value,
                        "target": target_value,
                    }
                )
                if len(valid_pairs) >= 30:
                    break
            result[record_key] = valid_pairs
    finally:
        _close_entity_sql_validation_connections(sql_connection_handles)

    for candidate in normalized_actions:
        key = _to_text(candidate.get("record_key"))
        if key and key not in result:
            result[key] = []
    return result


def _is_instance_value_grounded_in_event_context(value: Any, event_item: dict[str, Any] | None) -> bool:
    if not isinstance(event_item, dict):
        return False
    candidate_value = _normalize_instrument_pair_value(value)
    if not candidate_value or _is_low_signal_instrument_instance_value(candidate_value):
        return False
    context_text = " ".join(
        _to_text(event_item.get(field))
        for field in (
            "source_excerpt",
            "event_class",
            "event_zh_name",
            "has_participant",
            "has_result",
            "has_precondition",
            "at_time",
            "at_place",
        )
        if _to_text(event_item.get(field))
    ).strip()
    if not context_text:
        return False

    if candidate_value in context_text:
        return True
    if candidate_value.casefold() in context_text.casefold():
        return True

    candidate_key = _normalize_lookup_key(candidate_value)
    context_key = _normalize_lookup_key(context_text)
    if not candidate_key or not context_key:
        return False
    if candidate_key in context_key:
        return True

    overlap_hits = 0
    if len(candidate_key) >= 4 and len(context_key) >= 4:
        seen_grams: set[str] = set()
        for idx in range(0, len(candidate_key) - 1):
            gram = candidate_key[idx : idx + 2]
            if gram in seen_grams:
                continue
            seen_grams.add(gram)
            if gram and gram in context_key:
                overlap_hits += 1
                if overlap_hits >= 2:
                    return True
    return False


def _infer_event_instance_maps_with_llm(
    *,
    user_id: int | None = None,
    ws_id: int,
    normal_entity_instances: list[dict[str, Any]],
    event_items: list[dict[str, Any]],
) -> dict[str, list[dict[str, str]]]:
    llm_config = _require_current_llm_config(user_id)

    normalized_entities: list[dict[str, Any]] = []
    entity_by_key: dict[str, dict[str, Any]] = {}
    entity_alias_to_key: dict[str, str] = {}
    entity_seen: set[str] = set()
    for item in normal_entity_instances:
        if not isinstance(item, dict):
            continue
        entity_name = _sanitize_technical_name(item.get("entity_name")) or _to_text(item.get("entity_name"))
        entity_zh_name = _sanitize_zh_display_name(item.get("entity_zh_name"))
        table_name = _sanitize_technical_name(item.get("table_name")) or _to_text(item.get("table_name"))
        instances_raw = item.get("instances") if isinstance(item.get("instances"), list) else []
        instance_values: list[str] = []
        instance_key_set: set[str] = set()
        for raw in instances_raw:
            value = _normalize_instrument_pair_value(raw)
            key = _normalize_lookup_key(value)
            if not value or not key or key in instance_key_set:
                continue
            instance_key_set.add(key)
            instance_values.append(value)
            if len(instance_values) >= 200:
                break
        entity_key = _normalize_lookup_key(entity_name or entity_zh_name or table_name)
        if not entity_key or entity_key in entity_seen or not instance_values:
            continue
        entity_seen.add(entity_key)
        row = {
            "entity_name": entity_name,
            "entity_zh_name": entity_zh_name,
            "table_name": table_name,
            "source_fields": _normalize_str_list(item.get("source_fields"))[:160],
            "connection_id": _safe_int(item.get("connection_id"), 0),
            "instances": instance_values,
        }
        normalized_entities.append(row)
        entity_by_key[entity_key] = row
        for alias in (entity_name, entity_zh_name, table_name):
            alias_key = _normalize_lookup_key(alias)
            if alias_key and alias_key not in entity_alias_to_key:
                entity_alias_to_key[alias_key] = entity_key
        if len(normalized_entities) >= 120:
            break

    normalized_events: list[dict[str, Any]] = []
    event_seen: set[str] = set()
    for item in event_items:
        if not isinstance(item, dict):
            continue
        record_key = _to_text(item.get("record_key"))
        if not record_key or record_key in event_seen:
            continue
        event_seen.add(record_key)
        normalized_events.append(
            {
                "record_key": record_key,
                "source_doc_id": _to_text(item.get("source_doc_id")),
                "event_class": _to_text(item.get("event_class")),
                "event_zh_name": _to_text(item.get("event_zh_name")),
                "has_participant": _to_text(item.get("has_participant")),
                "has_result": _to_text(item.get("has_result")),
                "has_precondition": _to_text(item.get("has_precondition")),
                "at_time": _to_text(item.get("at_time")),
                "at_place": _to_text(item.get("at_place")),
                "source_excerpt": _build_content_excerpt(item.get("source_excerpt"), limit=900),
            }
        )
        if len(normalized_events) >= 240:
            break

    if not normalized_events:
        return {}
    if not normalized_entities:
        return {item.get("record_key", ""): [] for item in normalized_events if _to_text(item.get("record_key"))}

    payload = {
        "workspace_id": ws_id,
        "normal_entity_instances": normalized_entities,
        "event_items": normalized_events,
    }
    payload_json = json.dumps(payload, ensure_ascii=False)
    requested_completion_max_tokens = max(
        1200,
        min(
            EXECUTION_MODELING_LLM_MAX_TOKENS,
            900 + len(normalized_events) * 75,
        ),
    )
    completion_max_tokens = _resolve_execution_modeling_max_tokens(requested_completion_max_tokens)
    logger.warning(
        "event_instance_llm: start ws=%s events=%s entities=%s prompt_chars=%s prompt_tokens_est=%s max_tokens=%s",
        ws_id,
        len(normalized_events),
        len(normalized_entities),
        len(payload_json),
        _estimate_token_count(payload_json),
        completion_max_tokens,
    )
    started_at = time.perf_counter()
    body = {
        "model": llm_config["model_name"],
        "messages": [
            {"role": "system", "content": EVENT_INSTANCE_INFERENCE_SYSTEM_PROMPT.strip()},
            {
                "role": "user",
                "content": (
                    "请仅输出可直接被 json.loads 解析的 JSON 对象，不要输出 markdown。\n"
                    f"输出前请自检：items 长度必须等于 {len(normalized_events)}，record_key 集合必须与输入 event_items 完全一致。\n"
                    "输入如下：\n"
                    + payload_json
                ),
            },
        ],
        "temperature": 0.0,
        "max_tokens": completion_max_tokens,
        "stream": False,
    }
    url = f"{llm_config['base_url'].rstrip('/')}/chat/completions"
    headers = {
        "Authorization": f"Bearer {llm_config['api_key']}",
        "Content-Type": "application/json",
    }
    try:
        with httpx.Client(timeout=httpx.Timeout(120.0, connect=20.0, read=120.0, write=20.0)) as client:
            resp = client.post(url, headers=headers, json=body)
    except Exception as exc:
        elapsed = round(time.perf_counter() - started_at, 3)
        logger.error("event_instance_llm: request failed ws=%s elapsed=%ss error=%s", ws_id, elapsed, exc)
        raise RuntimeError(f"Event instance inference request failed: {exc}") from exc

    elapsed = round(time.perf_counter() - started_at, 3)
    logger.warning("event_instance_llm: response ws=%s status=%s elapsed=%ss", ws_id, resp.status_code, elapsed)
    if resp.status_code >= 400:
        detail = _to_text(resp.text)[:600]
        raise RuntimeError(f"Event instance inference failed: {resp.status_code} {detail}")

    data = resp.json()
    content = (
        data.get("choices", [{}])[0]
        .get("message", {})
        .get("content", "")
    )
    parsed = _parse_llm_json(content)
    if not parsed:
        raise RuntimeError("Event instance inference output is not valid JSON")

    def _collect_candidate_instances(raw_instances: Any) -> list[tuple[str, str]]:
        candidates: list[tuple[str, str]] = []
        if isinstance(raw_instances, list):
            for row in raw_instances:
                if not isinstance(row, dict):
                    continue
                entity_type = _sanitize_technical_name(
                    row.get("entity_type")
                    or row.get("entity")
                    or row.get("target_class")
                    or row.get("target_entity")
                ) or _to_text(
                    row.get("entity_type")
                    or row.get("entity")
                    or row.get("target_class")
                    or row.get("target_entity")
                )
                instance_value = _normalize_instrument_pair_value(
                    row.get("instance")
                    or row.get("value")
                    or row.get("target_instance")
                    or row.get("target")
                )
                if entity_type and instance_value:
                    candidates.append((entity_type, instance_value))
                    continue
                for raw_key, raw_value in row.items():
                    entity_key = _sanitize_technical_name(raw_key) or _to_text(raw_key)
                    if entity_key.casefold() in {
                        "entity_type",
                        "entity",
                        "target_class",
                        "target_entity",
                        "instance",
                        "value",
                        "target_instance",
                        "target",
                        "name",
                        "text",
                    }:
                        continue
                    value_text = _normalize_instrument_pair_value(raw_value)
                    if entity_key and value_text:
                        candidates.append((entity_key, value_text))
        if not candidates:
            for mapped in _normalize_instance_map_list(raw_instances):
                if not isinstance(mapped, dict):
                    continue
                for raw_key, raw_value in mapped.items():
                    key = _sanitize_technical_name(raw_key) or _to_text(raw_key)
                    value = _normalize_instrument_pair_value(raw_value)
                    if key and value:
                        candidates.append((key, value))
        return candidates

    items = parsed.get("items") if isinstance(parsed.get("items"), list) else []
    result: dict[str, list[dict[str, str]]] = {}
    event_context_by_key: dict[str, dict[str, Any]] = {
        _to_text(item.get("record_key")): item
        for item in normalized_events
        if isinstance(item, dict) and _to_text(item.get("record_key"))
    }
    sql_connection_context_by_key: dict[int, dict[str, Any]] = {}
    entity_sql_meta_by_key: dict[str, dict[str, Any]] = {}
    try:
        sql_connection_context_by_key, entity_sql_meta_by_key = _build_entity_sql_validation_context(
            ws_id=ws_id,
            entity_by_key=entity_by_key,
        )
    except Exception as exc:
        logger.warning("event_instance_llm: build sql validation context failed ws=%s error=%s", ws_id, exc)
    sql_exists_cache: dict[tuple[str, str], bool] = {}
    sql_connection_handles = _open_entity_sql_validation_connections(sql_connection_context_by_key)
    try:
        for item in items:
            if not isinstance(item, dict):
                continue
            record_key = _to_text(item.get("record_key"))
            if not record_key:
                continue
            raw_instances = item.get("instances")
            valid_maps: list[dict[str, str]] = []
            valid_seen: set[str] = set()
            for entity_type, instance_value in _collect_candidate_instances(raw_instances):
                entity_key = entity_alias_to_key.get(_normalize_lookup_key(entity_type))
                if not entity_key:
                    continue
                entity_row = entity_by_key.get(entity_key) if isinstance(entity_by_key.get(entity_key), dict) else {}
                if not entity_row:
                    continue
                normalized_value = _normalize_instrument_pair_value(instance_value)
                if not normalized_value or _is_low_signal_instrument_instance_value(normalized_value):
                    continue
                table_meta = entity_sql_meta_by_key.get(entity_key) if isinstance(entity_sql_meta_by_key.get(entity_key), dict) else {}
                if not _entity_value_exists_in_sql_fields(
                    ws_id=ws_id,
                    table_meta=table_meta,
                    candidate_value=normalized_value,
                    cache=sql_exists_cache,
                    connection_handles=sql_connection_handles,
                ):
                    continue
                event_context = event_context_by_key.get(record_key, {})
                if not _is_instance_value_grounded_in_event_context(normalized_value, event_context):
                    continue
                resolved_entity_type = _to_text(entity_row.get("entity_name")) or (_sanitize_technical_name(entity_type) or _to_text(entity_type))
                if not resolved_entity_type:
                    continue
                mapped = {resolved_entity_type: normalized_value}
                marker = json.dumps(mapped, ensure_ascii=False, sort_keys=True)
                if marker in valid_seen:
                    continue
                valid_seen.add(marker)
                valid_maps.append(mapped)
                if len(valid_maps) >= 60:
                    break
            result[record_key] = valid_maps
    finally:
        _close_entity_sql_validation_connections(sql_connection_handles)

    for candidate in normalized_events:
        key = _to_text(candidate.get("record_key"))
        if key and key not in result:
            result[key] = []
    return result


def _infer_entity_zh_names_with_llm(
    *,
    user_id: int | None = None,
    ws_id: int,
    competency_questions: list[Any],
    selected_files: list[dict[str, Any]],
    candidates: list[dict[str, Any]],
) -> dict[str, str]:
    llm_config = _require_current_llm_config(user_id)

    normalized_candidates: list[dict[str, Any]] = []
    seen = set()
    for item in candidates:
        if not isinstance(item, dict):
            continue
        key = _to_text(item.get("key"))
        if not key or key in seen:
            continue
        seen.add(key)
        normalized_candidates.append(
            {
                "key": key,
                "technical_name": _to_text(item.get("technical_name")),
                "source_table": _to_text(item.get("source_table")),
                "field_names": _normalize_str_list(item.get("field_names"))[:40],
                "hints": _normalize_str_list(item.get("hints"))[:8],
            }
        )
        if len(normalized_candidates) >= 220:
            break

    if not normalized_candidates:
        return {}

    docs_summary: list[dict[str, str]] = []
    for file_item in selected_files[:8]:
        if not isinstance(file_item, dict):
            continue
        docs_summary.append(
            {
                "file_id": str(file_item.get("id")),
                "file_name": _to_text(file_item.get("name")),
            }
        )

    payload = {
        "workspace_id": ws_id,
        "competency_questions": _normalize_competency_context_items(competency_questions, limit=30),
        "docs_summary": docs_summary,
        "entities": normalized_candidates,
    }
    payload_json = json.dumps(payload, ensure_ascii=False)
    requested_completion_max_tokens = max(
        1800,
        min(
            EXECUTION_MODELING_LLM_MAX_TOKENS,
            700 + len(normalized_candidates) * 72,
        ),
    )
    completion_max_tokens = _resolve_execution_modeling_max_tokens(requested_completion_max_tokens)
    if completion_max_tokens != requested_completion_max_tokens:
        logger.warning(
            "entity_zh_name_llm: max_tokens clamped ws=%s requested=%s effective=%s",
            ws_id,
            requested_completion_max_tokens,
            completion_max_tokens,
        )
    logger.warning(
        "entity_zh_name_llm: start ws=%s candidates=%s docs=%s prompt_chars=%s prompt_tokens_est=%s max_tokens=%s",
        ws_id,
        len(normalized_candidates),
        len(docs_summary),
        len(payload_json),
        _estimate_token_count(payload_json),
        completion_max_tokens,
    )
    started_at = time.perf_counter()
    body = {
        "model": llm_config["model_name"],
        "messages": [
            {"role": "system", "content": ENTITY_ZH_NAME_INFERENCE_SYSTEM_PROMPT.strip()},
            {
                "role": "user",
                "content": (
                    "请严格遵守系统约束生成中文名。"
                    "再次强调：只输出可直接被 json.loads 解析的 JSON 对象，禁止输出 ```json 代码块。\n"
                    f"输出前请自检：items 长度必须等于 {len(normalized_candidates)}，且 key 集合与输入 entities 完全一致。\n"
                    "输入如下：\n"
                    + payload_json
                ),
            },
        ],
        "temperature": 0.0,
        "max_tokens": completion_max_tokens,
        "stream": False,
    }
    url = f"{llm_config['base_url'].rstrip('/')}/chat/completions"
    headers = {
        "Authorization": f"Bearer {llm_config['api_key']}",
        "Content-Type": "application/json",
    }

    try:
        with httpx.Client(timeout=httpx.Timeout(120.0, connect=20.0, read=120.0, write=20.0)) as client:
            resp = client.post(url, headers=headers, json=body)
    except Exception as exc:
        elapsed = round(time.perf_counter() - started_at, 3)
        logger.error("entity_zh_name_llm: request failed ws=%s elapsed=%ss error=%s", ws_id, elapsed, exc)
        raise RuntimeError(f"Entity zh-name inference request failed: {exc}") from exc

    elapsed = round(time.perf_counter() - started_at, 3)
    logger.warning("entity_zh_name_llm: response ws=%s status=%s elapsed=%ss", ws_id, resp.status_code, elapsed)
    if resp.status_code >= 400:
        detail = _to_text(resp.text)[:600]
        raise RuntimeError(f"Entity zh-name inference failed: {resp.status_code} {detail}")

    data = resp.json()
    content = (
        data.get("choices", [{}])[0]
        .get("message", {})
        .get("content", "")
    )
    logger.warning(
        "entity_zh_name_llm: parsed ws=%s response_chars=%s response_tokens_est=%s",
        ws_id,
        len(_to_text(content)),
        _estimate_token_count(_to_text(content)),
    )
    parsed = _parse_llm_json(content)
    if not parsed:
        raise RuntimeError("Entity zh-name inference output is not valid JSON")

    items = parsed.get("items") if isinstance(parsed.get("items"), list) else []
    result: dict[str, str] = {}
    for item in items:
        if not isinstance(item, dict):
            continue
        key = _to_text(item.get("key"))
        zh_name = _sanitize_zh_display_name(item.get("zh_name"))
        if not key or not zh_name:
            continue
        if not _contains_chinese(zh_name):
            continue
        if _is_generic_entity_zh_name(zh_name):
            continue
        result[key] = zh_name
    return result


def _normalize_relation_semantic_family(value: Any) -> str:
    text_value = _to_text(value)
    if text_value in RDF_RDFS_OWL2_REL_FAMILIES:
        return text_value
    normalized = text_value.replace(" ", "").replace("_", "").lower()
    alias_map = {
        "rdfproperty": "rdf:Property",
        "rdf:property": "rdf:Property",
        "rdfproperty": "rdf:Property",
        "rdfssubclassof": "rdfs:subClassOf",
        "rdfs:subclassof": "rdfs:subClassOf",
        "rdfssubpropertyof": "rdfs:subPropertyOf",
        "rdfs:subpropertyof": "rdfs:subPropertyOf",
        "rdfsdomain": "rdfs:domain",
        "rdfsrange": "rdfs:range",
        "owlobjectproperty": "owl:ObjectProperty",
        "owl:objectproperty": "owl:ObjectProperty",
        "owldatatypeproperty": "owl:DatatypeProperty",
        "owl:datatypeproperty": "owl:DatatypeProperty",
        "owltransitiveproperty": "owl:TransitiveProperty",
        "owlsymmetricproperty": "owl:SymmetricProperty",
        "owlasymmetricproperty": "owl:AsymmetricProperty",
        "owlfunctionalproperty": "owl:FunctionalProperty",
        "owlinversefunctionalproperty": "owl:InverseFunctionalProperty",
        "owlinverseof": "owl:inverseOf",
        "owl:inverseof": "owl:inverseOf",
        "owlequivalentproperty": "owl:equivalentProperty",
        "owlequivalentclass": "owl:equivalentClass",
        "owldisjointwith": "owl:disjointWith",
        "owlsameas": "owl:sameAs",
        "owldifferentfrom": "owl:differentFrom",
        "customobjectproperty": "custom:ObjectProperty",
        "custom:objectproperty": "custom:ObjectProperty",
    }
    return alias_map.get(normalized, "owl:ObjectProperty")


def _build_relation_zh_name(rel_type: str, fallback_value: Any = "") -> str:
    fallback_text = _sanitize_zh_display_name(fallback_value)
    if fallback_text and _contains_chinese(fallback_text):
        return fallback_text
    rel_text = _sanitize_zh_display_name(rel_type)
    if rel_text and _contains_chinese(rel_text):
        return rel_text
    return fallback_text or "关联"


def _safe_int(value: Any, default: int = 0) -> int:
    try:
        return int(value)
    except Exception:
        return int(default)


def _estimate_token_count(text: str) -> int:
    value = _to_text(text)
    if not value:
        return 0
    cjk_chars = len(re.findall(r"[一-龥]", value))
    other_chars = max(0, len(value) - cjk_chars)
    return int(cjk_chars * 1.1 + other_chars / 4)


def _call_execution_modeling_extractor_llm(
    *,
    user_id: int | None = None,
    ws_id: int,
    competency_questions: list[Any],
    selected_tables: list[str],
    selected_files: list[dict[str, Any]],
    history_sql_queries: list[dict[str, Any]],
    table_sources: list[dict[str, Any]] | None = None,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], dict[str, Any]]:
    llm_config = _require_current_llm_config(user_id)

    table_set = {_normalize_lookup_key(table): table for table in selected_tables if _to_text(table)}

    structured_tables: list[dict[str, Any]] = []
    table_sources_by_name: dict[str, dict[str, Any]] = {}
    for item in (table_sources if isinstance(table_sources, list) else []):
        if not isinstance(item, dict):
            continue
        table_name = _to_text(item.get("table_name"))
        if not table_name:
            continue
        table_sources_by_name[table_name] = item

    for table_name in selected_tables:
        table_text = _to_text(table_name)
        if not table_text:
            continue
        source_item = table_sources_by_name.get(table_text) or {}
        fields_raw = source_item.get("related_fields") if isinstance(source_item.get("related_fields"), list) else []
        normalized_fields: list[dict[str, str]] = []
        field_names: list[str] = []
        for field in fields_raw[:120]:
            if isinstance(field, dict):
                field_name = _to_text(field.get("field_name"))
                sample_value = _to_text(field.get("sample_value"))
            else:
                field_name = _to_text(field)
                sample_value = ""
            if field_name:
                field_names.append(field_name)
                normalized_fields.append(
                    {
                        "field_name": field_name,
                        "sample_value": sample_value,
                    }
                )
        structured_tables.append(
            {
                "table_name": table_text,
                "field_names": list(dict.fromkeys(field_names))[:120],
                "fields": normalized_fields[:120],
            }
        )

    markdown_docs: list[dict[str, Any]] = []
    selected_doc_name_by_id: dict[str, str] = {}
    max_doc_chars = 4200
    for file_item in selected_files:
        if not isinstance(file_item, dict):
            continue
        doc_id = str(file_item.get("id"))
        doc_title_raw = _to_text(file_item.get("name"))
        doc_title = _sanitize_technical_name(doc_title_raw) or doc_title_raw
        content_raw = _to_text(file_item.get("content"))
        content_compact = re.sub(r"\s+", " ", content_raw).strip()
        content_excerpt = content_compact[:max_doc_chars]
        if len(content_compact) > max_doc_chars:
            content_excerpt = content_excerpt.rstrip() + " ..."
        entity_hints, relation_hints = _extract_doc_entities_and_relations(content_raw)
        event_hints = _extract_doc_event_candidates(content_raw)
        if doc_title:
            selected_doc_name_by_id[doc_id] = doc_title
        markdown_docs.append(
            {
                "doc_id": doc_id,
                "title": doc_title,
                "content_excerpt": content_excerpt,
                "entity_hints": entity_hints[:14],
                "relation_hints": relation_hints[:10],
                "event_hints": event_hints[:10],
            }
        )

    class_catalog_raw: list[dict[str, Any]] = []
    for table_name in structured_tables:
        table_text = _to_text(table_name.get("table_name"))
        if not table_text:
            continue
        class_catalog_raw.append(
            {
                "technical_name": table_text,
                "source_type": "structured",
                "source_ref": table_text,
                "field_names": _normalize_str_list(table_name.get("field_names"))[:120],
            }
        )

    for table_name in selected_tables:
        table_text = _to_text(table_name)
        if not table_text:
            continue
        if not any(_normalize_lookup_key(table_text) == _normalize_lookup_key(item.get("technical_name")) for item in class_catalog_raw):
            class_catalog_raw.append(
                {
                    "technical_name": table_text,
                    "source_type": "structured",
                    "source_ref": table_text,
                    "field_names": [],
                }
            )

    class_catalog: list[dict[str, Any]] = []
    seen_class_catalog = set()
    for item in class_catalog_raw:
        technical_name = _to_text(item.get("technical_name"))
        source_type = _normalize_source_type(item.get("source_type")) or "unstructured"
        source_ref = _to_text(item.get("source_ref"))
        if not technical_name:
            continue
        dedupe_key = _normalize_lookup_key(technical_name) or technical_name.lower()
        if dedupe_key in seen_class_catalog:
            continue
        seen_class_catalog.add(dedupe_key)
        class_catalog.append(
            {
                "technical_name": technical_name,
                "source_type": source_type,
                "source_ref": source_ref,
                "field_names": _normalize_str_list(item.get("field_names"))[:120],
            }
        )

    user_payload = {
        "workspace_id": ws_id,
        "tables": selected_tables,
        "structured_tables": structured_tables,
        "competency_questions": _normalize_competency_context_items(competency_questions),
        "markdown_docs": markdown_docs,
        "class_catalog": class_catalog,
        "history_sql_queries": history_sql_queries,
    }
    url = f"{llm_config['base_url'].rstrip('/')}/chat/completions"
    headers = {
        "Authorization": f"Bearer {llm_config['api_key']}",
        "Content-Type": "application/json",
    }

    def _repair_json_with_llm(raw_text: str, *, stage: str) -> tuple[dict[str, Any] | None, dict[str, Any]]:
        source_text = _to_text(raw_text)
        if not source_text:
            return None, {"stage": stage, "enabled": False}

        max_input_chars = 16000
        repair_input = source_text[:max_input_chars]
        truncated = len(source_text) > max_input_chars
        repair_prompt = (
            "请将下面文本修复为严格合法的 JSON 对象，并仅输出 JSON 本体（禁止 markdown、解释、注释）。\n"
            "要求：\n"
            "1) 顶层必须是对象；\n"
            "2) 尽量保留原始语义与字段；\n"
            "3) 若缺失关键键，请补空结构：classes/relations/events/entity_constraints/alignment_notes/conflicts/notes。\n"
            "待修复文本如下：\n"
            + repair_input
        )
        requested_repair_max_tokens = EXECUTION_MODELING_JSON_REPAIR_MAX_TOKENS
        repair_max_tokens = _resolve_execution_modeling_max_tokens(requested_repair_max_tokens)
        if repair_max_tokens != requested_repair_max_tokens:
            logger.warning(
                "execution_modeling_llm: json-repair max_tokens clamped ws=%s stage=%s requested=%s effective=%s",
                ws_id,
                stage,
                requested_repair_max_tokens,
                repair_max_tokens,
            )
        started_at = time.perf_counter()
        body = {
            "model": llm_config["model_name"],
            "messages": [
                {"role": "system", "content": "你是 JSON 修复器。你的输出必须是严格 JSON。"},
                {"role": "user", "content": repair_prompt},
            ],
            "temperature": 0.0,
            "max_tokens": repair_max_tokens,
            "stream": False,
        }
        try:
            with httpx.Client(timeout=None) as client:
                resp = client.post(url, headers=headers, json=body)
        except Exception as exc:
            elapsed = round(time.perf_counter() - started_at, 3)
            logger.error(
                "execution_modeling_llm: json-repair request failed ws=%s stage=%s elapsed=%ss error=%s",
                ws_id,
                stage,
                elapsed,
                exc,
            )
            return None, {
                "stage": stage,
                "enabled": True,
                "error": _to_text(exc),
                "elapsed_s": elapsed,
                "input_chars": len(repair_input),
                "input_truncated": truncated,
                "max_tokens": repair_max_tokens,
            }

        elapsed = round(time.perf_counter() - started_at, 3)
        if resp.status_code >= 400:
            detail = _to_text(resp.text)[:400]
            logger.error(
                "execution_modeling_llm: json-repair response failed ws=%s stage=%s status=%s elapsed=%ss detail=%s",
                ws_id,
                stage,
                resp.status_code,
                elapsed,
                detail,
            )
            return None, {
                "stage": stage,
                "enabled": True,
                "status_code": int(resp.status_code),
                "error": detail,
                "elapsed_s": elapsed,
                "input_chars": len(repair_input),
                "input_truncated": truncated,
                "max_tokens": repair_max_tokens,
            }

        data = resp.json()
        repaired_text = (
            data.get("choices", [{}])[0]
            .get("message", {})
            .get("content", "")
        )
        parsed = _parse_llm_json(_to_text(repaired_text))
        meta = {
            "stage": stage,
            "enabled": True,
            "status_code": int(resp.status_code),
            "max_tokens": repair_max_tokens,
            "elapsed_s": elapsed,
            "input_chars": len(repair_input),
            "input_truncated": truncated,
            "response_chars": len(_to_text(repaired_text)),
            "response_tokens_est": _estimate_token_count(_to_text(repaired_text)),
            "success": bool(parsed),
        }
        if parsed is None:
            logger.error(
                "execution_modeling_llm: json-repair parse failed ws=%s stage=%s response_chars=%s",
                ws_id,
                stage,
                len(_to_text(repaired_text)),
            )
        return parsed, meta

    def _request_llm(
        payload_obj: dict[str, Any],
        *,
        stage: str,
    ) -> tuple[dict[str, Any], dict[str, Any]]:
        configured_max_tokens = EXECUTION_MODELING_LLM_MAX_TOKENS
        requested_max_tokens = _resolve_execution_modeling_max_tokens(configured_max_tokens)
        if requested_max_tokens != configured_max_tokens:
            logger.warning(
                "execution_modeling_llm: max_tokens clamped ws=%s stage=%s configured=%s effective=%s",
                ws_id,
                stage,
                configured_max_tokens,
                requested_max_tokens,
            )
        payload_json = json.dumps(payload_obj, ensure_ascii=False)
        user_prompt = (
            "请严格按系统约束完成关系抽取，并只输出 JSON。\n"
            "输入如下：\n"
            + payload_json
        )
        prompt_chars = len(user_prompt)
        prompt_tokens_est = _estimate_token_count(user_prompt)
        sql_count = len(payload_obj.get("history_sql_queries") if isinstance(payload_obj.get("history_sql_queries"), list) else [])
        logger.warning(
            "execution_modeling_llm: start ws=%s stage=%s tables=%s docs=%s classes=%s sql=%s prompt_chars=%s prompt_tokens_est=%s max_tokens=%s timeout=none",
            ws_id,
            stage,
            len(selected_tables),
            len(selected_files),
            len(class_catalog),
            sql_count,
            prompt_chars,
            prompt_tokens_est,
            requested_max_tokens,
        )
        started_at = time.perf_counter()
        body = {
            "model": llm_config["model_name"],
            "messages": [
                {"role": "system", "content": EXECUTION_MODELING_EXTRACTOR_SYSTEM_PROMPT.strip()},
                {"role": "user", "content": user_prompt},
            ],
            "temperature": 0.1,
            "max_tokens": requested_max_tokens,
            "stream": False,
        }
        effective_max_tokens = requested_max_tokens
        try:
            with httpx.Client(timeout=None) as client:
                resp = client.post(url, headers=headers, json=body)
        except Exception as exc:
            elapsed = round(time.perf_counter() - started_at, 3)
            logger.error(
                "execution_modeling_llm: request failed ws=%s stage=%s elapsed=%ss error=%s",
                ws_id,
                stage,
                elapsed,
                exc,
            )
            raise RuntimeError(f"LLM request failed: {exc}") from exc

        elapsed = round(time.perf_counter() - started_at, 3)
        logger.warning(
            "execution_modeling_llm: response ws=%s stage=%s status=%s elapsed=%ss",
            ws_id,
            stage,
            resp.status_code,
            elapsed,
        )
        if resp.status_code >= 400:
            detail = _to_text(resp.text)[:600]
            lower_detail = detail.lower()
            fallback_max_tokens = max(2048, min(4096, requested_max_tokens))
            if (
                resp.status_code == 400
                and requested_max_tokens != fallback_max_tokens
                and ("max_tokens" in lower_detail or "maximum" in lower_detail or "too many tokens" in lower_detail)
            ):
                logger.warning(
                    "execution_modeling_llm: retry with lower max_tokens ws=%s stage=%s requested=%s fallback=%s detail=%s",
                    ws_id,
                    stage,
                    requested_max_tokens,
                    fallback_max_tokens,
                    detail,
                )
                body["max_tokens"] = fallback_max_tokens
                effective_max_tokens = fallback_max_tokens
                retry_started_at = time.perf_counter()
                try:
                    with httpx.Client(timeout=None) as client:
                        resp = client.post(url, headers=headers, json=body)
                except Exception as retry_exc:
                    raise RuntimeError(f"LLM request retry failed: {retry_exc}") from retry_exc
                retry_elapsed = round(time.perf_counter() - retry_started_at, 3)
                logger.warning(
                    "execution_modeling_llm: retry response ws=%s stage=%s status=%s elapsed=%ss",
                    ws_id,
                    stage,
                    resp.status_code,
                    retry_elapsed,
                )
                if resp.status_code >= 400:
                    detail = _to_text(resp.text)[:600]
                    raise RuntimeError(f"LLM request failed[{stage}]: {resp.status_code} {detail}")
            else:
                raise RuntimeError(f"LLM request failed[{stage}]: {resp.status_code} {detail}")

        data = resp.json()
        content = (
            data.get("choices", [{}])[0]
            .get("message", {})
            .get("content", "")
        )
        response_text = _to_text(content)
        logger.warning(
            "execution_modeling_llm: parsed ws=%s stage=%s response_chars=%s response_tokens_est=%s",
            ws_id,
            stage,
            len(response_text),
            _estimate_token_count(response_text),
        )
        parsed = _parse_llm_json(response_text)
        request_meta = {
            "stage": stage,
            "timeout_s": None,
            "max_tokens": effective_max_tokens,
            "prompt_chars": prompt_chars,
            "prompt_tokens_est": prompt_tokens_est,
            "response_chars": len(response_text),
            "response_tokens_est": _estimate_token_count(response_text),
            "history_sql_query_count": sql_count,
        }
        if parsed:
            return parsed, request_meta

        logger.warning(
            "execution_modeling_llm: invalid json ws=%s stage=%s preview=%s",
            ws_id,
            stage,
            response_text[:220],
        )
        repaired, repair_meta = _repair_json_with_llm(response_text, stage=stage)
        if repaired:
            request_meta["json_repaired"] = True
            request_meta["repair"] = repair_meta
            return repaired, request_meta

        request_meta["json_repaired"] = False
        request_meta["repair"] = repair_meta
        raise RuntimeError(f"LLM extraction response is not valid JSON[{stage}]")

    request_metadata: dict[str, Any] = {}
    try:
        parsed, request_metadata = _request_llm(
            user_payload,
            stage="full_context",
        )
    except Exception as first_exc:
        reduced_history_sql_queries = history_sql_queries[:18]
        fallback_payload = dict(user_payload)
        fallback_payload["history_sql_queries"] = reduced_history_sql_queries
        logger.warning(
            "execution_modeling_llm: fallback ws=%s reason=%s reduced_sql=%s",
            ws_id,
            _to_text(first_exc),
            len(reduced_history_sql_queries),
        )
        parsed, request_metadata = _request_llm(
            fallback_payload,
            stage="fallback_reduced_sql",
        )
        request_metadata["fallback_reason"] = _to_text(first_exc)

    raw_classes = parsed.get("classes") if isinstance(parsed.get("classes"), list) else []
    raw_relations = parsed.get("relations") if isinstance(parsed.get("relations"), list) else []
    raw_events = parsed.get("events") if isinstance(parsed.get("events"), list) else []
    raw_reification = parsed.get("reification") if isinstance(parsed.get("reification"), list) else []
    raw_entity_constraints = parsed.get("entity_constraints") if isinstance(parsed.get("entity_constraints"), list) else []
    raw_alignment_notes = parsed.get("alignment_notes") if isinstance(parsed.get("alignment_notes"), list) else []
    raw_conflicts = parsed.get("conflicts") if isinstance(parsed.get("conflicts"), list) else []
    raw_notes = _normalize_str_list(parsed.get("notes"))

    event_relations: list[dict[str, Any]] = []
    for event_item in raw_events:
        if not isinstance(event_item, dict):
            continue
        event_semantics = _derive_event_semantics(
            action_text=event_item.get("action"),
            event_label=(
                event_item.get("event_zh_name")
                or event_item.get("event_name")
                or event_item.get("event_label")
            ),
            event_nature=event_item.get("event_nature"),
        )
        event_nature = _to_text(event_semantics.get("event_nature")) or "event"
        event_action = _to_text(event_semantics.get("action"))
        event_label = _to_text(event_semantics.get("event_label"))
        event_class_raw = _to_text(
            event_item.get("event_class")
            or event_item.get("event_type")
            or event_item.get("event_name")
            or event_semantics.get("event_class")
        )
        event_class = _sanitize_technical_name(event_class_raw) or event_class_raw
        if not event_class:
            continue

        event_doc_id = _to_text(event_item.get("source_doc_id"))
        support_obj = event_item.get("support") if isinstance(event_item.get("support"), dict) else {}
        if not event_doc_id:
            evidence_raw = support_obj.get("evidence") if isinstance(support_obj.get("evidence"), list) else []
            for ev in evidence_raw:
                if isinstance(ev, dict):
                    candidate_doc_id = _to_text(ev.get("doc_id"))
                    if candidate_doc_id:
                        event_doc_id = candidate_doc_id
                        break

        raw_classes.append(
            {
                "name": event_class,
                "zh_name": _sanitize_zh_display_name(event_item.get("event_zh_name")),
                "source_type": "unstructured",
                "source_doc_id": event_doc_id,
                "aliases": [event_class, _to_text(event_item.get("event_name")), event_label, event_action],
                "event_nature": event_nature,
            }
        )

        participants = event_item.get("participants") if isinstance(event_item.get("participants"), list) else []
        for participant in participants:
            if not isinstance(participant, dict):
                continue
            target_raw = _to_text(
                participant.get("target_class")
                or participant.get("class")
                or participant.get("entity")
            )
            target_class = _sanitize_technical_name(target_raw) or target_raw
            if not target_class:
                continue

            if _normalize_lookup_key(target_class) not in table_set:
                raw_classes.append(
                    {
                        "name": target_class,
                        "zh_name": _sanitize_zh_display_name(participant.get("target_zh_name")),
                        "source_type": "unstructured",
                        "source_doc_id": event_doc_id,
                        "aliases": [target_class],
                    }
                )

            role_text = _to_text(participant.get("role"))
            role_rel = _normalize_event_role_relation_type(role_text)
            role_zh = _sanitize_zh_display_name(participant.get("role_zh_name") or role_text)
            event_relations.append(
                {
                    "key": f"{event_class}#{role_rel}#{target_class}",
                    "name": role_rel,
                    "zh_name": role_zh or _build_relation_zh_name(role_rel),
                    "action": "",
                    "relation_semantics": "role",
                    "is_action": False,
                    "relation_family": "owl:ObjectProperty",
                    "domain": event_class,
                    "range": target_class,
                    "cardinality": "unknown",
                    "definition": _to_text(event_item.get("event_zh_name") or event_item.get("event_name") or event_label),
                    "support": support_obj,
                    "confidence": _clamp_confidence(event_item.get("confidence"), 0.65),
                    "event_nature": event_nature,
                }
            )
    if event_relations:
        raw_relations.extend(event_relations)

    class_by_source: dict[str, dict[str, Any]] = {}
    catalog_by_key: dict[str, dict[str, Any]] = {}
    table_fields_by_name: dict[str, list[str]] = {}
    for item in class_catalog:
        technical_name = _to_text(item.get("technical_name"))
        if not technical_name:
            continue
        key = _normalize_lookup_key(technical_name) or technical_name.lower()
        catalog_by_key[key] = item
        table_fields_by_name[technical_name] = _normalize_str_list(item.get("field_names"))[:120]

    doc_id_set = {str(item.get("id")) for item in selected_files if isinstance(item, dict)}
    doc_name_lookup = {
        _normalize_lookup_key(name): doc_id
        for doc_id, name in selected_doc_name_by_id.items()
        if _normalize_lookup_key(name)
    }

    for item in raw_classes:
        if not isinstance(item, dict):
            continue
        source_table_raw = _sanitize_technical_name(item.get("source_table")) or _to_text(item.get("source_table"))
        source_tables_raw = item.get("source_tables") if isinstance(item.get("source_tables"), list) else []
        source_tables = [
            _sanitize_technical_name(table_name) or _to_text(table_name)
            for table_name in source_tables_raw
            if _sanitize_technical_name(table_name) or _to_text(table_name)
        ]
        source_doc_id_raw = _to_text(item.get("source_doc_id") or item.get("doc_id"))
        source_doc_name_raw = _to_text(item.get("source_doc_name") or item.get("source_name"))
        class_name_raw = _sanitize_technical_name(item.get("name")) or _to_text(item.get("name"))
        class_kind = _to_text(item.get("class_kind")).lower()
        source_fields = _normalize_str_list(item.get("source_fields"))[:120]
        source_type = _normalize_source_type(item.get("source_type"))
        if not source_type:
            source_type = "structured" if (source_table_raw or source_tables) else "unstructured"

        source_obj: dict[str, Any] | None = None
        technical_name = ""
        source_ref = ""
        source_refs: list[str] = []
        field_names: list[str] = []

        if source_type == "structured":
            candidate_tables = list(dict.fromkeys([table for table in [source_table_raw] + source_tables if table]))
            candidate_keys = [
                *[_normalize_lookup_key(table_name) for table_name in candidate_tables],
                _normalize_lookup_key(source_doc_name_raw),
                _normalize_lookup_key(class_name_raw),
            ]
            for key in candidate_keys:
                if key and key in catalog_by_key:
                    source_obj = catalog_by_key[key]
                    break
            if source_obj is not None:
                source_ref = _to_text(source_obj.get("source_ref")) or _to_text(source_obj.get("technical_name"))
                field_names.extend(_normalize_str_list(source_obj.get("field_names")))
            if not source_ref:
                for table_name in candidate_tables:
                    table_key = _normalize_lookup_key(table_name)
                    if table_key in table_set:
                        source_ref = _to_text(table_set.get(table_key))
                        break
            if not source_ref:
                source_ref = source_table_raw
            technical_name = class_name_raw or source_ref
            if not technical_name:
                continue
            if source_ref:
                source_refs.append(source_ref)
            for table_name in candidate_tables:
                if table_name and table_name not in source_refs:
                    source_refs.append(table_name)
            if source_ref and source_ref in table_fields_by_name:
                field_names.extend(table_fields_by_name.get(source_ref, []))
            field_names.extend(source_fields)
        else:
            technical_name = class_name_raw
            if not technical_name:
                continue
            if source_doc_id_raw and source_doc_id_raw in doc_id_set:
                source_ref = source_doc_id_raw
            else:
                source_ref = doc_name_lookup.get(_normalize_lookup_key(source_doc_name_raw), "")
            if source_ref:
                source_refs.append(source_ref)

        class_zh_name = _sanitize_zh_display_name(item.get("zh_name"))

        alias_pool = _normalize_str_list(item.get("aliases"))
        for alias in (class_name_raw, source_table_raw, source_doc_name_raw, source_ref):
            if alias and alias not in alias_pool:
                alias_pool.append(alias)
        for table_name in source_tables:
            if table_name and table_name not in alias_pool:
                alias_pool.append(table_name)

        merged_fields = list(dict.fromkeys([field for field in field_names if field]))[:120]
        source_display_name = (
            source_ref
            if source_type == "structured"
            else selected_doc_name_by_id.get(source_ref, technical_name)
        )

        existing_class = class_by_source.get(technical_name)
        if isinstance(existing_class, dict):
            existing_aliases = _normalize_str_list(existing_class.get("aliases"))
            existing_fields = _normalize_str_list(existing_class.get("field_names"))
            existing_refs = _normalize_str_list(existing_class.get("source_refs"))
            existing_class["aliases"] = list(dict.fromkeys(existing_aliases + alias_pool))
            existing_class["field_names"] = list(dict.fromkeys(existing_fields + merged_fields))[:120]
            existing_class["source_refs"] = list(dict.fromkeys(existing_refs + source_refs))
            if source_type == "structured":
                existing_class["source_type"] = "structured"
                if source_ref:
                    existing_class["source_ref"] = source_ref
                    existing_class["source_display_name"] = source_ref
            elif not _to_text(existing_class.get("source_ref")) and source_ref:
                existing_class["source_ref"] = source_ref
                existing_class["source_display_name"] = source_display_name
            if class_zh_name and not _to_text(existing_class.get("zh_name")):
                existing_class["zh_name"] = class_zh_name
            if class_kind and not _to_text(existing_class.get("class_kind")):
                existing_class["class_kind"] = class_kind
            continue

        class_by_source[technical_name] = {
            "name": technical_name,
            "source_type": source_type,
            "source_ref": source_ref,
            "source_refs": source_refs,
            "source_display_name": source_display_name,
            "field_names": merged_fields,
            "aliases": alias_pool,
            "zh_name": class_zh_name,
            "class_kind": class_kind,
        }

    for item in raw_relations:
        if not isinstance(item, dict):
            continue
        source_doc_id_raw = ""
        support = item.get("support") if isinstance(item.get("support"), dict) else {}
        evidence_raw = support.get("evidence") if isinstance(support.get("evidence"), list) else []
        for ev in evidence_raw:
            if isinstance(ev, dict):
                doc_id = _to_text(ev.get("doc_id"))
                if doc_id:
                    source_doc_id_raw = doc_id
                    break
        for candidate in (item.get("domain"), item.get("range")):
            class_name = _sanitize_technical_name(candidate) or _to_text(candidate)
            if not class_name:
                continue
            class_key = _normalize_lookup_key(class_name)
            if class_key in table_set:
                continue
            if class_name in class_by_source:
                continue
            class_by_source[class_name] = {
                "name": class_name,
                "source_type": "unstructured",
                "source_ref": source_doc_id_raw if source_doc_id_raw in doc_id_set else "",
                "source_refs": [source_doc_id_raw] if source_doc_id_raw in doc_id_set else [],
                "source_display_name": selected_doc_name_by_id.get(source_doc_id_raw, class_name),
                "field_names": [],
                "aliases": [],
                "zh_name": "",
                "class_kind": "",
            }

    has_structured_class = any(
        _normalize_source_type(item.get("source_type")) == "structured"
        for item in class_by_source.values()
        if isinstance(item, dict)
    )
    covered_structured_table_keys = {
        _normalize_lookup_key(ref)
        for class_item in class_by_source.values()
        if isinstance(class_item, dict) and _normalize_source_type(class_item.get("source_type")) == "structured"
        for ref in _normalize_str_list(class_item.get("source_refs")) + [_to_text(class_item.get("source_ref"))]
        if _normalize_lookup_key(ref)
    }
    for item in class_catalog:
        technical_name = _to_text(item.get("technical_name"))
        if technical_name in class_by_source:
            continue
        source_type = _normalize_source_type(item.get("source_type")) or "unstructured"
        source_ref = _to_text(item.get("source_ref"))
        source_ref_key = _normalize_lookup_key(source_ref or technical_name)
        if (
            source_type == "structured"
            and has_structured_class
            and source_ref_key
            and source_ref_key in covered_structured_table_keys
        ):
            continue
        class_by_source[technical_name] = {
            "name": technical_name,
            "source_type": source_type,
            "source_ref": source_ref,
            "source_refs": [source_ref] if source_ref else [],
            "source_display_name": source_ref if source_type == "structured" else selected_doc_name_by_id.get(source_ref, technical_name),
            "field_names": _normalize_str_list(item.get("field_names"))[:120],
            "aliases": [],
            "zh_name": "",
            "class_kind": "",
        }

    class_resolver: dict[str, str] = {}

    def _register_class_alias(alias: str, class_name: str):
        key = _normalize_lookup_key(alias)
        if key:
            class_resolver.setdefault(key, class_name)

    for technical_name, info in class_by_source.items():
        class_name = _to_text(info.get("name")) or technical_name
        _register_class_alias(class_name, class_name)
        _register_class_alias(technical_name, class_name)

        source_ref = _to_text(info.get("source_ref"))
        if source_ref:
            _register_class_alias(source_ref, class_name)
        for ref in _normalize_str_list(info.get("source_refs")):
            _register_class_alias(ref, class_name)

        source_display_name = _to_text(info.get("source_display_name"))
        if source_display_name:
            _register_class_alias(source_display_name, class_name)
            source_display_base = source_display_name.rsplit(".", 1)[0]
            if source_display_base:
                _register_class_alias(source_display_base, class_name)

        for alias in _normalize_str_list(info.get("aliases")):
            _register_class_alias(alias, class_name)

        zh_name = _sanitize_zh_display_name(info.get("zh_name"))
        if zh_name:
            _register_class_alias(zh_name, class_name)

    constraints_by_class: dict[str, list[dict[str, Any]]] = {}
    for item in raw_entity_constraints:
        if not isinstance(item, dict):
            continue
        entity_ref = _to_text(item.get("entity") or item.get("class_name") or item.get("target_class"))
        if not entity_ref:
            continue
        resolved_class = ""
        entity_key = _normalize_lookup_key(entity_ref)
        if entity_key in class_resolver:
            resolved_class = _to_text(class_resolver.get(entity_key))
        if not resolved_class:
            candidate_name = _sanitize_technical_name(entity_ref) or entity_ref
            if candidate_name in class_by_source:
                resolved_class = candidate_name
        if not resolved_class:
            continue

        support_obj = item.get("support") if isinstance(item.get("support"), dict) else {}
        evidence_raw = support_obj.get("evidence") if isinstance(support_obj.get("evidence"), list) else []
        evidence: list[dict[str, str]] = []
        for ev in evidence_raw:
            if not isinstance(ev, dict):
                continue
            evidence_doc_id = _to_text(ev.get("doc_id"))
            evidence_quote = _to_text(ev.get("quote"))
            if len(evidence_quote) > 36:
                evidence_quote = evidence_quote[:36]
            if evidence_doc_id or evidence_quote:
                evidence.append({"doc_id": evidence_doc_id, "quote": evidence_quote})
            if len(evidence) >= 3:
                break

        source_doc_id = _to_text(item.get("source_doc_id"))
        if not source_doc_id:
            for ev in evidence:
                candidate_doc_id = _to_text(ev.get("doc_id"))
                if candidate_doc_id:
                    source_doc_id = candidate_doc_id
                    break

        normalized_constraint = {
            "constraint_name": _to_text(item.get("constraint_name") or item.get("name")) or "业务规则",
            "constraint_type": _to_text(item.get("constraint_type") or "other").lower() or "other",
            "description": _to_text(item.get("description") or item.get("rule") or item.get("rule_expression")),
            "rule_expression": _to_text(item.get("rule_expression")),
            "applies_when": _to_text(item.get("applies_when")),
            "action": _sanitize_zh_display_name(item.get("action")) or _to_text(item.get("action")),
            "source_doc_id": source_doc_id,
            "support": {
                "doc_count": _safe_int(support_obj.get("doc_count"), len({ev.get("doc_id") for ev in evidence if _to_text(ev.get("doc_id"))})),
                "mentions": _safe_int(support_obj.get("mentions"), len(evidence)),
                "evidence": evidence,
            },
            "confidence": _clamp_confidence(item.get("confidence"), 0.62),
        }
        constraints_by_class.setdefault(resolved_class, [])
        if len(constraints_by_class[resolved_class]) < 12:
            constraints_by_class[resolved_class].append(normalized_constraint)

    entities: list[dict[str, Any]] = []
    seen_entity_key: set[str] = set()

    def _append_entity(
        *,
        canonical_name: str,
        zh_name: str,
        source_type: str,
        source_name: str,
        source_ref: str,
        aliases: list[str],
        confidence: float,
        status: str = "active",
        extra_attributes: dict[str, Any] | None = None,
    ):
        entity_name = _to_text(canonical_name)
        if not entity_name:
            return
        key = _normalize_lookup_key(entity_name)
        if not key or key in seen_entity_key:
            return
        seen_entity_key.add(key)

        clean_aliases = []
        seen_alias = set()
        for alias in aliases:
            alias_text = _to_text(alias)
            if not alias_text or alias_text == entity_name:
                continue
            alias_key = alias_text.casefold()
            if alias_key in seen_alias:
                continue
            seen_alias.add(alias_key)
            clean_aliases.append(alias_text)

        external_ids: dict[str, str] = {}
        if source_type == "structured":
            external_ids["source_table"] = source_ref or source_name
        elif source_type == "unstructured" and source_ref:
            external_ids["source_doc_id"] = source_ref

        entity_id = _build_entity_id("Concept", entity_name, external_ids)
        safe_zh_name = _sanitize_zh_display_name(zh_name) or entity_name
        attributes = {
            "source_name": source_name,
            "source_type": source_type,
            "source_ref": source_ref,
            "zh_name": safe_zh_name,
        }
        if isinstance(extra_attributes, dict):
            attributes.update(extra_attributes)
        entities.append(
            {
                "entity_id": entity_id,
                "type": "Concept",
                "canonical_name": entity_name,
                "zh_name": safe_zh_name,
                "aliases": clean_aliases,
                "attributes": attributes,
                "external_ids": external_ids,
                "provenance": {
                    "source_type": source_type,
                    "source_name": source_name,
                    "source_path": "",
                    "extractor": "llm_modeling_v1",
                    "timestamp": _now(),
                    "record_id": source_ref if source_type == "unstructured" else "",
                },
                "confidence": _clamp_confidence(confidence, 0.8),
                "status": status,
            }
        )
        _register_class_alias(entity_name, entity_name)
        for alias in clean_aliases:
            _register_class_alias(alias, entity_name)

    ordered_class_names: list[str] = []
    for item in class_catalog:
        technical_name = _to_text(item.get("technical_name"))
        if technical_name and technical_name in class_by_source and technical_name not in ordered_class_names:
            ordered_class_names.append(technical_name)
    for technical_name in sorted(class_by_source.keys(), key=lambda x: _normalize_lookup_key(x) or x.lower()):
        if technical_name not in ordered_class_names:
            ordered_class_names.append(technical_name)

    for technical_name in ordered_class_names:
        class_info = class_by_source.get(technical_name) or {}
        source_type = _normalize_source_type(class_info.get("source_type")) or "unstructured"
        source_ref = _to_text(class_info.get("source_ref"))
        source_name = (
            (source_ref or _to_text(class_info.get("source_display_name")) or technical_name)
            if source_type == "structured"
            else (_to_text(class_info.get("source_display_name")) or technical_name)
        )
        source_refs = _normalize_str_list(class_info.get("source_refs"))
        if source_ref and source_ref not in source_refs:
            source_refs.insert(0, source_ref)
        source_fields = _normalize_str_list(class_info.get("field_names"))[:120]
        class_kind = _to_text(class_info.get("class_kind")).lower()
        class_constraints = constraints_by_class.get(technical_name, [])
        extra_attributes: dict[str, Any] = {
            "source_fields": source_fields,
            "source_tables": source_refs if source_type == "structured" else [],
        }
        if class_kind:
            extra_attributes["class_kind"] = class_kind
        if class_constraints:
            extra_attributes["constraints"] = class_constraints
        aliases = [technical_name]
        aliases.extend(_normalize_str_list(class_info.get("aliases")))
        confidence = 0.92 if source_type == "structured" else 0.82
        _append_entity(
            canonical_name=technical_name,
            zh_name=_sanitize_zh_display_name(class_info.get("zh_name")),
            source_type=source_type,
            source_name=source_name,
            source_ref=source_ref,
            aliases=aliases,
            confidence=confidence,
            status="active",
            extra_attributes=extra_attributes,
        )

    reification_classes: set[str] = set()
    for item in raw_reification:
        if not isinstance(item, dict):
            continue
        assoc_class = _to_text(item.get("assoc_class"))
        if not assoc_class:
            continue
        if not assoc_class.startswith("Assoc"):
            assoc_class = f"Assoc_{assoc_class}"
        reification_classes.add(assoc_class)
    for assoc_class in sorted(reification_classes):
        _append_entity(
            canonical_name=assoc_class,
            zh_name="",
            source_type="unstructured",
            source_name="reification",
            source_ref="",
            aliases=[],
            confidence=0.7,
            status="candidate",
        )

    doc_name_by_id = {str(item.get("id")): _to_text(item.get("name")) for item in selected_files if isinstance(item, dict)}

    def _resolve_class_name(raw_value: Any) -> str:
        value = _to_text(raw_value)
        if not value:
            return ""
        key = _normalize_lookup_key(value)
        if key in class_resolver:
            return class_resolver[key]
        return ""

    def _normalize_support_evidence(support_obj: Any) -> tuple[list[dict[str, str]], int, int, str, str]:
        support = support_obj if isinstance(support_obj, dict) else {}
        evidence_raw = support.get("evidence") if isinstance(support.get("evidence"), list) else []
        evidence: list[dict[str, str]] = []
        seen = set()
        for item in evidence_raw:
            if not isinstance(item, dict):
                continue
            doc_id = _to_text(item.get("doc_id"))
            quote = _to_text(item.get("quote"))
            if len(quote) > 20:
                quote = quote[:20]
            dedupe_key = f"{doc_id}::{quote}"
            if dedupe_key in seen:
                continue
            seen.add(dedupe_key)
            if doc_id or quote:
                evidence.append({"doc_id": doc_id, "quote": quote})
            if len(evidence) >= 3:
                break

        unique_doc_ids = []
        seen_doc = set()
        for item in evidence:
            doc_id = _to_text(item.get("doc_id"))
            if doc_id and doc_id not in seen_doc:
                seen_doc.add(doc_id)
                unique_doc_ids.append(doc_id)

        doc_count = _safe_int(support.get("doc_count"), len(unique_doc_ids))
        if doc_count <= 0 and unique_doc_ids:
            doc_count = len(unique_doc_ids)
        mentions = _safe_int(support.get("mentions"), len(evidence))
        if mentions <= 0 and evidence:
            mentions = len(evidence)

        source_doc_id = unique_doc_ids[0] if unique_doc_ids else ""
        source_name = doc_name_by_id.get(source_doc_id, source_doc_id)
        return evidence, doc_count, mentions, source_doc_id, source_name

    relations: list[dict[str, Any]] = []
    for item in raw_relations:
        if not isinstance(item, dict):
            continue
        domain_name = _resolve_class_name(item.get("domain"))
        range_name = _resolve_class_name(item.get("range"))
        if not domain_name or not range_name or domain_name == range_name:
            continue

        rel_name = _normalize_relation_type(item.get("name"))
        relation_action_raw = (
            _sanitize_zh_display_name(item.get("action"))
            or _to_text(item.get("action"))
        )
        event_nature = _to_text(item.get("event_nature")).lower()
        relation_semantics = _infer_relation_semantics(
            rel_name,
            action=relation_action_raw,
            event_nature=event_nature,
            provided=(
                item.get("relation_semantics")
                or (item.get("attributes") if isinstance(item.get("attributes"), dict) else {}).get("relation_semantics")
            ),
        )
        if relation_semantics == "action":
            relation_semantics = "static"
        relation_action = ""
        relation_zh_name = _build_relation_zh_name(rel_name, item.get("zh_name"))
        relation_family = _normalize_relation_semantic_family(item.get("relation_family"))
        confidence = _clamp_confidence(item.get("confidence"), 0.68)

        evidence, doc_count, mentions, source_doc_id, source_name = _normalize_support_evidence(item.get("support"))
        card = _normalize_execution_cardinality(item.get("cardinality"))
        definition = _to_text(item.get("definition"))
        relation_key = _to_text(item.get("key")) or f"{domain_name}#{rel_name}#{range_name}"

        evidence_text = "；".join(
            [
                f"[{_to_text(ev.get('doc_id'))}] {_to_text(ev.get('quote'))}".strip()
                for ev in evidence
                if _to_text(ev.get("doc_id")) or _to_text(ev.get("quote"))
            ]
        )

        relations.append(
            {
                "relation_id": relation_key,
                "type": rel_name,
                "zh_name": relation_zh_name,
                "relation_family": relation_family,
                "head": domain_name,
                "tail": range_name,
                "directed": True,
                "attributes": {
                    "zh_name": relation_zh_name,
                    "relation_family": relation_family,
                    "cardinality": card,
                    "definition": definition,
                    "support_doc_count": doc_count,
                    "support_mentions": mentions,
                    "relation_semantics": relation_semantics,
                    "is_action": relation_semantics == "action",
                    "action": relation_action,
                },
                "provenance": {
                    "source_type": "unstructured" if source_doc_id else "structured",
                    "source_name": source_name or domain_name,
                    "source_path": f"doc:{source_doc_id}" if source_doc_id else "",
                    "extractor": "llm_modeling_v1",
                    "timestamp": _now(),
                    "record_id": "",
                },
                "relation_semantics": relation_semantics,
                "is_action": relation_semantics == "action",
                "action": relation_action,
                "evidence": evidence_text,
                "confidence": confidence,
            }
        )

    for item in raw_reification:
        if not isinstance(item, dict):
            continue
        assoc_class = _to_text(item.get("assoc_class"))
        if not assoc_class:
            continue
        if not assoc_class.startswith("Assoc"):
            assoc_class = f"Assoc_{assoc_class}"
        left = item.get("left") if isinstance(item.get("left"), dict) else {}
        right = item.get("right") if isinstance(item.get("right"), dict) else {}
        left_class = _resolve_class_name(left.get("class"))
        right_class = _resolve_class_name(right.get("class"))
        if not left_class or not right_class:
            continue

        evidence, _, _, source_doc_id, source_name = _normalize_support_evidence(item.get("support"))
        confidence = _clamp_confidence(item.get("confidence"), 0.62)
        evidence_text = "；".join(
            [
                f"[{_to_text(ev.get('doc_id'))}] {_to_text(ev.get('quote'))}".strip()
                for ev in evidence
                if _to_text(ev.get("doc_id")) or _to_text(ev.get("quote"))
            ]
        )

        left_rel = _normalize_relation_type(left.get("relation") or "has_assoc")
        right_rel = _normalize_relation_type(right.get("relation") or "links_to")
        relations.append(
            {
                "relation_id": f"{left_class}#{left_rel}#{assoc_class}",
                "type": left_rel,
                "zh_name": _build_relation_zh_name(left_rel),
                "relation_family": _normalize_relation_semantic_family("owl:ObjectProperty"),
                "head": left_class,
                "tail": assoc_class,
                "directed": True,
                "attributes": {
                    "reification": True,
                    "zh_name": _build_relation_zh_name(left_rel),
                    "relation_family": _normalize_relation_semantic_family("owl:ObjectProperty"),
                    "relation_semantics": "static",
                    "is_action": False,
                },
                "provenance": {
                    "source_type": "unstructured" if source_doc_id else "structured",
                    "source_name": source_name,
                    "source_path": f"doc:{source_doc_id}" if source_doc_id else "",
                    "extractor": "llm_modeling_v1",
                    "timestamp": _now(),
                    "record_id": "",
                },
                "relation_semantics": "static",
                "is_action": False,
                "evidence": evidence_text,
                "confidence": confidence,
            }
        )
        relations.append(
            {
                "relation_id": f"{assoc_class}#{right_rel}#{right_class}",
                "type": right_rel,
                "zh_name": _build_relation_zh_name(right_rel),
                "relation_family": _normalize_relation_semantic_family("owl:ObjectProperty"),
                "head": assoc_class,
                "tail": right_class,
                "directed": True,
                "attributes": {
                    "reification": True,
                    "zh_name": _build_relation_zh_name(right_rel),
                    "relation_family": _normalize_relation_semantic_family("owl:ObjectProperty"),
                    "relation_semantics": "static",
                    "is_action": False,
                },
                "provenance": {
                    "source_type": "unstructured" if source_doc_id else "structured",
                    "source_name": source_name,
                    "source_path": f"doc:{source_doc_id}" if source_doc_id else "",
                    "extractor": "llm_modeling_v1",
                    "timestamp": _now(),
                    "record_id": "",
                },
                "relation_semantics": "static",
                "is_action": False,
                "evidence": evidence_text,
                "confidence": confidence,
            }
        )

    normalized_classes: list[dict[str, Any]] = []
    for technical_name in ordered_class_names:
        class_info = class_by_source.get(technical_name) or {}
        source_type = _normalize_source_type(class_info.get("source_type")) or "unstructured"
        source_ref = _to_text(class_info.get("source_ref"))
        source_refs = _normalize_str_list(class_info.get("source_refs"))
        if source_ref and source_ref not in source_refs:
            source_refs.insert(0, source_ref)
        normalized_classes.append(
            {
                "name": technical_name,
                "zh_name": _sanitize_zh_display_name(class_info.get("zh_name")),
                "source_type": source_type,
                "class_kind": _to_text(class_info.get("class_kind")).lower(),
                "source_table": source_ref if source_type == "structured" else "",
                "source_tables": source_refs if source_type == "structured" else [],
                "source_fields": _normalize_str_list(class_info.get("field_names"))[:120],
                "source_doc_id": source_ref if source_type == "unstructured" else "",
                "constraints": constraints_by_class.get(technical_name, []),
            }
        )

    metadata = {
        "classes": normalized_classes,
        "relations": raw_relations,
        "events": raw_events,
        "entity_constraints": raw_entity_constraints,
        "constraints_by_class": constraints_by_class,
        "reification": raw_reification,
        "alignment_notes": raw_alignment_notes,
        "conflicts": raw_conflicts,
        "notes": raw_notes,
        "request": request_metadata,
        "input_summary": {
            "table_count": len(selected_tables),
            "doc_count": len(selected_files),
            "doc_name_count": len([1 for item in selected_files if _to_text(item.get("name"))]),
            "history_sql_query_count": len(history_sql_queries),
        },
    }
    return entities, relations, metadata


def _call_execution_modeling_multistage_llm(
    *,
    user_id: int | None = None,
    ws_id: int,
    competency_questions: list[Any],
    selected_tables: list[str],
    selected_files: list[dict[str, Any]],
    history_sql_queries: list[dict[str, Any]],
    table_sources: list[dict[str, Any]] | None = None,
    cancel_event: threading.Event | None = None,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], dict[str, Any]]:
    llm_config = _require_current_llm_config(user_id)

    table_sources_by_name = {
        _to_text(item.get("table_name")): item
        for item in (table_sources if isinstance(table_sources, list) else [])
        if isinstance(item, dict) and _to_text(item.get("table_name"))
    }
    table_lookup = {
        _normalize_lookup_key(_to_text(name)): _to_text(name)
        for name in selected_tables
        if _to_text(name)
    }
    structured_tables: list[dict[str, Any]] = []
    table_field_map: dict[str, list[str]] = {}
    for table_name in selected_tables:
        table_text = _to_text(table_name)
        if not table_text:
            continue
        source_item = table_sources_by_name.get(table_text) or {}
        fields_raw = source_item.get("related_fields") if isinstance(source_item.get("related_fields"), list) else []
        fields: list[dict[str, str]] = []
        field_names: list[str] = []
        for field in fields_raw[:120]:
            if isinstance(field, dict):
                field_name = _to_text(field.get("field_name"))
                sample_value = _to_text(field.get("sample_value"))
            else:
                field_name = _to_text(field)
                sample_value = ""
            if not field_name:
                continue
            field_names.append(field_name)
            fields.append({"field_name": field_name, "sample_value": sample_value})
        field_names = list(dict.fromkeys(field_names))
        table_field_map[table_text] = field_names
        structured_tables.append({"table_name": table_text, "field_names": field_names, "fields": fields})

    markdown_docs: list[dict[str, Any]] = []
    for file_item in selected_files:
        if not isinstance(file_item, dict):
            continue
        doc_id = _to_text(file_item.get("id"))
        if not doc_id:
            continue
        title_raw = _to_text(file_item.get("name"))
        title = _sanitize_technical_name(title_raw) or title_raw
        raw_content = _to_text(file_item.get("content"))
        normalized_lines: list[str] = []
        for line in raw_content.splitlines():
            line_text = re.sub(r"[ \t]+", " ", _to_text(line)).strip()
            if line_text:
                normalized_lines.append(line_text)
        content = "\n".join(normalized_lines).strip()
        excerpt = content[:6200] + (" ..." if len(content) > 6200 else "")
        markdown_docs.append({"doc_id": doc_id, "title": title, "content_excerpt": excerpt})

    url = f"{llm_config['base_url'].rstrip('/')}/chat/completions"
    headers = {"Authorization": f"Bearer {llm_config['api_key']}", "Content-Type": "application/json"}

    def _request_json(*, stage: str, system_prompt: str, payload: dict[str, Any], max_tokens: int, temperature: float = 0.1) -> tuple[dict[str, Any], dict[str, Any]]:
        body = {
            "model": llm_config["model_name"],
            "messages": [
                {"role": "system", "content": system_prompt.strip()},
                {"role": "user", "content": "请只输出 JSON。\n输入如下：\n" + json.dumps(payload, ensure_ascii=False)},
            ],
            "temperature": temperature,
            "max_tokens": _resolve_execution_modeling_max_tokens(max_tokens),
            "stream": False,
        }

        async def _do_request() -> httpx.Response:
            async with httpx.AsyncClient(timeout=None) as client:
                req = client.build_request("POST", url, headers=headers, json=body)
                resp_task = asyncio.create_task(client.send(req))
                while not resp_task.done():
                    if cancel_event and cancel_event.is_set():
                        resp_task.cancel()
                        raise RuntimeError("Client cancelled")
                    await asyncio.sleep(0.5)
                return await resp_task

        started = time.perf_counter()
        resp = asyncio.run(_do_request())
        elapsed = round(time.perf_counter() - started, 3)

        if resp.status_code >= 400:
            raise RuntimeError(f"LLM request failed[{stage}]: {resp.status_code} {_to_text(resp.text)[:600]}")
        content = _to_text(resp.json().get("choices", [{}])[0].get("message", {}).get("content", ""))
        parsed = _parse_llm_json(content)

        if not parsed:
            repair_body = {
                "model": llm_config["model_name"],
                "messages": [
                    {"role": "system", "content": "你是 JSON 修复器。输出必须是严格 JSON。"},
                    {"role": "user", "content": "请将下述文本修复为严格 JSON，仅输出 JSON：\n" + content[:16000]},
                ],
                "temperature": 0.0,
                "max_tokens": _resolve_execution_modeling_max_tokens(EXECUTION_MODELING_JSON_REPAIR_MAX_TOKENS),
                "stream": False,
            }
            async def _do_repair() -> httpx.Response:
                async with httpx.AsyncClient(timeout=None) as client:
                    req = client.build_request("POST", url, headers=headers, json=repair_body)
                    resp_task = asyncio.create_task(client.send(req))
                    while not resp_task.done():
                        if cancel_event and cancel_event.is_set():
                            resp_task.cancel()
                            raise RuntimeError("Client cancelled")
                        await asyncio.sleep(0.5)
                    return await resp_task

            repair_resp = asyncio.run(_do_repair())
            if repair_resp.status_code < 400:
                repair_content = _to_text(repair_resp.json().get("choices", [{}])[0].get("message", {}).get("content", ""))
                parsed = _parse_llm_json(repair_content)
        if not parsed:
            raise RuntimeError(f"LLM JSON parse failed[{stage}]")
        return parsed, {
            "stage": stage,
            "status_code": int(resp.status_code),
            "elapsed_s": elapsed,
            "prompt_tokens_est": _estimate_token_count(json.dumps(payload, ensure_ascii=False)),
            "response_chars": len(content),
        }

    stage_meta: dict[str, Any] = {}
    competency_context = _normalize_competency_context_items(competency_questions, limit=40)

    stage1_payload = {
        "workspace_id": ws_id,
        "competency_questions": competency_context,
        "structured_tables": structured_tables,
    }
    stage1_parsed, stage1_meta = _request_json(
        stage="structured_entities",
        system_prompt=EXECUTION_MODELING_STRUCTURED_ENTITY_SYSTEM_PROMPT,
        payload=stage1_payload,
        max_tokens=max(2200, 1200 + len(structured_tables) * 500),
        temperature=0.0,
    )
    stage_meta["structured_entities"] = stage1_meta
    stage1_entities = stage1_parsed.get("entities") if isinstance(stage1_parsed.get("entities"), list) else []

    structured_entities: list[dict[str, Any]] = []
    seen_entity_key: set[str] = set()

    def _next_unique_structured_entity_name(base_raw: Any, *, table_name: str = "", fallback_seed: str = "entity") -> str:
        base = (
            _sanitize_technical_name(base_raw)
            or _sanitize_technical_name(table_name)
            or _sanitize_technical_name(fallback_seed)
            or fallback_seed
        )
        table_token = _sanitize_technical_name(table_name)
        candidate = base
        candidate_key = _normalize_lookup_key(candidate) or candidate.lower()
        if candidate_key in seen_entity_key and table_token:
            candidate = f"{base}_{table_token}"
            candidate_key = _normalize_lookup_key(candidate) or candidate.lower()
        suffix = 2
        while candidate_key in seen_entity_key:
            if table_token:
                candidate = f"{base}_{table_token}_{suffix}"
            else:
                candidate = f"{base}_{suffix}"
            candidate_key = _normalize_lookup_key(candidate) or candidate.lower()
            suffix += 1
        seen_entity_key.add(candidate_key)
        return candidate

    def _append_structured_entity_item(
        *,
        base_entity_name: str,
        entity_zh_name: str,
        mapped_table: str = "",
        source_fields: list[str] | None = None,
        aliases: list[str] | None = None,
        class_kind: str = "",
        confidence: float = 0.86,
        fallback_seed: str = "entity",
    ) -> None:
        entity_name = _next_unique_structured_entity_name(
            base_entity_name,
            table_name=mapped_table,
            fallback_seed=fallback_seed,
        )
        mapped_table_text = _to_text(mapped_table)
        fields = _normalize_str_list(source_fields or [])
        if not fields and mapped_table_text:
            fields = table_field_map.get(mapped_table_text, [])[:24]
        alias_pool = list(
            dict.fromkeys(
                [
                    text
                    for text in (
                        _normalize_str_list(aliases or [])
                        + ([base_entity_name] if base_entity_name else [])
                        + ([mapped_table_text] if mapped_table_text else [])
                    )
                    if _to_text(text)
                ]
            )
        )
        structured_entities.append(
            {
                "entity_name": entity_name,
                "entity_zh_name": entity_zh_name or entity_name,
                "source_tables": [mapped_table_text] if mapped_table_text else [],
                "source_fields": fields[:120],
                "aliases": alias_pool[:20],
                "class_kind": _normalize_class_kind(class_kind),
                "confidence": _clamp_confidence(confidence, 0.86),
            }
        )

    for idx, item in enumerate(stage1_entities):
        if not isinstance(item, dict):
            continue
        source_tables = _normalize_str_list(item.get("source_tables"))
        source_table = _to_text(item.get("source_table"))
        if source_table:
            source_tables.append(source_table)
        mapped_tables: list[str] = []
        for table_name in source_tables:
            key = _normalize_lookup_key(table_name)
            mapped = _to_text(table_lookup.get(key))
            if mapped and mapped not in mapped_tables:
                mapped_tables.append(mapped)
        entity_name_base = (
            _sanitize_technical_name(item.get("entity_name"))
            or _sanitize_technical_name(item.get("name"))
            or _sanitize_technical_name(item.get("entity_type"))
        )
        if not entity_name_base:
            entity_name_base = f"entity_{idx + 1}"
        entity_zh_name = _sanitize_zh_display_name(item.get("entity_zh_name") or item.get("zh_name")) or entity_name_base
        source_fields = _normalize_str_list(item.get("source_fields"))
        aliases = _normalize_str_list(item.get("aliases"))[:20]
        class_kind = _normalize_class_kind(item.get("class_kind"))
        confidence = _clamp_confidence(item.get("confidence"), 0.86)

        # Keep table granularity: one structured entity item corresponds to one source table.
        if mapped_tables:
            for mapped_table in mapped_tables:
                _append_structured_entity_item(
                    base_entity_name=entity_name_base,
                    entity_zh_name=entity_zh_name,
                    mapped_table=mapped_table,
                    source_fields=source_fields,
                    aliases=aliases,
                    class_kind=class_kind,
                    confidence=confidence,
                    fallback_seed=f"{mapped_table}_{idx + 1}",
                )
            continue

        _append_structured_entity_item(
            base_entity_name=entity_name_base,
            entity_zh_name=entity_zh_name,
            mapped_table="",
            source_fields=source_fields,
            aliases=aliases,
            class_kind=class_kind,
            confidence=confidence,
            fallback_seed=f"entity_{idx + 1}",
        )

    covered_table_keys = {
        _normalize_lookup_key(table_name)
        for entity_item in structured_entities
        for table_name in _normalize_str_list(entity_item.get("source_tables"))
        if _normalize_lookup_key(table_name)
    }
    for table_name in selected_tables:
        table_text = _to_text(table_name)
        table_key = _normalize_lookup_key(table_text)
        if not table_text or not table_key or table_key in covered_table_keys:
            continue
        _append_structured_entity_item(
            base_entity_name=table_text,
            entity_zh_name=table_text,
            mapped_table=table_text,
            source_fields=table_field_map.get(table_text, [])[:120],
            aliases=[table_text],
            class_kind="entity",
            confidence=0.62,
            fallback_seed=table_text,
        )
        covered_table_keys.add(table_key)

    if not structured_entities:
        for table_name in selected_tables:
            table_text = _to_text(table_name)
            if table_text:
                structured_entities.append(
                    {
                        "entity_name": table_text,
                        "entity_zh_name": table_text,
                        "source_tables": [table_text],
                        "source_fields": table_field_map.get(table_text, [])[:120],
                        "aliases": [],
                        "class_kind": "entity",
                        "confidence": 0.62,
                    }
                )

    entity_alias_map: dict[str, str] = {}
    for item in structured_entities:
        canonical = _to_text(item.get("entity_name"))
        if not canonical:
            continue
        for alias in [canonical, _to_text(item.get("entity_zh_name"))] + _normalize_str_list(item.get("aliases")) + _normalize_str_list(item.get("source_tables")):
            alias_key = _normalize_lookup_key(alias)
            if alias_key:
                entity_alias_map.setdefault(alias_key, canonical)

    def _resolve_entity(raw: Any) -> str:
        key = _normalize_lookup_key(raw)
        return _to_text(entity_alias_map.get(key)) if key else ""

    stage2_payload = {
        "workspace_id": ws_id,
        "competency_questions": competency_context,
        "structured_tables": structured_tables,
        "structured_entities": structured_entities,
        "history_sql_queries": history_sql_queries[:120],
    }
    stage2_parsed, stage2_meta = _request_json(
        stage="structured_relations",
        system_prompt=EXECUTION_MODELING_STRUCTURED_RELATION_SYSTEM_PROMPT,
        payload=stage2_payload,
        max_tokens=max(2600, 1800 + len(structured_entities) * 120 + len(history_sql_queries[:120]) * 40),
        temperature=0.1,
    )
    stage_meta["structured_relations"] = stage2_meta
    stage2_relations = stage2_parsed.get("relations") if isinstance(stage2_parsed.get("relations"), list) else []

    def _rel_type(value: Any) -> str:
        text_value = _to_text(value)
        if not text_value or _contains_chinese(text_value):
            return "related_to"
        cleaned = re.sub(r"[^A-Za-z0-9_ -]+", "", text_value).strip()
        return cleaned or "related_to"

    normalized_structured_relations: list[dict[str, Any]] = []
    for rel in stage2_relations:
        if not isinstance(rel, dict):
            continue
        source = _resolve_entity(rel.get("source_entity") or rel.get("domain") or rel.get("head") or rel.get("source"))
        target = _resolve_entity(rel.get("target_entity") or rel.get("range") or rel.get("tail") or rel.get("target"))
        if not source or not target or source == target:
            continue
        action = _sanitize_zh_display_name(rel.get("action"))
        semantics = _normalize_relation_semantics(rel.get("relation_semantics")) or ("action" if action else "static")
        if semantics == "action":
            semantics = "static"
            action = ""
        normalized_structured_relations.append(
            {
                "source_entity": source,
                "target_entity": target,
                "relation_name_zh": _sanitize_zh_display_name(rel.get("relation_name_zh") or rel.get("zh_name") or rel.get("name")) or "关联",
                "relation_type": _rel_type(rel.get("relation_type") or rel.get("name")),
                "relation_semantics": semantics,
                "action": "",
                "evidence": _to_text(rel.get("evidence")),
                "confidence": _clamp_confidence(rel.get("confidence"), 0.76),
            }
        )

    def _doc_task(doc_item: dict[str, Any]) -> tuple[str, dict[str, Any], dict[str, Any]]:
        parsed, meta = _request_json(
            stage=f"doc_{_to_text(doc_item.get('doc_id'))}",
            system_prompt=EXECUTION_MODELING_DOC_ACTION_EVENT_SYSTEM_PROMPT,
            payload={
                "workspace_id": ws_id,
                "competency_questions": competency_context,
                "markdown_doc": doc_item,
                "structured_entities": structured_entities,
                "structured_relations": normalized_structured_relations[:200],
            },
            max_tokens=max(2200, 1700 + int(len(_to_text(doc_item.get("content_excerpt"))) / 2.8)),
            temperature=0.0,
        )
        return _to_text(doc_item.get("doc_id")), parsed, meta

    doc_results: dict[str, dict[str, Any]] = {}
    doc_details: list[dict[str, Any]] = []
    if markdown_docs:
        with concurrent.futures.ThreadPoolExecutor(max_workers=max(1, len(markdown_docs))) as executor:
            future_map = {executor.submit(_doc_task, doc): doc for doc in markdown_docs}
            for future in concurrent.futures.as_completed(future_map):
                doc_item = future_map[future]
                doc_id = _to_text(doc_item.get("doc_id"))
                try:
                    out_doc_id, parsed, meta = future.result()
                    doc_results[out_doc_id or doc_id] = parsed
                    doc_details.append({"doc_id": out_doc_id or doc_id, "ok": True, "meta": meta})
                except Exception as exc:
                    doc_details.append({"doc_id": doc_id, "ok": False, "error": _to_text(exc)})
    stage_meta["doc_parallel"] = {"total_docs": len(markdown_docs), "details": doc_details}

    entity_map: dict[str, dict[str, Any]] = {}
    raw_relations: list[dict[str, Any]] = []
    relation_seen = set()

    def _add_entity(*, name: Any, zh_name: Any, source_type: str, source_name: str, source_ref: str, class_kind: str, aliases: list[Any] | None = None, source_fields: list[Any] | None = None, source_tables: list[Any] | None = None, core_elements: dict[str, Any] | None = None, participants: list[dict[str, Any]] | None = None, confidence: float = 0.75) -> str:
        canonical = _sanitize_technical_name(name) or _to_text(name)
        if not canonical:
            return ""
        key = _normalize_lookup_key(canonical) or canonical.lower()
        normalized_class_kind = _normalize_class_kind(class_kind)
        normalized_zh_name = _ensure_action_event_zh_suffix(
            _sanitize_zh_display_name(zh_name) or canonical,
            normalized_class_kind,
        ) or canonical
        if key not in entity_map:
            external_ids = {"source_table": source_ref or source_name} if source_type == "structured" else ({"source_doc_id": source_ref} if source_ref else {})
            entity_map[key] = {
                "entity_id": _build_entity_id("Concept", canonical, external_ids),
                "type": "Concept",
                "canonical_name": canonical,
                "aliases": _normalize_str_list(aliases or [])[:24],
                "attributes": {
                    "zh_name": normalized_zh_name,
                    "class_kind": normalized_class_kind,
                    "source_ref": source_ref,
                    "source_fields": _normalize_str_list(source_fields or [])[:120],
                    "source_tables": _normalize_str_list(source_tables or [])[:24],
                    **({"core_elements": core_elements} if isinstance(core_elements, dict) and core_elements else {}),
                    **({"participants": participants[:24]} if isinstance(participants, list) and participants else {}),
                },
                "external_ids": external_ids,
                "provenance": {
                    "source_type": source_type,
                    "source_name": source_name,
                    "source_path": f"doc:{source_ref}" if source_type == "unstructured" and source_ref else "",
                    "extractor": "llm_multistage_v2",
                    "timestamp": _now(),
                    "record_id": source_ref if source_type == "unstructured" else "",
                },
                "confidence": _clamp_confidence(confidence, 0.7),
                "status": "active",
            }
        else:
            existing = entity_map.get(key) if isinstance(entity_map.get(key), dict) else {}
            attrs = existing.get("attributes") if isinstance(existing.get("attributes"), dict) else {}
            existing_kind = _to_text(attrs.get("class_kind")).lower()
            if normalized_class_kind in {"event", "action"} and existing_kind not in {"event", "action"}:
                attrs["class_kind"] = normalized_class_kind
            if normalized_class_kind in {"event", "action"}:
                attrs["zh_name"] = _ensure_action_event_zh_suffix(
                    attrs.get("zh_name") or normalized_zh_name,
                    normalized_class_kind,
                ) or normalized_zh_name
            elif not _to_text(attrs.get("zh_name")):
                attrs["zh_name"] = normalized_zh_name
            existing["attributes"] = attrs
            entity_map[key] = existing
        for alias in [canonical, normalized_zh_name] + _normalize_str_list(aliases or []):
            alias_key = _normalize_lookup_key(alias)
            if alias_key:
                entity_alias_map.setdefault(alias_key, canonical)
        return canonical

    def _add_relation(*, source: Any, target: Any, zh_name: Any, relation_type: Any, semantics: Any, action: Any, evidence: Any, confidence: Any, source_type: str, source_name: str, source_doc_id: str = "") -> None:
        source_name_text = _to_text(source)
        target_name_text = _to_text(target)
        if not source_name_text or not target_name_text or source_name_text == target_name_text:
            return
        sem = _normalize_relation_semantics(semantics) or ("action" if _to_text(action) else "static")
        if sem == "action":
            sem = "static"
        act = ""
        rel_zh = _sanitize_zh_display_name(zh_name) or "关联"
        dedupe_key = (_normalize_lookup_key(source_name_text), _normalize_lookup_key(target_name_text), _normalize_lookup_key(rel_zh), sem, _normalize_lookup_key(act))
        if dedupe_key in relation_seen:
            return
        relation_seen.add(dedupe_key)
        rel_type = _rel_type(relation_type)
        raw_relations.append(
            {
                "relation_id": _build_relation_id(rel_type, source_name_text, target_name_text, source_name),
                "type": rel_type,
                "zh_name": rel_zh,
                "relation_family": "custom:ObjectProperty",
                "head": source_name_text,
                "tail": target_name_text,
                "directed": True,
                "attributes": {
                    "zh_name": rel_zh,
                    "relation_semantics": sem,
                    "is_action": sem == "action",
                    "action": act,
                    "relation_family": "custom:ObjectProperty",
                },
                "provenance": {
                    "source_type": source_type,
                    "source_name": source_name,
                    "source_path": f"doc:{source_doc_id}" if source_doc_id else "",
                    "extractor": "llm_multistage_v2",
                    "timestamp": _now(),
                    "record_id": "",
                },
                "relation_semantics": sem,
                "is_action": sem == "action",
                "action": act,
                "evidence": _to_text(evidence),
                "confidence": _clamp_confidence(confidence, 0.72),
            }
        )

    def _core_text(value: Any) -> str:
        if value is None:
            return ""
        if isinstance(value, (dict, list)):
            try:
                text_value = json.dumps(value, ensure_ascii=False)
            except Exception:
                text_value = _to_text(value)
        else:
            text_value = _to_text(value)
        return re.sub(r"\s+", " ", text_value).strip()

    def _pick_first_core_text(event_item: dict[str, Any], core_elements: dict[str, Any], *keys: str) -> str:
        for source in (core_elements, event_item):
            if not isinstance(source, dict):
                continue
            for key in keys:
                text_value = _core_text(source.get(key))
                if text_value:
                    return text_value
        return ""

    def _core_list(value: Any) -> list[str]:
        result: list[str] = []
        if isinstance(value, list):
            for item in value:
                text_item = _core_text(item)
                if text_item and text_item not in result:
                    result.append(text_item)
            return result
        text_value = _core_text(value)
        if text_value:
            result.append(text_value)
        return result

    def _derive_actor_target_from_participants(participants: list[dict[str, Any]]) -> tuple[str, str]:
        actor = ""
        target = ""
        for participant in participants:
            if not isinstance(participant, dict):
                continue
            role_key = _normalize_event_role_relation_type(participant.get("role"))
            target_name = _sanitize_technical_name(
                participant.get("target_class")
                or participant.get("class")
                or participant.get("entity")
            ) or _to_text(participant.get("target_class") or participant.get("class") or participant.get("entity"))
            if not target_name:
                continue
            if not actor and role_key in {"has_actor", "has_buyer", "has_seller"}:
                actor = target_name
            elif not target and role_key in {"has_target", "has_product", "has_participant"}:
                target = target_name
            if actor and target:
                break
        return actor, target

    def _normalize_event_action_core_elements(
        *,
        event_item: dict[str, Any],
        participants: list[dict[str, Any]],
        event_nature: str,
    ) -> dict[str, Any]:
        core_elements = event_item.get("core_elements") if isinstance(event_item.get("core_elements"), dict) else {}
        normalized = dict(core_elements)

        participant_values = _core_list(
            core_elements.get("has_participant")
            or core_elements.get("hasParticipant")
            or event_item.get("has_participant")
            or event_item.get("hasParticipant")
        )
        if not participant_values:
            for participant in participants:
                if not isinstance(participant, dict):
                    continue
                target_name = _sanitize_technical_name(
                    participant.get("target_entity")
                    or participant.get("target_class")
                    or participant.get("entity_type")
                    or participant.get("class")
                    or participant.get("entity")
                ) or _to_text(
                    participant.get("target_entity")
                    or participant.get("target_class")
                    or participant.get("entity_type")
                    or participant.get("class")
                    or participant.get("entity")
                )
                if target_name and target_name not in participant_values:
                    participant_values.append(target_name)
        if participant_values:
            normalized["has_participant"] = participant_values[:24]
            normalized["hasParticipant"] = participant_values[:24]

        if event_nature != "action":
            result_text = _pick_first_core_text(
                event_item,
                core_elements,
                "has_result",
                "hasResult",
                "leadsTo",
                "result",
                "result_text",
            )
            precondition_text = _pick_first_core_text(
                event_item,
                core_elements,
                "has_precondition",
                "hasPrecondition",
                "precondition",
                "precondition_text",
            )
            if result_text:
                normalized["has_result"] = result_text
                normalized["hasResult"] = result_text
            else:
                normalized.pop("has_result", None)
                normalized.pop("hasResult", None)
            if precondition_text:
                normalized["has_precondition"] = precondition_text
                normalized["hasPrecondition"] = precondition_text
            else:
                normalized.pop("has_precondition", None)
                normalized.pop("hasPrecondition", None)
        else:
            for key in ("has_result", "hasResult", "has_precondition", "hasPrecondition"):
                if key in normalized:
                    normalized.pop(key, None)

        if event_nature == "action":
            participant_actor, participant_target = _derive_actor_target_from_participants(participants)
            agent_text = _pick_first_core_text(
                event_item,
                core_elements,
                "has_agent",
                "hasAgent",
                "performed_by",
                "performedBy",
                "agent",
                "actor",
            ) or participant_actor or "执行主体待补充"
            target_text = _pick_first_core_text(
                event_item,
                core_elements,
                "has_target",
                "hasTarget",
                "object_of_action",
                "objectOfAction",
                "target",
            ) or participant_target or "作用对象待补充"
            purpose_text = _pick_first_core_text(
                event_item,
                core_elements,
                "has_purpose",
                "hasPurpose",
                "motivation",
                "purpose",
            ) or "动作意图待补充"
            manner_text = _pick_first_core_text(
                event_item,
                core_elements,
                "has_manner",
                "hasManner",
                "manner",
            ) or "执行方式待补充"
            normalized["has_agent"] = agent_text
            normalized["hasAgent"] = agent_text
            normalized["has_target"] = target_text
            normalized["hasTarget"] = target_text
            normalized["has_purpose"] = purpose_text
            normalized["hasPurpose"] = purpose_text
            normalized["has_manner"] = manner_text
            normalized["hasManner"] = manner_text

        return normalized

    for item in structured_entities:
        name = _add_entity(
            name=item.get("entity_name"),
            zh_name=item.get("entity_zh_name"),
            source_type="structured",
            source_name=_to_text(_normalize_str_list(item.get("source_tables"))[0] if _normalize_str_list(item.get("source_tables")) else item.get("entity_name")),
            source_ref=_to_text(_normalize_str_list(item.get("source_tables"))[0] if _normalize_str_list(item.get("source_tables")) else ""),
            class_kind=item.get("class_kind"),
            aliases=_normalize_str_list(item.get("aliases")) + _normalize_str_list(item.get("source_tables")),
            source_fields=item.get("source_fields"),
            source_tables=item.get("source_tables"),
            confidence=_clamp_confidence(item.get("confidence"), 0.86),
        )
        if name:
            entity_alias_map.setdefault(_normalize_lookup_key(name), name)

    for item in normalized_structured_relations:
        _add_relation(
            source=item.get("source_entity"),
            target=item.get("target_entity"),
            zh_name=item.get("relation_name_zh"),
            relation_type=item.get("relation_type"),
            semantics=item.get("relation_semantics"),
            action=item.get("action"),
            evidence=item.get("evidence"),
            confidence=item.get("confidence"),
            source_type="structured",
            source_name="structured_relations",
        )

    llm_events: list[dict[str, Any]] = []
    llm_entity_constraints: list[dict[str, Any]] = []
    llm_logic_descriptions: list[dict[str, Any]] = []
    seen_entity_constraint_keys: set[str] = set()
    seen_logic_description_keys: set[str] = set()
    for doc_item in markdown_docs:
        doc_id = _to_text(doc_item.get("doc_id"))
        doc_name = _to_text(doc_item.get("title")) or doc_id
        parsed_doc = doc_results.get(doc_id)
        if not isinstance(parsed_doc, dict):
            continue
        event_items = parsed_doc.get("event_action_entities") if isinstance(parsed_doc.get("event_action_entities"), list) else []
        if not event_items:
            event_items = (parsed_doc.get("events") if isinstance(parsed_doc.get("events"), list) else []) + (
                parsed_doc.get("actions") if isinstance(parsed_doc.get("actions"), list) else []
            )
        for event_item in event_items:
            if not isinstance(event_item, dict):
                continue
            participants = [
                item
                for item in (event_item.get("participants") if isinstance(event_item.get("participants"), list) else [])
                if isinstance(item, dict)
            ][:24]
            event_semantics = _derive_event_semantics(
                action_text=event_item.get("action"),
                event_label=(
                    event_item.get("entity_zh_name")
                    or event_item.get("event_zh_name")
                    or event_item.get("event_label")
                    or event_item.get("event_name")
                ),
                event_nature=event_item.get("event_nature"),
            )
            nature = "action" if _to_text(event_semantics.get("event_nature")).lower() == "action" else "event"
            event_name = _canonicalize_event_action_entity_name(
                event_nature=nature,
                entity_name=event_item.get("entity_name"),
                event_class=event_item.get("event_class"),
                event_name=event_item.get("event_name"),
                event_label=event_item.get("entity_zh_name")
                or event_item.get("event_zh_name")
                or event_item.get("event_label"),
                action_text=event_item.get("action"),
                participants=participants,
            )
            if not event_name:
                continue
            instance_tokens = _collect_event_action_instance_tokens(participants)
            event_zh_seed = _sanitize_zh_display_name(
                event_item.get("entity_zh_name") or event_item.get("event_zh_name") or event_item.get("event_label")
            ) or event_name
            event_zh_seed = _strip_instance_tokens_from_text(event_zh_seed, instance_tokens) or event_zh_seed
            event_zh_name = _ensure_action_event_zh_suffix(
                event_zh_seed,
                nature,
            ) or event_name
            evidence = _to_text(event_item.get("evidence"))
            core_elements = _normalize_event_action_core_elements(
                event_item=event_item,
                participants=participants,
                event_nature=nature,
            )
            action_text = _sanitize_zh_display_name(event_semantics.get("action") or event_item.get("action")) if nature == "action" else ""
            event_canonical = _add_entity(
                name=event_name,
                zh_name=event_zh_name,
                source_type="unstructured",
                source_name=doc_name,
                source_ref=doc_id,
                class_kind=nature,
                aliases=[event_name, event_zh_name],
                core_elements=core_elements,
                participants=participants,
                confidence=_clamp_confidence(event_item.get("confidence"), 0.7),
            )
            if not event_canonical:
                continue
            llm_events.append(
                {
                    "event_name": event_canonical,
                    "event_zh_name": event_zh_name,
                    "event_class": event_canonical,
                    "event_nature": nature,
                    "action": action_text,
                    "source_doc_id": doc_id,
                    "participants": participants,
                    "support": {"evidence": [{"doc_id": doc_id, "quote": evidence[:30]}]},
                    "confidence": _clamp_confidence(event_item.get("confidence"), 0.7),
                    "core_elements": core_elements,
                }
            )
            for participant in participants:
                if not isinstance(participant, dict):
                    continue
                target_entity = _sanitize_technical_name(participant.get("target_entity") or participant.get("target_class") or participant.get("entity")) or _to_text(participant.get("target_entity") or participant.get("target_class") or participant.get("entity"))
                if not target_entity:
                    continue
                # 非结构化数据不新增普通实体；仅关联到已存在实体（结构化实体或已抽取的Action/Event）。
                target_canonical = _resolve_entity(target_entity)
                if not target_canonical:
                    continue
                _add_relation(
                    source=event_canonical,
                    target=target_canonical,
                    zh_name=participant.get("role_zh_name") or participant.get("role"),
                    relation_type=participant.get("role"),
                    semantics="role",
                    action="",
                    evidence=evidence,
                    confidence=0.66,
                    source_type="unstructured",
                    source_name=doc_name,
                    source_doc_id=doc_id,
                )
        for relation_item in (parsed_doc.get("relations") if isinstance(parsed_doc.get("relations"), list) else []):
            if not isinstance(relation_item, dict):
                continue
            source_raw = relation_item.get("source_entity") or relation_item.get("domain") or relation_item.get("head") or relation_item.get("source")
            target_raw = relation_item.get("target_entity") or relation_item.get("range") or relation_item.get("tail") or relation_item.get("target")
            source_name = _resolve_entity(source_raw)
            target_name = _resolve_entity(target_raw)
            if not source_name or not target_name:
                continue
            _add_relation(
                source=source_name,
                target=target_name,
                zh_name=relation_item.get("relation_name_zh") or relation_item.get("zh_name") or relation_item.get("name"),
                relation_type=relation_item.get("relation_type") or relation_item.get("name"),
                semantics=relation_item.get("relation_semantics"),
                action=relation_item.get("action"),
                evidence=relation_item.get("evidence"),
                confidence=relation_item.get("confidence"),
                source_type="unstructured",
                source_name=doc_name,
                source_doc_id=doc_id,
            )
        constraint_items = parsed_doc.get("entity_constraints") if isinstance(parsed_doc.get("entity_constraints"), list) else []
        if not constraint_items:
            constraint_items = parsed_doc.get("rules") if isinstance(parsed_doc.get("rules"), list) else []
        for constraint_item in constraint_items:
            if not isinstance(constraint_item, dict):
                continue
            entity_ref = _to_text(
                constraint_item.get("entity")
                or constraint_item.get("class_name")
                or constraint_item.get("target_class")
                or constraint_item.get("entity_name")
            )
            if not entity_ref:
                continue
            resolved_entity = _resolve_entity(entity_ref) or (_sanitize_technical_name(entity_ref) or entity_ref)
            if not resolved_entity:
                continue

            support_obj = constraint_item.get("support") if isinstance(constraint_item.get("support"), dict) else {}
            evidence_raw = support_obj.get("evidence") if isinstance(support_obj.get("evidence"), list) else []
            evidence: list[dict[str, str]] = []
            for ev in evidence_raw:
                if not isinstance(ev, dict):
                    continue
                evidence_doc_id = _to_text(ev.get("doc_id"))
                evidence_quote = _to_text(ev.get("quote"))
                if len(evidence_quote) > 36:
                    evidence_quote = evidence_quote[:36]
                if evidence_doc_id or evidence_quote:
                    evidence.append({"doc_id": evidence_doc_id, "quote": evidence_quote})
                if len(evidence) >= 3:
                    break

            source_doc_id = _to_text(constraint_item.get("source_doc_id")) or doc_id
            if not source_doc_id:
                for ev in evidence:
                    candidate_doc_id = _to_text(ev.get("doc_id"))
                    if candidate_doc_id:
                        source_doc_id = candidate_doc_id
                        break

            normalized_constraint = {
                "entity": resolved_entity,
                "constraint_name": _to_text(constraint_item.get("constraint_name") or constraint_item.get("name")) or "业务规则",
                "constraint_type": _to_text(constraint_item.get("constraint_type") or "other").lower() or "other",
                "description": _to_text(constraint_item.get("description") or constraint_item.get("rule") or constraint_item.get("rule_expression")),
                "rule_expression": _to_text(constraint_item.get("rule_expression")),
                "applies_when": _to_text(constraint_item.get("applies_when")),
                "action": _sanitize_zh_display_name(constraint_item.get("action")) or _to_text(constraint_item.get("action")),
                "source_doc_id": source_doc_id,
                "support": {
                    "doc_count": _safe_int(support_obj.get("doc_count"), len({ev.get("doc_id") for ev in evidence if _to_text(ev.get("doc_id"))})),
                    "mentions": _safe_int(support_obj.get("mentions"), len(evidence)),
                    "evidence": evidence,
                },
                "confidence": _clamp_confidence(constraint_item.get("confidence"), 0.62),
            }

            constraint_seed = "|".join(
                [
                    _normalize_lookup_key(normalized_constraint.get("entity")),
                    _normalize_lookup_key(normalized_constraint.get("constraint_name")),
                    _normalize_lookup_key(normalized_constraint.get("description")),
                    _normalize_lookup_key(normalized_constraint.get("rule_expression")),
                    _normalize_lookup_key(normalized_constraint.get("applies_when")),
                    _normalize_lookup_key(normalized_constraint.get("action")),
                    _normalize_lookup_key(normalized_constraint.get("source_doc_id")),
                ]
            )
            if constraint_seed in seen_entity_constraint_keys:
                continue
            seen_entity_constraint_keys.add(constraint_seed)
            llm_entity_constraints.append(normalized_constraint)

            resolved_entity_key = _normalize_lookup_key(resolved_entity)
            entity_obj = entity_map.get(resolved_entity_key) if resolved_entity_key else None
            if isinstance(entity_obj, dict):
                attrs = entity_obj.get("attributes") if isinstance(entity_obj.get("attributes"), dict) else {}
                existing_constraints = attrs.get("constraints") if isinstance(attrs.get("constraints"), list) else []
                existing_keys = {
                    "|".join(
                        [
                            _normalize_lookup_key(item.get("constraint_name")),
                            _normalize_lookup_key(item.get("description")),
                            _normalize_lookup_key(item.get("rule_expression")),
                        ]
                    )
                    for item in existing_constraints
                    if isinstance(item, dict)
                }
                current_key = "|".join(
                    [
                        _normalize_lookup_key(normalized_constraint.get("constraint_name")),
                        _normalize_lookup_key(normalized_constraint.get("description")),
                        _normalize_lookup_key(normalized_constraint.get("rule_expression")),
                    ]
                )
                if current_key not in existing_keys:
                    existing_constraints.append(normalized_constraint)
                    attrs["constraints"] = existing_constraints[:12]
                    entity_obj["attributes"] = attrs
                    entity_map[resolved_entity_key] = entity_obj

        raw_logic_items = parsed_doc.get("business_logic") if isinstance(parsed_doc.get("business_logic"), list) else []
        if not raw_logic_items:
            raw_logic_items = parsed_doc.get("logic_descriptions") if isinstance(parsed_doc.get("logic_descriptions"), list) else []
        if not raw_logic_items:
            raw_logic_items = parsed_doc.get("logic") if isinstance(parsed_doc.get("logic"), list) else []
        for logic_item in raw_logic_items:
            if not isinstance(logic_item, dict):
                continue
            content = _to_text(
                logic_item.get("content")
                or logic_item.get("description")
                or logic_item.get("logic")
                or logic_item.get("text")
                or logic_item.get("summary")
            )
            content = re.sub(r"\s+", " ", content).strip()
            if not content:
                continue
            title = _sanitize_zh_display_name(logic_item.get("title") or logic_item.get("name"))
            if not title:
                title = _build_content_excerpt(content, limit=48) or "业务逻辑"

            involved_entities_raw = logic_item.get("involved_entities")
            if not involved_entities_raw:
                involved_entities_raw = [
                    logic_item.get("entity"),
                    logic_item.get("entity_type"),
                    logic_item.get("class_name"),
                    logic_item.get("target_class"),
                    logic_item.get("related_entities"),
                ]
            involved_entities: list[str] = []
            involved_seen: set[str] = set()
            raw_rows = involved_entities_raw if isinstance(involved_entities_raw, list) else [involved_entities_raw]
            for row in raw_rows:
                if row is None:
                    continue
                if isinstance(row, dict):
                    candidates = [
                        row.get("entity"),
                        row.get("entity_type"),
                        row.get("class_name"),
                        row.get("target_class"),
                        row.get("name"),
                        row.get("value"),
                    ]
                else:
                    candidates = re.split(r"[，,；;|/]+", _to_text(row))
                for candidate in candidates:
                    candidate_text = _sanitize_technical_name(candidate) or _to_text(candidate)
                    if not candidate_text:
                        continue
                    candidate_key = _normalize_lookup_key(candidate_text)
                    if not candidate_key or candidate_key in involved_seen:
                        continue
                    involved_seen.add(candidate_key)
                    involved_entities.append(candidate_text)
                    if len(involved_entities) >= 24:
                        break
                if len(involved_entities) >= 24:
                    break
            # involved_entities 为空时不抽取为 logic。
            if not involved_entities:
                continue

            support_obj = logic_item.get("support") if isinstance(logic_item.get("support"), dict) else {}
            evidence_raw = support_obj.get("evidence") if isinstance(support_obj.get("evidence"), list) else []
            evidence: list[dict[str, str]] = []
            for ev in evidence_raw:
                if not isinstance(ev, dict):
                    continue
                evidence_doc_id = _to_text(ev.get("doc_id"))
                evidence_quote = _to_text(ev.get("quote"))
                if len(evidence_quote) > 36:
                    evidence_quote = evidence_quote[:36]
                if evidence_doc_id or evidence_quote:
                    evidence.append({"doc_id": evidence_doc_id, "quote": evidence_quote})
                if len(evidence) >= 3:
                    break

            source_doc_id = _to_text(logic_item.get("source_doc_id")) or doc_id
            if not source_doc_id:
                for ev in evidence:
                    candidate_doc_id = _to_text(ev.get("doc_id"))
                    if candidate_doc_id:
                        source_doc_id = candidate_doc_id
                        break

            normalized_logic = {
                "title": title,
                "content": content,
                "involved_entities": involved_entities,
                "source_doc_id": source_doc_id,
                "source_doc_name": _to_text(logic_item.get("source_doc_name")) or doc_name,
                "support": {
                    "doc_count": _safe_int(support_obj.get("doc_count"), len({ev.get("doc_id") for ev in evidence if _to_text(ev.get("doc_id"))})),
                    "mentions": _safe_int(support_obj.get("mentions"), len(evidence)),
                    "evidence": evidence,
                },
                "confidence": _clamp_confidence(logic_item.get("confidence"), 0.62),
            }
            logic_seed = "|".join(
                [
                    _normalize_lookup_key(normalized_logic.get("title")),
                    _normalize_lookup_key(normalized_logic.get("content")),
                    _normalize_lookup_key(normalized_logic.get("source_doc_id")),
                    _normalize_lookup_key("|".join(involved_entities)),
                ]
            )
            if logic_seed in seen_logic_description_keys:
                continue
            seen_logic_description_keys.add(logic_seed)
            llm_logic_descriptions.append(normalized_logic)

    raw_entities = list(entity_map.values())
    metadata = {
        "classes": [
            {
                "name": _to_text(item.get("canonical_name")),
                "zh_name": _to_text((item.get("attributes") or {}).get("zh_name")),
                "source_type": _to_text((item.get("provenance") or {}).get("source_type")),
                "class_kind": _to_text((item.get("attributes") or {}).get("class_kind")),
                "source_table": _to_text((item.get("external_ids") or {}).get("source_table")),
                "source_tables": _normalize_str_list((item.get("attributes") or {}).get("source_tables")),
                "source_fields": _normalize_str_list((item.get("attributes") or {}).get("source_fields")),
                "source_doc_id": _to_text((item.get("external_ids") or {}).get("source_doc_id")),
                "constraints": (item.get("attributes") or {}).get("constraints") if isinstance((item.get("attributes") or {}).get("constraints"), list) else [],
            }
            for item in raw_entities
            if isinstance(item, dict)
        ],
        "relations": [
            {
                "domain": _to_text(item.get("head")),
                "range": _to_text(item.get("tail")),
                "name": _to_text(item.get("type")),
                "zh_name": _to_text((item.get("attributes") or {}).get("zh_name")),
                "relation_semantics": _to_text(item.get("relation_semantics")),
                "action": _to_text(item.get("action")),
                "evidence": _to_text(item.get("evidence")),
                "confidence": _clamp_confidence(item.get("confidence"), 0.7),
            }
            for item in raw_relations
            if isinstance(item, dict)
        ],
        "events": llm_events,
        "entity_constraints": llm_entity_constraints,
        "logic_descriptions": llm_logic_descriptions,
        "alignment_notes": [],
        "conflicts": [],
        "notes": [],
        "request": stage_meta,
        "input_summary": {
            "table_count": len(selected_tables),
            "doc_count": len(selected_files),
            "history_sql_query_count": len(history_sql_queries),
        },
    }
    return raw_entities, raw_relations, metadata

def _normalize_llm_entities_relations(
    *,
    raw_entities: list[dict[str, Any]],
    raw_relations: list[dict[str, Any]],
    selected_tables: list[str],
    selected_files: list[dict[str, Any]],
    fallback_labels: list[str],
    fallback_relations: list[dict[str, str]],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    now = _now()
    table_map = {_normalize_lookup_key(name): name for name in selected_tables}
    file_name_map = {_normalize_lookup_key(_to_text(item.get("name"))): _to_text(item.get("name")) for item in selected_files}

    entities: list[dict[str, Any]] = []
    entity_key_to_index: dict[str, int] = {}
    alias_to_entity_id: dict[str, str] = {}

    def _register_alias(alias: str, entity_id: str):
        key = _normalize_lookup_key(alias)
        if key:
            alias_to_entity_id.setdefault(key, entity_id)

    for item in raw_entities:
        if not isinstance(item, dict):
            continue
        canonical_name = _to_text(item.get("canonical_name") or item.get("name") or item.get("label"))
        if not canonical_name:
            continue
        entity_type = _normalize_entity_type(item.get("type"))
        aliases_raw = item.get("aliases") if isinstance(item.get("aliases"), list) else []
        aliases = []
        for alias in aliases_raw:
            text = _to_text(alias)
            if text and text not in aliases and text != canonical_name:
                aliases.append(text)
        attributes = item.get("attributes") if isinstance(item.get("attributes"), dict) else {}
        external_ids = item.get("external_ids") if isinstance(item.get("external_ids"), dict) else {}
        provenance = item.get("provenance") if isinstance(item.get("provenance"), dict) else {}

        source_name = _to_text(provenance.get("source_name"))
        source_type = _normalize_source_type(provenance.get("source_type"))
        if not source_type:
            key = _normalize_lookup_key(source_name)
            if key in table_map:
                source_type = "structured"
                source_name = table_map[key]
            elif key in file_name_map:
                source_type = "unstructured"
                source_name = file_name_map[key]
        if not source_type:
            source_type = "unstructured"

        confidence_default = 0.78 if source_type == "structured" else 0.68
        confidence = _clamp_confidence(item.get("confidence"), confidence_default)
        status = _to_text(item.get("status")).lower()
        if status not in {"active", "deprecated", "candidate"}:
            status = "active" if confidence >= 0.7 else "candidate"

        entity_id = _to_text(item.get("entity_id"))
        if not entity_id:
            entity_id = _build_entity_id(entity_type, canonical_name, external_ids)

        dedupe_key = f"{entity_type.lower()}::{_normalize_lookup_key(canonical_name)}"
        if dedupe_key in entity_key_to_index:
            idx = entity_key_to_index[dedupe_key]
            old_item = entities[idx]
            old_aliases = old_item.get("aliases") if isinstance(old_item.get("aliases"), list) else []
            merged_aliases = old_aliases[:]
            for alias in aliases:
                if alias not in merged_aliases:
                    merged_aliases.append(alias)
            merged_attributes = {**old_item.get("attributes", {}), **attributes}
            merged_external_ids = {**old_item.get("external_ids", {}), **external_ids}
            old_item["aliases"] = merged_aliases
            old_item["attributes"] = merged_attributes
            old_item["external_ids"] = merged_external_ids
            old_item["confidence"] = max(float(old_item.get("confidence", 0.0)), confidence)
            if old_item.get("status") == "candidate" and status == "active":
                old_item["status"] = "active"
            _register_alias(canonical_name, str(old_item.get("entity_id")))
            for alias in merged_aliases:
                _register_alias(alias, str(old_item.get("entity_id")))
            continue

        entity = {
            "entity_id": entity_id,
            "type": entity_type,
            "canonical_name": canonical_name,
            "aliases": aliases,
            "attributes": attributes,
            "external_ids": external_ids,
            "provenance": {
                "source_type": source_type,
                "source_name": source_name,
                "source_path": _to_text(provenance.get("source_path")),
                "extractor": _to_text(provenance.get("extractor")) or "llm_v1",
                "timestamp": _to_text(provenance.get("timestamp")) or now,
                "record_id": _to_text(provenance.get("record_id")),
            },
            "confidence": confidence,
            "status": status,
        }
        entity_key_to_index[dedupe_key] = len(entities)
        entities.append(entity)
        _register_alias(canonical_name, entity_id)
        for alias in aliases:
            _register_alias(alias, entity_id)

    if not entities:
        for label in fallback_labels:
            text = _to_text(label)
            if not text:
                continue
            entity_type = "Concept"
            entity_id = _build_entity_id(entity_type, text, {})
            entities.append(
                {
                    "entity_id": entity_id,
                    "type": entity_type,
                    "canonical_name": text,
                    "aliases": [],
                    "attributes": {},
                    "external_ids": {},
                    "provenance": {
                        "source_type": "unstructured",
                        "source_name": "fallback",
                        "source_path": "",
                        "extractor": "rule_fallback_v1",
                        "timestamp": now,
                        "record_id": "",
                    },
                    "confidence": 0.52,
                    "status": "candidate",
                }
            )
            _register_alias(text, entity_id)

    entity_id_set = {str(item.get("entity_id")) for item in entities if str(item.get("entity_id"))}
    entity_by_id = {str(item.get("entity_id")): item for item in entities if str(item.get("entity_id"))}

    def _resolve_entity_ref(raw_value: Any) -> str:
        value = _to_text(raw_value)
        if not value:
            return ""
        if value in entity_id_set:
            return value
        key = _normalize_lookup_key(value)
        if key in alias_to_entity_id:
            return alias_to_entity_id[key]
        return ""

    undirected_types = {"same_as", "synonym_of", "antonym_of", "collaborates_with", "near", "adjacent_to"}
    relations: list[dict[str, Any]] = []
    seen_rel = set()
    direction_swapped_count = 0

    for item in raw_relations:
        if not isinstance(item, dict):
            continue
        rel_type = _normalize_relation_type(item.get("type"))
        attributes_raw = item.get("attributes") if isinstance(item.get("attributes"), dict) else {}
        attributes = dict(attributes_raw)
        relation_action_raw = _sanitize_zh_display_name(
            _to_text(item.get("action"))
            or _to_text(attributes.get("action"))
        )
        relation_semantics = _infer_relation_semantics(
            rel_type,
            action=relation_action_raw,
            event_nature=_to_text(item.get("event_nature")) or _to_text(attributes.get("event_nature")),
            provided=_to_text(item.get("relation_semantics")) or _to_text(attributes.get("relation_semantics")),
        )
        if relation_semantics == "action":
            relation_semantics = "static"
        is_action = False
        relation_action = ""
        relation_zh_name = _to_text(
            item.get("zh_name")
            or attributes.get("zh_name")
            or item.get("name")
            or rel_type
        )
        if _is_degraded_relation(
            relation_type=rel_type,
            relation_zh_name=relation_zh_name,
            action=relation_action_raw,
            relation_semantics=relation_semantics,
        ):
            continue

        head_id = _resolve_entity_ref(item.get("head"))
        tail_id = _resolve_entity_ref(item.get("tail"))
        if not head_id or not tail_id or head_id == tail_id:
            continue
        directed = item.get("directed")
        if not isinstance(directed, bool):
            directed = rel_type not in undirected_types

        if directed:
            should_swap, swap_reason = _should_swap_relation_direction(
                rel_type=rel_type,
                relation_semantics=relation_semantics,
                head_entity=entity_by_id.get(head_id),
                tail_entity=entity_by_id.get(tail_id),
            )
            if should_swap:
                head_id, tail_id = tail_id, head_id
                direction_swapped_count += 1
                attributes["direction_corrected"] = True
                attributes["direction_reason"] = swap_reason

        provenance = item.get("provenance") if isinstance(item.get("provenance"), dict) else {}
        source_name = _to_text(provenance.get("source_name"))
        source_type = _normalize_source_type(provenance.get("source_type"))
        if not source_type:
            key = _normalize_lookup_key(source_name)
            if key in table_map:
                source_type = "structured"
                source_name = table_map[key]
            elif key in file_name_map:
                source_type = "unstructured"
                source_name = file_name_map[key]
        if not source_type:
            source_type = "unstructured"
        confidence = _clamp_confidence(item.get("confidence"), 0.72 if source_type == "structured" else 0.6)
        evidence = _to_text(item.get("evidence"))
        attributes["relation_semantics"] = relation_semantics
        attributes["is_action"] = is_action
        attributes["action"] = relation_action

        if not directed and tail_id < head_id:
            head_id, tail_id = tail_id, head_id
        dedupe_key = (
            rel_type,
            head_id,
            tail_id,
            bool(directed),
            relation_semantics,
            relation_action.casefold(),
        )
        if dedupe_key in seen_rel:
            continue
        seen_rel.add(dedupe_key)

        relation_id = _to_text(item.get("relation_id")) or _build_relation_id(rel_type, head_id, tail_id, source_name)
        relations.append(
            {
                "relation_id": relation_id,
                "type": rel_type,
                "head": head_id,
                "tail": tail_id,
                "directed": directed,
                "attributes": attributes,
                "provenance": {
                    "source_type": source_type,
                    "source_name": source_name,
                    "source_path": _to_text(provenance.get("source_path")),
                    "extractor": _to_text(provenance.get("extractor")) or "llm_v1",
                    "timestamp": _to_text(provenance.get("timestamp")) or now,
                    "record_id": _to_text(provenance.get("record_id")),
                },
                "relation_semantics": relation_semantics,
                "is_action": is_action,
                "action": relation_action,
                "evidence": evidence,
                "confidence": confidence,
            }
        )

    if direction_swapped_count > 0:
        logger.warning(
            "execution_modeling_relation_direction: corrected edges=%s total=%s",
            direction_swapped_count,
            len(relations),
        )

    if not relations and fallback_relations:
        for item in fallback_relations:
            source_id = _resolve_entity_ref(item.get("source"))
            target_id = _resolve_entity_ref(item.get("target"))
            if not source_id or not target_id or source_id == target_id:
                continue
            rel_type = "related_to"
            if _is_degraded_relation(
                relation_type=rel_type,
                relation_zh_name="关联",
                action="",
                relation_semantics="static",
            ):
                continue
            dedupe_key = (rel_type, source_id, target_id, True)
            if dedupe_key in seen_rel:
                continue
            seen_rel.add(dedupe_key)
            relations.append(
                {
                    "relation_id": _build_relation_id(rel_type, source_id, target_id, _to_text(item.get("source_name"))),
                    "type": rel_type,
                    "head": source_id,
                    "tail": target_id,
                    "directed": True,
                    "attributes": {
                        "relation_semantics": "static",
                        "is_action": False,
                        "join_source_column": _to_text(item.get("source_path")),
                        "join_target_column": _to_text(item.get("target_field")) or "id",
                        "is_foreign_key": bool(_as_bool(item.get("is_foreign_key"))) or bool(_to_text(item.get("source_path"))),
                    },
                    "provenance": {
                        "source_type": _to_text(item.get("source_type")) or "unstructured",
                        "source_name": _to_text(item.get("source_name")),
                        "source_path": _to_text(item.get("source_path")),
                        "extractor": "rule_fallback_v1",
                        "timestamp": now,
                        "record_id": "",
                    },
                    "relation_semantics": "static",
                    "is_action": False,
                    "join_source_column": _to_text(item.get("source_path")),
                    "join_target_column": _to_text(item.get("target_field")) or "id",
                    "is_foreign_key": bool(_as_bool(item.get("is_foreign_key"))) or bool(_to_text(item.get("source_path"))),
                    "evidence": _to_text(item.get("evidence")),
                    "confidence": 0.52,
                }
            )
    return entities, relations


SQL_IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
ONTO_ENTITY_TABLE_PREFIX = "onto_entity_"
UNSTRUCTURED_DATA_EVENTS_TABLE = "unstructured_data_event_core"
UNSTRUCTURED_DATA_ACTIONS_TABLE = "unstructured_data_action_core"
UNSTRUCTURED_DATA_LOGIC_TABLE = "unstructured_data_logic_core"
UNSTRUCTURED_DATA_ENTITY_CORE_TABLE = "unstructured_data_entity_core"


def _sanitize_table_name(raw_name: Any, *, fallback_seed: str = "entity") -> str:
    original = _to_text(raw_name)
    lowered = original.lower()
    safe = re.sub(r"[^a-z0-9_]+", "_", lowered)
    safe = re.sub(r"_+", "_", safe).strip("_")
    if not safe:
        safe = f"{fallback_seed}_{_hash_token(original or fallback_seed)}"
    if safe[0].isdigit():
        safe = f"t_{safe}"
    if len(safe) > 56:
        safe = safe[:56].rstrip("_")
    if not safe:
        safe = f"{fallback_seed}_{_hash_token(original or fallback_seed)}"
    return safe


def _normalize_entity_target_table_name(raw_name: Any) -> str:
    """
    Normalize extracted entity-type target table name.
    Keep original-style names (no enforced prefix). If legacy prefixed names are
    provided, strip the prefix for compatibility.
    """
    base = _sanitize_table_name(raw_name, fallback_seed="entity")
    if base.startswith(ONTO_ENTITY_TABLE_PREFIX) and len(base) > len(ONTO_ENTITY_TABLE_PREFIX):
        base = _sanitize_table_name(base[len(ONTO_ENTITY_TABLE_PREFIX) :], fallback_seed="entity")
    return base


def _build_external_db_url(conn_row: dict[str, Any]) -> str:
    db_type = _normalize_db_type(conn_row.get("db_type"))
    host = _to_text(conn_row.get("host"))
    port = int(conn_row.get("port") or 0)
    username = _to_text(conn_row.get("username"))
    password = _to_text(conn_row.get("password"))
    database = _to_text(conn_row.get("database_name"))
    user_enc = quote_plus(username)
    pwd_enc = quote_plus(password)
    if db_type == "mysql":
        return (
            f"mysql+pymysql://{user_enc}:{pwd_enc}@{host}:{port}/{database}"
            "?connect_timeout=5&read_timeout=10&write_timeout=10"
        )
    if db_type == "postgresql":
        stmt_timeout = quote_plus("-c statement_timeout=10000")
        return (
            f"postgresql+psycopg2://{user_enc}:{pwd_enc}@{host}:{port}/{database}"
            f"?connect_timeout=5&options={stmt_timeout}"
        )
    if db_type == "sqlite":
        return f"sqlite:///{database}"
    raise HTTPException(status_code=400, detail=f"Unsupported db_type: {db_type}")


def _quote_sql_identifier(name: str, db_type: str) -> str:
    if not SQL_IDENTIFIER_RE.fullmatch(name):
        raise HTTPException(status_code=400, detail=f"非法表名: {name}")
    if db_type == "mysql":
        return f"`{name}`"
    return f"\"{name}\""


def _external_list_tables(conn_row: dict[str, Any]) -> set[str]:
    db_type = _normalize_db_type(conn_row.get("db_type"))
    database_name = _to_text(conn_row.get("database_name")).strip()
    url = _build_external_db_url(conn_row)
    engine = create_engine(url, pool_pre_ping=True)
    if db_type == "mysql":
        if database_name:
            escaped = database_name.replace("`", "``")
            list_sql = f"SHOW FULL TABLES FROM `{escaped}`"
        else:
            list_sql = "SHOW FULL TABLES"
    elif db_type == "postgresql":
        list_sql = "SELECT table_name FROM information_schema.tables WHERE table_schema = 'public'"
    elif db_type == "sqlite":
        list_sql = "SELECT name AS table_name FROM sqlite_master WHERE type='table'"
    else:
        raise HTTPException(status_code=400, detail=f"Unsupported db_type: {db_type}")
    try:
        with engine.connect() as conn:
            rows = conn.execute(text(list_sql)).fetchall()
        return {_to_text(row[0]) for row in rows if _to_text(row[0])}
    except SQLAlchemyError as exc:
        raise HTTPException(status_code=400, detail=f"读取目标数据库表失败: {exc}") from exc
    finally:
        engine.dispose()


def _external_count_table_rows(
    conn_row: dict[str, Any],
    table_name: str,
    *,
    workspace_id: int,
    model_version_key: str = "",
    version_id: int | None = None,
    version_id_is_null: bool = False,
) -> int:
    db_type = _normalize_db_type(conn_row.get("db_type"))
    quoted = _quote_sql_identifier(table_name, db_type)
    where_sql = "workspace_id = :workspace_id"
    params: dict[str, Any] = {"workspace_id": workspace_id}
    if table_name in {
        UNSTRUCTURED_DATA_EVENTS_TABLE,
        UNSTRUCTURED_DATA_ACTIONS_TABLE,
        UNSTRUCTURED_DATA_LOGIC_TABLE,
        UNSTRUCTURED_DATA_ENTITY_CORE_TABLE,
    }:
        if version_id_is_null:
            where_sql += " AND version_id IS NULL"
        elif version_id is not None:
            where_sql += " AND COALESCE(version_id, 0) = :version_id"
            params["version_id"] = max(0, _safe_int(version_id, 0))
    if table_name in {
        UNSTRUCTURED_DATA_EVENTS_TABLE,
        UNSTRUCTURED_DATA_ACTIONS_TABLE,
        UNSTRUCTURED_DATA_LOGIC_TABLE,
    } and _to_text(model_version_key):
        where_sql += " AND model_version_key = :model_version_key"
        params["model_version_key"] = _to_text(model_version_key)
    query = text(f"SELECT COUNT(*) AS cnt FROM {quoted} WHERE {where_sql}")
    url = _build_external_db_url(conn_row)
    engine = create_engine(url, pool_pre_ping=True)
    try:
        with engine.connect() as conn:
            value = conn.execute(query, params).scalar()
        return _safe_int(value, 0)
    except SQLAlchemyError as exc:
        raise HTTPException(status_code=400, detail=f"统计目标表记录数失败[{table_name}]: {exc}") from exc
    finally:
        engine.dispose()


def _external_has_entity_table_schema(conn_row: dict[str, Any], table_name: str) -> bool:
    db_type = _normalize_db_type(conn_row.get("db_type"))
    url = _build_external_db_url(conn_row)
    engine = create_engine(url, pool_pre_ping=True)
    required_columns = {
        "workspace_id",
        "entity_id",
        "canonical_name",
        "raw_type",
        "aliases_json",
        "attributes_json",
        "external_ids_json",
        "provenance_json",
        "confidence",
        "status",
        "created_at",
    }
    try:
        with engine.connect() as conn:
            if db_type == "mysql":
                rows = conn.execute(
                    text(
                        """
                        SELECT column_name
                        FROM information_schema.columns
                        WHERE table_schema = DATABASE()
                          AND table_name = :table_name
                        """
                    ),
                    {"table_name": table_name},
                ).fetchall()
                column_names = {_to_text(row[0]).lower() for row in rows if _to_text(row[0])}
            elif db_type == "postgresql":
                rows = conn.execute(
                    text(
                        """
                        SELECT column_name
                        FROM information_schema.columns
                        WHERE table_schema = 'public'
                          AND table_name = :table_name
                        """
                    ),
                    {"table_name": table_name},
                ).fetchall()
                column_names = {_to_text(row[0]).lower() for row in rows if _to_text(row[0])}
            elif db_type == "sqlite":
                quoted = _quote_sql_identifier(table_name, db_type)
                rows = conn.execute(text(f"PRAGMA table_info({quoted})")).fetchall()
                # PRAGMA table_info: cid, name, type, notnull, dflt_value, pk
                column_names = {_to_text(row[1]).lower() for row in rows if len(row) > 1 and _to_text(row[1])}
            else:
                return False
        return required_columns.issubset(column_names)
    except SQLAlchemyError:
        return False
    finally:
        engine.dispose()


def _ensure_external_entity_table(conn_row: dict[str, Any], table_name: str) -> None:
    db_type = _normalize_db_type(conn_row.get("db_type"))
    quoted = _quote_sql_identifier(table_name, db_type)
    if db_type == "postgresql":
        ddl = f"""
        CREATE TABLE IF NOT EXISTS {quoted} (
            id BIGSERIAL PRIMARY KEY,
            workspace_id BIGINT NOT NULL,
            entity_id VARCHAR(128) NOT NULL,
            canonical_name TEXT NOT NULL,
            raw_type TEXT NOT NULL,
            aliases_json TEXT NOT NULL,
            attributes_json TEXT NOT NULL,
            external_ids_json TEXT NOT NULL,
            provenance_json TEXT NOT NULL,
            confidence DOUBLE PRECISION NOT NULL,
            status VARCHAR(32) NOT NULL,
            created_at TEXT NOT NULL,
            UNIQUE(workspace_id, entity_id)
        )
        """
    elif db_type == "mysql":
        ddl = f"""
        CREATE TABLE IF NOT EXISTS {quoted} (
            id BIGINT PRIMARY KEY AUTO_INCREMENT,
            workspace_id BIGINT NOT NULL,
            entity_id VARCHAR(128) NOT NULL,
            canonical_name TEXT NOT NULL,
            raw_type VARCHAR(64) NOT NULL,
            aliases_json TEXT NOT NULL,
            attributes_json TEXT NOT NULL,
            external_ids_json TEXT NOT NULL,
            provenance_json TEXT NOT NULL,
            confidence DOUBLE NOT NULL,
            status VARCHAR(32) NOT NULL,
            created_at TEXT NOT NULL,
            UNIQUE KEY uq_workspace_entity (workspace_id, entity_id)
        )
        """
    elif db_type == "sqlite":
        ddl = f"""
        CREATE TABLE IF NOT EXISTS {quoted} (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            workspace_id BIGINT NOT NULL,
            entity_id TEXT NOT NULL,
            canonical_name TEXT NOT NULL,
            raw_type TEXT NOT NULL,
            aliases_json TEXT NOT NULL,
            attributes_json TEXT NOT NULL,
            external_ids_json TEXT NOT NULL,
            provenance_json TEXT NOT NULL,
            confidence REAL NOT NULL,
            status TEXT NOT NULL,
            created_at TEXT NOT NULL,
            UNIQUE(workspace_id, entity_id)
        )
        """
    else:
        raise HTTPException(status_code=400, detail=f"Unsupported db_type: {db_type}")

    url = _build_external_db_url(conn_row)
    engine = create_engine(url, pool_pre_ping=True)
    try:
        with engine.begin() as conn:
            conn.execute(text(ddl))
    except SQLAlchemyError as exc:
        raise HTTPException(status_code=400, detail=f"创建目标表失败[{table_name}]: {exc}") from exc
    finally:
        engine.dispose()


def _persist_entities_to_external_table(
    conn_row: dict[str, Any],
    table_name: str,
    ws_id: int,
    entities: list[dict[str, Any]],
) -> int:
    if not entities:
        return 0
    db_type = _normalize_db_type(conn_row.get("db_type"))
    quoted = _quote_sql_identifier(table_name, db_type)
    delete_sql = text(f"DELETE FROM {quoted} WHERE workspace_id = :workspace_id AND entity_id = :entity_id")
    insert_sql = text(
        f"""
        INSERT INTO {quoted}
        (workspace_id, entity_id, canonical_name, raw_type, aliases_json, attributes_json, external_ids_json, provenance_json, confidence, status, created_at)
        VALUES
        (:workspace_id, :entity_id, :canonical_name, :raw_type, :aliases_json, :attributes_json, :external_ids_json, :provenance_json, :confidence, :status, :created_at)
        """
    )
    now = _now()
    url = _build_external_db_url(conn_row)
    engine = create_engine(url, pool_pre_ping=True)
    saved = 0
    try:
        with engine.begin() as conn:
            for item in entities:
                entity_id = _to_text(item.get("entity_id"))
                if not entity_id:
                    continue
                payload = {
                    "workspace_id": ws_id,
                    "entity_id": entity_id,
                    "canonical_name": _to_text(item.get("canonical_name")),
                    "raw_type": _to_text(item.get("type")) or "Concept",
                    "aliases_json": json.dumps(item.get("aliases") if isinstance(item.get("aliases"), list) else [], ensure_ascii=False),
                    "attributes_json": json.dumps(item.get("attributes") if isinstance(item.get("attributes"), dict) else {}, ensure_ascii=False),
                    "external_ids_json": json.dumps(item.get("external_ids") if isinstance(item.get("external_ids"), dict) else {}, ensure_ascii=False),
                    "provenance_json": json.dumps(item.get("provenance") if isinstance(item.get("provenance"), dict) else {}, ensure_ascii=False),
                    "confidence": float(item.get("confidence") or 0.0),
                    "status": _to_text(item.get("status")) or "active",
                    "created_at": now,
                }
                conn.execute(delete_sql, {"workspace_id": ws_id, "entity_id": entity_id})
                conn.execute(insert_sql, payload)
                saved += 1
    except SQLAlchemyError as exc:
        raise HTTPException(status_code=400, detail=f"写入目标表失败[{table_name}]: {exc}") from exc
    finally:
        engine.dispose()
    return saved


def _build_content_excerpt(value: Any, *, limit: int = 360) -> str:
    text_value = re.sub(r"\s+", " ", _to_text(value)).strip()
    if not text_value:
        return ""
    if len(text_value) <= limit:
        return text_value
    return text_value[:limit].rstrip() + " ..."


def _ensure_external_unstructured_record_table(conn_row: dict[str, Any], table_name: str) -> None:
    db_type = _normalize_db_type(conn_row.get("db_type"))
    quoted = _quote_sql_identifier(table_name, db_type)
    is_event_core = table_name == UNSTRUCTURED_DATA_EVENTS_TABLE
    is_action_core = table_name == UNSTRUCTURED_DATA_ACTIONS_TABLE
    is_logic_core = table_name == UNSTRUCTURED_DATA_LOGIC_TABLE
    is_entity_core = table_name == UNSTRUCTURED_DATA_ENTITY_CORE_TABLE
    if is_event_core:
        if db_type == "postgresql":
            ddl = f"""
            CREATE TABLE IF NOT EXISTS {quoted} (
                id BIGSERIAL PRIMARY KEY,
                workspace_id BIGINT NOT NULL,
                version_id BIGINT DEFAULT NULL,
                model_version_key TEXT NOT NULL,
                source_doc_id TEXT NOT NULL,
                source_doc_name TEXT NOT NULL,
                record_key TEXT NOT NULL,
                event_class TEXT NOT NULL,
                event_zh_name TEXT NOT NULL,
                at_time TEXT NOT NULL,
                at_place TEXT NOT NULL,
                has_participant TEXT NOT NULL,
                has_result TEXT NOT NULL,
                has_precondition TEXT NOT NULL,
                instance TEXT NOT NULL,
                created_at TEXT NOT NULL,
                UNIQUE(workspace_id, model_version_key, record_key)
            )
            """
        elif db_type == "mysql":
            ddl = f"""
            CREATE TABLE IF NOT EXISTS {quoted} (
                id BIGINT PRIMARY KEY AUTO_INCREMENT,
                workspace_id BIGINT NOT NULL,
                version_id BIGINT NULL DEFAULT NULL,
                model_version_key VARCHAR(128) NOT NULL,
                source_doc_id TEXT NOT NULL,
                source_doc_name TEXT NOT NULL,
                record_key VARCHAR(255) NOT NULL,
                event_class TEXT NOT NULL,
                event_zh_name TEXT NOT NULL,
                at_time TEXT NOT NULL,
                at_place TEXT NOT NULL,
                has_participant LONGTEXT NOT NULL,
                has_result TEXT NOT NULL,
                has_precondition TEXT NOT NULL,
                instance LONGTEXT NOT NULL,
                created_at TEXT NOT NULL,
                UNIQUE KEY uq_ws_mv_record (workspace_id, model_version_key, record_key)
            )
            """
        elif db_type == "sqlite":
            ddl = f"""
            CREATE TABLE IF NOT EXISTS {quoted} (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                workspace_id BIGINT NOT NULL,
                version_id BIGINT,
                model_version_key TEXT NOT NULL,
                source_doc_id TEXT NOT NULL,
                source_doc_name TEXT NOT NULL,
                record_key TEXT NOT NULL,
                event_class TEXT NOT NULL,
                event_zh_name TEXT NOT NULL,
                at_time TEXT NOT NULL,
                at_place TEXT NOT NULL,
                has_participant TEXT NOT NULL,
                has_result TEXT NOT NULL,
                has_precondition TEXT NOT NULL,
                instance TEXT NOT NULL,
                created_at TEXT NOT NULL,
                UNIQUE(workspace_id, model_version_key, record_key)
            )
            """
        else:
            raise HTTPException(status_code=400, detail=f"Unsupported db_type: {db_type}")
    elif is_action_core:
        if db_type == "postgresql":
            ddl = f"""
            CREATE TABLE IF NOT EXISTS {quoted} (
                id BIGSERIAL PRIMARY KEY,
                workspace_id BIGINT NOT NULL,
                version_id BIGINT DEFAULT NULL,
                model_version_key TEXT NOT NULL,
                source_doc_id TEXT NOT NULL,
                source_doc_name TEXT NOT NULL,
                record_key TEXT NOT NULL,
                action_class TEXT NOT NULL,
                action_name TEXT NOT NULL,
                action_zh_name TEXT NOT NULL,
                agent TEXT NOT NULL,
                target TEXT NOT NULL,
                instance TEXT NOT NULL,
                purpose TEXT NOT NULL,
                manner TEXT NOT NULL,
                implementation_code TEXT NOT NULL,
                created_at TEXT NOT NULL,
                UNIQUE(workspace_id, model_version_key, record_key)
            )
            """
        elif db_type == "mysql":
            ddl = f"""
            CREATE TABLE IF NOT EXISTS {quoted} (
                id BIGINT PRIMARY KEY AUTO_INCREMENT,
                workspace_id BIGINT NOT NULL,
                version_id BIGINT NULL DEFAULT NULL,
                model_version_key VARCHAR(128) NOT NULL,
                source_doc_id TEXT NOT NULL,
                source_doc_name TEXT NOT NULL,
                record_key VARCHAR(255) NOT NULL,
                action_class TEXT NOT NULL,
                action_name TEXT NOT NULL,
                action_zh_name TEXT NOT NULL,
                agent TEXT NOT NULL,
                target TEXT NOT NULL,
                instance LONGTEXT NOT NULL,
                purpose TEXT NOT NULL,
                manner TEXT NOT NULL,
                implementation_code TEXT NOT NULL,
                created_at TEXT NOT NULL,
                UNIQUE KEY uq_ws_mv_record (workspace_id, model_version_key, record_key)
            )
            """
        elif db_type == "sqlite":
            ddl = f"""
            CREATE TABLE IF NOT EXISTS {quoted} (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                workspace_id BIGINT NOT NULL,
                version_id BIGINT,
                model_version_key TEXT NOT NULL,
                source_doc_id TEXT NOT NULL,
                source_doc_name TEXT NOT NULL,
                record_key TEXT NOT NULL,
                action_class TEXT NOT NULL,
                action_name TEXT NOT NULL,
                action_zh_name TEXT NOT NULL,
                agent TEXT NOT NULL,
                target TEXT NOT NULL,
                instance TEXT NOT NULL,
                purpose TEXT NOT NULL,
                manner TEXT NOT NULL,
                implementation_code TEXT NOT NULL,
                created_at TEXT NOT NULL,
                UNIQUE(workspace_id, model_version_key, record_key)
            )
            """
        else:
            raise HTTPException(status_code=400, detail=f"Unsupported db_type: {db_type}")
    elif is_logic_core:
        if db_type == "postgresql":
            ddl = f"""
            CREATE TABLE IF NOT EXISTS {quoted} (
                id BIGSERIAL PRIMARY KEY,
                workspace_id BIGINT NOT NULL,
                version_id BIGINT DEFAULT NULL,
                model_version_key TEXT NOT NULL,
                source_doc_id TEXT NOT NULL,
                source_doc_name TEXT NOT NULL,
                record_key TEXT NOT NULL,
                record_name TEXT NOT NULL,
                record_zh_name TEXT NOT NULL,
                title TEXT NOT NULL,
                content TEXT NOT NULL,
                involved_entities TEXT NOT NULL,
                created_at TEXT NOT NULL,
                UNIQUE(workspace_id, model_version_key, record_key)
            )
            """
        elif db_type == "mysql":
            ddl = f"""
            CREATE TABLE IF NOT EXISTS {quoted} (
                id BIGINT PRIMARY KEY AUTO_INCREMENT,
                workspace_id BIGINT NOT NULL,
                version_id BIGINT NULL DEFAULT NULL,
                model_version_key VARCHAR(128) NOT NULL,
                source_doc_id TEXT NOT NULL,
                source_doc_name TEXT NOT NULL,
                record_key VARCHAR(255) NOT NULL,
                record_name TEXT NOT NULL,
                record_zh_name TEXT NOT NULL,
                title TEXT NOT NULL,
                content LONGTEXT NOT NULL,
                involved_entities LONGTEXT NOT NULL,
                created_at TEXT NOT NULL,
                UNIQUE KEY uq_ws_mv_record (workspace_id, model_version_key, record_key)
            )
            """
        elif db_type == "sqlite":
            ddl = f"""
            CREATE TABLE IF NOT EXISTS {quoted} (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                workspace_id BIGINT NOT NULL,
                version_id BIGINT,
                model_version_key TEXT NOT NULL,
                source_doc_id TEXT NOT NULL,
                source_doc_name TEXT NOT NULL,
                record_key TEXT NOT NULL,
                record_name TEXT NOT NULL,
                record_zh_name TEXT NOT NULL,
                title TEXT NOT NULL,
                content TEXT NOT NULL,
                involved_entities TEXT NOT NULL,
                created_at TEXT NOT NULL,
                UNIQUE(workspace_id, model_version_key, record_key)
            )
            """
        else:
            raise HTTPException(status_code=400, detail=f"Unsupported db_type: {db_type}")
    else:
        if db_type == "postgresql":
            ddl = f"""
            CREATE TABLE IF NOT EXISTS {quoted} (
                id BIGSERIAL PRIMARY KEY,
                workspace_id BIGINT NOT NULL,
                version_id BIGINT DEFAULT NULL,
                source_doc_id TEXT NOT NULL,
                source_doc_name TEXT NOT NULL,
                record_key TEXT NOT NULL,
                record_name TEXT NOT NULL,
                record_zh_name TEXT NOT NULL,
                source_content TEXT NOT NULL,
                content_excerpt TEXT NOT NULL,
                attributes_json TEXT NOT NULL,
                created_at TEXT NOT NULL,
                UNIQUE(workspace_id, version_id, record_key)
            )
            """
        elif db_type == "mysql":
            ddl = f"""
            CREATE TABLE IF NOT EXISTS {quoted} (
                id BIGINT PRIMARY KEY AUTO_INCREMENT,
                workspace_id BIGINT NOT NULL,
                version_id BIGINT NULL DEFAULT NULL,
                source_doc_id TEXT NOT NULL,
                source_doc_name TEXT NOT NULL,
                record_key VARCHAR(255) NOT NULL,
                record_name TEXT NOT NULL,
                record_zh_name TEXT NOT NULL,
                source_content LONGTEXT NOT NULL,
                content_excerpt TEXT NOT NULL,
                attributes_json LONGTEXT NOT NULL,
                created_at TEXT NOT NULL,
                UNIQUE KEY uq_workspace_record (workspace_id, version_id, record_key)
            )
            """
        elif db_type == "sqlite":
            ddl = f"""
            CREATE TABLE IF NOT EXISTS {quoted} (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                workspace_id BIGINT NOT NULL,
                version_id BIGINT,
                source_doc_id TEXT NOT NULL,
                source_doc_name TEXT NOT NULL,
                record_key TEXT NOT NULL,
                record_name TEXT NOT NULL,
                record_zh_name TEXT NOT NULL,
                source_content TEXT NOT NULL,
                content_excerpt TEXT NOT NULL,
                attributes_json TEXT NOT NULL,
                created_at TEXT NOT NULL,
                UNIQUE(workspace_id, version_id, record_key)
            )
            """
        else:
            raise HTTPException(status_code=400, detail=f"Unsupported db_type: {db_type}")

    url = _build_external_db_url(conn_row)
    engine = create_engine(url, pool_pre_ping=True)
    try:
        with engine.begin() as conn:
            conn.execute(text(ddl))
            # Backward-compat migration: align unstructured core table columns.
            if is_event_core or is_action_core or is_logic_core or is_entity_core:
                try:
                    if db_type == "mysql":
                        rows = conn.execute(
                            text(
                                """
                                SELECT column_name
                                FROM information_schema.columns
                                WHERE table_schema = DATABASE()
                                  AND table_name = :table_name
                                """
                            ),
                            {"table_name": table_name},
                        ).fetchall()
                        column_names = {_to_text(row[0]).lower() for row in rows if _to_text(row[0])}
                    elif db_type == "postgresql":
                        rows = conn.execute(
                            text(
                                """
                                SELECT column_name
                                FROM information_schema.columns
                                WHERE table_schema = 'public'
                                  AND table_name = :table_name
                                """
                            ),
                            {"table_name": table_name},
                        ).fetchall()
                        column_names = {_to_text(row[0]).lower() for row in rows if _to_text(row[0])}
                    elif db_type == "sqlite":
                        rows = conn.execute(text(f"PRAGMA table_info({quoted})")).fetchall()
                        column_names = {_to_text(row[1]).lower() for row in rows if len(row) > 1 and _to_text(row[1])}
                    else:
                        column_names = set()

                    column_lookup = {name.casefold(): name for name in column_names}

                    def _has_column(name: str) -> bool:
                        return name.casefold() in column_lookup

                    def _quoted_col(name: str) -> str:
                        actual_name = _to_text(column_lookup.get(name.casefold()) or name)
                        return _quote_sql_identifier(actual_name, db_type)

                    def _add_text_column(name: str) -> None:
                        if _has_column(name):
                            return
                        if db_type == "mysql":
                            col_def = "LONGTEXT NULL"
                        else:
                            col_def = "TEXT"
                        conn.execute(
                            text(
                                f"ALTER TABLE {quoted} ADD COLUMN {_quote_sql_identifier(name, db_type)} {col_def}"
                            )
                        )
                        column_lookup[name.casefold()] = name

                    def _add_bigint_column(name: str) -> None:
                        if _has_column(name):
                            return
                        if db_type == "mysql":
                            col_def = "BIGINT NULL DEFAULT NULL"
                        else:
                            col_def = "BIGINT"
                        conn.execute(
                            text(
                                f"ALTER TABLE {quoted} ADD COLUMN {_quote_sql_identifier(name, db_type)} {col_def}"
                            )
                        )
                        column_lookup[name.casefold()] = name

                    def _drop_column(name: str) -> None:
                        if not _has_column(name):
                            return
                        conn.execute(text(f"ALTER TABLE {quoted} DROP COLUMN {_quoted_col(name)}"))
                        column_lookup.pop(name.casefold(), None)

                    def _ensure_version_id_nullable() -> None:
                        if not _has_column("version_id"):
                            return
                        try:
                            if db_type == "postgresql":
                                conn.execute(
                                    text(
                                        f"ALTER TABLE {quoted} "
                                        f"ALTER COLUMN {_quoted_col('version_id')} DROP NOT NULL"
                                    )
                                )
                            elif db_type == "mysql":
                                conn.execute(
                                    text(
                                        f"ALTER TABLE {quoted} "
                                        f"MODIFY COLUMN {_quoted_col('version_id')} BIGINT NULL DEFAULT NULL"
                                    )
                                )
                        except SQLAlchemyError as alter_exc:
                            logger.warning(
                                "ensure_external_unstructured_record_table: version_id nullable migration skipped table=%s error=%s",
                                table_name,
                                alter_exc,
                            )

                    def _sync_text_column(dst: str, src: str) -> None:
                        if not _has_column(dst) or not _has_column(src):
                            return
                        conn.execute(
                            text(
                                f"UPDATE {quoted} "
                                f"SET {_quoted_col(dst)} = {_quoted_col(src)} "
                                f"WHERE COALESCE({_quoted_col(dst)}, '') = '' "
                                f"AND COALESCE({_quoted_col(src)}, '') <> ''"
                            )
                        )

                    if not _has_column("version_id"):
                        _add_bigint_column("version_id")
                    _ensure_version_id_nullable()

                    if is_action_core:
                        if not _has_column("instance"):
                            _add_text_column("instance")
                        if _has_column("instrument"):
                            try:
                                conn.execute(
                                    text(
                                        f"UPDATE {quoted} "
                                        f"SET {_quote_sql_identifier('instance', db_type)} = {_quoted_col('instrument')} "
                                        f"WHERE COALESCE({_quote_sql_identifier('instance', db_type)}, '') = ''"
                                    )
                                )
                            except SQLAlchemyError as sync_exc:
                                logger.warning(
                                    "ensure_external_unstructured_record_table: sync instrument->instance skipped table=%s error=%s",
                                    table_name,
                                    sync_exc,
                                )
                            try:
                                _drop_column("instrument")
                            except SQLAlchemyError as drop_exc:
                                logger.warning(
                                    "ensure_external_unstructured_record_table: drop instrument skipped table=%s error=%s",
                                    table_name,
                                    drop_exc,
                                )
                        for deprecated_col in (
                            "start_time",
                            "end_time",
                            "core_elements_json",
                            "occurs_at",
                            "located_at",
                            "participants_json",
                            "result_text",
                            "precondition_text",
                            "content_excerpt",
                        ):
                            try:
                                _drop_column(deprecated_col)
                            except SQLAlchemyError as drop_exc:
                                logger.warning(
                                    "ensure_external_unstructured_record_table: drop column skipped table=%s column=%s error=%s",
                                    table_name,
                                    deprecated_col,
                                    drop_exc,
                                )
                    elif is_event_core:
                        for required_col in (
                            "at_time",
                            "at_place",
                            "has_participant",
                            "has_result",
                            "has_precondition",
                            "instance",
                        ):
                            if not _has_column(required_col):
                                _add_text_column(required_col)

                        try:
                            _sync_text_column("at_time", "occurs_at")
                            _sync_text_column("at_time", "start_time")
                            _sync_text_column("at_place", "located_at")
                            _sync_text_column("has_participant", "participants_json")
                            _sync_text_column("has_result", "result_text")
                            _sync_text_column("has_precondition", "precondition_text")
                            _sync_text_column("instance", "participants_json")
                        except SQLAlchemyError as sync_exc:
                            logger.warning(
                                "ensure_external_unstructured_record_table: sync legacy event columns skipped table=%s error=%s",
                                table_name,
                                sync_exc,
                            )

                        for deprecated_col in (
                            "start_time",
                            "end_time",
                            "core_elements_json",
                            "occurs_at",
                            "located_at",
                            "participants_json",
                            "result_text",
                            "precondition_text",
                            "content_excerpt",
                        ):
                            try:
                                _drop_column(deprecated_col)
                            except SQLAlchemyError as drop_exc:
                                logger.warning(
                                    "ensure_external_unstructured_record_table: drop column skipped table=%s column=%s error=%s",
                                    table_name,
                                    deprecated_col,
                                    drop_exc,
                                )
                    elif is_logic_core:
                        for required_col in (
                            "record_name",
                            "record_zh_name",
                            "title",
                            "content",
                            "involved_entities",
                        ):
                            if not _has_column(required_col):
                                _add_text_column(required_col)
                        try:
                            _sync_text_column("record_name", "title")
                            _sync_text_column("record_zh_name", "record_name")
                            _sync_text_column("record_zh_name", "title")
                        except SQLAlchemyError as sync_exc:
                            logger.warning(
                                "ensure_external_unstructured_record_table: sync logic columns skipped table=%s error=%s",
                                table_name,
                                sync_exc,
                            )
                except SQLAlchemyError as inspect_exc:
                    logger.warning(
                        "ensure_external_unstructured_record_table: inspect columns skipped table=%s error=%s",
                        table_name,
                        inspect_exc,
                    )
    except SQLAlchemyError as exc:
        raise HTTPException(status_code=400, detail=f"创建目标表失败[{table_name}]: {exc}") from exc
    finally:
        engine.dispose()


def _persist_unstructured_records_to_external_table(
    conn_row: dict[str, Any],
    table_name: str,
    ws_id: int,
    records: list[dict[str, Any]],
    *,
    model_version_key: str = "",
    version_id: int | None = None,
) -> int:
    db_type = _normalize_db_type(conn_row.get("db_type"))
    quoted = _quote_sql_identifier(table_name, db_type)
    is_event_core = table_name == UNSTRUCTURED_DATA_EVENTS_TABLE
    is_action_core = table_name == UNSTRUCTURED_DATA_ACTIONS_TABLE
    is_logic_core = table_name == UNSTRUCTURED_DATA_LOGIC_TABLE
    is_entity_core = table_name == UNSTRUCTURED_DATA_ENTITY_CORE_TABLE
    use_draft_version = version_id is None
    version_scope_id = None if use_draft_version else max(0, _safe_int(version_id, 0))
    payload_version_id: int | None = version_scope_id
    event_insert_specs: list[tuple[str, str]] = []
    event_insert_bind_names: list[str] = []
    action_insert_specs: list[tuple[str, str]] = []
    action_insert_bind_names: list[str] = []
    logic_insert_specs: list[tuple[str, str]] = []
    logic_insert_bind_names: list[str] = []
    entity_insert_specs: list[tuple[str, str]] = []
    entity_insert_bind_names: list[str] = []
    if is_event_core:
        event_columns = _get_external_table_columns(conn_row, table_name)
        event_column_lookup = {
            _to_text(col.get("name")).casefold(): _to_text(col.get("name"))
            for col in event_columns
            if _to_text(col.get("name"))
        }
        event_column_meta_lookup = {
            _to_text(col.get("name")).casefold(): col
            for col in event_columns
            if _to_text(col.get("name"))
        }
        event_version_meta = event_column_meta_lookup.get("version_id")
        event_version_nullable = (event_version_meta or {}).get("nullable") is not False
        if use_draft_version:
            payload_version_id = None if event_version_nullable else 0
        required_event_cols = {
            "workspace_id",
            "version_id",
            "model_version_key",
            "source_doc_id",
            "source_doc_name",
            "record_key",
            "event_class",
            "event_zh_name",
            "at_time",
            "at_place",
            "has_participant",
            "has_result",
            "has_precondition",
            "instance",
            "created_at",
        }
        missing_required_event_cols = sorted(
            col
            for col in required_event_cols
            if col.casefold() not in event_column_lookup
        )
        if missing_required_event_cols:
            raise HTTPException(
                status_code=400,
                detail=f"目标表缺少字段[{table_name}]: {', '.join(missing_required_event_cols)}",
            )
        legacy_event_cols = {
            "start_time",
            "end_time",
            "core_elements_json",
            "occurs_at",
            "located_at",
            "participants_json",
            "result_text",
            "precondition_text",
        }
        existing_legacy_event_cols = sorted(
            event_column_lookup.get(col.casefold()) or col
            for col in legacy_event_cols
            if col.casefold() in event_column_lookup
        )
        if existing_legacy_event_cols:
            raise HTTPException(
                status_code=400,
                detail=f"目标表存在已废弃字段[{table_name}]: {', '.join(existing_legacy_event_cols)}",
            )
        if use_draft_version:
            delete_sql = text(
                f"DELETE FROM {quoted} WHERE workspace_id = :workspace_id AND (version_id IS NULL OR version_id = 0)"
            )
        else:
            delete_sql = text(
                f"DELETE FROM {quoted} WHERE workspace_id = :workspace_id AND COALESCE(version_id, 0) = :version_id"
            )
        event_payload_key_order = [
            "workspace_id",
            "version_id",
            "model_version_key",
            "source_doc_id",
            "source_doc_name",
            "record_key",
            "event_class",
            "event_zh_name",
            "at_time",
            "at_place",
            "has_participant",
            "has_result",
            "has_precondition",
            "instance",
            "created_at",
        ]
        for payload_key in event_payload_key_order:
            column_name = event_column_lookup.get(payload_key.casefold())
            if not column_name:
                continue
            event_insert_specs.append((column_name, payload_key))
        if not event_insert_specs:
            raise HTTPException(status_code=400, detail=f"目标表缺少可写入字段[{table_name}]")
        event_insert_bind_names = [f"p{idx}" for idx, _ in enumerate(event_insert_specs)]
        insert_sql = text(
            f"""
            INSERT INTO {quoted}
            ({", ".join(_quote_sql_identifier(column_name, db_type) for column_name, _ in event_insert_specs)})
            VALUES
            ({", ".join(f":{name}" for name in event_insert_bind_names)})
            """
        )
    elif is_action_core:
        action_columns = _get_external_table_columns(conn_row, table_name)
        action_column_lookup = {
            _to_text(col.get("name")).casefold(): _to_text(col.get("name"))
            for col in action_columns
            if _to_text(col.get("name"))
        }
        action_column_meta_lookup = {
            _to_text(col.get("name")).casefold(): col
            for col in action_columns
            if _to_text(col.get("name"))
        }
        action_version_meta = action_column_meta_lookup.get("version_id")
        action_version_nullable = (action_version_meta or {}).get("nullable") is not False
        if use_draft_version:
            payload_version_id = None if action_version_nullable else 0
        required_action_cols = {
            "workspace_id",
            "version_id",
            "model_version_key",
            "source_doc_id",
            "source_doc_name",
            "record_key",
            "action_class",
            "action_name",
            "action_zh_name",
            "agent",
            "target",
            "instance",
            "purpose",
            "manner",
            "implementation_code",
            "created_at",
        }
        missing_required_action_cols = sorted(
            col
            for col in required_action_cols
            if col.casefold() not in action_column_lookup
        )
        if missing_required_action_cols:
            raise HTTPException(
                status_code=400,
                detail=f"目标表缺少字段[{table_name}]: {', '.join(missing_required_action_cols)}",
            )
        legacy_action_cols = {
            "instrument",
            "start_time",
            "end_time",
            "core_elements_json",
            "occurs_at",
            "located_at",
            "participants_json",
            "result_text",
            "precondition_text",
        }
        existing_legacy_action_cols = sorted(
            action_column_lookup.get(col.casefold()) or col
            for col in legacy_action_cols
            if col.casefold() in action_column_lookup
        )
        if existing_legacy_action_cols:
            raise HTTPException(
                status_code=400,
                detail=f"目标表存在已废弃字段[{table_name}]: {', '.join(existing_legacy_action_cols)}",
            )
        if use_draft_version:
            delete_sql = text(
                f"DELETE FROM {quoted} WHERE workspace_id = :workspace_id AND (version_id IS NULL OR version_id = 0)"
            )
        else:
            delete_sql = text(
                f"DELETE FROM {quoted} WHERE workspace_id = :workspace_id AND COALESCE(version_id, 0) = :version_id"
            )
        action_payload_key_order = [
            "workspace_id",
            "version_id",
            "model_version_key",
            "source_doc_id",
            "source_doc_name",
            "record_key",
            "action_class",
            "action_name",
            "action_zh_name",
            "agent",
            "target",
            "instance",
            "purpose",
            "manner",
            "implementation_code",
            "created_at",
        ]
        for payload_key in action_payload_key_order:
            column_name = action_column_lookup.get(payload_key.casefold())
            if not column_name:
                continue
            action_insert_specs.append((column_name, payload_key))
        if not action_insert_specs:
            raise HTTPException(status_code=400, detail=f"目标表缺少可写入字段[{table_name}]")
        action_insert_bind_names = [f"p{idx}" for idx, _ in enumerate(action_insert_specs)]
        insert_sql = text(
            f"""
            INSERT INTO {quoted}
            ({", ".join(_quote_sql_identifier(column_name, db_type) for column_name, _ in action_insert_specs)})
            VALUES
            ({", ".join(f":{name}" for name in action_insert_bind_names)})
            """
        )
    elif is_logic_core:
        logic_columns = _get_external_table_columns(conn_row, table_name)
        logic_column_lookup = {
            _to_text(col.get("name")).casefold(): _to_text(col.get("name"))
            for col in logic_columns
            if _to_text(col.get("name"))
        }
        logic_column_meta_lookup = {
            _to_text(col.get("name")).casefold(): col
            for col in logic_columns
            if _to_text(col.get("name"))
        }
        logic_version_meta = logic_column_meta_lookup.get("version_id")
        logic_version_nullable = (logic_version_meta or {}).get("nullable") is not False
        if use_draft_version:
            payload_version_id = None if logic_version_nullable else 0
        required_logic_cols = {
            "workspace_id",
            "version_id",
            "model_version_key",
            "source_doc_id",
            "source_doc_name",
            "record_key",
            "record_name",
            "record_zh_name",
            "title",
            "content",
            "involved_entities",
            "created_at",
        }
        missing_required_logic_cols = sorted(
            col
            for col in required_logic_cols
            if col.casefold() not in logic_column_lookup
        )
        if missing_required_logic_cols:
            raise HTTPException(
                status_code=400,
                detail=f"目标表缺少字段[{table_name}]: {', '.join(missing_required_logic_cols)}",
            )
        if use_draft_version:
            delete_sql = text(
                f"DELETE FROM {quoted} WHERE workspace_id = :workspace_id AND (version_id IS NULL OR version_id = 0)"
            )
        else:
            delete_sql = text(
                f"DELETE FROM {quoted} WHERE workspace_id = :workspace_id AND COALESCE(version_id, 0) = :version_id"
            )
        logic_payload_key_order = [
            "workspace_id",
            "version_id",
            "model_version_key",
            "source_doc_id",
            "source_doc_name",
            "record_key",
            "record_name",
            "record_zh_name",
            "title",
            "content",
            "involved_entities",
            "created_at",
        ]
        for payload_key in logic_payload_key_order:
            column_name = logic_column_lookup.get(payload_key.casefold())
            if not column_name:
                continue
            logic_insert_specs.append((column_name, payload_key))
        if not logic_insert_specs:
            raise HTTPException(status_code=400, detail=f"目标表缺少可写入字段[{table_name}]")
        logic_insert_bind_names = [f"p{idx}" for idx, _ in enumerate(logic_insert_specs)]
        insert_sql = text(
            f"""
            INSERT INTO {quoted}
            ({", ".join(_quote_sql_identifier(column_name, db_type) for column_name, _ in logic_insert_specs)})
            VALUES
            ({", ".join(f":{name}" for name in logic_insert_bind_names)})
            """
        )
    elif is_entity_core:
        entity_columns = _get_external_table_columns(conn_row, table_name)
        entity_column_lookup = {
            _to_text(col.get("name")).casefold(): _to_text(col.get("name"))
            for col in entity_columns
            if _to_text(col.get("name"))
        }
        required_entity_cols = {
            "workspace_id",
            "version_id",
            "attributes_json",
        }
        missing_required_entity_cols = sorted(
            col
            for col in required_entity_cols
            if col.casefold() not in entity_column_lookup
        )
        if missing_required_entity_cols:
            raise HTTPException(
                status_code=400,
                detail=f"目标表缺少字段[{table_name}]: {', '.join(missing_required_entity_cols)}",
            )
        if use_draft_version:
            delete_sql = text(
                f"DELETE FROM {quoted} WHERE workspace_id = :workspace_id AND (version_id IS NULL OR version_id = 0)"
            )
        else:
            delete_sql = text(
                f"DELETE FROM {quoted} WHERE workspace_id = :workspace_id AND COALESCE(version_id, 0) = :version_id"
            )
        entity_payload_key_order = [
            # New entity-core schema (ontology.py extract-md path)
            "workspace_id",
            "version_id",
            "model_version_key",
            "entity_type",
            "source_doc_ids_json",
            "source_doc_names_json",
            "instance_name",
            "attributes_json",
            "llm_model",
            "created_at",
            "updated_at",
            # Legacy entity-core schema (competency execute path)
            "source_doc_id",
            "source_doc_name",
            "record_key",
            "record_name",
            "record_zh_name",
            "source_content",
            "content_excerpt",
        ]
        for payload_key in entity_payload_key_order:
            column_name = entity_column_lookup.get(payload_key.casefold())
            if not column_name:
                continue
            entity_insert_specs.append((column_name, payload_key))
        if not entity_insert_specs:
            raise HTTPException(status_code=400, detail=f"目标表缺少可写入字段[{table_name}]")
        entity_insert_bind_names = [f"p{idx}" for idx, _ in enumerate(entity_insert_specs)]
        insert_sql = text(
            f"""
            INSERT INTO {quoted}
            ({", ".join(_quote_sql_identifier(column_name, db_type) for column_name, _ in entity_insert_specs)})
            VALUES
            ({", ".join(f":{name}" for name in entity_insert_bind_names)})
            """
        )
    else:
        if use_draft_version:
            delete_sql = text(
                f"DELETE FROM {quoted} WHERE workspace_id = :workspace_id AND (version_id IS NULL OR version_id = 0)"
            )
        else:
            delete_sql = text(
                f"DELETE FROM {quoted} WHERE workspace_id = :workspace_id AND COALESCE(version_id, 0) = :version_id"
            )
        insert_sql = text(
            f"""
            INSERT INTO {quoted}
            (workspace_id, version_id, source_doc_id, source_doc_name, record_key, record_name, record_zh_name, source_content, content_excerpt, attributes_json, created_at)
            VALUES
            (:workspace_id, :version_id, :source_doc_id, :source_doc_name, :record_key, :record_name, :record_zh_name, :source_content, :content_excerpt, :attributes_json, :created_at)
            """
        )
    now = _now()
    url = _build_external_db_url(conn_row)
    engine = create_engine(url, pool_pre_ping=True)
    saved = 0
    try:
        with engine.begin() as conn:
            delete_params: dict[str, Any] = {"workspace_id": ws_id}
            if not use_draft_version:
                delete_params["version_id"] = version_scope_id
            conn.execute(delete_sql, delete_params)
            for item in records:
                record_key = _to_text(item.get("record_key"))
                if not record_key:
                    continue
                if is_event_core:
                    has_participant_value = item.get("has_participant")
                    if isinstance(has_participant_value, (dict, list)):
                        try:
                            has_participant_text = json.dumps(has_participant_value, ensure_ascii=False)
                        except Exception:
                            has_participant_text = _to_text(has_participant_value)
                    else:
                        has_participant_text = _to_text(has_participant_value)
                    instance_value = item.get("instance")
                    if isinstance(instance_value, (dict, list)):
                        try:
                            instance_text = json.dumps(instance_value, ensure_ascii=False)
                        except Exception:
                            instance_text = _to_text(instance_value)
                    else:
                        instance_text = _to_text(instance_value)
                    payload = {
                        "workspace_id": ws_id,
                        "version_id": payload_version_id,
                        "model_version_key": _to_text(model_version_key),
                        "source_doc_id": _to_text(item.get("source_doc_id")),
                        "source_doc_name": _to_text(item.get("source_doc_name")),
                        "record_key": record_key,
                        "event_class": _to_text(item.get("event_class")),
                        "event_zh_name": _to_text(item.get("event_zh_name")),
                        "at_time": _to_text(item.get("at_time")),
                        "at_place": _to_text(item.get("at_place")),
                        "has_participant": has_participant_text,
                        "has_result": _to_text(item.get("has_result")),
                        "has_precondition": _to_text(item.get("has_precondition")),
                        "instance": instance_text,
                        "created_at": now,
                    }
                elif is_action_core:
                    payload = {
                        "workspace_id": ws_id,
                        "version_id": payload_version_id,
                        "model_version_key": _to_text(model_version_key),
                        "source_doc_id": _to_text(item.get("source_doc_id")),
                        "source_doc_name": _to_text(item.get("source_doc_name")),
                        "record_key": record_key,
                        "action_class": _to_text(item.get("action_class")),
                        "action_name": _to_text(item.get("action_name")),
                        "action_zh_name": _to_text(item.get("action_zh_name")),
                        "agent": _to_text(item.get("agent")),
                        "target": _to_text(item.get("target")),
                        "instance": _to_text(item.get("instance")),
                        "purpose": _to_text(item.get("purpose")),
                        "manner": _to_text(item.get("manner")),
                        "implementation_code": _to_text(item.get("implementation_code")),
                        "created_at": now,
                    }
                elif is_logic_core:
                    involved_entities_value = item.get("involved_entities")
                    if isinstance(involved_entities_value, (dict, list)):
                        try:
                            involved_entities_text = json.dumps(involved_entities_value, ensure_ascii=False)
                        except Exception:
                            involved_entities_text = _to_text(involved_entities_value)
                    else:
                        involved_entities_text = _to_text(involved_entities_value)
                    payload = {
                        "workspace_id": ws_id,
                        "version_id": payload_version_id,
                        "model_version_key": _to_text(model_version_key),
                        "source_doc_id": _to_text(item.get("source_doc_id")),
                        "source_doc_name": _to_text(item.get("source_doc_name")),
                        "record_key": record_key,
                        "record_name": _to_text(item.get("record_name")) or _to_text(item.get("title")),
                        "record_zh_name": _to_text(item.get("record_zh_name")) or _to_text(item.get("record_name")) or _to_text(item.get("title")),
                        "title": _to_text(item.get("title")),
                        "content": _to_text(item.get("content")),
                        "involved_entities": involved_entities_text,
                        "created_at": now,
                    }
                elif is_entity_core:
                    source_doc_id_text = _to_text(item.get("source_doc_id"))
                    source_doc_name_text = _to_text(item.get("source_doc_name"))
                    source_doc_ids_raw = item.get("source_doc_ids")
                    source_doc_names_raw = item.get("source_doc_names")
                    source_doc_ids_text = _to_text(item.get("source_doc_ids_json"))
                    source_doc_names_text = _to_text(item.get("source_doc_names_json"))
                    if not source_doc_ids_text:
                        if isinstance(source_doc_ids_raw, list):
                            source_doc_ids_text = json.dumps(
                                [_to_text(value) for value in source_doc_ids_raw if _to_text(value)],
                                ensure_ascii=False,
                            )
                        else:
                            source_doc_ids_text = json.dumps([source_doc_id_text] if source_doc_id_text else [], ensure_ascii=False)
                    if not source_doc_names_text:
                        if isinstance(source_doc_names_raw, list):
                            source_doc_names_text = json.dumps(
                                [_to_text(value) for value in source_doc_names_raw if _to_text(value)],
                                ensure_ascii=False,
                            )
                        else:
                            source_doc_names_text = json.dumps([source_doc_name_text] if source_doc_name_text else [], ensure_ascii=False)
                    instance_name_value = item.get("instance_name")
                    if isinstance(instance_name_value, (dict, list)):
                        try:
                            instance_name_text = json.dumps(instance_name_value, ensure_ascii=False)
                        except Exception:
                            instance_name_text = _to_text(instance_name_value)
                    else:
                        instance_name_text = _to_text(instance_name_value)
                    entity_type_text = (
                        _to_text(item.get("entity_type"))
                        or _to_text(item.get("record_name"))
                        or _to_text((item.get("attributes") or {}).get("entity_type"))
                    )
                    if not instance_name_text:
                        instance_name_text = _to_text(item.get("record_name")) or record_key
                    attributes_value = item.get("attributes")
                    if isinstance(attributes_value, (dict, list)):
                        try:
                            attributes_json_text = json.dumps(attributes_value, ensure_ascii=False)
                        except Exception:
                            attributes_json_text = _to_text(attributes_value)
                    else:
                        attributes_json_text = _to_text(item.get("attributes_json"))
                    if not attributes_json_text:
                        attributes_json_text = "{}"
                    source_content_text = _to_text(item.get("source_content"))
                    payload = {
                        "workspace_id": ws_id,
                        "version_id": payload_version_id,
                        "model_version_key": _to_text(model_version_key),
                        "entity_type": entity_type_text or _to_text(item.get("record_name")) or record_key,
                        "source_doc_ids_json": source_doc_ids_text,
                        "source_doc_names_json": source_doc_names_text,
                        "instance_name": instance_name_text,
                        "attributes_json": attributes_json_text,
                        "llm_model": _to_text(item.get("llm_model")),
                        "created_at": now,
                        "updated_at": now,
                        "source_doc_id": source_doc_id_text,
                        "source_doc_name": source_doc_name_text,
                        "record_key": record_key,
                        "record_name": _to_text(item.get("record_name")) or entity_type_text,
                        "record_zh_name": _to_text(item.get("record_zh_name")) or _to_text(item.get("record_name")) or entity_type_text,
                        "source_content": source_content_text,
                        "content_excerpt": _to_text(item.get("content_excerpt")) or _build_content_excerpt(source_content_text),
                    }
                else:
                    payload = {
                        "workspace_id": ws_id,
                        "version_id": payload_version_id,
                        "source_doc_id": _to_text(item.get("source_doc_id")),
                        "source_doc_name": _to_text(item.get("source_doc_name")),
                        "record_key": record_key,
                        "record_name": _to_text(item.get("record_name")),
                        "record_zh_name": _to_text(item.get("record_zh_name")) or _to_text(item.get("record_name")),
                        "source_content": _to_text(item.get("source_content")),
                        "content_excerpt": _to_text(item.get("content_excerpt")),
                        "attributes_json": json.dumps(item.get("attributes") if isinstance(item.get("attributes"), dict) else {}, ensure_ascii=False),
                        "created_at": now,
                    }
                if is_event_core:
                    sql_payload = {
                        bind_name: payload.get(payload_key)
                        for bind_name, (_, payload_key) in zip(event_insert_bind_names, event_insert_specs)
                    }
                    conn.execute(insert_sql, sql_payload)
                elif is_action_core:
                    sql_payload = {
                        bind_name: payload.get(payload_key)
                        for bind_name, (_, payload_key) in zip(action_insert_bind_names, action_insert_specs)
                    }
                    conn.execute(insert_sql, sql_payload)
                elif is_logic_core:
                    sql_payload = {
                        bind_name: payload.get(payload_key)
                        for bind_name, (_, payload_key) in zip(logic_insert_bind_names, logic_insert_specs)
                    }
                    conn.execute(insert_sql, sql_payload)
                elif is_entity_core:
                    sql_payload = {
                        bind_name: payload.get(payload_key)
                        for bind_name, (_, payload_key) in zip(entity_insert_bind_names, entity_insert_specs)
                    }
                    conn.execute(insert_sql, sql_payload)
                else:
                    conn.execute(insert_sql, payload)
                saved += 1
    except SQLAlchemyError as exc:
        raise HTTPException(status_code=400, detail=f"写入目标表失败[{table_name}]: {exc}") from exc
    finally:
        engine.dispose()
    return saved


def _extract_source_doc_id_from_support(event_item: dict[str, Any]) -> str:
    if not isinstance(event_item, dict):
        return ""
    support = event_item.get("support") if isinstance(event_item.get("support"), dict) else {}
    evidence = support.get("evidence") if isinstance(support.get("evidence"), list) else []
    for item in evidence:
        if isinstance(item, dict):
            doc_id = _to_text(item.get("doc_id"))
            if doc_id:
                return doc_id
    return ""


def _extract_event_quote(event_item: dict[str, Any]) -> str:
    if not isinstance(event_item, dict):
        return ""
    support = event_item.get("support") if isinstance(event_item.get("support"), dict) else {}
    evidence = support.get("evidence") if isinstance(support.get("evidence"), list) else []
    for item in evidence:
        if not isinstance(item, dict):
            continue
        quote = _to_text(item.get("quote"))
        if quote:
            return quote
    return ""


def _collect_unstructured_storage_records(
    ws_id: int,
    draft: dict[str, Any],
    selected_files: list[dict[str, Any]],
    *,
    user_id: int | None = None,
    model_version_key: str = "",
) -> dict[str, list[dict[str, Any]]]:
    docs_by_id: dict[str, dict[str, str]] = {}
    doc_id_by_name: dict[str, str] = {}
    for file_item in selected_files:
        if not isinstance(file_item, dict):
            continue
        doc_id = _to_text(file_item.get("id"))
        doc_name_raw = _to_text(file_item.get("name"))
        doc_name = _sanitize_technical_name(doc_name_raw) or doc_name_raw
        doc_content = _to_text(file_item.get("content"))
        compact_content = _build_content_excerpt(doc_content, limit=8000)
        if doc_id:
            docs_by_id[doc_id] = {
                "doc_id": doc_id,
                "doc_name": doc_name,
                "content": compact_content,
                "excerpt": _build_content_excerpt(doc_content, limit=520),
            }
        if doc_name:
            doc_id_by_name[_normalize_lookup_key(doc_name)] = doc_id

    def _resolve_doc_id(doc_id: Any = "", doc_name: Any = "") -> str:
        did = _to_text(doc_id)
        if did and did in docs_by_id:
            return did
        name_key = _normalize_lookup_key(doc_name)
        if name_key and name_key in doc_id_by_name:
            return _to_text(doc_id_by_name.get(name_key))
        return did

    def _doc_content(doc_id: str, fallback_excerpt: str = "") -> tuple[str, str, str]:
        doc_obj = docs_by_id.get(doc_id) if doc_id else None
        if isinstance(doc_obj, dict):
            return (
                _to_text(doc_obj.get("doc_name")),
                _to_text(doc_obj.get("content")),
                _to_text(doc_obj.get("excerpt")) or _build_content_excerpt(fallback_excerpt, limit=520),
            )
        return ("", "", _build_content_excerpt(fallback_excerpt, limit=520))

    # 保留 .md 来源的普通实体记录，写入 unstructured_data_entity_core 供后续实例化使用。
    extract_plain_entity_records = True
    entity_records: list[dict[str, Any]] = []
    event_records: list[dict[str, Any]] = []
    action_records: list[dict[str, Any]] = []
    logic_records: list[dict[str, Any]] = []

    entity_index_by_key: dict[str, int] = {}
    seen_event = set()
    seen_action = set()
    seen_logic = set()
    version_scope = _to_text(model_version_key) or "latest"
    workspace_scope = f"ws{max(0, _safe_int(ws_id, 0))}|mv:{version_scope}"
    known_logic_entity_by_alias: dict[str, str] = {}
    known_logic_entity_plain: dict[str, str] = {}
    known_logic_entity_aliases: set[str] = set()

    def _register_known_logic_entity(canonical_raw: Any, *aliases_raw: Any) -> None:
        canonical = _sanitize_technical_name(canonical_raw) or _to_text(canonical_raw)
        canonical = re.sub(r"\s+", " ", canonical).strip()
        if not canonical:
            return
        canonical_key = _normalize_lookup_key(canonical)
        if canonical_key:
            known_logic_entity_by_alias.setdefault(canonical_key, canonical)
        known_logic_entity_plain.setdefault(canonical.casefold(), canonical)
        known_logic_entity_aliases.add(canonical)
        for alias_raw in aliases_raw:
            if alias_raw is None:
                continue
            if isinstance(alias_raw, list):
                for child in alias_raw:
                    _register_known_logic_entity(canonical, child)
                continue
            if isinstance(alias_raw, dict):
                for key in (
                    "entity_type",
                    "entity_type_zh",
                    "canonical_name",
                    "name",
                    "label",
                    "target_class",
                    "class_name",
                    "class",
                    "entity",
                    "table_name",
                    "source_ref",
                    "source_name",
                    "value",
                ):
                    _register_known_logic_entity(canonical, alias_raw.get(key))
                continue
            alias = _sanitize_technical_name(alias_raw) or _to_text(alias_raw)
            alias = re.sub(r"\s+", " ", alias).strip()
            if not alias:
                continue
            alias_key = _normalize_lookup_key(alias)
            if alias_key:
                known_logic_entity_by_alias.setdefault(alias_key, canonical)
            known_logic_entity_plain.setdefault(alias.casefold(), canonical)
            known_logic_entity_aliases.add(alias)

    def _resolve_known_logic_entity(raw_value: Any) -> str:
        text_value = _sanitize_technical_name(raw_value) or _to_text(raw_value)
        text_value = re.sub(r"\s+", " ", text_value).strip()
        if not text_value:
            return ""
        text_key = _normalize_lookup_key(text_value)
        if text_key and text_key in known_logic_entity_by_alias:
            return _to_text(known_logic_entity_by_alias.get(text_key))
        direct = _to_text(known_logic_entity_plain.get(text_value.casefold()))
        if direct:
            return direct
        return ""

    def _infer_known_logic_entities_from_text(text_raw: Any, *, limit: int = 8) -> list[str]:
        text_key = _normalize_lookup_key(text_raw)
        if not text_key:
            return []
        result: list[str] = []
        seen: set[str] = set()
        candidates = sorted(known_logic_entity_aliases, key=len, reverse=True)
        for alias in candidates:
            alias_key = _normalize_lookup_key(alias)
            if not alias_key or len(alias_key) < 2 or alias_key not in text_key:
                continue
            canonical = _resolve_known_logic_entity(alias)
            canonical_key = _normalize_lookup_key(canonical)
            if not canonical or not canonical_key or canonical_key in seen:
                continue
            seen.add(canonical_key)
            result.append(canonical)
            if len(result) >= limit:
                break
        return result

    draft_entity_types_for_logic = draft.get("entity_types") if isinstance(draft.get("entity_types"), list) else []
    for entity_item in draft_entity_types_for_logic:
        if not isinstance(entity_item, dict):
            continue
        canonical_name = _sanitize_technical_name(entity_item.get("entity_type")) or _to_text(entity_item.get("entity_type"))
        if not canonical_name:
            continue
        _register_known_logic_entity(
            canonical_name,
            entity_item.get("entity_type_zh"),
            entity_item.get("table_name"),
            entity_item.get("source_ref"),
            entity_item.get("source_names"),
            entity_item.get("hints"),
        )
    draft_entities_for_logic = draft.get("entities") if isinstance(draft.get("entities"), list) else []
    for entity_item in draft_entities_for_logic:
        if not isinstance(entity_item, dict):
            continue
        canonical_name = _sanitize_technical_name(entity_item.get("canonical_name")) or _to_text(entity_item.get("canonical_name"))
        if not canonical_name:
            continue
        attrs = entity_item.get("attributes") if isinstance(entity_item.get("attributes"), dict) else {}
        _register_known_logic_entity(
            canonical_name,
            entity_item.get("aliases"),
            entity_item.get("zh_name"),
            attrs.get("zh_name"),
            attrs.get("source_ref"),
            attrs.get("source_name"),
        )

    property_kv_patterns = [
        re.compile(r"([A-Za-z_一-龥][A-Za-z0-9_一-龥()（）\-/]{0,30})\s*(?:[:：=])\s*([^,，;；。\n]{1,80})"),
        re.compile(r"([A-Za-z_一-龥][A-Za-z0-9_一-龥()（）\-/]{0,30})\s*(?:为|是)\s*([^,，;；。\n]{1,80})"),
    ]
    property_name_stopwords = {
        "entity",
        "event",
        "action",
        "type",
        "class",
        "source",
        "doc",
        "id",
        "name",
    }

    def _normalize_property_name(value: Any) -> str:
        text_value = _to_text(value)
        text_value = re.sub(r"^[\-\*\d\.\)\]、\s]+", "", text_value).strip()
        text_value = text_value.strip("，,。；;：:!?！？")
        text_value = re.sub(r"\s+", " ", text_value).strip()
        if not text_value:
            return ""
        if len(text_value) > 40:
            text_value = text_value[:40].rstrip()
        if _normalize_lookup_key(text_value) in property_name_stopwords:
            return ""
        if re.fullmatch(r"\d+", text_value):
            return ""
        return text_value

    def _normalize_property_value(value: Any, *, limit: int = 160) -> str:
        text_value = _to_text(value)
        text_value = re.sub(r"\s+", " ", text_value).strip()
        text_value = text_value.strip("，,。；;：:")
        if not text_value:
            return ""
        if len(text_value) > limit:
            text_value = text_value[:limit].rstrip() + " ..."
        return text_value

    def _build_property_item(
        name: Any,
        value: Any,
        *,
        source: Any = "",
        confidence: Any = 0.62,
        quote: Any = "",
    ) -> dict[str, Any] | None:
        prop_name = _normalize_property_name(name)
        prop_value = _normalize_property_value(value)
        if not prop_name or not prop_value:
            return None
        return {
            "name": prop_name,
            "value": prop_value,
            "source": _to_text(source) or "unstructured",
            "confidence": _clamp_confidence(confidence, 0.62),
            "quote": _normalize_property_value(quote, limit=120),
        }

    def _normalize_property_items(raw: Any, *, default_source: str = "unstructured") -> list[dict[str, Any]]:
        items: list[dict[str, Any]] = []
        if isinstance(raw, dict):
            for key, value in raw.items():
                item = _build_property_item(key, value, source=default_source)
                if item:
                    items.append(item)
            return items
        if isinstance(raw, list):
            for entry in raw:
                if isinstance(entry, dict):
                    item = _build_property_item(
                        entry.get("name") or entry.get("property") or entry.get("field") or entry.get("key"),
                        entry.get("value") or entry.get("content") or entry.get("text"),
                        source=entry.get("source") or default_source,
                        confidence=entry.get("confidence"),
                        quote=entry.get("quote"),
                    )
                elif isinstance(entry, (list, tuple)) and len(entry) >= 2:
                    item = _build_property_item(entry[0], entry[1], source=default_source)
                else:
                    item = None
                    text_entry = _to_text(entry)
                    if ":" in text_entry:
                        name_part, value_part = text_entry.split(":", 1)
                        item = _build_property_item(name_part, value_part, source=default_source)
                    elif "：" in text_entry:
                        name_part, value_part = text_entry.split("：", 1)
                        item = _build_property_item(name_part, value_part, source=default_source)
                if item:
                    items.append(item)
        return items

    def _merge_property_items(base: Any, incoming: Any, *, limit: int = 24) -> list[dict[str, Any]]:
        merged: list[dict[str, Any]] = []
        index_by_key: dict[tuple[str, str], int] = {}
        for source_list in (
            _normalize_property_items(base),
            _normalize_property_items(incoming),
        ):
            for item in source_list:
                item_key = (
                    _normalize_lookup_key(item.get("name")),
                    _normalize_lookup_key(item.get("value")),
                )
                if not item_key[0] or not item_key[1]:
                    continue
                existing_idx = index_by_key.get(item_key)
                if existing_idx is None:
                    index_by_key[item_key] = len(merged)
                    merged.append(item)
                    if len(merged) >= limit:
                        return merged[:limit]
                    continue
                old_score = _clamp_confidence(merged[existing_idx].get("confidence"), 0.0)
                next_score = _clamp_confidence(item.get("confidence"), 0.0)
                if next_score > old_score:
                    merged[existing_idx] = item
        return merged[:limit]

    def _extract_properties_from_text(
        text_raw: Any,
        *,
        anchor_terms: list[Any] | None = None,
        source: str = "doc_text",
        confidence: float = 0.58,
        max_items: int = 16,
    ) -> list[dict[str, Any]]:
        text_value = _to_text(text_raw)
        if not text_value:
            return []
        anchor_keys = {
            _normalize_lookup_key(term)
            for term in (anchor_terms if isinstance(anchor_terms, list) else [])
            if _normalize_lookup_key(term)
        }
        items: list[dict[str, Any]] = []
        for pattern in property_kv_patterns:
            for match in pattern.finditer(text_value):
                name_part = _to_text(match.group(1))
                value_part = _to_text(match.group(2))
                if not name_part or not value_part:
                    continue
                around = text_value[max(0, match.start() - 60) : min(len(text_value), match.end() + 60)]
                if anchor_keys:
                    around_key = _normalize_lookup_key(around)
                    if around_key and not any(anchor_key in around_key for anchor_key in anchor_keys):
                        continue
                item = _build_property_item(
                    name_part,
                    value_part,
                    source=source,
                    confidence=confidence,
                    quote=around,
                )
                if item:
                    items = _merge_property_items(items, [item], limit=max_items)
                if len(items) >= max_items:
                    return items[:max_items]
        return items[:max_items]

    def _extract_field_value_properties(
        text_raw: Any,
        field_names: list[Any],
        *,
        source: str,
        confidence: float = 0.64,
        max_items: int = 16,
    ) -> list[dict[str, Any]]:
        text_value = _to_text(text_raw)
        if not text_value:
            return []
        result: list[dict[str, Any]] = []
        for field_name_raw in field_names:
            field_name = _normalize_property_name(field_name_raw)
            if not field_name:
                continue
            pattern = re.compile(
                rf"{re.escape(field_name)}\s*(?:[:：=]|为|是)\s*([^,，;；。\n]{{1,80}})",
                flags=re.IGNORECASE,
            )
            match = pattern.search(text_value)
            if not match:
                continue
            value = _to_text(match.group(1))
            quote = text_value[max(0, match.start() - 50) : min(len(text_value), match.end() + 50)]
            item = _build_property_item(field_name, value, source=source, confidence=confidence, quote=quote)
            if item:
                result = _merge_property_items(result, [item], limit=max_items)
            if len(result) >= max_items:
                break
        return result[:max_items]

    def _constraints_to_property_items(constraints_raw: Any, *, source: str = "constraint") -> list[dict[str, Any]]:
        constraints = constraints_raw if isinstance(constraints_raw, list) else []
        items: list[dict[str, Any]] = []
        for item in constraints:
            if not isinstance(item, dict):
                continue
            base_name = _normalize_property_name(
                item.get("constraint_name")
                or item.get("name")
                or item.get("constraint_type")
                or "constraint"
            ) or "constraint"
            for field_name in ("description", "rule_expression", "applies_when", "action"):
                field_value = _to_text(item.get(field_name))
                if not field_value:
                    continue
                prop_name = base_name if field_name == "description" else f"{base_name}_{field_name}"
                prop_item = _build_property_item(
                    prop_name,
                    field_value,
                    source=source,
                    confidence=item.get("confidence", 0.64),
                )
                if prop_item:
                    items = _merge_property_items(items, [prop_item], limit=20)
        return items[:20]

    def _participants_to_property_items(participants_raw: Any, *, source: str = "participant", confidence: float = 0.62) -> list[dict[str, Any]]:
        participants = participants_raw if isinstance(participants_raw, list) else []
        items: list[dict[str, Any]] = []
        for participant in participants:
            if not isinstance(participant, dict):
                continue
            role_name = _normalize_event_role_relation_type(participant.get("role"))
            target_name = _sanitize_technical_name(
                participant.get("target_class")
                or participant.get("class")
                or participant.get("entity")
            ) or _to_text(participant.get("target_class") or participant.get("class") or participant.get("entity"))
            if not role_name or not target_name:
                continue
            prop_item = _build_property_item(role_name, target_name, source=source, confidence=confidence)
            if prop_item:
                items = _merge_property_items(items, [prop_item], limit=20)
        return items[:20]

    def _dict_scalar_property_items(
        data: Any,
        *,
        skip_keys: set[str] | None = None,
        source: str = "llm",
        confidence: float = 0.62,
        max_items: int = 16,
    ) -> list[dict[str, Any]]:
        skip_key_set = {key.lower() for key in (skip_keys or set())}
        if not isinstance(data, dict):
            return []
        items: list[dict[str, Any]] = []
        for key, value in data.items():
            key_text = _to_text(key)
            if not key_text or key_text.lower() in skip_key_set:
                continue
            if isinstance(value, (dict, list)):
                continue
            prop_item = _build_property_item(key_text, value, source=source, confidence=confidence)
            if prop_item:
                items = _merge_property_items(items, [prop_item], limit=max_items)
            if len(items) >= max_items:
                break
        return items[:max_items]

    def _derive_action_implementation_code(
        *,
        action_seed: str,
        action_name: str,
        action_class: str,
        source_content: str,
        extra_attributes: dict[str, Any] | None,
        support_obj: dict[str, Any] | None,
    ) -> tuple[str, str]:
        attrs = extra_attributes if isinstance(extra_attributes, dict) else {}
        support = support_obj if isinstance(support_obj, dict) else {}
        explicit = _to_text(
            attrs.get("implementation_code")
            or attrs.get("action_code")
            or attrs.get("impl_code")
        )
        if explicit:
            token = _sanitize_technical_name(explicit) or re.sub(r"[^A-Za-z0-9_\-]", "_", explicit).strip("_")
            if token:
                return token[:80], "provided"

        evidence = support.get("evidence") if isinstance(support.get("evidence"), list) else []
        for item in evidence:
            if not isinstance(item, dict):
                continue
            for key in ("implementation_code", "action_code", "impl_code", "code"):
                code_text = _to_text(item.get(key))
                if not code_text:
                    continue
                token = _sanitize_technical_name(code_text) or re.sub(r"[^A-Za-z0-9_\-]", "_", code_text).strip("_")
                if token:
                    return token[:80], "support"

        keyword_set = {
            _normalize_lookup_key(action_name),
            _normalize_lookup_key(action_class),
        }
        inline_codes = re.findall(r"`([^`]{4,120})`", _to_text(source_content))
        for snippet in inline_codes:
            snippet_key = _normalize_lookup_key(snippet)
            if keyword_set and snippet_key and any(keyword and keyword in snippet_key for keyword in keyword_set):
                token = _sanitize_technical_name(snippet) or re.sub(r"[^A-Za-z0-9_\-]", "_", snippet).strip("_")
                if token:
                    return token[:80], "doc_inline_code"

        return f"ACT_{_hash_token(action_seed).upper()}", "generated"

    def _append_entity_record(
        *,
        entity_name_raw: Any,
        entity_zh_name_raw: Any = "",
        doc_id_raw: Any = "",
        doc_name_raw: Any = "",
        aliases: list[Any] | None = None,
        extra_attributes: dict[str, Any] | None = None,
    ) -> None:
        if not extract_plain_entity_records:
            return
        entity_name = _sanitize_technical_name(entity_name_raw) or _to_text(entity_name_raw)
        if not entity_name:
            return
        _register_known_logic_entity(entity_name, entity_zh_name_raw, aliases or [])
        doc_id = _resolve_doc_id(doc_id_raw, doc_name_raw)
        resolved_doc_name, source_content, default_excerpt = _doc_content(doc_id)
        if not doc_id:
            return
        if not resolved_doc_name:
            resolved_doc_name = _sanitize_technical_name(doc_name_raw) or _to_text(doc_name_raw) or doc_id
        record_key = f"entity::{workspace_scope}::{doc_id}::{_normalize_lookup_key(entity_name) or entity_name.lower()}"

        alias_values: list[str] = []
        for alias in aliases or []:
            alias_text = _to_text(alias)
            if alias_text and alias_text != entity_name and alias_text not in alias_values:
                alias_values.append(alias_text)
        semantic_type_hint = _normalize_class_kind(
            (extra_attributes or {}).get("semantic_type")
            if isinstance(extra_attributes, dict)
            else "",
        )
        entity_zh_name = _ensure_action_event_zh_suffix(
            _sanitize_zh_display_name(entity_zh_name_raw) or entity_name,
            semantic_type_hint,
        ) or entity_name
        attributes = {
            "category": "entity_type",
            "entity_type": entity_name,
            "entity_type_zh": entity_zh_name,
            "aliases": alias_values,
            "workspace_id": _safe_int(ws_id, 0),
            "source_doc_id": doc_id,
            "source_doc_name": resolved_doc_name,
        }
        if isinstance(extra_attributes, dict):
            attributes.update(extra_attributes)

        property_values = _normalize_property_items(attributes.get("property_values"), default_source="entity_attr")
        property_values = _merge_property_items(
            property_values,
            [
                _build_property_item("entity_type", entity_name, source="entity_core", confidence=0.98),
                _build_property_item("entity_type_zh", entity_zh_name, source="entity_core", confidence=0.98),
                _build_property_item("semantic_type", attributes.get("semantic_type"), source="entity_core", confidence=0.9),
                _build_property_item("status", attributes.get("status"), source="entity_core", confidence=0.88),
            ],
            limit=24,
        )
        property_values = _merge_property_items(
            property_values,
            _extract_properties_from_text(
                source_content,
                anchor_terms=[entity_name, entity_zh_name] + alias_values,
                source="entity_doc",
                confidence=0.58,
                max_items=16,
            ),
            limit=24,
        )
        property_values = _merge_property_items(
            property_values,
            _constraints_to_property_items(attributes.get("constraints"), source="entity_constraint"),
            limit=24,
        )
        attributes["property_values"] = property_values
        attributes["properties"] = [
            item["name"]
            for item in property_values
            if isinstance(item, dict) and _to_text(item.get("name"))
        ][:24]
        attributes["property_count"] = len(property_values)

        existing_index = entity_index_by_key.get(record_key)
        if existing_index is not None and 0 <= existing_index < len(entity_records):
            existing_record = entity_records[existing_index]
            existing_attrs = existing_record.get("attributes") if isinstance(existing_record.get("attributes"), dict) else {}
            merged_aliases = list(
                dict.fromkeys(
                    _normalize_str_list(existing_attrs.get("aliases"))
                    + alias_values
                )
            )
            merged_attrs = {**existing_attrs, **attributes}
            merged_attrs["aliases"] = merged_aliases
            existing_constraints = existing_attrs.get("constraints") if isinstance(existing_attrs.get("constraints"), list) else []
            next_constraints = attributes.get("constraints") if isinstance(attributes.get("constraints"), list) else []
            if existing_constraints or next_constraints:
                merged_constraints = [item for item in existing_constraints + next_constraints if isinstance(item, dict)]
                merged_attrs["constraints"] = merged_constraints[:20]
            merged_property_values = _merge_property_items(
                existing_attrs.get("property_values"),
                attributes.get("property_values"),
                limit=24,
            )
            merged_attrs["property_values"] = merged_property_values
            merged_attrs["properties"] = [
                item["name"]
                for item in merged_property_values
                if isinstance(item, dict) and _to_text(item.get("name"))
            ][:24]
            merged_attrs["property_count"] = len(merged_property_values)
            existing_record["attributes"] = merged_attrs
            return
        entity_records.append(
            {
                "source_doc_id": doc_id,
                "source_doc_name": resolved_doc_name,
                "record_key": record_key,
                "record_name": entity_name,
                "record_zh_name": entity_zh_name,
                "source_content": source_content,
                "content_excerpt": default_excerpt,
                "attributes": attributes,
            }
        )
        entity_index_by_key[record_key] = len(entity_records) - 1

    def _append_event_record(
        *,
        event_class_raw: Any,
        event_label_raw: Any = "",
        event_nature_raw: Any = "",
        action_raw: Any = "",
        doc_id_raw: Any = "",
        doc_name_raw: Any = "",
        participants: list[dict[str, Any]] | None = None,
        support_obj: dict[str, Any] | None = None,
        quote_raw: Any = "",
        extra_attributes: dict[str, Any] | None = None,
    ) -> tuple[str, str, str]:
        participants_list = participants if isinstance(participants, list) else []
        semantics = _derive_event_semantics(
            action_text=action_raw,
            event_label=event_label_raw,
            event_nature=event_nature_raw,
        )
        event_nature = _to_text(semantics.get("event_nature")) or "event"
        event_action = _to_text(semantics.get("action"))
        event_class = _canonicalize_event_action_entity_name(
            event_nature=event_nature,
            entity_name=event_class_raw,
            event_class=event_class_raw,
            event_name=extra_attributes.get("event_name") if isinstance(extra_attributes, dict) else "",
            event_label=event_label_raw,
            action_text=event_action or action_raw,
            participants=participants_list,
        )
        if not event_class:
            return "", "", ""
        instance_tokens = _collect_event_action_instance_tokens(participants_list)
        event_label_seed = _sanitize_zh_display_name(event_label_raw) or _to_text(semantics.get("event_label")) or event_class
        event_label = _strip_instance_tokens_from_text(event_label_seed, instance_tokens) or event_label_seed or event_class
        event_label = _ensure_action_event_zh_suffix(event_label, event_nature) or event_label
        _register_known_logic_entity(event_class, event_label)
        quote = _to_text(quote_raw)
        if quote:
            quote = _build_content_excerpt(quote, limit=120)
        doc_id = _resolve_doc_id(doc_id_raw, doc_name_raw)
        resolved_doc_name, source_content, default_excerpt = _doc_content(doc_id, quote)
        if not doc_id:
            return "", "", ""
        if not resolved_doc_name:
            resolved_doc_name = _sanitize_technical_name(doc_name_raw) or _to_text(doc_name_raw) or doc_id
        role_signature = []
        for item in participants_list:
            if not isinstance(item, dict):
                continue
            role_key = _normalize_event_role_relation_type(item.get("role"))
            target_name = _sanitize_technical_name(item.get("target_class") or item.get("class") or item.get("entity")) or _to_text(
                item.get("target_class") or item.get("class") or item.get("entity")
            )
            if role_key and target_name:
                role_signature.append(f"{role_key}:{target_name}")
        role_signature.sort()
        event_seed = f"{workspace_scope}|{doc_id}|{event_class}|{event_nature}|{event_action}|{event_label}|{quote}|{'|'.join(role_signature)}"
        record_key = f"event::{_hash_token(event_seed)}"
        if record_key in seen_event:
            return event_nature, event_action, event_label
        seen_event.add(record_key)

        attributes = {
            "category": "event",
            "event_class": event_class,
            "event_nature": event_nature,
            "action": event_action,
            "participants": participants_list,
            "support": support_obj if isinstance(support_obj, dict) else {},
            "quote": quote,
            "workspace_id": _safe_int(ws_id, 0),
            "source_doc_id": doc_id,
            "source_doc_name": resolved_doc_name,
        }
        if isinstance(extra_attributes, dict):
            attributes.update(extra_attributes)
        property_values = _normalize_property_items(attributes.get("property_values"), default_source="event_attr")
        property_values = _merge_property_items(
            property_values,
            [
                _build_property_item("event_class", event_class, source="event_core", confidence=0.95),
                _build_property_item("event_nature", event_nature, source="event_core", confidence=0.95),
                _build_property_item("event_label", event_label, source="event_core", confidence=0.95),
                _build_property_item("action", event_action, source="event_core", confidence=0.95),
            ],
            limit=24,
        )
        property_values = _merge_property_items(
            property_values,
            _participants_to_property_items(participants_list, source="event_participant", confidence=0.72),
            limit=24,
        )
        property_values = _merge_property_items(
            property_values,
            _extract_properties_from_text(
                source_content,
                anchor_terms=[event_class, event_label, event_action],
                source="event_doc",
                confidence=0.6,
                max_items=16,
            ),
            limit=24,
        )
        attributes["property_values"] = property_values
        attributes["properties"] = [
            item["name"]
            for item in property_values
            if isinstance(item, dict) and _to_text(item.get("name"))
        ][:24]
        attributes["property_count"] = len(property_values)
        # Keep strict storage split: Action should only go to action_core table.
        if event_nature == "action":
            return event_nature, event_action, event_label
        event_records.append(
            {
                "source_doc_id": doc_id,
                "source_doc_name": resolved_doc_name,
                "record_key": record_key,
                "record_name": event_class,
                "record_zh_name": event_label,
                "source_content": source_content,
                "attributes": attributes,
            }
        )
        return event_nature, event_action, event_label

    def _append_action_record(
        *,
        action_name_raw: Any,
        action_class_raw: Any = "",
        doc_id_raw: Any = "",
        doc_name_raw: Any = "",
        actor_raw: Any = "",
        target_raw: Any = "",
        event_label_raw: Any = "",
        quote_raw: Any = "",
        participants: list[dict[str, Any]] | None = None,
        support_obj: dict[str, Any] | None = None,
        extra_attributes: dict[str, Any] | None = None,
    ) -> None:
        participants_list = participants if isinstance(participants, list) else []
        name_hint_participants = list(participants_list)
        if _to_text(actor_raw):
            name_hint_participants.append({"instance": _to_text(actor_raw)})
        if _to_text(target_raw):
            name_hint_participants.append({"instance": _to_text(target_raw)})
        action_name = _canonicalize_event_action_entity_name(
            event_nature="action",
            entity_name=action_name_raw,
            event_class=action_class_raw,
            event_name=action_name_raw,
            event_label=event_label_raw,
            action_text=action_name_raw,
            participants=name_hint_participants,
        )
        action_name = _ensure_action_event_zh_suffix(action_name, "action")
        if not action_name:
            return
        action_class = _canonicalize_event_action_entity_name(
            event_nature="action",
            entity_name=action_class_raw,
            event_class=action_class_raw,
            event_name=action_name_raw,
            event_label=event_label_raw,
            action_text=action_name_raw,
            participants=name_hint_participants,
        )
        _register_known_logic_entity(action_class or action_name, action_name, event_label_raw)
        actor = _sanitize_technical_name(actor_raw) or _to_text(actor_raw)
        target = _sanitize_technical_name(target_raw) or _to_text(target_raw)
        quote = _build_content_excerpt(quote_raw, limit=120)
        doc_id = _resolve_doc_id(doc_id_raw, doc_name_raw)
        resolved_doc_name, source_content, default_excerpt = _doc_content(doc_id, quote)
        if not doc_id:
            return
        if not resolved_doc_name:
            resolved_doc_name = _sanitize_technical_name(doc_name_raw) or _to_text(doc_name_raw) or doc_id
        action_seed = f"{workspace_scope}|{doc_id}|{action_name}|{action_class}|{actor}|{target}|{quote}"
        record_key = f"action::{_hash_token(action_seed)}"
        if record_key in seen_action:
            return
        seen_action.add(record_key)
        implementation_code, implementation_code_source = _derive_action_implementation_code(
            action_seed=action_seed,
            action_name=action_name,
            action_class=action_class,
            source_content=source_content,
            extra_attributes=extra_attributes,
            support_obj=support_obj,
        )

        attributes = {
            "category": "action",
            "action_name": action_name,
            "action_class": action_class,
            "actor": actor,
            "target": target,
            "event_label": _sanitize_zh_display_name(event_label_raw),
            "participants": participants_list,
            "support": support_obj if isinstance(support_obj, dict) else {},
            "quote": quote,
            "implementation_code": implementation_code,
            "implementation_code_source": implementation_code_source,
            "workspace_id": _safe_int(ws_id, 0),
            "source_doc_id": doc_id,
            "source_doc_name": resolved_doc_name,
            "db_record_key": record_key,
        }
        if isinstance(extra_attributes, dict):
            attributes.update(extra_attributes)
        core_elements = attributes.get("core_elements") if isinstance(attributes.get("core_elements"), dict) else {}
        if not isinstance(core_elements, dict):
            core_elements = {}
        agent_text = _event_action_pick_text(
            attributes,
            core_elements,
            "has_agent",
            "hasAgent",
            "performed_by",
            "performedBy",
            "agent",
            "actor",
        ) or actor or "执行主体待补充"
        target_text = _event_action_pick_text(
            attributes,
            core_elements,
            "has_target",
            "hasTarget",
            "object_of_action",
            "objectOfAction",
            "target",
        ) or target or "作用对象待补充"
        purpose_text = _event_action_pick_text(
            attributes,
            core_elements,
            "has_purpose",
            "hasPurpose",
            "motivation",
            "purpose",
        ) or "动作意图待补充"
        manner_text = _event_action_pick_text(
            attributes,
            core_elements,
            "has_manner",
            "hasManner",
            "manner",
        ) or "执行方式待补充"
        instance_text = _event_action_pick_text(
            attributes,
            core_elements,
            "has_instance",
            "hasInstance",
            "instance",
            "has_instrument",
            "hasInstrument",
            "instrument",
        )
        core_elements["has_agent"] = agent_text
        core_elements["hasAgent"] = agent_text
        core_elements["has_target"] = target_text
        core_elements["hasTarget"] = target_text
        core_elements["has_purpose"] = purpose_text
        core_elements["hasPurpose"] = purpose_text
        core_elements["has_manner"] = manner_text
        core_elements["hasManner"] = manner_text
        if instance_text:
            core_elements["has_instance"] = instance_text
            core_elements["hasInstance"] = instance_text
            core_elements.pop("has_instrument", None)
            core_elements.pop("hasInstrument", None)
        attributes["core_elements"] = core_elements
        attributes["actor"] = agent_text
        attributes["agent"] = agent_text
        attributes["target"] = target_text
        attributes["purpose"] = purpose_text
        attributes["manner"] = manner_text
        if instance_text and not _to_text(attributes.get("instance")):
            attributes["instance"] = instance_text
        actor = agent_text
        target = target_text
        if not _to_text(attributes.get("implementation_code")):
            attributes["implementation_code"] = implementation_code
        if not _to_text(attributes.get("implementation_code_source")):
            attributes["implementation_code_source"] = implementation_code_source
        property_values = _normalize_property_items(attributes.get("property_values"), default_source="action_attr")
        property_values = _merge_property_items(
            property_values,
            [
                _build_property_item("action_name", action_name, source="action_core", confidence=0.96),
                _build_property_item("action_class", action_class, source="action_core", confidence=0.95),
                _build_property_item("actor", actor, source="action_core", confidence=0.94),
                _build_property_item("target", target, source="action_core", confidence=0.94),
                _build_property_item("event_label", _sanitize_zh_display_name(event_label_raw), source="action_core", confidence=0.9),
                _build_property_item("implementation_code", implementation_code, source="action_core", confidence=0.99),
            ],
            limit=24,
        )
        property_values = _merge_property_items(
            property_values,
            _participants_to_property_items(attributes.get("participants"), source="action_participant", confidence=0.72),
            limit=24,
        )
        property_values = _merge_property_items(
            property_values,
            _extract_properties_from_text(
                source_content,
                anchor_terms=[action_name, action_class, actor, target],
                source="action_doc",
                confidence=0.6,
                max_items=16,
            ),
            limit=24,
        )
        attributes["property_values"] = property_values
        attributes["properties"] = [
            item["name"]
            for item in property_values
            if isinstance(item, dict) and _to_text(item.get("name"))
        ][:24]
        attributes["property_count"] = len(property_values)
        action_records.append(
            {
                "source_doc_id": doc_id,
                "source_doc_name": resolved_doc_name,
                "record_key": record_key,
                "record_name": action_name,
                "record_zh_name": action_name,
                "source_content": source_content,
                "attributes": attributes,
            }
        )

    def _normalize_logic_involved_entities(raw_value: Any) -> list[str]:
        normalized: list[str] = []
        seen: set[str] = set()

        def _append_entity_name(candidate_raw: Any) -> None:
            if candidate_raw is None:
                return
            if isinstance(candidate_raw, list):
                for item in candidate_raw:
                    _append_entity_name(item)
                return
            if isinstance(candidate_raw, dict):
                for key in (
                    "entity",
                    "entity_type",
                    "target_class",
                    "class_name",
                    "class",
                    "name",
                    "value",
                ):
                    value = _to_text(candidate_raw.get(key))
                    if value:
                        _append_entity_name(value)
                return
            raw_text = _to_text(candidate_raw)
            if not raw_text:
                return
            if raw_text.startswith("[") and raw_text.endswith("]"):
                try:
                    parsed = json.loads(raw_text)
                except Exception:
                    parsed = None
                if isinstance(parsed, list):
                    _append_entity_name(parsed)
                    return
            split_values = re.split(r"[，,；;|/]+", raw_text)
            for value in split_values:
                name = _resolve_known_logic_entity(value)
                if not name:
                    continue
                key = _normalize_lookup_key(name)
                if not key or key in seen:
                    continue
                seen.add(key)
                normalized.append(name)
                if len(normalized) >= 24:
                    return

        _append_entity_name(raw_value)
        return normalized[:24]

    def _build_logic_record(
        *,
        title_raw: Any,
        content_raw: Any,
        involved_entities_raw: Any,
        doc_id_raw: Any = "",
        doc_name_raw: Any = "",
    ) -> dict[str, Any] | None:
        content = re.sub(r"\s+", " ", _to_text(content_raw)).strip()
        if not content:
            return None
        title = _ensure_logic_suffix(
            _sanitize_zh_display_name(title_raw) or _build_content_excerpt(content, limit=48) or "业务逻辑"
        )
        doc_id = _resolve_doc_id(doc_id_raw, doc_name_raw)
        if not doc_id:
            return None
        resolved_doc_name, _, _ = _doc_content(doc_id, content)
        if not resolved_doc_name:
            resolved_doc_name = _sanitize_technical_name(doc_name_raw) or _to_text(doc_name_raw) or doc_id
        involved_entities = _normalize_logic_involved_entities(involved_entities_raw)
        # involved_entities 为空时不抽取为 logic。
        if not involved_entities:
            return None
        logic_seed = "|".join(
            [
                workspace_scope,
                _to_text(doc_id),
                title,
                content,
                "|".join(involved_entities),
            ]
        )
        record_key = f"logic::{_hash_token(logic_seed)}"
        return {
            "source_doc_id": doc_id,
            "source_doc_name": resolved_doc_name,
            "record_key": record_key,
            "record_name": title,
            "record_zh_name": title,
            "title": title,
            "content": content,
            "involved_entities": involved_entities,
        }

    def _append_logic_record(
        *,
        title_raw: Any,
        content_raw: Any,
        involved_entities_raw: Any,
        doc_id_raw: Any = "",
        doc_name_raw: Any = "",
    ) -> None:
        logic_record = _build_logic_record(
            title_raw=title_raw,
            content_raw=content_raw,
            involved_entities_raw=involved_entities_raw,
            doc_id_raw=doc_id_raw,
            doc_name_raw=doc_name_raw,
        )
        if not isinstance(logic_record, dict):
            return
        record_key = _to_text(logic_record.get("record_key"))
        if record_key in seen_logic:
            return
        seen_logic.add(record_key)
        logic_records.append(logic_record)

    def _append_logic_from_constraints(
        *,
        constraints_raw: Any,
        entity_name_raw: Any = "",
        doc_id_raw: Any = "",
        doc_name_raw: Any = "",
    ) -> None:
        constraints = constraints_raw if isinstance(constraints_raw, list) else []
        for item in constraints:
            if not isinstance(item, dict):
                continue
            description = _to_text(item.get("description") or item.get("rule") or item.get("rule_expression"))
            applies_when = _to_text(item.get("applies_when"))
            action_text = _to_text(item.get("action"))
            content_parts = [part for part in [description] if part]
            if applies_when:
                content_parts.append(f"触发条件: {applies_when}")
            if action_text:
                content_parts.append(f"规则动作: {action_text}")
            content = "；".join(content_parts)
            if not content:
                continue
            title = _to_text(item.get("constraint_name") or item.get("name")) or "业务规则"
            constraint_doc_id = _to_text(item.get("source_doc_id")) or _extract_source_doc_id_from_support(item) or _to_text(doc_id_raw)
            constraint_doc_name = _to_text(item.get("source_doc_name") or item.get("source_name")) or _to_text(doc_name_raw)
            _append_logic_record(
                title_raw=title,
                content_raw=content,
                involved_entities_raw=[
                    entity_name_raw,
                    item.get("entity"),
                    item.get("entity_type"),
                    item.get("target_class"),
                    item.get("class_name"),
                ],
                doc_id_raw=constraint_doc_id,
                doc_name_raw=constraint_doc_name,
            )

    draft_entity_types = draft.get("entity_types") if isinstance(draft.get("entity_types"), list) else []
    for item in draft_entity_types:
        if not isinstance(item, dict):
            continue
        if _to_text(item.get("source_kind")) != "document":
            continue
        constraints = item.get("constraints") if isinstance(item.get("constraints"), list) else []
        _append_entity_record(
            entity_name_raw=item.get("entity_type"),
            entity_zh_name_raw=item.get("entity_type_zh"),
            doc_id_raw=item.get("source_ref"),
            extra_attributes={
                "semantic_type": _normalize_class_kind(item.get("semantic_type")),
                "constraints": [constraint for constraint in constraints if isinstance(constraint, dict)][:12],
                "hints": _normalize_str_list(item.get("hints"))[:12],
                "source": "draft_entity_types",
            },
        )
        _append_logic_from_constraints(
            constraints_raw=constraints,
            entity_name_raw=item.get("entity_type"),
            doc_id_raw=item.get("source_ref"),
        )

    draft_entities = draft.get("entities") if isinstance(draft.get("entities"), list) else []
    for item in draft_entities:
        if not isinstance(item, dict):
            continue
        provenance = item.get("provenance") if isinstance(item.get("provenance"), dict) else {}
        source_type = _normalize_source_type(provenance.get("source_type"))
        if source_type != "unstructured":
            continue
        external_ids = item.get("external_ids") if isinstance(item.get("external_ids"), dict) else {}
        attributes = item.get("attributes") if isinstance(item.get("attributes"), dict) else {}
        doc_id = _to_text(external_ids.get("source_doc_id")) or _to_text(provenance.get("record_id")) or _to_text(attributes.get("source_ref"))
        doc_name = _to_text(provenance.get("source_name"))
        _append_entity_record(
            entity_name_raw=item.get("canonical_name"),
            entity_zh_name_raw=item.get("zh_name") or attributes.get("zh_name"),
            doc_id_raw=doc_id,
            doc_name_raw=doc_name,
            aliases=item.get("aliases") if isinstance(item.get("aliases"), list) else [],
            extra_attributes={
                "confidence": _clamp_confidence(item.get("confidence"), 0.6),
                "status": _to_text(item.get("status")),
                "source_name": doc_name,
                "source_ref": doc_id,
                "semantic_type": _normalize_class_kind(attributes.get("class_kind")),
                "constraints": [
                    constraint
                    for constraint in (attributes.get("constraints") if isinstance(attributes.get("constraints"), list) else [])
                    if isinstance(constraint, dict)
                ][:12],
            },
        )
        _append_logic_from_constraints(
            constraints_raw=attributes.get("constraints"),
            entity_name_raw=item.get("canonical_name"),
            doc_id_raw=doc_id,
            doc_name_raw=doc_name,
        )

    llm_details = draft.get("llm_extraction") if isinstance(draft.get("llm_extraction"), dict) else {}
    llm_raw_details = llm_details.get("details") if isinstance(llm_details.get("details"), dict) else {}
    llm_classes = llm_raw_details.get("classes") if isinstance(llm_raw_details.get("classes"), list) else []
    for class_item in llm_classes:
        if not isinstance(class_item, dict):
            continue
        if _normalize_source_type(class_item.get("source_type")) != "unstructured":
            continue
        class_name = _sanitize_technical_name(class_item.get("name")) or _to_text(class_item.get("name"))
        if not class_name:
            continue
        class_zh_name = _sanitize_zh_display_name(class_item.get("zh_name"))
        class_doc_id = _to_text(class_item.get("source_doc_id") or class_item.get("doc_id"))
        class_doc_name = _to_text(class_item.get("source_doc_name") or class_item.get("source_name"))
        class_source_fields = _normalize_str_list(class_item.get("source_fields"))[:60]
        class_constraints = class_item.get("constraints") if isinstance(class_item.get("constraints"), list) else []
        resolved_doc_id = _resolve_doc_id(class_doc_id, class_doc_name)
        _, class_source_content, _ = _doc_content(resolved_doc_id)
        class_property_values = _extract_field_value_properties(
            class_source_content,
            class_source_fields,
            source="llm_class_field",
            confidence=0.66,
            max_items=12,
        )
        class_property_values = _merge_property_items(
            class_property_values,
            _constraints_to_property_items(class_constraints, source="llm_class_constraint"),
            limit=20,
        )
        _append_entity_record(
            entity_name_raw=class_name,
            entity_zh_name_raw=class_zh_name,
            doc_id_raw=resolved_doc_id,
            doc_name_raw=class_doc_name,
            aliases=[class_name, _to_text(class_item.get("event_name"))],
            extra_attributes={
                "source": "llm_class",
                "confidence": _clamp_confidence(class_item.get("confidence"), 0.64),
                "semantic_type": _normalize_class_kind(class_item.get("class_kind")),
                "source_fields": class_source_fields,
                "constraints": [item for item in class_constraints if isinstance(item, dict)][:12],
                "property_values": class_property_values,
            },
        )
        _append_logic_from_constraints(
            constraints_raw=class_constraints,
            entity_name_raw=class_name,
            doc_id_raw=resolved_doc_id,
            doc_name_raw=class_doc_name,
        )

    def _event_action_pick_text(event_item: dict[str, Any], core_elements: dict[str, Any], *keys: str) -> str:
        for source in (core_elements, event_item):
            if not isinstance(source, dict):
                continue
            for key in keys:
                value = source.get(key)
                if isinstance(value, (dict, list)):
                    try:
                        value_text = json.dumps(value, ensure_ascii=False)
                    except Exception:
                        value_text = _to_text(value)
                else:
                    value_text = _to_text(value)
                value_text = re.sub(r"\s+", " ", value_text).strip()
                if value_text:
                    return value_text
        return ""

    def _event_action_pick_list(event_item: dict[str, Any], core_elements: dict[str, Any], *keys: str) -> list[str]:
        values: list[str] = []
        seen: set[str] = set()

        def _append(raw: Any) -> None:
            if raw is None:
                return
            if isinstance(raw, list):
                for item in raw:
                    _append(item)
                return
            if isinstance(raw, dict):
                candidate = _sanitize_technical_name(
                    raw.get("target_entity")
                    or raw.get("target_class")
                    or raw.get("entity_type")
                    or raw.get("class")
                    or raw.get("entity")
                ) or _to_text(
                    raw.get("target_entity")
                    or raw.get("target_class")
                    or raw.get("entity_type")
                    or raw.get("class")
                    or raw.get("entity")
                    or raw.get("name")
                    or raw.get("value")
                    or raw.get("text")
                )
                candidate = re.sub(r"\s+", " ", candidate).strip()
                if not candidate:
                    return
                key = _normalize_lookup_key(candidate)
                if not key or key in seen:
                    return
                seen.add(key)
                values.append(candidate)
                return
            raw_text = _to_text(raw).strip()
            if not raw_text:
                return
            if raw_text.startswith("[") and raw_text.endswith("]"):
                try:
                    parsed = json.loads(raw_text)
                except Exception:
                    parsed = None
                if isinstance(parsed, list):
                    _append(parsed)
                    return
            key = _normalize_lookup_key(raw_text)
            if not key or key in seen:
                return
            seen.add(key)
            values.append(raw_text)

        for source in (core_elements, event_item):
            if not isinstance(source, dict):
                continue
            for key in keys:
                _append(source.get(key))
        return values

    def _event_action_actor_target_from_participants(participants: list[dict[str, Any]]) -> tuple[str, str]:
        actor = ""
        target = ""
        for participant in participants:
            if not isinstance(participant, dict):
                continue
            role_key = _normalize_event_role_relation_type(participant.get("role"))
            target_name = _sanitize_technical_name(
                participant.get("target_class")
                or participant.get("class")
                or participant.get("entity")
            ) or _to_text(participant.get("target_class") or participant.get("class") or participant.get("entity"))
            if not target_name:
                continue
            if not actor and role_key in {"has_actor", "has_buyer", "has_seller"}:
                actor = target_name
            elif not target and role_key in {"has_target", "has_product", "has_participant"}:
                target = target_name
            if actor and target:
                break
        return actor, target

    def _normalize_required_event_action_core_elements(event_item: dict[str, Any], participants: list[dict[str, Any]], event_nature: str) -> dict[str, Any]:
        core_elements = event_item.get("core_elements") if isinstance(event_item.get("core_elements"), dict) else {}
        normalized = dict(core_elements)
        participant_values = _event_action_pick_list(
            event_item,
            core_elements,
            "has_participant",
            "hasParticipant",
        )
        if not participant_values:
            for participant in participants:
                if not isinstance(participant, dict):
                    continue
                target_name = _sanitize_technical_name(
                    participant.get("target_entity")
                    or participant.get("target_class")
                    or participant.get("entity_type")
                    or participant.get("class")
                    or participant.get("entity")
                ) or _to_text(
                    participant.get("target_entity")
                    or participant.get("target_class")
                    or participant.get("entity_type")
                    or participant.get("class")
                    or participant.get("entity")
                )
                if target_name and target_name not in participant_values:
                    participant_values.append(target_name)
        if participant_values:
            normalized["has_participant"] = participant_values[:24]
            normalized["hasParticipant"] = participant_values[:24]

        if event_nature != "action":
            result_text = _event_action_pick_text(
                event_item,
                core_elements,
                "has_result",
                "hasResult",
                "leadsTo",
                "result",
                "result_text",
            )
            precondition_text = _event_action_pick_text(
                event_item,
                core_elements,
                "has_precondition",
                "hasPrecondition",
                "precondition",
                "precondition_text",
            )
            if result_text:
                normalized["has_result"] = result_text
                normalized["hasResult"] = result_text
            else:
                normalized.pop("has_result", None)
                normalized.pop("hasResult", None)
            if precondition_text:
                normalized["has_precondition"] = precondition_text
                normalized["hasPrecondition"] = precondition_text
            else:
                normalized.pop("has_precondition", None)
                normalized.pop("hasPrecondition", None)
        else:
            for key in ("has_result", "hasResult", "has_precondition", "hasPrecondition"):
                if key in normalized:
                    normalized.pop(key, None)

        if event_nature == "action":
            participant_actor, participant_target = _event_action_actor_target_from_participants(participants)
            agent_text = _event_action_pick_text(
                event_item,
                core_elements,
                "has_agent",
                "hasAgent",
                "performed_by",
                "performedBy",
                "agent",
                "actor",
            ) or participant_actor or "执行主体待补充"
            target_text = _event_action_pick_text(
                event_item,
                core_elements,
                "has_target",
                "hasTarget",
                "object_of_action",
                "objectOfAction",
                "target",
            ) or participant_target or "作用对象待补充"
            purpose_text = _event_action_pick_text(
                event_item,
                core_elements,
                "has_purpose",
                "hasPurpose",
                "motivation",
                "purpose",
            ) or "动作意图待补充"
            manner_text = _event_action_pick_text(
                event_item,
                core_elements,
                "has_manner",
                "hasManner",
                "manner",
            ) or "执行方式待补充"
            normalized["has_agent"] = agent_text
            normalized["hasAgent"] = agent_text
            normalized["has_target"] = target_text
            normalized["hasTarget"] = target_text
            normalized["has_purpose"] = purpose_text
            normalized["hasPurpose"] = purpose_text
            normalized["has_manner"] = manner_text
            normalized["hasManner"] = manner_text

        return normalized

    llm_events = llm_raw_details.get("events") if isinstance(llm_raw_details.get("events"), list) else []
    for event_item in llm_events:
        if not isinstance(event_item, dict):
            continue
        support_obj = event_item.get("support") if isinstance(event_item.get("support"), dict) else {}
        participants = [item for item in (event_item.get("participants") if isinstance(event_item.get("participants"), list) else []) if isinstance(item, dict)]
        source_doc_id = _to_text(event_item.get("source_doc_id")) or _extract_source_doc_id_from_support(event_item)
        event_quote = _extract_event_quote(event_item)
        normalized_event_nature = _to_text(event_item.get("event_nature")).lower()
        if normalized_event_nature not in {"event", "action"}:
            normalized_event_nature = "action" if _to_text(event_item.get("action")) else "event"
        normalized_core_elements = _normalize_required_event_action_core_elements(event_item, participants, normalized_event_nature)
        event_nature, event_action, event_label = _append_event_record(
            event_class_raw=event_item.get("event_class") or event_item.get("event_type") or event_item.get("event_name"),
            event_label_raw=event_item.get("event_zh_name") or event_item.get("event_name") or event_item.get("event_label"),
            event_nature_raw=event_item.get("event_nature"),
            action_raw=event_item.get("action"),
            doc_id_raw=source_doc_id,
            participants=participants,
            support_obj=support_obj,
            quote_raw=event_quote,
            extra_attributes={
                "source": "llm",
                "confidence": _clamp_confidence(event_item.get("confidence"), 0.62),
                "event_name": _to_text(event_item.get("event_name")),
                "core_elements": normalized_core_elements,
                "property_values": _dict_scalar_property_items(
                    event_item,
                    skip_keys={
                        "event_class",
                        "event_type",
                        "event_name",
                        "event_zh_name",
                        "event_label",
                        "event_nature",
                        "action",
                        "participants",
                        "support",
                        "source_doc_id",
                        "confidence",
                    },
                    source="llm_event",
                    confidence=0.66,
                    max_items=12,
                ),
            },
        )

        if event_nature != "action":
            continue
        actor, target = _event_action_actor_target_from_participants(participants)
        if not actor:
            actor = _event_action_pick_text(
                event_item,
                normalized_core_elements,
                "has_agent",
                "hasAgent",
                "performed_by",
                "performedBy",
                "agent",
                "actor",
            )
        if not target:
            target = _event_action_pick_text(
                event_item,
                normalized_core_elements,
                "has_target",
                "hasTarget",
                "object_of_action",
                "objectOfAction",
                "target",
            )
        _append_action_record(
            action_name_raw=event_action or event_item.get("action") or event_label,
            action_class_raw=event_item.get("event_class") or event_item.get("event_name"),
            doc_id_raw=source_doc_id,
            actor_raw=actor,
            target_raw=target,
            event_label_raw=event_label,
            quote_raw=event_quote,
            participants=participants,
            support_obj=support_obj,
            extra_attributes={
                "source": "llm",
                "confidence": _clamp_confidence(event_item.get("confidence"), 0.62),
                "event_nature": event_nature,
                "core_elements": normalized_core_elements,
                "property_values": _dict_scalar_property_items(
                    event_item,
                    skip_keys={
                        "event_class",
                        "event_type",
                        "event_name",
                        "event_zh_name",
                        "event_label",
                        "event_nature",
                        "action",
                        "participants",
                        "support",
                        "source_doc_id",
                        "confidence",
                    },
                    source="llm_action",
                    confidence=0.66,
                    max_items=12,
                ),
            },
        )

    llm_entity_constraints = (
        llm_raw_details.get("entity_constraints")
        if isinstance(llm_raw_details.get("entity_constraints"), list)
        else []
    )
    for constraint_item in llm_entity_constraints:
        if not isinstance(constraint_item, dict):
            continue
        entity_name = _sanitize_technical_name(
            constraint_item.get("entity")
            or constraint_item.get("class_name")
            or constraint_item.get("target_class")
        ) or _to_text(
            constraint_item.get("entity")
            or constraint_item.get("class_name")
            or constraint_item.get("target_class")
        )
        if not entity_name:
            continue
        support_obj = constraint_item.get("support") if isinstance(constraint_item.get("support"), dict) else {}
        source_doc_id = _to_text(constraint_item.get("source_doc_id")) or _extract_source_doc_id_from_support(constraint_item)
        constraint_quote = _extract_event_quote(constraint_item)
        normalized_constraint = {
            "constraint_name": _to_text(constraint_item.get("constraint_name") or constraint_item.get("name")) or "业务规则",
            "constraint_type": _to_text(constraint_item.get("constraint_type") or "other").lower() or "other",
            "description": _to_text(
                constraint_item.get("description")
                or constraint_item.get("rule")
                or constraint_item.get("rule_expression")
            ),
            "rule_expression": _to_text(constraint_item.get("rule_expression")),
            "applies_when": _to_text(constraint_item.get("applies_when")),
            "action": _sanitize_zh_display_name(constraint_item.get("action")) or _to_text(constraint_item.get("action")),
            "source_doc_id": source_doc_id,
            "support": support_obj,
            "confidence": _clamp_confidence(constraint_item.get("confidence"), 0.62),
        }
        _append_logic_from_constraints(
            constraints_raw=[constraint_item],
            entity_name_raw=entity_name,
            doc_id_raw=source_doc_id,
            doc_name_raw=constraint_item.get("source_doc_name") or constraint_item.get("source_name"),
        )
        _append_entity_record(
            entity_name_raw=entity_name,
            entity_zh_name_raw=constraint_item.get("entity_zh_name"),
            doc_id_raw=source_doc_id,
            aliases=[entity_name, _to_text(constraint_item.get("entity"))],
            extra_attributes={
                "constraints": [normalized_constraint],
                "semantic_type": "rule",
                "source": "llm_constraint",
                "quote": constraint_quote,
            },
        )

    llm_logic_descriptions = (
        llm_raw_details.get("logic_descriptions")
        if isinstance(llm_raw_details.get("logic_descriptions"), list)
        else []
    )
    if not llm_logic_descriptions:
        llm_logic_descriptions = (
            llm_raw_details.get("business_logic")
            if isinstance(llm_raw_details.get("business_logic"), list)
            else []
        )
    if not llm_logic_descriptions:
        llm_logic_descriptions = (
            llm_raw_details.get("logic")
            if isinstance(llm_raw_details.get("logic"), list)
            else []
        )
    logic_candidates_by_doc: dict[str, list[dict[str, Any]]] = {}
    for logic_item in llm_logic_descriptions:
        if not isinstance(logic_item, dict):
            continue
        source_doc_id = _to_text(logic_item.get("source_doc_id")) or _extract_source_doc_id_from_support(logic_item)
        doc_key = source_doc_id or "__unknown_doc__"
        logic_candidates_by_doc.setdefault(doc_key, []).append(logic_item)

    def _collect_logic_records_for_doc(doc_items: list[dict[str, Any]]) -> list[dict[str, Any]]:
        partial_records: list[dict[str, Any]] = []
        partial_seen: set[str] = set()
        for logic_item in doc_items:
            if not isinstance(logic_item, dict):
                continue
            source_doc_id = _to_text(logic_item.get("source_doc_id")) or _extract_source_doc_id_from_support(logic_item)
            involved_entities_raw = logic_item.get("involved_entities")
            if not involved_entities_raw:
                involved_entities_raw = [
                    logic_item.get("entity"),
                    logic_item.get("entity_type"),
                    logic_item.get("target_class"),
                    logic_item.get("class_name"),
                    logic_item.get("related_entities"),
                ]
            logic_record = _build_logic_record(
                title_raw=_to_text(logic_item.get("title") or logic_item.get("name")) or "业务逻辑",
                content_raw=(
                    _to_text(logic_item.get("content"))
                    or _to_text(logic_item.get("description"))
                    or _to_text(logic_item.get("logic"))
                    or _to_text(logic_item.get("text"))
                    or _to_text(logic_item.get("summary"))
                ),
                involved_entities_raw=involved_entities_raw,
                doc_id_raw=source_doc_id,
                doc_name_raw=logic_item.get("source_doc_name") or logic_item.get("source_name"),
            )
            if not isinstance(logic_record, dict):
                continue
            record_key = _to_text(logic_record.get("record_key"))
            if not record_key or record_key in partial_seen:
                continue
            partial_seen.add(record_key)
            partial_records.append(logic_record)
        return partial_records

    if logic_candidates_by_doc:
        with concurrent.futures.ThreadPoolExecutor(max_workers=max(1, len(logic_candidates_by_doc))) as executor:
            future_map = {
                executor.submit(_collect_logic_records_for_doc, doc_items): doc_key
                for doc_key, doc_items in logic_candidates_by_doc.items()
                if doc_items
            }
            for future in concurrent.futures.as_completed(future_map):
                doc_key = future_map.get(future, "")
                try:
                    partial_records = future.result()
                except Exception as exc:
                    logger.warning(
                        "collect_unstructured_storage_records: collect logic records failed ws=%s doc=%s error=%s",
                        ws_id,
                        doc_key,
                        exc,
                    )
                    continue
                for logic_record in partial_records:
                    if not isinstance(logic_record, dict):
                        continue
                    record_key = _to_text(logic_record.get("record_key"))
                    if not record_key or record_key in seen_logic:
                        continue
                    seen_logic.add(record_key)
                    logic_records.append(logic_record)

    # 仅使用多阶段 LLM 的文档分析结果，避免规则硬编码补全 Action/Event。

    def _core_value_to_text(value: Any) -> str:
        if isinstance(value, (dict, list)):
            try:
                return json.dumps(value, ensure_ascii=False)
            except Exception:
                return _to_text(value)
        return _to_text(value)

    def _core_pick_text(attrs: dict[str, Any], *keys: str) -> str:
        core_elements = attrs.get("core_elements") if isinstance(attrs.get("core_elements"), dict) else {}
        for key in keys:
            value = core_elements.get(key)
            if value is not None and _to_text(_core_value_to_text(value)):
                return _core_value_to_text(value)
        for key in keys:
            value = attrs.get(key)
            if value is not None and _to_text(_core_value_to_text(value)):
                return _core_value_to_text(value)
        return ""

    def _core_pick_list(attrs: dict[str, Any], *keys: str) -> list[Any]:
        core_elements = attrs.get("core_elements") if isinstance(attrs.get("core_elements"), dict) else {}
        for key in keys:
            value = core_elements.get(key)
            if isinstance(value, list):
                return [item for item in value if item is not None]
        for key in keys:
            value = attrs.get(key)
            if isinstance(value, list):
                return [item for item in value if item is not None]
        return []

    def _core_pick_required_text(attrs: dict[str, Any], fallback: str, *keys: str) -> str:
        value = _core_pick_text(attrs, *keys)
        return value if _to_text(value) else fallback

    def _event_participant_instance_values(attrs: dict[str, Any]) -> list[str]:
        values: list[str] = []
        seen: set[str] = set()

        def _append_value(raw_value: Any) -> None:
            normalized = _sanitize_technical_name(raw_value) or _to_text(raw_value)
            if not normalized:
                return
            key = _normalize_lookup_key(normalized)
            if key in seen:
                return
            seen.add(key)
            values.append(normalized)

        participant_rows = attrs.get("participants") if isinstance(attrs.get("participants"), list) else []
        for participant in participant_rows:
            if not isinstance(participant, dict):
                continue
            _append_value(
                participant.get("target_entity")
                or participant.get("target_class")
                or participant.get("entity_type")
                or participant.get("class")
                or participant.get("entity")
            )

        participant_core = _core_pick_list(attrs, "has_participant", "hasParticipant", "participants")
        for item in participant_core:
            if isinstance(item, dict):
                _append_value(
                    item.get("target_entity")
                    or item.get("target_class")
                    or item.get("entity_type")
                    or item.get("class")
                    or item.get("entity")
                )
            else:
                _append_value(item)
        return values

    def _event_participant_instance_maps(attrs: dict[str, Any]) -> list[dict[str, str]]:
        pair_rows: list[tuple[str, str]] = []
        seen_pairs: set[tuple[str, str]] = set()

        def _append_map(entity_raw: Any, value_raw: Any) -> None:
            entity_key = _sanitize_technical_name(entity_raw) or _to_text(entity_raw)
            value_text = _normalize_instrument_pair_value(value_raw)
            if not entity_key or not value_text or _is_low_signal_instrument_instance_value(value_text):
                return
            marker = (_normalize_lookup_key(entity_key), _normalize_lookup_key(value_text))
            if not marker[0] or not marker[1] or marker in seen_pairs:
                return
            seen_pairs.add(marker)
            pair_rows.append((entity_key, value_text))

        participant_rows = attrs.get("participants") if isinstance(attrs.get("participants"), list) else []
        for participant in participant_rows:
            if not isinstance(participant, dict):
                continue
            _append_map(
                participant.get("target_class")
                or participant.get("entity_type")
                or participant.get("class")
                or participant.get("entity")
                or participant.get("target_entity"),
                participant.get("target_instance")
                or participant.get("instance")
                or participant.get("target")
                or participant.get("name")
                or participant.get("value")
                or participant.get("text"),
            )

        participant_core = _core_pick_list(attrs, "has_participant", "hasParticipant", "participants")
        for item in participant_core:
            if not isinstance(item, dict):
                continue
            _append_map(
                item.get("target_class")
                or item.get("entity_type")
                or item.get("class")
                or item.get("entity")
                or item.get("target_entity"),
                item.get("target_instance")
                or item.get("instance")
                or item.get("target")
                or item.get("name")
                or item.get("value")
                or item.get("text"),
            )

        maps: list[dict[str, str]] = []
        current_map: dict[str, str] = {}
        for entity_name, instance_value in pair_rows:
            existing_value = current_map.get(entity_name)
            if existing_value and _normalize_lookup_key(existing_value) != _normalize_lookup_key(instance_value):
                if current_map:
                    maps.append(dict(current_map))
                current_map = {entity_name: instance_value}
                continue
            current_map[entity_name] = instance_value
        if current_map:
            maps.append(dict(current_map))

        if maps:
            return _normalize_instance_map_list(maps)[:60]
        return _normalize_instance_map_list(
            _core_pick_text(attrs, "instance", "has_instance", "hasInstance")
        )[:60]

    # Align unstructured_data_action names with canvas action node names.
    action_canvas_name_by_key: dict[str, str] = {}
    action_canvas_tech_by_key: dict[str, str] = {}
    draft_action_entity_types = draft.get("entity_types") if isinstance(draft.get("entity_types"), list) else []
    for entity_item in draft_action_entity_types:
        if not isinstance(entity_item, dict):
            continue
        semantic = _normalize_class_kind(entity_item.get("semantic_type") or entity_item.get("class_kind"))
        if semantic != "action":
            continue
        technical_name = _sanitize_technical_name(entity_item.get("entity_type")) or _to_text(entity_item.get("entity_type"))
        display_name = _ensure_action_event_zh_suffix(
            _sanitize_zh_display_name(entity_item.get("entity_type_zh")) or technical_name,
            "action",
        ) or technical_name
        if not display_name:
            continue
        candidate_values = (
            [technical_name, display_name]
            + _normalize_str_list(entity_item.get("source_names"))
            + _normalize_str_list(entity_item.get("hints"))
        )
        for raw in candidate_values:
            key = _normalize_lookup_key(raw)
            if not key:
                continue
            action_canvas_name_by_key.setdefault(key, display_name)
            if technical_name:
                action_canvas_tech_by_key.setdefault(key, technical_name)

    def _resolve_action_canvas_alignment(*candidates: Any) -> tuple[str, str]:
        for value in candidates:
            key = _normalize_lookup_key(value)
            if not key:
                continue
            display_name = _to_text(action_canvas_name_by_key.get(key))
            if not display_name:
                continue
            technical_name = _to_text(action_canvas_tech_by_key.get(key)) or display_name
            return technical_name, display_name
        return "", ""

    event_core_records: list[dict[str, Any]] = []
    for record in event_records:
        if not isinstance(record, dict):
            continue
        attrs = record.get("attributes") if isinstance(record.get("attributes"), dict) else {}
        if _to_text(attrs.get("event_nature")).lower() == "action":
            continue
        participants_for_name = [
            item
            for item in (attrs.get("participants") if isinstance(attrs.get("participants"), list) else [])
            if isinstance(item, dict)
        ][:24]
        instance_tokens = _collect_event_action_instance_tokens(participants_for_name)
        normalized_event_class = _canonicalize_event_action_entity_name(
            event_nature="event",
            entity_name=attrs.get("event_class") or record.get("record_name"),
            event_class=attrs.get("event_class"),
            event_name=attrs.get("event_name") or record.get("record_name"),
            event_label=record.get("record_zh_name") or attrs.get("event_label"),
            action_text=attrs.get("action"),
            participants=participants_for_name,
        )
        normalized_event_zh = _strip_instance_tokens_from_text(
            _to_text(record.get("record_zh_name")) or _to_text(attrs.get("event_label")) or normalized_event_class,
            instance_tokens,
        ) or (_to_text(record.get("record_zh_name")) or _to_text(attrs.get("event_label")) or normalized_event_class)
        normalized_event_zh = _ensure_action_event_zh_suffix(normalized_event_zh, "event") or normalized_event_zh
        participant_instance_maps = _event_participant_instance_maps(attrs)
        participant_instances = _event_participant_instance_values(attrs)
        has_participant_text = json.dumps(participant_instances, ensure_ascii=False) if participant_instances else ""
        instance_text = json.dumps(participant_instance_maps, ensure_ascii=False) if participant_instance_maps else ""
        event_core_records.append(
            {
                "source_doc_id": _to_text(record.get("source_doc_id")),
                "source_doc_name": _to_text(record.get("source_doc_name")),
                "record_key": _to_text(record.get("record_key")),
                "event_class": normalized_event_class or _to_text(record.get("record_name")),
                "event_zh_name": normalized_event_zh,
                "at_time": _core_pick_text(attrs, "at_time", "atTime", "occurs_at", "startTime", "start_time"),
                "at_place": _core_pick_text(attrs, "at_place", "atPlace", "located_at", "location", "place"),
                "has_participant": has_participant_text,
                "has_result": _core_pick_text(
                    attrs,
                    "has_result",
                    "hasResult",
                    "result",
                    "result_text",
                ),
                "has_precondition": _core_pick_text(
                    attrs,
                    "has_precondition",
                    "hasPrecondition",
                    "precondition",
                    "precondition_text",
                ),
                "instance": instance_text,
            }
        )

    raw_event_record_by_key: dict[str, dict[str, Any]] = {}
    for record in event_records:
        if not isinstance(record, dict):
            continue
        record_key = _to_text(record.get("record_key"))
        if record_key and record_key not in raw_event_record_by_key:
            raw_event_record_by_key[record_key] = record

    raw_action_record_by_key: dict[str, dict[str, Any]] = {}
    for record in action_records:
        if not isinstance(record, dict):
            continue
        record_key = _to_text(record.get("record_key"))
        if record_key and record_key not in raw_action_record_by_key:
            raw_action_record_by_key[record_key] = record

    action_core_records: list[dict[str, Any]] = []
    for record in action_records:
        if not isinstance(record, dict):
            continue
        attrs = record.get("attributes") if isinstance(record.get("attributes"), dict) else {}
        participants_for_name = [
            item
            for item in (attrs.get("participants") if isinstance(attrs.get("participants"), list) else [])
            if isinstance(item, dict)
        ][:24]
        instance_tokens = _collect_event_action_instance_tokens(participants_for_name)
        aligned_action_tech, aligned_action_display = _resolve_action_canvas_alignment(
            attrs.get("action_class"),
            attrs.get("action_name"),
            attrs.get("event_label"),
            record.get("record_name"),
            record.get("record_zh_name"),
        )
        if not aligned_action_display:
            aligned_action_display = _ensure_action_event_zh_suffix(
                _to_text(record.get("record_zh_name"))
                or _to_text(attrs.get("action_name"))
                or _to_text(record.get("record_name")),
                "action",
            ) or _to_text(record.get("record_name"))
        aligned_action_display = _strip_instance_tokens_from_text(aligned_action_display, instance_tokens) or aligned_action_display
        aligned_action_display = _ensure_action_event_zh_suffix(aligned_action_display, "action") or aligned_action_display
        normalized_action_class = _canonicalize_event_action_entity_name(
            event_nature="action",
            entity_name=attrs.get("action_class") or attrs.get("event_class") or record.get("record_name"),
            event_class=attrs.get("action_class") or attrs.get("event_class"),
            event_name=attrs.get("action_name") or record.get("record_name"),
            event_label=aligned_action_display,
            action_text=attrs.get("action_name") or attrs.get("event_label"),
            participants=participants_for_name,
        )
        participant_actor = ""
        participant_target = ""
        for participant in participants_for_name:
            if not isinstance(participant, dict):
                continue
            role_key = _normalize_event_role_relation_type(participant.get("role"))
            participant_type = _sanitize_technical_name(
                participant.get("target_entity")
                or participant.get("target_class")
                or participant.get("entity_type")
                or participant.get("class")
                or participant.get("entity")
            ) or _to_text(
                participant.get("target_entity")
                or participant.get("target_class")
                or participant.get("entity_type")
                or participant.get("class")
                or participant.get("entity")
            )
            if not participant_type:
                continue
            if not participant_actor and role_key in {"has_actor", "has_buyer", "has_seller"}:
                participant_actor = participant_type
            elif not participant_target and role_key in {"has_target", "has_product", "has_participant"}:
                participant_target = participant_type
            if participant_actor and participant_target:
                break
        action_core_records.append(
            {
                "source_doc_id": _to_text(record.get("source_doc_id")),
                "source_doc_name": _to_text(record.get("source_doc_name")),
                "record_key": _to_text(record.get("record_key")),
                "action_class": aligned_action_tech or normalized_action_class or _to_text(record.get("record_name")),
                "action_name": aligned_action_display,
                "action_zh_name": aligned_action_display,
                "agent": participant_actor or _core_pick_required_text(
                    attrs,
                    "执行主体待补充",
                    "has_agent",
                    "hasAgent",
                    "performed_by",
                    "performedBy",
                    "agent",
                    "actor",
                ),
                "target": participant_target or _core_pick_required_text(
                    attrs,
                    "作用对象待补充",
                    "has_target",
                    "hasTarget",
                    "object_of_action",
                    "objectOfAction",
                    "target",
                ),
                "purpose": _core_pick_required_text(
                    attrs,
                    "动作意图待补充",
                    "has_purpose",
                    "hasPurpose",
                    "motivation",
                    "purpose",
                ),
                "manner": _core_pick_required_text(
                    attrs,
                    "执行方式待补充",
                    "has_manner",
                    "hasManner",
                    "manner",
                ),
                "instance": _core_pick_text(
                    attrs,
                    "instance",
                    "has_instance",
                    "hasInstance",
                    "has_instrument",
                    "hasInstrument",
                    "instrument",
                ),
                "instance_pairs": _normalize_instrument_pair_list(
                    attrs.get("instance_pairs")
                    if attrs.get("instance_pairs") is not None
                    else attrs.get("instrument_pairs")
                ),
                "implementation_code": _to_text(attrs.get("implementation_code")),
                "core_elements": attrs.get("core_elements") if isinstance(attrs.get("core_elements"), dict) else {},
                "source_excerpt": _build_content_excerpt(record.get("source_content"), limit=900),
            }
        )

    normal_entity_instances = _collect_structured_entity_instance_candidates_for_action(
        ws_id=ws_id,
        draft=draft,
    )
    event_instance_maps_by_key: dict[str, list[dict[str, str]]] = {}
    event_instance_candidates: list[dict[str, Any]] = []
    for event_item in event_core_records:
        if not isinstance(event_item, dict):
            continue
        record_key = _to_text(event_item.get("record_key"))
        if not record_key:
            continue
        raw_event_record = raw_event_record_by_key.get(record_key) if isinstance(raw_event_record_by_key.get(record_key), dict) else {}
        event_instance_candidates.append(
            {
                "record_key": record_key,
                "source_doc_id": _to_text(event_item.get("source_doc_id")),
                "event_class": _to_text(event_item.get("event_class")),
                "event_zh_name": _to_text(event_item.get("event_zh_name")),
                "has_participant": _to_text(event_item.get("has_participant")),
                "has_result": _to_text(event_item.get("has_result")),
                "has_precondition": _to_text(event_item.get("has_precondition")),
                "at_time": _to_text(event_item.get("at_time")),
                "at_place": _to_text(event_item.get("at_place")),
                "source_excerpt": _build_content_excerpt(raw_event_record.get("source_content"), limit=900),
            }
        )

    if event_instance_candidates and normal_entity_instances and _has_current_llm_config(user_id):
        event_candidates_by_doc: dict[str, list[dict[str, Any]]] = {}
        for candidate in event_instance_candidates:
            if not isinstance(candidate, dict):
                continue
            doc_key = _to_text(candidate.get("source_doc_id")) or "__unknown_doc__"
            event_candidates_by_doc.setdefault(doc_key, []).append(candidate)
        if event_candidates_by_doc:
            with concurrent.futures.ThreadPoolExecutor(max_workers=max(1, len(event_candidates_by_doc))) as executor:
                future_map = {
                    executor.submit(
                        _infer_event_instance_maps_with_llm,
                        user_id=user_id,
                        ws_id=ws_id,
                        normal_entity_instances=normal_entity_instances,
                        event_items=doc_items,
                    ): doc_key
                    for doc_key, doc_items in event_candidates_by_doc.items()
                    if doc_items
                }
                for future in concurrent.futures.as_completed(future_map):
                    doc_key = future_map.get(future, "")
                    try:
                        partial = future.result()
                    except Exception as exc:
                        logger.warning(
                            "collect_unstructured_storage_records: infer event instance maps failed ws=%s doc=%s error=%s",
                            ws_id,
                            doc_key,
                            exc,
                        )
                        continue
                    if not isinstance(partial, dict):
                        continue
                    for key, value in partial.items():
                        if _to_text(key):
                            event_instance_maps_by_key[_to_text(key)] = (
                                value if isinstance(value, list) else []
                            )

    event_entity_by_key: dict[str, dict[str, Any]] = {}
    event_entity_alias_to_key: dict[str, str] = {}
    event_entity_instance_keys_by_key: dict[str, set[str]] = {}
    for entity_item in normal_entity_instances:
        if not isinstance(entity_item, dict):
            continue
        entity_name = _sanitize_technical_name(entity_item.get("entity_name")) or _to_text(entity_item.get("entity_name"))
        entity_zh_name = _sanitize_zh_display_name(entity_item.get("entity_zh_name"))
        table_name = _sanitize_technical_name(entity_item.get("table_name")) or _to_text(entity_item.get("table_name"))
        entity_key = _normalize_lookup_key(entity_name or entity_zh_name or table_name)
        if not entity_key:
            continue
        event_entity_by_key[entity_key] = {
            "entity_name": entity_name,
            "entity_zh_name": entity_zh_name,
            "table_name": table_name,
            "source_fields": _normalize_str_list(entity_item.get("source_fields"))[:160],
            "connection_id": _safe_int(entity_item.get("connection_id"), 0),
        }
        instance_value_keys: set[str] = set()
        instance_rows = entity_item.get("instances") if isinstance(entity_item.get("instances"), list) else []
        for raw_instance in instance_rows:
            value_text = _normalize_instrument_pair_value(raw_instance)
            value_key = _normalize_lookup_key(value_text)
            if value_key:
                instance_value_keys.add(value_key)
        if instance_value_keys:
            event_entity_instance_keys_by_key[entity_key] = instance_value_keys
        for alias in (entity_name, entity_zh_name, table_name):
            alias_key = _normalize_lookup_key(alias)
            if alias_key and alias_key not in event_entity_alias_to_key:
                event_entity_alias_to_key[alias_key] = entity_key

    event_sql_connection_context_by_key: dict[int, dict[str, Any]] = {}
    event_sql_meta_by_key: dict[str, dict[str, Any]] = {}
    try:
        event_sql_connection_context_by_key, event_sql_meta_by_key = _build_entity_sql_validation_context(
            ws_id=ws_id,
            entity_by_key=event_entity_by_key,
        )
    except Exception as exc:
        logger.warning("collect_unstructured_storage_records: build event sql validation context failed ws=%s error=%s", ws_id, exc)
    event_sql_exists_cache: dict[tuple[str, str], bool] = {}
    event_sql_handles = _open_entity_sql_validation_connections(event_sql_connection_context_by_key)
    try:
        for event_item in event_core_records:
            if not isinstance(event_item, dict):
                continue
            record_key = _to_text(event_item.get("record_key"))
            existing_maps = _normalize_instance_map_list(event_item.get("instance"))
            inferred_maps = (
                event_instance_maps_by_key.get(record_key)
                if isinstance(event_instance_maps_by_key.get(record_key), list)
                else []
            )
            inferred_maps = _normalize_instance_map_list(inferred_maps)
            merged_maps: list[dict[str, str]] = []
            seen_event_map: set[str] = set()
            for map_list in (existing_maps, inferred_maps):
                for mapped in map_list:
                    if not isinstance(mapped, dict):
                        continue
                    normalized_items = _normalize_instance_map_list([mapped])
                    if not normalized_items:
                        continue
                    normalized_map = normalized_items[0]
                    marker = json.dumps(normalized_map, ensure_ascii=False, sort_keys=True)
                    if marker in seen_event_map:
                        continue
                    seen_event_map.add(marker)
                    merged_maps.append(normalized_map)

            raw_participant_values = event_item.get("has_participant")
            participant_items: list[Any] = []
            if isinstance(raw_participant_values, list):
                participant_items = raw_participant_values
            else:
                participant_text = _to_text(raw_participant_values)
                if participant_text:
                    if participant_text.startswith("[") and participant_text.endswith("]"):
                        try:
                            parsed_participants = json.loads(participant_text)
                        except Exception:
                            parsed_participants = []
                        if isinstance(parsed_participants, list):
                            participant_items = parsed_participants
                    else:
                        participant_items = [participant_text]
                else:
                    participant_items = [participant_text]

            participant_type_names: list[str] = []
            participant_type_seen: set[str] = set()
            participant_entity_keys: list[str] = []
            participant_entity_key_set: set[str] = set()
            for participant_item in participant_items:
                if isinstance(participant_item, dict):
                    participant_type = _sanitize_technical_name(
                        participant_item.get("target_entity")
                        or participant_item.get("target_class")
                        or participant_item.get("entity_type")
                        or participant_item.get("class")
                        or participant_item.get("entity")
                    )
                else:
                    participant_type = _sanitize_technical_name(participant_item) or _to_text(participant_item)
                if not participant_type:
                    continue
                participant_entity_key = event_entity_alias_to_key.get(_normalize_lookup_key(participant_type))
                if not participant_entity_key:
                    continue
                canonical_type = _to_text((event_entity_by_key.get(participant_entity_key) or {}).get("entity_name")) or participant_type
                type_key = _normalize_lookup_key(canonical_type)
                if not type_key or type_key in participant_type_seen:
                    continue
                participant_type_seen.add(type_key)
                participant_type_names.append(canonical_type)
                if participant_entity_key and participant_entity_key not in participant_entity_key_set:
                    participant_entity_key_set.add(participant_entity_key)
                    participant_entity_keys.append(participant_entity_key)

            if not participant_type_names and merged_maps:
                backfilled_type_seen: set[str] = set()
                for mapped in merged_maps:
                    if not isinstance(mapped, dict):
                        continue
                    for raw_key, raw_value in mapped.items():
                        entity_name = _sanitize_technical_name(raw_key) or _to_text(raw_key)
                        value_text = _normalize_instrument_pair_value(raw_value)
                        value_key = _normalize_lookup_key(value_text)
                        if (
                            not entity_name
                            or not value_text
                            or not value_key
                            or _is_low_signal_instrument_instance_value(value_text)
                        ):
                            continue
                        entity_key = event_entity_alias_to_key.get(_normalize_lookup_key(entity_name))
                        if not entity_key:
                            continue
                        table_meta = event_sql_meta_by_key.get(entity_key) if isinstance(event_sql_meta_by_key.get(entity_key), dict) else {}
                        if not _entity_value_exists_in_sql_fields(
                            ws_id=ws_id,
                            table_meta=table_meta,
                            candidate_value=value_text,
                            cache=event_sql_exists_cache,
                            connection_handles=event_sql_handles,
                        ):
                            continue
                        canonical_type = _to_text((event_entity_by_key.get(entity_key) or {}).get("entity_name")) or entity_name
                        type_key = _normalize_lookup_key(canonical_type)
                        if not type_key or type_key in backfilled_type_seen:
                            continue
                        backfilled_type_seen.add(type_key)
                        participant_type_names.append(canonical_type)
                        if entity_key not in participant_entity_key_set:
                            participant_entity_key_set.add(entity_key)
                            participant_entity_keys.append(entity_key)
                if participant_type_names:
                    event_item["has_participant"] = json.dumps(participant_type_names, ensure_ascii=False)

            aligned_maps: list[dict[str, str]] = []
            entity_values_by_key: dict[str, list[str]] = {}
            entity_value_seen_by_key: dict[str, set[str]] = {}
            for mapped in merged_maps:
                if not isinstance(mapped, dict):
                    continue
                for raw_key, raw_value in mapped.items():
                    resolved_key = _sanitize_technical_name(raw_key) or _to_text(raw_key)
                    if not resolved_key:
                        continue
                    entity_key = event_entity_alias_to_key.get(_normalize_lookup_key(resolved_key))
                    if not entity_key:
                        continue
                    if participant_entity_key_set and entity_key not in participant_entity_key_set:
                        continue
                    value_text = _normalize_instrument_pair_value(raw_value)
                    if not value_text or _is_low_signal_instrument_instance_value(value_text):
                        continue
                    value_key = _normalize_lookup_key(value_text)
                    if not value_key:
                        continue
                    table_meta = event_sql_meta_by_key.get(entity_key) if isinstance(event_sql_meta_by_key.get(entity_key), dict) else {}
                    if not _entity_value_exists_in_sql_fields(
                        ws_id=ws_id,
                        table_meta=table_meta,
                        candidate_value=value_text,
                        cache=event_sql_exists_cache,
                        connection_handles=event_sql_handles,
                    ):
                        continue
                    seen_for_entity = entity_value_seen_by_key.setdefault(entity_key, set())
                    if value_key in seen_for_entity:
                        continue
                    seen_for_entity.add(value_key)
                    entity_values_by_key.setdefault(entity_key, []).append(value_text)

            if participant_entity_keys and all(entity_values_by_key.get(key) for key in participant_entity_keys):
                participant_name_by_key = {
                    key: _to_text((event_entity_by_key.get(key) or {}).get("entity_name")) or key
                    for key in participant_entity_keys
                }
                max_group_count = max(len(entity_values_by_key.get(key) or []) for key in participant_entity_keys)
                grouped_maps: list[dict[str, str]] = []
                grouped_seen: set[str] = set()
                for idx in range(max_group_count):
                    grouped_map: dict[str, str] = {}
                    for entity_key in participant_entity_keys:
                        values_for_entity = entity_values_by_key.get(entity_key) or []
                        if not values_for_entity:
                            grouped_map = {}
                            break
                        picked_value = values_for_entity[idx] if idx < len(values_for_entity) else values_for_entity[0]
                        grouped_map[participant_name_by_key.get(entity_key, entity_key)] = picked_value
                    normalized_group = _normalize_instance_map_list([grouped_map])
                    if not normalized_group:
                        continue
                    normalized_map = normalized_group[0]
                    map_key_set = {_normalize_lookup_key(name) for name in normalized_map.keys() if _normalize_lookup_key(name)}
                    expected_key_set = {_normalize_lookup_key(participant_name_by_key.get(key, key)) for key in participant_entity_keys if _normalize_lookup_key(participant_name_by_key.get(key, key))}
                    if not map_key_set or map_key_set != expected_key_set:
                        continue
                    marker = json.dumps(normalized_map, ensure_ascii=False, sort_keys=True)
                    if marker in grouped_seen:
                        continue
                    grouped_seen.add(marker)
                    grouped_maps.append(normalized_map)
                aligned_maps = grouped_maps[:60]
                if participant_entity_keys:
                    canonical_participants = [
                        _to_text((event_entity_by_key.get(key) or {}).get("entity_name")) or key
                        for key in participant_entity_keys
                    ]
                    event_item["has_participant"] = json.dumps(canonical_participants, ensure_ascii=False)
            final_event_maps = aligned_maps if aligned_maps else merged_maps
            event_item["instance"] = json.dumps(final_event_maps, ensure_ascii=False) if final_event_maps else ""
    finally:
        _close_entity_sql_validation_connections(event_sql_handles)

    action_instance_pairs_by_key: dict[str, list[dict[str, str]]] = {}
    action_instrument_candidates: list[dict[str, Any]] = []
    for action_item in action_core_records:
        if not isinstance(action_item, dict):
            continue
        record_key = _to_text(action_item.get("record_key"))
        if not record_key:
            continue
        raw_action_record = raw_action_record_by_key.get(record_key) if isinstance(raw_action_record_by_key.get(record_key), dict) else {}
        action_instrument_candidates.append(
            {
                "record_key": record_key,
                "source_doc_id": _to_text(action_item.get("source_doc_id")),
                "action_name": _to_text(action_item.get("action_name")),
                "action_class": _to_text(action_item.get("action_class")),
                "action_zh_name": _to_text(action_item.get("action_zh_name")),
                "agent": _to_text(action_item.get("agent")),
                "target": _to_text(action_item.get("target")),
                "purpose": _to_text(action_item.get("purpose")),
                "manner": _to_text(action_item.get("manner")),
                "source_excerpt": _build_content_excerpt(raw_action_record.get("source_content"), limit=900),
            }
        )

    if action_instrument_candidates and normal_entity_instances and _has_current_llm_config(user_id):
        action_candidates_by_doc: dict[str, list[dict[str, Any]]] = {}
        for candidate in action_instrument_candidates:
            if not isinstance(candidate, dict):
                continue
            doc_key = _to_text(candidate.get("source_doc_id")) or "__unknown_doc__"
            action_candidates_by_doc.setdefault(doc_key, []).append(candidate)
        if action_candidates_by_doc:
            with concurrent.futures.ThreadPoolExecutor(max_workers=max(1, len(action_candidates_by_doc))) as executor:
                future_map = {
                    executor.submit(
                        _infer_action_instrument_pairs_with_llm,
                        user_id=user_id,
                        ws_id=ws_id,
                        normal_entity_instances=normal_entity_instances,
                        action_items=doc_items,
                    ): doc_key
                    for doc_key, doc_items in action_candidates_by_doc.items()
                    if doc_items
                }
                for future in concurrent.futures.as_completed(future_map):
                    doc_key = future_map.get(future, "")
                    try:
                        partial = future.result()
                    except Exception as exc:
                        logger.warning(
                            "collect_unstructured_storage_records: infer action instance pairs failed ws=%s doc=%s error=%s",
                            ws_id,
                            doc_key,
                            exc,
                        )
                        continue
                    if not isinstance(partial, dict):
                        continue
                    for key, value in partial.items():
                        if _to_text(key):
                            action_instance_pairs_by_key[_to_text(key)] = (
                                value if isinstance(value, list) else []
                            )

    action_sql_connection_context_by_key: dict[int, dict[str, Any]] = {}
    action_sql_meta_by_key: dict[str, dict[str, Any]] = {}
    try:
        action_sql_connection_context_by_key, action_sql_meta_by_key = _build_entity_sql_validation_context(
            ws_id=ws_id,
            entity_by_key=event_entity_by_key,
        )
    except Exception as exc:
        logger.warning("collect_unstructured_storage_records: build action sql validation context failed ws=%s error=%s", ws_id, exc)
    action_sql_exists_cache: dict[tuple[str, str], bool] = {}
    action_sql_handles = _open_entity_sql_validation_connections(action_sql_connection_context_by_key)

    def _resolve_action_instance_entity_key(raw_entity: Any) -> str:
        entity_text = _sanitize_technical_name(raw_entity) or _to_text(raw_entity)
        if not entity_text:
            return ""
        alias_key = _normalize_lookup_key(entity_text)
        mapped = _to_text(event_entity_alias_to_key.get(alias_key))
        if mapped:
            return mapped
        lower_text = entity_text.lower()
        if lower_text.endswith("_target") and len(entity_text) > 7:
            mapped = _to_text(event_entity_alias_to_key.get(_normalize_lookup_key(entity_text[:-7])))
            if mapped:
                return mapped
        if lower_text.endswith("_agent") and len(entity_text) > 6:
            mapped = _to_text(event_entity_alias_to_key.get(_normalize_lookup_key(entity_text[:-6])))
            if mapped:
                return mapped
        return ""

    def _validate_action_instance_value(entity_key: str, raw_value: Any) -> tuple[str, str]:
        if not entity_key:
            return "", ""
        value_text = _normalize_instrument_pair_value(raw_value)
        if not value_text or _is_low_signal_instrument_instance_value(value_text):
            return "", ""
        value_key = _normalize_lookup_key(value_text)
        if not value_key:
            return "", ""
        table_meta = action_sql_meta_by_key.get(entity_key) if isinstance(action_sql_meta_by_key.get(entity_key), dict) else {}
        exists_in_sql = _entity_value_exists_in_sql_fields(
            ws_id=ws_id,
            table_meta=table_meta,
            candidate_value=value_text,
            cache=action_sql_exists_cache,
            connection_handles=action_sql_handles,
        )
        if not exists_in_sql:
            cached_keys = event_entity_instance_keys_by_key.get(entity_key, set())
            if value_key not in cached_keys:
                return "", ""
        canonical_entity = _to_text((event_entity_by_key.get(entity_key) or {}).get("entity_name")) or entity_key
        if not canonical_entity:
            return "", ""
        return canonical_entity, value_text

    try:
        for action_item in action_core_records:
            if not isinstance(action_item, dict):
                continue
            record_key = _to_text(action_item.get("record_key"))
            existing_pairs = _normalize_instrument_pair_list(action_item.get("instance_pairs"))
            existing_instance_maps = _normalize_instance_map_list(action_item.get("instance"))
            inferred_pairs = (
                action_instance_pairs_by_key.get(record_key)
                if isinstance(action_instance_pairs_by_key.get(record_key), list)
                else []
            )
            merged_pairs_input = _normalize_instrument_pair_list(existing_pairs + inferred_pairs)
            pairs: list[dict[str, str]] = []
            seen_pair_keys: set[tuple[str, str, str, str]] = set()
            for pair in merged_pairs_input:
                if not isinstance(pair, dict):
                    continue
                agent_entity_key = _resolve_action_instance_entity_key(pair.get("agent_entity_type"))
                target_entity_key = _resolve_action_instance_entity_key(pair.get("target_entity_type"))
                if not agent_entity_key or not target_entity_key:
                    continue
                agent_entity, agent_value = _validate_action_instance_value(agent_entity_key, pair.get("agent"))
                target_entity, target_value = _validate_action_instance_value(target_entity_key, pair.get("target"))
                if not agent_entity or not target_entity or not agent_value or not target_value:
                    continue
                pair_key = (
                    agent_entity_key,
                    target_entity_key,
                    _normalize_lookup_key(agent_value),
                    _normalize_lookup_key(target_value),
                )
                if not pair_key[2] or not pair_key[3] or pair_key in seen_pair_keys:
                    continue
                seen_pair_keys.add(pair_key)
                pairs.append(
                    {
                        "agent_entity_type": agent_entity,
                        "target_entity_type": target_entity,
                        "agent": agent_value,
                        "target": target_value,
                    }
                )
                if len(pairs) >= 60:
                    break
            pairs = _normalize_instrument_pair_list(pairs)

            instance_maps: list[dict[str, str]] = []
            seen_action_map: set[str] = set()
            for map_list in (existing_instance_maps, _build_action_instance_maps_from_pairs(pairs)):
                for mapped in _normalize_instance_map_list(map_list):
                    if not isinstance(mapped, dict):
                        continue
                    normalized_map: dict[str, str] = {}
                    map_is_valid = True
                    for raw_key, raw_value in mapped.items():
                        entity_key = _resolve_action_instance_entity_key(raw_key)
                        entity_name, value_text = _validate_action_instance_value(entity_key, raw_value)
                        if not entity_name or not value_text:
                            map_is_valid = False
                            break
                        existing_value = normalized_map.get(entity_name)
                        if existing_value and _normalize_lookup_key(existing_value) != _normalize_lookup_key(value_text):
                            map_is_valid = False
                            break
                        normalized_map[entity_name] = value_text
                    if not map_is_valid or not normalized_map:
                        continue
                    marker = json.dumps(normalized_map, ensure_ascii=False, sort_keys=True)
                    if marker in seen_action_map:
                        continue
                    seen_action_map.add(marker)
                    instance_maps.append(normalized_map)
                    if len(instance_maps) >= 120:
                        break
                if len(instance_maps) >= 120:
                    break

            action_item["instance_pairs"] = pairs
            action_item["instance"] = json.dumps(instance_maps, ensure_ascii=False) if instance_maps else ""
            agent_type_counter: dict[str, int] = {}
            target_type_counter: dict[str, int] = {}
            for pair in pairs:
                if not isinstance(pair, dict):
                    continue
                agent_type = _sanitize_technical_name(pair.get("agent_entity_type")) or _to_text(pair.get("agent_entity_type"))
                target_type = _sanitize_technical_name(pair.get("target_entity_type")) or _to_text(pair.get("target_entity_type"))
                if agent_type:
                    agent_type_counter[agent_type] = agent_type_counter.get(agent_type, 0) + 1
                if target_type:
                    target_type_counter[target_type] = target_type_counter.get(target_type, 0) + 1

            def _pick_top_entity_type(counter: dict[str, int]) -> str:
                best_name = ""
                best_count = -1
                for name, count in counter.items():
                    if count > best_count:
                        best_name = name
                        best_count = count
                return best_name

            resolved_agent_type = _pick_top_entity_type(agent_type_counter)
            resolved_target_type = _pick_top_entity_type(target_type_counter)
            if resolved_agent_type:
                action_item["agent"] = resolved_agent_type
            if resolved_target_type:
                action_item["target"] = resolved_target_type
            core_elements = action_item.get("core_elements") if isinstance(action_item.get("core_elements"), dict) else {}
            if _to_text(action_item.get("agent")):
                core_elements["has_agent"] = _to_text(action_item.get("agent"))
                core_elements["hasAgent"] = _to_text(action_item.get("agent"))
            if _to_text(action_item.get("target")):
                core_elements["has_target"] = _to_text(action_item.get("target"))
                core_elements["hasTarget"] = _to_text(action_item.get("target"))
            if instance_maps:
                core_elements["has_instance"] = instance_maps
                core_elements["hasInstance"] = instance_maps
                core_elements.pop("has_instrument", None)
                core_elements.pop("hasInstrument", None)
            else:
                core_elements.pop("has_instance", None)
                core_elements.pop("hasInstance", None)
                core_elements.pop("has_instrument", None)
                core_elements.pop("hasInstrument", None)
            action_item["core_elements"] = core_elements
    finally:
        _close_entity_sql_validation_connections(action_sql_handles)

    filtered_event_core_records: list[dict[str, Any]] = []
    dropped_event_count = 0
    dropped_event_missing_required_count = 0
    dropped_event_missing_required_examples: list[str] = []

    def _is_valid_required_core_text(value: Any) -> bool:
        text_value = _to_text(value).strip()
        if not text_value:
            return False
        lower_text = text_value.casefold()
        if lower_text in {"none", "null", "n/a", "na", "unknown", "-", "--"}:
            return False
        compact_text = re.sub(r"\s+", "", lower_text)
        if compact_text in {
            "[]",
            "{}",
            "()",
            "\"\"",
            "''",
            "[\"\"]",
            "['']",
            "[null]",
            "[none]",
            "[unknown]",
        }:
            return False
        if text_value.startswith("[") and text_value.endswith("]"):
            try:
                parsed_list = json.loads(text_value)
            except Exception:
                parsed_list = None
            if isinstance(parsed_list, list):
                if not parsed_list:
                    return False
                return any(_is_valid_required_core_text(item) for item in parsed_list)
        if text_value.startswith("{") and text_value.endswith("}"):
            try:
                parsed_dict = json.loads(text_value)
            except Exception:
                parsed_dict = None
            if isinstance(parsed_dict, dict):
                if not parsed_dict:
                    return False
                return any(_is_valid_required_core_text(item) for item in parsed_dict.values())
        if re.fullmatch(r"[\[\]\{\}\(\)\"'`，,；;|/\\:_\-]+", text_value):
            return False
        if re.search(
            r"(待补充|待确认|未提及|未知|空白|无|未提供|暂缺|缺失|未提取|无法提取|not\s+available|not\s+provided)",
            text_value,
            flags=re.IGNORECASE,
        ):
            return False
        return True

    def _parse_required_participant_types(raw_value: Any) -> list[str]:
        parsed_items: list[Any] = []
        if isinstance(raw_value, list):
            parsed_items = raw_value
        else:
            text_value = _to_text(raw_value).strip()
            if text_value.startswith("[") and text_value.endswith("]"):
                try:
                    parsed = json.loads(text_value)
                except Exception:
                    parsed = []
                if isinstance(parsed, list):
                    parsed_items = parsed
            elif text_value:
                parsed_items = [text_value]
        result: list[str] = []
        seen: set[str] = set()
        for item in parsed_items:
            candidate = ""
            if isinstance(item, dict):
                candidate = _sanitize_technical_name(
                    item.get("target_entity")
                    or item.get("target_class")
                    or item.get("entity_type")
                    or item.get("class")
                    or item.get("entity")
                    or item.get("name")
                ) or _to_text(
                    item.get("target_entity")
                    or item.get("target_class")
                    or item.get("entity_type")
                    or item.get("class")
                    or item.get("entity")
                    or item.get("name")
                )
            else:
                candidate = _sanitize_technical_name(item) or _to_text(item)
            if not candidate:
                continue
            marker = _normalize_lookup_key(candidate)
            if not marker or marker in seen:
                continue
            seen.add(marker)
            result.append(candidate)
        return result

    for event_item in event_core_records:
        if not isinstance(event_item, dict):
            continue
        participant_types = _parse_required_participant_types(event_item.get("has_participant"))
        instance_maps = _normalize_instance_map_list(event_item.get("instance"))
        has_required_fields = (
            _is_valid_required_core_text(event_item.get("at_time"))
            and bool(participant_types)
            and _is_valid_required_core_text(event_item.get("has_result"))
            and _is_valid_required_core_text(event_item.get("has_precondition"))
        )
        if not instance_maps:
            dropped_event_count += 1
            continue
        if not has_required_fields:
            dropped_event_missing_required_count += 1
            if len(dropped_event_missing_required_examples) < 5:
                dropped_event_missing_required_examples.append(_to_text(event_item.get("record_key")))
            continue
        event_item["has_participant"] = json.dumps(participant_types, ensure_ascii=False)
        event_item["instance"] = json.dumps(instance_maps, ensure_ascii=False)
        filtered_event_core_records.append(event_item)
    event_core_records = filtered_event_core_records
    if dropped_event_count > 0:
        logger.warning(
            "collect_unstructured_storage_records: drop invalid events ws=%s dropped=%s kept=%s",
            ws_id,
            dropped_event_count,
            len(event_core_records),
        )
    if dropped_event_missing_required_count > 0:
        logger.warning(
            "collect_unstructured_storage_records: drop events with missing required fields ws=%s count=%s samples=%s",
            ws_id,
            dropped_event_missing_required_count,
            dropped_event_missing_required_examples,
        )

    filtered_action_core_records: list[dict[str, Any]] = []
    dropped_action_count = 0
    dropped_action_missing_required_count = 0
    dropped_action_missing_required_examples: list[str] = []
    for action_item in action_core_records:
        if not isinstance(action_item, dict):
            continue
        if "source_excerpt" in action_item:
            action_item.pop("source_excerpt", None)
        instance_pairs = (
            action_item.get("instance_pairs")
            if isinstance(action_item.get("instance_pairs"), list)
            else []
        )
        instance_pairs = _normalize_instrument_pair_list(instance_pairs)
        instance_maps = _normalize_instance_map_list(action_item.get("instance"))
        if not instance_maps and instance_pairs:
            instance_maps = _normalize_instance_map_list(
                _build_action_instance_maps_from_pairs(instance_pairs)
            )
        if not instance_pairs and not instance_maps:
            dropped_action_count += 1
            continue
        if not (
            _is_valid_required_core_text(action_item.get("agent"))
            and _is_valid_required_core_text(action_item.get("target"))
            and _is_valid_required_core_text(action_item.get("purpose"))
            and _is_valid_required_core_text(action_item.get("manner"))
        ):
            dropped_action_missing_required_count += 1
            if len(dropped_action_missing_required_examples) < 5:
                dropped_action_missing_required_examples.append(_to_text(action_item.get("record_key")))
            continue
        if instance_maps:
            action_item["instance"] = json.dumps(instance_maps, ensure_ascii=False)
        elif not _to_text(action_item.get("instance")):
            action_item["instance"] = json.dumps([], ensure_ascii=False)
        action_item["instance_pairs"] = instance_pairs
        action_item.pop("instrument_pairs", None)
        filtered_action_core_records.append(action_item)

    if dropped_action_count > 0:
        logger.warning(
            "collect_unstructured_storage_records: actions without instance ws=%s count=%s kept=%s",
            ws_id,
            dropped_action_count,
            len(filtered_action_core_records),
        )
    if dropped_action_missing_required_count > 0:
        logger.warning(
            "collect_unstructured_storage_records: drop actions with missing required fields ws=%s count=%s samples=%s",
            ws_id,
            dropped_action_missing_required_count,
            dropped_action_missing_required_examples,
        )

    def _canonical_entity_type_name(raw_value: Any) -> str:
        candidate = _sanitize_technical_name(raw_value) or _to_text(raw_value)
        if not candidate:
            return ""
        alias_key = event_entity_alias_to_key.get(_normalize_lookup_key(candidate))
        if not alias_key:
            return candidate
        canonical = _to_text((event_entity_by_key.get(alias_key) or {}).get("entity_name"))
        return canonical or candidate

    def _merge_text_fields(existing_raw: Any, incoming_raw: Any) -> str:
        merged_values: list[str] = []
        seen: set[str] = set()
        for raw in (existing_raw, incoming_raw):
            raw_text = _to_text(raw).strip()
            if not raw_text:
                continue
            candidates = [raw_text]
            if "；" in raw_text or ";" in raw_text:
                candidates = re.split(r"[；;]+", raw_text)
            for item in candidates:
                value = _to_text(item).strip()
                if not value:
                    continue
                marker = _normalize_lookup_key(value)
                if not marker or marker in seen:
                    continue
                seen.add(marker)
                merged_values.append(value)
                if len(merged_values) >= 8:
                    break
            if len(merged_values) >= 8:
                break
        return "；".join(merged_values)

    def _parse_participant_type_list(raw_value: Any) -> list[str]:
        parsed_items: list[Any] = []
        if isinstance(raw_value, list):
            parsed_items = raw_value
        else:
            text_value = _to_text(raw_value).strip()
            if text_value.startswith("[") and text_value.endswith("]"):
                try:
                    parsed = json.loads(text_value)
                except Exception:
                    parsed = []
                if isinstance(parsed, list):
                    parsed_items = parsed
            elif text_value:
                parsed_items = [text_value]
        result: list[str] = []
        seen: set[str] = set()
        for item in parsed_items:
            if isinstance(item, dict):
                candidate = _canonical_entity_type_name(
                    item.get("target_entity")
                    or item.get("target_class")
                    or item.get("entity_type")
                    or item.get("class")
                    or item.get("entity")
                    or item.get("name")
                )
            else:
                candidate = _canonical_entity_type_name(item)
            if not candidate:
                continue
            marker = _normalize_lookup_key(candidate)
            if not marker or marker in seen:
                continue
            seen.add(marker)
            result.append(candidate)
        return result

    def _dedup_instance_maps(raw_values: list[Any]) -> list[dict[str, str]]:
        merged: list[dict[str, str]] = []
        seen: set[str] = set()
        for raw in raw_values:
            for mapped in _normalize_instance_map_list(raw):
                if not isinstance(mapped, dict):
                    continue
                normalized_map: dict[str, str] = {}
                for key_raw, value_raw in mapped.items():
                    key_name = _canonical_entity_type_name(key_raw)
                    value_text = _normalize_instrument_pair_value(value_raw)
                    if not key_name or not value_text:
                        continue
                    if _is_low_signal_instrument_instance_value(value_text):
                        continue
                    normalized_map[key_name] = value_text
                if not normalized_map:
                    continue
                marker = json.dumps(normalized_map, ensure_ascii=False, sort_keys=True)
                if marker in seen:
                    continue
                seen.add(marker)
                merged.append(normalized_map)
        return merged[:120]

    aggregated_event_by_key: dict[str, dict[str, Any]] = {}
    event_group_order: list[str] = []
    merged_event_duplicate_count = 0
    for event_item in event_core_records:
        if not isinstance(event_item, dict):
            continue
        event_group_name = _to_text(event_item.get("event_class")) or _to_text(event_item.get("event_zh_name"))
        event_group_key = _normalize_lookup_key(event_group_name) or _to_text(event_item.get("record_key"))
        if not event_group_key:
            continue
        current_maps = _dedup_instance_maps([event_item.get("instance")])
        if not current_maps:
            continue
        if event_group_key not in aggregated_event_by_key:
            seed_item = dict(event_item)
            seed_item["_instance_maps"] = current_maps
            seed_item["_participant_types"] = _parse_participant_type_list(event_item.get("has_participant"))
            aggregated_event_by_key[event_group_key] = seed_item
            event_group_order.append(event_group_key)
            continue
        merged_event_duplicate_count += 1
        base = aggregated_event_by_key[event_group_key]
        base["_instance_maps"] = _dedup_instance_maps(
            list(base.get("_instance_maps") if isinstance(base.get("_instance_maps"), list) else [])
            + current_maps
        )
        base["_participant_types"] = _parse_participant_type_list(
            list(base.get("_participant_types") if isinstance(base.get("_participant_types"), list) else [])
            + _parse_participant_type_list(event_item.get("has_participant"))
        )
        for text_field in ("at_time", "at_place", "has_result", "has_precondition"):
            base[text_field] = _merge_text_fields(base.get(text_field), event_item.get(text_field))
        for doc_field in ("source_doc_id", "source_doc_name"):
            if not _to_text(base.get(doc_field)):
                base[doc_field] = _to_text(event_item.get(doc_field))

    merged_event_records: list[dict[str, Any]] = []
    for group_key in event_group_order:
        event_item = aggregated_event_by_key.get(group_key) if isinstance(aggregated_event_by_key.get(group_key), dict) else {}
        if not event_item:
            continue
        instance_maps = _dedup_instance_maps([event_item.get("_instance_maps")])
        if not instance_maps:
            continue
        signature_count: dict[tuple[str, ...], int] = {}
        signature_ordered_keys: dict[tuple[str, ...], list[str]] = {}
        for mapped in instance_maps:
            if not isinstance(mapped, dict):
                continue
            key_order = []
            for key_raw in mapped.keys():
                key_name = _canonical_entity_type_name(key_raw)
                if key_name:
                    key_order.append(key_name)
            signature = tuple(_normalize_lookup_key(name) for name in key_order if _normalize_lookup_key(name))
            if not signature:
                continue
            signature_count[signature] = signature_count.get(signature, 0) + 1
            signature_ordered_keys.setdefault(signature, key_order)

        dominant_signature: tuple[str, ...] = ()
        dominant_count = -1
        for signature, count in signature_count.items():
            if count > dominant_count:
                dominant_signature = signature
                dominant_count = count

        aligned_maps: list[dict[str, str]] = []
        for mapped in instance_maps:
            normalized_map = _dedup_instance_maps([mapped])
            if not normalized_map:
                continue
            picked_map = normalized_map[0]
            map_signature = tuple(
                _normalize_lookup_key(_canonical_entity_type_name(name))
                for name in picked_map.keys()
                if _normalize_lookup_key(_canonical_entity_type_name(name))
            )
            if dominant_signature and map_signature != dominant_signature:
                continue
            aligned_maps.append(picked_map)

        if not aligned_maps:
            continue
        participant_types = signature_ordered_keys.get(dominant_signature, [])
        if not participant_types:
            participant_types = _parse_participant_type_list(event_item.get("_participant_types"))
        participant_types = _parse_participant_type_list(participant_types)
        if not participant_types:
            participant_types = list(aligned_maps[0].keys())

        event_item["instance"] = json.dumps(aligned_maps, ensure_ascii=False)
        event_item["has_participant"] = json.dumps(participant_types, ensure_ascii=False)
        if not _to_text(event_item.get("record_key")):
            event_seed = "|".join(
                [
                    _to_text(ws_id),
                    _to_text(event_item.get("event_class")),
                    _to_text(event_item.get("event_zh_name")),
                    json.dumps(participant_types, ensure_ascii=False),
                ]
            )
            event_item["record_key"] = f"event::{_hash_token(event_seed)}"
        event_item.pop("_instance_maps", None)
        event_item.pop("_participant_types", None)
        merged_event_records.append(event_item)

    if merged_event_duplicate_count > 0:
        logger.warning(
            "collect_unstructured_storage_records: merge duplicated events ws=%s merged=%s kept=%s",
            ws_id,
            merged_event_duplicate_count,
            len(merged_event_records),
        )
    event_core_records = merged_event_records

    aggregated_action_by_key: dict[str, dict[str, Any]] = {}
    action_group_order: list[str] = []
    merged_action_duplicate_count = 0
    dropped_action_invalid_role_count = 0
    for action_item in filtered_action_core_records:
        if not isinstance(action_item, dict):
            continue
        action_group_name = _to_text(action_item.get("action_name")) or _to_text(action_item.get("action_zh_name")) or _to_text(action_item.get("action_class"))
        action_group_key = _normalize_lookup_key(action_group_name) or _to_text(action_item.get("record_key"))
        if not action_group_key:
            continue
        current_pairs = _normalize_instrument_pair_list(action_item.get("instance_pairs"))
        current_maps = _dedup_instance_maps(
            [
                action_item.get("instance"),
                _build_action_instance_maps_from_pairs(current_pairs),
            ]
        )
        if not current_maps:
            continue
        if action_group_key not in aggregated_action_by_key:
            seed_item = dict(action_item)
            seed_item["_instance_pairs"] = current_pairs
            seed_item["_instance_maps"] = current_maps
            aggregated_action_by_key[action_group_key] = seed_item
            action_group_order.append(action_group_key)
            continue
        merged_action_duplicate_count += 1
        base = aggregated_action_by_key[action_group_key]
        base["_instance_pairs"] = _normalize_instrument_pair_list(
            list(base.get("_instance_pairs") if isinstance(base.get("_instance_pairs"), list) else [])
            + current_pairs
        )
        base["_instance_maps"] = _dedup_instance_maps(
            list(base.get("_instance_maps") if isinstance(base.get("_instance_maps"), list) else [])
            + current_maps
        )
        for text_field in ("purpose", "manner", "implementation_code"):
            base[text_field] = _merge_text_fields(base.get(text_field), action_item.get(text_field))
        for doc_field in ("source_doc_id", "source_doc_name"):
            if not _to_text(base.get(doc_field)):
                base[doc_field] = _to_text(action_item.get(doc_field))
        if not _to_text(base.get("action_class")):
            base["action_class"] = _to_text(action_item.get("action_class"))

    merged_action_records: list[dict[str, Any]] = []
    for group_key in action_group_order:
        action_item = aggregated_action_by_key.get(group_key) if isinstance(aggregated_action_by_key.get(group_key), dict) else {}
        if not action_item:
            continue
        normalized_pairs = _normalize_instrument_pair_list(action_item.get("_instance_pairs"))
        canonical_pairs: list[dict[str, str]] = []
        pair_seen: set[tuple[str, str, str, str]] = set()
        for pair in normalized_pairs:
            if not isinstance(pair, dict):
                continue
            agent_entity = _canonical_entity_type_name(pair.get("agent_entity_type"))
            target_entity = _canonical_entity_type_name(pair.get("target_entity_type"))
            agent_value = _normalize_instrument_pair_value(pair.get("agent"))
            target_value = _normalize_instrument_pair_value(pair.get("target"))
            if not agent_entity or not target_entity or not agent_value or not target_value:
                continue
            marker = (
                _normalize_lookup_key(agent_entity),
                _normalize_lookup_key(target_entity),
                _normalize_lookup_key(agent_value),
                _normalize_lookup_key(target_value),
            )
            if not marker[0] or not marker[1] or not marker[2] or not marker[3]:
                continue
            if marker in pair_seen:
                continue
            pair_seen.add(marker)
            canonical_pairs.append(
                {
                    "agent_entity_type": agent_entity,
                    "target_entity_type": target_entity,
                    "agent": agent_value,
                    "target": target_value,
                }
            )
        canonical_pairs = _normalize_instrument_pair_list(canonical_pairs)
        instance_maps = _dedup_instance_maps(
            [
                action_item.get("_instance_maps"),
                _build_action_instance_maps_from_pairs(canonical_pairs),
            ]
        )
        if not instance_maps:
            continue

        agent_type_counter: dict[str, int] = {}
        target_type_counter: dict[str, int] = {}
        for pair in canonical_pairs:
            if not isinstance(pair, dict):
                continue
            agent_entity = _canonical_entity_type_name(pair.get("agent_entity_type"))
            target_entity = _canonical_entity_type_name(pair.get("target_entity_type"))
            if agent_entity:
                agent_type_counter[agent_entity] = agent_type_counter.get(agent_entity, 0) + 1
            if target_entity:
                target_type_counter[target_entity] = target_type_counter.get(target_entity, 0) + 1

        resolved_agent = ""
        resolved_target = ""
        for entity_name, count in agent_type_counter.items():
            if not resolved_agent or count > agent_type_counter.get(resolved_agent, 0):
                resolved_agent = entity_name
        for entity_name, count in target_type_counter.items():
            if not resolved_target or count > target_type_counter.get(resolved_target, 0):
                resolved_target = entity_name
        if not resolved_agent:
            fallback_agent_key = _to_text(
                event_entity_alias_to_key.get(_normalize_lookup_key(action_item.get("agent")))
            )
            if fallback_agent_key:
                resolved_agent = _to_text((event_entity_by_key.get(fallback_agent_key) or {}).get("entity_name"))
        if not resolved_target:
            fallback_target_key = _to_text(
                event_entity_alias_to_key.get(_normalize_lookup_key(action_item.get("target")))
            )
            if fallback_target_key:
                resolved_target = _to_text((event_entity_by_key.get(fallback_target_key) or {}).get("entity_name"))

        if not resolved_agent or not resolved_target:
            dropped_action_invalid_role_count += 1
            continue

        action_item["agent"] = resolved_agent or _to_text(action_item.get("agent"))
        action_item["target"] = resolved_target or _to_text(action_item.get("target"))
        action_item["instance_pairs"] = canonical_pairs
        action_item["instance"] = json.dumps(instance_maps, ensure_ascii=False)
        core_elements = action_item.get("core_elements") if isinstance(action_item.get("core_elements"), dict) else {}
        if _to_text(action_item.get("agent")):
            core_elements["has_agent"] = _to_text(action_item.get("agent"))
            core_elements["hasAgent"] = _to_text(action_item.get("agent"))
        if _to_text(action_item.get("target")):
            core_elements["has_target"] = _to_text(action_item.get("target"))
            core_elements["hasTarget"] = _to_text(action_item.get("target"))
        core_elements["has_instance"] = instance_maps
        core_elements["hasInstance"] = instance_maps
        core_elements.pop("has_instrument", None)
        core_elements.pop("hasInstrument", None)
        action_item["core_elements"] = core_elements
        action_item.pop("instrument_pairs", None)
        action_item.pop("_instance_pairs", None)
        action_item.pop("_instance_maps", None)
        if "source_excerpt" in action_item:
            action_item.pop("source_excerpt", None)
        if not _to_text(action_item.get("record_key")):
            action_seed = "|".join(
                [
                    _to_text(ws_id),
                    _to_text(action_item.get("action_class")),
                    _to_text(action_item.get("action_name")),
                    _to_text(action_item.get("action_zh_name")),
                ]
            )
            action_item["record_key"] = f"action::{_hash_token(action_seed)}"
        merged_action_records.append(action_item)

    if merged_action_duplicate_count > 0:
        logger.warning(
            "collect_unstructured_storage_records: merge duplicated actions ws=%s merged=%s kept=%s",
            ws_id,
            merged_action_duplicate_count,
            len(merged_action_records),
        )
    if dropped_action_invalid_role_count > 0:
        logger.warning(
            "collect_unstructured_storage_records: drop actions with non-entity agent/target ws=%s count=%s",
            ws_id,
            dropped_action_invalid_role_count,
        )
    filtered_action_core_records = merged_action_records

    filtered_logic_records: list[dict[str, Any]] = []
    dropped_logic_missing_required_count = 0
    dropped_logic_missing_required_examples: list[str] = []
    for logic_item in logic_records:
        if not isinstance(logic_item, dict):
            continue
        title_text = _to_text(logic_item.get("title"))
        content_text = _to_text(logic_item.get("content"))
        involved_entities = logic_item.get("involved_entities") if isinstance(logic_item.get("involved_entities"), list) else []
        normalized_involved_entities = _normalize_str_list(involved_entities)
        if not (
            _is_valid_required_core_text(title_text)
            and _is_valid_required_core_text(content_text)
            and bool(normalized_involved_entities)
        ):
            dropped_logic_missing_required_count += 1
            if len(dropped_logic_missing_required_examples) < 5:
                dropped_logic_missing_required_examples.append(_to_text(logic_item.get("record_key")))
            continue
        logic_item["title"] = title_text
        logic_item["content"] = content_text
        logic_item["involved_entities"] = normalized_involved_entities
        filtered_logic_records.append(logic_item)
    if dropped_logic_missing_required_count > 0:
        logger.warning(
            "collect_unstructured_storage_records: drop logic with missing required fields ws=%s count=%s samples=%s",
            ws_id,
            dropped_logic_missing_required_count,
            dropped_logic_missing_required_examples,
        )

    return {
        "entities": entity_records,
        "events": event_core_records,
        "actions": filtered_action_core_records,
        "logic": filtered_logic_records,
    }


def _get_workspace_connection(ws_id: int, connection_id: int) -> dict[str, Any]:
    row = fetch_one(
        """
        SELECT id, db_type, host, port, username, password, database_name
        FROM db_connections
        WHERE id = ? AND workspace_id = ?
        LIMIT 1
        """,
        (connection_id, ws_id),
    )
    if not row:
        raise HTTPException(status_code=404, detail="数据库连接不存在")
    return row


def _resolve_unstructured_target_conn_row() -> dict[str, Any]:
    return {
        "db_type": "postgresql",
        "host": _to_text(ONTOLOGY_DB_HOST) or "localhost",
        "port": int(ONTOLOGY_DB_PORT or 5432),
        "username": _to_text(ONTOLOGY_DB_USER),
        "password": _to_text(ONTOLOGY_DB_PASSWORD),
        "database_name": _to_text(UNSTRUCTURED_DATA_TARGET_DB_NAME) or "unstructured_data",
    }


def _load_history_sql_config(ws_id: int) -> dict[str, Any] | None:
    row = fetch_one(
        """
        SELECT workspace_id, connection_id, table_name, sql_column, updated_at
        FROM history_sql_config_ws
        WHERE workspace_id = ?
        LIMIT 1
        """,
        (ws_id,),
    )
    return row


def _clear_history_sql_config(ws_id: int) -> None:
    execute("DELETE FROM history_sql_config_ws WHERE workspace_id = ?", (ws_id,))


def _get_external_table_columns(conn_row: dict[str, Any], table_name: str) -> list[dict[str, str]]:
    db_type = _normalize_db_type(conn_row.get("db_type"))
    quoted_table = _quote_sql_identifier(table_name, db_type)
    url = _build_external_db_url(conn_row)
    engine = create_engine(url, pool_pre_ping=True)
    columns: list[dict[str, str]] = []
    try:
        with engine.connect() as conn:
            if db_type == "mysql":
                rows = conn.execute(
                    text(
                        """
                        SELECT column_name, data_type
                        FROM information_schema.columns
                        WHERE table_schema = DATABASE()
                          AND table_name = :table_name
                        ORDER BY ordinal_position
                        """
                    ),
                    {"table_name": table_name},
                ).fetchall()
                columns = [{"name": _to_text(item[0]), "data_type": _to_text(item[1])} for item in rows]
            elif db_type == "postgresql":
                rows = conn.execute(
                    text(
                        """
                        SELECT column_name, data_type
                        FROM information_schema.columns
                        WHERE table_schema = 'public'
                          AND table_name = :table_name
                        ORDER BY ordinal_position
                        """
                    ),
                    {"table_name": table_name},
                ).fetchall()
                columns = [{"name": _to_text(item[0]), "data_type": _to_text(item[1])} for item in rows]
            elif db_type == "sqlite":
                rows = conn.execute(text(f"PRAGMA table_info({quoted_table})")).fetchall()
                # cid, name, type, notnull, dflt_value, pk
                columns = [
                    {"name": _to_text(item[1]), "data_type": _to_text(item[2]).lower()}
                    for item in rows
                    if len(item) > 2 and _to_text(item[1])
                ]
    except SQLAlchemyError as exc:
        raise HTTPException(status_code=400, detail=f"读取历史SQL表字段失败: {exc}") from exc
    finally:
        engine.dispose()
    return columns


def _detect_history_sql_column(columns: list[dict[str, str]]) -> str:
    normalized = [(_to_text(item.get("name")), _to_text(item.get("data_type")).lower()) for item in columns]
    lower_name_map = {name.lower(): name for name, _ in normalized if name}
    for candidate in HISTORY_SQL_CANDIDATE_COLUMNS:
        if candidate in lower_name_map:
            return lower_name_map[candidate]
    for name, data_type in normalized:
        if not name:
            continue
        if any(token in data_type for token in ("char", "text", "clob", "json", "string")):
            return name
    return normalized[0][0] if normalized else ""


def _sql_text_expr(db_type: str, quoted_column: str) -> str:
    if db_type == "mysql":
        return f"LOWER(CAST({quoted_column} AS CHAR))"
    return f"LOWER(CAST({quoted_column} AS TEXT))"


def _build_history_sql_where_clause(selected_tables: list[str], sql_expr: str) -> tuple[str, dict[str, str]]:
    normalized_tables = []
    seen = set()
    for table in selected_tables:
        name = _to_text(table)
        if not name:
            continue
        key = name.lower()
        if key in seen:
            continue
        seen.add(key)
        normalized_tables.append(name)
    if not normalized_tables:
        return "", {}
    parts: list[str] = []
    params: dict[str, str] = {}
    for idx, table_name in enumerate(normalized_tables):
        key = f"p{idx}"
        parts.append(f"{sql_expr} LIKE :{key}")
        params[key] = f"%{table_name.lower()}%"
    return " OR ".join(parts), params


def _match_tables_in_sql(sql_text: str, selected_tables: list[str]) -> list[str]:
    normalized_sql = re.sub(r"[`\"']", "", _to_text(sql_text)).lower()
    matches: list[str] = []
    for table_name in selected_tables:
        name = _to_text(table_name)
        if not name:
            continue
        pattern = re.compile(rf"\b{re.escape(name.lower())}\b")
        if pattern.search(normalized_sql):
            matches.append(name)
    return matches


def _compact_history_sql_for_llm(
    history_sql_queries: list[dict[str, Any]],
    selected_tables: list[str],
    *,
    limit: int = 80,
    max_sql_length: int = 420,
) -> list[dict[str, Any]]:
    table_lookup = {
        _normalize_lookup_key(table): _to_text(table)
        for table in selected_tables
        if _to_text(table)
    }
    if not table_lookup:
        return []

    compact_queries: list[dict[str, Any]] = []
    seen_sql = set()
    safe_limit = max(1, min(int(limit or 80), 200))
    safe_max_length = max(60, min(int(max_sql_length or 420), 2000))

    for idx, row in enumerate(history_sql_queries):
        if not isinstance(row, dict):
            continue
        sql_text = re.sub(r"\s+", " ", _to_text(row.get("sql"))).strip()
        if not sql_text:
            continue
        sql_key = sql_text.lower()
        if sql_key in seen_sql:
            continue

        matched_tables = _normalize_str_list(row.get("matched_tables"))
        if not matched_tables:
            matched_tables = _match_tables_in_sql(sql_text, selected_tables)
        matched_tables = [
            table_lookup[_normalize_lookup_key(name)]
            for name in matched_tables
            if _normalize_lookup_key(name) in table_lookup
        ]
        matched_tables = list(dict.fromkeys(matched_tables))
        if not matched_tables:
            continue

        if len(sql_text) > safe_max_length:
            sql_text = sql_text[:safe_max_length].rstrip() + " ..."

        compact_queries.append(
            {
                "id": _to_text(row.get("id")) or f"hsql_{idx + 1}",
                "sql": sql_text,
                "matched_tables": matched_tables,
            }
        )
        seen_sql.add(sql_key)
        if len(compact_queries) >= safe_limit:
            break

    return compact_queries


def _collect_history_sql_context(ws_id: int, selected_tables: list[str], *, limit: int = 120) -> dict[str, Any]:
    config_row = _load_history_sql_config(ws_id)
    if not config_row:
        return {
            "configured": False,
            "connection_id": 0,
            "table_name": "",
            "sql_column": "",
            "total_query_count": 0,
            "matched_query_count": 0,
            "queries": [],
            "updated_at": "",
        }

    try:
        connection_id = int(config_row.get("connection_id") or 0)
    except Exception:
        connection_id = 0
    table_name = _to_text(config_row.get("table_name"))
    sql_column = _to_text(config_row.get("sql_column"))
    updated_at = _to_text(config_row.get("updated_at"))
    if connection_id <= 0 or not table_name:
        return {
            "configured": False,
            "connection_id": connection_id,
            "table_name": table_name,
            "sql_column": sql_column,
            "total_query_count": 0,
            "matched_query_count": 0,
            "queries": [],
            "updated_at": updated_at,
        }

    try:
        conn_row = _get_workspace_connection(ws_id, connection_id)
    except HTTPException as exc:
        detail = _to_text(exc.detail) or "配置的数据库连接不存在"
        if int(getattr(exc, "status_code", 0) or 0) == 404:
            _clear_history_sql_config(ws_id)
            return {
                "configured": False,
                "connection_id": 0,
                "table_name": "",
                "sql_column": "",
                "total_query_count": 0,
                "matched_query_count": 0,
                "queries": [],
                "updated_at": "",
                "error": detail,
            }
        return {
            "configured": True,
            "connection_id": connection_id,
            "table_name": table_name,
            "sql_column": sql_column,
            "total_query_count": 0,
            "matched_query_count": 0,
            "queries": [],
            "updated_at": updated_at,
            "error": detail,
        }
    existing_tables = _external_list_tables(conn_row)
    existing_table_keys = {_normalize_lookup_key(name) for name in existing_tables}
    if _normalize_lookup_key(table_name) not in existing_table_keys:
        return {
            "configured": True,
            "connection_id": connection_id,
            "table_name": table_name,
            "sql_column": sql_column,
            "total_query_count": 0,
            "matched_query_count": 0,
            "queries": [],
            "updated_at": updated_at,
            "error": "配置的历史SQL表不存在",
        }

    db_type = _normalize_db_type(conn_row.get("db_type"))
    quoted_table = _quote_sql_identifier(table_name, db_type)
    columns = _get_external_table_columns(conn_row, table_name)
    available_column_names = {_to_text(item.get("name")).lower() for item in columns}
    if not sql_column or sql_column.lower() not in available_column_names:
        sql_column = _detect_history_sql_column(columns)
        if sql_column:
            now = _now()
            execute(
                """
                INSERT INTO history_sql_config_ws (workspace_id, connection_id, table_name, sql_column, updated_at)
                VALUES (?, ?, ?, ?, ?)
                ON CONFLICT (workspace_id)
                DO UPDATE SET connection_id = EXCLUDED.connection_id,
                              table_name = EXCLUDED.table_name,
                              sql_column = EXCLUDED.sql_column,
                              updated_at = EXCLUDED.updated_at
                """,
                (ws_id, connection_id, table_name, sql_column, now),
            )
            updated_at = now
    if not sql_column:
        return {
            "configured": True,
            "connection_id": connection_id,
            "table_name": table_name,
            "sql_column": "",
            "total_query_count": 0,
            "matched_query_count": 0,
            "queries": [],
            "updated_at": updated_at,
            "error": "未检测到可用SQL语句字段",
        }

    quoted_column = _quote_sql_identifier(sql_column, db_type)
    sql_expr = _sql_text_expr(db_type, quoted_column)
    where_clause, where_params = _build_history_sql_where_clause(selected_tables, sql_expr)
    order_cols = {_to_text(item.get("name")).lower(): _to_text(item.get("name")) for item in columns}
    order_col = ""
    for candidate in ("updated_at", "created_at", "timestamp", "ts", "id"):
        if candidate in order_cols:
            order_col = _quote_sql_identifier(order_cols[candidate], db_type)
            break
    order_sql = f" ORDER BY {order_col} DESC" if order_col else ""

    safe_limit = max(1, min(int(limit or 120), 300))
    total_query_count = 0
    matched_query_count = 0
    queries: list[dict[str, Any]] = []

    url = _build_external_db_url(conn_row)
    engine = create_engine(url, pool_pre_ping=True)
    try:
        with engine.connect() as conn:
            total_row = conn.execute(text(f"SELECT COUNT(*) AS cnt FROM {quoted_table}")).fetchone()
            total_query_count = _safe_int(total_row[0] if total_row else 0, 0)

            if where_clause:
                count_sql = text(f"SELECT COUNT(*) AS cnt FROM {quoted_table} WHERE {where_clause}")
                count_row = conn.execute(count_sql, where_params).fetchone()
                matched_query_count = _safe_int(count_row[0] if count_row else 0, 0)
                query_sql = text(
                    f"""
                    SELECT {quoted_column} AS sql_text
                    FROM {quoted_table}
                    WHERE {where_clause}
                    {order_sql}
                    LIMIT :limit_count
                    """
                )
                params = dict(where_params)
                params["limit_count"] = safe_limit
                rows = conn.execute(query_sql, params).fetchall()
            else:
                matched_query_count = 0
                query_sql = text(
                    f"""
                    SELECT {quoted_column} AS sql_text
                    FROM {quoted_table}
                    {order_sql}
                    LIMIT :limit_count
                    """
                )
                rows = conn.execute(query_sql, {"limit_count": safe_limit}).fetchall()

            seen_sql = set()
            for idx, row in enumerate(rows):
                sql_text = _to_text(row[0] if len(row) > 0 else "")
                if not sql_text:
                    continue
                key = sql_text.strip().lower()
                if key in seen_sql:
                    continue
                matched_tables = _match_tables_in_sql(sql_text, selected_tables)
                if selected_tables and not matched_tables:
                    continue
                seen_sql.add(key)
                queries.append(
                    {
                        "id": f"hsql_{idx + 1}",
                        "sql": sql_text,
                        "matched_tables": matched_tables,
                    }
                )
    except SQLAlchemyError as exc:
        raise HTTPException(status_code=400, detail=f"读取历史SQL语句失败: {exc}") from exc
    finally:
        engine.dispose()

    return {
        "configured": True,
        "connection_id": connection_id,
        "table_name": table_name,
        "sql_column": sql_column,
        "total_query_count": total_query_count,
        "matched_query_count": matched_query_count,
        "queries": queries,
        "updated_at": updated_at,
    }


def _prepare_ontology_execution_draft(
    ws_id: int,
    selected_tables: list[str],
    selected_file_ids: list[int],
    *,
    user_id: int | None = None,
    connection_id: int | None = None,
    table_connection_ids: dict[str, Any] | None = None,
    cancel_event: threading.Event | None = None,
) -> dict[str, Any]:
    files = _get_files_for_workspace(ws_id)
    selected_file_id_set = {int(fid) for fid in selected_file_ids}
    selected_files = [item for item in files if int(item.get("id") or 0) in selected_file_id_set]
    normalized_table_connection_ids = _normalize_table_connection_ids(table_connection_ids)

    history_sql_context = _collect_history_sql_context(ws_id, selected_tables, limit=180)
    history_sql_queries_raw = (
        history_sql_context.get("queries")
        if isinstance(history_sql_context.get("queries"), list)
        else []
    )
    history_sql_queries = _compact_history_sql_for_llm(
        history_sql_queries_raw,
        selected_tables,
        limit=40,
        max_sql_length=320,
    )

    table_sources = []
    table_connection_id_by_key: dict[str, int] = {}
    for table_name in selected_tables:
        table_text = _to_text(table_name)
        if not table_text:
            continue
        resolved_connection_id = _resolve_connection_id_for_table(
            table_text,
            default_connection_id=connection_id,
            normalized_table_connection_ids=normalized_table_connection_ids,
        )
        fields = _extract_fields_for_table(ws_id, table_text, connection_id=resolved_connection_id)
        table_sources.append(
            {
                "table_name": table_text,
                "related_fields": fields,
                "connection_id": resolved_connection_id,
            }
        )
        table_key = _normalize_lookup_key(table_text)
        if table_key and _safe_int(resolved_connection_id, 0) > 0:
            table_connection_id_by_key[table_key] = _safe_int(resolved_connection_id, 0)
    relation_connection_id = _resolve_relation_connection_id(
        selected_tables,
        default_connection_id=connection_id,
        normalized_table_connection_ids=normalized_table_connection_ids,
    )
    table_relation_inference = _infer_table_relations(ws_id, table_sources, connection_id=relation_connection_id)

    # 非结构化数据仅补充 Action/Event；普通实体只来自结构化数据。
    fallback_labels = _normalize_nodes(selected_tables)

    fallback_relations: list[dict[str, str]] = []
    for relation in table_relation_inference:
        source_table = _to_text(relation.get("source_table"))
        target_table = _to_text(relation.get("target_table"))
        evidence_field = _to_text(relation.get("evidence_field"))
        target_field = _to_text(relation.get("target_field")) or "id"
        if source_table and target_table and source_table != target_table:
            fallback_relations.append(
                {
                    "source": source_table,
                    "target": target_table,
                    "source_type": "structured",
                    "source_name": source_table,
                    "source_path": evidence_field,
                    "target_field": target_field,
                    "is_foreign_key": bool(_as_bool(relation.get("is_foreign_key"))),
                    "evidence": f"{source_table}.{evidence_field}->{target_table}",
                }
            )

    questions = _get_questions(ws_id)

    llm_entities_raw: list[dict[str, Any]] = []
    llm_relations_raw: list[dict[str, Any]] = []
    extraction_error = ""
    extraction_mode = "execution_modeling_llm"
    extraction_metadata: dict[str, Any] = {}
    relation_llm_started = time.perf_counter()
    try:
        llm_entities_raw, llm_relations_raw, extraction_metadata = _call_execution_modeling_multistage_llm(
            user_id=user_id,
            ws_id=ws_id,
            competency_questions=questions,
            selected_tables=selected_tables,
            selected_files=selected_files,
            history_sql_queries=history_sql_queries,
            table_sources=table_sources,
            cancel_event=cancel_event,
        )
        logger.warning(
            "prepare_ontology_execution_draft: relation llm done ws=%s entities=%s relations=%s elapsed=%ss",
            ws_id,
            len(llm_entities_raw),
            len(llm_relations_raw),
            round(time.perf_counter() - relation_llm_started, 3),
        )
    except Exception as primary_exc:
        extraction_error = str(primary_exc)
        logger.error(
            "prepare_ontology_execution_draft: relation llm failed ws=%s elapsed=%ss error=%s",
            ws_id,
            round(time.perf_counter() - relation_llm_started, 3),
            extraction_error,
        )
        if _is_model_api_config_error_text(extraction_error):
            raise HTTPException(
                status_code=400,
                detail=f"{MODEL_API_CONFIG_ERROR_PREFIX} 关系挖掘失败: {extraction_error}",
            ) from primary_exc
        raise HTTPException(status_code=400, detail=f"关系挖掘失败: {extraction_error}") from primary_exc

    normalized_entities, normalized_relations = _normalize_llm_entities_relations(
        raw_entities=llm_entities_raw,
        raw_relations=llm_relations_raw,
        selected_tables=selected_tables,
        selected_files=selected_files,
        fallback_labels=fallback_labels,
        fallback_relations=fallback_relations,
    )

    id_to_entity = {str(item.get("entity_id")): item for item in normalized_entities}

    table_field_map: dict[str, list[str]] = {}
    for source in table_sources:
        table_name = _to_text(source.get("table_name"))
        if not table_name:
            continue
        fields: list[str] = []
        for field in (source.get("related_fields") if isinstance(source.get("related_fields"), list) else []):
            if isinstance(field, dict):
                field_name = _to_text(field.get("field_name"))
            else:
                field_name = _to_text(field)
            if field_name:
                fields.append(field_name)
        table_field_map[table_name] = list(dict.fromkeys(fields))

    table_name_by_key = {
        _normalize_lookup_key(_to_text(name)): _to_text(name)
        for name in selected_tables
        if _to_text(name)
    }
    doc_name_to_id = {
        _normalize_lookup_key(_to_text(item.get("name"))): str(item.get("id"))
        for item in selected_files
        if isinstance(item, dict) and _to_text(item.get("name"))
    }
    entity_type_sources_raw: list[dict[str, Any]] = []

    def _append_entity_type_source(
        *,
        technical_name_raw: Any,
        source_kind: str,
        source_ref_raw: Any = "",
        field_names_raw: list[Any] | None = None,
        hints_raw: list[Any] | None = None,
        semantic_type_raw: Any = "",
        constraints_raw: Any = None,
        connection_id_raw: Any = None,
    ) -> None:
        technical_name_text = _sanitize_technical_name(technical_name_raw) or _to_text(technical_name_raw)
        source_ref_text = _sanitize_technical_name(source_ref_raw) or _to_text(source_ref_raw)
        if not technical_name_text or source_kind not in {"table", "document"}:
            return
        if source_kind == "table" and not source_ref_text:
            return
        field_names = _normalize_str_list(field_names_raw or [])[:120]
        hints = _normalize_str_list(hints_raw or [])[:16]
        constraints_list = constraints_raw if isinstance(constraints_raw, list) else []
        constraints = [item for item in constraints_list if isinstance(item, dict)][:12]
        semantic_type = _normalize_class_kind(semantic_type_raw)
        entity_type_sources_raw.append(
            {
                "technical_name": technical_name_text,
                "source_kind": source_kind,
                "source_ref": source_ref_text,
                "field_names": field_names,
                "hints": hints,
                "semantic_type": semantic_type,
                "constraints": constraints,
                "connection_id": _safe_int(connection_id_raw, 0),
            }
        )

    for entity in normalized_entities:
        if not isinstance(entity, dict):
            continue
        canonical_name_raw = _to_text(entity.get("canonical_name"))
        canonical_name = _sanitize_technical_name(canonical_name_raw) or canonical_name_raw
        if not canonical_name:
            continue

        provenance = entity.get("provenance") if isinstance(entity.get("provenance"), dict) else {}
        attributes = entity.get("attributes") if isinstance(entity.get("attributes"), dict) else {}
        external_ids = entity.get("external_ids") if isinstance(entity.get("external_ids"), dict) else {}
        source_type = _normalize_source_type(provenance.get("source_type"))
        source_name = _to_text(provenance.get("source_name"))
        aliases = _normalize_str_list(entity.get("aliases"))[:12]
        class_kind = _to_text(attributes.get("class_kind"))
        constraints = attributes.get("constraints") if isinstance(attributes.get("constraints"), list) else []
        if source_type == "structured":
            source_ref = (
                _to_text(external_ids.get("source_table"))
                or _to_text(attributes.get("source_ref"))
                or _to_text(attributes.get("source_name"))
                or source_name
            )
            source_ref = _sanitize_technical_name(source_ref) or source_ref
            if not source_ref:
                for table_candidate in _normalize_str_list(attributes.get("source_tables")) + [source_name]:
                    table_key = _normalize_lookup_key(table_candidate)
                    mapped = _to_text(table_name_by_key.get(table_key))
                    if mapped:
                        source_ref = mapped
                        break
            field_names = _normalize_str_list(attributes.get("source_fields"))[:120]
            if source_ref and source_ref in table_field_map:
                field_names = list(dict.fromkeys(field_names + table_field_map.get(source_ref, [])))
            hints = aliases + _normalize_str_list(attributes.get("source_tables")) + [source_name, source_ref]
            _append_entity_type_source(
                technical_name_raw=canonical_name,
                source_kind="table",
                source_ref_raw=source_ref,
                field_names_raw=field_names,
                hints_raw=hints,
                semantic_type_raw=class_kind,
                constraints_raw=constraints,
                connection_id_raw=table_connection_id_by_key.get(_normalize_lookup_key(source_ref)),
            )
            continue

        source_ref = (
            _to_text(external_ids.get("source_doc_id"))
            or _to_text(provenance.get("record_id"))
            or _to_text(attributes.get("source_ref"))
        )
        if not source_ref:
            source_ref = doc_name_to_id.get(_normalize_lookup_key(source_name), "")
        hints = aliases + [source_name]
        _append_entity_type_source(
            technical_name_raw=canonical_name,
            source_kind="document",
            source_ref_raw=source_ref,
            field_names_raw=[],
            hints_raw=hints,
            semantic_type_raw=class_kind,
            constraints_raw=constraints,
        )

    covered_table_source_keys = {
        _normalize_lookup_key(item.get("source_ref"))
        for item in entity_type_sources_raw
        if _to_text(item.get("source_kind")) == "table" and _normalize_lookup_key(item.get("source_ref"))
    }
    for source in table_sources:
        table_name = _to_text(source.get("table_name"))
        table_key = _normalize_lookup_key(table_name)
        if not table_name or not table_key or table_key in covered_table_source_keys:
            continue
        _append_entity_type_source(
            technical_name_raw=table_name,
            source_kind="table",
            source_ref_raw=table_name,
            field_names_raw=table_field_map.get(table_name, []),
            hints_raw=[table_name],
        )
        covered_table_source_keys.add(table_key)

    entity_type_sources: list[dict[str, Any]] = []
    entity_source_index_by_key: dict[str, int] = {}
    for item in entity_type_sources_raw:
        technical_name = _to_text(item.get("technical_name"))
        source_kind = _to_text(item.get("source_kind"))
        if not technical_name or source_kind not in {"table", "document"}:
            continue
        source_ref = _to_text(item.get("source_ref"))
        if source_kind == "table":
            dedupe_key = "::".join(
                [
                    "table",
                    _normalize_lookup_key(source_ref) or _normalize_lookup_key(technical_name) or technical_name.lower(),
                    _normalize_lookup_key(technical_name) or technical_name.lower(),
                ]
            )
        else:
            dedupe_key = "::".join(
                [
                    "document",
                    _normalize_lookup_key(source_ref) or "",
                    _normalize_lookup_key(technical_name) or technical_name.lower(),
                ]
            )
        normalized_item = {
            "technical_name": technical_name,
            "source_kind": source_kind,
            "source_ref": source_ref,
            "field_names": _normalize_str_list(item.get("field_names"))[:80],
            "hints": _normalize_str_list(item.get("hints"))[:12],
            "semantic_type": _normalize_class_kind(item.get("semantic_type")),
            "constraints": item.get("constraints") if isinstance(item.get("constraints"), list) else [],
        }
        if dedupe_key not in entity_source_index_by_key:
            entity_source_index_by_key[dedupe_key] = len(entity_type_sources)
            entity_type_sources.append(normalized_item)
            continue
        existing_idx = entity_source_index_by_key[dedupe_key]
        existing_item = entity_type_sources[existing_idx]
        existing_item["field_names"] = list(
            dict.fromkeys(
                _normalize_str_list(existing_item.get("field_names")) + _normalize_str_list(normalized_item.get("field_names"))
            )
        )[:80]
        existing_item["hints"] = list(
            dict.fromkeys(
                _normalize_str_list(existing_item.get("hints")) + _normalize_str_list(normalized_item.get("hints"))
            )
        )[:12]
        merged_constraints = []
        for constraint_item in (existing_item.get("constraints") if isinstance(existing_item.get("constraints"), list) else []) + (
            normalized_item.get("constraints") if isinstance(normalized_item.get("constraints"), list) else []
        ):
            if isinstance(constraint_item, dict):
                merged_constraints.append(constraint_item)
        existing_item["constraints"] = merged_constraints[:12]
        if (
            _to_text(existing_item.get("source_kind")) != "table"
            and source_kind == "table"
            and _to_text(normalized_item.get("source_ref"))
        ):
            existing_item["source_kind"] = "table"
            existing_item["source_ref"] = _to_text(normalized_item.get("source_ref"))
        if not _to_text(existing_item.get("source_ref")) and _to_text(normalized_item.get("source_ref")):
            existing_item["source_ref"] = _to_text(normalized_item.get("source_ref"))
        if not _to_text(existing_item.get("semantic_type")) and _to_text(normalized_item.get("semantic_type")):
            existing_item["semantic_type"] = _to_text(normalized_item.get("semantic_type"))

    if not entity_type_sources:
        raise HTTPException(status_code=400, detail="未提取到可建模的实体类型")

    entity_zh_name_candidates: list[dict[str, Any]] = []
    for item in entity_type_sources:
        technical_name = _to_text(item.get("technical_name"))
        source_kind = _to_text(item.get("source_kind"))
        source_ref = _to_text(item.get("source_ref"))
        if source_kind == "table":
            is_direct_table_entity = (
                _normalize_lookup_key(technical_name)
                == _normalize_lookup_key(source_ref)
            )
            candidate_key = (
                f"table::{source_ref.lower()}"
                if is_direct_table_entity and source_ref
                else f"entity::{_normalize_lookup_key(technical_name) or technical_name.lower()}"
            )
            source_table = source_ref
        else:
            candidate_key = f"entity::{_normalize_lookup_key(technical_name) or technical_name.lower()}"
            source_table = ""
        entity_zh_name_candidates.append(
            {
                "key": candidate_key,
                "technical_name": technical_name,
                "source_table": source_table,
                "field_names": _normalize_str_list(item.get("field_names"))[:60],
                "hints": _normalize_str_list(item.get("hints"))[:8],
            }
        )

    entity_zh_name_map: dict[str, str] = {}
    entity_zh_name_error = ""
    zh_llm_started = time.perf_counter()
    try:
        entity_zh_name_map = _infer_entity_zh_names_with_llm(
            user_id=user_id,
            ws_id=ws_id,
            competency_questions=questions,
            selected_files=selected_files,
            candidates=entity_zh_name_candidates,
        )
        logger.warning(
            "prepare_ontology_execution_draft: zh-name llm done ws=%s items=%s elapsed=%ss",
            ws_id,
            len(entity_zh_name_map),
            round(time.perf_counter() - zh_llm_started, 3),
        )
    except Exception as exc:
        entity_zh_name_error = str(exc)
        logger.error(
            "prepare_ontology_execution_draft: zh-name llm failed ws=%s elapsed=%ss error=%s",
            ws_id,
            round(time.perf_counter() - zh_llm_started, 3),
            entity_zh_name_error,
        )
        raise HTTPException(status_code=400, detail=f"LLM判定中文名失败: {entity_zh_name_error}") from exc

    def _lookup_inferred_entity_zh(technical_name: Any, source_kind: str = "", source_table: Any = "") -> str:
        table_text = _to_text(source_table)
        name_text = _to_text(technical_name)
        if name_text:
            entity_key = f"entity::{_normalize_lookup_key(name_text) or name_text.lower()}"
            mapped = _sanitize_zh_display_name(entity_zh_name_map.get(entity_key))
            if mapped:
                return mapped
        if source_kind == "table" and table_text:
            table_key = f"table::{table_text.lower()}"
            mapped = _sanitize_zh_display_name(entity_zh_name_map.get(table_key))
            if mapped:
                return mapped
        if table_text:
            table_key = f"table::{table_text.lower()}"
            mapped = _sanitize_zh_display_name(entity_zh_name_map.get(table_key))
            if mapped:
                return mapped
        name_text = _to_text(technical_name)
        if source_kind == "document":
            direct_zh = _sanitize_zh_display_name(name_text)
            if direct_zh and _contains_chinese(direct_zh) and not _is_generic_entity_zh_name(direct_zh):
                return direct_zh
        return ""

    missing_table_zh = [
        _to_text(item.get("technical_name"))
        for item in entity_type_sources
        if _to_text(item.get("source_kind")) == "table"
        and _normalize_lookup_key(_to_text(item.get("technical_name"))) == _normalize_lookup_key(_to_text(item.get("source_ref")))
        and not _lookup_inferred_entity_zh(_to_text(item.get("technical_name")), "table", _to_text(item.get("source_ref")))
    ]
    if missing_table_zh:
        logger.warning(
            "prepare_ontology_execution_draft: table zh-name fallback ws=%s missing=%s",
            ws_id,
            "、".join(missing_table_zh),
        )

    missing_doc_zh = [
        _to_text(item.get("technical_name"))
        for item in entity_type_sources
        if _to_text(item.get("source_kind")) == "document"
        and not _lookup_inferred_entity_zh(_to_text(item.get("technical_name")), "document", "")
    ]
    if missing_doc_zh:
        logger.warning(
            "prepare_ontology_execution_draft: document zh-name fallback ws=%s missing=%s",
            ws_id,
            "、".join(missing_doc_zh),
        )

    entity_types: list[dict[str, Any]] = []
    for item in entity_type_sources:
        technical_name_raw = _to_text(item.get("technical_name"))
        technical_name = _sanitize_technical_name(technical_name_raw) or technical_name_raw
        source_kind = _to_text(item.get("source_kind"))
        source_ref = _to_text(item.get("source_ref"))
        source_fields = _normalize_str_list(item.get("field_names"))[:80]
        semantic_type = _normalize_class_kind(item.get("semantic_type"))
        constraints = item.get("constraints") if isinstance(item.get("constraints"), list) else []
        constraints = [constraint for constraint in constraints if isinstance(constraint, dict)][:12]
        zh_name = _lookup_inferred_entity_zh(
            technical_name,
            source_kind,
            source_ref if source_kind == "table" else "",
        )
        zh_name = _sanitize_zh_display_name(zh_name)
        if not zh_name and source_kind == "document":
            zh_name = _sanitize_zh_display_name(technical_name)
        if not zh_name and source_kind == "table":
            zh_name = _lookup_inferred_entity_zh(source_ref, "table", source_ref)
        if not zh_name:
            zh_name = _sanitize_zh_display_name(technical_name) or technical_name
        zh_name = _ensure_action_event_zh_suffix(zh_name, semantic_type) or zh_name
        entity_types.append(
            {
                "entity_type": technical_name,
                "entity_type_zh": zh_name,
                "table_name": source_ref if source_kind == "table" else "",
                "source_kind": source_kind,
                "source_ref": source_ref,
                "source_fields": source_fields,
                "semantic_type": semantic_type,
                "constraints": constraints,
                "connection_id": _safe_int(item.get("connection_id"), 0),
                "count": 1,
                "confidence": 1.0 if source_kind == "table" else 0.95,
                "source_names": [name for name in dict.fromkeys([technical_name, source_ref]) if _to_text(name)],
                "hints": _normalize_str_list(item.get("hints"))[:12],
            }
        )

    entity_name_set = {
        _to_text(item.get("entity_type"))
        for item in entity_types
        if _to_text(item.get("entity_type"))
    }
    entity_table_by_name_key: dict[str, str] = {}
    entity_label_by_name_key: dict[str, str] = {}
    entity_label_by_table_key: dict[str, str] = {}

    def _register_entity_table(name: Any, table_name: Any) -> None:
        key = _normalize_lookup_key(name)
        table_text = _to_text(table_name)
        if key and table_text:
            entity_table_by_name_key.setdefault(key, table_text)
        if table_text:
            for alias_key in _table_alias_keys(table_text):
                if alias_key:
                    entity_table_by_name_key.setdefault(alias_key, table_text)

    for entity_type_item in entity_types:
        entity_name = _to_text(entity_type_item.get("entity_type"))
        entity_zh_name = _to_text(entity_type_item.get("entity_type_zh"))
        source_table = _to_text(entity_type_item.get("table_name") or entity_type_item.get("source_ref"))
        _register_entity_table(entity_name, source_table)
        _register_entity_table(entity_zh_name, source_table)
        _register_entity_table(source_table, source_table)
        entity_name_key = _normalize_lookup_key(entity_name)
        if entity_name_key:
            entity_label_by_name_key.setdefault(
                entity_name_key,
                _sanitize_zh_display_name(entity_zh_name) or entity_name,
            )
        table_key = _normalize_lookup_key(source_table)
        if table_key:
            entity_label_by_table_key.setdefault(
                table_key,
                _sanitize_zh_display_name(entity_zh_name) or entity_name or source_table,
            )

    def _label_for_table(table_name: Any) -> str:
        table_text = _to_text(table_name)
        table_key = _normalize_lookup_key(table_text)
        if table_key and table_key in entity_label_by_table_key:
            return _to_text(entity_label_by_table_key.get(table_key))
        return table_text

    inferred_relation_lookup: dict[tuple[str, str], list[dict[str, Any]]] = {}
    for inferred_item in table_relation_inference:
        source_table = _to_text(inferred_item.get("source_table"))
        target_table = _to_text(inferred_item.get("target_table"))
        if not source_table or not target_table or source_table == target_table:
            continue
        pair_key = (source_table.casefold(), target_table.casefold())
        inferred_relation_lookup.setdefault(pair_key, [])
        inferred_relation_lookup[pair_key].append(inferred_item)

    def _pick_inferred_relation(
        source_table: str,
        target_table: str,
    ) -> tuple[dict[str, Any] | None, bool]:
        direct_key = (source_table.casefold(), target_table.casefold())
        reverse_key = (target_table.casefold(), source_table.casefold())
        direct_items = inferred_relation_lookup.get(direct_key) or []
        if direct_items:
            return direct_items[0], False
        reverse_items = inferred_relation_lookup.get(reverse_key) or []
        if reverse_items:
            return reverse_items[0], True
        return None, False

    relation_items: list[dict[str, Any]] = []
    relation_index_by_pair: dict[tuple[str, ...], int] = {}

    def _entity_class_kind_from_normalized_entity(entity_obj: dict[str, Any] | None) -> str:
        if not isinstance(entity_obj, dict):
            return ""
        attrs = entity_obj.get("attributes") if isinstance(entity_obj.get("attributes"), dict) else {}
        kind = _to_text(attrs.get("class_kind")).strip().lower()
        if kind in {"entity", "event", "action", "rule", "metric", "other"}:
            return kind
        return ""

    for rel in normalized_relations:
        head_id = _to_text(rel.get("head"))
        tail_id = _to_text(rel.get("tail"))
        head_entity = id_to_entity.get(head_id) or {}
        tail_entity = id_to_entity.get(tail_id) or {}
        head_name = _to_text(head_entity.get("canonical_name")) or head_id
        tail_name = _to_text(tail_entity.get("canonical_name")) or tail_id
        if not head_name or not tail_name:
            continue
        if head_name not in entity_name_set or tail_name not in entity_name_set:
            continue
        head_kind = _entity_class_kind_from_normalized_entity(head_entity)
        tail_kind = _entity_class_kind_from_normalized_entity(tail_entity)
        head_is_event_action = head_kind in {"event", "action"}
        tail_is_event_action = tail_kind in {"event", "action"}
        # Force direction: Action/Event -> normal entity.
        if tail_is_event_action and not head_is_event_action:
            head_name, tail_name = tail_name, head_name
        rel_type = _to_text(rel.get("type")) or "related_to"
        confidence = _clamp_confidence(rel.get("confidence"), 0.6)
        rel_attributes = rel.get("attributes") if isinstance(rel.get("attributes"), dict) else {}
        rel_action = _sanitize_zh_display_name(
            _to_text(rel.get("action"))
            or _to_text(rel_attributes.get("action"))
        )
        relation_semantics = _infer_relation_semantics(
            rel_type,
            action=rel_action,
            event_nature=_to_text(rel_attributes.get("event_nature")) or _to_text(rel.get("event_nature")),
            provided=(
                _to_text(rel.get("relation_semantics"))
                or _to_text(rel_attributes.get("relation_semantics"))
            ),
        )
        if relation_semantics == "action":
            relation_semantics = "static"
        is_action = False
        rel_action = ""
        head_table = _to_text(entity_table_by_name_key.get(_normalize_lookup_key(head_name)))
        tail_table = _to_text(entity_table_by_name_key.get(_normalize_lookup_key(tail_name)))
        relation_source_type = _normalize_source_type(_to_text((rel.get("provenance") or {}).get("source_type")))
        inferred_match, inferred_reversed = (None, False)
        if relation_source_type == "structured":
            if not head_table or not tail_table:
                continue
            inferred_match, inferred_reversed = _pick_inferred_relation(head_table, tail_table)
            if not isinstance(inferred_match, dict):
                continue
        join_source_column = _to_text(rel.get("join_source_column")) or _to_text(rel_attributes.get("join_source_column"))
        join_target_column = _to_text(rel.get("join_target_column")) or _to_text(rel_attributes.get("join_target_column"))
        is_foreign_key = bool(_as_bool(rel.get("is_foreign_key"))) or bool(_as_bool(rel_attributes.get("is_foreign_key")))
        if isinstance(inferred_match, dict):
            inferred_source_column = _to_text(inferred_match.get("evidence_field"))
            inferred_target_column = _to_text(inferred_match.get("target_field")) or "id"
            if inferred_reversed:
                join_source_column = join_source_column or inferred_target_column
                join_target_column = join_target_column or inferred_source_column
            else:
                join_source_column = join_source_column or inferred_source_column
                join_target_column = join_target_column or inferred_target_column
            is_foreign_key = bool(_as_bool(inferred_match.get("is_foreign_key"))) or is_foreign_key
        if relation_source_type == "structured" and not join_source_column:
            continue

        rel_zh_name_raw = _sanitize_zh_display_name(
            _to_text(rel.get("zh_name"))
            or _to_text(rel_attributes.get("zh_name"))
            or _to_text(rel_type)
        )
        if relation_source_type == "structured" and join_source_column:
            rel_zh_name = rel_zh_name_raw
            if _is_generic_relation_zh_name(rel_zh_name):
                rel_zh_name = _structured_relation_name_by_field(head_name, tail_name, join_source_column)
            if _is_generic_relation_type_name(rel_type):
                rel_type = _structured_relation_type_by_field(head_name, tail_name, join_source_column)
        else:
            rel_zh_name = rel_zh_name_raw or "关联"

        if _is_degraded_relation(
            relation_type=rel_type,
            relation_zh_name=rel_zh_name,
            action=rel_action,
            relation_semantics=relation_semantics,
        ) and not is_foreign_key:
            continue
        relation_payload = {
            "relation_id": _to_text(rel.get("relation_id")),
            "type": rel_type,
            "zh_name": rel_zh_name,
            "relation_family": _normalize_relation_semantic_family(
                _to_text(rel.get("relation_family"))
                or _to_text(rel_attributes.get("relation_family"))
                or "custom:ObjectProperty"
            ),
            "head": head_name,
            "tail": tail_name,
            "directed": bool(rel.get("directed", True)),
            "confidence": confidence,
            "action": rel_action,
            "relation_semantics": relation_semantics,
            "is_action": is_action,
            "evidence": _to_text(rel.get("evidence")),
            "join_source_column": join_source_column,
            "join_target_column": join_target_column,
            "is_foreign_key": is_foreign_key,
            "provenance": rel.get("provenance") if isinstance(rel.get("provenance"), dict) else {},
        }
        pair_key = (
            rel_type.casefold(),
            head_name.casefold(),
            tail_name.casefold(),
            "directed" if bool(rel.get("directed", True)) else "undirected",
            relation_semantics.casefold(),
            rel_action.casefold(),
            join_source_column.casefold(),
            join_target_column.casefold(),
        )
        existing_idx = relation_index_by_pair.get(pair_key)
        if existing_idx is None:
            relation_index_by_pair[pair_key] = len(relation_items)
            relation_items.append(relation_payload)
            continue

        existing_confidence = _clamp_confidence(relation_items[existing_idx].get("confidence"), 0.0)
        if confidence > existing_confidence:
            relation_items[existing_idx] = relation_payload

    relation_items, bidirectional_removed = _collapse_bidirectional_relations(
        relation_items,
        source_field="head",
        target_field="tail",
    )
    if bidirectional_removed > 0:
        logger.warning(
            "prepare_ontology_execution_draft: bidirectional collapsed ws=%s removed=%s remain=%s",
            ws_id,
            bidirectional_removed,
            len(relation_items),
        )

    structured_relation_items: list[dict[str, Any]] = []
    structured_relation_seen: set[tuple[str, str, str, str]] = set()
    for fk_item in table_relation_inference:
        source_table = _to_text(fk_item.get("source_table"))
        target_table = _to_text(fk_item.get("target_table"))
        evidence_field = _to_text(fk_item.get("evidence_field"))
        target_field = _to_text(fk_item.get("target_field")) or "id"
        if not source_table or not target_table or source_table == target_table or not evidence_field:
            continue
        relation_key = (
            source_table.casefold(),
            target_table.casefold(),
            evidence_field.casefold(),
            target_field.casefold(),
        )
        if relation_key in structured_relation_seen:
            continue
        structured_relation_seen.add(relation_key)
        source_label = _label_for_table(source_table) or source_table
        target_label = _label_for_table(target_table) or target_table
        relation_name_zh = _sanitize_zh_display_name(_to_text(fk_item.get("zh_name")))
        if _is_generic_relation_zh_name(relation_name_zh):
            relation_name_zh = _structured_relation_name_by_field(source_label, target_label, evidence_field)
        relation_predicate = _normalize_relation_type(_to_text(fk_item.get("predicate")))
        if _is_generic_relation_type_name(relation_predicate):
            relation_predicate = _structured_relation_type_by_field(source_label, target_label, evidence_field)
        structured_relation_items.append(
            {
                "source_table": source_table,
                "target_table": target_table,
                "predicate": relation_predicate,
                "zh_name": relation_name_zh,
                "evidence_field": evidence_field,
                "target_field": target_field,
                "is_foreign_key": bool(_as_bool(fk_item.get("is_foreign_key"))),
                "relation_family": _normalize_relation_semantic_family(_to_text(fk_item.get("relation_family")) or "custom:ObjectProperty"),
                "relation_semantics": _to_text(fk_item.get("relation_semantics")) or "static",
                "confidence": _clamp_confidence(fk_item.get("confidence"), 0.66),
                "evidence": _to_text(fk_item.get("evidence")) or f"{source_table}.{evidence_field} -> {target_table}.{target_field}",
            }
        )

    structured_relation_name_error = ""
    relation_naming_candidates: list[dict[str, Any]] = []
    relation_naming_candidate_seen: set[str] = set()

    def _append_relation_naming_candidate(
        *,
        key: str,
        source_entity_name: str,
        source_entity_zh: str,
        target_entity_name: str,
        target_entity_zh: str,
        source_table: str,
        target_table: str,
        join_source_column: str,
        join_target_column: str,
    ) -> None:
        if not key or key in relation_naming_candidate_seen:
            return
        relation_naming_candidate_seen.add(key)
        relation_naming_candidates.append(
            {
                "key": key,
                "source_entity_name": source_entity_name,
                "source_entity_zh": source_entity_zh,
                "target_entity_name": target_entity_name,
                "target_entity_zh": target_entity_zh,
                "source_table": source_table,
                "target_table": target_table,
                "join_source_column": join_source_column,
                "join_target_column": join_target_column,
            }
        )

    for relation_item in relation_items:
        if not isinstance(relation_item, dict):
            continue
        if not bool(_as_bool(relation_item.get("is_foreign_key"))):
            continue
        head_name = _to_text(relation_item.get("head"))
        tail_name = _to_text(relation_item.get("tail"))
        join_source_column = _to_text(relation_item.get("join_source_column"))
        join_target_column = _to_text(relation_item.get("join_target_column")) or "id"
        source_table = _to_text(entity_table_by_name_key.get(_normalize_lookup_key(head_name)))
        target_table = _to_text(entity_table_by_name_key.get(_normalize_lookup_key(tail_name)))
        key = _structured_relation_naming_key(source_table, target_table, join_source_column, join_target_column)
        if not key:
            continue
        source_entity_zh = _to_text(entity_label_by_name_key.get(_normalize_lookup_key(head_name))) or _label_for_table(source_table) or head_name
        target_entity_zh = _to_text(entity_label_by_name_key.get(_normalize_lookup_key(tail_name))) or _label_for_table(target_table) or tail_name
        _append_relation_naming_candidate(
            key=key,
            source_entity_name=head_name or source_table,
            source_entity_zh=source_entity_zh,
            target_entity_name=tail_name or target_table,
            target_entity_zh=target_entity_zh,
            source_table=source_table,
            target_table=target_table,
            join_source_column=join_source_column,
            join_target_column=join_target_column,
        )

    for relation_item in structured_relation_items:
        if not isinstance(relation_item, dict):
            continue
        source_table = _to_text(relation_item.get("source_table"))
        target_table = _to_text(relation_item.get("target_table"))
        join_source_column = _to_text(relation_item.get("evidence_field"))
        join_target_column = _to_text(relation_item.get("target_field")) or "id"
        key = _structured_relation_naming_key(source_table, target_table, join_source_column, join_target_column)
        if not key:
            continue
        _append_relation_naming_candidate(
            key=key,
            source_entity_name=source_table,
            source_entity_zh=_label_for_table(source_table) or source_table,
            target_entity_name=target_table,
            target_entity_zh=_label_for_table(target_table) or target_table,
            source_table=source_table,
            target_table=target_table,
            join_source_column=join_source_column,
            join_target_column=join_target_column,
        )

    relation_name_by_key: dict[str, dict[str, str]] = {}
    if relation_naming_candidates:
        relation_name_started = time.perf_counter()
        try:
            relation_name_by_key = _infer_structured_relation_names_with_llm(
                user_id=user_id,
                ws_id=ws_id,
                competency_questions=questions,
                candidates=relation_naming_candidates,
            )
            logger.warning(
                "prepare_ontology_execution_draft: structured relation naming llm done ws=%s input=%s output=%s elapsed=%ss",
                ws_id,
                len(relation_naming_candidates),
                len(relation_name_by_key),
                round(time.perf_counter() - relation_name_started, 3),
            )
        except Exception as exc:
            structured_relation_name_error = str(exc)
            logger.error(
                "prepare_ontology_execution_draft: structured relation naming llm failed ws=%s elapsed=%ss error=%s",
                ws_id,
                round(time.perf_counter() - relation_name_started, 3),
                structured_relation_name_error,
            )
            # Suppress HTTP exception to allow the ontology modeling process to complete successfully.
            # raise HTTPException(status_code=400, detail=f"LLM命名结构化关系失败: {structured_relation_name_error}") from exc

    for relation_item in relation_items:
        if not isinstance(relation_item, dict):
            continue
        if not bool(_as_bool(relation_item.get("is_foreign_key"))):
            continue
        head_name = _to_text(relation_item.get("head"))
        tail_name = _to_text(relation_item.get("tail"))
        join_source_column = _to_text(relation_item.get("join_source_column"))
        join_target_column = _to_text(relation_item.get("join_target_column")) or "id"
        source_table = _to_text(entity_table_by_name_key.get(_normalize_lookup_key(head_name)))
        target_table = _to_text(entity_table_by_name_key.get(_normalize_lookup_key(tail_name)))
        key = _structured_relation_naming_key(source_table, target_table, join_source_column, join_target_column)
        if not key:
            continue
        name_row = relation_name_by_key.get(key) if isinstance(relation_name_by_key.get(key), dict) else {}
        named_zh = _sanitize_zh_display_name(name_row.get("relation_name_zh"))
        named_type = _normalize_relation_type(name_row.get("relation_type"))
        if named_zh and not _is_generic_relation_zh_name(named_zh):
            relation_item["zh_name"] = named_zh
        if named_type and not _is_generic_relation_type_name(named_type):
            relation_item["type"] = named_type

    for relation_item in structured_relation_items:
        if not isinstance(relation_item, dict):
            continue
        source_table = _to_text(relation_item.get("source_table"))
        target_table = _to_text(relation_item.get("target_table"))
        join_source_column = _to_text(relation_item.get("evidence_field"))
        join_target_column = _to_text(relation_item.get("target_field")) or "id"
        key = _structured_relation_naming_key(source_table, target_table, join_source_column, join_target_column)
        if not key:
            continue
        name_row = relation_name_by_key.get(key) if isinstance(relation_name_by_key.get(key), dict) else {}
        named_zh = _sanitize_zh_display_name(name_row.get("relation_name_zh"))
        named_type = _normalize_relation_type(name_row.get("relation_type"))
        if named_zh and not _is_generic_relation_zh_name(named_zh):
            relation_item["zh_name"] = named_zh
        if named_type and not _is_generic_relation_type_name(named_type):
            relation_item["predicate"] = named_type

    concept_nodes = _normalize_nodes(
        [
            _to_text(item.get("entity_type_zh")) or _to_text(item.get("entity_type"))
            for item in entity_types
            if isinstance(item, dict)
        ]
    )

    return {
        "schema_version": "ontology-execution.v1",
        "generated_at": _now(),
        "workspace_id": ws_id,
        "selected_tables": selected_tables,
        "selected_file_ids": selected_file_ids,
        "selected_files": [
            {
                "id": int(item["id"]),
                "name": _sanitize_technical_name(_to_text(item.get("name"))) or _to_text(item.get("name")),
            }
            for item in selected_files
        ],
        "table_sources": table_sources,
        "history_sql_config": {
            "configured": bool(history_sql_context.get("configured")),
            "connection_id": _safe_int(history_sql_context.get("connection_id"), 0),
            "table_name": _to_text(history_sql_context.get("table_name")),
            "sql_column": _to_text(history_sql_context.get("sql_column")),
            "updated_at": _to_text(history_sql_context.get("updated_at")),
        },
        "history_sql_context": {
            "total_query_count": _safe_int(history_sql_context.get("total_query_count"), 0),
            "matched_query_count": len(history_sql_queries),
            "queries": history_sql_queries,
        },
        "structured_relations": structured_relation_items,
        "entity_types": entity_types,
        "entities": normalized_entities,
        "entities_by_table": {},
        "relations": relation_items,
        "concept_nodes": concept_nodes,
        "entity_zh_name_map": entity_zh_name_map,
        "llm_extraction": {
            "mode": extraction_mode,
            "error": extraction_error,
            "details": extraction_metadata,
            "entity_zh_name_error": entity_zh_name_error,
            "structured_relation_name_error": structured_relation_name_error,
        },
    }


def _ensure_draft_structured_fk_relations(
    ws_id: int,
    draft: dict[str, Any],
    *,
    selected_tables: list[str] | None = None,
    connection_id: int | None = None,
    table_connection_ids: dict[str, Any] | None = None,
) -> dict[str, Any]:
    if not isinstance(draft, dict):
        return draft

    table_names = _normalize_str_list(
        selected_tables
        if isinstance(selected_tables, list) and selected_tables
        else draft.get("selected_tables")
    )
    if not table_names:
        return draft
    normalized_table_connection_ids = _normalize_table_connection_ids(table_connection_ids)

    raw_table_sources = draft.get("table_sources") if isinstance(draft.get("table_sources"), list) else []
    table_source_by_key: dict[str, dict[str, Any]] = {}
    for row in raw_table_sources:
        if not isinstance(row, dict):
            continue
        table_name = _to_text(row.get("table_name"))
        table_key = _normalize_lookup_key(table_name)
        if table_name and table_key and table_key not in table_source_by_key:
            table_source_by_key[table_key] = row

    normalized_table_sources: list[dict[str, Any]] = []
    table_sources_changed = False
    for table_name in table_names:
        table_text = _to_text(table_name)
        if not table_text:
            continue
        row = table_source_by_key.get(_normalize_lookup_key(table_text), {})
        related_fields = row.get("related_fields") if isinstance(row.get("related_fields"), list) else []
        if not related_fields:
            resolved_connection_id = _resolve_connection_id_for_table(
                table_text,
                default_connection_id=connection_id,
                normalized_table_connection_ids=normalized_table_connection_ids,
            )
            related_fields = _extract_fields_for_table(ws_id, table_text, connection_id=resolved_connection_id)
            if related_fields:
                table_sources_changed = True
        normalized_table_sources.append(
            {
                "table_name": table_text,
                "related_fields": related_fields,
                "connection_id": _safe_int(row.get("connection_id"), 0)
                or _safe_int(
                    _resolve_connection_id_for_table(
                        table_text,
                        default_connection_id=connection_id,
                        normalized_table_connection_ids=normalized_table_connection_ids,
                    ),
                    0,
                ),
            }
        )

    if not normalized_table_sources:
        return draft

    relation_connection_id = _resolve_relation_connection_id(
        table_names,
        default_connection_id=connection_id,
        normalized_table_connection_ids=normalized_table_connection_ids,
    )
    inferred_relations = _infer_table_relations(
        ws_id,
        normalized_table_sources,
        connection_id=relation_connection_id,
    )

    existing_structured = draft.get("structured_relations") if isinstance(draft.get("structured_relations"), list) else []
    merged_structured: list[dict[str, Any]] = [item for item in existing_structured if isinstance(item, dict)]
    seen_relation_keys: set[tuple[str, str, str, str]] = set()
    for item in merged_structured:
        source_table = _to_text(item.get("source_table"))
        target_table = _to_text(item.get("target_table"))
        evidence_field = _to_text(item.get("evidence_field"))
        target_field = _to_text(item.get("target_field")) or "id"
        if not source_table or not target_table or not evidence_field:
            continue
        seen_relation_keys.add(
            (
                source_table.casefold(),
                target_table.casefold(),
                evidence_field.casefold(),
                target_field.casefold(),
            )
        )

    added_count = 0
    for item in inferred_relations:
        if not isinstance(item, dict):
            continue
        source_table = _to_text(item.get("source_table"))
        target_table = _to_text(item.get("target_table"))
        evidence_field = _to_text(item.get("evidence_field"))
        target_field = _to_text(item.get("target_field")) or "id"
        if not source_table or not target_table or source_table == target_table or not evidence_field:
            continue
        relation_key = (
            source_table.casefold(),
            target_table.casefold(),
            evidence_field.casefold(),
            target_field.casefold(),
        )
        if relation_key in seen_relation_keys:
            continue
        seen_relation_keys.add(relation_key)
        relation_name_zh = _sanitize_zh_display_name(_to_text(item.get("zh_name")))
        if _is_generic_relation_zh_name(relation_name_zh):
            relation_name_zh = _structured_relation_name_by_field(source_table, target_table, evidence_field)
        relation_predicate = _normalize_relation_type(_to_text(item.get("predicate")))
        if _is_generic_relation_type_name(relation_predicate):
            relation_predicate = _structured_relation_type_by_field(source_table, target_table, evidence_field)
        merged_structured.append(
            {
                "source_table": source_table,
                "target_table": target_table,
                "predicate": relation_predicate,
                "zh_name": relation_name_zh,
                "evidence_field": evidence_field,
                "target_field": target_field,
                "is_foreign_key": bool(_as_bool(item.get("is_foreign_key"))),
                "relation_family": _normalize_relation_semantic_family(
                    _to_text(item.get("relation_family")) or "custom:ObjectProperty"
                ),
                "relation_semantics": _to_text(item.get("relation_semantics")) or "static",
                "confidence": _clamp_confidence(item.get("confidence"), 0.66),
                "evidence": _to_text(item.get("evidence")) or f"{source_table}.{evidence_field} -> {target_table}.{target_field}",
            }
        )
        added_count += 1

    if not table_sources_changed and added_count <= 0:
        return draft

    next_draft = dict(draft)
    if table_sources_changed or not isinstance(draft.get("table_sources"), list):
        next_draft["table_sources"] = normalized_table_sources
    if added_count > 0:
        next_draft["structured_relations"] = merged_structured
    return next_draft


def _build_model_from_execution_draft(execution_json: dict[str, Any]) -> dict[str, Any]:
    selected_tables = execution_json.get("selected_tables") if isinstance(execution_json.get("selected_tables"), list) else []
    entity_types = execution_json.get("entity_types") if isinstance(execution_json.get("entity_types"), list) else []
    table_sources = execution_json.get("table_sources") if isinstance(execution_json.get("table_sources"), list) else []
    relations = execution_json.get("relations") if isinstance(execution_json.get("relations"), list) else []
    structured_relations = execution_json.get("structured_relations") if isinstance(execution_json.get("structured_relations"), list) else []
    entity_zh_name_map = execution_json.get("entity_zh_name_map") if isinstance(execution_json.get("entity_zh_name_map"), dict) else {}

    def _lookup_inferred_entity_zh(entity_name: Any = "", source_table: Any = "") -> str:
        name_text = _to_text(entity_name)
        if name_text:
            entity_key = f"entity::{_normalize_lookup_key(name_text) or name_text.lower()}"
            mapped = _sanitize_zh_display_name(entity_zh_name_map.get(entity_key))
            if mapped:
                return mapped
        table_text = _to_text(source_table)
        if table_text:
            table_key = f"table::{table_text.lower()}"
            mapped = _sanitize_zh_display_name(entity_zh_name_map.get(table_key))
            if mapped:
                return mapped
        return ""

    model_entities: list[dict[str, Any]] = []
    entity_by_id: dict[str, dict[str, Any]] = {}
    name_to_id: dict[str, str] = {}

    def _append_entity(
        name: str,
        color: str,
        properties: list[str],
        aliases: list[str] | None = None,
        *,
        source_table: str = "",
        original_name: str = "",
        display_name_zh: str = "",
        class_kind: str = "",
        source_type: str = "",
        source_doc_id: str = "",
    ) -> str:
        raw_label = _to_text(name)
        source_table_name = _to_text(source_table)
        original_label = _to_text(original_name) or source_table_name or raw_label
        normalized_class_kind = _normalize_class_kind(class_kind, fallback="")
        if not normalized_class_kind:
            if _to_text(original_label).strip().lower().endswith("action"):
                normalized_class_kind = "action"
            elif _to_text(original_label).strip().lower().endswith("event"):
                normalized_class_kind = "event"
            else:
                normalized_class_kind = "entity"
        normalized_source_type = _to_text(source_type).strip().lower()
        if normalized_source_type not in {"structured", "unstructured"}:
            normalized_source_type = "structured" if source_table_name else "unstructured"
        normalized_source_doc_id = _to_text(source_doc_id)

        preferred_label = _to_text(display_name_zh)
        if not preferred_label:
            preferred_label = _extract_zh_from_mixed_label(raw_label)
        if not preferred_label:
            preferred_label = source_table_name or raw_label or "实体类型"
        preferred_label = _ensure_action_event_zh_suffix(preferred_label, normalized_class_kind) or preferred_label

        alias_values = [raw_label, preferred_label, original_label]
        if source_table_name:
            alias_values.extend([alias for alias in _table_alias_keys(source_table_name) if alias])
        if isinstance(aliases, list):
            alias_values.extend([_to_text(item) for item in aliases if _to_text(item)])

        lookup_keys: list[str] = []
        for alias in alias_values:
            alias_key = _normalize_lookup_key(alias) or alias.lower()
            if alias_key and alias_key not in lookup_keys:
                lookup_keys.append(alias_key)

        def _can_merge_with_existing(mapped_id: str) -> bool:
            existing = entity_by_id.get(mapped_id)
            if not isinstance(existing, dict):
                return False
            existing_source_table = _to_text(existing.get("source_table"))
            existing_source_type = _to_text(existing.get("source_type")).strip().lower()
            # Keep table granularity: entities from different structured tables should not be merged
            # even if LLM generated same zh/name aliases.
            if source_table_name and existing_source_table:
                if _normalize_lookup_key(source_table_name) != _normalize_lookup_key(existing_source_table):
                    return False
            if source_table_name:
                if existing_source_type != "structured" or not existing_source_table:
                    return False
            if existing_source_table and not source_table_name:
                return False
            return True

        existing_id = ""
        for key in lookup_keys:
            mapped_id = name_to_id.get(key)
            if mapped_id and _can_merge_with_existing(mapped_id):
                existing_id = mapped_id
                break

        normalized_properties = list(dict.fromkeys([_to_text(item) for item in properties if _to_text(item)]))

        if existing_id:
            existing = entity_by_id.get(existing_id)
            if existing is None:
                return existing_id
            merged_properties = list(
                dict.fromkeys(
                    [
                        _to_text(item)
                        for item in (existing.get("properties") if isinstance(existing.get("properties"), list) else [])
                        if _to_text(item)
                    ]
                    + normalized_properties
                )
            )
            existing["properties"] = merged_properties
            if _contains_chinese(preferred_label) and not _contains_chinese(_to_text(existing.get("name"))):
                existing["name"] = preferred_label
                existing["display_name_zh"] = preferred_label
            elif _to_text(existing.get("display_name_zh")) == "" and _contains_chinese(preferred_label):
                existing["display_name_zh"] = preferred_label
            if source_table_name and not _to_text(existing.get("source_table")):
                existing["source_table"] = source_table_name
            if original_label and not _to_text(existing.get("original_name")):
                existing["original_name"] = original_label
            existing_source_type = _to_text(existing.get("source_type")).strip().lower()
            if normalized_source_type == "structured":
                existing["source_type"] = "structured"
            elif existing_source_type not in {"structured", "unstructured"}:
                existing["source_type"] = normalized_source_type
            existing_class_kind = _to_text(existing.get("class_kind")).strip().lower()
            if normalized_class_kind and (
                existing_class_kind not in {"entity", "event", "action", "rule", "metric", "other"}
                or (existing_class_kind == "entity" and normalized_class_kind != "entity")
            ):
                existing["class_kind"] = normalized_class_kind
            if normalized_source_doc_id and not _to_text(existing.get("source_doc_id")):
                existing["source_doc_id"] = normalized_source_doc_id
            for key in lookup_keys:
                name_to_id[key] = existing_id
            return existing_id

        entity_id = f"e{len(model_entities) + 1}"
        angle = (2 * math.pi * len(model_entities)) / max(1, len(selected_tables) + len(entity_types))
        entity_obj = {
            "id": entity_id,
            "name": preferred_label,
            "display_name_zh": preferred_label,
            "source_table": source_table_name,
            "original_name": original_label,
            "class_kind": normalized_class_kind,
            "source_type": normalized_source_type,
            "source_doc_id": normalized_source_doc_id,
            "type": "class",
            "color": color,
            "properties": normalized_properties,
            "x": round(math.cos(angle) * 320, 2),
            "y": round(math.sin(angle) * 220, 2),
            "z": round(math.sin(angle * 2.2) * 120, 2),
            "vx": 0,
            "vy": 0,
        }
        model_entities.append(entity_obj)
        entity_by_id[entity_id] = entity_obj
        for key in lookup_keys:
            name_to_id[key] = entity_id
        return entity_id

    table_field_map: dict[str, list[str]] = {}
    for row in table_sources:
        table_name = _to_text(row.get("table_name"))
        if not table_name:
            continue
        fields_raw = row.get("related_fields") if isinstance(row.get("related_fields"), list) else []
        fields = []
        for field in fields_raw:
            if isinstance(field, dict):
                fields.append(_to_text(field.get("field_name")))
            else:
                fields.append(_to_text(field))
        table_field_map[table_name] = [item for item in fields if item]

    has_table_entity = any(
        _to_text(item.get("source_kind")) == "table"
        for item in entity_types
        if isinstance(item, dict)
    )
    if not has_table_entity:
        for idx, table_name in enumerate(selected_tables):
            color = GRAPH_NODE_COLORS[idx % len(GRAPH_NODE_COLORS)]
            display_name = _lookup_inferred_entity_zh("", table_name) or table_name
            _append_entity(
                display_name,
                color,
                table_field_map.get(table_name, []),
                aliases=[table_name, display_name],
                source_table=table_name,
                original_name=table_name,
                display_name_zh=display_name,
                class_kind="entity",
                source_type="structured",
            )

    for idx, item in enumerate(entity_types):
        entity_name_raw = _to_text(item.get("entity_type"))
        entity_name = _sanitize_technical_name(entity_name_raw) or entity_name_raw
        table_name_raw = _to_text(item.get("table_name"))
        table_name = _sanitize_technical_name(table_name_raw) or table_name_raw
        source_kind = _to_text(item.get("source_kind"))
        source_fields = _normalize_str_list(item.get("source_fields"))[:120]
        class_kind = _normalize_class_kind(item.get("class_kind"))
        source_type = "structured" if source_kind == "table" else "unstructured"
        source_doc_id = _to_text(item.get("source_ref")) if source_kind != "table" else ""
        constraints = item.get("constraints") if isinstance(item.get("constraints"), list) else []
        entity_name_zh = (
            _lookup_inferred_entity_zh(entity_name, table_name)
            or _to_text(item.get("entity_type_zh"))
        )
        color = GRAPH_NODE_COLORS[(idx + len(selected_tables)) % len(GRAPH_NODE_COLORS)]
        properties = source_fields[:]
        if not properties:
            if class_kind == "action":
                properties = [
                    "has_agent",
                    "has_target",
                    "instance",
                    "has_purpose",
                    "has_manner",
                    "implementation_code",
                ]
            elif class_kind == "event":
                properties = [
                    "instance",
                    "has_participant",
                    "has_result",
                    "has_precondition",
                ]
            else:
                properties = ["source_docs", "confidence", "table_name"]
        if constraints:
            properties.append("constraints")
        _append_entity(
            entity_name_zh or entity_name,
            color,
            properties,
            aliases=[entity_name, entity_name_zh, table_name],
            source_table=table_name if source_kind == "table" else "",
            original_name=(table_name if source_kind == "table" else "") or entity_name,
            display_name_zh=entity_name_zh,
            class_kind=class_kind,
            source_type=source_type,
            source_doc_id=source_doc_id,
        )

    # Guardrail: each selected structured table must map to at least one plain entity node.
    def _has_plain_entity_for_table(table_name: str) -> bool:
        table_key = _normalize_lookup_key(table_name)
        if not table_key:
            return False
        for entity in model_entities:
            if not isinstance(entity, dict):
                continue
            if _to_text(entity.get("source_type")).strip().lower() != "structured":
                continue
            if _to_text(entity.get("class_kind")).strip().lower() != "entity":
                continue
            if _normalize_lookup_key(entity.get("source_table")) == table_key:
                return True
        return False

    for idx, table_name in enumerate(selected_tables):
        table_text = _to_text(table_name)
        if not table_text or _has_plain_entity_for_table(table_text):
            continue
        fallback_name = _lookup_inferred_entity_zh("", table_text) or table_text
        _append_entity(
            fallback_name,
            GRAPH_NODE_COLORS[idx % len(GRAPH_NODE_COLORS)],
            table_field_map.get(table_text, []),
            aliases=[table_text, fallback_name],
            source_table=table_text,
            original_name=table_text,
            display_name_zh=fallback_name,
            class_kind="entity",
            source_type="structured",
        )

    model_relations: list[dict[str, Any]] = []
    seen_rel = set()
    action_actor_relation_types = {
        "has_actor",
        "has_agent",
        "performed_by",
        "performedby",
        "has_buyer",
        "has_seller",
        "agent_of",
    }
    action_target_relation_types = {
        "has_target",
        "has_product",
        "object_of_action",
        "objectofaction",
        "has_participant",
        "affected_by",
    }

    def _normalize_role_edge_name(
        *,
        source_id: str,
        target_id: str,
        relation_type: str,
        raw_name: str,
    ) -> str:
        source_entity = entity_by_id.get(source_id) if isinstance(entity_by_id.get(source_id), dict) else {}
        target_entity = entity_by_id.get(target_id) if isinstance(entity_by_id.get(target_id), dict) else {}
        source_kind = _to_text(source_entity.get("class_kind")).strip().lower()
        target_kind = _to_text(target_entity.get("class_kind")).strip().lower()
        normalized_rel_type = _normalize_relation_type(relation_type).lower()
        raw_name_key = _normalize_lookup_key(raw_name)

        # Event -> normal entity should always be rendered as "参与者".
        if source_kind == "event" and target_kind not in {"event", "action"}:
            return "参与者"
        if target_kind == "event" and source_kind not in {"event", "action"}:
            return "参与者"

        # Action <-> normal entity should be rendered as "发起者"/"受影响者".
        if source_kind == "action" and target_kind not in {"event", "action"}:
            if normalized_rel_type in action_actor_relation_types:
                return "发起者"
            if normalized_rel_type in action_target_relation_types:
                return "受影响者"
            if raw_name_key and any(token in raw_name_key for token in ("发起", "主体", "执行", "买方", "卖方", "代理")):
                return "发起者"
            return "受影响者"
        if target_kind == "action" and source_kind not in {"event", "action"}:
            if normalized_rel_type in action_actor_relation_types:
                return "发起者"
            if normalized_rel_type in action_target_relation_types:
                return "受影响者"
            if raw_name_key and any(token in raw_name_key for token in ("发起", "主体", "执行", "买方", "卖方", "代理")):
                return "发起者"
            return "受影响者"

        return _sanitize_zh_display_name(raw_name) or "关联"

    def _append_relation(
        name: str,
        source_name: str,
        target_name: str,
        color: str = "#5C7080",
        *,
        semantic_family: str = "owl:ObjectProperty",
        relation_type: str = "",
        action: str = "",
        relation_semantics: str = "",
        is_action: bool = False,
        confidence: float = 0.0,
        join_source_column: str = "",
        join_target_column: str = "",
        is_foreign_key: bool = False,
    ):
        source_key = _normalize_lookup_key(source_name) or source_name.lower()
        target_key = _normalize_lookup_key(target_name) or target_name.lower()
        source_id = name_to_id.get(source_key)
        target_id = name_to_id.get(target_key)
        if not source_id or not target_id or source_id == target_id:
            return
        source_entity = entity_by_id.get(source_id) if isinstance(entity_by_id.get(source_id), dict) else {}
        target_entity = entity_by_id.get(target_id) if isinstance(entity_by_id.get(target_id), dict) else {}
        source_kind = _to_text(source_entity.get("class_kind")).strip().lower()
        target_kind = _to_text(target_entity.get("class_kind")).strip().lower()
        # logic/rule 只允许连接普通实体（class_kind=entity）。
        if source_kind in {"rule", "logic"} or target_kind in {"rule", "logic"}:
            source_is_plain = source_kind in {"", "entity"}
            target_is_plain = target_kind in {"", "entity"}
            if source_kind in {"rule", "logic"} and not target_is_plain:
                return
            if target_kind in {"rule", "logic"} and not source_is_plain:
                return
        source_is_event_action = source_kind in {"event", "action"}
        target_is_event_action = target_kind in {"event", "action"}
        # Final guard: Action/Event edges must point to normal entities.
        if target_is_event_action and not source_is_event_action:
            source_id, target_id = target_id, source_id
        rel_name = _normalize_role_edge_name(
            source_id=source_id,
            target_id=target_id,
            relation_type=_to_text(relation_type),
            raw_name=name,
        )
        relation_action = _sanitize_zh_display_name(action) or _to_text(action)
        technical_rel_type = _to_text(relation_type) or rel_name
        effective_relation_semantics = _infer_relation_semantics(
            technical_rel_type,
            action=relation_action,
            provided=relation_semantics,
        )
        if effective_relation_semantics == "action":
            effective_relation_semantics = "static"
        normalized_join_source = _to_text(join_source_column)
        normalized_join_target = _to_text(join_target_column)
        normalized_is_foreign_key = bool(is_foreign_key)
        if _is_degraded_relation(
            relation_type=technical_rel_type,
            relation_zh_name=rel_name,
            action=relation_action,
            relation_semantics=effective_relation_semantics,
        ) and not normalized_is_foreign_key:
            return
        effective_is_action = False
        relation_action = ""

        relation_color = "#3E8EDE"
        direct_key = (
            source_id,
            target_id,
            rel_name,
            normalized_join_source.casefold(),
            normalized_join_target.casefold(),
        )
        if direct_key in seen_rel:
            return

        pair_key = (
            source_id,
            target_id,
            technical_rel_type.casefold(),
            normalized_join_source.casefold(),
            normalized_join_target.casefold(),
        )
        existing_idx = -1
        for idx, rel in enumerate(model_relations):
            existing_type = _to_text(rel.get("relation_type") or rel.get("original_name") or rel.get("name")).casefold()
            existing_source = _to_text(rel.get("source"))
            existing_target = _to_text(rel.get("target"))
            existing_join_source = _to_text(rel.get("join_source_column")).casefold()
            existing_join_target = _to_text(rel.get("join_target_column")).casefold()
            if (existing_source, existing_target, existing_type, existing_join_source, existing_join_target) == pair_key:
                existing_idx = idx
                break

        next_relation = {
            "id": f"r{len(model_relations) + 1}",
            "name": rel_name,
            "source": source_id,
            "target": target_id,
            "color": relation_color,
            "relation_family": _normalize_relation_semantic_family(semantic_family),
            "relation_type": technical_rel_type,
            "original_name": technical_rel_type,
            "action": relation_action,
            "relation_semantics": effective_relation_semantics,
            "is_action": effective_is_action,
            "confidence": _clamp_confidence(confidence, 0.0),
        }
        if normalized_join_source:
            next_relation["join_source_column"] = normalized_join_source
        if normalized_join_target:
            next_relation["join_target_column"] = normalized_join_target
        if normalized_is_foreign_key:
            next_relation["is_foreign_key"] = True
        if existing_idx >= 0:
            old_conf = _clamp_confidence(model_relations[existing_idx].get("confidence"), 0.0)
            new_conf = _clamp_confidence(next_relation.get("confidence"), 0.0)
            if new_conf > old_conf:
                next_relation["id"] = _to_text(model_relations[existing_idx].get("id")) or next_relation["id"]
                model_relations[existing_idx] = next_relation
            return

        seen_rel.add(direct_key)
        model_relations.append(next_relation)

    for rel in relations:
        rel_semantics = _to_text(rel.get("relation_semantics"))
        rel_attrs = rel.get("attributes") if isinstance(rel.get("attributes"), dict) else {}
        rel_join_source = _to_text(rel.get("join_source_column")) or _to_text(rel_attrs.get("join_source_column"))
        rel_join_target = _to_text(rel.get("join_target_column")) or _to_text(rel_attrs.get("join_target_column"))
        rel_is_fk = bool(_as_bool(rel.get("is_foreign_key"))) or bool(_as_bool(rel_attrs.get("is_foreign_key")))
        if rel_is_fk and not rel_join_source:
            continue
        if rel_is_fk and not rel_join_target:
            rel_join_target = "id"
        _append_relation(
            _sanitize_zh_display_name(_to_text(rel.get("zh_name")))
            or _sanitize_zh_display_name(_to_text(rel.get("type")))
            or "关联",
            _to_text(rel.get("head")),
            _to_text(rel.get("tail")),
            "#3E8EDE",
            semantic_family=_to_text(rel.get("relation_family")) or "owl:ObjectProperty",
            relation_type=_to_text(rel.get("type")),
            action="",
            relation_semantics=rel_semantics,
            is_action=False,
            confidence=_clamp_confidence(rel.get("confidence"), 0.6),
            join_source_column=rel_join_source,
            join_target_column=rel_join_target,
            is_foreign_key=rel_is_fk,
        )

    def _entity_display_label_by_any_name(raw_name: Any) -> str:
        raw_text = _to_text(raw_name)
        key = _normalize_lookup_key(raw_text) or raw_text.lower()
        entity_id = _to_text(name_to_id.get(key))
        entity_obj = entity_by_id.get(entity_id) if entity_id and isinstance(entity_by_id.get(entity_id), dict) else {}
        return _to_text(entity_obj.get("display_name_zh")) or _to_text(entity_obj.get("name")) or raw_text

    for rel in structured_relations:
        source_table_name = _to_text(rel.get("source_table"))
        target_table_name = _to_text(rel.get("target_table"))
        if not source_table_name or not target_table_name or source_table_name == target_table_name:
            continue
        evidence_field = _to_text(rel.get("evidence_field"))
        if not evidence_field:
            continue
        source_label = source_table_name
        target_label = target_table_name
        source_entity_label = _entity_display_label_by_any_name(source_label) or source_label
        target_entity_label = _entity_display_label_by_any_name(target_label) or target_label
        relation_name = _sanitize_zh_display_name(_to_text(rel.get("zh_name"))) or _sanitize_zh_display_name(_to_text(rel.get("predicate")))
        if _is_generic_relation_zh_name(relation_name):
            relation_name = _structured_relation_name_by_field(source_entity_label, target_entity_label, evidence_field)
        relation_type_value = _normalize_relation_type(_to_text(rel.get("predicate")))
        if _is_generic_relation_type_name(relation_type_value):
            relation_type_value = _structured_relation_type_by_field(source_entity_label, target_entity_label, evidence_field)
        _append_relation(
            relation_name,
            source_label,
            target_label,
            "#3E8EDE",
            semantic_family=_to_text(rel.get("relation_family")) or "owl:ObjectProperty",
            relation_type=relation_type_value,
            action="",
            relation_semantics=_to_text(rel.get("relation_semantics")) or "static",
            is_action=False,
            confidence=0.55,
            join_source_column=evidence_field,
            join_target_column=_to_text(rel.get("target_field")) or "id",
            is_foreign_key=bool(_as_bool(rel.get("is_foreign_key"))),
        )

    model_relations, model_bidirectional_removed = _collapse_bidirectional_relations(
        model_relations,
        source_field="source",
        target_field="target",
    )
    if model_bidirectional_removed > 0:
        logger.warning(
            "build_model_from_execution_draft: bidirectional collapsed removed=%s remain=%s",
            model_bidirectional_removed,
            len(model_relations),
        )
        for idx, relation in enumerate(model_relations):
            if isinstance(relation, dict):
                relation["id"] = f"r{idx + 1}"

    # Keep disconnected entities as well; each selected table should remain visible
    # even when current extraction has no explicit relations.

    total_count = max(1, len(model_entities))
    for idx, entity in enumerate(model_entities):
        angle = (2 * math.pi * idx) / total_count
        entity["x"] = round(math.cos(angle) * 320, 2)
        entity["y"] = round(math.sin(angle) * 220, 2)
        entity["z"] = round(math.sin(angle * 2.2) * 120, 2)
        entity["vx"] = 0
        entity["vy"] = 0

    return {
        "entities": model_entities,
        "relations": model_relations,
    }


def _action_identity_lookup_keys(*values: Any) -> set[str]:
    keys: set[str] = set()
    for raw_value in values:
        text_value = _to_text(raw_value).strip()
        if not text_value:
            continue
        candidates = [text_value, _ensure_action_event_zh_suffix(text_value, "action")]
        if re.search(r"action$", text_value, flags=re.IGNORECASE):
            candidates.append(re.sub(r"action$", "", text_value, flags=re.IGNORECASE).strip())
        for candidate in candidates:
            key = _normalize_lookup_key(candidate)
            if key:
                keys.add(key)
    return keys


def _event_identity_lookup_keys(*values: Any) -> set[str]:
    keys: set[str] = set()
    for raw_value in values:
        text_value = _to_text(raw_value).strip()
        if not text_value:
            continue
        candidates = [text_value, _ensure_action_event_zh_suffix(text_value, "event")]
        if re.search(r"event$", text_value, flags=re.IGNORECASE):
            candidates.append(re.sub(r"event$", "", text_value, flags=re.IGNORECASE).strip())
        for candidate in candidates:
            key = _normalize_lookup_key(candidate)
            if key:
                keys.add(key)
    return keys


def _filter_model_graph_events_by_records(
    model_graph: dict[str, Any],
    event_records: list[dict[str, Any]],
    *,
    prune_when_no_records: bool = False,
) -> tuple[dict[str, Any], int, int]:
    entities = model_graph.get("entities") if isinstance(model_graph.get("entities"), list) else []
    relations = model_graph.get("relations") if isinstance(model_graph.get("relations"), list) else []

    valid_event_keys: set[str] = set()
    for item in event_records:
        if not isinstance(item, dict):
            continue
        valid_event_keys.update(
            _event_identity_lookup_keys(
                item.get("event_class"),
                item.get("event_zh_name"),
            )
        )

    def _is_event_entity_candidate(entity: dict[str, Any]) -> bool:
        class_kind = _to_text(entity.get("class_kind")).strip().lower()
        if class_kind == "event":
            return True
        for token in (
            _to_text(entity.get("name")),
            _to_text(entity.get("display_name_zh")),
            _to_text(entity.get("original_name")),
        ):
            if token.endswith("Event") or token.endswith("事件"):
                return True
        return False

    event_candidate_indexes: set[int] = set()
    event_keep_indexes: set[int] = set()
    for idx, entity in enumerate(entities):
        if not isinstance(entity, dict):
            continue
        if not _is_event_entity_candidate(entity):
            continue
        event_candidate_indexes.add(idx)
        entity_keys = _event_identity_lookup_keys(
            entity.get("name"),
            entity.get("display_name_zh"),
            entity.get("original_name"),
            entity.get("source_table"),
        )
        if valid_event_keys and entity_keys.intersection(valid_event_keys):
            event_keep_indexes.add(idx)

    if not valid_event_keys:
        if not prune_when_no_records:
            return model_graph, 0, 0
        if event_candidate_indexes:
            logger.warning(
                "filter_model_graph_events_by_records: prune all event-like nodes due empty records candidates=%s",
                len(event_candidate_indexes),
            )
    # Guardrail: key alignment failed, keep original graph to avoid destructive false pruning.
    elif event_candidate_indexes and not event_keep_indexes:
        logger.warning(
            "filter_model_graph_events_by_records: skip pruning due zero key match candidates=%s valid_keys=%s",
            len(event_candidate_indexes),
            len(valid_event_keys),
        )
        return model_graph, 0, 0

    filtered_entities: list[dict[str, Any]] = []
    removed_event_entity_ids: set[str] = set()
    removed_event_count = 0
    for idx, entity in enumerate(entities):
        if not isinstance(entity, dict):
            continue
        if idx not in event_candidate_indexes:
            filtered_entities.append(entity)
            continue
        if idx in event_keep_indexes:
            filtered_entities.append(entity)
            continue
        entity_id = _to_text(entity.get("id"))
        if entity_id:
            removed_event_entity_ids.add(entity_id)
        removed_event_count += 1

    filtered_relations: list[dict[str, Any]] = []
    removed_relation_count = 0
    for relation in relations:
        if not isinstance(relation, dict):
            continue
        source_id = _to_text(relation.get("source"))
        target_id = _to_text(relation.get("target"))
        if source_id in removed_event_entity_ids or target_id in removed_event_entity_ids:
            removed_relation_count += 1
            continue
        filtered_relations.append(relation)

    remain_event_like = 0
    for entity in filtered_entities:
        if isinstance(entity, dict) and _is_event_entity_candidate(entity):
            remain_event_like += 1
    if remain_event_like > 0 and not valid_event_keys:
        logger.warning(
            "filter_model_graph_events_by_records: remain event-like nodes without valid events count=%s",
            remain_event_like,
        )

    return {
        "entities": filtered_entities,
        "relations": filtered_relations,
    }, removed_event_count, removed_relation_count


def _filter_execution_draft_events_by_records(
    execution_draft: dict[str, Any],
    event_records: list[dict[str, Any]],
    *,
    prune_when_no_records: bool = False,
) -> tuple[dict[str, Any], int, int]:
    if not isinstance(execution_draft, dict):
        return execution_draft, 0, 0
    entity_types = execution_draft.get("entity_types") if isinstance(execution_draft.get("entity_types"), list) else []
    relations = execution_draft.get("relations") if isinstance(execution_draft.get("relations"), list) else []
    if not entity_types:
        return execution_draft, 0, 0

    valid_event_keys: set[str] = set()
    for item in event_records:
        if not isinstance(item, dict):
            continue
        valid_event_keys.update(
            _event_identity_lookup_keys(
                item.get("event_class"),
                item.get("event_zh_name"),
            )
        )

    def _is_event_entity_type(item: dict[str, Any]) -> bool:
        class_kind = _to_text(item.get("class_kind")).strip().lower()
        if class_kind == "event":
            return True
        for token in (
            _to_text(item.get("entity_type")),
            _to_text(item.get("entity_type_zh")),
        ):
            if token.endswith("Event") or token.endswith("事件"):
                return True
        return False

    event_candidate_indexes: set[int] = set()
    event_keep_indexes: set[int] = set()
    for idx, item in enumerate(entity_types):
        if not isinstance(item, dict):
            continue
        if not _is_event_entity_type(item):
            continue
        event_candidate_indexes.add(idx)
        candidate_keys = _event_identity_lookup_keys(
            item.get("entity_type"),
            item.get("entity_type_zh"),
            item.get("table_name"),
            item.get("source_ref"),
        )
        if valid_event_keys and candidate_keys.intersection(valid_event_keys):
            event_keep_indexes.add(idx)

    if not valid_event_keys:
        if not prune_when_no_records:
            return execution_draft, 0, 0
        if event_candidate_indexes:
            logger.warning(
                "filter_execution_draft_events_by_records: prune all event-like types due empty records candidates=%s",
                len(event_candidate_indexes),
            )
    # Guardrail: key alignment failed, keep original draft to avoid destructive false pruning.
    elif event_candidate_indexes and not event_keep_indexes:
        logger.warning(
            "filter_execution_draft_events_by_records: skip pruning due zero key match candidates=%s valid_keys=%s",
            len(event_candidate_indexes),
            len(valid_event_keys),
        )
        return execution_draft, 0, 0

    filtered_entity_types: list[dict[str, Any]] = []
    removed_event_entity_key_set: set[str] = set()
    removed_event_count = 0
    for idx, item in enumerate(entity_types):
        if not isinstance(item, dict):
            continue
        if idx not in event_candidate_indexes:
            filtered_entity_types.append(item)
            continue
        if idx in event_keep_indexes:
            filtered_entity_types.append(item)
            continue
        removed_event_count += 1
        removed_event_entity_key_set.update(
            {
                _normalize_lookup_key(item.get("entity_type")),
                _normalize_lookup_key(item.get("entity_type_zh")),
            }
        )

    filtered_relations: list[dict[str, Any]] = []
    removed_relation_count = 0
    for item in relations:
        if not isinstance(item, dict):
            continue
        head_key = _normalize_lookup_key(item.get("head"))
        tail_key = _normalize_lookup_key(item.get("tail"))
        if head_key in removed_event_entity_key_set or tail_key in removed_event_entity_key_set:
            removed_relation_count += 1
            continue
        filtered_relations.append(item)

    next_draft = dict(execution_draft)
    next_draft["entity_types"] = filtered_entity_types
    next_draft["relations"] = filtered_relations
    return next_draft, removed_event_count, removed_relation_count


def _filter_model_graph_actions_by_records(
    model_graph: dict[str, Any],
    action_records: list[dict[str, Any]],
    *,
    prune_when_no_records: bool = False,
) -> tuple[dict[str, Any], int, int]:
    entities = model_graph.get("entities") if isinstance(model_graph.get("entities"), list) else []
    relations = model_graph.get("relations") if isinstance(model_graph.get("relations"), list) else []

    valid_action_keys: set[str] = set()
    for item in action_records:
        if not isinstance(item, dict):
            continue
        valid_action_keys.update(
            _action_identity_lookup_keys(
                item.get("action_class"),
                item.get("action_name"),
                item.get("action_zh_name"),
            )
        )

    def _is_action_entity_candidate(entity: dict[str, Any]) -> bool:
        class_kind = _to_text(entity.get("class_kind")).strip().lower()
        if class_kind == "action":
            return True
        for token in (
            _to_text(entity.get("name")),
            _to_text(entity.get("display_name_zh")),
            _to_text(entity.get("original_name")),
        ):
            if token.endswith("Action") or token.endswith("动作"):
                return True
        return False

    action_candidate_indexes: set[int] = set()
    action_keep_indexes: set[int] = set()
    for idx, entity in enumerate(entities):
        if not isinstance(entity, dict):
            continue
        if not _is_action_entity_candidate(entity):
            continue
        action_candidate_indexes.add(idx)
        entity_keys = _action_identity_lookup_keys(
            entity.get("name"),
            entity.get("display_name_zh"),
            entity.get("original_name"),
            entity.get("source_table"),
        )
        if valid_action_keys and entity_keys.intersection(valid_action_keys):
            action_keep_indexes.add(idx)

    if not valid_action_keys:
        if not prune_when_no_records:
            return model_graph, 0, 0
        if action_candidate_indexes:
            logger.warning(
                "filter_model_graph_actions_by_records: prune all action-like nodes due empty records candidates=%s",
                len(action_candidate_indexes),
            )
    # Guardrail: key alignment failed, keep original graph to avoid destructive false pruning.
    elif action_candidate_indexes and not action_keep_indexes:
        logger.warning(
            "filter_model_graph_actions_by_records: skip pruning due zero key match candidates=%s valid_keys=%s",
            len(action_candidate_indexes),
            len(valid_action_keys),
        )
        return model_graph, 0, 0

    filtered_entities: list[dict[str, Any]] = []
    removed_action_entity_ids: set[str] = set()
    removed_action_count = 0
    for idx, entity in enumerate(entities):
        if not isinstance(entity, dict):
            continue
        if idx not in action_candidate_indexes:
            filtered_entities.append(entity)
            continue
        if idx in action_keep_indexes:
            filtered_entities.append(entity)
            continue
        entity_id = _to_text(entity.get("id"))
        if entity_id:
            removed_action_entity_ids.add(entity_id)
        removed_action_count += 1

    filtered_relations: list[dict[str, Any]] = []
    removed_relation_count = 0
    for relation in relations:
        if not isinstance(relation, dict):
            continue
        source_id = _to_text(relation.get("source"))
        target_id = _to_text(relation.get("target"))
        if source_id in removed_action_entity_ids or target_id in removed_action_entity_ids:
            removed_relation_count += 1
            continue
        filtered_relations.append(relation)

    remain_action_like = 0
    for entity in filtered_entities:
        if isinstance(entity, dict) and _is_action_entity_candidate(entity):
            remain_action_like += 1
    if remain_action_like > 0 and not valid_action_keys:
        logger.warning(
            "filter_model_graph_actions_by_records: remain action-like nodes without valid actions count=%s",
            remain_action_like,
        )

    return {
        "entities": filtered_entities,
        "relations": filtered_relations,
    }, removed_action_count, removed_relation_count


def _augment_model_graph_with_logic_records(
    model_graph: dict[str, Any],
    logic_records: list[dict[str, Any]],
) -> dict[str, Any]:
    if not isinstance(model_graph, dict):
        return model_graph

    base_entities = model_graph.get("entities") if isinstance(model_graph.get("entities"), list) else []
    base_relations = model_graph.get("relations") if isinstance(model_graph.get("relations"), list) else []
    if not logic_records:
        return model_graph

    entities: list[dict[str, Any]] = [item for item in base_entities if isinstance(item, dict)]
    relations: list[dict[str, Any]] = [item for item in base_relations if isinstance(item, dict)]

    entity_id_set: set[str] = {_to_text(item.get("id")) for item in entities if _to_text(item.get("id"))}
    relation_id_set: set[str] = {_to_text(item.get("id")) for item in relations if _to_text(item.get("id"))}
    entity_by_id: dict[str, dict[str, Any]] = {
        _to_text(item.get("id")): item
        for item in entities
        if _to_text(item.get("id"))
    }
    name_to_entity_id: dict[str, str] = {}
    name_plain_to_entity_id: dict[str, str] = {}
    relation_dedupe: set[tuple[str, str, str]] = set()
    logic_node_ids: list[str] = []

    def _register_entity_alias(entity_id: str, raw_value: Any) -> None:
        text_value = _to_text(raw_value)
        if text_value:
            name_plain_to_entity_id.setdefault(text_value.casefold(), entity_id)
        key = _normalize_lookup_key(raw_value)
        if key:
            name_to_entity_id.setdefault(key, entity_id)

    def _next_entity_id() -> str:
        idx = len(entities) + 1
        while True:
            candidate = f"e{idx}"
            if candidate not in entity_id_set:
                entity_id_set.add(candidate)
                return candidate
            idx += 1

    def _next_relation_id() -> str:
        idx = len(relations) + 1
        while True:
            candidate = f"r{idx}"
            if candidate not in relation_id_set:
                relation_id_set.add(candidate)
                return candidate
            idx += 1

    def _normalize_involved_entities(raw_value: Any) -> list[str]:
        result: list[str] = []
        seen: set[str] = set()

        def _append(raw_item: Any) -> None:
            if raw_item is None:
                return
            if isinstance(raw_item, list):
                for child in raw_item:
                    _append(child)
                return
            if isinstance(raw_item, dict):
                for key in (
                    "entity",
                    "entity_type",
                    "target_class",
                    "class_name",
                    "class",
                    "name",
                    "value",
                ):
                    _append(raw_item.get(key))
                return
            text_value = _to_text(raw_item)
            if not text_value:
                return
            if text_value.startswith("[") and text_value.endswith("]"):
                try:
                    parsed = json.loads(text_value)
                except Exception:
                    parsed = None
                if isinstance(parsed, list):
                    _append(parsed)
                    return
            parts = re.split(r"[，,；;|/]+", text_value)
            for part in parts:
                name = _sanitize_technical_name(part) or _to_text(part)
                if not name:
                    continue
                key = _normalize_lookup_key(name)
                if not key or key in seen:
                    continue
                seen.add(key)
                result.append(name)
                if len(result) >= 24:
                    return

        _append(raw_value)
        return result[:24]

    def _is_plain_entity_class_kind(kind_raw: Any) -> bool:
        kind = _to_text(kind_raw).strip().lower()
        return kind in {"", "entity"}

    def _resolve_entity_id_by_name(raw_name: Any) -> str:
        normalized_key = _normalize_lookup_key(raw_name)
        if normalized_key:
            mapped = _to_text(name_to_entity_id.get(normalized_key))
            if mapped:
                return mapped
        plain_text = _to_text(raw_name)
        if plain_text:
            mapped = _to_text(name_plain_to_entity_id.get(plain_text.casefold()))
            if mapped:
                return mapped
        return ""

    for relation in relations:
        relation_dedupe.add(
            (
                _to_text(relation.get("source")),
                _to_text(relation.get("target")),
                _to_text(relation.get("relation_type") or relation.get("original_name") or relation.get("name")).casefold(),
            )
        )

    for entity in entities:
        entity_id = _to_text(entity.get("id"))
        if not entity_id:
            continue
        for value in (
            entity.get("name"),
            entity.get("display_name_zh"),
            entity.get("original_name"),
            entity.get("source_table"),
        ):
            _register_entity_alias(entity_id, value)

    existing_logic_id_by_key: dict[str, str] = {}
    for entity in entities:
        entity_id = _to_text(entity.get("id"))
        if not entity_id:
            continue
        class_kind = _to_text(entity.get("class_kind")).strip().lower()
        if class_kind != "rule":
            continue
        node_key = "|".join(
            [
                _normalize_lookup_key(entity.get("name")),
                _normalize_lookup_key(entity.get("source_doc_id")),
            ]
        )
        if node_key:
            existing_logic_id_by_key.setdefault(node_key, entity_id)

    for raw in logic_records:
        if not isinstance(raw, dict):
            continue
        title = _ensure_logic_suffix(_sanitize_zh_display_name(raw.get("title")) or _to_text(raw.get("title")))
        content = re.sub(r"\s+", " ", _to_text(raw.get("content"))).strip()
        if not title:
            title = _ensure_logic_suffix(_build_content_excerpt(content, limit=48) or "业务逻辑")
        if not content:
            continue
        source_doc_id = _to_text(raw.get("source_doc_id"))
        source_doc_name = _to_text(raw.get("source_doc_name"))
        involved_entities = _normalize_involved_entities(raw.get("involved_entities"))
        # involved_entities 为空时不抽取为 logic。
        if not involved_entities:
            continue
        resolved_involved_targets: list[tuple[str, str]] = []
        resolved_target_ids: set[str] = set()
        for involved_name in involved_entities:
            target_id = _resolve_entity_id_by_name(involved_name)
            if not target_id or target_id in resolved_target_ids:
                continue
            target_entity = entity_by_id.get(target_id) if isinstance(entity_by_id.get(target_id), dict) else {}
            if not _is_plain_entity_class_kind(target_entity.get("class_kind")):
                continue
            display_name = (
                _to_text(target_entity.get("display_name_zh"))
                or _to_text(target_entity.get("name"))
                or _to_text(target_entity.get("original_name"))
                or _to_text(involved_name)
            )
            if not display_name:
                continue
            resolved_target_ids.add(target_id)
            resolved_involved_targets.append((display_name, target_id))
        # logic 只连接普通实体；若无有效普通实体则跳过。
        if not resolved_involved_targets:
            continue
        normalized_involved_entities = [item[0] for item in resolved_involved_targets]

        logic_key = "|".join(
            [
                _normalize_lookup_key(raw.get("record_key")),
                _normalize_lookup_key(title),
                _normalize_lookup_key(source_doc_id),
            ]
        )
        logic_entity_id = existing_logic_id_by_key.get(logic_key, "")
        if not logic_entity_id:
            fallback_key = "|".join(
                [
                    _normalize_lookup_key(title),
                    _normalize_lookup_key(source_doc_id),
                ]
            )
            logic_entity_id = existing_logic_id_by_key.get(fallback_key, "")
            if not logic_entity_id:
                logic_entity_id = _next_entity_id()
                logic_entity = {
                    "id": logic_entity_id,
                    "name": title,
                    "display_name_zh": title,
                    "source_table": "",
                    "original_name": title,
                    "class_kind": "rule",
                    "source_type": "unstructured",
                    "source_doc_id": source_doc_id,
                    "source_doc_name": source_doc_name,
                    "source_doc_ids": [source_doc_id] if source_doc_id else [],
                    "type": "class",
                    "color": "#F2994A",
                    "properties": [
                        "logic_content",
                        "involved_entities",
                    ],
                    "logic_content": content,
                    "involved_entities": normalized_involved_entities,
                    "record_key": _to_text(raw.get("record_key")),
                    "x": 0,
                    "y": 0,
                    "z": 0,
                    "vx": 0,
                    "vy": 0,
                }
                entities.append(logic_entity)
                entity_by_id[logic_entity_id] = logic_entity
                logic_node_ids.append(logic_entity_id)
                _register_entity_alias(logic_entity_id, title)
                _register_entity_alias(logic_entity_id, raw.get("record_key"))
            existing_logic_id_by_key[fallback_key] = logic_entity_id
        if logic_key:
            existing_logic_id_by_key[logic_key] = logic_entity_id

        logic_entity = entity_by_id.get(logic_entity_id) if isinstance(entity_by_id.get(logic_entity_id), dict) else {}
        if logic_entity:
            old_involved = logic_entity.get("involved_entities")
            old_involved_list = old_involved if isinstance(old_involved, list) else []
            logic_entity["involved_entities"] = list(dict.fromkeys(old_involved_list + normalized_involved_entities))[:24]
            if not _to_text(logic_entity.get("logic_content")):
                logic_entity["logic_content"] = content
            if source_doc_id and not _to_text(logic_entity.get("source_doc_id")):
                logic_entity["source_doc_id"] = source_doc_id
            source_doc_ids = logic_entity.get("source_doc_ids") if isinstance(logic_entity.get("source_doc_ids"), list) else []
            if source_doc_id and source_doc_id not in source_doc_ids:
                source_doc_ids.append(source_doc_id)
            logic_entity["source_doc_ids"] = source_doc_ids[:20]

        for _, target_id in resolved_involved_targets:
            if not target_id or target_id == logic_entity_id:
                continue
            rel_key = (logic_entity_id, target_id, "applies_to")
            if rel_key in relation_dedupe:
                continue
            relation_dedupe.add(rel_key)
            relations.append(
                {
                    "id": _next_relation_id(),
                    "name": "约束",
                    "source": logic_entity_id,
                    "target": target_id,
                    "color": "#D07A00",
                    "relation_family": "owl:ObjectProperty",
                    "relation_type": "applies_to",
                    "original_name": "applies_to",
                    "action": "",
                    "relation_semantics": "static",
                    "is_action": False,
                    "confidence": 0.78,
                }
            )

    if logic_node_ids:
        total = max(1, len(logic_node_ids))
        for idx, node_id in enumerate(logic_node_ids):
            node = entity_by_id.get(node_id) if isinstance(entity_by_id.get(node_id), dict) else {}
            if not node:
                continue
            angle = (2 * math.pi * idx) / total
            node["x"] = round(math.cos(angle) * 420, 2)
            node["y"] = round(math.sin(angle) * 280, 2)
            node["z"] = round(math.sin(angle * 1.8) * 90, 2)
            node["vx"] = 0
            node["vy"] = 0

    merged_graph = dict(model_graph)
    merged_graph["entities"] = entities
    merged_graph["relations"] = relations
    return merged_graph


def _augment_model_graph_with_action_event_records(
    model_graph: dict[str, Any],
    action_records: list[dict[str, Any]],
    event_records: list[dict[str, Any]],
) -> dict[str, Any]:
    """Enrich action/event entity nodes with field values from storage records."""
    if not isinstance(model_graph, dict):
        return model_graph
    entities = model_graph.get("entities") if isinstance(model_graph.get("entities"), list) else []
    if not entities:
        return model_graph

    # Build lookup: normalize names → entity dict
    entity_by_name: dict[str, dict[str, Any]] = {}
    for entity in entities:
        if not isinstance(entity, dict):
            continue
        class_kind = _to_text(entity.get("class_kind")).strip().lower()
        if class_kind not in {"action", "event"}:
            continue
        for name_field in ("name", "display_name_zh", "original_name"):
            name_key = _normalize_lookup_key(entity.get(name_field))
            if name_key:
                entity_by_name.setdefault(name_key, entity)

    # Augment action entities
    for record in (action_records or []):
        if not isinstance(record, dict):
            continue
        matched_entity: dict[str, Any] | None = None
        for field in ("action_class", "action_name", "action_zh_name", "record_name", "record_zh_name"):
            key = _normalize_lookup_key(record.get(field))
            if key and key in entity_by_name:
                matched_entity = entity_by_name[key]
                break
        if matched_entity is None:
            continue
        if _to_text(record.get("agent")) and not _to_text(matched_entity.get("agent")):
            matched_entity["agent"] = _to_text(record.get("agent"))
        if _to_text(record.get("target")) and not _to_text(matched_entity.get("target")):
            matched_entity["target"] = _to_text(record.get("target"))
        if _to_text(record.get("purpose")) and not _to_text(matched_entity.get("purpose")):
            matched_entity["purpose"] = _to_text(record.get("purpose"))
        if _to_text(record.get("manner")) and not _to_text(matched_entity.get("manner")):
            matched_entity["manner"] = _to_text(record.get("manner"))
        if _to_text(record.get("implementation_code")) and not _to_text(matched_entity.get("implementation_code")):
            matched_entity["implementation_code"] = _to_text(record.get("implementation_code"))
        # instance can be instance_pairs or instance
        if record.get("instance_pairs") and not matched_entity.get("instance"):
            matched_entity["instance"] = record.get("instance_pairs")
        elif _to_text(record.get("instance")) and not matched_entity.get("instance"):
            matched_entity["instance"] = record.get("instance")

    # Augment event entities
    for record in (event_records or []):
        if not isinstance(record, dict):
            continue
        matched_entity: dict[str, Any] | None = None
        for field in ("event_class", "event_zh_name", "record_name", "record_zh_name"):
            key = _normalize_lookup_key(record.get(field))
            if key and key in entity_by_name:
                matched_entity = entity_by_name[key]
                break
        if matched_entity is None:
            continue
        if _to_text(record.get("at_time")) and not _to_text(matched_entity.get("at_time")):
            matched_entity["at_time"] = _to_text(record.get("at_time"))
        if _to_text(record.get("at_place")) and not _to_text(matched_entity.get("at_place")):
            matched_entity["at_place"] = _to_text(record.get("at_place"))
        if record.get("has_participant_list") and not matched_entity.get("has_participant"):
            matched_entity["has_participant"] = record.get("has_participant_list")
        elif _to_text(record.get("has_participant")) and not _to_text(matched_entity.get("has_participant")):
            matched_entity["has_participant"] = _to_text(record.get("has_participant"))
        if _to_text(record.get("has_result")) and not _to_text(matched_entity.get("has_result")):
            matched_entity["has_result"] = _to_text(record.get("has_result"))
        if _to_text(record.get("has_precondition")) and not _to_text(matched_entity.get("has_precondition")):
            matched_entity["has_precondition"] = _to_text(record.get("has_precondition"))
        if record.get("instance_values") and not matched_entity.get("instance"):
            matched_entity["instance"] = record.get("instance_values")
        elif record.get("instance_maps") and not matched_entity.get("instance"):
            matched_entity["instance"] = record.get("instance_maps")

    return model_graph


def _filter_execution_draft_actions_by_records(
    execution_draft: dict[str, Any],
    action_records: list[dict[str, Any]],
    *,
    prune_when_no_records: bool = False,
) -> tuple[dict[str, Any], int, int]:
    if not isinstance(execution_draft, dict):
        return execution_draft, 0, 0
    entity_types = execution_draft.get("entity_types") if isinstance(execution_draft.get("entity_types"), list) else []
    relations = execution_draft.get("relations") if isinstance(execution_draft.get("relations"), list) else []
    if not entity_types:
        return execution_draft, 0, 0

    valid_action_keys: set[str] = set()
    for item in action_records:
        if not isinstance(item, dict):
            continue
        valid_action_keys.update(
            _action_identity_lookup_keys(
                item.get("action_class"),
                item.get("action_name"),
                item.get("action_zh_name"),
            )
        )

    def _is_action_entity_type(item: dict[str, Any]) -> bool:
        class_kind = _to_text(item.get("class_kind")).strip().lower()
        if class_kind == "action":
            return True
        for token in (
            _to_text(item.get("entity_type")),
            _to_text(item.get("entity_type_zh")),
        ):
            if token.endswith("Action") or token.endswith("动作"):
                return True
        return False

    action_candidate_indexes: set[int] = set()
    action_keep_indexes: set[int] = set()
    for idx, item in enumerate(entity_types):
        if not isinstance(item, dict):
            continue
        if not _is_action_entity_type(item):
            continue
        action_candidate_indexes.add(idx)
        candidate_keys = _action_identity_lookup_keys(
            item.get("entity_type"),
            item.get("entity_type_zh"),
            item.get("table_name"),
            item.get("source_ref"),
        )
        if valid_action_keys and candidate_keys.intersection(valid_action_keys):
            action_keep_indexes.add(idx)

    if not valid_action_keys:
        if not prune_when_no_records:
            return execution_draft, 0, 0
        if action_candidate_indexes:
            logger.warning(
                "filter_execution_draft_actions_by_records: prune all action-like types due empty records candidates=%s",
                len(action_candidate_indexes),
            )
    # Guardrail: key alignment failed, keep original draft to avoid destructive false pruning.
    elif action_candidate_indexes and not action_keep_indexes:
        logger.warning(
            "filter_execution_draft_actions_by_records: skip pruning due zero key match candidates=%s valid_keys=%s",
            len(action_candidate_indexes),
            len(valid_action_keys),
        )
        return execution_draft, 0, 0

    filtered_entity_types: list[dict[str, Any]] = []
    removed_action_entity_key_set: set[str] = set()
    removed_action_count = 0
    for idx, item in enumerate(entity_types):
        if not isinstance(item, dict):
            continue
        if idx not in action_candidate_indexes:
            filtered_entity_types.append(item)
            continue
        if idx in action_keep_indexes:
            filtered_entity_types.append(item)
            continue
        removed_action_count += 1
        removed_action_entity_key_set.update(
            {
                _normalize_lookup_key(item.get("entity_type")),
                _normalize_lookup_key(item.get("entity_type_zh")),
            }
        )

    filtered_relations: list[dict[str, Any]] = []
    removed_relation_count = 0
    for item in relations:
        if not isinstance(item, dict):
            continue
        head_key = _normalize_lookup_key(item.get("head"))
        tail_key = _normalize_lookup_key(item.get("tail"))
        if head_key in removed_action_entity_key_set or tail_key in removed_action_entity_key_set:
            removed_relation_count += 1
            continue
        filtered_relations.append(item)

    next_draft = dict(execution_draft)
    next_draft["entity_types"] = filtered_entity_types
    next_draft["relations"] = filtered_relations
    return next_draft, removed_action_count, removed_relation_count

def _save_planning_state(
    ws_id: int,
    selected_tables: list[str],
    selected_file_ids: list[int],
    concept_nodes: list[str],
    concept_graph: dict[str, Any] | None = None,
) -> None:
    updated_at = _now()
    row = fetch_one("SELECT workspace_id, concept_graph FROM planning_state WHERE workspace_id = ?", (ws_id,))
    if concept_graph is None:
        concept_graph_json = str((row or {}).get("concept_graph") or "{}")
    else:
        concept_graph_json = json.dumps(concept_graph, ensure_ascii=False)

    if row:
        execute(
            """
            UPDATE planning_state
            SET selected_tables = ?, selected_file_ids = ?, concept_nodes = ?, concept_graph = ?, updated_at = ?
            WHERE workspace_id = ?
            """,
            (
                json.dumps(selected_tables, ensure_ascii=False),
                json.dumps(selected_file_ids, ensure_ascii=False),
                json.dumps(concept_nodes, ensure_ascii=False),
                concept_graph_json,
                updated_at,
                ws_id,
            ),
        )
    else:
        execute(
            """
            INSERT INTO planning_state (workspace_id, selected_tables, selected_file_ids, concept_nodes, concept_graph, updated_at)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            (
                ws_id,
                json.dumps(selected_tables, ensure_ascii=False),
                json.dumps(selected_file_ids, ensure_ascii=False),
                json.dumps(concept_nodes, ensure_ascii=False),
                concept_graph_json,
                updated_at,
            ),
        )


@router.get("/competency/questions", response_model=CompetencyQuestionListResponse)
def list_competency_questions(workspace_id: int | None = Query(default=None), current_user: dict[str, Any] = Depends(get_current_user)):
    ws_id = resolve_ws(current_user, workspace_id)
    return {"questions": _get_questions(ws_id)}


@router.post("/competency/questions", response_model=CompetencyQuestionResponse)
def create_competency_question(
    payload: CompetencyQuestionCreateRequest,
    workspace_id: int | None = Query(default=None),
    current_user: dict[str, Any] = Depends(get_current_user),
):
    ws_id = resolve_ws(current_user, workspace_id)
    question = (payload.question or "").strip()
    if not question:
        raise HTTPException(status_code=400, detail="Question required")
    duplicate = _find_duplicate_question(ws_id, question)
    if duplicate:
        raise HTTPException(status_code=400, detail="问题重复：该胜任力问题已存在")

    now = _now()
    is_compliant, compliance_reason, compliance_checked_at, generated_solution_clue = _evaluate_question_compliance(
        question,
        user_id=int(current_user.get("user_id") or 0),
    )
    if is_compliant is None:
        detail_text = str(compliance_reason or "").strip()
        if detail_text.startswith(MODEL_API_CONFIG_ERROR_PREFIX):
            raise HTTPException(status_code=502, detail=detail_text)
        raise HTTPException(
            status_code=502,
            detail="胜任力问题评估未完成，暂未保存。请稍后重试。",
        )
    solution_clue = _normalize_solution_clue(payload.solution_clue)
    if not solution_clue:
        solution_clue = generated_solution_clue
    qid = execute(
        """
        INSERT INTO competency_questions (
            workspace_id, question, solution_clue, is_compliant, compliance_reason, compliance_checked_at, created_at, updated_at
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        RETURNING id
        """,
        (ws_id, question, solution_clue, is_compliant, compliance_reason, compliance_checked_at, now, now),
    )
    created_row = fetch_one(
        """
        SELECT id, question, solution_clue, is_compliant, compliance_reason, compliance_checked_at, created_at, updated_at
        FROM competency_questions
        WHERE id = ? AND workspace_id = ?
        """,
        (qid, ws_id),
    )
    if not created_row:
        raise HTTPException(status_code=500, detail="Question created but not found")
    return _question_row_to_dict(created_row)


@router.put("/competency/questions/{question_id}", response_model=CompetencyQuestionResponse)
def update_competency_question(
    question_id: int,
    payload: CompetencyQuestionUpdateRequest,
    workspace_id: int | None = Query(default=None),
    current_user: dict[str, Any] = Depends(get_current_user),
):
    ws_id = resolve_ws(current_user, workspace_id)
    has_question = payload.question is not None
    has_solution_clue = payload.solution_clue is not None
    if not has_question and not has_solution_clue:
        raise HTTPException(status_code=400, detail="至少需要提交 question 或 solution_clue")

    row = fetch_one(
        "SELECT id, question, solution_clue, created_at FROM competency_questions WHERE id = ? AND workspace_id = ?",
        (question_id, ws_id),
    )
    if not row:
        raise HTTPException(status_code=404, detail="Question not found")

    question = str(row.get("question") or "").strip()
    if has_question:
        question = str(payload.question or "").strip()
        if not question:
            raise HTTPException(status_code=400, detail="Question required")
        duplicate = _find_duplicate_question(ws_id, question, exclude_id=question_id)
        if duplicate:
            raise HTTPException(status_code=400, detail="问题重复：该胜任力问题已存在")

    solution_clue = _normalize_solution_clue(row.get("solution_clue"))
    if has_solution_clue:
        solution_clue = _normalize_solution_clue(payload.solution_clue)

    now = _now()
    if has_question:
        is_compliant, compliance_reason, compliance_checked_at, generated_solution_clue = _evaluate_question_compliance(
            question,
            user_id=int(current_user.get("user_id") or 0),
        )
        if not has_solution_clue:
            solution_clue = generated_solution_clue
        execute(
            """
            UPDATE competency_questions
            SET question = ?, solution_clue = ?, is_compliant = ?, compliance_reason = ?, compliance_checked_at = ?, updated_at = ?
            WHERE id = ? AND workspace_id = ?
            """,
            (question, solution_clue, is_compliant, compliance_reason, compliance_checked_at, now, question_id, ws_id),
        )
    else:
        execute(
            """
            UPDATE competency_questions
            SET solution_clue = ?, updated_at = ?
            WHERE id = ? AND workspace_id = ?
            """,
            (solution_clue, now, question_id, ws_id),
        )

    updated_row = fetch_one(
        """
        SELECT id, question, solution_clue, is_compliant, compliance_reason, compliance_checked_at, created_at, updated_at
        FROM competency_questions
        WHERE id = ? AND workspace_id = ?
        """,
        (question_id, ws_id),
    )
    if not updated_row:
        raise HTTPException(status_code=500, detail="Question updated but not found")
    return _question_row_to_dict(updated_row)


@router.delete("/competency/questions/{question_id}")
def delete_competency_question(question_id: int, workspace_id: int | None = Query(default=None), current_user: dict[str, Any] = Depends(get_current_user)):
    ws_id = resolve_ws(current_user, workspace_id)
    row = fetch_one(
        "SELECT id FROM competency_questions WHERE id = ? AND workspace_id = ?",
        (question_id, ws_id),
    )
    if not row:
        raise HTTPException(status_code=404, detail="Question not found")

    execute("DELETE FROM competency_questions WHERE id = ? AND workspace_id = ?", (question_id, ws_id))
    return {"success": True}


@router.get("/competency/chat/messages", response_model=CompetencyChatMessageListResponse)
def list_competency_chat_messages(workspace_id: int | None = Query(default=None), current_user: dict[str, Any] = Depends(get_current_user)):
    ws_id = resolve_ws(current_user, workspace_id)
    rows = fetch_all(
        "SELECT id, role, content, created_at FROM competency_chat_messages WHERE workspace_id = ? ORDER BY id ASC",
        (ws_id,),
    )
    return {
        "messages": [
            {
                "id": row["id"],
                "role": row["role"],
                "content": row["content"],
                "created_at": row["created_at"],
            }
            for row in rows
        ]
    }


@router.delete("/competency/chat/messages")
def clear_competency_chat_messages(workspace_id: int | None = Query(default=None), current_user: dict[str, Any] = Depends(get_current_user)):
    ws_id = resolve_ws(current_user, workspace_id)
    execute("DELETE FROM competency_chat_messages WHERE workspace_id = ?", (ws_id,))
    return {"success": True}


@router.post("/competency/chat", response_model=CompetencyChatResponse)
def competency_chat(payload: CompetencyChatRequest, workspace_id: int | None = Query(default=None), current_user: dict[str, Any] = Depends(get_current_user)):
    ws_id = resolve_ws(current_user, workspace_id)
    message = (payload.message or "").strip()
    if not message:
        raise HTTPException(status_code=400, detail="Message required")

    ref_ids = payload.referenced_question_ids or []
    if len(ref_ids) != 1:
        raise HTTPException(status_code=400, detail="AI 优化仅支持引用一个胜任力问题")
    ref_row = fetch_one(
        "SELECT id, question, solution_clue, created_at FROM competency_questions WHERE workspace_id = ? AND id = ?",
        (ws_id, ref_ids[0]),
    )
    if not ref_row:
        raise HTTPException(status_code=404, detail="Referenced question not found")

    referenced_question = str(ref_row["question"] or "").strip()
    referenced_solution_clue = _normalize_solution_clue(ref_row.get("solution_clue"))
    refs = [referenced_question] if referenced_question else []
    qid = int(ref_row["id"])

    previous_draft_question = (payload.draft_question or "").strip()
    previous_draft_solution_clue = _normalize_solution_clue(payload.draft_solution_clue)
    draft_type = _normalize_competency_draft_type(payload.draft_type)
    if not draft_type:
        if previous_draft_solution_clue and not previous_draft_question:
            draft_type = "solution_clue"
        elif previous_draft_question:
            draft_type = "question"

    is_confirm = bool(CONFIRM_RE.search(message))

    confirmed_question = None
    draft_question = ""
    draft_solution_clue = ""
    assistant_message = ""

    execute(
        "INSERT INTO competency_chat_messages (workspace_id, role, content, created_at) VALUES (?, 'user', ?, ?)",
        (ws_id, message, _now()),
    )

    if is_confirm:
        now = _now()
        if draft_type == "solution_clue" and previous_draft_solution_clue:
            draft_type = "solution_clue"
            draft_solution_clue = previous_draft_solution_clue
            execute(
                """
                UPDATE competency_questions
                SET solution_clue = ?, updated_at = ?
                WHERE id = ? AND workspace_id = ?
                """,
                (draft_solution_clue, now, qid, ws_id),
            )
            updated_row = fetch_one(
                """
                SELECT id, question, solution_clue, is_compliant, compliance_reason, compliance_checked_at, created_at, updated_at
                FROM competency_questions
                WHERE id = ? AND workspace_id = ?
                """,
                (qid, ws_id),
            )
            if updated_row:
                confirmed_question = _question_row_to_dict(updated_row)
            assistant_message = (
                "【优化后解决线索】\n"
                f"{draft_solution_clue}\n\n"
                "【交互确认】\n已按你的确认更新到问题集合。是否还需要继续优化？"
            )
        elif previous_draft_question:
            draft_type = "question"
            draft_question = _normalize_question(previous_draft_question, refs)
            duplicate = _find_duplicate_question(ws_id, draft_question, exclude_id=qid)
            if duplicate:
                assistant_message = "该胜任力问题已存在于集合，未重复写入。你可以继续优化或直接引用已有问题。"
            else:
                is_compliant, compliance_reason, compliance_checked_at, solution_clue = _evaluate_question_compliance(
                    draft_question,
                    user_id=int(current_user.get("user_id") or 0),
                )
                execute(
                    """
                    UPDATE competency_questions
                    SET question = ?, solution_clue = ?, is_compliant = ?, compliance_reason = ?, compliance_checked_at = ?, updated_at = ?
                    WHERE id = ? AND workspace_id = ?
                    """,
                    (draft_question, solution_clue, is_compliant, compliance_reason, compliance_checked_at, now, qid, ws_id),
                )
                updated_row = fetch_one(
                    """
                    SELECT id, question, solution_clue, is_compliant, compliance_reason, compliance_checked_at, created_at, updated_at
                    FROM competency_questions
                    WHERE id = ? AND workspace_id = ?
                    """,
                    (qid, ws_id),
                )
                if updated_row:
                    confirmed_question = _question_row_to_dict(updated_row)
                assistant_message = (
                    "【优化后胜任力问题】\n"
                    f"{draft_question}\n\n"
                    "【交互确认】\n已按你的确认更新到问题集合。你还想继续优化哪个维度（指标/数据来源/阈值）？"
                )
        else:
            assistant_message = "当前没有可确认的优化草案，请先让 AI 生成优化内容。"
    else:
        try:
            llm_draft_type, llm_draft_question, llm_draft_solution_clue, llm_reply = _call_competency_llm(
                user_id=int(current_user.get("user_id") or 0),
                referenced_question=referenced_question,
                referenced_solution_clue=referenced_solution_clue,
                user_message=message,
                previous_draft_question=previous_draft_question,
                previous_draft_solution_clue=previous_draft_solution_clue,
            )
        except Exception as exc:
            raise HTTPException(status_code=502, detail=f"LLM competency optimize failed: {exc}") from exc

        draft_type = llm_draft_type
        if draft_type == "solution_clue":
            draft_solution_clue = _normalize_solution_clue(llm_draft_solution_clue)
        else:
            draft_question = _normalize_question(llm_draft_question, refs)
        assistant_message = llm_reply

    execute(
        "INSERT INTO competency_chat_messages (workspace_id, role, content, created_at) VALUES (?, 'assistant', ?, ?)",
        (ws_id, assistant_message, _now()),
    )

    questions = _get_questions(ws_id)
    return {
        "assistant_message": assistant_message,
        "draft_question": draft_question,
        "draft_solution_clue": draft_solution_clue,
        "draft_type": draft_type,
        "confirmed_question": confirmed_question,
        "questions": questions,
    }


@router.post("/competency/chat/stream")
def competency_chat_stream(payload: CompetencyChatRequest, workspace_id: int | None = Query(default=None), current_user: dict[str, Any] = Depends(get_current_user)):
    ws_id = resolve_ws(current_user, workspace_id)
    message = (payload.message or "").strip()
    if not message:
        raise HTTPException(status_code=400, detail="Message required")

    ref_ids = payload.referenced_question_ids or []
    if len(ref_ids) != 1:
        raise HTTPException(status_code=400, detail="AI 优化仅支持引用一个胜任力问题")
    ref_row = fetch_one(
        "SELECT id, question, solution_clue, created_at FROM competency_questions WHERE workspace_id = ? AND id = ?",
        (ws_id, ref_ids[0]),
    )
    if not ref_row:
        raise HTTPException(status_code=404, detail="Referenced question not found")

    referenced_question = str(ref_row["question"] or "").strip()
    referenced_solution_clue = _normalize_solution_clue(ref_row.get("solution_clue"))
    refs = [referenced_question] if referenced_question else []
    qid = int(ref_row["id"])
    previous_draft_question = (payload.draft_question or "").strip()
    previous_draft_solution_clue = _normalize_solution_clue(payload.draft_solution_clue)
    draft_type = _normalize_competency_draft_type(payload.draft_type)
    if not draft_type:
        if previous_draft_solution_clue and not previous_draft_question:
            draft_type = "solution_clue"
        elif previous_draft_question:
            draft_type = "question"
    is_confirm = bool(CONFIRM_RE.search(message))

    def _event(event: str, data: Any) -> str:
        return json.dumps({"event": event, "data": data}, ensure_ascii=False) + "\n"

    def _stream():
        # Persist user message first so history is complete even if downstream fails.
        execute(
            "INSERT INTO competency_chat_messages (workspace_id, role, content, created_at) VALUES (?, 'user', ?, ?)",
            (ws_id, message, _now()),
        )

        try:
            confirmed_question = None
            draft_question = ""
            draft_solution_clue = ""
            assistant_message = ""
            stream_draft_type = draft_type

            # Confirm step: no need to ask LLM again; perform direct confirm/update.
            if is_confirm:
                now = _now()
                if stream_draft_type == "solution_clue" and previous_draft_solution_clue:
                    stream_draft_type = "solution_clue"
                    draft_solution_clue = previous_draft_solution_clue
                    execute(
                        """
                        UPDATE competency_questions
                        SET solution_clue = ?, updated_at = ?
                        WHERE id = ? AND workspace_id = ?
                        """,
                        (draft_solution_clue, now, qid, ws_id),
                    )
                    updated_row = fetch_one(
                        """
                        SELECT id, question, solution_clue, is_compliant, compliance_reason, compliance_checked_at, created_at, updated_at
                        FROM competency_questions
                        WHERE id = ? AND workspace_id = ?
                        """,
                        (qid, ws_id),
                    )
                    if updated_row:
                        confirmed_question = _question_row_to_dict(updated_row)
                    assistant_message = (
                        "【优化后解决线索】\n"
                        f"{draft_solution_clue}\n\n"
                        "【交互确认】\n已按你的确认更新到问题集合。是否还需要继续优化？"
                    )
                elif previous_draft_question:
                    stream_draft_type = "question"
                    draft_question = _normalize_question(previous_draft_question, refs)
                    duplicate = _find_duplicate_question(ws_id, draft_question, exclude_id=qid)
                    if duplicate:
                        assistant_message = "该胜任力问题已存在于集合，未重复写入。你可以继续优化或直接引用已有问题。"
                    else:
                        is_compliant, compliance_reason, compliance_checked_at, solution_clue = _evaluate_question_compliance(
                            draft_question,
                            user_id=int(current_user.get("user_id") or 0),
                        )
                        execute(
                            """
                            UPDATE competency_questions
                            SET question = ?, solution_clue = ?, is_compliant = ?, compliance_reason = ?, compliance_checked_at = ?, updated_at = ?
                            WHERE id = ? AND workspace_id = ?
                            """,
                            (draft_question, solution_clue, is_compliant, compliance_reason, compliance_checked_at, now, qid, ws_id),
                        )
                        updated_row = fetch_one(
                            """
                            SELECT id, question, solution_clue, is_compliant, compliance_reason, compliance_checked_at, created_at, updated_at
                            FROM competency_questions
                            WHERE id = ? AND workspace_id = ?
                            """,
                            (qid, ws_id),
                        )
                        if updated_row:
                            confirmed_question = _question_row_to_dict(updated_row)
                        assistant_message = (
                            "【优化后胜任力问题】\n"
                            f"{draft_question}\n\n"
                            "【交互确认】\n已按你的确认更新到问题集合。你还想继续优化哪个维度（指标/数据来源/阈值）？"
                        )
                else:
                    stream_draft_type = ""
                    assistant_message = "当前没有可确认的优化草案，请先让 AI 生成优化内容。"
                yield _event("assistant_delta", assistant_message)
            else:
                llm_config = _require_current_llm_config(int(current_user.get("user_id") or 0))

                user_prompt = (
                    f"唯一引用的胜任力问题：\n{referenced_question}\n\n"
                    f"当前解决线索（可能为空）：\n{referenced_solution_clue or '无'}\n\n"
                    f"用户本轮输入：\n{message}\n\n"
                    f"上一轮问题草案（可能为空）：\n{previous_draft_question or '无'}\n\n"
                    f"上一轮解决线索草案（可能为空）：\n{previous_draft_solution_clue or '无'}\n\n"
                    "请按指定文本结构回复。"
                )
                body = {
                    "model": llm_config["model_name"],
                    "messages": [
                        {"role": "system", "content": COMPETENCY_OPTIMIZE_STREAM_SYSTEM_PROMPT.strip()},
                        {"role": "user", "content": user_prompt},
                    ],
                    "temperature": 0.3,
                    "max_tokens": 1400,
                    "stream": True,
                }
                url = f"{llm_config['base_url'].rstrip('/')}/chat/completions"
                headers = {
                    "Authorization": f"Bearer {llm_config['api_key']}",
                    "Content-Type": "application/json",
                }

                chunks: list[str] = []
                with httpx.Client(timeout=120.0) as client:
                    with client.stream("POST", url, headers=headers, json=body) as resp:
                        if resp.status_code >= 400:
                            raise RuntimeError(f"LLM stream request failed: {resp.status_code}")
                        for raw_line in resp.iter_lines():
                            line = str(raw_line or "").strip()
                            if not line:
                                continue
                            if line.startswith("data:"):
                                line = line[5:].strip()
                            if not line:
                                continue
                            if line == "[DONE]":
                                break
                            try:
                                obj = json.loads(line)
                            except Exception:
                                continue
                            delta = _extract_stream_delta_content(obj)
                            if not delta:
                                continue
                            chunks.append(delta)
                            yield _event("assistant_delta", delta)

                assistant_message = "".join(chunks).strip()
                if not assistant_message:
                    raise RuntimeError("LLM streamed empty content")
                extracted_type, extracted_question, extracted_solution_clue = _extract_competency_draft_from_reply(assistant_message)
                stream_draft_type = _normalize_competency_draft_type(extracted_type) or "question"
                if stream_draft_type == "solution_clue":
                    draft_solution_clue = _normalize_solution_clue(extracted_solution_clue)
                    if not draft_solution_clue:
                        draft_solution_clue = _normalize_solution_clue(assistant_message)
                else:
                    if not extracted_question:
                        extracted_question = _normalize_question(assistant_message, refs)
                    draft_question = _normalize_question(extracted_question, refs)

            execute(
                "INSERT INTO competency_chat_messages (workspace_id, role, content, created_at) VALUES (?, 'assistant', ?, ?)",
                (ws_id, assistant_message, _now()),
            )

            questions = _get_questions(ws_id)
            yield _event(
                "final",
                {
                    "assistant_message": assistant_message,
                    "draft_question": draft_question,
                    "draft_solution_clue": draft_solution_clue,
                    "draft_type": stream_draft_type,
                    "confirmed_question": confirmed_question,
                    "questions": questions,
                },
            )
        except Exception as exc:
            yield _event("error", {"detail": f"LLM competency stream failed: {exc}"})

    return StreamingResponse(_stream(), media_type="application/x-ndjson")


@router.get("/planning/state", response_model=PlanningStateResponse)
def get_planning_state(workspace_id: int | None = Query(default=None), current_user: dict[str, Any] = Depends(get_current_user)):
    ws_id = resolve_ws(current_user, workspace_id)
    row = fetch_one("SELECT * FROM planning_state WHERE workspace_id = ?", (ws_id,))
    if not row:
        return {
            "selected_tables": [],
            "selected_file_ids": [],
            "concept_nodes": [],
            "concept_graph": {},
            "updated_at": "",
        }

    return {
        "selected_tables": _json_loads(row["selected_tables"], []),
        "selected_file_ids": _json_loads(row["selected_file_ids"], []),
        "concept_nodes": _json_loads(row["concept_nodes"], []),
        "concept_graph": _json_loads(row.get("concept_graph"), {}),
        "updated_at": row["updated_at"],
    }


@router.put("/planning/state", response_model=PlanningStateResponse)
def update_planning_state(payload: PlanningStatePayload, workspace_id: int | None = Query(default=None), current_user: dict[str, Any] = Depends(get_current_user)):
    ws_id = resolve_ws(current_user, workspace_id)
    selected_tables = payload.selected_tables or []
    selected_file_ids = payload.selected_file_ids or []
    concept_nodes = payload.concept_nodes or []
    concept_graph = payload.concept_graph or {}
    _save_planning_state(ws_id, selected_tables, selected_file_ids, concept_nodes, concept_graph=concept_graph)

    row = fetch_one("SELECT updated_at FROM planning_state WHERE workspace_id = ?", (ws_id,))
    return {
        "selected_tables": selected_tables,
        "selected_file_ids": selected_file_ids,
        "concept_nodes": concept_nodes,
        "concept_graph": concept_graph,
        "updated_at": row["updated_at"] if row else _now(),
    }


@router.get("/planning/chat/messages", response_model=PlanningChatMessageListResponse)
def list_planning_chat_messages(workspace_id: int | None = Query(default=None), current_user: dict[str, Any] = Depends(get_current_user)):
    ws_id = resolve_ws(current_user, workspace_id)
    rows = fetch_all(
        "SELECT id, role, content, created_at FROM planning_chat_messages WHERE workspace_id = ? ORDER BY id ASC",
        (ws_id,),
    )
    return {
        "messages": [
            {
                "id": row["id"],
                "role": row["role"],
                "content": row["content"],
                "created_at": row["created_at"],
            }
            for row in rows
        ]
    }


@router.delete("/planning/chat/messages")
def clear_planning_chat_messages(workspace_id: int | None = Query(default=None), current_user: dict[str, Any] = Depends(get_current_user)):
    ws_id = resolve_ws(current_user, workspace_id)
    execute("DELETE FROM planning_chat_messages WHERE workspace_id = ?", (ws_id,))
    return {"success": True}


@router.get("/planning/history-sql/config")
def get_history_sql_config(workspace_id: int | None = Query(default=None), current_user: dict[str, Any] = Depends(get_current_user)):
    ws_id = resolve_ws(current_user, workspace_id)
    row = _load_history_sql_config(ws_id)
    if not row:
        return {
            "configured": False,
            "connection_id": 0,
            "table_name": "",
            "sql_column": "",
            "updated_at": "",
            "table_exists": False,
            "sql_column_exists": False,
            "connection": None,
        }

    connection_id = _safe_int(row.get("connection_id"), 0)
    table_name = _to_text(row.get("table_name"))
    sql_column = _to_text(row.get("sql_column"))
    updated_at = _to_text(row.get("updated_at"))
    table_exists = False
    sql_column_exists = False
    connection_payload = None
    error = ""

    if connection_id > 0:
        try:
            conn_row = _get_workspace_connection(ws_id, connection_id)
            connection_payload = {
                "id": connection_id,
                "db_type": _to_text(conn_row.get("db_type")),
                "host": _to_text(conn_row.get("host")),
                "port": _safe_int(conn_row.get("port"), 0),
                "username": _to_text(conn_row.get("username")),
                "database": _to_text(conn_row.get("database_name")),
            }
            existing_tables = _external_list_tables(conn_row)
            existing_table_keys = {_normalize_lookup_key(name) for name in existing_tables}
            table_exists = bool(table_name and _normalize_lookup_key(table_name) in existing_table_keys)
            if table_exists and sql_column:
                columns = _get_external_table_columns(conn_row, table_name)
                sql_column_exists = any(_to_text(item.get("name")).lower() == sql_column.lower() for item in columns)
        except HTTPException as exc:
            error = _to_text(exc.detail) or "配置的数据库连接不存在"
            if int(getattr(exc, "status_code", 0) or 0) == 404:
                _clear_history_sql_config(ws_id)
                return {
                    "configured": False,
                    "connection_id": 0,
                    "table_name": "",
                    "sql_column": "",
                    "updated_at": "",
                    "table_exists": False,
                    "sql_column_exists": False,
                    "connection": None,
                    "error": error,
                }

    return {
        "configured": True,
        "connection_id": connection_id,
        "table_name": table_name,
        "sql_column": sql_column,
        "updated_at": updated_at,
        "table_exists": table_exists,
        "sql_column_exists": sql_column_exists,
        "connection": connection_payload,
        "error": error,
    }


@router.get("/planning/history-sql/tables")
def list_history_sql_tables(
    connection_id: int = Query(..., ge=1),
    workspace_id: int | None = Query(default=None),
    current_user: dict[str, Any] = Depends(get_current_user),
):
    ws_id = resolve_ws(current_user, workspace_id)
    conn_row = _get_workspace_connection(ws_id, connection_id)
    tables = sorted(list(_external_list_tables(conn_row)))
    return {
        "connection_id": connection_id,
        "tables": tables,
        "db_type": _to_text(conn_row.get("db_type")),
        "database": _to_text(conn_row.get("database_name")),
    }


@router.put("/planning/history-sql/config")
def save_history_sql_config(payload: dict[str, Any], workspace_id: int | None = Query(default=None), current_user: dict[str, Any] = Depends(get_current_user)):
    ws_id = resolve_ws(current_user, workspace_id)
    connection_id = _safe_int(payload.get("connection_id"), 0)
    table_name = _to_text(payload.get("table_name"))
    sql_column = _to_text(payload.get("sql_column"))
    if connection_id <= 0:
        raise HTTPException(status_code=400, detail="请选择数据库连接")
    if not table_name:
        raise HTTPException(status_code=400, detail="请选择历史SQL数据表")

    conn_row = _get_workspace_connection(ws_id, connection_id)
    existing_tables = _external_list_tables(conn_row)
    existing_table_keys = {_normalize_lookup_key(name) for name in existing_tables}
    if _normalize_lookup_key(table_name) not in existing_table_keys:
        raise HTTPException(status_code=400, detail="目标数据库中不存在该表")

    columns = _get_external_table_columns(conn_row, table_name)
    if not columns:
        raise HTTPException(status_code=400, detail="目标表没有可用字段")
    available_column_names = {_to_text(item.get("name")).lower() for item in columns if _to_text(item.get("name"))}
    if sql_column and sql_column.lower() not in available_column_names:
        raise HTTPException(status_code=400, detail="指定的SQL语句字段不存在")
    if not sql_column:
        sql_column = _detect_history_sql_column(columns)
    if not sql_column:
        raise HTTPException(status_code=400, detail="未检测到可用于SQL语句的字段，请手动指定")

    now = _now()
    execute(
        """
        INSERT INTO history_sql_config_ws (workspace_id, connection_id, table_name, sql_column, updated_at)
        VALUES (?, ?, ?, ?, ?)
        ON CONFLICT (workspace_id)
        DO UPDATE SET connection_id = EXCLUDED.connection_id,
                      table_name = EXCLUDED.table_name,
                      sql_column = EXCLUDED.sql_column,
                      updated_at = EXCLUDED.updated_at
        """,
        (ws_id, connection_id, table_name, sql_column, now),
    )

    return {
        "configured": True,
        "connection_id": connection_id,
        "table_name": table_name,
        "sql_column": sql_column,
        "updated_at": now,
        "connection": {
            "id": connection_id,
            "db_type": _to_text(conn_row.get("db_type")),
            "host": _to_text(conn_row.get("host")),
            "port": _safe_int(conn_row.get("port"), 0),
            "username": _to_text(conn_row.get("username")),
            "database": _to_text(conn_row.get("database_name")),
        },
    }


@router.post("/planning/history-sql/stats")
def get_history_sql_stats(payload: dict[str, Any], workspace_id: int | None = Query(default=None), current_user: dict[str, Any] = Depends(get_current_user)):
    ws_id = resolve_ws(current_user, workspace_id)
    selected_tables = _normalize_str_list(payload.get("selected_tables"))
    context = _collect_history_sql_context(ws_id, selected_tables, limit=120)
    return {
        "configured": bool(context.get("configured")),
        "connection_id": _safe_int(context.get("connection_id"), 0),
        "table_name": _to_text(context.get("table_name")),
        "sql_column": _to_text(context.get("sql_column")),
        "total_query_count": _safe_int(context.get("total_query_count"), 0),
        "matched_query_count": _safe_int(context.get("matched_query_count"), 0),
        "selected_table_count": len(selected_tables),
        "sample_queries": context.get("queries", [])[:20] if isinstance(context.get("queries"), list) else [],
        "updated_at": _to_text(context.get("updated_at")),
        "error": _to_text(context.get("error")),
    }


@router.post("/planning/chat/stream")
def planning_chat_stream(payload: PlanningChatRequest, workspace_id: int | None = Query(default=None), current_user: dict[str, Any] = Depends(get_current_user)):
    ws_id = resolve_ws(current_user, workspace_id)
    message = (payload.message or "").strip()
    if not message:
        raise HTTPException(status_code=400, detail="Message required")

    state_row = fetch_one("SELECT * FROM planning_state WHERE workspace_id = ?", (ws_id,))
    current_tables = _json_loads(state_row["selected_tables"], []) if state_row else []
    current_file_ids = _json_loads(state_row["selected_file_ids"], []) if state_row else []
    current_graph = _json_loads(state_row.get("concept_graph"), {}) if state_row else {}

    questions = _get_questions(ws_id)
    available_tables = list_workspace_tables(ws_id)
    table_fields_map = _load_available_table_field_names(ws_id, available_tables)
    files = _get_files_for_workspace(ws_id)
    existing_file_ids = {int(item["id"]) for item in files}
    available_table_set = {str(table) for table in available_tables}

    user_prompt = _build_planning_user_prompt(
        competency_questions=questions,
        message=message,
        current_tables=current_tables,
        current_file_ids=current_file_ids,
        available_tables=available_tables,
        files=files,
        table_fields_map=table_fields_map,
        output_instruction="选表时请同时依据表名与字段名进行语义匹配。请按固定结构直接回复。",
    )

    def _event(event: str, data: Any) -> str:
        return json.dumps({"event": event, "data": data}, ensure_ascii=False) + "\n"

    def _stream():
        execute(
            "INSERT INTO planning_chat_messages (workspace_id, role, content, created_at) VALUES (?, 'user', ?, ?)",
            (ws_id, message, _now()),
        )

        try:
            llm_config = _require_current_llm_config(int(current_user.get("user_id") or 0))

            body = {
                "model": llm_config["model_name"],
                "messages": [
                    {"role": "system", "content": PLANNING_OPTIMIZE_STREAM_SYSTEM_PROMPT.strip()},
                    {"role": "user", "content": user_prompt},
                ],
                "temperature": 0.3,
                "max_tokens": 1600,
                "stream": True,
            }
            url = f"{llm_config['base_url'].rstrip('/')}/chat/completions"
            headers = {
                "Authorization": f"Bearer {llm_config['api_key']}",
                "Content-Type": "application/json",
            }

            chunks: list[str] = []
            with httpx.Client(timeout=120.0) as client:
                with client.stream("POST", url, headers=headers, json=body) as resp:
                    if resp.status_code >= 400:
                        raise RuntimeError(f"LLM stream request failed: {resp.status_code}")
                    for raw_line in resp.iter_lines():
                        line = str(raw_line or "").strip()
                        if not line:
                            continue
                        if line.startswith("data:"):
                            line = line[5:].strip()
                        if not line:
                            continue
                        if line == "[DONE]":
                            break
                        try:
                            obj = json.loads(line)
                        except Exception:
                            continue
                        delta = _extract_stream_delta_content(obj)
                        if not delta:
                            continue
                        chunks.append(delta)
                        yield _event("assistant_delta", delta)

            raw_assistant_message = "".join(chunks).strip()
            if not raw_assistant_message:
                raise RuntimeError("LLM streamed empty content")

            sections = _extract_planning_sections(raw_assistant_message)
            table_block = sections.get("相关联的结构化数据", "")
            file_block = sections.get("相关联的非结构化数据", "")

            parsed_tables, explicit_table_empty = _parse_tables_from_reply(table_block, available_tables)
            parsed_file_ids, explicit_file_empty = _parse_file_ids_from_reply(file_block, files)

            next_tables = parsed_tables if (parsed_tables or explicit_table_empty) else list(current_tables)
            next_file_ids = parsed_file_ids if (parsed_file_ids or explicit_file_empty) else list(current_file_ids)

            next_tables = [table for table in next_tables if table in available_table_set]
            next_file_ids = [fid for fid in next_file_ids if fid in existing_file_ids]

            selected_files = [item for item in files if int(item["id"]) in set(next_file_ids)]
            concept_nodes = _derive_concept_nodes(next_tables, selected_files)

            question_lines = [
                _to_text(item.get("question"))
                for item in _normalize_competency_context_items(questions)
                if _to_text(item.get("question"))
            ]
            assistant_message = _format_planning_reply(
                raw_reply=raw_assistant_message,
                questions=question_lines,
                selected_tables=next_tables,
                selected_files=selected_files,
                available_tables=available_tables,
                available_files=files,
            )

            _save_planning_state(
                ws_id,
                next_tables,
                next_file_ids,
                concept_nodes,
                concept_graph=current_graph,
            )
            execute(
                "INSERT INTO planning_chat_messages (workspace_id, role, content, created_at) VALUES (?, 'assistant', ?, ?)",
                (ws_id, assistant_message, _now()),
            )

            yield _event(
                "final",
                {
                    "assistant_message": assistant_message,
                    "selected_tables": next_tables,
                    "selected_file_ids": next_file_ids,
                    "concept_nodes": concept_nodes,
                    "concept_graph": current_graph,
                },
            )
        except Exception as exc:
            yield _event("error", {"detail": f"LLM planning stream failed: {exc}"})

    return StreamingResponse(_stream(), media_type="application/x-ndjson")


@router.post("/planning/chat", response_model=PlanningChatResponse)
def planning_chat(payload: PlanningChatRequest, workspace_id: int | None = Query(default=None), current_user: dict[str, Any] = Depends(get_current_user)):
    ws_id = resolve_ws(current_user, workspace_id)
    message = (payload.message or "").strip()
    if not message:
        raise HTTPException(status_code=400, detail="Message required")

    state_row = fetch_one("SELECT * FROM planning_state WHERE workspace_id = ?", (ws_id,))
    current_tables = _json_loads(state_row["selected_tables"], []) if state_row else []
    current_file_ids = _json_loads(state_row["selected_file_ids"], []) if state_row else []
    current_graph = _json_loads(state_row.get("concept_graph"), {}) if state_row else {}

    questions = _get_questions(ws_id)
    available_tables = list_workspace_tables(ws_id)
    table_fields_map = _load_available_table_field_names(ws_id, available_tables)
    files = _get_files_for_workspace(ws_id)
    existing_file_ids = {int(item["id"]) for item in files}
    available_table_set = {str(table) for table in available_tables}

    try:
        assistant_message, llm_tables, llm_file_ids, llm_nodes = _call_planning_llm(
            user_id=int(current_user.get("user_id") or 0),
            message=message,
            competency_questions=questions,
            current_tables=current_tables,
            current_file_ids=current_file_ids,
            available_tables=available_tables,
            files=files,
            table_fields_map=table_fields_map,
        )
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"LLM planning optimize failed: {exc}") from exc

    next_tables = [table for table in llm_tables if table in available_table_set]
    next_file_ids = [fid for fid in llm_file_ids if fid in existing_file_ids]

    selected_files = [item for item in files if item["id"] in set(next_file_ids)]
    concept_nodes = llm_nodes or _derive_concept_nodes(next_tables, selected_files)
    question_lines = [str(item.get("question") or "").strip() for item in questions]
    question_lines = [line for line in question_lines if line]
    assistant_message = _format_planning_reply(
        raw_reply=assistant_message,
        questions=question_lines,
        selected_tables=next_tables,
        selected_files=selected_files,
        available_tables=available_tables,
        available_files=files,
    )

    _save_planning_state(ws_id, next_tables, next_file_ids, concept_nodes, concept_graph=current_graph)

    execute(
        "INSERT INTO planning_chat_messages (workspace_id, role, content, created_at) VALUES (?, 'user', ?, ?)",
        (ws_id, message, _now()),
    )
    execute(
        "INSERT INTO planning_chat_messages (workspace_id, role, content, created_at) VALUES (?, 'assistant', ?, ?)",
        (ws_id, assistant_message, _now()),
    )

    return {
        "assistant_message": assistant_message,
        "selected_tables": next_tables,
        "selected_file_ids": next_file_ids,
        "concept_nodes": concept_nodes,
        "concept_graph": current_graph,
    }


@router.post("/planning/concept-nodes")
def generate_concept_nodes(payload: ConceptNodesRequest, workspace_id: int | None = Query(default=None), current_user: dict[str, Any] = Depends(get_current_user)):
    ws_id = resolve_ws(current_user, workspace_id)
    files = _get_files_for_workspace(ws_id)

    selected_tables = payload.selected_tables or []
    selected_file_ids = payload.selected_file_ids or []
    selected_files = [item for item in files if item["id"] in set(selected_file_ids)]

    nodes = payload.concept_nodes or _derive_concept_nodes(selected_tables, selected_files)
    normalized_nodes = [str(node).strip() for node in nodes if str(node).strip()]

    _save_planning_state(
        ws_id,
        selected_tables,
        selected_file_ids,
        normalized_nodes,
        concept_graph={},
    )
    return {"concept_nodes": normalized_nodes, "concept_graph": {}}


@router.post("/planning/build-ontology")
def build_ontology_from_planning(
    payload: ConceptNodesRequest,
    workspace_id: int | None = Query(default=None),
    current_user: dict[str, Any] = Depends(get_current_user),
):
    ws_id = resolve_ws(current_user, workspace_id)
    selected_tables = _normalize_str_list(payload.selected_tables or [])
    selected_file_ids = [int(fid) for fid in (payload.selected_file_ids or []) if str(fid).strip().isdigit()]
    if not selected_tables and not selected_file_ids:
        raise HTTPException(status_code=400, detail="请至少选择结构化数据表或非结构化文档")

    try:
        connection_id = int(payload.connection_id or 0)
    except Exception:
        connection_id = 0
    table_connection_ids = _normalize_table_connection_ids(payload.table_connection_ids)

    draft = _prepare_ontology_execution_draft(
        ws_id,
        selected_tables,
        selected_file_ids,
        user_id=int(current_user.get("user_id") or 0),
        connection_id=connection_id if connection_id > 0 else None,
        table_connection_ids=table_connection_ids,
    )
    draft = _ensure_draft_structured_fk_relations(
        ws_id,
        draft,
        selected_tables=selected_tables,
        connection_id=connection_id if connection_id > 0 else None,
        table_connection_ids=table_connection_ids,
    )
    records_by_table: dict[str, list[dict[str, Any]]] = {
        UNSTRUCTURED_DATA_ENTITY_CORE_TABLE: [],
        UNSTRUCTURED_DATA_EVENTS_TABLE: [],
        UNSTRUCTURED_DATA_ACTIONS_TABLE: [],
        UNSTRUCTURED_DATA_LOGIC_TABLE: [],
    }
    if selected_file_ids:
        selected_file_id_set = {int(fid) for fid in selected_file_ids}
        all_files = _get_files_for_workspace(ws_id)
        selected_files = [
            item
            for item in all_files
            if int(item.get("id") or 0) in selected_file_id_set
        ]
        raw_records_by_kind = _collect_unstructured_storage_records(
            ws_id,
            draft,
            selected_files,
            user_id=int(current_user.get("user_id") or 0),
            model_version_key="",
        )
        records_by_table = {
            UNSTRUCTURED_DATA_ENTITY_CORE_TABLE: raw_records_by_kind.get("entities", []),
            UNSTRUCTURED_DATA_EVENTS_TABLE: raw_records_by_kind.get("events", []),
            UNSTRUCTURED_DATA_ACTIONS_TABLE: raw_records_by_kind.get("actions", []),
            UNSTRUCTURED_DATA_LOGIC_TABLE: raw_records_by_kind.get("logic", []),
        }
        draft, removed_event_types, removed_event_relations = _filter_execution_draft_events_by_records(
            draft,
            records_by_table.get(UNSTRUCTURED_DATA_EVENTS_TABLE, []),
            prune_when_no_records=True,
        )
        if removed_event_types > 0 or removed_event_relations > 0:
            logger.warning(
                "build_ontology_from_planning: prune draft events by instance workspace_id=%s removed_types=%s removed_relations=%s",
                ws_id,
                removed_event_types,
                removed_event_relations,
            )
        draft, removed_action_types, removed_action_relations = _filter_execution_draft_actions_by_records(
            draft,
            records_by_table.get(UNSTRUCTURED_DATA_ACTIONS_TABLE, []),
            prune_when_no_records=True,
        )
        if removed_action_types > 0 or removed_action_relations > 0:
            logger.warning(
                "build_ontology_from_planning: prune draft actions by instance workspace_id=%s removed_types=%s removed_relations=%s",
                ws_id,
                removed_action_types,
                removed_action_relations,
            )
    model_from_draft = _build_model_from_execution_draft(draft)
    if selected_file_ids:
        model_from_draft, dropped_event_entities, dropped_event_relations = _filter_model_graph_events_by_records(
            model_from_draft,
            records_by_table.get(UNSTRUCTURED_DATA_EVENTS_TABLE, []),
            prune_when_no_records=True,
        )
        if dropped_event_entities > 0 or dropped_event_relations > 0:
            logger.warning(
                "build_ontology_from_planning: prune event nodes by instance workspace_id=%s dropped_entities=%s dropped_relations=%s",
                ws_id,
                dropped_event_entities,
                dropped_event_relations,
            )
        model_from_draft, dropped_action_entities, dropped_action_relations = _filter_model_graph_actions_by_records(
            model_from_draft,
            records_by_table.get(UNSTRUCTURED_DATA_ACTIONS_TABLE, []),
            prune_when_no_records=True,
        )
        if dropped_action_entities > 0 or dropped_action_relations > 0:
            logger.warning(
                "build_ontology_from_planning: prune action nodes by instance workspace_id=%s dropped_entities=%s dropped_relations=%s",
                ws_id,
                dropped_action_entities,
                dropped_action_relations,
            )
        model_from_draft = _augment_model_graph_with_logic_records(
            model_from_draft,
            records_by_table.get(UNSTRUCTURED_DATA_LOGIC_TABLE, []),
        )
        model_from_draft = _augment_model_graph_with_action_event_records(
            model_from_draft,
            records_by_table.get(UNSTRUCTURED_DATA_ACTIONS_TABLE, []),
            records_by_table.get(UNSTRUCTURED_DATA_EVENTS_TABLE, []),
        )
    entities = model_from_draft.get("entities", []) if isinstance(model_from_draft.get("entities"), list) else []
    relations = model_from_draft.get("relations", []) if isinstance(model_from_draft.get("relations"), list) else []
    if not entities:
        raise HTTPException(status_code=400, detail="未提取到可建模实体")

    model_data = {
        "entities": entities,
        "relations": relations,
        "source_mapping": {
            "selected_tables": selected_tables,
            "selected_file_ids": selected_file_ids,
            "table_sources": draft.get("table_sources", []),
            "selected_files": draft.get("selected_files", []),
            "history_sql_context": draft.get("history_sql_context", {}),
        },
        "ontology_execution_json": {
            "entity_types": draft.get("entity_types", []),
            "relations": draft.get("relations", []),
            "structured_relations": draft.get("structured_relations", []),
        },
    }
    model_data = ensure_model_with_ttl(model_data, filename_prefix="planning_ontology")
    now = _now()
    model_id = execute(
        "INSERT INTO ontology_models (workspace_id, name, data, created_at, updated_at) VALUES (?, ?, ?, ?, ?) RETURNING id",
        (
            ws_id,
            f"planning-{int(datetime.utcnow().timestamp())}",
            json.dumps(model_data, ensure_ascii=False),
            now,
            now,
        ),
    )

    _save_planning_state(
        ws_id,
        selected_tables,
        selected_file_ids,
        _normalize_nodes(
            [
                _to_text(item.get("entity_type_zh")) or _to_text(item.get("entity_type"))
                for item in (draft.get("entity_types") if isinstance(draft.get("entity_types"), list) else [])
                if isinstance(item, dict)
            ]
        ),
        concept_graph={},
    )

    return {
        "id": model_id,
        "data": model_data,
        "concept_graph": {},
        "created_at": now,
        "updated_at": now,
    }


@router.post("/planning/modeling/draft")
def create_modeling_draft(payload: dict[str, Any], workspace_id: int | None = Query(default=None), current_user: dict[str, Any] = Depends(get_current_user)):
    ws_id = resolve_ws(current_user, workspace_id)
    selected_tables = _normalize_str_list(payload.get("selected_tables"))
    try:
        connection_id = int(payload.get("connection_id") or 0)
    except Exception:
        connection_id = 0
    table_connection_ids = _normalize_table_connection_ids(payload.get("table_connection_ids"))
    selected_file_ids_raw = payload.get("selected_file_ids") if isinstance(payload.get("selected_file_ids"), list) else []
    selected_file_ids: list[int] = []
    for item in selected_file_ids_raw:
        try:
            selected_file_ids.append(int(item))
        except Exception:
            continue

    if not selected_tables and not selected_file_ids:
        raise HTTPException(status_code=400, detail="请至少选择结构化数据表或非结构化文档")

    draft = _prepare_ontology_execution_draft(
        ws_id,
        selected_tables,
        selected_file_ids,
        user_id=int(current_user.get("user_id") or 0),
        connection_id=connection_id if connection_id > 0 else None,
        table_connection_ids=table_connection_ids,
    )
    connections = fetch_all(
        """
        SELECT id, db_type, host, port, username, database_name, created_at
        FROM db_connections
        WHERE workspace_id = ?
        ORDER BY id DESC
        """,
        (ws_id,),
    )
    return {
        "draft": draft,
        "connections": [
            {
                "id": int(row["id"]),
                "db_type": _to_text(row.get("db_type")),
                "host": _to_text(row.get("host")),
                "port": int(row.get("port") or 0),
                "username": _to_text(row.get("username")),
                "database": _to_text(row.get("database_name")),
                "created_at": _to_text(row.get("created_at")),
            }
            for row in connections
        ],
    }


@router.post("/planning/modeling/table-existence")
def check_modeling_table_existence(payload: dict[str, Any], workspace_id: int | None = Query(default=None), current_user: dict[str, Any] = Depends(get_current_user)):
    ws_id = resolve_ws(current_user, workspace_id)
    try:
        connection_id = int(payload.get("connection_id") or 0)
    except Exception:
        connection_id = 0
    if connection_id <= 0:
        raise HTTPException(status_code=400, detail="请选择目标数据库连接")

    table_names = _normalize_str_list(payload.get("table_names"))
    if not table_names:
        return {"connection_id": connection_id, "table_exists": {}}

    conn_row = _get_workspace_connection(ws_id, connection_id)
    existing = _external_list_tables(conn_row)
    existing_keys = {_normalize_lookup_key(name) for name in existing}
    result: dict[str, bool] = {}
    for name in table_names:
        normalized_name = _normalize_entity_target_table_name(name)
        result[name] = (_normalize_lookup_key(normalized_name) in existing_keys)

    return {
        "connection_id": connection_id,
        "table_exists": result,
        "db_type": _to_text(conn_row.get("db_type")),
        "database": _to_text(conn_row.get("database_name")),
    }


from fastapi import Request
from starlette.concurrency import run_in_threadpool

@router.post("/planning/modeling/execute")
async def execute_ontology_modeling(request: Request, payload: dict[str, Any], workspace_id: int | None = Query(default=None), current_user: dict[str, Any] = Depends(get_current_user)):
    cancel_event = threading.Event()

    async def watchdog():
        while True:
            if await request.is_disconnected():
                cancel_event.set()
                logger.warning("execute_ontology_modeling: client disconnected, cancelling")
                break
            await asyncio.sleep(1)

    watchdog_task = asyncio.create_task(watchdog())
    try:
        return await run_in_threadpool(
            _execute_ontology_modeling_sync,
            payload,
            workspace_id,
            current_user,
            cancel_event,
        )
    finally:
        watchdog_task.cancel()

def _execute_ontology_modeling_sync(payload: dict[str, Any], workspace_id: int | None = None, current_user: dict[str, Any] = {}, cancel_event: threading.Event | None = None):
    ws_id = resolve_ws(current_user, workspace_id)
    started_at = time.perf_counter()
    generated_at = _now()
    model_version_key = f"mv_{ws_id}_{datetime.utcnow().strftime('%Y%m%d%H%M%S%f')}"
    logger.warning("execute_ontology_modeling: start workspace_id=%s", ws_id)
    try:
        connection_id = int(payload.get("connection_id") or 0)
    except Exception:
        connection_id = 0

    # 获取表和connection_id的映射
    table_connection_ids = _normalize_table_connection_ids(payload.get("table_connection_ids"))

    selected_tables = _normalize_str_list(payload.get("selected_tables"))
    column_overrides = payload.get("column_overrides") if isinstance(payload.get("column_overrides"), dict) else {}
    selected_file_ids_raw = payload.get("selected_file_ids") if isinstance(payload.get("selected_file_ids"), list) else []
    selected_file_ids: list[int] = []
    for item in selected_file_ids_raw:
        try:
            selected_file_ids.append(int(item))
        except Exception:
            continue
    if connection_id <= 0 and not table_connection_ids:
        history_sql_config = _load_history_sql_config(ws_id)
        fallback_connection_id = _safe_int((history_sql_config or {}).get("connection_id"), 0)
        if fallback_connection_id > 0:
            connection_id = fallback_connection_id
            logger.warning(
                "execute_ontology_modeling: fallback connection from history sql config workspace_id=%s connection_id=%s",
                ws_id,
                connection_id,
            )
        else:
            _, latest_conn_row = get_latest_workspace_connection(ws_id)
            latest_connection_id = _safe_int((latest_conn_row or {}).get("id"), 0)
            if latest_connection_id > 0:
                connection_id = latest_connection_id
                logger.warning(
                    "execute_ontology_modeling: fallback connection from latest workspace config workspace_id=%s connection_id=%s",
                    ws_id,
                    connection_id,
                )
            else:
                logger.warning(
                    "execute_ontology_modeling: no fallback connection available workspace_id=%s",
                    ws_id,
                )
        if connection_id > 0:
            logger.warning(
                "execute_ontology_modeling: fallback connection resolved workspace_id=%s connection_id=%s",
                ws_id,
                connection_id,
            )
    logger.warning(
        "execute_ontology_modeling: request parsed workspace_id=%s tables=%s files=%s connection_id=%s table_connection_ids=%s",
        ws_id,
        len(selected_tables),
        len(selected_file_ids),
        connection_id,
        len(table_connection_ids),
    )

    draft_raw = payload.get("draft")
    if isinstance(draft_raw, dict):
        draft = draft_raw
        if not selected_tables:
            selected_tables = _normalize_str_list(draft.get("selected_tables"))
        if not selected_file_ids:
            selected_file_ids = [int(fid) for fid in (draft.get("selected_file_ids") or []) if str(fid).strip().isdigit()]
    else:
        logger.warning("execute_ontology_modeling: building draft workspace_id=%s", ws_id)
        draft = _prepare_ontology_execution_draft(
            ws_id,
            selected_tables,
            selected_file_ids,
            user_id=int(current_user.get("user_id") or 0),
            connection_id=connection_id if connection_id > 0 else None,
            table_connection_ids=table_connection_ids,
            cancel_event=cancel_event,
        )
        logger.warning("execute_ontology_modeling: draft ready workspace_id=%s", ws_id)
    draft = _ensure_draft_structured_fk_relations(
        ws_id,
        draft,
        selected_tables=selected_tables,
        connection_id=connection_id if connection_id > 0 else None,
        table_connection_ids=table_connection_ids,
    )

    entity_types = draft.get("entity_types") if isinstance(draft.get("entity_types"), list) else []
    if not entity_types:
        raise HTTPException(status_code=400, detail="未提取到可建模的实体类型")

    conn_row: dict[str, Any] = {}
    if connection_id > 0:
        conn_row = _get_workspace_connection(ws_id, connection_id)
    unstructured_conn_row = _resolve_unstructured_target_conn_row()
    created_tables: list[str] = []
    existing_tables: list[str] = []
    existing_non_ontology_tables: list[str] = []
    saved_rows = 0
    unstructured_storage = {
        "enabled": False,
        "model_version_key": model_version_key,
        "connection_id": connection_id,
        "db_type": _to_text(unstructured_conn_row.get("db_type")),
        "host": _to_text(unstructured_conn_row.get("host")),
        "port": _safe_int(unstructured_conn_row.get("port"), 0),
        "database": _to_text(unstructured_conn_row.get("database_name")),
        "source_database": _to_text(conn_row.get("database_name")),
        "selected_file_count": len(selected_file_ids),
        "tables": {},
        "skipped_reason": "",
    }

    table_record_map: dict[str, list[dict[str, Any]]] = {
        UNSTRUCTURED_DATA_ENTITY_CORE_TABLE: [],
        UNSTRUCTURED_DATA_EVENTS_TABLE: [],
        UNSTRUCTURED_DATA_ACTIONS_TABLE: [],
        UNSTRUCTURED_DATA_LOGIC_TABLE: [],
    }
    if selected_file_ids and unstructured_conn_row:
        selected_file_id_set = {int(fid) for fid in selected_file_ids}
        all_files = _get_files_for_workspace(ws_id)
        selected_files = [
            item
            for item in all_files
            if int(item.get("id") or 0) in selected_file_id_set
        ]
        records_by_table = _collect_unstructured_storage_records(
            ws_id,
            draft,
            selected_files,
            user_id=int(current_user.get("user_id") or 0),
            model_version_key=model_version_key,
        )
        table_record_map = {
            UNSTRUCTURED_DATA_ENTITY_CORE_TABLE: records_by_table.get("entities", []),
            UNSTRUCTURED_DATA_EVENTS_TABLE: records_by_table.get("events", []),
            UNSTRUCTURED_DATA_ACTIONS_TABLE: records_by_table.get("actions", []),
            UNSTRUCTURED_DATA_LOGIC_TABLE: records_by_table.get("logic", []),
        }
        draft, removed_event_types, removed_event_relations = _filter_execution_draft_events_by_records(
            draft,
            table_record_map.get(UNSTRUCTURED_DATA_EVENTS_TABLE, []),
            prune_when_no_records=True,
        )
        if removed_event_types > 0 or removed_event_relations > 0:
            logger.warning(
                "execute_ontology_modeling: prune draft events by instance workspace_id=%s removed_types=%s removed_relations=%s",
                ws_id,
                removed_event_types,
                removed_event_relations,
            )
        draft, removed_action_types, removed_action_relations = _filter_execution_draft_actions_by_records(
            draft,
            table_record_map.get(UNSTRUCTURED_DATA_ACTIONS_TABLE, []),
            prune_when_no_records=True,
        )
        if removed_action_types > 0 or removed_action_relations > 0:
            logger.warning(
                "execute_ontology_modeling: prune draft actions by instance workspace_id=%s removed_types=%s removed_relations=%s",
                ws_id,
                removed_action_types,
                removed_action_relations,
            )

    model_graph = _build_model_from_execution_draft(draft)
    if selected_file_ids and unstructured_conn_row:
        model_graph, dropped_event_entities, dropped_event_relations = _filter_model_graph_events_by_records(
            model_graph,
            table_record_map.get(UNSTRUCTURED_DATA_EVENTS_TABLE, []),
            prune_when_no_records=True,
        )
        if dropped_event_entities > 0 or dropped_event_relations > 0:
            logger.warning(
                "execute_ontology_modeling: prune event nodes by instance workspace_id=%s dropped_entities=%s dropped_relations=%s",
                ws_id,
                dropped_event_entities,
                dropped_event_relations,
            )
        model_graph, dropped_action_entities, dropped_action_relations = _filter_model_graph_actions_by_records(
            model_graph,
            table_record_map.get(UNSTRUCTURED_DATA_ACTIONS_TABLE, []),
            prune_when_no_records=True,
        )
        if dropped_action_entities > 0 or dropped_action_relations > 0:
            logger.warning(
                "execute_ontology_modeling: prune action nodes by instance workspace_id=%s dropped_entities=%s dropped_relations=%s",
                ws_id,
                dropped_action_entities,
                dropped_action_relations,
            )
        model_graph = _augment_model_graph_with_logic_records(
            model_graph,
            table_record_map.get(UNSTRUCTURED_DATA_LOGIC_TABLE, []),
        )
        model_graph = _augment_model_graph_with_action_event_records(
            model_graph,
            table_record_map.get(UNSTRUCTURED_DATA_ACTIONS_TABLE, []),
            table_record_map.get(UNSTRUCTURED_DATA_EVENTS_TABLE, []),
        )
    logger.warning("execute_ontology_modeling: model graph built workspace_id=%s", ws_id)
    entities = model_graph.get("entities") if isinstance(model_graph.get("entities"), list) else []
    relations = model_graph.get("relations") if isinstance(model_graph.get("relations"), list) else []
    if not entities:
        raise HTTPException(status_code=400, detail="建模失败：没有可渲染的实体节点")

    if selected_file_ids:
        if not unstructured_conn_row:
            unstructured_storage["skipped_reason"] = "未配置Ontology数据库连接，已跳过非结构化抽取结果入库"
            logger.warning(
                "execute_ontology_modeling: unstructured persistence skipped workspace_id=%s reason=%s",
                ws_id,
                unstructured_storage["skipped_reason"],
            )
        else:
            logger.warning(
                "execute_ontology_modeling: unstructured target workspace_id=%s host=%s port=%s database=%s",
                ws_id,
                _to_text(unstructured_conn_row.get("host")),
                _safe_int(unstructured_conn_row.get("port"), 0),
                _to_text(unstructured_conn_row.get("database_name")),
            )
            logger.warning(
                "execute_ontology_modeling: unstructured persistence start workspace_id=%s entities=%s events=%s actions=%s logic=%s",
                ws_id,
                len(table_record_map.get(UNSTRUCTURED_DATA_ENTITY_CORE_TABLE, [])),
                len(table_record_map.get(UNSTRUCTURED_DATA_EVENTS_TABLE, [])),
                len(table_record_map.get(UNSTRUCTURED_DATA_ACTIONS_TABLE, [])),
                len(table_record_map.get(UNSTRUCTURED_DATA_LOGIC_TABLE, [])),
            )
            existing_table_set = _external_list_tables(unstructured_conn_row)
            existing_table_keys = {_normalize_lookup_key(name) for name in existing_table_set}
            existing_non_ontology_tables = sorted(list(existing_table_set))
            for table_name, table_records in table_record_map.items():
                if _normalize_lookup_key(table_name) in existing_table_keys:
                    existing_tables.append(table_name)
                else:
                    created_tables.append(table_name)
                _ensure_external_unstructured_record_table(unstructured_conn_row, table_name)
                saved_count = _persist_unstructured_records_to_external_table(
                    unstructured_conn_row,
                    table_name,
                    ws_id,
                    table_records if isinstance(table_records, list) else [],
                    model_version_key=model_version_key,
                    version_id=None,
                )
                verified_rows = _external_count_table_rows(
                    unstructured_conn_row,
                    table_name,
                    workspace_id=ws_id,
                    model_version_key=model_version_key,
                    version_id_is_null=True,
                )
                saved_rows += saved_count
                expected_rows = len(table_records if isinstance(table_records, list) else [])
                unstructured_storage["tables"][table_name] = {
                    "saved_rows": saved_count,
                    "record_count": expected_rows,
                    "verified_rows": verified_rows,
                    "verified_match": verified_rows == expected_rows,
                }
                logger.warning(
                    "execute_ontology_modeling: unstructured table checked workspace_id=%s table=%s saved=%s expected=%s verified=%s",
                    ws_id,
                    table_name,
                    saved_count,
                    expected_rows,
                    verified_rows,
                )
            unstructured_storage["enabled"] = True
            logger.warning(
                "execute_ontology_modeling: unstructured persistence done workspace_id=%s saved_rows=%s",
                ws_id,
                saved_rows,
            )

    execution_json = {
        "schema_version": "ontology-execution.v1",
        "workspace_id": ws_id,
        "connection_id": connection_id,
        "db_type": _to_text(conn_row.get("db_type")),
        "database": _to_text(conn_row.get("database_name")),
        "generated_at": generated_at,
        "model_version_key": model_version_key,
        "selected_tables": selected_tables,
        "selected_file_ids": selected_file_ids,
        "entity_types": entity_types,
        "entity_zh_name_map": draft.get("entity_zh_name_map", {}),
        "relations": draft.get("relations", []),
        "structured_relations": draft.get("structured_relations", []),
        "history_sql_config": draft.get("history_sql_config", {}),
        "history_sql_context": draft.get("history_sql_context", {}),
        "created_tables": created_tables,
        "existing_tables": existing_tables,
        "existing_non_ontology_tables": existing_non_ontology_tables,
        "saved_rows": saved_rows,
        "unstructured_storage": unstructured_storage,
        "column_overrides": column_overrides,
    }

    model_data = {
        "entities": entities,
        "relations": relations,
        "ontology_execution_json": execution_json,
        "source_mapping": {
            "selected_tables": selected_tables,
            "selected_file_ids": selected_file_ids,
            "table_sources": draft.get("table_sources", []),
            "selected_files": draft.get("selected_files", []),
            "history_sql_config": draft.get("history_sql_config", {}),
            "history_sql_context": draft.get("history_sql_context", {}),
            "entity_zh_name_map": draft.get("entity_zh_name_map", {}),
            "unstructured_storage": unstructured_storage,
            "model_version_key": model_version_key,
        },
        "render_engine": "three.js",
    }
    model_data = ensure_model_with_ttl(model_data, filename_prefix="execution_ontology")
    logger.warning("execute_ontology_modeling: ttl generated workspace_id=%s", ws_id)

    now = _now()
    model_id = execute(
        "INSERT INTO ontology_models (workspace_id, name, data, created_at, updated_at) VALUES (?, ?, ?, ?, ?) RETURNING id",
        (
            ws_id,
            f"execute-modeling-{int(datetime.utcnow().timestamp())}",
            json.dumps(model_data, ensure_ascii=False),
            now,
            now,
        ),
    )
    execute(
        "INSERT INTO ontology_execution_logs (workspace_id, connection_id, payload, created_at) VALUES (?, ?, ?, ?)",
        (ws_id, connection_id, json.dumps(execution_json, ensure_ascii=False), now),
    )
    logger.warning("execute_ontology_modeling: persisted workspace_id=%s model_id=%s", ws_id, model_id)

    concept_nodes = _normalize_nodes(
        [
            _to_text(item.get("entity_type_zh")) or _to_text(item.get("entity_type"))
            for item in entity_types
            if isinstance(item, dict)
        ]
    )
    _save_planning_state(ws_id, selected_tables, selected_file_ids, concept_nodes, concept_graph={})
    logger.warning(
        "execute_ontology_modeling: done workspace_id=%s elapsed=%ss",
        ws_id,
        round(time.perf_counter() - started_at, 3),
    )

    return {
        "id": model_id,
        "data": model_data,
        "execution_json": execution_json,
        "ttl_file": {
            "filename": _to_text(model_data.get("ttl_filename")),
            "content": _to_text(model_data.get("ttl_content")),
            "format": _to_text(model_data.get("ttl_format")) or "text/turtle",
        },
        "created_at": now,
        "updated_at": now,
    }


