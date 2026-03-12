--
-- PostgreSQL database cluster dump
--

-- Started on 2026-02-12 20:15:28

SET default_transaction_read_only = off;

SET client_encoding = 'UTF8';
SET standard_conforming_strings = on;

--
-- Roles
--

CREATE ROLE root;
ALTER ROLE root WITH SUPERUSER INHERIT CREATEROLE CREATEDB LOGIN REPLICATION BYPASSRLS;

--
-- User Configurations
--








--
-- Databases
--

--
-- Database "template1" dump
--

\connect template1

--
-- PostgreSQL database dump
--

-- Dumped from database version 16.11
-- Dumped by pg_dump version 17.0

-- Started on 2026-02-12 20:15:28

SET statement_timeout = 0;
SET lock_timeout = 0;
SET idle_in_transaction_session_timeout = 0;
SET transaction_timeout = 0;
SET client_encoding = 'UTF8';
SET standard_conforming_strings = on;
SELECT pg_catalog.set_config('search_path', '', false);
SET check_function_bodies = false;
SET xmloption = content;
SET client_min_messages = warning;
SET row_security = off;

-- Completed on 2026-02-12 20:15:28

--
-- PostgreSQL database dump complete
--

--
-- Database "unstructured_data" dump
--

--
-- PostgreSQL database dump
--

-- Dumped from database version 16.11
-- Dumped by pg_dump version 17.0

-- Started on 2026-02-12 20:15:28

SET statement_timeout = 0;
SET lock_timeout = 0;
SET idle_in_transaction_session_timeout = 0;
SET transaction_timeout = 0;
SET client_encoding = 'UTF8';
SET standard_conforming_strings = on;
SELECT pg_catalog.set_config('search_path', '', false);
SET check_function_bodies = false;
SET xmloption = content;
SET client_min_messages = warning;
SET row_security = off;

--
-- TOC entry 3443 (class 1262 OID 24591)
-- Name: unstructured_data; Type: DATABASE; Schema: -; Owner: root
--

CREATE DATABASE unstructured_data WITH TEMPLATE = template0 ENCODING = 'UTF8' LOCALE_PROVIDER = libc LOCALE = 'C';


ALTER DATABASE unstructured_data OWNER TO root;

\connect unstructured_data

SET statement_timeout = 0;
SET lock_timeout = 0;
SET idle_in_transaction_session_timeout = 0;
SET transaction_timeout = 0;
SET client_encoding = 'UTF8';
SET standard_conforming_strings = on;
SELECT pg_catalog.set_config('search_path', '', false);
SET check_function_bodies = false;
SET xmloption = content;
SET client_min_messages = warning;
SET row_security = off;

SET default_tablespace = '';

SET default_table_access_method = heap;

--
-- TOC entry 220 (class 1259 OID 24719)
-- Name: unstructured_data_actions; Type: TABLE; Schema: public; Owner: root
--

CREATE TABLE public.unstructured_data_actions (
    id bigint NOT NULL,
    workspace_id bigint NOT NULL,
    source_doc_id text NOT NULL,
    source_doc_name text NOT NULL,
    record_key text NOT NULL,
    record_name text NOT NULL,
    record_zh_name text NOT NULL,
    source_content text NOT NULL,
    content_excerpt text NOT NULL,
    attributes_json text NOT NULL,
    created_at text NOT NULL
);


ALTER TABLE public.unstructured_data_actions OWNER TO root;

--
-- TOC entry 219 (class 1259 OID 24718)
-- Name: unstructured_data_actions_id_seq; Type: SEQUENCE; Schema: public; Owner: root
--

CREATE SEQUENCE public.unstructured_data_actions_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


ALTER SEQUENCE public.unstructured_data_actions_id_seq OWNER TO root;

--
-- TOC entry 3444 (class 0 OID 0)
-- Dependencies: 219
-- Name: unstructured_data_actions_id_seq; Type: SEQUENCE OWNED BY; Schema: public; Owner: root
--

ALTER SEQUENCE public.unstructured_data_actions_id_seq OWNED BY public.unstructured_data_actions.id;


--
-- TOC entry 216 (class 1259 OID 24665)
-- Name: unstructured_data_entities; Type: TABLE; Schema: public; Owner: root
--

CREATE TABLE public.unstructured_data_entities (
    id bigint NOT NULL,
    workspace_id bigint NOT NULL,
    source_doc_id text NOT NULL,
    source_doc_name text NOT NULL,
    record_key text NOT NULL,
    record_name text NOT NULL,
    record_zh_name text NOT NULL,
    source_content text NOT NULL,
    content_excerpt text NOT NULL,
    attributes_json text NOT NULL,
    created_at text NOT NULL
);


ALTER TABLE public.unstructured_data_entities OWNER TO root;

--
-- TOC entry 215 (class 1259 OID 24664)
-- Name: unstructured_data_entities_id_seq; Type: SEQUENCE; Schema: public; Owner: root
--

CREATE SEQUENCE public.unstructured_data_entities_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


ALTER SEQUENCE public.unstructured_data_entities_id_seq OWNER TO root;

--
-- TOC entry 3445 (class 0 OID 0)
-- Dependencies: 215
-- Name: unstructured_data_entities_id_seq; Type: SEQUENCE OWNED BY; Schema: public; Owner: root
--

ALTER SEQUENCE public.unstructured_data_entities_id_seq OWNED BY public.unstructured_data_entities.id;


--
-- TOC entry 218 (class 1259 OID 24698)
-- Name: unstructured_data_events; Type: TABLE; Schema: public; Owner: root
--

CREATE TABLE public.unstructured_data_events (
    id bigint NOT NULL,
    workspace_id bigint NOT NULL,
    source_doc_id text NOT NULL,
    source_doc_name text NOT NULL,
    record_key text NOT NULL,
    record_name text NOT NULL,
    record_zh_name text NOT NULL,
    source_content text NOT NULL,
    content_excerpt text NOT NULL,
    attributes_json text NOT NULL,
    created_at text NOT NULL
);


ALTER TABLE public.unstructured_data_events OWNER TO root;

--
-- TOC entry 217 (class 1259 OID 24697)
-- Name: unstructured_data_events_id_seq; Type: SEQUENCE; Schema: public; Owner: root
--

CREATE SEQUENCE public.unstructured_data_events_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


ALTER SEQUENCE public.unstructured_data_events_id_seq OWNER TO root;

--
-- TOC entry 3446 (class 0 OID 0)
-- Dependencies: 217
-- Name: unstructured_data_events_id_seq; Type: SEQUENCE OWNED BY; Schema: public; Owner: root
--

ALTER SEQUENCE public.unstructured_data_events_id_seq OWNED BY public.unstructured_data_events.id;


--
-- TOC entry 3276 (class 2604 OID 24722)
-- Name: unstructured_data_actions id; Type: DEFAULT; Schema: public; Owner: root
--

ALTER TABLE ONLY public.unstructured_data_actions ALTER COLUMN id SET DEFAULT nextval('public.unstructured_data_actions_id_seq'::regclass);


--
-- TOC entry 3274 (class 2604 OID 24668)
-- Name: unstructured_data_entities id; Type: DEFAULT; Schema: public; Owner: root
--

ALTER TABLE ONLY public.unstructured_data_entities ALTER COLUMN id SET DEFAULT nextval('public.unstructured_data_entities_id_seq'::regclass);


--
-- TOC entry 3275 (class 2604 OID 24701)
-- Name: unstructured_data_events id; Type: DEFAULT; Schema: public; Owner: root
--

ALTER TABLE ONLY public.unstructured_data_events ALTER COLUMN id SET DEFAULT nextval('public.unstructured_data_events_id_seq'::regclass);


--
-- TOC entry 3437 (class 0 OID 24719)
-- Dependencies: 220
-- Data for Name: unstructured_data_actions; Type: TABLE DATA; Schema: public; Owner: root
--

COPY public.unstructured_data_actions (id, workspace_id, source_doc_id, source_doc_name, record_key, record_name, record_zh_name, source_content, content_excerpt, attributes_json, created_at) FROM stdin;
1	1	4	对公存款业务流程说明.md	action::a1e3573a8513	开立	开立	## 1) 《对公存款业务流程说明》 (business_process.md) ### 1.1 角色与职责 - **客户经理（RM）**：维护企业客户、进行资金归集与存款产品推荐、报价谈判、发起审批、跟进到期续作。 - **运营柜面/运营中心**：账户开立、合同录入、对账、到期处理、凭证归档。 - **授权审批人**：大额/利率上浮/结构性存款等特殊情形的审批。 - **风险合规（KYC/AML）**：客户尽调、受益所有人识别、风险等级评估、异常交易监测。 ### 1.2 典型流程（从线索到存款） 1. **营销活动/线索获取**：通过活动（Campaign）产生线索（Lead），RM分配并跟进。 2. **客户准入与KYC**：完成企业基本信息、股权结构、受益所有人、经营范围等材料；形成KYC状态（PASSED / PENDING / EXPIRED）。 3. **账户开立**：开立对公结算账户（BASIC/GENERAL/SPECIAL），记录归属分行与状态（ACTIVE/FROZEN/CLOSED）。 4. **存款产品匹配与报价**： - 活期/通知：偏重流动性管理、资金波动； - 定期/结构性：偏重收益与期限管理； - 如需利率上浮或金额过大，触发**定价/大额审批**。 5. **合同开立（DepositContract）**：记录产品、期限、本金、成交利率、是否自动续作、渠道等。 6. **资金划转与交易流水（DepositTransaction）**： - OPEN：开立入账； - ADD/WITHDRAW：追加/部分支取； - INTEREST：利息入账； - CLOSE：到期本息转回结算账户或提前支取关闭。 7. **应计与入账（InterestAccrual）**： - DAILY：按日应计； - MATURITY：到期一次性计提/入账（简化示例）。 8. **到期续作**：自动续作或RM人工续作；到期集中度高时需提前提醒客户以避免流失。 ### 1.3 常见业务规则（示例） - 定期/结构性起存金额通常较高（如100万/500万），且一般不允许提前支取（或提前支取按活期计息）。 - 任何**KYC未通过或过期**的客户原则上不得新增高风险产品或大额交易，需先完成更新。 - 利率上浮超过阈值（如20bp）或单笔金额超过阈值（如3000万），需发起审批并留痕。	合同开立（DepositContract）：记录产品、期限、本金	{"category": "action", "action_name": "开立", "action_class": "ContractAction", "actor": "", "target": "relationship_manager", "event_label": "存款合同开立", "participants": [{"role": "has_rm", "role_zh_name": "发起人", "target_class": "relationship_manager"}, {"role": "has_account", "role_zh_name": "所属账户", "target_class": "corp_account"}, {"role": "has_product", "role_zh_name": "存款产品", "target_class": "deposit_product"}], "support": {"evidence": [{"doc_id": "4", "quote": "合同开立（DepositContract）：记录产品、期限、本金"}]}, "quote": "合同开立（DepositContract）：记录产品、期限、本金", "source": "llm", "confidence": 0.9, "event_nature": "action"}	2026-02-12T10:55:18.416727
2	1	4	对公存款业务流程说明.md	action::7ace839ac1fe	审批	审批	## 1) 《对公存款业务流程说明》 (business_process.md) ### 1.1 角色与职责 - **客户经理（RM）**：维护企业客户、进行资金归集与存款产品推荐、报价谈判、发起审批、跟进到期续作。 - **运营柜面/运营中心**：账户开立、合同录入、对账、到期处理、凭证归档。 - **授权审批人**：大额/利率上浮/结构性存款等特殊情形的审批。 - **风险合规（KYC/AML）**：客户尽调、受益所有人识别、风险等级评估、异常交易监测。 ### 1.2 典型流程（从线索到存款） 1. **营销活动/线索获取**：通过活动（Campaign）产生线索（Lead），RM分配并跟进。 2. **客户准入与KYC**：完成企业基本信息、股权结构、受益所有人、经营范围等材料；形成KYC状态（PASSED / PENDING / EXPIRED）。 3. **账户开立**：开立对公结算账户（BASIC/GENERAL/SPECIAL），记录归属分行与状态（ACTIVE/FROZEN/CLOSED）。 4. **存款产品匹配与报价**： - 活期/通知：偏重流动性管理、资金波动； - 定期/结构性：偏重收益与期限管理； - 如需利率上浮或金额过大，触发**定价/大额审批**。 5. **合同开立（DepositContract）**：记录产品、期限、本金、成交利率、是否自动续作、渠道等。 6. **资金划转与交易流水（DepositTransaction）**： - OPEN：开立入账； - ADD/WITHDRAW：追加/部分支取； - INTEREST：利息入账； - CLOSE：到期本息转回结算账户或提前支取关闭。 7. **应计与入账（InterestAccrual）**： - DAILY：按日应计； - MATURITY：到期一次性计提/入账（简化示例）。 8. **到期续作**：自动续作或RM人工续作；到期集中度高时需提前提醒客户以避免流失。 ### 1.3 常见业务规则（示例） - 定期/结构性起存金额通常较高（如100万/500万），且一般不允许提前支取（或提前支取按活期计息）。 - 任何**KYC未通过或过期**的客户原则上不得新增高风险产品或大额交易，需先完成更新。 - 利率上浮超过阈值（如20bp）或单笔金额超过阈值（如3000万），需发起审批并留痕。	如需利率上浮或金额过大，触发定价/大额审批	{"category": "action", "action_name": "审批", "action_class": "ApprovalAction", "actor": "", "target": "relationship_manager", "event_label": "利率上浮审批", "participants": [{"role": "has_rm", "role_zh_name": "发起人", "target_class": "relationship_manager"}, {"role": "has_contract", "role_zh_name": "涉及合同", "target_class": "deposit_contract"}, {"role": "has_approver", "role_zh_name": "审批人", "target_class": "Approver"}], "support": {"evidence": [{"doc_id": "4", "quote": "如需利率上浮或金额过大，触发定价/大额审批"}]}, "quote": "如需利率上浮或金额过大，触发定价/大额审批", "source": "llm", "confidence": 0.9, "event_nature": "action"}	2026-02-12T10:55:18.416727
3	1	4	对公存款业务流程说明.md	action::94c01973465b	计提	计提	## 1) 《对公存款业务流程说明》 (business_process.md) ### 1.1 角色与职责 - **客户经理（RM）**：维护企业客户、进行资金归集与存款产品推荐、报价谈判、发起审批、跟进到期续作。 - **运营柜面/运营中心**：账户开立、合同录入、对账、到期处理、凭证归档。 - **授权审批人**：大额/利率上浮/结构性存款等特殊情形的审批。 - **风险合规（KYC/AML）**：客户尽调、受益所有人识别、风险等级评估、异常交易监测。 ### 1.2 典型流程（从线索到存款） 1. **营销活动/线索获取**：通过活动（Campaign）产生线索（Lead），RM分配并跟进。 2. **客户准入与KYC**：完成企业基本信息、股权结构、受益所有人、经营范围等材料；形成KYC状态（PASSED / PENDING / EXPIRED）。 3. **账户开立**：开立对公结算账户（BASIC/GENERAL/SPECIAL），记录归属分行与状态（ACTIVE/FROZEN/CLOSED）。 4. **存款产品匹配与报价**： - 活期/通知：偏重流动性管理、资金波动； - 定期/结构性：偏重收益与期限管理； - 如需利率上浮或金额过大，触发**定价/大额审批**。 5. **合同开立（DepositContract）**：记录产品、期限、本金、成交利率、是否自动续作、渠道等。 6. **资金划转与交易流水（DepositTransaction）**： - OPEN：开立入账； - ADD/WITHDRAW：追加/部分支取； - INTEREST：利息入账； - CLOSE：到期本息转回结算账户或提前支取关闭。 7. **应计与入账（InterestAccrual）**： - DAILY：按日应计； - MATURITY：到期一次性计提/入账（简化示例）。 8. **到期续作**：自动续作或RM人工续作；到期集中度高时需提前提醒客户以避免流失。 ### 1.3 常见业务规则（示例） - 定期/结构性起存金额通常较高（如100万/500万），且一般不允许提前支取（或提前支取按活期计息）。 - 任何**KYC未通过或过期**的客户原则上不得新增高风险产品或大额交易，需先完成更新。 - 利率上浮超过阈值（如20bp）或单笔金额超过阈值（如3000万），需发起审批并留痕。	应计与入账（InterestAccrual）：按日应计	{"category": "action", "action_name": "计提", "action_class": "FinancialAction", "actor": "", "target": "deposit_contract", "event_label": "利息计提入账", "participants": [{"role": "has_contract", "role_zh_name": "涉及合同", "target_class": "deposit_contract"}, {"role": "has_accrual", "role_zh_name": "利息计提", "target_class": "interest_accrual"}, {"role": "has_transaction", "role_zh_name": "入账交易", "target_class": "deposit_txn"}], "support": {"evidence": [{"doc_id": "4", "quote": "应计与入账（InterestAccrual）：按日应计"}]}, "quote": "应计与入账（InterestAccrual）：按日应计", "source": "llm", "confidence": 0.9, "event_nature": "action"}	2026-02-12T10:55:18.416727
4	1	4	对公存款业务流程说明.md	action::317d99e219b2	续作	续作	## 1) 《对公存款业务流程说明》 (business_process.md) ### 1.1 角色与职责 - **客户经理（RM）**：维护企业客户、进行资金归集与存款产品推荐、报价谈判、发起审批、跟进到期续作。 - **运营柜面/运营中心**：账户开立、合同录入、对账、到期处理、凭证归档。 - **授权审批人**：大额/利率上浮/结构性存款等特殊情形的审批。 - **风险合规（KYC/AML）**：客户尽调、受益所有人识别、风险等级评估、异常交易监测。 ### 1.2 典型流程（从线索到存款） 1. **营销活动/线索获取**：通过活动（Campaign）产生线索（Lead），RM分配并跟进。 2. **客户准入与KYC**：完成企业基本信息、股权结构、受益所有人、经营范围等材料；形成KYC状态（PASSED / PENDING / EXPIRED）。 3. **账户开立**：开立对公结算账户（BASIC/GENERAL/SPECIAL），记录归属分行与状态（ACTIVE/FROZEN/CLOSED）。 4. **存款产品匹配与报价**： - 活期/通知：偏重流动性管理、资金波动； - 定期/结构性：偏重收益与期限管理； - 如需利率上浮或金额过大，触发**定价/大额审批**。 5. **合同开立（DepositContract）**：记录产品、期限、本金、成交利率、是否自动续作、渠道等。 6. **资金划转与交易流水（DepositTransaction）**： - OPEN：开立入账； - ADD/WITHDRAW：追加/部分支取； - INTEREST：利息入账； - CLOSE：到期本息转回结算账户或提前支取关闭。 7. **应计与入账（InterestAccrual）**： - DAILY：按日应计； - MATURITY：到期一次性计提/入账（简化示例）。 8. **到期续作**：自动续作或RM人工续作；到期集中度高时需提前提醒客户以避免流失。 ### 1.3 常见业务规则（示例） - 定期/结构性起存金额通常较高（如100万/500万），且一般不允许提前支取（或提前支取按活期计息）。 - 任何**KYC未通过或过期**的客户原则上不得新增高风险产品或大额交易，需先完成更新。 - 利率上浮超过阈值（如20bp）或单笔金额超过阈值（如3000万），需发起审批并留痕。	到期续作：自动续作或RM人工续作	{"category": "action", "action_name": "续作", "action_class": "RenewalAction", "actor": "", "target": "relationship_manager", "event_label": "到期续作处理", "participants": [{"role": "has_rm", "role_zh_name": "跟进人", "target_class": "relationship_manager"}, {"role": "has_contract", "role_zh_name": "到期合同", "target_class": "deposit_contract"}, {"role": "has_customer", "role_zh_name": "客户", "target_class": "corp_customer"}], "support": {"evidence": [{"doc_id": "4", "quote": "到期续作：自动续作或RM人工续作"}]}, "quote": "到期续作：自动续作或RM人工续作", "source": "llm", "confidence": 0.9, "event_nature": "action"}	2026-02-12T10:55:18.416727
5	1	4	对公存款业务流程说明.md	action::e8fec299188f	交易	交易	## 1) 《对公存款业务流程说明》 (business_process.md) ### 1.1 角色与职责 - **客户经理（RM）**：维护企业客户、进行资金归集与存款产品推荐、报价谈判、发起审批、跟进到期续作。 - **运营柜面/运营中心**：账户开立、合同录入、对账、到期处理、凭证归档。 - **授权审批人**：大额/利率上浮/结构性存款等特殊情形的审批。 - **风险合规（KYC/AML）**：客户尽调、受益所有人识别、风险等级评估、异常交易监测。 ### 1.2 典型流程（从线索到存款） 1. **营销活动/线索获取**：通过活动（Campaign）产生线索（Lead），RM分配并跟进。 2. **客户准入与KYC**：完成企业基本信息、股权结构、受益所有人、经营范围等材料；形成KYC状态（PASSED / PENDING / EXPIRED）。 3. **账户开立**：开立对公结算账户（BASIC/GENERAL/SPECIAL），记录归属分行与状态（ACTIVE/FROZEN/CLOSED）。 4. **存款产品匹配与报价**： - 活期/通知：偏重流动性管理、资金波动； - 定期/结构性：偏重收益与期限管理； - 如需利率上浮或金额过大，触发**定价/大额审批**。 5. **合同开立（DepositContract）**：记录产品、期限、本金、成交利率、是否自动续作、渠道等。 6. **资金划转与交易流水（DepositTransaction）**： - OPEN：开立入账； - ADD/WITHDRAW：追加/部分支取； - INTEREST：利息入账； - CLOSE：到期本息转回结算账户或提前支取关闭。 7. **应计与入账（InterestAccrual）**： - DAILY：按日应计； - MATURITY：到期一次性计提/入账（简化示例）。 8. **到期续作**：自动续作或RM人工续作；到期集中度高时需提前提醒客户以避免流失。 ### 1.3 常见业务规则（示例） - 定期/结构性起存金额通常较高（如100万/500万），且一般不允许提前支取（或提前支取按活期计息）。 - 任何**KYC未通过或过期**的客户原则上不得新增高风险产品或大额交易，需先完成更新。 - 利率上浮超过阈值（如20bp）或单笔金额超过阈值（如3000万），需发起审批并留痕。	异常交易监测	{"category": "action", "action_name": "交易", "action_class": "BehaviorAction", "actor": "异常", "target": "监测", "event_label": "交易", "participants": [{"role": "has_actor", "target_class": "异常"}, {"role": "has_target", "target_class": "监测"}], "support": {}, "quote": "异常交易监测", "source": "rule", "event_nature": "action"}	2026-02-12T10:55:18.416727
6	1	4	对公存款业务流程说明.md	action::7a4be6e07f14	交易	交易	## 1) 《对公存款业务流程说明》 (business_process.md) ### 1.1 角色与职责 - **客户经理（RM）**：维护企业客户、进行资金归集与存款产品推荐、报价谈判、发起审批、跟进到期续作。 - **运营柜面/运营中心**：账户开立、合同录入、对账、到期处理、凭证归档。 - **授权审批人**：大额/利率上浮/结构性存款等特殊情形的审批。 - **风险合规（KYC/AML）**：客户尽调、受益所有人识别、风险等级评估、异常交易监测。 ### 1.2 典型流程（从线索到存款） 1. **营销活动/线索获取**：通过活动（Campaign）产生线索（Lead），RM分配并跟进。 2. **客户准入与KYC**：完成企业基本信息、股权结构、受益所有人、经营范围等材料；形成KYC状态（PASSED / PENDING / EXPIRED）。 3. **账户开立**：开立对公结算账户（BASIC/GENERAL/SPECIAL），记录归属分行与状态（ACTIVE/FROZEN/CLOSED）。 4. **存款产品匹配与报价**： - 活期/通知：偏重流动性管理、资金波动； - 定期/结构性：偏重收益与期限管理； - 如需利率上浮或金额过大，触发**定价/大额审批**。 5. **合同开立（DepositContract）**：记录产品、期限、本金、成交利率、是否自动续作、渠道等。 6. **资金划转与交易流水（DepositTransaction）**： - OPEN：开立入账； - ADD/WITHDRAW：追加/部分支取； - INTEREST：利息入账； - CLOSE：到期本息转回结算账户或提前支取关闭。 7. **应计与入账（InterestAccrual）**： - DAILY：按日应计； - MATURITY：到期一次性计提/入账（简化示例）。 8. **到期续作**：自动续作或RM人工续作；到期集中度高时需提前提醒客户以避免流失。 ### 1.3 常见业务规则（示例） - 定期/结构性起存金额通常较高（如100万/500万），且一般不允许提前支取（或提前支取按活期计息）。 - 任何**KYC未通过或过期**的客户原则上不得新增高风险产品或大额交易，需先完成更新。 - 利率上浮超过阈值（如20bp）或单笔金额超过阈值（如3000万），需发起审批并留痕。	资金划转与交易流水	{"category": "action", "action_name": "交易", "action_class": "BehaviorAction", "actor": "资金划转与", "target": "流水", "event_label": "交易", "participants": [{"role": "has_actor", "target_class": "资金划转与"}, {"role": "has_target", "target_class": "流水"}], "support": {}, "quote": "资金划转与交易流水", "source": "rule", "event_nature": "action"}	2026-02-12T10:55:18.416727
7	1	4	对公存款业务流程说明.md	action::48ff1fc76de0	审批	审批	## 1) 《对公存款业务流程说明》 (business_process.md) ### 1.1 角色与职责 - **客户经理（RM）**：维护企业客户、进行资金归集与存款产品推荐、报价谈判、发起审批、跟进到期续作。 - **运营柜面/运营中心**：账户开立、合同录入、对账、到期处理、凭证归档。 - **授权审批人**：大额/利率上浮/结构性存款等特殊情形的审批。 - **风险合规（KYC/AML）**：客户尽调、受益所有人识别、风险等级评估、异常交易监测。 ### 1.2 典型流程（从线索到存款） 1. **营销活动/线索获取**：通过活动（Campaign）产生线索（Lead），RM分配并跟进。 2. **客户准入与KYC**：完成企业基本信息、股权结构、受益所有人、经营范围等材料；形成KYC状态（PASSED / PENDING / EXPIRED）。 3. **账户开立**：开立对公结算账户（BASIC/GENERAL/SPECIAL），记录归属分行与状态（ACTIVE/FROZEN/CLOSED）。 4. **存款产品匹配与报价**： - 活期/通知：偏重流动性管理、资金波动； - 定期/结构性：偏重收益与期限管理； - 如需利率上浮或金额过大，触发**定价/大额审批**。 5. **合同开立（DepositContract）**：记录产品、期限、本金、成交利率、是否自动续作、渠道等。 6. **资金划转与交易流水（DepositTransaction）**： - OPEN：开立入账； - ADD/WITHDRAW：追加/部分支取； - INTEREST：利息入账； - CLOSE：到期本息转回结算账户或提前支取关闭。 7. **应计与入账（InterestAccrual）**： - DAILY：按日应计； - MATURITY：到期一次性计提/入账（简化示例）。 8. **到期续作**：自动续作或RM人工续作；到期集中度高时需提前提醒客户以避免流失。 ### 1.3 常见业务规则（示例） - 定期/结构性起存金额通常较高（如100万/500万），且一般不允许提前支取（或提前支取按活期计息）。 - 任何**KYC未通过或过期**的客户原则上不得新增高风险产品或大额交易，需先完成更新。 - 利率上浮超过阈值（如20bp）或单笔金额超过阈值（如3000万），需发起审批并留痕。	需发起审批并留	{"category": "action", "action_name": "审批", "action_class": "ApprovalAction", "actor": "需发起", "target": "并留", "event_label": "审批", "participants": [{"role": "has_actor", "target_class": "需发起"}, {"role": "has_target", "target_class": "并留"}], "support": {}, "quote": "需发起审批并留", "source": "rule", "event_nature": "action"}	2026-02-12T10:55:18.416727
8	1	1	风险合规提示：对公存款异常监测.md	action::3a7c578545c1	交易	交易	## 4) 《风险合规提示：对公存款异常监测》 (risk_notes.md) - **频繁支取**：30天内同一合同/账户出现多次WITHDRAW，需核验真实交易背景与资金用途。 - **KYC状态异常**：EXPIRED或PENDING客户若出现新增大额合同，需阻断并补齐材料。 - **资金回流识别**：到期CLOSE后短时间内再次OPEN，可能是正常续作，也可能是资金循环，需要结合客户经营情况判断。 - **利率异常**：成交利率显著高于基础利率但未见审批记录，属于流程缺陷，需要稽核。	需核验真实交易背景	{"category": "action", "action_name": "交易", "action_class": "BehaviorAction", "actor": "需核验真实", "target": "背景", "event_label": "交易", "participants": [{"role": "has_actor", "target_class": "需核验真实"}, {"role": "has_target", "target_class": "背景"}], "support": {}, "quote": "需核验真实交易背景", "source": "rule", "event_nature": "action"}	2026-02-12T10:55:18.416727
9	1	1	风险合规提示：对公存款异常监测.md	action::28de0e23953c	审批	审批	## 4) 《风险合规提示：对公存款异常监测》 (risk_notes.md) - **频繁支取**：30天内同一合同/账户出现多次WITHDRAW，需核验真实交易背景与资金用途。 - **KYC状态异常**：EXPIRED或PENDING客户若出现新增大额合同，需阻断并补齐材料。 - **资金回流识别**：到期CLOSE后短时间内再次OPEN，可能是正常续作，也可能是资金循环，需要结合客户经营情况判断。 - **利率异常**：成交利率显著高于基础利率但未见审批记录，属于流程缺陷，需要稽核。	成交利率显著高于基础利率但未见审批记录	{"category": "action", "action_name": "审批", "action_class": "ApprovalAction", "actor": "成交利率显著高于基础利率但未见", "target": "记录", "event_label": "审批", "participants": [{"role": "has_actor", "target_class": "成交利率显著高于基础利率但未见"}, {"role": "has_target", "target_class": "记录"}], "support": {}, "quote": "成交利率显著高于基础利率但未见审批记录", "source": "rule", "event_nature": "action"}	2026-02-12T10:55:18.416727
\.


--
-- TOC entry 3433 (class 0 OID 24665)
-- Dependencies: 216
-- Data for Name: unstructured_data_entities; Type: TABLE DATA; Schema: public; Owner: root
--

COPY public.unstructured_data_entities (id, workspace_id, source_doc_id, source_doc_name, record_key, record_name, record_zh_name, source_content, content_excerpt, attributes_json, created_at) FROM stdin;
1	1	4	对公存款业务流程说明.md	entity::4::approvalaction	ApprovalAction	审批操作	## 1) 《对公存款业务流程说明》 (business_process.md) ### 1.1 角色与职责 - **客户经理（RM）**：维护企业客户、进行资金归集与存款产品推荐、报价谈判、发起审批、跟进到期续作。 - **运营柜面/运营中心**：账户开立、合同录入、对账、到期处理、凭证归档。 - **授权审批人**：大额/利率上浮/结构性存款等特殊情形的审批。 - **风险合规（KYC/AML）**：客户尽调、受益所有人识别、风险等级评估、异常交易监测。 ### 1.2 典型流程（从线索到存款） 1. **营销活动/线索获取**：通过活动（Campaign）产生线索（Lead），RM分配并跟进。 2. **客户准入与KYC**：完成企业基本信息、股权结构、受益所有人、经营范围等材料；形成KYC状态（PASSED / PENDING / EXPIRED）。 3. **账户开立**：开立对公结算账户（BASIC/GENERAL/SPECIAL），记录归属分行与状态（ACTIVE/FROZEN/CLOSED）。 4. **存款产品匹配与报价**： - 活期/通知：偏重流动性管理、资金波动； - 定期/结构性：偏重收益与期限管理； - 如需利率上浮或金额过大，触发**定价/大额审批**。 5. **合同开立（DepositContract）**：记录产品、期限、本金、成交利率、是否自动续作、渠道等。 6. **资金划转与交易流水（DepositTransaction）**： - OPEN：开立入账； - ADD/WITHDRAW：追加/部分支取； - INTEREST：利息入账； - CLOSE：到期本息转回结算账户或提前支取关闭。 7. **应计与入账（InterestAccrual）**： - DAILY：按日应计； - MATURITY：到期一次性计提/入账（简化示例）。 8. **到期续作**：自动续作或RM人工续作；到期集中度高时需提前提醒客户以避免流失。 ### 1.3 常见业务规则（示例） - 定期/结构性起存金额通常较高（如100万/500万），且一般不允许提前支取（或提前支取按活期计息）。 - 任何**KYC未通过或过期**的客户原则上不得新增高风险产品或大额交易，需先完成更新。 - 利率上浮超过阈值（如20bp）或单笔金额超过阈值（如3000万），需发起审批并留痕。	## 1) 《对公存款业务流程说明》 (business_process.md) ### 1.1 角色与职责 - **客户经理（RM）**：维护企业客户、进行资金归集与存款产品推荐、报价谈判、发起审批、跟进到期续作。 - **运营柜面/运营中心**：账户开立、合同录入、对账、到期处理、凭证归档。 - **授权审批人**：大额/利率上浮/结构性存款等特殊情形的审批。 - **风险合规（KYC/AML）**：客户尽调、受益所有人识别、风险等级评估、异常交易监测。 ### 1.2 典型流程（从线索到存款） 1. **营销活动/线索获取**：通过活动（Campaign）产生线索（Lead），RM分配并跟进。 2. **客户准入与KYC**：完成企业基本信息、股权结构、受益所有人、经营范围等材料；形成KYC状态（PASSED / PENDING / EXPIRED）。 3. **账户开立**：开立对公结算账户（BASIC/GENERAL/SPECIAL），记录归属分行与状态（ACTIVE/FROZEN/CLOSED）。 4. **存款产品匹配与报价**： - 活期/通知：偏重流动性管理、资金波动； - 定期/结构性：偏重收益与期限管理 ...	{"category": "entity_type", "entity_type": "ApprovalAction", "entity_type_zh": "审批操作", "aliases": []}	2026-02-12T10:55:18.265208
2	1	4	对公存款业务流程说明.md	entity::4::approver	Approver	审批人	## 1) 《对公存款业务流程说明》 (business_process.md) ### 1.1 角色与职责 - **客户经理（RM）**：维护企业客户、进行资金归集与存款产品推荐、报价谈判、发起审批、跟进到期续作。 - **运营柜面/运营中心**：账户开立、合同录入、对账、到期处理、凭证归档。 - **授权审批人**：大额/利率上浮/结构性存款等特殊情形的审批。 - **风险合规（KYC/AML）**：客户尽调、受益所有人识别、风险等级评估、异常交易监测。 ### 1.2 典型流程（从线索到存款） 1. **营销活动/线索获取**：通过活动（Campaign）产生线索（Lead），RM分配并跟进。 2. **客户准入与KYC**：完成企业基本信息、股权结构、受益所有人、经营范围等材料；形成KYC状态（PASSED / PENDING / EXPIRED）。 3. **账户开立**：开立对公结算账户（BASIC/GENERAL/SPECIAL），记录归属分行与状态（ACTIVE/FROZEN/CLOSED）。 4. **存款产品匹配与报价**： - 活期/通知：偏重流动性管理、资金波动； - 定期/结构性：偏重收益与期限管理； - 如需利率上浮或金额过大，触发**定价/大额审批**。 5. **合同开立（DepositContract）**：记录产品、期限、本金、成交利率、是否自动续作、渠道等。 6. **资金划转与交易流水（DepositTransaction）**： - OPEN：开立入账； - ADD/WITHDRAW：追加/部分支取； - INTEREST：利息入账； - CLOSE：到期本息转回结算账户或提前支取关闭。 7. **应计与入账（InterestAccrual）**： - DAILY：按日应计； - MATURITY：到期一次性计提/入账（简化示例）。 8. **到期续作**：自动续作或RM人工续作；到期集中度高时需提前提醒客户以避免流失。 ### 1.3 常见业务规则（示例） - 定期/结构性起存金额通常较高（如100万/500万），且一般不允许提前支取（或提前支取按活期计息）。 - 任何**KYC未通过或过期**的客户原则上不得新增高风险产品或大额交易，需先完成更新。 - 利率上浮超过阈值（如20bp）或单笔金额超过阈值（如3000万），需发起审批并留痕。	## 1) 《对公存款业务流程说明》 (business_process.md) ### 1.1 角色与职责 - **客户经理（RM）**：维护企业客户、进行资金归集与存款产品推荐、报价谈判、发起审批、跟进到期续作。 - **运营柜面/运营中心**：账户开立、合同录入、对账、到期处理、凭证归档。 - **授权审批人**：大额/利率上浮/结构性存款等特殊情形的审批。 - **风险合规（KYC/AML）**：客户尽调、受益所有人识别、风险等级评估、异常交易监测。 ### 1.2 典型流程（从线索到存款） 1. **营销活动/线索获取**：通过活动（Campaign）产生线索（Lead），RM分配并跟进。 2. **客户准入与KYC**：完成企业基本信息、股权结构、受益所有人、经营范围等材料；形成KYC状态（PASSED / PENDING / EXPIRED）。 3. **账户开立**：开立对公结算账户（BASIC/GENERAL/SPECIAL），记录归属分行与状态（ACTIVE/FROZEN/CLOSED）。 4. **存款产品匹配与报价**： - 活期/通知：偏重流动性管理、资金波动； - 定期/结构性：偏重收益与期限管理 ...	{"category": "entity_type", "entity_type": "Approver", "entity_type_zh": "审批人", "aliases": []}	2026-02-12T10:55:18.265208
3	1	4	对公存款业务流程说明.md	entity::4::contractaction	ContractAction	合同操作	## 1) 《对公存款业务流程说明》 (business_process.md) ### 1.1 角色与职责 - **客户经理（RM）**：维护企业客户、进行资金归集与存款产品推荐、报价谈判、发起审批、跟进到期续作。 - **运营柜面/运营中心**：账户开立、合同录入、对账、到期处理、凭证归档。 - **授权审批人**：大额/利率上浮/结构性存款等特殊情形的审批。 - **风险合规（KYC/AML）**：客户尽调、受益所有人识别、风险等级评估、异常交易监测。 ### 1.2 典型流程（从线索到存款） 1. **营销活动/线索获取**：通过活动（Campaign）产生线索（Lead），RM分配并跟进。 2. **客户准入与KYC**：完成企业基本信息、股权结构、受益所有人、经营范围等材料；形成KYC状态（PASSED / PENDING / EXPIRED）。 3. **账户开立**：开立对公结算账户（BASIC/GENERAL/SPECIAL），记录归属分行与状态（ACTIVE/FROZEN/CLOSED）。 4. **存款产品匹配与报价**： - 活期/通知：偏重流动性管理、资金波动； - 定期/结构性：偏重收益与期限管理； - 如需利率上浮或金额过大，触发**定价/大额审批**。 5. **合同开立（DepositContract）**：记录产品、期限、本金、成交利率、是否自动续作、渠道等。 6. **资金划转与交易流水（DepositTransaction）**： - OPEN：开立入账； - ADD/WITHDRAW：追加/部分支取； - INTEREST：利息入账； - CLOSE：到期本息转回结算账户或提前支取关闭。 7. **应计与入账（InterestAccrual）**： - DAILY：按日应计； - MATURITY：到期一次性计提/入账（简化示例）。 8. **到期续作**：自动续作或RM人工续作；到期集中度高时需提前提醒客户以避免流失。 ### 1.3 常见业务规则（示例） - 定期/结构性起存金额通常较高（如100万/500万），且一般不允许提前支取（或提前支取按活期计息）。 - 任何**KYC未通过或过期**的客户原则上不得新增高风险产品或大额交易，需先完成更新。 - 利率上浮超过阈值（如20bp）或单笔金额超过阈值（如3000万），需发起审批并留痕。	## 1) 《对公存款业务流程说明》 (business_process.md) ### 1.1 角色与职责 - **客户经理（RM）**：维护企业客户、进行资金归集与存款产品推荐、报价谈判、发起审批、跟进到期续作。 - **运营柜面/运营中心**：账户开立、合同录入、对账、到期处理、凭证归档。 - **授权审批人**：大额/利率上浮/结构性存款等特殊情形的审批。 - **风险合规（KYC/AML）**：客户尽调、受益所有人识别、风险等级评估、异常交易监测。 ### 1.2 典型流程（从线索到存款） 1. **营销活动/线索获取**：通过活动（Campaign）产生线索（Lead），RM分配并跟进。 2. **客户准入与KYC**：完成企业基本信息、股权结构、受益所有人、经营范围等材料；形成KYC状态（PASSED / PENDING / EXPIRED）。 3. **账户开立**：开立对公结算账户（BASIC/GENERAL/SPECIAL），记录归属分行与状态（ACTIVE/FROZEN/CLOSED）。 4. **存款产品匹配与报价**： - 活期/通知：偏重流动性管理、资金波动； - 定期/结构性：偏重收益与期限管理 ...	{"category": "entity_type", "entity_type": "ContractAction", "entity_type_zh": "合同操作", "aliases": []}	2026-02-12T10:55:18.265208
4	1	1	风险合规提示：对公存款异常监测.md	entity::1::exceptionevent	ExceptionEvent	异常事件	## 4) 《风险合规提示：对公存款异常监测》 (risk_notes.md) - **频繁支取**：30天内同一合同/账户出现多次WITHDRAW，需核验真实交易背景与资金用途。 - **KYC状态异常**：EXPIRED或PENDING客户若出现新增大额合同，需阻断并补齐材料。 - **资金回流识别**：到期CLOSE后短时间内再次OPEN，可能是正常续作，也可能是资金循环，需要结合客户经营情况判断。 - **利率异常**：成交利率显著高于基础利率但未见审批记录，属于流程缺陷，需要稽核。	## 4) 《风险合规提示：对公存款异常监测》 (risk_notes.md) - **频繁支取**：30天内同一合同/账户出现多次WITHDRAW，需核验真实交易背景与资金用途。 - **KYC状态异常**：EXPIRED或PENDING客户若出现新增大额合同，需阻断并补齐材料。 - **资金回流识别**：到期CLOSE后短时间内再次OPEN，可能是正常续作，也可能是资金循环，需要结合客户经营情况判断。 - **利率异常**：成交利率显著高于基础利率但未见审批记录，属于流程缺陷，需要稽核。	{"category": "entity_type", "entity_type": "ExceptionEvent", "entity_type_zh": "异常事件", "aliases": []}	2026-02-12T10:55:18.265208
5	1	4	对公存款业务流程说明.md	entity::4::financialaction	FinancialAction	财务操作	## 1) 《对公存款业务流程说明》 (business_process.md) ### 1.1 角色与职责 - **客户经理（RM）**：维护企业客户、进行资金归集与存款产品推荐、报价谈判、发起审批、跟进到期续作。 - **运营柜面/运营中心**：账户开立、合同录入、对账、到期处理、凭证归档。 - **授权审批人**：大额/利率上浮/结构性存款等特殊情形的审批。 - **风险合规（KYC/AML）**：客户尽调、受益所有人识别、风险等级评估、异常交易监测。 ### 1.2 典型流程（从线索到存款） 1. **营销活动/线索获取**：通过活动（Campaign）产生线索（Lead），RM分配并跟进。 2. **客户准入与KYC**：完成企业基本信息、股权结构、受益所有人、经营范围等材料；形成KYC状态（PASSED / PENDING / EXPIRED）。 3. **账户开立**：开立对公结算账户（BASIC/GENERAL/SPECIAL），记录归属分行与状态（ACTIVE/FROZEN/CLOSED）。 4. **存款产品匹配与报价**： - 活期/通知：偏重流动性管理、资金波动； - 定期/结构性：偏重收益与期限管理； - 如需利率上浮或金额过大，触发**定价/大额审批**。 5. **合同开立（DepositContract）**：记录产品、期限、本金、成交利率、是否自动续作、渠道等。 6. **资金划转与交易流水（DepositTransaction）**： - OPEN：开立入账； - ADD/WITHDRAW：追加/部分支取； - INTEREST：利息入账； - CLOSE：到期本息转回结算账户或提前支取关闭。 7. **应计与入账（InterestAccrual）**： - DAILY：按日应计； - MATURITY：到期一次性计提/入账（简化示例）。 8. **到期续作**：自动续作或RM人工续作；到期集中度高时需提前提醒客户以避免流失。 ### 1.3 常见业务规则（示例） - 定期/结构性起存金额通常较高（如100万/500万），且一般不允许提前支取（或提前支取按活期计息）。 - 任何**KYC未通过或过期**的客户原则上不得新增高风险产品或大额交易，需先完成更新。 - 利率上浮超过阈值（如20bp）或单笔金额超过阈值（如3000万），需发起审批并留痕。	## 1) 《对公存款业务流程说明》 (business_process.md) ### 1.1 角色与职责 - **客户经理（RM）**：维护企业客户、进行资金归集与存款产品推荐、报价谈判、发起审批、跟进到期续作。 - **运营柜面/运营中心**：账户开立、合同录入、对账、到期处理、凭证归档。 - **授权审批人**：大额/利率上浮/结构性存款等特殊情形的审批。 - **风险合规（KYC/AML）**：客户尽调、受益所有人识别、风险等级评估、异常交易监测。 ### 1.2 典型流程（从线索到存款） 1. **营销活动/线索获取**：通过活动（Campaign）产生线索（Lead），RM分配并跟进。 2. **客户准入与KYC**：完成企业基本信息、股权结构、受益所有人、经营范围等材料；形成KYC状态（PASSED / PENDING / EXPIRED）。 3. **账户开立**：开立对公结算账户（BASIC/GENERAL/SPECIAL），记录归属分行与状态（ACTIVE/FROZEN/CLOSED）。 4. **存款产品匹配与报价**： - 活期/通知：偏重流动性管理、资金波动； - 定期/结构性：偏重收益与期限管理 ...	{"category": "entity_type", "entity_type": "FinancialAction", "entity_type_zh": "财务操作", "aliases": []}	2026-02-12T10:55:18.265208
6	1	1	风险合规提示：对公存款异常监测.md	entity::1::kycstatus	KYCStatus	KYC状态	## 4) 《风险合规提示：对公存款异常监测》 (risk_notes.md) - **频繁支取**：30天内同一合同/账户出现多次WITHDRAW，需核验真实交易背景与资金用途。 - **KYC状态异常**：EXPIRED或PENDING客户若出现新增大额合同，需阻断并补齐材料。 - **资金回流识别**：到期CLOSE后短时间内再次OPEN，可能是正常续作，也可能是资金循环，需要结合客户经营情况判断。 - **利率异常**：成交利率显著高于基础利率但未见审批记录，属于流程缺陷，需要稽核。	## 4) 《风险合规提示：对公存款异常监测》 (risk_notes.md) - **频繁支取**：30天内同一合同/账户出现多次WITHDRAW，需核验真实交易背景与资金用途。 - **KYC状态异常**：EXPIRED或PENDING客户若出现新增大额合同，需阻断并补齐材料。 - **资金回流识别**：到期CLOSE后短时间内再次OPEN，可能是正常续作，也可能是资金循环，需要结合客户经营情况判断。 - **利率异常**：成交利率显著高于基础利率但未见审批记录，属于流程缺陷，需要稽核。	{"category": "entity_type", "entity_type": "KYCStatus", "entity_type_zh": "KYC状态", "aliases": []}	2026-02-12T10:55:18.265208
7	1	4	对公存款业务流程说明.md	entity::4::operationcenter	OperationCenter	运营中心	## 1) 《对公存款业务流程说明》 (business_process.md) ### 1.1 角色与职责 - **客户经理（RM）**：维护企业客户、进行资金归集与存款产品推荐、报价谈判、发起审批、跟进到期续作。 - **运营柜面/运营中心**：账户开立、合同录入、对账、到期处理、凭证归档。 - **授权审批人**：大额/利率上浮/结构性存款等特殊情形的审批。 - **风险合规（KYC/AML）**：客户尽调、受益所有人识别、风险等级评估、异常交易监测。 ### 1.2 典型流程（从线索到存款） 1. **营销活动/线索获取**：通过活动（Campaign）产生线索（Lead），RM分配并跟进。 2. **客户准入与KYC**：完成企业基本信息、股权结构、受益所有人、经营范围等材料；形成KYC状态（PASSED / PENDING / EXPIRED）。 3. **账户开立**：开立对公结算账户（BASIC/GENERAL/SPECIAL），记录归属分行与状态（ACTIVE/FROZEN/CLOSED）。 4. **存款产品匹配与报价**： - 活期/通知：偏重流动性管理、资金波动； - 定期/结构性：偏重收益与期限管理； - 如需利率上浮或金额过大，触发**定价/大额审批**。 5. **合同开立（DepositContract）**：记录产品、期限、本金、成交利率、是否自动续作、渠道等。 6. **资金划转与交易流水（DepositTransaction）**： - OPEN：开立入账； - ADD/WITHDRAW：追加/部分支取； - INTEREST：利息入账； - CLOSE：到期本息转回结算账户或提前支取关闭。 7. **应计与入账（InterestAccrual）**： - DAILY：按日应计； - MATURITY：到期一次性计提/入账（简化示例）。 8. **到期续作**：自动续作或RM人工续作；到期集中度高时需提前提醒客户以避免流失。 ### 1.3 常见业务规则（示例） - 定期/结构性起存金额通常较高（如100万/500万），且一般不允许提前支取（或提前支取按活期计息）。 - 任何**KYC未通过或过期**的客户原则上不得新增高风险产品或大额交易，需先完成更新。 - 利率上浮超过阈值（如20bp）或单笔金额超过阈值（如3000万），需发起审批并留痕。	## 1) 《对公存款业务流程说明》 (business_process.md) ### 1.1 角色与职责 - **客户经理（RM）**：维护企业客户、进行资金归集与存款产品推荐、报价谈判、发起审批、跟进到期续作。 - **运营柜面/运营中心**：账户开立、合同录入、对账、到期处理、凭证归档。 - **授权审批人**：大额/利率上浮/结构性存款等特殊情形的审批。 - **风险合规（KYC/AML）**：客户尽调、受益所有人识别、风险等级评估、异常交易监测。 ### 1.2 典型流程（从线索到存款） 1. **营销活动/线索获取**：通过活动（Campaign）产生线索（Lead），RM分配并跟进。 2. **客户准入与KYC**：完成企业基本信息、股权结构、受益所有人、经营范围等材料；形成KYC状态（PASSED / PENDING / EXPIRED）。 3. **账户开立**：开立对公结算账户（BASIC/GENERAL/SPECIAL），记录归属分行与状态（ACTIVE/FROZEN/CLOSED）。 4. **存款产品匹配与报价**： - 活期/通知：偏重流动性管理、资金波动； - 定期/结构性：偏重收益与期限管理 ...	{"category": "entity_type", "entity_type": "OperationCenter", "entity_type_zh": "运营中心", "aliases": []}	2026-02-12T10:55:18.265208
8	1	4	对公存款业务流程说明.md	entity::4::renewalaction	RenewalAction	续作操作	## 1) 《对公存款业务流程说明》 (business_process.md) ### 1.1 角色与职责 - **客户经理（RM）**：维护企业客户、进行资金归集与存款产品推荐、报价谈判、发起审批、跟进到期续作。 - **运营柜面/运营中心**：账户开立、合同录入、对账、到期处理、凭证归档。 - **授权审批人**：大额/利率上浮/结构性存款等特殊情形的审批。 - **风险合规（KYC/AML）**：客户尽调、受益所有人识别、风险等级评估、异常交易监测。 ### 1.2 典型流程（从线索到存款） 1. **营销活动/线索获取**：通过活动（Campaign）产生线索（Lead），RM分配并跟进。 2. **客户准入与KYC**：完成企业基本信息、股权结构、受益所有人、经营范围等材料；形成KYC状态（PASSED / PENDING / EXPIRED）。 3. **账户开立**：开立对公结算账户（BASIC/GENERAL/SPECIAL），记录归属分行与状态（ACTIVE/FROZEN/CLOSED）。 4. **存款产品匹配与报价**： - 活期/通知：偏重流动性管理、资金波动； - 定期/结构性：偏重收益与期限管理； - 如需利率上浮或金额过大，触发**定价/大额审批**。 5. **合同开立（DepositContract）**：记录产品、期限、本金、成交利率、是否自动续作、渠道等。 6. **资金划转与交易流水（DepositTransaction）**： - OPEN：开立入账； - ADD/WITHDRAW：追加/部分支取； - INTEREST：利息入账； - CLOSE：到期本息转回结算账户或提前支取关闭。 7. **应计与入账（InterestAccrual）**： - DAILY：按日应计； - MATURITY：到期一次性计提/入账（简化示例）。 8. **到期续作**：自动续作或RM人工续作；到期集中度高时需提前提醒客户以避免流失。 ### 1.3 常见业务规则（示例） - 定期/结构性起存金额通常较高（如100万/500万），且一般不允许提前支取（或提前支取按活期计息）。 - 任何**KYC未通过或过期**的客户原则上不得新增高风险产品或大额交易，需先完成更新。 - 利率上浮超过阈值（如20bp）或单笔金额超过阈值（如3000万），需发起审批并留痕。	## 1) 《对公存款业务流程说明》 (business_process.md) ### 1.1 角色与职责 - **客户经理（RM）**：维护企业客户、进行资金归集与存款产品推荐、报价谈判、发起审批、跟进到期续作。 - **运营柜面/运营中心**：账户开立、合同录入、对账、到期处理、凭证归档。 - **授权审批人**：大额/利率上浮/结构性存款等特殊情形的审批。 - **风险合规（KYC/AML）**：客户尽调、受益所有人识别、风险等级评估、异常交易监测。 ### 1.2 典型流程（从线索到存款） 1. **营销活动/线索获取**：通过活动（Campaign）产生线索（Lead），RM分配并跟进。 2. **客户准入与KYC**：完成企业基本信息、股权结构、受益所有人、经营范围等材料；形成KYC状态（PASSED / PENDING / EXPIRED）。 3. **账户开立**：开立对公结算账户（BASIC/GENERAL/SPECIAL），记录归属分行与状态（ACTIVE/FROZEN/CLOSED）。 4. **存款产品匹配与报价**： - 活期/通知：偏重流动性管理、资金波动； - 定期/结构性：偏重收益与期限管理 ...	{"category": "entity_type", "entity_type": "RenewalAction", "entity_type_zh": "续作操作", "aliases": []}	2026-02-12T10:55:18.265208
9	1	1	风险合规提示：对公存款异常监测.md	entity::1::riskcompliance	RiskCompliance	风险合规	## 4) 《风险合规提示：对公存款异常监测》 (risk_notes.md) - **频繁支取**：30天内同一合同/账户出现多次WITHDRAW，需核验真实交易背景与资金用途。 - **KYC状态异常**：EXPIRED或PENDING客户若出现新增大额合同，需阻断并补齐材料。 - **资金回流识别**：到期CLOSE后短时间内再次OPEN，可能是正常续作，也可能是资金循环，需要结合客户经营情况判断。 - **利率异常**：成交利率显著高于基础利率但未见审批记录，属于流程缺陷，需要稽核。	## 4) 《风险合规提示：对公存款异常监测》 (risk_notes.md) - **频繁支取**：30天内同一合同/账户出现多次WITHDRAW，需核验真实交易背景与资金用途。 - **KYC状态异常**：EXPIRED或PENDING客户若出现新增大额合同，需阻断并补齐材料。 - **资金回流识别**：到期CLOSE后短时间内再次OPEN，可能是正常续作，也可能是资金循环，需要结合客户经营情况判断。 - **利率异常**：成交利率显著高于基础利率但未见审批记录，属于流程缺陷，需要稽核。	{"category": "entity_type", "entity_type": "RiskCompliance", "entity_type_zh": "风险合规", "aliases": []}	2026-02-12T10:55:18.265208
10	1	1	风险合规提示：对公存款异常监测.md	entity::1::statechangeevent	StateChangeEvent	状态变更事件	## 4) 《风险合规提示：对公存款异常监测》 (risk_notes.md) - **频繁支取**：30天内同一合同/账户出现多次WITHDRAW，需核验真实交易背景与资金用途。 - **KYC状态异常**：EXPIRED或PENDING客户若出现新增大额合同，需阻断并补齐材料。 - **资金回流识别**：到期CLOSE后短时间内再次OPEN，可能是正常续作，也可能是资金循环，需要结合客户经营情况判断。 - **利率异常**：成交利率显著高于基础利率但未见审批记录，属于流程缺陷，需要稽核。	## 4) 《风险合规提示：对公存款异常监测》 (risk_notes.md) - **频繁支取**：30天内同一合同/账户出现多次WITHDRAW，需核验真实交易背景与资金用途。 - **KYC状态异常**：EXPIRED或PENDING客户若出现新增大额合同，需阻断并补齐材料。 - **资金回流识别**：到期CLOSE后短时间内再次OPEN，可能是正常续作，也可能是资金循环，需要结合客户经营情况判断。 - **利率异常**：成交利率显著高于基础利率但未见审批记录，属于流程缺陷，需要稽核。	{"category": "entity_type", "entity_type": "StateChangeEvent", "entity_type_zh": "状态变更事件", "aliases": []}	2026-02-12T10:55:18.265208
11	1	4	对公存款业务流程说明.md	entity::4::transactiontype	TransactionType	交易类型	## 1) 《对公存款业务流程说明》 (business_process.md) ### 1.1 角色与职责 - **客户经理（RM）**：维护企业客户、进行资金归集与存款产品推荐、报价谈判、发起审批、跟进到期续作。 - **运营柜面/运营中心**：账户开立、合同录入、对账、到期处理、凭证归档。 - **授权审批人**：大额/利率上浮/结构性存款等特殊情形的审批。 - **风险合规（KYC/AML）**：客户尽调、受益所有人识别、风险等级评估、异常交易监测。 ### 1.2 典型流程（从线索到存款） 1. **营销活动/线索获取**：通过活动（Campaign）产生线索（Lead），RM分配并跟进。 2. **客户准入与KYC**：完成企业基本信息、股权结构、受益所有人、经营范围等材料；形成KYC状态（PASSED / PENDING / EXPIRED）。 3. **账户开立**：开立对公结算账户（BASIC/GENERAL/SPECIAL），记录归属分行与状态（ACTIVE/FROZEN/CLOSED）。 4. **存款产品匹配与报价**： - 活期/通知：偏重流动性管理、资金波动； - 定期/结构性：偏重收益与期限管理； - 如需利率上浮或金额过大，触发**定价/大额审批**。 5. **合同开立（DepositContract）**：记录产品、期限、本金、成交利率、是否自动续作、渠道等。 6. **资金划转与交易流水（DepositTransaction）**： - OPEN：开立入账； - ADD/WITHDRAW：追加/部分支取； - INTEREST：利息入账； - CLOSE：到期本息转回结算账户或提前支取关闭。 7. **应计与入账（InterestAccrual）**： - DAILY：按日应计； - MATURITY：到期一次性计提/入账（简化示例）。 8. **到期续作**：自动续作或RM人工续作；到期集中度高时需提前提醒客户以避免流失。 ### 1.3 常见业务规则（示例） - 定期/结构性起存金额通常较高（如100万/500万），且一般不允许提前支取（或提前支取按活期计息）。 - 任何**KYC未通过或过期**的客户原则上不得新增高风险产品或大额交易，需先完成更新。 - 利率上浮超过阈值（如20bp）或单笔金额超过阈值（如3000万），需发起审批并留痕。	## 1) 《对公存款业务流程说明》 (business_process.md) ### 1.1 角色与职责 - **客户经理（RM）**：维护企业客户、进行资金归集与存款产品推荐、报价谈判、发起审批、跟进到期续作。 - **运营柜面/运营中心**：账户开立、合同录入、对账、到期处理、凭证归档。 - **授权审批人**：大额/利率上浮/结构性存款等特殊情形的审批。 - **风险合规（KYC/AML）**：客户尽调、受益所有人识别、风险等级评估、异常交易监测。 ### 1.2 典型流程（从线索到存款） 1. **营销活动/线索获取**：通过活动（Campaign）产生线索（Lead），RM分配并跟进。 2. **客户准入与KYC**：完成企业基本信息、股权结构、受益所有人、经营范围等材料；形成KYC状态（PASSED / PENDING / EXPIRED）。 3. **账户开立**：开立对公结算账户（BASIC/GENERAL/SPECIAL），记录归属分行与状态（ACTIVE/FROZEN/CLOSED）。 4. **存款产品匹配与报价**： - 活期/通知：偏重流动性管理、资金波动； - 定期/结构性：偏重收益与期限管理 ...	{"category": "entity_type", "entity_type": "TransactionType", "entity_type_zh": "交易类型", "aliases": []}	2026-02-12T10:55:18.265208
12	1	4	对公存款业务流程说明.md	entity::4::kyc	KYC	KYC	## 1) 《对公存款业务流程说明》 (business_process.md) ### 1.1 角色与职责 - **客户经理（RM）**：维护企业客户、进行资金归集与存款产品推荐、报价谈判、发起审批、跟进到期续作。 - **运营柜面/运营中心**：账户开立、合同录入、对账、到期处理、凭证归档。 - **授权审批人**：大额/利率上浮/结构性存款等特殊情形的审批。 - **风险合规（KYC/AML）**：客户尽调、受益所有人识别、风险等级评估、异常交易监测。 ### 1.2 典型流程（从线索到存款） 1. **营销活动/线索获取**：通过活动（Campaign）产生线索（Lead），RM分配并跟进。 2. **客户准入与KYC**：完成企业基本信息、股权结构、受益所有人、经营范围等材料；形成KYC状态（PASSED / PENDING / EXPIRED）。 3. **账户开立**：开立对公结算账户（BASIC/GENERAL/SPECIAL），记录归属分行与状态（ACTIVE/FROZEN/CLOSED）。 4. **存款产品匹配与报价**： - 活期/通知：偏重流动性管理、资金波动； - 定期/结构性：偏重收益与期限管理； - 如需利率上浮或金额过大，触发**定价/大额审批**。 5. **合同开立（DepositContract）**：记录产品、期限、本金、成交利率、是否自动续作、渠道等。 6. **资金划转与交易流水（DepositTransaction）**： - OPEN：开立入账； - ADD/WITHDRAW：追加/部分支取； - INTEREST：利息入账； - CLOSE：到期本息转回结算账户或提前支取关闭。 7. **应计与入账（InterestAccrual）**： - DAILY：按日应计； - MATURITY：到期一次性计提/入账（简化示例）。 8. **到期续作**：自动续作或RM人工续作；到期集中度高时需提前提醒客户以避免流失。 ### 1.3 常见业务规则（示例） - 定期/结构性起存金额通常较高（如100万/500万），且一般不允许提前支取（或提前支取按活期计息）。 - 任何**KYC未通过或过期**的客户原则上不得新增高风险产品或大额交易，需先完成更新。 - 利率上浮超过阈值（如20bp）或单笔金额超过阈值（如3000万），需发起审批并留痕。	## 1) 《对公存款业务流程说明》 (business_process.md) ### 1.1 角色与职责 - **客户经理（RM）**：维护企业客户、进行资金归集与存款产品推荐、报价谈判、发起审批、跟进到期续作。 - **运营柜面/运营中心**：账户开立、合同录入、对账、到期处理、凭证归档。 - **授权审批人**：大额/利率上浮/结构性存款等特殊情形的审批。 - **风险合规（KYC/AML）**：客户尽调、受益所有人识别、风险等级评估、异常交易监测。 ### 1.2 典型流程（从线索到存款） 1. **营销活动/线索获取**：通过活动（Campaign）产生线索（Lead），RM分配并跟进。 2. **客户准入与KYC**：完成企业基本信息、股权结构、受益所有人、经营范围等材料；形成KYC状态（PASSED / PENDING / EXPIRED）。 3. **账户开立**：开立对公结算账户（BASIC/GENERAL/SPECIAL），记录归属分行与状态（ACTIVE/FROZEN/CLOSED）。 4. **存款产品匹配与报价**： - 活期/通知：偏重流动性管理、资金波动； - 定期/结构性：偏重收益与期限管理 ...	{"category": "entity_type", "entity_type": "KYC", "entity_type_zh": "KYC", "aliases": []}	2026-02-12T10:55:18.265208
13	1	4	对公存款业务流程说明.md	entity::4::对公存款业务流程说明	对公存款业务流程说明	对公存款业务流程说明	## 1) 《对公存款业务流程说明》 (business_process.md) ### 1.1 角色与职责 - **客户经理（RM）**：维护企业客户、进行资金归集与存款产品推荐、报价谈判、发起审批、跟进到期续作。 - **运营柜面/运营中心**：账户开立、合同录入、对账、到期处理、凭证归档。 - **授权审批人**：大额/利率上浮/结构性存款等特殊情形的审批。 - **风险合规（KYC/AML）**：客户尽调、受益所有人识别、风险等级评估、异常交易监测。 ### 1.2 典型流程（从线索到存款） 1. **营销活动/线索获取**：通过活动（Campaign）产生线索（Lead），RM分配并跟进。 2. **客户准入与KYC**：完成企业基本信息、股权结构、受益所有人、经营范围等材料；形成KYC状态（PASSED / PENDING / EXPIRED）。 3. **账户开立**：开立对公结算账户（BASIC/GENERAL/SPECIAL），记录归属分行与状态（ACTIVE/FROZEN/CLOSED）。 4. **存款产品匹配与报价**： - 活期/通知：偏重流动性管理、资金波动； - 定期/结构性：偏重收益与期限管理； - 如需利率上浮或金额过大，触发**定价/大额审批**。 5. **合同开立（DepositContract）**：记录产品、期限、本金、成交利率、是否自动续作、渠道等。 6. **资金划转与交易流水（DepositTransaction）**： - OPEN：开立入账； - ADD/WITHDRAW：追加/部分支取； - INTEREST：利息入账； - CLOSE：到期本息转回结算账户或提前支取关闭。 7. **应计与入账（InterestAccrual）**： - DAILY：按日应计； - MATURITY：到期一次性计提/入账（简化示例）。 8. **到期续作**：自动续作或RM人工续作；到期集中度高时需提前提醒客户以避免流失。 ### 1.3 常见业务规则（示例） - 定期/结构性起存金额通常较高（如100万/500万），且一般不允许提前支取（或提前支取按活期计息）。 - 任何**KYC未通过或过期**的客户原则上不得新增高风险产品或大额交易，需先完成更新。 - 利率上浮超过阈值（如20bp）或单笔金额超过阈值（如3000万），需发起审批并留痕。	## 1) 《对公存款业务流程说明》 (business_process.md) ### 1.1 角色与职责 - **客户经理（RM）**：维护企业客户、进行资金归集与存款产品推荐、报价谈判、发起审批、跟进到期续作。 - **运营柜面/运营中心**：账户开立、合同录入、对账、到期处理、凭证归档。 - **授权审批人**：大额/利率上浮/结构性存款等特殊情形的审批。 - **风险合规（KYC/AML）**：客户尽调、受益所有人识别、风险等级评估、异常交易监测。 ### 1.2 典型流程（从线索到存款） 1. **营销活动/线索获取**：通过活动（Campaign）产生线索（Lead），RM分配并跟进。 2. **客户准入与KYC**：完成企业基本信息、股权结构、受益所有人、经营范围等材料；形成KYC状态（PASSED / PENDING / EXPIRED）。 3. **账户开立**：开立对公结算账户（BASIC/GENERAL/SPECIAL），记录归属分行与状态（ACTIVE/FROZEN/CLOSED）。 4. **存款产品匹配与报价**： - 活期/通知：偏重流动性管理、资金波动； - 定期/结构性：偏重收益与期限管理 ...	{"category": "entity_type", "entity_type": "对公存款业务流程说明", "entity_type_zh": "对公存款业务流程说明", "aliases": []}	2026-02-12T10:55:18.265208
14	1	4	对公存款业务流程说明.md	entity::4::账户开立	账户开立	账户开立	## 1) 《对公存款业务流程说明》 (business_process.md) ### 1.1 角色与职责 - **客户经理（RM）**：维护企业客户、进行资金归集与存款产品推荐、报价谈判、发起审批、跟进到期续作。 - **运营柜面/运营中心**：账户开立、合同录入、对账、到期处理、凭证归档。 - **授权审批人**：大额/利率上浮/结构性存款等特殊情形的审批。 - **风险合规（KYC/AML）**：客户尽调、受益所有人识别、风险等级评估、异常交易监测。 ### 1.2 典型流程（从线索到存款） 1. **营销活动/线索获取**：通过活动（Campaign）产生线索（Lead），RM分配并跟进。 2. **客户准入与KYC**：完成企业基本信息、股权结构、受益所有人、经营范围等材料；形成KYC状态（PASSED / PENDING / EXPIRED）。 3. **账户开立**：开立对公结算账户（BASIC/GENERAL/SPECIAL），记录归属分行与状态（ACTIVE/FROZEN/CLOSED）。 4. **存款产品匹配与报价**： - 活期/通知：偏重流动性管理、资金波动； - 定期/结构性：偏重收益与期限管理； - 如需利率上浮或金额过大，触发**定价/大额审批**。 5. **合同开立（DepositContract）**：记录产品、期限、本金、成交利率、是否自动续作、渠道等。 6. **资金划转与交易流水（DepositTransaction）**： - OPEN：开立入账； - ADD/WITHDRAW：追加/部分支取； - INTEREST：利息入账； - CLOSE：到期本息转回结算账户或提前支取关闭。 7. **应计与入账（InterestAccrual）**： - DAILY：按日应计； - MATURITY：到期一次性计提/入账（简化示例）。 8. **到期续作**：自动续作或RM人工续作；到期集中度高时需提前提醒客户以避免流失。 ### 1.3 常见业务规则（示例） - 定期/结构性起存金额通常较高（如100万/500万），且一般不允许提前支取（或提前支取按活期计息）。 - 任何**KYC未通过或过期**的客户原则上不得新增高风险产品或大额交易，需先完成更新。 - 利率上浮超过阈值（如20bp）或单笔金额超过阈值（如3000万），需发起审批并留痕。	## 1) 《对公存款业务流程说明》 (business_process.md) ### 1.1 角色与职责 - **客户经理（RM）**：维护企业客户、进行资金归集与存款产品推荐、报价谈判、发起审批、跟进到期续作。 - **运营柜面/运营中心**：账户开立、合同录入、对账、到期处理、凭证归档。 - **授权审批人**：大额/利率上浮/结构性存款等特殊情形的审批。 - **风险合规（KYC/AML）**：客户尽调、受益所有人识别、风险等级评估、异常交易监测。 ### 1.2 典型流程（从线索到存款） 1. **营销活动/线索获取**：通过活动（Campaign）产生线索（Lead），RM分配并跟进。 2. **客户准入与KYC**：完成企业基本信息、股权结构、受益所有人、经营范围等材料；形成KYC状态（PASSED / PENDING / EXPIRED）。 3. **账户开立**：开立对公结算账户（BASIC/GENERAL/SPECIAL），记录归属分行与状态（ACTIVE/FROZEN/CLOSED）。 4. **存款产品匹配与报价**： - 活期/通知：偏重流动性管理、资金波动； - 定期/结构性：偏重收益与期限管理 ...	{"category": "entity_type", "entity_type": "账户开立", "entity_type_zh": "账户开立", "aliases": []}	2026-02-12T10:55:18.265208
15	1	4	对公存款业务流程说明.md	entity::4::add	ADD	ADD	## 1) 《对公存款业务流程说明》 (business_process.md) ### 1.1 角色与职责 - **客户经理（RM）**：维护企业客户、进行资金归集与存款产品推荐、报价谈判、发起审批、跟进到期续作。 - **运营柜面/运营中心**：账户开立、合同录入、对账、到期处理、凭证归档。 - **授权审批人**：大额/利率上浮/结构性存款等特殊情形的审批。 - **风险合规（KYC/AML）**：客户尽调、受益所有人识别、风险等级评估、异常交易监测。 ### 1.2 典型流程（从线索到存款） 1. **营销活动/线索获取**：通过活动（Campaign）产生线索（Lead），RM分配并跟进。 2. **客户准入与KYC**：完成企业基本信息、股权结构、受益所有人、经营范围等材料；形成KYC状态（PASSED / PENDING / EXPIRED）。 3. **账户开立**：开立对公结算账户（BASIC/GENERAL/SPECIAL），记录归属分行与状态（ACTIVE/FROZEN/CLOSED）。 4. **存款产品匹配与报价**： - 活期/通知：偏重流动性管理、资金波动； - 定期/结构性：偏重收益与期限管理； - 如需利率上浮或金额过大，触发**定价/大额审批**。 5. **合同开立（DepositContract）**：记录产品、期限、本金、成交利率、是否自动续作、渠道等。 6. **资金划转与交易流水（DepositTransaction）**： - OPEN：开立入账； - ADD/WITHDRAW：追加/部分支取； - INTEREST：利息入账； - CLOSE：到期本息转回结算账户或提前支取关闭。 7. **应计与入账（InterestAccrual）**： - DAILY：按日应计； - MATURITY：到期一次性计提/入账（简化示例）。 8. **到期续作**：自动续作或RM人工续作；到期集中度高时需提前提醒客户以避免流失。 ### 1.3 常见业务规则（示例） - 定期/结构性起存金额通常较高（如100万/500万），且一般不允许提前支取（或提前支取按活期计息）。 - 任何**KYC未通过或过期**的客户原则上不得新增高风险产品或大额交易，需先完成更新。 - 利率上浮超过阈值（如20bp）或单笔金额超过阈值（如3000万），需发起审批并留痕。	## 1) 《对公存款业务流程说明》 (business_process.md) ### 1.1 角色与职责 - **客户经理（RM）**：维护企业客户、进行资金归集与存款产品推荐、报价谈判、发起审批、跟进到期续作。 - **运营柜面/运营中心**：账户开立、合同录入、对账、到期处理、凭证归档。 - **授权审批人**：大额/利率上浮/结构性存款等特殊情形的审批。 - **风险合规（KYC/AML）**：客户尽调、受益所有人识别、风险等级评估、异常交易监测。 ### 1.2 典型流程（从线索到存款） 1. **营销活动/线索获取**：通过活动（Campaign）产生线索（Lead），RM分配并跟进。 2. **客户准入与KYC**：完成企业基本信息、股权结构、受益所有人、经营范围等材料；形成KYC状态（PASSED / PENDING / EXPIRED）。 3. **账户开立**：开立对公结算账户（BASIC/GENERAL/SPECIAL），记录归属分行与状态（ACTIVE/FROZEN/CLOSED）。 4. **存款产品匹配与报价**： - 活期/通知：偏重流动性管理、资金波动； - 定期/结构性：偏重收益与期限管理 ...	{"category": "entity_type", "entity_type": "ADD", "entity_type_zh": "ADD", "aliases": []}	2026-02-12T10:55:18.265208
16	1	4	对公存款业务流程说明.md	entity::4::aml	AML	AML	## 1) 《对公存款业务流程说明》 (business_process.md) ### 1.1 角色与职责 - **客户经理（RM）**：维护企业客户、进行资金归集与存款产品推荐、报价谈判、发起审批、跟进到期续作。 - **运营柜面/运营中心**：账户开立、合同录入、对账、到期处理、凭证归档。 - **授权审批人**：大额/利率上浮/结构性存款等特殊情形的审批。 - **风险合规（KYC/AML）**：客户尽调、受益所有人识别、风险等级评估、异常交易监测。 ### 1.2 典型流程（从线索到存款） 1. **营销活动/线索获取**：通过活动（Campaign）产生线索（Lead），RM分配并跟进。 2. **客户准入与KYC**：完成企业基本信息、股权结构、受益所有人、经营范围等材料；形成KYC状态（PASSED / PENDING / EXPIRED）。 3. **账户开立**：开立对公结算账户（BASIC/GENERAL/SPECIAL），记录归属分行与状态（ACTIVE/FROZEN/CLOSED）。 4. **存款产品匹配与报价**： - 活期/通知：偏重流动性管理、资金波动； - 定期/结构性：偏重收益与期限管理； - 如需利率上浮或金额过大，触发**定价/大额审批**。 5. **合同开立（DepositContract）**：记录产品、期限、本金、成交利率、是否自动续作、渠道等。 6. **资金划转与交易流水（DepositTransaction）**： - OPEN：开立入账； - ADD/WITHDRAW：追加/部分支取； - INTEREST：利息入账； - CLOSE：到期本息转回结算账户或提前支取关闭。 7. **应计与入账（InterestAccrual）**： - DAILY：按日应计； - MATURITY：到期一次性计提/入账（简化示例）。 8. **到期续作**：自动续作或RM人工续作；到期集中度高时需提前提醒客户以避免流失。 ### 1.3 常见业务规则（示例） - 定期/结构性起存金额通常较高（如100万/500万），且一般不允许提前支取（或提前支取按活期计息）。 - 任何**KYC未通过或过期**的客户原则上不得新增高风险产品或大额交易，需先完成更新。 - 利率上浮超过阈值（如20bp）或单笔金额超过阈值（如3000万），需发起审批并留痕。	## 1) 《对公存款业务流程说明》 (business_process.md) ### 1.1 角色与职责 - **客户经理（RM）**：维护企业客户、进行资金归集与存款产品推荐、报价谈判、发起审批、跟进到期续作。 - **运营柜面/运营中心**：账户开立、合同录入、对账、到期处理、凭证归档。 - **授权审批人**：大额/利率上浮/结构性存款等特殊情形的审批。 - **风险合规（KYC/AML）**：客户尽调、受益所有人识别、风险等级评估、异常交易监测。 ### 1.2 典型流程（从线索到存款） 1. **营销活动/线索获取**：通过活动（Campaign）产生线索（Lead），RM分配并跟进。 2. **客户准入与KYC**：完成企业基本信息、股权结构、受益所有人、经营范围等材料；形成KYC状态（PASSED / PENDING / EXPIRED）。 3. **账户开立**：开立对公结算账户（BASIC/GENERAL/SPECIAL），记录归属分行与状态（ACTIVE/FROZEN/CLOSED）。 4. **存款产品匹配与报价**： - 活期/通知：偏重流动性管理、资金波动； - 定期/结构性：偏重收益与期限管理 ...	{"category": "entity_type", "entity_type": "AML", "entity_type_zh": "AML", "aliases": []}	2026-02-12T10:55:18.265208
17	1	4	对公存款业务流程说明.md	entity::4::open	OPEN	OPEN	## 1) 《对公存款业务流程说明》 (business_process.md) ### 1.1 角色与职责 - **客户经理（RM）**：维护企业客户、进行资金归集与存款产品推荐、报价谈判、发起审批、跟进到期续作。 - **运营柜面/运营中心**：账户开立、合同录入、对账、到期处理、凭证归档。 - **授权审批人**：大额/利率上浮/结构性存款等特殊情形的审批。 - **风险合规（KYC/AML）**：客户尽调、受益所有人识别、风险等级评估、异常交易监测。 ### 1.2 典型流程（从线索到存款） 1. **营销活动/线索获取**：通过活动（Campaign）产生线索（Lead），RM分配并跟进。 2. **客户准入与KYC**：完成企业基本信息、股权结构、受益所有人、经营范围等材料；形成KYC状态（PASSED / PENDING / EXPIRED）。 3. **账户开立**：开立对公结算账户（BASIC/GENERAL/SPECIAL），记录归属分行与状态（ACTIVE/FROZEN/CLOSED）。 4. **存款产品匹配与报价**： - 活期/通知：偏重流动性管理、资金波动； - 定期/结构性：偏重收益与期限管理； - 如需利率上浮或金额过大，触发**定价/大额审批**。 5. **合同开立（DepositContract）**：记录产品、期限、本金、成交利率、是否自动续作、渠道等。 6. **资金划转与交易流水（DepositTransaction）**： - OPEN：开立入账； - ADD/WITHDRAW：追加/部分支取； - INTEREST：利息入账； - CLOSE：到期本息转回结算账户或提前支取关闭。 7. **应计与入账（InterestAccrual）**： - DAILY：按日应计； - MATURITY：到期一次性计提/入账（简化示例）。 8. **到期续作**：自动续作或RM人工续作；到期集中度高时需提前提醒客户以避免流失。 ### 1.3 常见业务规则（示例） - 定期/结构性起存金额通常较高（如100万/500万），且一般不允许提前支取（或提前支取按活期计息）。 - 任何**KYC未通过或过期**的客户原则上不得新增高风险产品或大额交易，需先完成更新。 - 利率上浮超过阈值（如20bp）或单笔金额超过阈值（如3000万），需发起审批并留痕。	## 1) 《对公存款业务流程说明》 (business_process.md) ### 1.1 角色与职责 - **客户经理（RM）**：维护企业客户、进行资金归集与存款产品推荐、报价谈判、发起审批、跟进到期续作。 - **运营柜面/运营中心**：账户开立、合同录入、对账、到期处理、凭证归档。 - **授权审批人**：大额/利率上浮/结构性存款等特殊情形的审批。 - **风险合规（KYC/AML）**：客户尽调、受益所有人识别、风险等级评估、异常交易监测。 ### 1.2 典型流程（从线索到存款） 1. **营销活动/线索获取**：通过活动（Campaign）产生线索（Lead），RM分配并跟进。 2. **客户准入与KYC**：完成企业基本信息、股权结构、受益所有人、经营范围等材料；形成KYC状态（PASSED / PENDING / EXPIRED）。 3. **账户开立**：开立对公结算账户（BASIC/GENERAL/SPECIAL），记录归属分行与状态（ACTIVE/FROZEN/CLOSED）。 4. **存款产品匹配与报价**： - 活期/通知：偏重流动性管理、资金波动； - 定期/结构性：偏重收益与期限管理 ...	{"category": "entity_type", "entity_type": "OPEN", "entity_type_zh": "OPEN", "aliases": []}	2026-02-12T10:55:18.265208
18	1	4	对公存款业务流程说明.md	entity::4::典型流程	典型流程	典型流程	## 1) 《对公存款业务流程说明》 (business_process.md) ### 1.1 角色与职责 - **客户经理（RM）**：维护企业客户、进行资金归集与存款产品推荐、报价谈判、发起审批、跟进到期续作。 - **运营柜面/运营中心**：账户开立、合同录入、对账、到期处理、凭证归档。 - **授权审批人**：大额/利率上浮/结构性存款等特殊情形的审批。 - **风险合规（KYC/AML）**：客户尽调、受益所有人识别、风险等级评估、异常交易监测。 ### 1.2 典型流程（从线索到存款） 1. **营销活动/线索获取**：通过活动（Campaign）产生线索（Lead），RM分配并跟进。 2. **客户准入与KYC**：完成企业基本信息、股权结构、受益所有人、经营范围等材料；形成KYC状态（PASSED / PENDING / EXPIRED）。 3. **账户开立**：开立对公结算账户（BASIC/GENERAL/SPECIAL），记录归属分行与状态（ACTIVE/FROZEN/CLOSED）。 4. **存款产品匹配与报价**： - 活期/通知：偏重流动性管理、资金波动； - 定期/结构性：偏重收益与期限管理； - 如需利率上浮或金额过大，触发**定价/大额审批**。 5. **合同开立（DepositContract）**：记录产品、期限、本金、成交利率、是否自动续作、渠道等。 6. **资金划转与交易流水（DepositTransaction）**： - OPEN：开立入账； - ADD/WITHDRAW：追加/部分支取； - INTEREST：利息入账； - CLOSE：到期本息转回结算账户或提前支取关闭。 7. **应计与入账（InterestAccrual）**： - DAILY：按日应计； - MATURITY：到期一次性计提/入账（简化示例）。 8. **到期续作**：自动续作或RM人工续作；到期集中度高时需提前提醒客户以避免流失。 ### 1.3 常见业务规则（示例） - 定期/结构性起存金额通常较高（如100万/500万），且一般不允许提前支取（或提前支取按活期计息）。 - 任何**KYC未通过或过期**的客户原则上不得新增高风险产品或大额交易，需先完成更新。 - 利率上浮超过阈值（如20bp）或单笔金额超过阈值（如3000万），需发起审批并留痕。	## 1) 《对公存款业务流程说明》 (business_process.md) ### 1.1 角色与职责 - **客户经理（RM）**：维护企业客户、进行资金归集与存款产品推荐、报价谈判、发起审批、跟进到期续作。 - **运营柜面/运营中心**：账户开立、合同录入、对账、到期处理、凭证归档。 - **授权审批人**：大额/利率上浮/结构性存款等特殊情形的审批。 - **风险合规（KYC/AML）**：客户尽调、受益所有人识别、风险等级评估、异常交易监测。 ### 1.2 典型流程（从线索到存款） 1. **营销活动/线索获取**：通过活动（Campaign）产生线索（Lead），RM分配并跟进。 2. **客户准入与KYC**：完成企业基本信息、股权结构、受益所有人、经营范围等材料；形成KYC状态（PASSED / PENDING / EXPIRED）。 3. **账户开立**：开立对公结算账户（BASIC/GENERAL/SPECIAL），记录归属分行与状态（ACTIVE/FROZEN/CLOSED）。 4. **存款产品匹配与报价**： - 活期/通知：偏重流动性管理、资金波动； - 定期/结构性：偏重收益与期限管理 ...	{"category": "entity_type", "entity_type": "典型流程", "entity_type_zh": "典型流程", "aliases": []}	2026-02-12T10:55:18.265208
19	1	4	对公存款业务流程说明.md	entity::4::发起审批	发起审批	发起审批	## 1) 《对公存款业务流程说明》 (business_process.md) ### 1.1 角色与职责 - **客户经理（RM）**：维护企业客户、进行资金归集与存款产品推荐、报价谈判、发起审批、跟进到期续作。 - **运营柜面/运营中心**：账户开立、合同录入、对账、到期处理、凭证归档。 - **授权审批人**：大额/利率上浮/结构性存款等特殊情形的审批。 - **风险合规（KYC/AML）**：客户尽调、受益所有人识别、风险等级评估、异常交易监测。 ### 1.2 典型流程（从线索到存款） 1. **营销活动/线索获取**：通过活动（Campaign）产生线索（Lead），RM分配并跟进。 2. **客户准入与KYC**：完成企业基本信息、股权结构、受益所有人、经营范围等材料；形成KYC状态（PASSED / PENDING / EXPIRED）。 3. **账户开立**：开立对公结算账户（BASIC/GENERAL/SPECIAL），记录归属分行与状态（ACTIVE/FROZEN/CLOSED）。 4. **存款产品匹配与报价**： - 活期/通知：偏重流动性管理、资金波动； - 定期/结构性：偏重收益与期限管理； - 如需利率上浮或金额过大，触发**定价/大额审批**。 5. **合同开立（DepositContract）**：记录产品、期限、本金、成交利率、是否自动续作、渠道等。 6. **资金划转与交易流水（DepositTransaction）**： - OPEN：开立入账； - ADD/WITHDRAW：追加/部分支取； - INTEREST：利息入账； - CLOSE：到期本息转回结算账户或提前支取关闭。 7. **应计与入账（InterestAccrual）**： - DAILY：按日应计； - MATURITY：到期一次性计提/入账（简化示例）。 8. **到期续作**：自动续作或RM人工续作；到期集中度高时需提前提醒客户以避免流失。 ### 1.3 常见业务规则（示例） - 定期/结构性起存金额通常较高（如100万/500万），且一般不允许提前支取（或提前支取按活期计息）。 - 任何**KYC未通过或过期**的客户原则上不得新增高风险产品或大额交易，需先完成更新。 - 利率上浮超过阈值（如20bp）或单笔金额超过阈值（如3000万），需发起审批并留痕。	## 1) 《对公存款业务流程说明》 (business_process.md) ### 1.1 角色与职责 - **客户经理（RM）**：维护企业客户、进行资金归集与存款产品推荐、报价谈判、发起审批、跟进到期续作。 - **运营柜面/运营中心**：账户开立、合同录入、对账、到期处理、凭证归档。 - **授权审批人**：大额/利率上浮/结构性存款等特殊情形的审批。 - **风险合规（KYC/AML）**：客户尽调、受益所有人识别、风险等级评估、异常交易监测。 ### 1.2 典型流程（从线索到存款） 1. **营销活动/线索获取**：通过活动（Campaign）产生线索（Lead），RM分配并跟进。 2. **客户准入与KYC**：完成企业基本信息、股权结构、受益所有人、经营范围等材料；形成KYC状态（PASSED / PENDING / EXPIRED）。 3. **账户开立**：开立对公结算账户（BASIC/GENERAL/SPECIAL），记录归属分行与状态（ACTIVE/FROZEN/CLOSED）。 4. **存款产品匹配与报价**： - 活期/通知：偏重流动性管理、资金波动； - 定期/结构性：偏重收益与期限管理 ...	{"category": "entity_type", "entity_type": "发起审批", "entity_type_zh": "发起审批", "aliases": []}	2026-02-12T10:55:18.265208
20	1	4	对公存款业务流程说明.md	entity::4::合同开立	合同开立	合同开立	## 1) 《对公存款业务流程说明》 (business_process.md) ### 1.1 角色与职责 - **客户经理（RM）**：维护企业客户、进行资金归集与存款产品推荐、报价谈判、发起审批、跟进到期续作。 - **运营柜面/运营中心**：账户开立、合同录入、对账、到期处理、凭证归档。 - **授权审批人**：大额/利率上浮/结构性存款等特殊情形的审批。 - **风险合规（KYC/AML）**：客户尽调、受益所有人识别、风险等级评估、异常交易监测。 ### 1.2 典型流程（从线索到存款） 1. **营销活动/线索获取**：通过活动（Campaign）产生线索（Lead），RM分配并跟进。 2. **客户准入与KYC**：完成企业基本信息、股权结构、受益所有人、经营范围等材料；形成KYC状态（PASSED / PENDING / EXPIRED）。 3. **账户开立**：开立对公结算账户（BASIC/GENERAL/SPECIAL），记录归属分行与状态（ACTIVE/FROZEN/CLOSED）。 4. **存款产品匹配与报价**： - 活期/通知：偏重流动性管理、资金波动； - 定期/结构性：偏重收益与期限管理； - 如需利率上浮或金额过大，触发**定价/大额审批**。 5. **合同开立（DepositContract）**：记录产品、期限、本金、成交利率、是否自动续作、渠道等。 6. **资金划转与交易流水（DepositTransaction）**： - OPEN：开立入账； - ADD/WITHDRAW：追加/部分支取； - INTEREST：利息入账； - CLOSE：到期本息转回结算账户或提前支取关闭。 7. **应计与入账（InterestAccrual）**： - DAILY：按日应计； - MATURITY：到期一次性计提/入账（简化示例）。 8. **到期续作**：自动续作或RM人工续作；到期集中度高时需提前提醒客户以避免流失。 ### 1.3 常见业务规则（示例） - 定期/结构性起存金额通常较高（如100万/500万），且一般不允许提前支取（或提前支取按活期计息）。 - 任何**KYC未通过或过期**的客户原则上不得新增高风险产品或大额交易，需先完成更新。 - 利率上浮超过阈值（如20bp）或单笔金额超过阈值（如3000万），需发起审批并留痕。	## 1) 《对公存款业务流程说明》 (business_process.md) ### 1.1 角色与职责 - **客户经理（RM）**：维护企业客户、进行资金归集与存款产品推荐、报价谈判、发起审批、跟进到期续作。 - **运营柜面/运营中心**：账户开立、合同录入、对账、到期处理、凭证归档。 - **授权审批人**：大额/利率上浮/结构性存款等特殊情形的审批。 - **风险合规（KYC/AML）**：客户尽调、受益所有人识别、风险等级评估、异常交易监测。 ### 1.2 典型流程（从线索到存款） 1. **营销活动/线索获取**：通过活动（Campaign）产生线索（Lead），RM分配并跟进。 2. **客户准入与KYC**：完成企业基本信息、股权结构、受益所有人、经营范围等材料；形成KYC状态（PASSED / PENDING / EXPIRED）。 3. **账户开立**：开立对公结算账户（BASIC/GENERAL/SPECIAL），记录归属分行与状态（ACTIVE/FROZEN/CLOSED）。 4. **存款产品匹配与报价**： - 活期/通知：偏重流动性管理、资金波动； - 定期/结构性：偏重收益与期限管理 ...	{"category": "entity_type", "entity_type": "合同开立", "entity_type_zh": "合同开立", "aliases": []}	2026-02-12T10:55:18.265208
21	1	4	对公存款业务流程说明.md	entity::4::合同录入	合同录入	合同录入	## 1) 《对公存款业务流程说明》 (business_process.md) ### 1.1 角色与职责 - **客户经理（RM）**：维护企业客户、进行资金归集与存款产品推荐、报价谈判、发起审批、跟进到期续作。 - **运营柜面/运营中心**：账户开立、合同录入、对账、到期处理、凭证归档。 - **授权审批人**：大额/利率上浮/结构性存款等特殊情形的审批。 - **风险合规（KYC/AML）**：客户尽调、受益所有人识别、风险等级评估、异常交易监测。 ### 1.2 典型流程（从线索到存款） 1. **营销活动/线索获取**：通过活动（Campaign）产生线索（Lead），RM分配并跟进。 2. **客户准入与KYC**：完成企业基本信息、股权结构、受益所有人、经营范围等材料；形成KYC状态（PASSED / PENDING / EXPIRED）。 3. **账户开立**：开立对公结算账户（BASIC/GENERAL/SPECIAL），记录归属分行与状态（ACTIVE/FROZEN/CLOSED）。 4. **存款产品匹配与报价**： - 活期/通知：偏重流动性管理、资金波动； - 定期/结构性：偏重收益与期限管理； - 如需利率上浮或金额过大，触发**定价/大额审批**。 5. **合同开立（DepositContract）**：记录产品、期限、本金、成交利率、是否自动续作、渠道等。 6. **资金划转与交易流水（DepositTransaction）**： - OPEN：开立入账； - ADD/WITHDRAW：追加/部分支取； - INTEREST：利息入账； - CLOSE：到期本息转回结算账户或提前支取关闭。 7. **应计与入账（InterestAccrual）**： - DAILY：按日应计； - MATURITY：到期一次性计提/入账（简化示例）。 8. **到期续作**：自动续作或RM人工续作；到期集中度高时需提前提醒客户以避免流失。 ### 1.3 常见业务规则（示例） - 定期/结构性起存金额通常较高（如100万/500万），且一般不允许提前支取（或提前支取按活期计息）。 - 任何**KYC未通过或过期**的客户原则上不得新增高风险产品或大额交易，需先完成更新。 - 利率上浮超过阈值（如20bp）或单笔金额超过阈值（如3000万），需发起审批并留痕。	## 1) 《对公存款业务流程说明》 (business_process.md) ### 1.1 角色与职责 - **客户经理（RM）**：维护企业客户、进行资金归集与存款产品推荐、报价谈判、发起审批、跟进到期续作。 - **运营柜面/运营中心**：账户开立、合同录入、对账、到期处理、凭证归档。 - **授权审批人**：大额/利率上浮/结构性存款等特殊情形的审批。 - **风险合规（KYC/AML）**：客户尽调、受益所有人识别、风险等级评估、异常交易监测。 ### 1.2 典型流程（从线索到存款） 1. **营销活动/线索获取**：通过活动（Campaign）产生线索（Lead），RM分配并跟进。 2. **客户准入与KYC**：完成企业基本信息、股权结构、受益所有人、经营范围等材料；形成KYC状态（PASSED / PENDING / EXPIRED）。 3. **账户开立**：开立对公结算账户（BASIC/GENERAL/SPECIAL），记录归属分行与状态（ACTIVE/FROZEN/CLOSED）。 4. **存款产品匹配与报价**： - 活期/通知：偏重流动性管理、资金波动； - 定期/结构性：偏重收益与期限管理 ...	{"category": "entity_type", "entity_type": "合同录入", "entity_type_zh": "合同录入", "aliases": []}	2026-02-12T10:55:18.265208
22	1	4	对公存款业务流程说明.md	entity::4::大额审批	大额审批	大额审批	## 1) 《对公存款业务流程说明》 (business_process.md) ### 1.1 角色与职责 - **客户经理（RM）**：维护企业客户、进行资金归集与存款产品推荐、报价谈判、发起审批、跟进到期续作。 - **运营柜面/运营中心**：账户开立、合同录入、对账、到期处理、凭证归档。 - **授权审批人**：大额/利率上浮/结构性存款等特殊情形的审批。 - **风险合规（KYC/AML）**：客户尽调、受益所有人识别、风险等级评估、异常交易监测。 ### 1.2 典型流程（从线索到存款） 1. **营销活动/线索获取**：通过活动（Campaign）产生线索（Lead），RM分配并跟进。 2. **客户准入与KYC**：完成企业基本信息、股权结构、受益所有人、经营范围等材料；形成KYC状态（PASSED / PENDING / EXPIRED）。 3. **账户开立**：开立对公结算账户（BASIC/GENERAL/SPECIAL），记录归属分行与状态（ACTIVE/FROZEN/CLOSED）。 4. **存款产品匹配与报价**： - 活期/通知：偏重流动性管理、资金波动； - 定期/结构性：偏重收益与期限管理； - 如需利率上浮或金额过大，触发**定价/大额审批**。 5. **合同开立（DepositContract）**：记录产品、期限、本金、成交利率、是否自动续作、渠道等。 6. **资金划转与交易流水（DepositTransaction）**： - OPEN：开立入账； - ADD/WITHDRAW：追加/部分支取； - INTEREST：利息入账； - CLOSE：到期本息转回结算账户或提前支取关闭。 7. **应计与入账（InterestAccrual）**： - DAILY：按日应计； - MATURITY：到期一次性计提/入账（简化示例）。 8. **到期续作**：自动续作或RM人工续作；到期集中度高时需提前提醒客户以避免流失。 ### 1.3 常见业务规则（示例） - 定期/结构性起存金额通常较高（如100万/500万），且一般不允许提前支取（或提前支取按活期计息）。 - 任何**KYC未通过或过期**的客户原则上不得新增高风险产品或大额交易，需先完成更新。 - 利率上浮超过阈值（如20bp）或单笔金额超过阈值（如3000万），需发起审批并留痕。	## 1) 《对公存款业务流程说明》 (business_process.md) ### 1.1 角色与职责 - **客户经理（RM）**：维护企业客户、进行资金归集与存款产品推荐、报价谈判、发起审批、跟进到期续作。 - **运营柜面/运营中心**：账户开立、合同录入、对账、到期处理、凭证归档。 - **授权审批人**：大额/利率上浮/结构性存款等特殊情形的审批。 - **风险合规（KYC/AML）**：客户尽调、受益所有人识别、风险等级评估、异常交易监测。 ### 1.2 典型流程（从线索到存款） 1. **营销活动/线索获取**：通过活动（Campaign）产生线索（Lead），RM分配并跟进。 2. **客户准入与KYC**：完成企业基本信息、股权结构、受益所有人、经营范围等材料；形成KYC状态（PASSED / PENDING / EXPIRED）。 3. **账户开立**：开立对公结算账户（BASIC/GENERAL/SPECIAL），记录归属分行与状态（ACTIVE/FROZEN/CLOSED）。 4. **存款产品匹配与报价**： - 活期/通知：偏重流动性管理、资金波动； - 定期/结构性：偏重收益与期限管理 ...	{"category": "entity_type", "entity_type": "大额审批", "entity_type_zh": "大额审批", "aliases": []}	2026-02-12T10:55:18.265208
23	1	4	对公存款业务流程说明.md	entity::4::behavioraction	BehaviorAction	行为操作	## 1) 《对公存款业务流程说明》 (business_process.md) ### 1.1 角色与职责 - **客户经理（RM）**：维护企业客户、进行资金归集与存款产品推荐、报价谈判、发起审批、跟进到期续作。 - **运营柜面/运营中心**：账户开立、合同录入、对账、到期处理、凭证归档。 - **授权审批人**：大额/利率上浮/结构性存款等特殊情形的审批。 - **风险合规（KYC/AML）**：客户尽调、受益所有人识别、风险等级评估、异常交易监测。 ### 1.2 典型流程（从线索到存款） 1. **营销活动/线索获取**：通过活动（Campaign）产生线索（Lead），RM分配并跟进。 2. **客户准入与KYC**：完成企业基本信息、股权结构、受益所有人、经营范围等材料；形成KYC状态（PASSED / PENDING / EXPIRED）。 3. **账户开立**：开立对公结算账户（BASIC/GENERAL/SPECIAL），记录归属分行与状态（ACTIVE/FROZEN/CLOSED）。 4. **存款产品匹配与报价**： - 活期/通知：偏重流动性管理、资金波动； - 定期/结构性：偏重收益与期限管理； - 如需利率上浮或金额过大，触发**定价/大额审批**。 5. **合同开立（DepositContract）**：记录产品、期限、本金、成交利率、是否自动续作、渠道等。 6. **资金划转与交易流水（DepositTransaction）**： - OPEN：开立入账； - ADD/WITHDRAW：追加/部分支取； - INTEREST：利息入账； - CLOSE：到期本息转回结算账户或提前支取关闭。 7. **应计与入账（InterestAccrual）**： - DAILY：按日应计； - MATURITY：到期一次性计提/入账（简化示例）。 8. **到期续作**：自动续作或RM人工续作；到期集中度高时需提前提醒客户以避免流失。 ### 1.3 常见业务规则（示例） - 定期/结构性起存金额通常较高（如100万/500万），且一般不允许提前支取（或提前支取按活期计息）。 - 任何**KYC未通过或过期**的客户原则上不得新增高风险产品或大额交易，需先完成更新。 - 利率上浮超过阈值（如20bp）或单笔金额超过阈值（如3000万），需发起审批并留痕。	## 1) 《对公存款业务流程说明》 (business_process.md) ### 1.1 角色与职责 - **客户经理（RM）**：维护企业客户、进行资金归集与存款产品推荐、报价谈判、发起审批、跟进到期续作。 - **运营柜面/运营中心**：账户开立、合同录入、对账、到期处理、凭证归档。 - **授权审批人**：大额/利率上浮/结构性存款等特殊情形的审批。 - **风险合规（KYC/AML）**：客户尽调、受益所有人识别、风险等级评估、异常交易监测。 ### 1.2 典型流程（从线索到存款） 1. **营销活动/线索获取**：通过活动（Campaign）产生线索（Lead），RM分配并跟进。 2. **客户准入与KYC**：完成企业基本信息、股权结构、受益所有人、经营范围等材料；形成KYC状态（PASSED / PENDING / EXPIRED）。 3. **账户开立**：开立对公结算账户（BASIC/GENERAL/SPECIAL），记录归属分行与状态（ACTIVE/FROZEN/CLOSED）。 4. **存款产品匹配与报价**： - 活期/通知：偏重流动性管理、资金波动； - 定期/结构性：偏重收益与期限管理 ...	{"category": "entity_type", "entity_type": "BehaviorAction", "entity_type_zh": "行为操作", "aliases": []}	2026-02-12T10:55:18.265208
24	1	4	对公存款业务流程说明.md	entity::4::maturityevent	MaturityEvent	到期事件	## 1) 《对公存款业务流程说明》 (business_process.md) ### 1.1 角色与职责 - **客户经理（RM）**：维护企业客户、进行资金归集与存款产品推荐、报价谈判、发起审批、跟进到期续作。 - **运营柜面/运营中心**：账户开立、合同录入、对账、到期处理、凭证归档。 - **授权审批人**：大额/利率上浮/结构性存款等特殊情形的审批。 - **风险合规（KYC/AML）**：客户尽调、受益所有人识别、风险等级评估、异常交易监测。 ### 1.2 典型流程（从线索到存款） 1. **营销活动/线索获取**：通过活动（Campaign）产生线索（Lead），RM分配并跟进。 2. **客户准入与KYC**：完成企业基本信息、股权结构、受益所有人、经营范围等材料；形成KYC状态（PASSED / PENDING / EXPIRED）。 3. **账户开立**：开立对公结算账户（BASIC/GENERAL/SPECIAL），记录归属分行与状态（ACTIVE/FROZEN/CLOSED）。 4. **存款产品匹配与报价**： - 活期/通知：偏重流动性管理、资金波动； - 定期/结构性：偏重收益与期限管理； - 如需利率上浮或金额过大，触发**定价/大额审批**。 5. **合同开立（DepositContract）**：记录产品、期限、本金、成交利率、是否自动续作、渠道等。 6. **资金划转与交易流水（DepositTransaction）**： - OPEN：开立入账； - ADD/WITHDRAW：追加/部分支取； - INTEREST：利息入账； - CLOSE：到期本息转回结算账户或提前支取关闭。 7. **应计与入账（InterestAccrual）**： - DAILY：按日应计； - MATURITY：到期一次性计提/入账（简化示例）。 8. **到期续作**：自动续作或RM人工续作；到期集中度高时需提前提醒客户以避免流失。 ### 1.3 常见业务规则（示例） - 定期/结构性起存金额通常较高（如100万/500万），且一般不允许提前支取（或提前支取按活期计息）。 - 任何**KYC未通过或过期**的客户原则上不得新增高风险产品或大额交易，需先完成更新。 - 利率上浮超过阈值（如20bp）或单笔金额超过阈值（如3000万），需发起审批并留痕。	## 1) 《对公存款业务流程说明》 (business_process.md) ### 1.1 角色与职责 - **客户经理（RM）**：维护企业客户、进行资金归集与存款产品推荐、报价谈判、发起审批、跟进到期续作。 - **运营柜面/运营中心**：账户开立、合同录入、对账、到期处理、凭证归档。 - **授权审批人**：大额/利率上浮/结构性存款等特殊情形的审批。 - **风险合规（KYC/AML）**：客户尽调、受益所有人识别、风险等级评估、异常交易监测。 ### 1.2 典型流程（从线索到存款） 1. **营销活动/线索获取**：通过活动（Campaign）产生线索（Lead），RM分配并跟进。 2. **客户准入与KYC**：完成企业基本信息、股权结构、受益所有人、经营范围等材料；形成KYC状态（PASSED / PENDING / EXPIRED）。 3. **账户开立**：开立对公结算账户（BASIC/GENERAL/SPECIAL），记录归属分行与状态（ACTIVE/FROZEN/CLOSED）。 4. **存款产品匹配与报价**： - 活期/通知：偏重流动性管理、资金波动； - 定期/结构性：偏重收益与期限管理 ...	{"category": "entity_type", "entity_type": "MaturityEvent", "entity_type_zh": "到期事件", "aliases": []}	2026-02-12T10:55:18.265208
25	1	4	对公存款业务流程说明.md	entity::4::changeevent	ChangeEvent	变更事件	## 1) 《对公存款业务流程说明》 (business_process.md) ### 1.1 角色与职责 - **客户经理（RM）**：维护企业客户、进行资金归集与存款产品推荐、报价谈判、发起审批、跟进到期续作。 - **运营柜面/运营中心**：账户开立、合同录入、对账、到期处理、凭证归档。 - **授权审批人**：大额/利率上浮/结构性存款等特殊情形的审批。 - **风险合规（KYC/AML）**：客户尽调、受益所有人识别、风险等级评估、异常交易监测。 ### 1.2 典型流程（从线索到存款） 1. **营销活动/线索获取**：通过活动（Campaign）产生线索（Lead），RM分配并跟进。 2. **客户准入与KYC**：完成企业基本信息、股权结构、受益所有人、经营范围等材料；形成KYC状态（PASSED / PENDING / EXPIRED）。 3. **账户开立**：开立对公结算账户（BASIC/GENERAL/SPECIAL），记录归属分行与状态（ACTIVE/FROZEN/CLOSED）。 4. **存款产品匹配与报价**： - 活期/通知：偏重流动性管理、资金波动； - 定期/结构性：偏重收益与期限管理； - 如需利率上浮或金额过大，触发**定价/大额审批**。 5. **合同开立（DepositContract）**：记录产品、期限、本金、成交利率、是否自动续作、渠道等。 6. **资金划转与交易流水（DepositTransaction）**： - OPEN：开立入账； - ADD/WITHDRAW：追加/部分支取； - INTEREST：利息入账； - CLOSE：到期本息转回结算账户或提前支取关闭。 7. **应计与入账（InterestAccrual）**： - DAILY：按日应计； - MATURITY：到期一次性计提/入账（简化示例）。 8. **到期续作**：自动续作或RM人工续作；到期集中度高时需提前提醒客户以避免流失。 ### 1.3 常见业务规则（示例） - 定期/结构性起存金额通常较高（如100万/500万），且一般不允许提前支取（或提前支取按活期计息）。 - 任何**KYC未通过或过期**的客户原则上不得新增高风险产品或大额交易，需先完成更新。 - 利率上浮超过阈值（如20bp）或单笔金额超过阈值（如3000万），需发起审批并留痕。	## 1) 《对公存款业务流程说明》 (business_process.md) ### 1.1 角色与职责 - **客户经理（RM）**：维护企业客户、进行资金归集与存款产品推荐、报价谈判、发起审批、跟进到期续作。 - **运营柜面/运营中心**：账户开立、合同录入、对账、到期处理、凭证归档。 - **授权审批人**：大额/利率上浮/结构性存款等特殊情形的审批。 - **风险合规（KYC/AML）**：客户尽调、受益所有人识别、风险等级评估、异常交易监测。 ### 1.2 典型流程（从线索到存款） 1. **营销活动/线索获取**：通过活动（Campaign）产生线索（Lead），RM分配并跟进。 2. **客户准入与KYC**：完成企业基本信息、股权结构、受益所有人、经营范围等材料；形成KYC状态（PASSED / PENDING / EXPIRED）。 3. **账户开立**：开立对公结算账户（BASIC/GENERAL/SPECIAL），记录归属分行与状态（ACTIVE/FROZEN/CLOSED）。 4. **存款产品匹配与报价**： - 活期/通知：偏重流动性管理、资金波动； - 定期/结构性：偏重收益与期限管理 ...	{"category": "entity_type", "entity_type": "ChangeEvent", "entity_type_zh": "变更事件", "aliases": []}	2026-02-12T10:55:18.265208
26	1	4	对公存款业务流程说明.md	entity::4::completionevent	CompletionEvent	完成事件	## 1) 《对公存款业务流程说明》 (business_process.md) ### 1.1 角色与职责 - **客户经理（RM）**：维护企业客户、进行资金归集与存款产品推荐、报价谈判、发起审批、跟进到期续作。 - **运营柜面/运营中心**：账户开立、合同录入、对账、到期处理、凭证归档。 - **授权审批人**：大额/利率上浮/结构性存款等特殊情形的审批。 - **风险合规（KYC/AML）**：客户尽调、受益所有人识别、风险等级评估、异常交易监测。 ### 1.2 典型流程（从线索到存款） 1. **营销活动/线索获取**：通过活动（Campaign）产生线索（Lead），RM分配并跟进。 2. **客户准入与KYC**：完成企业基本信息、股权结构、受益所有人、经营范围等材料；形成KYC状态（PASSED / PENDING / EXPIRED）。 3. **账户开立**：开立对公结算账户（BASIC/GENERAL/SPECIAL），记录归属分行与状态（ACTIVE/FROZEN/CLOSED）。 4. **存款产品匹配与报价**： - 活期/通知：偏重流动性管理、资金波动； - 定期/结构性：偏重收益与期限管理； - 如需利率上浮或金额过大，触发**定价/大额审批**。 5. **合同开立（DepositContract）**：记录产品、期限、本金、成交利率、是否自动续作、渠道等。 6. **资金划转与交易流水（DepositTransaction）**： - OPEN：开立入账； - ADD/WITHDRAW：追加/部分支取； - INTEREST：利息入账； - CLOSE：到期本息转回结算账户或提前支取关闭。 7. **应计与入账（InterestAccrual）**： - DAILY：按日应计； - MATURITY：到期一次性计提/入账（简化示例）。 8. **到期续作**：自动续作或RM人工续作；到期集中度高时需提前提醒客户以避免流失。 ### 1.3 常见业务规则（示例） - 定期/结构性起存金额通常较高（如100万/500万），且一般不允许提前支取（或提前支取按活期计息）。 - 任何**KYC未通过或过期**的客户原则上不得新增高风险产品或大额交易，需先完成更新。 - 利率上浮超过阈值（如20bp）或单笔金额超过阈值（如3000万），需发起审批并留痕。	## 1) 《对公存款业务流程说明》 (business_process.md) ### 1.1 角色与职责 - **客户经理（RM）**：维护企业客户、进行资金归集与存款产品推荐、报价谈判、发起审批、跟进到期续作。 - **运营柜面/运营中心**：账户开立、合同录入、对账、到期处理、凭证归档。 - **授权审批人**：大额/利率上浮/结构性存款等特殊情形的审批。 - **风险合规（KYC/AML）**：客户尽调、受益所有人识别、风险等级评估、异常交易监测。 ### 1.2 典型流程（从线索到存款） 1. **营销活动/线索获取**：通过活动（Campaign）产生线索（Lead），RM分配并跟进。 2. **客户准入与KYC**：完成企业基本信息、股权结构、受益所有人、经营范围等材料；形成KYC状态（PASSED / PENDING / EXPIRED）。 3. **账户开立**：开立对公结算账户（BASIC/GENERAL/SPECIAL），记录归属分行与状态（ACTIVE/FROZEN/CLOSED）。 4. **存款产品匹配与报价**： - 活期/通知：偏重流动性管理、资金波动； - 定期/结构性：偏重收益与期限管理 ...	{"category": "entity_type", "entity_type": "CompletionEvent", "entity_type_zh": "完成事件", "aliases": []}	2026-02-12T10:55:18.265208
27	1	1	风险合规提示：对公存款异常监测.md	entity::1::风险合规提示对公存款异常监测	风险合规提示：对公存款异常监测	风险合规提示：对公存款异常监测	## 4) 《风险合规提示：对公存款异常监测》 (risk_notes.md) - **频繁支取**：30天内同一合同/账户出现多次WITHDRAW，需核验真实交易背景与资金用途。 - **KYC状态异常**：EXPIRED或PENDING客户若出现新增大额合同，需阻断并补齐材料。 - **资金回流识别**：到期CLOSE后短时间内再次OPEN，可能是正常续作，也可能是资金循环，需要结合客户经营情况判断。 - **利率异常**：成交利率显著高于基础利率但未见审批记录，属于流程缺陷，需要稽核。	## 4) 《风险合规提示：对公存款异常监测》 (risk_notes.md) - **频繁支取**：30天内同一合同/账户出现多次WITHDRAW，需核验真实交易背景与资金用途。 - **KYC状态异常**：EXPIRED或PENDING客户若出现新增大额合同，需阻断并补齐材料。 - **资金回流识别**：到期CLOSE后短时间内再次OPEN，可能是正常续作，也可能是资金循环，需要结合客户经营情况判断。 - **利率异常**：成交利率显著高于基础利率但未见审批记录，属于流程缺陷，需要稽核。	{"category": "entity_type", "entity_type": "风险合规提示：对公存款异常监测", "entity_type_zh": "风险合规提示：对公存款异常监测", "aliases": []}	2026-02-12T10:55:18.265208
28	1	1	风险合规提示：对公存款异常监测.md	entity::1::close	CLOSE	CLOSE	## 4) 《风险合规提示：对公存款异常监测》 (risk_notes.md) - **频繁支取**：30天内同一合同/账户出现多次WITHDRAW，需核验真实交易背景与资金用途。 - **KYC状态异常**：EXPIRED或PENDING客户若出现新增大额合同，需阻断并补齐材料。 - **资金回流识别**：到期CLOSE后短时间内再次OPEN，可能是正常续作，也可能是资金循环，需要结合客户经营情况判断。 - **利率异常**：成交利率显著高于基础利率但未见审批记录，属于流程缺陷，需要稽核。	## 4) 《风险合规提示：对公存款异常监测》 (risk_notes.md) - **频繁支取**：30天内同一合同/账户出现多次WITHDRAW，需核验真实交易背景与资金用途。 - **KYC状态异常**：EXPIRED或PENDING客户若出现新增大额合同，需阻断并补齐材料。 - **资金回流识别**：到期CLOSE后短时间内再次OPEN，可能是正常续作，也可能是资金循环，需要结合客户经营情况判断。 - **利率异常**：成交利率显著高于基础利率但未见审批记录，属于流程缺陷，需要稽核。	{"category": "entity_type", "entity_type": "CLOSE", "entity_type_zh": "CLOSE", "aliases": []}	2026-02-12T10:55:18.265208
29	1	1	风险合规提示：对公存款异常监测.md	entity::1::天内同一合同	天内同一合同	天内同一合同	## 4) 《风险合规提示：对公存款异常监测》 (risk_notes.md) - **频繁支取**：30天内同一合同/账户出现多次WITHDRAW，需核验真实交易背景与资金用途。 - **KYC状态异常**：EXPIRED或PENDING客户若出现新增大额合同，需阻断并补齐材料。 - **资金回流识别**：到期CLOSE后短时间内再次OPEN，可能是正常续作，也可能是资金循环，需要结合客户经营情况判断。 - **利率异常**：成交利率显著高于基础利率但未见审批记录，属于流程缺陷，需要稽核。	## 4) 《风险合规提示：对公存款异常监测》 (risk_notes.md) - **频繁支取**：30天内同一合同/账户出现多次WITHDRAW，需核验真实交易背景与资金用途。 - **KYC状态异常**：EXPIRED或PENDING客户若出现新增大额合同，需阻断并补齐材料。 - **资金回流识别**：到期CLOSE后短时间内再次OPEN，可能是正常续作，也可能是资金循环，需要结合客户经营情况判断。 - **利率异常**：成交利率显著高于基础利率但未见审批记录，属于流程缺陷，需要稽核。	{"category": "entity_type", "entity_type": "天内同一合同", "entity_type_zh": "天内同一合同", "aliases": []}	2026-02-12T10:55:18.265208
30	1	1	风险合规提示：对公存款异常监测.md	entity::1::属于流程缺陷	属于流程缺陷	属于流程缺陷	## 4) 《风险合规提示：对公存款异常监测》 (risk_notes.md) - **频繁支取**：30天内同一合同/账户出现多次WITHDRAW，需核验真实交易背景与资金用途。 - **KYC状态异常**：EXPIRED或PENDING客户若出现新增大额合同，需阻断并补齐材料。 - **资金回流识别**：到期CLOSE后短时间内再次OPEN，可能是正常续作，也可能是资金循环，需要结合客户经营情况判断。 - **利率异常**：成交利率显著高于基础利率但未见审批记录，属于流程缺陷，需要稽核。	## 4) 《风险合规提示：对公存款异常监测》 (risk_notes.md) - **频繁支取**：30天内同一合同/账户出现多次WITHDRAW，需核验真实交易背景与资金用途。 - **KYC状态异常**：EXPIRED或PENDING客户若出现新增大额合同，需阻断并补齐材料。 - **资金回流识别**：到期CLOSE后短时间内再次OPEN，可能是正常续作，也可能是资金循环，需要结合客户经营情况判断。 - **利率异常**：成交利率显著高于基础利率但未见审批记录，属于流程缺陷，需要稽核。	{"category": "entity_type", "entity_type": "属于流程缺陷", "entity_type_zh": "属于流程缺陷", "aliases": []}	2026-02-12T10:55:18.265208
31	1	1	风险合规提示：对公存款异常监测.md	entity::1::账户出现多次	账户出现多次	账户出现多次	## 4) 《风险合规提示：对公存款异常监测》 (risk_notes.md) - **频繁支取**：30天内同一合同/账户出现多次WITHDRAW，需核验真实交易背景与资金用途。 - **KYC状态异常**：EXPIRED或PENDING客户若出现新增大额合同，需阻断并补齐材料。 - **资金回流识别**：到期CLOSE后短时间内再次OPEN，可能是正常续作，也可能是资金循环，需要结合客户经营情况判断。 - **利率异常**：成交利率显著高于基础利率但未见审批记录，属于流程缺陷，需要稽核。	## 4) 《风险合规提示：对公存款异常监测》 (risk_notes.md) - **频繁支取**：30天内同一合同/账户出现多次WITHDRAW，需核验真实交易背景与资金用途。 - **KYC状态异常**：EXPIRED或PENDING客户若出现新增大额合同，需阻断并补齐材料。 - **资金回流识别**：到期CLOSE后短时间内再次OPEN，可能是正常续作，也可能是资金循环，需要结合客户经营情况判断。 - **利率异常**：成交利率显著高于基础利率但未见审批记录，属于流程缺陷，需要稽核。	{"category": "entity_type", "entity_type": "账户出现多次", "entity_type_zh": "账户出现多次", "aliases": []}	2026-02-12T10:55:18.265208
32	1	1	风险合规提示：对公存款异常监测.md	entity::1::风险合规提示	风险合规提示	风险合规提示	## 4) 《风险合规提示：对公存款异常监测》 (risk_notes.md) - **频繁支取**：30天内同一合同/账户出现多次WITHDRAW，需核验真实交易背景与资金用途。 - **KYC状态异常**：EXPIRED或PENDING客户若出现新增大额合同，需阻断并补齐材料。 - **资金回流识别**：到期CLOSE后短时间内再次OPEN，可能是正常续作，也可能是资金循环，需要结合客户经营情况判断。 - **利率异常**：成交利率显著高于基础利率但未见审批记录，属于流程缺陷，需要稽核。	## 4) 《风险合规提示：对公存款异常监测》 (risk_notes.md) - **频繁支取**：30天内同一合同/账户出现多次WITHDRAW，需核验真实交易背景与资金用途。 - **KYC状态异常**：EXPIRED或PENDING客户若出现新增大额合同，需阻断并补齐材料。 - **资金回流识别**：到期CLOSE后短时间内再次OPEN，可能是正常续作，也可能是资金循环，需要结合客户经营情况判断。 - **利率异常**：成交利率显著高于基础利率但未见审批记录，属于流程缺陷，需要稽核。	{"category": "entity_type", "entity_type": "风险合规提示", "entity_type_zh": "风险合规提示", "aliases": []}	2026-02-12T10:55:18.265208
33	1	1	风险合规提示：对公存款异常监测.md	entity::1::expired	EXPIRED	EXPIRED	## 4) 《风险合规提示：对公存款异常监测》 (risk_notes.md) - **频繁支取**：30天内同一合同/账户出现多次WITHDRAW，需核验真实交易背景与资金用途。 - **KYC状态异常**：EXPIRED或PENDING客户若出现新增大额合同，需阻断并补齐材料。 - **资金回流识别**：到期CLOSE后短时间内再次OPEN，可能是正常续作，也可能是资金循环，需要结合客户经营情况判断。 - **利率异常**：成交利率显著高于基础利率但未见审批记录，属于流程缺陷，需要稽核。	## 4) 《风险合规提示：对公存款异常监测》 (risk_notes.md) - **频繁支取**：30天内同一合同/账户出现多次WITHDRAW，需核验真实交易背景与资金用途。 - **KYC状态异常**：EXPIRED或PENDING客户若出现新增大额合同，需阻断并补齐材料。 - **资金回流识别**：到期CLOSE后短时间内再次OPEN，可能是正常续作，也可能是资金循环，需要结合客户经营情况判断。 - **利率异常**：成交利率显著高于基础利率但未见审批记录，属于流程缺陷，需要稽核。	{"category": "entity_type", "entity_type": "EXPIRED", "entity_type_zh": "EXPIRED", "aliases": []}	2026-02-12T10:55:18.265208
34	1	1	风险合规提示：对公存款异常监测.md	entity::1::pending	PENDING	PENDING	## 4) 《风险合规提示：对公存款异常监测》 (risk_notes.md) - **频繁支取**：30天内同一合同/账户出现多次WITHDRAW，需核验真实交易背景与资金用途。 - **KYC状态异常**：EXPIRED或PENDING客户若出现新增大额合同，需阻断并补齐材料。 - **资金回流识别**：到期CLOSE后短时间内再次OPEN，可能是正常续作，也可能是资金循环，需要结合客户经营情况判断。 - **利率异常**：成交利率显著高于基础利率但未见审批记录，属于流程缺陷，需要稽核。	## 4) 《风险合规提示：对公存款异常监测》 (risk_notes.md) - **频繁支取**：30天内同一合同/账户出现多次WITHDRAW，需核验真实交易背景与资金用途。 - **KYC状态异常**：EXPIRED或PENDING客户若出现新增大额合同，需阻断并补齐材料。 - **资金回流识别**：到期CLOSE后短时间内再次OPEN，可能是正常续作，也可能是资金循环，需要结合客户经营情况判断。 - **利率异常**：成交利率显著高于基础利率但未见审批记录，属于流程缺陷，需要稽核。	{"category": "entity_type", "entity_type": "PENDING", "entity_type_zh": "PENDING", "aliases": []}	2026-02-12T10:55:18.265208
35	1	1	风险合规提示：对公存款异常监测.md	entity::1::但未见审批记录	但未见审批记录	但未见审批记录	## 4) 《风险合规提示：对公存款异常监测》 (risk_notes.md) - **频繁支取**：30天内同一合同/账户出现多次WITHDRAW，需核验真实交易背景与资金用途。 - **KYC状态异常**：EXPIRED或PENDING客户若出现新增大额合同，需阻断并补齐材料。 - **资金回流识别**：到期CLOSE后短时间内再次OPEN，可能是正常续作，也可能是资金循环，需要结合客户经营情况判断。 - **利率异常**：成交利率显著高于基础利率但未见审批记录，属于流程缺陷，需要稽核。	## 4) 《风险合规提示：对公存款异常监测》 (risk_notes.md) - **频繁支取**：30天内同一合同/账户出现多次WITHDRAW，需核验真实交易背景与资金用途。 - **KYC状态异常**：EXPIRED或PENDING客户若出现新增大额合同，需阻断并补齐材料。 - **资金回流识别**：到期CLOSE后短时间内再次OPEN，可能是正常续作，也可能是资金循环，需要结合客户经营情况判断。 - **利率异常**：成交利率显著高于基础利率但未见审批记录，属于流程缺陷，需要稽核。	{"category": "entity_type", "entity_type": "但未见审批记录", "entity_type_zh": "但未见审批记录", "aliases": []}	2026-02-12T10:55:18.265208
36	1	1	风险合规提示：对公存款异常监测.md	entity::1::withdraw	WITHDRAW	WITHDRAW	## 4) 《风险合规提示：对公存款异常监测》 (risk_notes.md) - **频繁支取**：30天内同一合同/账户出现多次WITHDRAW，需核验真实交易背景与资金用途。 - **KYC状态异常**：EXPIRED或PENDING客户若出现新增大额合同，需阻断并补齐材料。 - **资金回流识别**：到期CLOSE后短时间内再次OPEN，可能是正常续作，也可能是资金循环，需要结合客户经营情况判断。 - **利率异常**：成交利率显著高于基础利率但未见审批记录，属于流程缺陷，需要稽核。	## 4) 《风险合规提示：对公存款异常监测》 (risk_notes.md) - **频繁支取**：30天内同一合同/账户出现多次WITHDRAW，需核验真实交易背景与资金用途。 - **KYC状态异常**：EXPIRED或PENDING客户若出现新增大额合同，需阻断并补齐材料。 - **资金回流识别**：到期CLOSE后短时间内再次OPEN，可能是正常续作，也可能是资金循环，需要结合客户经营情况判断。 - **利率异常**：成交利率显著高于基础利率但未见审批记录，属于流程缺陷，需要稽核。	{"category": "entity_type", "entity_type": "WITHDRAW", "entity_type_zh": "WITHDRAW", "aliases": []}	2026-02-12T10:55:18.265208
\.


--
-- TOC entry 3435 (class 0 OID 24698)
-- Dependencies: 218
-- Data for Name: unstructured_data_events; Type: TABLE DATA; Schema: public; Owner: root
--

COPY public.unstructured_data_events (id, workspace_id, source_doc_id, source_doc_name, record_key, record_name, record_zh_name, source_content, content_excerpt, attributes_json, created_at) FROM stdin;
1	1	1	风险合规提示：对公存款异常监测.md	event::6ee995ba8618	ExceptionEvent	利率异常审批缺失	## 4) 《风险合规提示：对公存款异常监测》 (risk_notes.md) - **频繁支取**：30天内同一合同/账户出现多次WITHDRAW，需核验真实交易背景与资金用途。 - **KYC状态异常**：EXPIRED或PENDING客户若出现新增大额合同，需阻断并补齐材料。 - **资金回流识别**：到期CLOSE后短时间内再次OPEN，可能是正常续作，也可能是资金循环，需要结合客户经营情况判断。 - **利率异常**：成交利率显著高于基础利率但未见审批记录，属于流程缺陷，需要稽核。	成交利率显著高于基础利率但未见审批记录	{"category": "event", "event_class": "ExceptionEvent", "event_nature": "event", "action": "", "participants": [{"role": "has_contract", "role_zh_name": "涉及合同", "target_class": "deposit_contract"}, {"role": "has_approval", "role_zh_name": "审批记录", "target_class": "approval_request"}], "support": {"evidence": [{"doc_id": "1", "quote": "成交利率显著高于基础利率但未见审批记录"}]}, "quote": "成交利率显著高于基础利率但未见审批记录", "source": "llm", "confidence": 0.9, "event_name": "Event_001"}	2026-02-12T10:55:18.356800
2	1	1	风险合规提示：对公存款异常监测.md	event::e0d64c0b5a7a	ExceptionEvent	KYC状态异常新增合同	## 4) 《风险合规提示：对公存款异常监测》 (risk_notes.md) - **频繁支取**：30天内同一合同/账户出现多次WITHDRAW，需核验真实交易背景与资金用途。 - **KYC状态异常**：EXPIRED或PENDING客户若出现新增大额合同，需阻断并补齐材料。 - **资金回流识别**：到期CLOSE后短时间内再次OPEN，可能是正常续作，也可能是资金循环，需要结合客户经营情况判断。 - **利率异常**：成交利率显著高于基础利率但未见审批记录，属于流程缺陷，需要稽核。	EXPIRED或PENDING客户若出现新增大额合同	{"category": "event", "event_class": "ExceptionEvent", "event_nature": "event", "action": "", "participants": [{"role": "has_customer", "role_zh_name": "涉及客户", "target_class": "corp_customer"}, {"role": "has_contract", "role_zh_name": "新增合同", "target_class": "deposit_contract"}, {"role": "has_kyc_status", "role_zh_name": "KYC状态", "target_class": "KYCStatus"}], "support": {"evidence": [{"doc_id": "1", "quote": "EXPIRED或PENDING客户若出现新增大额合同"}]}, "quote": "EXPIRED或PENDING客户若出现新增大额合同", "source": "llm", "confidence": 0.9, "event_name": "Event_002"}	2026-02-12T10:55:18.356800
3	1	1	风险合规提示：对公存款异常监测.md	event::2420611f599c	ExceptionEvent	频繁支取交易	## 4) 《风险合规提示：对公存款异常监测》 (risk_notes.md) - **频繁支取**：30天内同一合同/账户出现多次WITHDRAW，需核验真实交易背景与资金用途。 - **KYC状态异常**：EXPIRED或PENDING客户若出现新增大额合同，需阻断并补齐材料。 - **资金回流识别**：到期CLOSE后短时间内再次OPEN，可能是正常续作，也可能是资金循环，需要结合客户经营情况判断。 - **利率异常**：成交利率显著高于基础利率但未见审批记录，属于流程缺陷，需要稽核。	30天内同一合同/账户出现多次WITHDRAW	{"category": "event", "event_class": "ExceptionEvent", "event_nature": "event", "action": "", "participants": [{"role": "has_contract", "role_zh_name": "涉及合同", "target_class": "deposit_contract"}, {"role": "has_account", "role_zh_name": "涉及账户", "target_class": "corp_account"}, {"role": "has_transaction", "role_zh_name": "交易记录", "target_class": "deposit_txn"}], "support": {"evidence": [{"doc_id": "1", "quote": "30天内同一合同/账户出现多次WITHDRAW"}]}, "quote": "30天内同一合同/账户出现多次WITHDRAW", "source": "llm", "confidence": 0.9, "event_name": "Event_003"}	2026-02-12T10:55:18.356800
4	1	1	风险合规提示：对公存款异常监测.md	event::0f680491d634	StateChangeEvent	资金回流识别	## 4) 《风险合规提示：对公存款异常监测》 (risk_notes.md) - **频繁支取**：30天内同一合同/账户出现多次WITHDRAW，需核验真实交易背景与资金用途。 - **KYC状态异常**：EXPIRED或PENDING客户若出现新增大额合同，需阻断并补齐材料。 - **资金回流识别**：到期CLOSE后短时间内再次OPEN，可能是正常续作，也可能是资金循环，需要结合客户经营情况判断。 - **利率异常**：成交利率显著高于基础利率但未见审批记录，属于流程缺陷，需要稽核。	到期CLOSE后短时间内再次OPEN	{"category": "event", "event_class": "StateChangeEvent", "event_nature": "event", "action": "", "participants": [{"role": "has_contract", "role_zh_name": "涉及合同", "target_class": "deposit_contract"}, {"role": "has_transaction", "role_zh_name": "关闭交易", "target_class": "deposit_txn"}, {"role": "has_transaction", "role_zh_name": "重新开立交易", "target_class": "deposit_txn"}], "support": {"evidence": [{"doc_id": "1", "quote": "到期CLOSE后短时间内再次OPEN"}]}, "quote": "到期CLOSE后短时间内再次OPEN", "source": "llm", "confidence": 0.9, "event_name": "Event_004"}	2026-02-12T10:55:18.356800
5	1	4	对公存款业务流程说明.md	event::919e377c7a9f	ContractAction	存款合同开立	## 1) 《对公存款业务流程说明》 (business_process.md) ### 1.1 角色与职责 - **客户经理（RM）**：维护企业客户、进行资金归集与存款产品推荐、报价谈判、发起审批、跟进到期续作。 - **运营柜面/运营中心**：账户开立、合同录入、对账、到期处理、凭证归档。 - **授权审批人**：大额/利率上浮/结构性存款等特殊情形的审批。 - **风险合规（KYC/AML）**：客户尽调、受益所有人识别、风险等级评估、异常交易监测。 ### 1.2 典型流程（从线索到存款） 1. **营销活动/线索获取**：通过活动（Campaign）产生线索（Lead），RM分配并跟进。 2. **客户准入与KYC**：完成企业基本信息、股权结构、受益所有人、经营范围等材料；形成KYC状态（PASSED / PENDING / EXPIRED）。 3. **账户开立**：开立对公结算账户（BASIC/GENERAL/SPECIAL），记录归属分行与状态（ACTIVE/FROZEN/CLOSED）。 4. **存款产品匹配与报价**： - 活期/通知：偏重流动性管理、资金波动； - 定期/结构性：偏重收益与期限管理； - 如需利率上浮或金额过大，触发**定价/大额审批**。 5. **合同开立（DepositContract）**：记录产品、期限、本金、成交利率、是否自动续作、渠道等。 6. **资金划转与交易流水（DepositTransaction）**： - OPEN：开立入账； - ADD/WITHDRAW：追加/部分支取； - INTEREST：利息入账； - CLOSE：到期本息转回结算账户或提前支取关闭。 7. **应计与入账（InterestAccrual）**： - DAILY：按日应计； - MATURITY：到期一次性计提/入账（简化示例）。 8. **到期续作**：自动续作或RM人工续作；到期集中度高时需提前提醒客户以避免流失。 ### 1.3 常见业务规则（示例） - 定期/结构性起存金额通常较高（如100万/500万），且一般不允许提前支取（或提前支取按活期计息）。 - 任何**KYC未通过或过期**的客户原则上不得新增高风险产品或大额交易，需先完成更新。 - 利率上浮超过阈值（如20bp）或单笔金额超过阈值（如3000万），需发起审批并留痕。	合同开立（DepositContract）：记录产品、期限、本金	{"category": "event", "event_class": "ContractAction", "event_nature": "action", "action": "开立", "participants": [{"role": "has_rm", "role_zh_name": "发起人", "target_class": "relationship_manager"}, {"role": "has_account", "role_zh_name": "所属账户", "target_class": "corp_account"}, {"role": "has_product", "role_zh_name": "存款产品", "target_class": "deposit_product"}], "support": {"evidence": [{"doc_id": "4", "quote": "合同开立（DepositContract）：记录产品、期限、本金"}]}, "quote": "合同开立（DepositContract）：记录产品、期限、本金", "source": "llm", "confidence": 0.9, "event_name": "Event_005"}	2026-02-12T10:55:18.356800
6	1	4	对公存款业务流程说明.md	event::f377b63e1ec2	ApprovalAction	利率上浮审批	## 1) 《对公存款业务流程说明》 (business_process.md) ### 1.1 角色与职责 - **客户经理（RM）**：维护企业客户、进行资金归集与存款产品推荐、报价谈判、发起审批、跟进到期续作。 - **运营柜面/运营中心**：账户开立、合同录入、对账、到期处理、凭证归档。 - **授权审批人**：大额/利率上浮/结构性存款等特殊情形的审批。 - **风险合规（KYC/AML）**：客户尽调、受益所有人识别、风险等级评估、异常交易监测。 ### 1.2 典型流程（从线索到存款） 1. **营销活动/线索获取**：通过活动（Campaign）产生线索（Lead），RM分配并跟进。 2. **客户准入与KYC**：完成企业基本信息、股权结构、受益所有人、经营范围等材料；形成KYC状态（PASSED / PENDING / EXPIRED）。 3. **账户开立**：开立对公结算账户（BASIC/GENERAL/SPECIAL），记录归属分行与状态（ACTIVE/FROZEN/CLOSED）。 4. **存款产品匹配与报价**： - 活期/通知：偏重流动性管理、资金波动； - 定期/结构性：偏重收益与期限管理； - 如需利率上浮或金额过大，触发**定价/大额审批**。 5. **合同开立（DepositContract）**：记录产品、期限、本金、成交利率、是否自动续作、渠道等。 6. **资金划转与交易流水（DepositTransaction）**： - OPEN：开立入账； - ADD/WITHDRAW：追加/部分支取； - INTEREST：利息入账； - CLOSE：到期本息转回结算账户或提前支取关闭。 7. **应计与入账（InterestAccrual）**： - DAILY：按日应计； - MATURITY：到期一次性计提/入账（简化示例）。 8. **到期续作**：自动续作或RM人工续作；到期集中度高时需提前提醒客户以避免流失。 ### 1.3 常见业务规则（示例） - 定期/结构性起存金额通常较高（如100万/500万），且一般不允许提前支取（或提前支取按活期计息）。 - 任何**KYC未通过或过期**的客户原则上不得新增高风险产品或大额交易，需先完成更新。 - 利率上浮超过阈值（如20bp）或单笔金额超过阈值（如3000万），需发起审批并留痕。	如需利率上浮或金额过大，触发定价/大额审批	{"category": "event", "event_class": "ApprovalAction", "event_nature": "action", "action": "审批", "participants": [{"role": "has_rm", "role_zh_name": "发起人", "target_class": "relationship_manager"}, {"role": "has_contract", "role_zh_name": "涉及合同", "target_class": "deposit_contract"}, {"role": "has_approver", "role_zh_name": "审批人", "target_class": "Approver"}], "support": {"evidence": [{"doc_id": "4", "quote": "如需利率上浮或金额过大，触发定价/大额审批"}]}, "quote": "如需利率上浮或金额过大，触发定价/大额审批", "source": "llm", "confidence": 0.9, "event_name": "Event_006"}	2026-02-12T10:55:18.356800
7	1	4	对公存款业务流程说明.md	event::daef64287ec9	FinancialAction	利息计提入账	## 1) 《对公存款业务流程说明》 (business_process.md) ### 1.1 角色与职责 - **客户经理（RM）**：维护企业客户、进行资金归集与存款产品推荐、报价谈判、发起审批、跟进到期续作。 - **运营柜面/运营中心**：账户开立、合同录入、对账、到期处理、凭证归档。 - **授权审批人**：大额/利率上浮/结构性存款等特殊情形的审批。 - **风险合规（KYC/AML）**：客户尽调、受益所有人识别、风险等级评估、异常交易监测。 ### 1.2 典型流程（从线索到存款） 1. **营销活动/线索获取**：通过活动（Campaign）产生线索（Lead），RM分配并跟进。 2. **客户准入与KYC**：完成企业基本信息、股权结构、受益所有人、经营范围等材料；形成KYC状态（PASSED / PENDING / EXPIRED）。 3. **账户开立**：开立对公结算账户（BASIC/GENERAL/SPECIAL），记录归属分行与状态（ACTIVE/FROZEN/CLOSED）。 4. **存款产品匹配与报价**： - 活期/通知：偏重流动性管理、资金波动； - 定期/结构性：偏重收益与期限管理； - 如需利率上浮或金额过大，触发**定价/大额审批**。 5. **合同开立（DepositContract）**：记录产品、期限、本金、成交利率、是否自动续作、渠道等。 6. **资金划转与交易流水（DepositTransaction）**： - OPEN：开立入账； - ADD/WITHDRAW：追加/部分支取； - INTEREST：利息入账； - CLOSE：到期本息转回结算账户或提前支取关闭。 7. **应计与入账（InterestAccrual）**： - DAILY：按日应计； - MATURITY：到期一次性计提/入账（简化示例）。 8. **到期续作**：自动续作或RM人工续作；到期集中度高时需提前提醒客户以避免流失。 ### 1.3 常见业务规则（示例） - 定期/结构性起存金额通常较高（如100万/500万），且一般不允许提前支取（或提前支取按活期计息）。 - 任何**KYC未通过或过期**的客户原则上不得新增高风险产品或大额交易，需先完成更新。 - 利率上浮超过阈值（如20bp）或单笔金额超过阈值（如3000万），需发起审批并留痕。	应计与入账（InterestAccrual）：按日应计	{"category": "event", "event_class": "FinancialAction", "event_nature": "action", "action": "计提", "participants": [{"role": "has_contract", "role_zh_name": "涉及合同", "target_class": "deposit_contract"}, {"role": "has_accrual", "role_zh_name": "利息计提", "target_class": "interest_accrual"}, {"role": "has_transaction", "role_zh_name": "入账交易", "target_class": "deposit_txn"}], "support": {"evidence": [{"doc_id": "4", "quote": "应计与入账（InterestAccrual）：按日应计"}]}, "quote": "应计与入账（InterestAccrual）：按日应计", "source": "llm", "confidence": 0.9, "event_name": "Event_007"}	2026-02-12T10:55:18.356800
8	1	4	对公存款业务流程说明.md	event::b09c7142ab49	RenewalAction	到期续作处理	## 1) 《对公存款业务流程说明》 (business_process.md) ### 1.1 角色与职责 - **客户经理（RM）**：维护企业客户、进行资金归集与存款产品推荐、报价谈判、发起审批、跟进到期续作。 - **运营柜面/运营中心**：账户开立、合同录入、对账、到期处理、凭证归档。 - **授权审批人**：大额/利率上浮/结构性存款等特殊情形的审批。 - **风险合规（KYC/AML）**：客户尽调、受益所有人识别、风险等级评估、异常交易监测。 ### 1.2 典型流程（从线索到存款） 1. **营销活动/线索获取**：通过活动（Campaign）产生线索（Lead），RM分配并跟进。 2. **客户准入与KYC**：完成企业基本信息、股权结构、受益所有人、经营范围等材料；形成KYC状态（PASSED / PENDING / EXPIRED）。 3. **账户开立**：开立对公结算账户（BASIC/GENERAL/SPECIAL），记录归属分行与状态（ACTIVE/FROZEN/CLOSED）。 4. **存款产品匹配与报价**： - 活期/通知：偏重流动性管理、资金波动； - 定期/结构性：偏重收益与期限管理； - 如需利率上浮或金额过大，触发**定价/大额审批**。 5. **合同开立（DepositContract）**：记录产品、期限、本金、成交利率、是否自动续作、渠道等。 6. **资金划转与交易流水（DepositTransaction）**： - OPEN：开立入账； - ADD/WITHDRAW：追加/部分支取； - INTEREST：利息入账； - CLOSE：到期本息转回结算账户或提前支取关闭。 7. **应计与入账（InterestAccrual）**： - DAILY：按日应计； - MATURITY：到期一次性计提/入账（简化示例）。 8. **到期续作**：自动续作或RM人工续作；到期集中度高时需提前提醒客户以避免流失。 ### 1.3 常见业务规则（示例） - 定期/结构性起存金额通常较高（如100万/500万），且一般不允许提前支取（或提前支取按活期计息）。 - 任何**KYC未通过或过期**的客户原则上不得新增高风险产品或大额交易，需先完成更新。 - 利率上浮超过阈值（如20bp）或单笔金额超过阈值（如3000万），需发起审批并留痕。	到期续作：自动续作或RM人工续作	{"category": "event", "event_class": "RenewalAction", "event_nature": "action", "action": "续作", "participants": [{"role": "has_rm", "role_zh_name": "跟进人", "target_class": "relationship_manager"}, {"role": "has_contract", "role_zh_name": "到期合同", "target_class": "deposit_contract"}, {"role": "has_customer", "role_zh_name": "客户", "target_class": "corp_customer"}], "support": {"evidence": [{"doc_id": "4", "quote": "到期续作：自动续作或RM人工续作"}]}, "quote": "到期续作：自动续作或RM人工续作", "source": "llm", "confidence": 0.9, "event_name": "Event_008"}	2026-02-12T10:55:18.356800
9	1	4	对公存款业务流程说明.md	event::712dad92f72e	BehaviorAction	交易	## 1) 《对公存款业务流程说明》 (business_process.md) ### 1.1 角色与职责 - **客户经理（RM）**：维护企业客户、进行资金归集与存款产品推荐、报价谈判、发起审批、跟进到期续作。 - **运营柜面/运营中心**：账户开立、合同录入、对账、到期处理、凭证归档。 - **授权审批人**：大额/利率上浮/结构性存款等特殊情形的审批。 - **风险合规（KYC/AML）**：客户尽调、受益所有人识别、风险等级评估、异常交易监测。 ### 1.2 典型流程（从线索到存款） 1. **营销活动/线索获取**：通过活动（Campaign）产生线索（Lead），RM分配并跟进。 2. **客户准入与KYC**：完成企业基本信息、股权结构、受益所有人、经营范围等材料；形成KYC状态（PASSED / PENDING / EXPIRED）。 3. **账户开立**：开立对公结算账户（BASIC/GENERAL/SPECIAL），记录归属分行与状态（ACTIVE/FROZEN/CLOSED）。 4. **存款产品匹配与报价**： - 活期/通知：偏重流动性管理、资金波动； - 定期/结构性：偏重收益与期限管理； - 如需利率上浮或金额过大，触发**定价/大额审批**。 5. **合同开立（DepositContract）**：记录产品、期限、本金、成交利率、是否自动续作、渠道等。 6. **资金划转与交易流水（DepositTransaction）**： - OPEN：开立入账； - ADD/WITHDRAW：追加/部分支取； - INTEREST：利息入账； - CLOSE：到期本息转回结算账户或提前支取关闭。 7. **应计与入账（InterestAccrual）**： - DAILY：按日应计； - MATURITY：到期一次性计提/入账（简化示例）。 8. **到期续作**：自动续作或RM人工续作；到期集中度高时需提前提醒客户以避免流失。 ### 1.3 常见业务规则（示例） - 定期/结构性起存金额通常较高（如100万/500万），且一般不允许提前支取（或提前支取按活期计息）。 - 任何**KYC未通过或过期**的客户原则上不得新增高风险产品或大额交易，需先完成更新。 - 利率上浮超过阈值（如20bp）或单笔金额超过阈值（如3000万），需发起审批并留痕。	异常交易监测	{"category": "event", "event_class": "BehaviorAction", "event_nature": "action", "action": "交易", "participants": [{"role": "has_actor", "target_class": "异常"}, {"role": "has_target", "target_class": "监测"}], "support": {}, "quote": "异常交易监测", "source": "rule"}	2026-02-12T10:55:18.356800
10	1	4	对公存款业务流程说明.md	event::d395c75e138e	BehaviorAction	交易	## 1) 《对公存款业务流程说明》 (business_process.md) ### 1.1 角色与职责 - **客户经理（RM）**：维护企业客户、进行资金归集与存款产品推荐、报价谈判、发起审批、跟进到期续作。 - **运营柜面/运营中心**：账户开立、合同录入、对账、到期处理、凭证归档。 - **授权审批人**：大额/利率上浮/结构性存款等特殊情形的审批。 - **风险合规（KYC/AML）**：客户尽调、受益所有人识别、风险等级评估、异常交易监测。 ### 1.2 典型流程（从线索到存款） 1. **营销活动/线索获取**：通过活动（Campaign）产生线索（Lead），RM分配并跟进。 2. **客户准入与KYC**：完成企业基本信息、股权结构、受益所有人、经营范围等材料；形成KYC状态（PASSED / PENDING / EXPIRED）。 3. **账户开立**：开立对公结算账户（BASIC/GENERAL/SPECIAL），记录归属分行与状态（ACTIVE/FROZEN/CLOSED）。 4. **存款产品匹配与报价**： - 活期/通知：偏重流动性管理、资金波动； - 定期/结构性：偏重收益与期限管理； - 如需利率上浮或金额过大，触发**定价/大额审批**。 5. **合同开立（DepositContract）**：记录产品、期限、本金、成交利率、是否自动续作、渠道等。 6. **资金划转与交易流水（DepositTransaction）**： - OPEN：开立入账； - ADD/WITHDRAW：追加/部分支取； - INTEREST：利息入账； - CLOSE：到期本息转回结算账户或提前支取关闭。 7. **应计与入账（InterestAccrual）**： - DAILY：按日应计； - MATURITY：到期一次性计提/入账（简化示例）。 8. **到期续作**：自动续作或RM人工续作；到期集中度高时需提前提醒客户以避免流失。 ### 1.3 常见业务规则（示例） - 定期/结构性起存金额通常较高（如100万/500万），且一般不允许提前支取（或提前支取按活期计息）。 - 任何**KYC未通过或过期**的客户原则上不得新增高风险产品或大额交易，需先完成更新。 - 利率上浮超过阈值（如20bp）或单笔金额超过阈值（如3000万），需发起审批并留痕。	资金划转与交易流水	{"category": "event", "event_class": "BehaviorAction", "event_nature": "action", "action": "交易", "participants": [{"role": "has_actor", "target_class": "资金划转与"}, {"role": "has_target", "target_class": "流水"}], "support": {}, "quote": "资金划转与交易流水", "source": "rule"}	2026-02-12T10:55:18.356800
11	1	4	对公存款业务流程说明.md	event::c4bb126572de	ApprovalAction	审批	## 1) 《对公存款业务流程说明》 (business_process.md) ### 1.1 角色与职责 - **客户经理（RM）**：维护企业客户、进行资金归集与存款产品推荐、报价谈判、发起审批、跟进到期续作。 - **运营柜面/运营中心**：账户开立、合同录入、对账、到期处理、凭证归档。 - **授权审批人**：大额/利率上浮/结构性存款等特殊情形的审批。 - **风险合规（KYC/AML）**：客户尽调、受益所有人识别、风险等级评估、异常交易监测。 ### 1.2 典型流程（从线索到存款） 1. **营销活动/线索获取**：通过活动（Campaign）产生线索（Lead），RM分配并跟进。 2. **客户准入与KYC**：完成企业基本信息、股权结构、受益所有人、经营范围等材料；形成KYC状态（PASSED / PENDING / EXPIRED）。 3. **账户开立**：开立对公结算账户（BASIC/GENERAL/SPECIAL），记录归属分行与状态（ACTIVE/FROZEN/CLOSED）。 4. **存款产品匹配与报价**： - 活期/通知：偏重流动性管理、资金波动； - 定期/结构性：偏重收益与期限管理； - 如需利率上浮或金额过大，触发**定价/大额审批**。 5. **合同开立（DepositContract）**：记录产品、期限、本金、成交利率、是否自动续作、渠道等。 6. **资金划转与交易流水（DepositTransaction）**： - OPEN：开立入账； - ADD/WITHDRAW：追加/部分支取； - INTEREST：利息入账； - CLOSE：到期本息转回结算账户或提前支取关闭。 7. **应计与入账（InterestAccrual）**： - DAILY：按日应计； - MATURITY：到期一次性计提/入账（简化示例）。 8. **到期续作**：自动续作或RM人工续作；到期集中度高时需提前提醒客户以避免流失。 ### 1.3 常见业务规则（示例） - 定期/结构性起存金额通常较高（如100万/500万），且一般不允许提前支取（或提前支取按活期计息）。 - 任何**KYC未通过或过期**的客户原则上不得新增高风险产品或大额交易，需先完成更新。 - 利率上浮超过阈值（如20bp）或单笔金额超过阈值（如3000万），需发起审批并留痕。	需发起审批并留	{"category": "event", "event_class": "ApprovalAction", "event_nature": "action", "action": "审批", "participants": [{"role": "has_actor", "target_class": "需发起"}, {"role": "has_target", "target_class": "并留"}], "support": {}, "quote": "需发起审批并留", "source": "rule"}	2026-02-12T10:55:18.356800
12	1	4	对公存款业务流程说明.md	event::b960ed2715ee	MaturityEvent	到期	## 1) 《对公存款业务流程说明》 (business_process.md) ### 1.1 角色与职责 - **客户经理（RM）**：维护企业客户、进行资金归集与存款产品推荐、报价谈判、发起审批、跟进到期续作。 - **运营柜面/运营中心**：账户开立、合同录入、对账、到期处理、凭证归档。 - **授权审批人**：大额/利率上浮/结构性存款等特殊情形的审批。 - **风险合规（KYC/AML）**：客户尽调、受益所有人识别、风险等级评估、异常交易监测。 ### 1.2 典型流程（从线索到存款） 1. **营销活动/线索获取**：通过活动（Campaign）产生线索（Lead），RM分配并跟进。 2. **客户准入与KYC**：完成企业基本信息、股权结构、受益所有人、经营范围等材料；形成KYC状态（PASSED / PENDING / EXPIRED）。 3. **账户开立**：开立对公结算账户（BASIC/GENERAL/SPECIAL），记录归属分行与状态（ACTIVE/FROZEN/CLOSED）。 4. **存款产品匹配与报价**： - 活期/通知：偏重流动性管理、资金波动； - 定期/结构性：偏重收益与期限管理； - 如需利率上浮或金额过大，触发**定价/大额审批**。 5. **合同开立（DepositContract）**：记录产品、期限、本金、成交利率、是否自动续作、渠道等。 6. **资金划转与交易流水（DepositTransaction）**： - OPEN：开立入账； - ADD/WITHDRAW：追加/部分支取； - INTEREST：利息入账； - CLOSE：到期本息转回结算账户或提前支取关闭。 7. **应计与入账（InterestAccrual）**： - DAILY：按日应计； - MATURITY：到期一次性计提/入账（简化示例）。 8. **到期续作**：自动续作或RM人工续作；到期集中度高时需提前提醒客户以避免流失。 ### 1.3 常见业务规则（示例） - 定期/结构性起存金额通常较高（如100万/500万），且一般不允许提前支取（或提前支取按活期计息）。 - 任何**KYC未通过或过期**的客户原则上不得新增高风险产品或大额交易，需先完成更新。 - 利率上浮超过阈值（如20bp）或单笔金额超过阈值（如3000万），需发起审批并留痕。	跟进到期	{"category": "event", "event_class": "MaturityEvent", "event_nature": "event", "action": "", "participants": [{"role": "has_participant", "target_class": "跟进"}], "support": {}, "quote": "跟进到期", "source": "rule"}	2026-02-12T10:55:18.356800
13	1	4	对公存款业务流程说明.md	event::49c9f14f1f82	ChangeEvent	波动	## 1) 《对公存款业务流程说明》 (business_process.md) ### 1.1 角色与职责 - **客户经理（RM）**：维护企业客户、进行资金归集与存款产品推荐、报价谈判、发起审批、跟进到期续作。 - **运营柜面/运营中心**：账户开立、合同录入、对账、到期处理、凭证归档。 - **授权审批人**：大额/利率上浮/结构性存款等特殊情形的审批。 - **风险合规（KYC/AML）**：客户尽调、受益所有人识别、风险等级评估、异常交易监测。 ### 1.2 典型流程（从线索到存款） 1. **营销活动/线索获取**：通过活动（Campaign）产生线索（Lead），RM分配并跟进。 2. **客户准入与KYC**：完成企业基本信息、股权结构、受益所有人、经营范围等材料；形成KYC状态（PASSED / PENDING / EXPIRED）。 3. **账户开立**：开立对公结算账户（BASIC/GENERAL/SPECIAL），记录归属分行与状态（ACTIVE/FROZEN/CLOSED）。 4. **存款产品匹配与报价**： - 活期/通知：偏重流动性管理、资金波动； - 定期/结构性：偏重收益与期限管理； - 如需利率上浮或金额过大，触发**定价/大额审批**。 5. **合同开立（DepositContract）**：记录产品、期限、本金、成交利率、是否自动续作、渠道等。 6. **资金划转与交易流水（DepositTransaction）**： - OPEN：开立入账； - ADD/WITHDRAW：追加/部分支取； - INTEREST：利息入账； - CLOSE：到期本息转回结算账户或提前支取关闭。 7. **应计与入账（InterestAccrual）**： - DAILY：按日应计； - MATURITY：到期一次性计提/入账（简化示例）。 8. **到期续作**：自动续作或RM人工续作；到期集中度高时需提前提醒客户以避免流失。 ### 1.3 常见业务规则（示例） - 定期/结构性起存金额通常较高（如100万/500万），且一般不允许提前支取（或提前支取按活期计息）。 - 任何**KYC未通过或过期**的客户原则上不得新增高风险产品或大额交易，需先完成更新。 - 利率上浮超过阈值（如20bp）或单笔金额超过阈值（如3000万），需发起审批并留痕。	资金波动	{"category": "event", "event_class": "ChangeEvent", "event_nature": "event", "action": "", "participants": [{"role": "has_participant", "target_class": "资金"}], "support": {}, "quote": "资金波动", "source": "rule"}	2026-02-12T10:55:18.356800
14	1	4	对公存款业务流程说明.md	event::8cff27d8816a	CompletionEvent	完成	## 1) 《对公存款业务流程说明》 (business_process.md) ### 1.1 角色与职责 - **客户经理（RM）**：维护企业客户、进行资金归集与存款产品推荐、报价谈判、发起审批、跟进到期续作。 - **运营柜面/运营中心**：账户开立、合同录入、对账、到期处理、凭证归档。 - **授权审批人**：大额/利率上浮/结构性存款等特殊情形的审批。 - **风险合规（KYC/AML）**：客户尽调、受益所有人识别、风险等级评估、异常交易监测。 ### 1.2 典型流程（从线索到存款） 1. **营销活动/线索获取**：通过活动（Campaign）产生线索（Lead），RM分配并跟进。 2. **客户准入与KYC**：完成企业基本信息、股权结构、受益所有人、经营范围等材料；形成KYC状态（PASSED / PENDING / EXPIRED）。 3. **账户开立**：开立对公结算账户（BASIC/GENERAL/SPECIAL），记录归属分行与状态（ACTIVE/FROZEN/CLOSED）。 4. **存款产品匹配与报价**： - 活期/通知：偏重流动性管理、资金波动； - 定期/结构性：偏重收益与期限管理； - 如需利率上浮或金额过大，触发**定价/大额审批**。 5. **合同开立（DepositContract）**：记录产品、期限、本金、成交利率、是否自动续作、渠道等。 6. **资金划转与交易流水（DepositTransaction）**： - OPEN：开立入账； - ADD/WITHDRAW：追加/部分支取； - INTEREST：利息入账； - CLOSE：到期本息转回结算账户或提前支取关闭。 7. **应计与入账（InterestAccrual）**： - DAILY：按日应计； - MATURITY：到期一次性计提/入账（简化示例）。 8. **到期续作**：自动续作或RM人工续作；到期集中度高时需提前提醒客户以避免流失。 ### 1.3 常见业务规则（示例） - 定期/结构性起存金额通常较高（如100万/500万），且一般不允许提前支取（或提前支取按活期计息）。 - 任何**KYC未通过或过期**的客户原则上不得新增高风险产品或大额交易，需先完成更新。 - 利率上浮超过阈值（如20bp）或单笔金额超过阈值（如3000万），需发起审批并留痕。	需先完成	{"category": "event", "event_class": "CompletionEvent", "event_nature": "event", "action": "", "participants": [{"role": "has_participant", "target_class": "需先"}], "support": {}, "quote": "需先完成", "source": "rule"}	2026-02-12T10:55:18.356800
15	1	1	风险合规提示：对公存款异常监测.md	event::b6a84286ff62	BehaviorAction	交易	## 4) 《风险合规提示：对公存款异常监测》 (risk_notes.md) - **频繁支取**：30天内同一合同/账户出现多次WITHDRAW，需核验真实交易背景与资金用途。 - **KYC状态异常**：EXPIRED或PENDING客户若出现新增大额合同，需阻断并补齐材料。 - **资金回流识别**：到期CLOSE后短时间内再次OPEN，可能是正常续作，也可能是资金循环，需要结合客户经营情况判断。 - **利率异常**：成交利率显著高于基础利率但未见审批记录，属于流程缺陷，需要稽核。	需核验真实交易背景	{"category": "event", "event_class": "BehaviorAction", "event_nature": "action", "action": "交易", "participants": [{"role": "has_actor", "target_class": "需核验真实"}, {"role": "has_target", "target_class": "背景"}], "support": {}, "quote": "需核验真实交易背景", "source": "rule"}	2026-02-12T10:55:18.356800
16	1	1	风险合规提示：对公存款异常监测.md	event::d5627a57dca0	ApprovalAction	审批	## 4) 《风险合规提示：对公存款异常监测》 (risk_notes.md) - **频繁支取**：30天内同一合同/账户出现多次WITHDRAW，需核验真实交易背景与资金用途。 - **KYC状态异常**：EXPIRED或PENDING客户若出现新增大额合同，需阻断并补齐材料。 - **资金回流识别**：到期CLOSE后短时间内再次OPEN，可能是正常续作，也可能是资金循环，需要结合客户经营情况判断。 - **利率异常**：成交利率显著高于基础利率但未见审批记录，属于流程缺陷，需要稽核。	成交利率显著高于基础利率但未见审批记录	{"category": "event", "event_class": "ApprovalAction", "event_nature": "action", "action": "审批", "participants": [{"role": "has_actor", "target_class": "成交利率显著高于基础利率但未见"}, {"role": "has_target", "target_class": "记录"}], "support": {}, "quote": "成交利率显著高于基础利率但未见审批记录", "source": "rule"}	2026-02-12T10:55:18.356800
17	1	1	风险合规提示：对公存款异常监测.md	event::f5e3137cc464	StateChangeEvent	多次WITHDRAW	## 4) 《风险合规提示：对公存款异常监测》 (risk_notes.md) - **频繁支取**：30天内同一合同/账户出现多次WITHDRAW，需核验真实交易背景与资金用途。 - **KYC状态异常**：EXPIRED或PENDING客户若出现新增大额合同，需阻断并补齐材料。 - **资金回流识别**：到期CLOSE后短时间内再次OPEN，可能是正常续作，也可能是资金循环，需要结合客户经营情况判断。 - **利率异常**：成交利率显著高于基础利率但未见审批记录，属于流程缺陷，需要稽核。	账户出现多次WITHDRAW	{"category": "event", "event_class": "StateChangeEvent", "event_nature": "event", "action": "", "participants": [{"role": "has_participant", "target_class": "账户"}], "support": {}, "quote": "账户出现多次WITHDRAW", "source": "rule"}	2026-02-12T10:55:18.356800
18	1	1	风险合规提示：对公存款异常监测.md	event::38e6e9cb46fe	StateChangeEvent	新增大额合同	## 4) 《风险合规提示：对公存款异常监测》 (risk_notes.md) - **频繁支取**：30天内同一合同/账户出现多次WITHDRAW，需核验真实交易背景与资金用途。 - **KYC状态异常**：EXPIRED或PENDING客户若出现新增大额合同，需阻断并补齐材料。 - **资金回流识别**：到期CLOSE后短时间内再次OPEN，可能是正常续作，也可能是资金循环，需要结合客户经营情况判断。 - **利率异常**：成交利率显著高于基础利率但未见审批记录，属于流程缺陷，需要稽核。	EXPIRED或PENDING客户若出现新增大额合同	{"category": "event", "event_class": "StateChangeEvent", "event_nature": "event", "action": "", "participants": [{"role": "has_participant", "target_class": "EXPIRED或PENDING客户若"}], "support": {}, "quote": "EXPIRED或PENDING客户若出现新增大额合同", "source": "rule"}	2026-02-12T10:55:18.356800
19	1	1	风险合规提示：对公存款异常监测.md	event::4ca71b5c42c6	ExceptionEvent	异常	## 4) 《风险合规提示：对公存款异常监测》 (risk_notes.md) - **频繁支取**：30天内同一合同/账户出现多次WITHDRAW，需核验真实交易背景与资金用途。 - **KYC状态异常**：EXPIRED或PENDING客户若出现新增大额合同，需阻断并补齐材料。 - **资金回流识别**：到期CLOSE后短时间内再次OPEN，可能是正常续作，也可能是资金循环，需要结合客户经营情况判断。 - **利率异常**：成交利率显著高于基础利率但未见审批记录，属于流程缺陷，需要稽核。	对公存款异常	{"category": "event", "event_class": "ExceptionEvent", "event_nature": "event", "action": "", "participants": [{"role": "has_participant", "target_class": "对公存款"}], "support": {}, "quote": "对公存款异常", "source": "rule"}	2026-02-12T10:55:18.356800
20	1	1	风险合规提示：对公存款异常监测.md	event::517b6b2c87de	ExceptionEvent	异常	## 4) 《风险合规提示：对公存款异常监测》 (risk_notes.md) - **频繁支取**：30天内同一合同/账户出现多次WITHDRAW，需核验真实交易背景与资金用途。 - **KYC状态异常**：EXPIRED或PENDING客户若出现新增大额合同，需阻断并补齐材料。 - **资金回流识别**：到期CLOSE后短时间内再次OPEN，可能是正常续作，也可能是资金循环，需要结合客户经营情况判断。 - **利率异常**：成交利率显著高于基础利率但未见审批记录，属于流程缺陷，需要稽核。	KYC状态异常	{"category": "event", "event_class": "ExceptionEvent", "event_nature": "event", "action": "", "participants": [{"role": "has_participant", "target_class": "KYC状态"}], "support": {}, "quote": "KYC状态异常", "source": "rule"}	2026-02-12T10:55:18.356800
21	1	1	风险合规提示：对公存款异常监测.md	event::b4b44f699e11	ExceptionEvent	异常	## 4) 《风险合规提示：对公存款异常监测》 (risk_notes.md) - **频繁支取**：30天内同一合同/账户出现多次WITHDRAW，需核验真实交易背景与资金用途。 - **KYC状态异常**：EXPIRED或PENDING客户若出现新增大额合同，需阻断并补齐材料。 - **资金回流识别**：到期CLOSE后短时间内再次OPEN，可能是正常续作，也可能是资金循环，需要结合客户经营情况判断。 - **利率异常**：成交利率显著高于基础利率但未见审批记录，属于流程缺陷，需要稽核。	利率异常	{"category": "event", "event_class": "ExceptionEvent", "event_nature": "event", "action": "", "participants": [{"role": "has_participant", "target_class": "利率"}], "support": {}, "quote": "利率异常", "source": "rule"}	2026-02-12T10:55:18.356800
\.


--
-- TOC entry 3447 (class 0 OID 0)
-- Dependencies: 219
-- Name: unstructured_data_actions_id_seq; Type: SEQUENCE SET; Schema: public; Owner: root
--

SELECT pg_catalog.setval('public.unstructured_data_actions_id_seq', 9, true);


--
-- TOC entry 3448 (class 0 OID 0)
-- Dependencies: 215
-- Name: unstructured_data_entities_id_seq; Type: SEQUENCE SET; Schema: public; Owner: root
--

SELECT pg_catalog.setval('public.unstructured_data_entities_id_seq', 36, true);


--
-- TOC entry 3449 (class 0 OID 0)
-- Dependencies: 217
-- Name: unstructured_data_events_id_seq; Type: SEQUENCE SET; Schema: public; Owner: root
--

SELECT pg_catalog.setval('public.unstructured_data_events_id_seq', 21, true);


--
-- TOC entry 3286 (class 2606 OID 24726)
-- Name: unstructured_data_actions unstructured_data_actions_pkey; Type: CONSTRAINT; Schema: public; Owner: root
--

ALTER TABLE ONLY public.unstructured_data_actions
    ADD CONSTRAINT unstructured_data_actions_pkey PRIMARY KEY (id);


--
-- TOC entry 3288 (class 2606 OID 24728)
-- Name: unstructured_data_actions unstructured_data_actions_workspace_id_record_key_key; Type: CONSTRAINT; Schema: public; Owner: root
--

ALTER TABLE ONLY public.unstructured_data_actions
    ADD CONSTRAINT unstructured_data_actions_workspace_id_record_key_key UNIQUE (workspace_id, record_key);


--
-- TOC entry 3278 (class 2606 OID 24672)
-- Name: unstructured_data_entities unstructured_data_entities_pkey; Type: CONSTRAINT; Schema: public; Owner: root
--

ALTER TABLE ONLY public.unstructured_data_entities
    ADD CONSTRAINT unstructured_data_entities_pkey PRIMARY KEY (id);


--
-- TOC entry 3280 (class 2606 OID 24674)
-- Name: unstructured_data_entities unstructured_data_entities_workspace_id_record_key_key; Type: CONSTRAINT; Schema: public; Owner: root
--

ALTER TABLE ONLY public.unstructured_data_entities
    ADD CONSTRAINT unstructured_data_entities_workspace_id_record_key_key UNIQUE (workspace_id, record_key);


--
-- TOC entry 3282 (class 2606 OID 24705)
-- Name: unstructured_data_events unstructured_data_events_pkey; Type: CONSTRAINT; Schema: public; Owner: root
--

ALTER TABLE ONLY public.unstructured_data_events
    ADD CONSTRAINT unstructured_data_events_pkey PRIMARY KEY (id);


--
-- TOC entry 3284 (class 2606 OID 24707)
-- Name: unstructured_data_events unstructured_data_events_workspace_id_record_key_key; Type: CONSTRAINT; Schema: public; Owner: root
--

ALTER TABLE ONLY public.unstructured_data_events
    ADD CONSTRAINT unstructured_data_events_workspace_id_record_key_key UNIQUE (workspace_id, record_key);


-- Completed on 2026-02-12 20:15:28

--
-- PostgreSQL database dump complete
--

-- Completed on 2026-02-12 20:15:28

--
-- PostgreSQL database cluster dump complete
--

