--
-- PostgreSQL database cluster dump
--

-- Started on 2026-02-12 20:15:13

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

-- Started on 2026-02-12 20:15:13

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

-- Completed on 2026-02-12 20:15:13

--
-- PostgreSQL database dump complete
--

--
-- Database "dev" dump
--

--
-- PostgreSQL database dump
--

-- Dumped from database version 16.11
-- Dumped by pg_dump version 17.0

-- Started on 2026-02-12 20:15:13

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
-- TOC entry 3587 (class 1262 OID 16384)
-- Name: dev; Type: DATABASE; Schema: -; Owner: root
--

CREATE DATABASE dev WITH TEMPLATE = template0 ENCODING = 'UTF8' LOCALE_PROVIDER = libc LOCALE = 'C';


ALTER DATABASE dev OWNER TO root;

\connect dev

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
-- TOC entry 222 (class 1259 OID 16512)
-- Name: approval_request; Type: TABLE; Schema: public; Owner: root
--

CREATE TABLE public.approval_request (
    appr_id integer NOT NULL,
    contract_id integer NOT NULL,
    appr_type character varying(20) NOT NULL,
    requested_rate numeric(8,6),
    base_rate numeric(8,6) NOT NULL,
    requested_by_rm_id integer NOT NULL,
    requested_at timestamp without time zone NOT NULL,
    status character varying(10) NOT NULL,
    approver character varying(50),
    approved_at timestamp without time zone,
    comment character varying(200),
    CONSTRAINT approval_request_appr_type_check CHECK (((appr_type)::text = ANY ((ARRAY['RATE_OVERRIDE'::character varying, 'LARGE_AMOUNT'::character varying])::text[]))),
    CONSTRAINT approval_request_status_check CHECK (((status)::text = ANY ((ARRAY['PENDING'::character varying, 'APPROVED'::character varying, 'REJECTED'::character varying])::text[])))
);


ALTER TABLE public.approval_request OWNER TO root;

--
-- TOC entry 215 (class 1259 OID 16389)
-- Name: branch; Type: TABLE; Schema: public; Owner: root
--

CREATE TABLE public.branch (
    branch_id integer NOT NULL,
    branch_code character varying(10) NOT NULL,
    branch_name character varying(100) NOT NULL,
    city character varying(20) NOT NULL,
    region character varying(20) NOT NULL,
    open_date date NOT NULL
);


ALTER TABLE public.branch OWNER TO root;

--
-- TOC entry 225 (class 1259 OID 16568)
-- Name: campaign; Type: TABLE; Schema: public; Owner: root
--

CREATE TABLE public.campaign (
    camp_id integer NOT NULL,
    camp_code character varying(30) NOT NULL,
    camp_name character varying(200) NOT NULL,
    start_date date NOT NULL,
    end_date date NOT NULL,
    target_industry character varying(50) NOT NULL,
    offer_desc character varying(200),
    owner_branch_id integer NOT NULL,
    status character varying(10) NOT NULL,
    CONSTRAINT campaign_status_check CHECK (((status)::text = ANY ((ARRAY['PLANNED'::character varying, 'RUNNING'::character varying, 'FINISHED'::character varying])::text[])))
);


ALTER TABLE public.campaign OWNER TO root;

--
-- TOC entry 219 (class 1259 OID 16444)
-- Name: corp_account; Type: TABLE; Schema: public; Owner: root
--

CREATE TABLE public.corp_account (
    acct_id integer NOT NULL,
    acct_no character varying(30) NOT NULL,
    cust_id integer NOT NULL,
    branch_id integer NOT NULL,
    currency character(3) NOT NULL,
    acct_type character varying(20) NOT NULL,
    open_date date NOT NULL,
    status character varying(10) NOT NULL,
    CONSTRAINT corp_account_acct_type_check CHECK (((acct_type)::text = ANY ((ARRAY['BASIC'::character varying, 'GENERAL'::character varying, 'SPECIAL'::character varying])::text[]))),
    CONSTRAINT corp_account_status_check CHECK (((status)::text = ANY ((ARRAY['ACTIVE'::character varying, 'FROZEN'::character varying, 'CLOSED'::character varying])::text[])))
);


ALTER TABLE public.corp_account OWNER TO root;

--
-- TOC entry 218 (class 1259 OID 16433)
-- Name: corp_contact; Type: TABLE; Schema: public; Owner: root
--

CREATE TABLE public.corp_contact (
    contact_id integer NOT NULL,
    cust_id integer NOT NULL,
    contact_name character varying(50) NOT NULL,
    role_title character varying(50),
    phone character varying(20),
    email character varying(100)
);


ALTER TABLE public.corp_contact OWNER TO root;

--
-- TOC entry 217 (class 1259 OID 16409)
-- Name: corp_customer; Type: TABLE; Schema: public; Owner: root
--

CREATE TABLE public.corp_customer (
    cust_id integer NOT NULL,
    cust_no character varying(20) NOT NULL,
    cust_name character varying(200) NOT NULL,
    industry character varying(50) NOT NULL,
    reg_no character varying(40) NOT NULL,
    tax_no character varying(40),
    city character varying(20) NOT NULL,
    risk_level character varying(10) NOT NULL,
    kyc_status character varying(10) NOT NULL,
    onboarding_date date NOT NULL,
    rm_id integer NOT NULL,
    branch_id integer NOT NULL,
    CONSTRAINT corp_customer_kyc_status_check CHECK (((kyc_status)::text = ANY ((ARRAY['PASSED'::character varying, 'PENDING'::character varying, 'EXPIRED'::character varying])::text[]))),
    CONSTRAINT corp_customer_risk_level_check CHECK (((risk_level)::text = ANY ((ARRAY['LOW'::character varying, 'MEDIUM'::character varying, 'HIGH'::character varying])::text[])))
);


ALTER TABLE public.corp_customer OWNER TO root;

--
-- TOC entry 221 (class 1259 OID 16480)
-- Name: deposit_contract; Type: TABLE; Schema: public; Owner: root
--

CREATE TABLE public.deposit_contract (
    contract_id integer NOT NULL,
    contract_no character varying(30) NOT NULL,
    acct_id integer NOT NULL,
    prod_id integer NOT NULL,
    start_date date NOT NULL,
    maturity_date date,
    principal numeric(18,2) NOT NULL,
    agreed_rate numeric(8,6) NOT NULL,
    auto_renew character(1) NOT NULL,
    renew_times integer DEFAULT 0 NOT NULL,
    status character varying(10) NOT NULL,
    channel character varying(20) NOT NULL,
    created_by_rm_id integer NOT NULL,
    created_at timestamp without time zone NOT NULL,
    CONSTRAINT deposit_contract_agreed_rate_check CHECK ((agreed_rate >= (0)::numeric)),
    CONSTRAINT deposit_contract_auto_renew_check CHECK ((auto_renew = ANY (ARRAY['Y'::bpchar, 'N'::bpchar]))),
    CONSTRAINT deposit_contract_principal_check CHECK ((principal >= (0)::numeric)),
    CONSTRAINT deposit_contract_renew_times_check CHECK ((renew_times >= 0)),
    CONSTRAINT deposit_contract_status_check CHECK (((status)::text = ANY ((ARRAY['ACTIVE'::character varying, 'MATURED'::character varying, 'CLOSED'::character varying])::text[])))
);


ALTER TABLE public.deposit_contract OWNER TO root;

--
-- TOC entry 220 (class 1259 OID 16465)
-- Name: deposit_product; Type: TABLE; Schema: public; Owner: root
--

CREATE TABLE public.deposit_product (
    prod_id integer NOT NULL,
    prod_code character varying(30) NOT NULL,
    prod_name character varying(100) NOT NULL,
    deposit_type character varying(20) NOT NULL,
    term_days integer NOT NULL,
    min_amount numeric(18,2) NOT NULL,
    base_rate numeric(8,6) NOT NULL,
    allow_withdrawal character(1) NOT NULL,
    interest_calc_method character varying(20) NOT NULL,
    currency character(3) NOT NULL,
    status character varying(10) NOT NULL,
    CONSTRAINT deposit_product_allow_withdrawal_check CHECK ((allow_withdrawal = ANY (ARRAY['Y'::bpchar, 'N'::bpchar]))),
    CONSTRAINT deposit_product_base_rate_check CHECK ((base_rate >= (0)::numeric)),
    CONSTRAINT deposit_product_deposit_type_check CHECK (((deposit_type)::text = ANY ((ARRAY['DEMAND'::character varying, 'NOTICE'::character varying, 'TIME'::character varying, 'STRUCTURED'::character varying])::text[]))),
    CONSTRAINT deposit_product_interest_calc_method_check CHECK (((interest_calc_method)::text = ANY ((ARRAY['DAILY'::character varying, 'MATURITY'::character varying])::text[]))),
    CONSTRAINT deposit_product_min_amount_check CHECK ((min_amount >= (0)::numeric)),
    CONSTRAINT deposit_product_status_check CHECK (((status)::text = ANY ((ARRAY['ACTIVE'::character varying, 'INACTIVE'::character varying])::text[]))),
    CONSTRAINT deposit_product_term_days_check CHECK ((term_days >= 0))
);


ALTER TABLE public.deposit_product OWNER TO root;

--
-- TOC entry 223 (class 1259 OID 16531)
-- Name: deposit_txn; Type: TABLE; Schema: public; Owner: root
--

CREATE TABLE public.deposit_txn (
    txn_id integer NOT NULL,
    acct_id integer NOT NULL,
    contract_id integer NOT NULL,
    txn_time timestamp without time zone NOT NULL,
    txn_type character varying(20) NOT NULL,
    amount numeric(18,2) NOT NULL,
    balance_after numeric(18,2) NOT NULL,
    counterparty character varying(100),
    channel character varying(20) NOT NULL,
    remark character varying(200),
    CONSTRAINT deposit_txn_txn_type_check CHECK (((txn_type)::text = ANY ((ARRAY['OPEN'::character varying, 'ADD'::character varying, 'WITHDRAW'::character varying, 'INTEREST'::character varying, 'CLOSE'::character varying, 'RENEW'::character varying])::text[])))
);


ALTER TABLE public.deposit_txn OWNER TO root;

--
-- TOC entry 228 (class 1259 OID 16914)
-- Name: historical_sql; Type: TABLE; Schema: public; Owner: root
--

CREATE TABLE public.historical_sql (
    id bigint NOT NULL,
    query_no integer NOT NULL,
    sql_text text NOT NULL,
    tables_involved text[] DEFAULT ARRAY[]::text[] NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL
);


ALTER TABLE public.historical_sql OWNER TO root;

--
-- TOC entry 227 (class 1259 OID 16913)
-- Name: historical_sql_id_seq; Type: SEQUENCE; Schema: public; Owner: root
--

CREATE SEQUENCE public.historical_sql_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


ALTER SEQUENCE public.historical_sql_id_seq OWNER TO root;

--
-- TOC entry 3588 (class 0 OID 0)
-- Dependencies: 227
-- Name: historical_sql_id_seq; Type: SEQUENCE OWNED BY; Schema: public; Owner: root
--

ALTER SEQUENCE public.historical_sql_id_seq OWNED BY public.historical_sql.id;


--
-- TOC entry 224 (class 1259 OID 16550)
-- Name: interest_accrual; Type: TABLE; Schema: public; Owner: root
--

CREATE TABLE public.interest_accrual (
    accrual_id integer NOT NULL,
    contract_id integer NOT NULL,
    accrual_date date NOT NULL,
    accrual_amount numeric(18,2) NOT NULL,
    accrual_rate numeric(8,6) NOT NULL,
    day_count integer NOT NULL,
    posted character(1) NOT NULL,
    post_txn_id integer,
    CONSTRAINT interest_accrual_posted_check CHECK ((posted = ANY (ARRAY['Y'::bpchar, 'N'::bpchar])))
);


ALTER TABLE public.interest_accrual OWNER TO root;

--
-- TOC entry 226 (class 1259 OID 16583)
-- Name: lead; Type: TABLE; Schema: public; Owner: root
--

CREATE TABLE public.lead (
    lead_id integer NOT NULL,
    camp_id integer,
    lead_name character varying(200) NOT NULL,
    industry character varying(50) NOT NULL,
    city character varying(20) NOT NULL,
    est_deposit_amount numeric(18,2) NOT NULL,
    stage character varying(20) NOT NULL,
    rm_id integer NOT NULL,
    created_date date NOT NULL,
    converted_cust_id integer,
    note character varying(200),
    CONSTRAINT lead_stage_check CHECK (((stage)::text = ANY ((ARRAY['NEW'::character varying, 'CONTACTED'::character varying, 'PROPOSAL'::character varying, 'WON'::character varying, 'LOST'::character varying])::text[])))
);


ALTER TABLE public.lead OWNER TO root;

--
-- TOC entry 216 (class 1259 OID 16396)
-- Name: relationship_manager; Type: TABLE; Schema: public; Owner: root
--

CREATE TABLE public.relationship_manager (
    rm_id integer NOT NULL,
    employee_no character varying(20) NOT NULL,
    rm_name character varying(50) NOT NULL,
    branch_id integer NOT NULL,
    hire_date date NOT NULL,
    grade character varying(10) NOT NULL,
    phone character varying(20),
    email character varying(100)
);


ALTER TABLE public.relationship_manager OWNER TO root;

--
-- TOC entry 3313 (class 2604 OID 16917)
-- Name: historical_sql id; Type: DEFAULT; Schema: public; Owner: root
--

ALTER TABLE ONLY public.historical_sql ALTER COLUMN id SET DEFAULT nextval('public.historical_sql_id_seq'::regclass);


--
-- TOC entry 3575 (class 0 OID 16512)
-- Dependencies: 222
-- Data for Name: approval_request; Type: TABLE DATA; Schema: public; Owner: root
--

COPY public.approval_request (appr_id, contract_id, appr_type, requested_rate, base_rate, requested_by_rm_id, requested_at, status, approver, approved_at, comment) FROM stdin;
1	2	LARGE_AMOUNT	\N	0.013500	7	2025-03-26 15:31:00	PENDING	\N	\N	等待补充材料/上级审批
2	4	RATE_OVERRIDE	0.002700	0.002500	8	2025-11-29 15:17:00	APPROVED	授权审批-张敏	2025-11-30 03:17:00	同意，注意到期承接
3	6	RATE_OVERRIDE	0.013600	0.012500	11	2025-09-13 10:18:00	PENDING	\N	\N	等待补充材料/上级审批
4	9	RATE_OVERRIDE	0.017600	0.016000	4	2026-01-11 17:42:00	REJECTED	授权审批-张敏	2026-01-12 01:42:00	客户风险等级较高，暂不支持该利率
5	10	RATE_OVERRIDE	0.016800	0.014900	8	2024-11-28 09:00:00	APPROVED	授权审批-王磊	2024-11-28 16:00:00	符合定价权限，予以通过
6	11	RATE_OVERRIDE	0.010000	0.010500	7	2024-11-16 13:18:00	REJECTED	授权审批-张敏	2024-11-16 14:18:00	客户风险等级较高，暂不支持该利率
7	13	LARGE_AMOUNT	\N	0.014500	23	2024-10-13 15:11:00	APPROVED	授权审批-赵静	2024-10-14 09:11:00	通过，要求补充资金用途说明
8	15	LARGE_AMOUNT	\N	0.012000	7	2025-01-29 12:32:00	REJECTED	授权审批-张敏	2025-01-30 01:32:00	金额较大需总行审批
9	17	RATE_OVERRIDE	0.015100	0.013500	6	2025-05-16 09:27:00	APPROVED	授权审批-赵静	2025-05-16 12:27:00	同意，注意到期承接
10	18	RATE_OVERRIDE	0.012900	0.011000	19	2025-02-19 15:36:00	PENDING	\N	\N	等待补充材料/上级审批
11	19	LARGE_AMOUNT	\N	0.011700	14	2025-01-17 15:18:00	APPROVED	授权审批-赵静	2025-01-17 16:18:00	同意，注意到期承接
12	20	LARGE_AMOUNT	\N	0.016000	14	2024-11-05 11:51:00	PENDING	\N	\N	等待补充材料/上级审批
13	21	RATE_OVERRIDE	0.004500	0.002500	7	2025-02-19 14:05:00	PENDING	\N	\N	等待补充材料/上级审批
14	27	LARGE_AMOUNT	\N	0.013500	7	2025-02-18 10:15:00	PENDING	\N	\N	等待补充材料/上级审批
15	29	RATE_OVERRIDE	0.014000	0.013500	4	2025-12-29 15:33:00	APPROVED	授权审批-赵静	2025-12-30 01:33:00	通过，要求补充资金用途说明
16	32	LARGE_AMOUNT	\N	0.018000	13	2024-10-31 14:14:00	REJECTED	授权审批-李强	2024-10-31 17:14:00	金额较大需总行审批
17	33	RATE_OVERRIDE	0.013700	0.012000	7	2025-03-31 10:33:00	APPROVED	授权审批-王磊	2025-03-31 22:33:00	通过，要求补充资金用途说明
18	34	LARGE_AMOUNT	\N	0.012000	13	2025-07-23 11:15:00	APPROVED	授权审批-李强	2025-07-23 20:15:00	符合定价权限，予以通过
19	36	RATE_OVERRIDE	0.019600	0.018000	14	2025-11-18 11:38:00	APPROVED	授权审批-张敏	2025-11-18 17:38:00	通过，要求补充资金用途说明
20	40	RATE_OVERRIDE	0.011900	0.012000	8	2025-05-21 16:29:00	PENDING	\N	\N	等待补充材料/上级审批
\.


--
-- TOC entry 3568 (class 0 OID 16389)
-- Dependencies: 215
-- Data for Name: branch; Type: TABLE DATA; Schema: public; Owner: root
--

COPY public.branch (branch_id, branch_code, branch_name, city, region, open_date) FROM stdin;
1	B1001	东北分行-上海营业部	上海	东北	2011-04-02
2	B1002	华东分行-北京营业部	北京	华东	2018-04-26
3	B1003	华南分行-深圳营业部	深圳	华南	2012-09-30
4	B1004	华北分行-广州营业部	广州	华北	2011-07-26
5	B1005	东北分行-杭州营业部	杭州	东北	2011-02-24
6	B1006	东北分行-南京营业部	南京	东北	2018-04-22
7	B1007	华中分行-成都营业部	成都	华中	2010-12-23
8	B1008	华中分行-重庆营业部	重庆	华中	2014-09-25
9	B1009	华东分行-苏州营业部	苏州	华东	2010-05-03
10	B1010	华东分行-武汉营业部	武汉	华东	2012-06-14
11	B1011	华北分行-西安营业部	西安	华北	2015-09-01
12	B1012	华中分行-长沙营业部	长沙	华中	2010-04-19
13	B1013	华中分行-青岛营业部	青岛	华中	2012-03-25
14	B1014	东北分行-厦门营业部	厦门	东北	2017-04-15
15	B1015	东北分行-天津营业部	天津	东北	2016-02-11
16	B1016	西南分行-宁波营业部	宁波	西南	2012-06-21
17	B1017	西南分行-郑州营业部	郑州	西南	2016-08-10
18	B1018	华南分行-合肥营业部	合肥	华南	2019-01-29
19	B1019	西北分行-福州营业部	福州	西北	2010-01-27
20	B1020	西北分行-大连营业部	大连	西北	2019-01-14
\.


--
-- TOC entry 3578 (class 0 OID 16568)
-- Dependencies: 225
-- Data for Name: campaign; Type: TABLE DATA; Schema: public; Owner: root
--

COPY public.campaign (camp_id, camp_code, camp_name, start_date, end_date, target_industry, offer_desc, owner_branch_id, status) FROM stdin;
1	CAM2025001	通知存款专项营销-夏季1	2025-12-15	2026-02-13	教育培训	达标赠送现金管理系统试用3个月	16	FINISHED
2	CAM2025002	通知存款专项营销-春季2	2025-11-20	2026-01-19	能源化工	达标赠送现金管理系统试用3个月	10	FINISHED
3	CAM2025003	对公存款专项营销-秋季3	2025-08-20	2025-09-19	交通物流	达标赠送现金管理系统试用3个月	3	FINISHED
4	CAM2025004	结构性存款专项营销-夏季4	2025-08-25	2025-09-24	能源化工	大额存款绿色通道，T+0开户	17	RUNNING
5	CAM2025005	对公存款专项营销-秋季5	2025-02-01	2025-05-02	新能源	达标赠送现金管理系统试用3个月	17	RUNNING
6	CAM2025006	结构性存款专项营销-年末6	2025-01-21	2025-03-07	金融服务	定期/通知存款利率上浮10-20bp（需审批）	12	FINISHED
7	CAM2025007	结构性存款专项营销-秋季7	2025-05-25	2025-08-23	文旅餐饮	达标赠送现金管理系统试用3个月	11	PLANNED
8	CAM2025008	结构性存款专项营销-秋季8	2025-06-18	2025-07-18	交通物流	定期/通知存款利率上浮10-20bp（需审批）	11	PLANNED
9	CAM2025009	通知存款专项营销-秋季9	2025-10-26	2025-12-10	文旅餐饮	大额存款绿色通道，T+0开户	5	PLANNED
10	CAM2025010	通知存款专项营销-夏季10	2025-06-08	2025-09-06	文旅餐饮	达标赠送现金管理系统试用3个月	14	FINISHED
11	CAM2025011	通知存款专项营销-夏季11	2025-01-10	2025-03-11	建筑业	绑定代发/收单可享综合费率优惠	16	RUNNING
12	CAM2025012	现金管理专项营销-春季12	2025-04-26	2025-06-10	交通物流	达标赠送现金管理系统试用3个月	17	PLANNED
13	CAM2025013	现金管理专项营销-年末13	2025-12-05	2026-02-03	批发零售	定期/通知存款利率上浮10-20bp（需审批）	6	RUNNING
14	CAM2025014	结构性存款专项营销-秋季14	2025-08-13	2025-09-12	文旅餐饮	定期/通知存款利率上浮10-20bp（需审批）	15	FINISHED
15	CAM2025015	现金管理专项营销-秋季15	2025-08-18	2025-10-02	全行业	大额存款绿色通道，T+0开户	7	FINISHED
16	CAM2025016	结构性存款专项营销-秋季16	2025-12-14	2026-03-14	全行业	大额存款绿色通道，T+0开户	17	FINISHED
17	CAM2025017	现金管理专项营销-秋季17	2025-03-24	2025-05-08	制造业	大额存款绿色通道，T+0开户	12	PLANNED
18	CAM2025018	通知存款专项营销-春季18	2025-12-31	2026-01-30	全行业	定期/通知存款利率上浮10-20bp（需审批）	9	FINISHED
19	CAM2025019	结构性存款专项营销-春季19	2025-09-20	2025-11-04	建筑业	大额存款绿色通道，T+0开户	12	PLANNED
20	CAM2025020	结构性存款专项营销-秋季20	2025-08-01	2025-08-31	建筑业	大额存款绿色通道，T+0开户	3	FINISHED
\.


--
-- TOC entry 3572 (class 0 OID 16444)
-- Dependencies: 219
-- Data for Name: corp_account; Type: TABLE DATA; Schema: public; Owner: root
--

COPY public.corp_account (acct_id, acct_no, cust_id, branch_id, currency, acct_type, open_date, status) FROM stdin;
1	108018792122716	1	8	CNY	BASIC	2024-04-29	FROZEN
2	108026789448659	2	16	CNY	GENERAL	2024-08-07	ACTIVE
3	108033878201524	3	18	CNY	BASIC	2023-05-05	ACTIVE
4	108047422990551	4	2	CNY	SPECIAL	2024-01-16	FROZEN
5	108053362646960	5	8	CNY	GENERAL	2025-05-08	ACTIVE
6	108066645808194	6	17	CNY	GENERAL	2024-09-06	ACTIVE
7	108075243939720	7	1	CNY	SPECIAL	2023-09-29	CLOSED
8	108087279140605	8	8	CNY	BASIC	2025-12-19	ACTIVE
9	108097521647547	9	10	CNY	SPECIAL	2024-07-31	FROZEN
10	108107981077394	10	11	CNY	BASIC	2023-07-09	ACTIVE
11	108116532043071	11	2	CNY	SPECIAL	2025-05-25	FROZEN
12	108121521521078	12	3	CNY	SPECIAL	2023-09-19	CLOSED
13	108134433026356	13	2	CNY	SPECIAL	2023-11-13	ACTIVE
14	108149648665968	14	6	CNY	GENERAL	2024-05-23	ACTIVE
15	108155782279101	15	4	CNY	BASIC	2024-04-11	ACTIVE
16	108168372755146	16	7	CNY	SPECIAL	2026-01-03	ACTIVE
17	108173028168523	17	9	CNY	GENERAL	2024-10-04	CLOSED
18	108185916199809	18	4	CNY	BASIC	2026-01-07	CLOSED
19	108194776677517	19	7	CNY	BASIC	2024-09-07	ACTIVE
20	108208964640525	20	14	CNY	GENERAL	2025-02-15	CLOSED
21	108215305985001	21	20	CNY	SPECIAL	2024-10-21	ACTIVE
22	108228129391249	22	7	CNY	BASIC	2024-11-17	FROZEN
23	108237608153267	23	10	CNY	GENERAL	2025-07-21	ACTIVE
24	108247628981661	24	19	CNY	GENERAL	2023-01-12	ACTIVE
25	108254734910807	25	14	CNY	SPECIAL	2025-07-23	ACTIVE
26	108267750819485	26	17	CNY	BASIC	2025-08-30	FROZEN
27	108275482431018	27	9	CNY	SPECIAL	2024-11-18	FROZEN
28	108288779941999	28	3	CNY	GENERAL	2025-04-14	ACTIVE
29	108291158998032	29	14	CNY	SPECIAL	2025-09-03	CLOSED
30	108308924383984	30	13	CNY	BASIC	2025-06-11	CLOSED
31	109302962491159	30	13	CNY	SPECIAL	2023-10-23	FROZEN
32	109281662976399	28	3	CNY	GENERAL	2024-06-26	ACTIVE
33	109208270110908	20	14	CNY	SPECIAL	2023-06-14	ACTIVE
34	109287586857685	28	3	CNY	GENERAL	2025-09-26	ACTIVE
35	109201293864877	20	14	CNY	SPECIAL	2024-08-11	ACTIVE
36	109245683143581	24	19	CNY	BASIC	2023-07-25	FROZEN
37	109068275679594	6	17	CNY	BASIC	2023-04-05	ACTIVE
38	109265535997538	26	17	CNY	GENERAL	2025-02-06	FROZEN
39	109051773338452	5	8	CNY	BASIC	2023-06-11	FROZEN
40	109203934040683	20	14	CNY	GENERAL	2023-10-21	ACTIVE
\.


--
-- TOC entry 3571 (class 0 OID 16433)
-- Dependencies: 218
-- Data for Name: corp_contact; Type: TABLE DATA; Schema: public; Owner: root
--

COPY public.corp_contact (contact_id, cust_id, contact_name, role_title, phone, email) FROM stdin;
1	16	张桂兰丹	出纳	18727129912	contact01@c300016.example
2	20	郭芳	财务总监	18196268397	contact02@c300020.example
3	14	刘鑫超	财务经理	18538408562	contact03@c300014.example
4	15	徐桂英	财务经理	18466581473	contact04@c300015.example
5	9	李晨敏	采购经理	18397260863	contact05@c300009.example
6	3	王芳	法人代表	18093394260	contact06@c300003.example
7	5	黄军	资金经理	18939254705	contact07@c300005.example
8	15	周玲磊	出纳	18424508768	contact08@c300015.example
9	19	张平	财务经理	18636619372	contact09@c300019.example
10	3	马明平	资金经理	18915512205	contact10@c300003.example
11	12	郭华	资金经理	18896911784	contact11@c300012.example
12	11	张鹏	资金经理	18658612055	contact12@c300011.example
13	21	高洋	审计负责人	18492666356	contact13@c300021.example
14	26	郭晨	税务经理	18542949803	contact14@c300026.example
15	27	李秀英	法人代表	18786483924	contact15@c300027.example
16	20	胡桂英刚	出纳	18738470244	contact16@c300020.example
17	12	周桂英秀英	审计负责人	18079340535	contact17@c300012.example
18	7	李明	投融资经理	18842255732	contact18@c300007.example
19	23	林宇	财务总监	18149491631	contact19@c300023.example
20	8	胡明玲	投融资经理	18881259135	contact20@c300008.example
21	12	朱桂英	投融资经理	18451154241	contact21@c300012.example
22	9	黄磊	采购经理	18181922443	contact22@c300009.example
23	25	陈杰晨	税务经理	18980415568	contact23@c300025.example
24	20	吴强	税务经理	18358436637	contact24@c300020.example
25	6	吴伟	出纳	18416109013	contact25@c300006.example
26	2	郭霞	出纳	18723769080	contact26@c300002.example
27	28	张霞	投融资经理	18534744872	contact27@c300028.example
28	2	周晨静	财务经理	18719943140	contact28@c300002.example
29	19	王洋平	资金经理	18325898299	contact29@c300019.example
30	18	朱涛	财务经理	18769421007	contact30@c300018.example
31	10	马华敏	资金经理	18393955206	contact31@c300010.example
32	7	周丽艳	审计负责人	18131009452	contact32@c300007.example
33	1	朱凯	投融资经理	18414380847	contact33@c300001.example
34	8	吴霞	投融资经理	18141329612	contact34@c300008.example
35	30	周杰	审计负责人	18396924061	contact35@c300030.example
36	5	周洋勇	税务经理	18986397676	contact36@c300005.example
37	30	吴凯平	财务经理	18477172238	contact37@c300030.example
38	18	林凯娜	财务经理	18591029073	contact38@c300018.example
39	9	张丽芳	税务经理	18915399803	contact39@c300009.example
40	25	陈晨	投融资经理	18434359060	contact40@c300025.example
\.


--
-- TOC entry 3570 (class 0 OID 16409)
-- Dependencies: 217
-- Data for Name: corp_customer; Type: TABLE DATA; Schema: public; Owner: root
--

COPY public.corp_customer (cust_id, cust_no, cust_name, industry, reg_no, tax_no, city, risk_level, kyc_status, onboarding_date, rm_id, branch_id) FROM stdin;
1	C300001	宏达教育股份有限公司	教育培训	91318020266416	TN800235246	合肥	LOW	PASSED	2024-04-29	7	8
2	C300002	宏达化工股份有限公司	医疗健康	91311727263458	TN102314313	青岛	MEDIUM	PENDING	2024-08-07	7	16
3	C300003	新源通信集团有限公司	批发零售	91313441112037	TN162795957	福州	HIGH	EXPIRED	2023-05-05	12	18
4	C300004	海川电子有限公司	教育培训	91317499414177	TN269042105	北京	HIGH	PASSED	2024-01-16	19	2
5	C300005	蓝海装备有限公司	软件与信息服务	91318235817584	TN738360085	北京	HIGH	PASSED	2025-05-08	7	8
6	C300006	北辰食品集团有限公司	交通物流	91313680225850	TN356287095	苏州	MEDIUM	PASSED	2024-09-06	14	17
7	C300007	长青电子有限公司	农林牧渔	91318220483719	TN677280546	成都	HIGH	PENDING	2023-09-29	20	1
8	C300008	启明制造有限公司	交通物流	91313055946979	TN855420240	武汉	HIGH	EXPIRED	2025-12-19	7	8
9	C300009	星河数据集团有限公司	批发零售	91314322103523	TN897163846	合肥	LOW	PENDING	2024-07-31	13	10
10	C300010	东联新材料集团有限公司	文旅餐饮	91319199434343	TN642678844	宁波	MEDIUM	PASSED	2023-07-09	7	11
11	C300011	西成化工股份有限公司	能源化工	91312676806143	TN273497327	天津	HIGH	EXPIRED	2025-05-25	1	2
12	C300012	中科科技有限公司	批发零售	91317913777857	TN725464884	合肥	LOW	PENDING	2023-09-19	21	3
13	C300013	云帆文旅股份有限公司	建筑业	91319736165095	TN210373808	长沙	HIGH	PENDING	2023-11-13	12	2
14	C300014	启明金融有限公司	医疗健康	91311328807352	TN940081098	厦门	HIGH	EXPIRED	2024-05-23	6	6
15	C300015	启航物流集团有限公司	制造业	91317033323835	TN976803188	天津	MEDIUM	PENDING	2024-04-11	23	4
16	C300016	盛景科技集团有限公司	能源化工	91314517279245	TN477040284	郑州	MEDIUM	EXPIRED	2026-01-03	8	7
17	C300017	金穗科技有限公司	农林牧渔	91314314011523	TN740563507	厦门	MEDIUM	EXPIRED	2024-10-04	5	9
18	C300018	新源装备集团有限公司	农林牧渔	91313436709515	TN861052404	厦门	LOW	EXPIRED	2026-01-07	23	4
19	C300019	北辰服务集团有限公司	医疗健康	91311879650352	TN769108025	西安	HIGH	PASSED	2024-09-07	8	7
20	C300020	华彩文旅集团有限公司	医疗健康	91319941001680	TN236674237	成都	MEDIUM	EXPIRED	2025-02-15	11	14
21	C300021	北辰服务有限公司	医疗健康	91318097422410	TN426283245	武汉	LOW	PENDING	2024-10-21	18	20
22	C300022	长青汽车股份有限公司	新能源	91313179085520	TN404713332	郑州	HIGH	EXPIRED	2024-11-17	8	7
23	C300023	蓝海材料有限公司	建筑业	91312812561115	TN362897676	宁波	HIGH	PASSED	2025-07-21	13	10
24	C300024	新源传媒集团有限公司	新能源	91319950263073	TN529123992	重庆	LOW	EXPIRED	2023-01-12	7	19
25	C300025	锦程投资有限公司	批发零售	91319964311869	TN153921577	合肥	LOW	PASSED	2025-07-23	8	14
26	C300026	智汇农业股份有限公司	教育培训	91318895459674	TN558209399	合肥	MEDIUM	PASSED	2025-08-30	14	17
27	C300027	长青教育有限公司	文旅餐饮	91314038793666	TN183197117	武汉	LOW	PENDING	2024-11-18	5	9
28	C300028	金穗传媒集团有限公司	批发零售	91313950164198	TN264073400	成都	LOW	PENDING	2025-04-14	4	3
29	C300029	金穗咨询股份有限公司	建筑业	91316350839684	TN846812123	上海	HIGH	PENDING	2025-09-03	2	14
30	C300030	星河制造股份有限公司	金融服务	91317993872287	TN336801619	宁波	LOW	PENDING	2025-06-11	24	13
\.


--
-- TOC entry 3574 (class 0 OID 16480)
-- Dependencies: 221
-- Data for Name: deposit_contract; Type: TABLE DATA; Schema: public; Owner: root
--

COPY public.deposit_contract (contract_id, contract_no, acct_id, prod_id, start_date, maturity_date, principal, agreed_rate, auto_renew, renew_times, status, channel, created_by_rm_id, created_at) FROM stdin;
1	DCT202500001	30	11	2025-02-08	2025-02-23	20000000.00	0.011300	Y	3	CLOSED	ONLINE	24	2025-02-08 00:00:00
2	DCT202500002	5	5	2025-03-26	2025-06-24	50000000.00	0.013700	N	0	MATURED	API	7	2025-03-26 00:00:00
3	DCT202500003	20	7	2025-04-15	2026-04-15	20000000.00	0.015800	Y	2	CLOSED	CASH_MGMT	11	2025-04-15 00:00:00
4	DCT202500004	19	1	2025-11-29	\N	15000000.00	0.002700	N	0	ACTIVE	BRANCH	8	2025-11-29 00:00:00
5	DCT202500005	39	14	2025-06-12	2025-11-09	8000000.00	0.014900	Y	2	MATURED	ONLINE	7	2025-06-12 00:00:00
6	DCT202500006	40	9	2025-09-13	2026-09-13	5000000.00	0.013600	N	0	ACTIVE	BRANCH	11	2025-09-13 00:00:00
7	DCT202500007	20	16	2025-05-14	2026-01-09	1000000.00	0.015800	N	0	CLOSED	CASH_MGMT	11	2025-05-14 00:00:00
8	DCT202500008	21	14	2025-05-01	2025-09-28	3000000.00	0.013500	N	0	ACTIVE	CASH_MGMT	18	2025-05-01 00:00:00
9	DCT202500009	34	7	2026-01-11	2027-01-11	8000000.00	0.017600	Y	3	ACTIVE	CASH_MGMT	4	2026-01-11 00:00:00
10	DCT202500010	22	16	2024-11-28	2025-07-26	20000000.00	0.016800	Y	1	ACTIVE	API	8	2024-11-28 00:00:00
11	DCT202500011	36	2	2024-11-16	2024-11-23	15000000.00	0.010000	N	0	MATURED	API	7	2024-11-16 00:00:00
12	DCT202500012	24	12	2025-10-19	2025-12-03	8000000.00	0.012700	N	0	ACTIVE	BRANCH	7	2025-10-19 00:00:00
13	DCT202500013	15	6	2024-10-13	2025-04-11	50000000.00	0.016200	Y	1	MATURED	API	23	2024-10-13 00:00:00
14	DCT202500014	20	11	2025-04-28	2025-05-13	2000000.00	0.011000	N	0	CLOSED	API	11	2025-04-28 00:00:00
15	DCT202500015	8	4	2025-01-29	2025-02-28	30000000.00	0.011800	Y	3	MATURED	ONLINE	7	2025-01-29 00:00:00
16	DCT202500016	27	11	2024-11-20	2024-12-05	20000000.00	0.012200	N	0	MATURED	CASH_MGMT	5	2024-11-20 00:00:00
17	DCT202500017	14	5	2025-05-16	2025-08-14	5000000.00	0.015100	Y	2	MATURED	CASH_MGMT	6	2025-05-16 00:00:00
18	DCT202500018	4	3	2025-02-19	2025-03-05	5000000.00	0.012900	N	0	ACTIVE	API	19	2025-02-19 00:00:00
19	DCT202500019	6	12	2025-01-17	2025-03-03	50000000.00	0.013600	Y	2	MATURED	ONLINE	14	2025-01-17 00:00:00
20	DCT202500020	37	7	2024-11-05	2025-11-05	30000000.00	0.016000	Y	1	MATURED	ONLINE	14	2024-11-05 00:00:00
21	DCT202500021	39	1	2025-02-19	\N	3000000.00	0.004500	N	0	ACTIVE	CASH_MGMT	7	2025-02-19 00:00:00
22	DCT202500022	12	4	2025-09-04	2025-10-04	1000000.00	0.011800	Y	1	CLOSED	BRANCH	21	2025-09-04 00:00:00
23	DCT202500023	12	9	2024-10-27	2025-10-27	5000000.00	0.013900	N	0	CLOSED	BRANCH	21	2024-10-27 00:00:00
24	DCT202500024	31	5	2025-11-03	2026-02-01	10000000.00	0.014300	Y	1	ACTIVE	BRANCH	24	2025-11-03 00:00:00
25	DCT202500025	34	10	2025-05-23	2025-11-19	5000000.00	0.011500	N	0	MATURED	API	4	2025-05-23 00:00:00
26	DCT202500026	28	12	2024-11-25	2025-01-09	20000000.00	0.013000	Y	0	MATURED	ONLINE	4	2024-11-25 00:00:00
27	DCT202500027	5	5	2025-02-18	2025-05-19	50000000.00	0.014600	Y	2	MATURED	CASH_MGMT	7	2025-02-18 00:00:00
28	DCT202500028	30	7	2025-08-06	2026-08-06	15000000.00	0.015700	N	0	CLOSED	ONLINE	24	2025-08-06 00:00:00
29	DCT202500029	28	5	2025-12-29	2026-03-29	5000000.00	0.014000	N	0	ACTIVE	API	4	2025-12-29 00:00:00
30	DCT202500030	27	14	2024-11-18	2025-04-17	10000000.00	0.014100	N	0	MATURED	ONLINE	5	2024-11-18 00:00:00
31	DCT202500031	31	3	2024-11-16	2024-11-30	2000000.00	0.010700	N	0	MATURED	CASH_MGMT	24	2024-11-16 00:00:00
32	DCT202500032	9	8	2024-10-31	2026-10-31	50000000.00	0.019900	N	0	ACTIVE	CASH_MGMT	13	2024-10-31 00:00:00
33	DCT202500033	8	4	2025-03-31	2025-04-30	15000000.00	0.013700	N	0	ACTIVE	CASH_MGMT	7	2025-03-31 00:00:00
34	DCT202500034	23	4	2025-07-23	2025-08-22	30000000.00	0.012000	N	0	MATURED	BRANCH	13	2025-07-23 00:00:00
35	DCT202500035	23	18	2025-07-12	2027-01-03	10000000.00	0.019700	N	0	ACTIVE	CASH_MGMT	13	2025-07-12 00:00:00
36	DCT202500036	37	8	2025-11-18	2027-11-18	15000000.00	0.019600	N	0	ACTIVE	BRANCH	14	2025-11-18 00:00:00
37	DCT202500037	39	20	2025-09-02	2030-09-01	8000000.00	0.040600	N	0	ACTIVE	CASH_MGMT	7	2025-09-02 00:00:00
38	DCT202500038	20	20	2025-03-23	2030-03-22	10000000.00	0.040500	N	0	CLOSED	ONLINE	11	2025-03-23 00:00:00
39	DCT202500039	37	12	2025-04-24	2025-06-08	2000000.00	0.011600	N	0	MATURED	ONLINE	14	2025-04-24 00:00:00
40	DCT202500040	25	4	2025-05-21	2025-06-20	10000000.00	0.011900	Y	2	MATURED	BRANCH	8	2025-05-21 00:00:00
\.


--
-- TOC entry 3573 (class 0 OID 16465)
-- Dependencies: 220
-- Data for Name: deposit_product; Type: TABLE DATA; Schema: public; Owner: root
--

COPY public.deposit_product (prod_id, prod_code, prod_name, deposit_type, term_days, min_amount, base_rate, allow_withdrawal, interest_calc_method, currency, status) FROM stdin;
1	P_DMD_001	对公活期存款	DEMAND	0	0.00	0.002500	Y	DAILY	CNY	ACTIVE
2	P_NTC_007	7天通知存款	NOTICE	7	500000.00	0.010500	Y	DAILY	CNY	ACTIVE
3	P_NTC_014	14天通知存款	NOTICE	14	500000.00	0.011000	Y	DAILY	CNY	ACTIVE
4	P_TD_030	30天定期存款	TIME	30	1000000.00	0.012000	N	MATURITY	CNY	ACTIVE
5	P_TD_090	3个月定期存款	TIME	90	1000000.00	0.013500	N	MATURITY	CNY	ACTIVE
6	P_TD_180	6个月定期存款	TIME	180	1000000.00	0.014500	N	MATURITY	CNY	ACTIVE
7	P_TD_365	1年定期存款	TIME	365	1000000.00	0.016000	N	MATURITY	CNY	ACTIVE
8	P_TD_730	2年定期存款	TIME	730	1000000.00	0.018000	N	MATURITY	CNY	ACTIVE
9	P_STR_365A	结构性存款(保本)1年A	STRUCTURED	365	5000000.00	0.012500	N	MATURITY	CNY	ACTIVE
10	P_STR_180B	结构性存款(保本)6个月B	STRUCTURED	180	5000000.00	0.011800	N	MATURITY	CNY	ACTIVE
11	P_TD_015	15天定期存款	TIME	15	1000000.00	0.011200	N	MATURITY	CNY	ACTIVE
12	P_TD_045	45天定期存款	TIME	45	1000000.00	0.011700	N	MATURITY	CNY	ACTIVE
13	P_TD_120	120天定期存款	TIME	120	1000000.00	0.013000	N	MATURITY	CNY	ACTIVE
14	P_TD_150	150天定期存款	TIME	150	1000000.00	0.013500	N	MATURITY	CNY	ACTIVE
15	P_TD_210	210天定期存款	TIME	210	1000000.00	0.014500	N	MATURITY	CNY	ACTIVE
16	P_TD_240	240天定期存款	TIME	240	1000000.00	0.014900	N	MATURITY	CNY	ACTIVE
17	P_TD_300	300天定期存款	TIME	300	1000000.00	0.015900	N	MATURITY	CNY	ACTIVE
18	P_TD_540	540天定期存款	TIME	540	1000000.00	0.019900	N	MATURITY	CNY	ACTIVE
19	P_TD_1095	1095天定期存款	TIME	1095	1000000.00	0.029000	N	MATURITY	CNY	ACTIVE
20	P_TD_1825	1825天定期存款	TIME	1825	1000000.00	0.041000	N	MATURITY	CNY	ACTIVE
\.


--
-- TOC entry 3576 (class 0 OID 16531)
-- Dependencies: 223
-- Data for Name: deposit_txn; Type: TABLE DATA; Schema: public; Owner: root
--

COPY public.deposit_txn (txn_id, acct_id, contract_id, txn_time, txn_type, amount, balance_after, counterparty, channel, remark) FROM stdin;
1	30	1	2025-02-08 10:29:00	OPEN	20000000.00	20000000.00	客户资金划入	ONLINE	新开立对公存款合同
2	30	1	2025-02-23 09:03:00	INTEREST	9287.67	20009287.67	本行计息	CORE	利息入账
3	30	1	2025-02-23 15:10:00	CLOSE	-20009287.67	0.00	到期本息转回结算账户	CORE	到期/提前支取关闭合同
4	5	2	2025-03-26 10:28:00	OPEN	50000000.00	50000000.00	客户资金划入	API	新开立对公存款合同
5	5	2	2025-06-24 09:29:00	INTEREST	168904.11	50168904.11	本行计息	CORE	利息入账
6	5	2	2025-06-24 15:13:00	CLOSE	-50168904.11	0.00	到期本息转回结算账户	CORE	到期/提前支取关闭合同
7	20	3	2025-04-15 10:21:00	OPEN	20000000.00	20000000.00	客户资金划入	CASH_MGMT	新开立对公存款合同
8	20	3	2026-04-15 09:20:00	INTEREST	316000.00	20316000.00	本行计息	CORE	利息入账
9	20	3	2026-04-15 15:55:00	CLOSE	-20316000.00	0.00	到期本息转回结算账户	CORE	到期/提前支取关闭合同
10	19	4	2025-11-29 10:45:00	OPEN	15000000.00	15000000.00	客户资金划入	BRANCH	新开立对公存款合同
11	19	4	2025-12-29 11:45:00	ADD	3000000.00	18000000.00	客户追加资金	CASH_MGMT	追加存入
12	39	5	2025-06-12 10:06:00	OPEN	8000000.00	8000000.00	客户资金划入	ONLINE	新开立对公存款合同
13	39	5	2025-11-09 09:29:00	INTEREST	48986.30	8048986.30	本行计息	CORE	利息入账
14	39	5	2025-11-09 15:07:00	CLOSE	-8048986.30	0.00	到期本息转回结算账户	CORE	到期/提前支取关闭合同
15	40	6	2025-09-13 10:17:00	OPEN	5000000.00	5000000.00	客户资金划入	BRANCH	新开立对公存款合同
16	40	6	2026-09-13 09:09:00	INTEREST	68000.00	5068000.00	本行计息	CORE	利息入账
17	20	7	2025-05-14 10:06:00	OPEN	1000000.00	1000000.00	客户资金划入	CASH_MGMT	新开立对公存款合同
18	20	7	2026-01-09 09:24:00	INTEREST	10389.04	1010389.04	本行计息	CORE	利息入账
19	20	7	2026-01-09 15:55:00	CLOSE	-1010389.04	0.00	到期本息转回结算账户	CORE	到期/提前支取关闭合同
20	21	8	2025-05-01 10:39:00	OPEN	3000000.00	3000000.00	客户资金划入	CASH_MGMT	新开立对公存款合同
21	21	8	2025-09-28 09:55:00	INTEREST	16643.84	3016643.84	本行计息	CORE	利息入账
22	34	9	2026-01-11 10:57:00	OPEN	8000000.00	8000000.00	客户资金划入	CASH_MGMT	新开立对公存款合同
23	34	9	2027-01-11 09:20:00	INTEREST	140800.00	8140800.00	本行计息	CORE	利息入账
24	22	10	2024-11-28 10:59:00	OPEN	20000000.00	20000000.00	客户资金划入	API	新开立对公存款合同
25	22	10	2025-07-26 09:20:00	INTEREST	220931.51	20220931.51	本行计息	CORE	利息入账
26	36	11	2024-11-16 10:12:00	OPEN	15000000.00	15000000.00	客户资金划入	API	新开立对公存款合同
27	36	11	2024-11-23 09:31:00	INTEREST	2876.71	15002876.71	本行计息	CORE	利息入账
28	36	11	2024-11-23 15:56:00	CLOSE	-15002876.71	0.00	到期本息转回结算账户	CORE	到期/提前支取关闭合同
29	24	12	2025-10-19 10:19:00	OPEN	8000000.00	8000000.00	客户资金划入	BRANCH	新开立对公存款合同
30	24	12	2025-12-03 09:05:00	INTEREST	12526.03	8012526.03	本行计息	CORE	利息入账
31	15	13	2024-10-13 10:25:00	OPEN	50000000.00	50000000.00	客户资金划入	API	新开立对公存款合同
32	15	13	2025-04-11 09:15:00	INTEREST	399452.05	50399452.05	本行计息	CORE	利息入账
33	15	13	2025-04-11 15:13:00	CLOSE	-50399452.05	0.00	到期本息转回结算账户	CORE	到期/提前支取关闭合同
34	20	14	2025-04-28 10:37:00	OPEN	2000000.00	2000000.00	客户资金划入	API	新开立对公存款合同
35	20	14	2025-05-13 09:03:00	INTEREST	904.11	2000904.11	本行计息	CORE	利息入账
36	20	14	2025-05-13 15:18:00	CLOSE	-2000904.11	0.00	到期本息转回结算账户	CORE	到期/提前支取关闭合同
37	8	15	2025-01-29 10:31:00	OPEN	30000000.00	30000000.00	客户资金划入	ONLINE	新开立对公存款合同
38	8	15	2025-02-28 09:53:00	INTEREST	29095.89	30029095.89	本行计息	CORE	利息入账
39	8	15	2025-02-28 15:41:00	CLOSE	-30029095.89	0.00	到期本息转回结算账户	CORE	到期/提前支取关闭合同
40	27	16	2024-11-20 10:43:00	OPEN	20000000.00	20000000.00	客户资金划入	CASH_MGMT	新开立对公存款合同
41	27	16	2024-12-05 09:34:00	INTEREST	10027.40	20010027.40	本行计息	CORE	利息入账
42	27	16	2024-12-05 15:00:00	CLOSE	-20010027.40	0.00	到期本息转回结算账户	CORE	到期/提前支取关闭合同
43	14	17	2025-05-16 10:54:00	OPEN	5000000.00	5000000.00	客户资金划入	CASH_MGMT	新开立对公存款合同
44	14	17	2025-08-14 09:08:00	INTEREST	18616.44	5018616.44	本行计息	CORE	利息入账
45	14	17	2025-08-14 15:56:00	CLOSE	-5018616.44	0.00	到期本息转回结算账户	CORE	到期/提前支取关闭合同
46	4	18	2025-02-19 10:16:00	OPEN	5000000.00	5000000.00	客户资金划入	API	新开立对公存款合同
47	4	18	2025-03-05 09:25:00	INTEREST	2473.97	5002473.97	本行计息	CORE	利息入账
48	6	19	2025-01-17 10:03:00	OPEN	50000000.00	50000000.00	客户资金划入	ONLINE	新开立对公存款合同
49	6	19	2025-03-03 09:12:00	INTEREST	83835.62	50083835.62	本行计息	CORE	利息入账
50	6	19	2025-03-03 15:23:00	CLOSE	-50083835.62	0.00	到期本息转回结算账户	CORE	到期/提前支取关闭合同
51	37	20	2024-11-05 10:35:00	OPEN	30000000.00	30000000.00	客户资金划入	ONLINE	新开立对公存款合同
52	37	20	2025-11-05 09:24:00	INTEREST	480000.00	30480000.00	本行计息	CORE	利息入账
53	37	20	2025-11-05 15:32:00	CLOSE	-30480000.00	0.00	到期本息转回结算账户	CORE	到期/提前支取关闭合同
54	39	21	2025-02-19 10:28:00	OPEN	3000000.00	3000000.00	客户资金划入	CASH_MGMT	新开立对公存款合同
55	39	21	2025-03-17 10:28:00	WITHDRAW	-500000.00	2500000.00	客户资金划出	API	部分支取/转出
56	12	22	2025-09-04 10:23:00	OPEN	1000000.00	1000000.00	客户资金划入	BRANCH	新开立对公存款合同
57	12	22	2025-10-04 15:21:00	CLOSE	-1000000.00	0.00	到期本息转回结算账户	CORE	到期/提前支取关闭合同
58	12	23	2024-10-27 10:35:00	OPEN	5000000.00	5000000.00	客户资金划入	BRANCH	新开立对公存款合同
59	12	23	2025-10-27 15:48:00	CLOSE	-5000000.00	0.00	到期本息转回结算账户	CORE	到期/提前支取关闭合同
60	31	24	2025-11-03 10:09:00	OPEN	10000000.00	10000000.00	客户资金划入	BRANCH	新开立对公存款合同
61	31	24	2026-02-01 09:32:00	INTEREST	35260.27	10035260.27	本行计息	CORE	利息入账
62	34	25	2025-05-23 10:25:00	OPEN	5000000.00	5000000.00	客户资金划入	API	新开立对公存款合同
63	34	25	2025-11-19 09:02:00	INTEREST	28356.16	5028356.16	本行计息	CORE	利息入账
64	34	25	2025-11-19 15:02:00	CLOSE	-5028356.16	0.00	到期本息转回结算账户	CORE	到期/提前支取关闭合同
65	28	26	2024-11-25 10:08:00	OPEN	20000000.00	20000000.00	客户资金划入	ONLINE	新开立对公存款合同
66	28	26	2025-01-09 15:51:00	CLOSE	-20000000.00	0.00	到期本息转回结算账户	CORE	到期/提前支取关闭合同
67	5	27	2025-02-18 10:30:00	OPEN	50000000.00	50000000.00	客户资金划入	CASH_MGMT	新开立对公存款合同
68	5	27	2025-05-19 09:09:00	INTEREST	180000.00	50180000.00	本行计息	CORE	利息入账
69	5	27	2025-05-19 15:38:00	CLOSE	-50180000.00	0.00	到期本息转回结算账户	CORE	到期/提前支取关闭合同
70	30	28	2025-08-06 10:57:00	OPEN	15000000.00	15000000.00	客户资金划入	ONLINE	新开立对公存款合同
71	30	28	2026-08-06 09:20:00	INTEREST	235500.00	15235500.00	本行计息	CORE	利息入账
72	30	28	2026-08-06 15:59:00	CLOSE	-15235500.00	0.00	到期本息转回结算账户	CORE	到期/提前支取关闭合同
73	28	29	2025-12-29 10:39:00	OPEN	5000000.00	5000000.00	客户资金划入	API	新开立对公存款合同
74	28	29	2026-03-29 09:25:00	INTEREST	17260.27	5017260.27	本行计息	CORE	利息入账
75	27	30	2024-11-18 10:39:00	OPEN	10000000.00	10000000.00	客户资金划入	ONLINE	新开立对公存款合同
76	27	30	2025-04-17 15:19:00	CLOSE	-10000000.00	0.00	到期本息转回结算账户	CORE	到期/提前支取关闭合同
77	31	31	2024-11-16 10:37:00	OPEN	2000000.00	2000000.00	客户资金划入	CASH_MGMT	新开立对公存款合同
78	31	31	2025-01-05 12:37:00	ADD	5000000.00	7000000.00	客户追加资金	API	追加存入
79	31	31	2024-11-30 09:43:00	INTEREST	820.82	7000820.82	本行计息	CORE	利息入账
80	31	31	2024-11-30 15:07:00	CLOSE	-7000820.82	0.00	到期本息转回结算账户	CORE	到期/提前支取关闭合同
81	9	32	2024-10-31 10:26:00	OPEN	50000000.00	50000000.00	客户资金划入	CASH_MGMT	新开立对公存款合同
82	9	32	2026-10-31 09:50:00	INTEREST	1990000.00	51990000.00	本行计息	CORE	利息入账
83	8	33	2025-03-31 10:57:00	OPEN	15000000.00	15000000.00	客户资金划入	CASH_MGMT	新开立对公存款合同
84	23	34	2025-07-23 10:44:00	OPEN	30000000.00	30000000.00	客户资金划入	BRANCH	新开立对公存款合同
85	23	34	2025-08-22 09:38:00	INTEREST	29589.04	30029589.04	本行计息	CORE	利息入账
86	23	34	2025-08-22 15:30:00	CLOSE	-30029589.04	0.00	到期本息转回结算账户	CORE	到期/提前支取关闭合同
87	23	35	2025-07-12 10:16:00	OPEN	10000000.00	10000000.00	客户资金划入	CASH_MGMT	新开立对公存款合同
88	37	36	2025-11-18 10:50:00	OPEN	15000000.00	15000000.00	客户资金划入	BRANCH	新开立对公存款合同
89	39	37	2025-09-02 10:37:00	OPEN	8000000.00	8000000.00	客户资金划入	CASH_MGMT	新开立对公存款合同
90	39	37	2030-09-01 09:46:00	INTEREST	1624000.00	9624000.00	本行计息	CORE	利息入账
91	20	38	2025-03-23 10:03:00	OPEN	10000000.00	10000000.00	客户资金划入	ONLINE	新开立对公存款合同
92	20	38	2030-03-22 09:10:00	INTEREST	2025000.00	12025000.00	本行计息	CORE	利息入账
93	20	38	2030-03-22 15:33:00	CLOSE	-12025000.00	0.00	到期本息转回结算账户	CORE	到期/提前支取关闭合同
94	37	39	2025-04-24 10:40:00	OPEN	2000000.00	2000000.00	客户资金划入	ONLINE	新开立对公存款合同
95	37	39	2025-06-08 15:49:00	CLOSE	-2000000.00	0.00	到期本息转回结算账户	CORE	到期/提前支取关闭合同
96	25	40	2025-05-21 10:53:00	OPEN	10000000.00	10000000.00	客户资金划入	BRANCH	新开立对公存款合同
97	25	40	2025-06-20 09:52:00	INTEREST	9780.82	10009780.82	本行计息	CORE	利息入账
98	25	40	2025-06-20 15:43:00	CLOSE	-10009780.82	0.00	到期本息转回结算账户	CORE	到期/提前支取关闭合同
\.


--
-- TOC entry 3581 (class 0 OID 16914)
-- Dependencies: 228
-- Data for Name: historical_sql; Type: TABLE DATA; Schema: public; Owner: root
--

COPY public.historical_sql (id, query_no, sql_text, tables_involved, created_at) FROM stdin;
1	1	\nSELECT\n  b.branch_id,\n  b.branch_name,\n  COUNT(DISTINCT dc.contract_id) AS active_contract_cnt,\n  SUM(dc.principal) AS active_principal_sum\nFROM deposit_contract dc\nJOIN corp_account a ON a.acct_id = dc.acct_id\nJOIN branch b ON b.branch_id = a.branch_id\nWHERE dc.status = 'ACTIVE'\nGROUP BY b.branch_id, b.branch_name\nORDER BY active_principal_sum DESC;\n	{branch,corp_account,deposit_contract}	2026-02-11 17:25:20.559856+08
2	2	\nSELECT\n  c.cust_no,\n  c.cust_name,\n  p.deposit_type,\n  SUM(dc.principal) AS principal_sum\nFROM corp_customer c\nJOIN corp_account a ON a.cust_id = c.cust_id\nJOIN deposit_contract dc ON dc.acct_id = a.acct_id\nJOIN deposit_product p ON p.prod_id = dc.prod_id\nWHERE c.cust_no = 'C300008'\n  AND dc.status = 'ACTIVE'\nGROUP BY c.cust_no, c.cust_name, p.deposit_type\nORDER BY principal_sum DESC;\n	{corp_account,corp_customer,deposit_contract,deposit_product}	2026-02-11 17:25:20.561635+08
3	3	\nSELECT\n  dc.contract_no,\n  c.cust_name,\n  p.prod_name,\n  dc.principal,\n  dc.maturity_date,\n  dc.auto_renew\nFROM deposit_contract dc\nJOIN corp_account a ON a.acct_id = dc.acct_id\nJOIN corp_customer c ON c.cust_id = a.cust_id\nJOIN deposit_product p ON p.prod_id = dc.prod_id\nWHERE dc.maturity_date IS NOT NULL\n  AND dc.maturity_date BETWEEN DATE '2026-02-09' AND (DATE '2026-02-09' + INTERVAL '30 days')\nORDER BY dc.maturity_date, dc.principal DESC;\n	{corp_account,corp_customer,deposit_contract,deposit_product}	2026-02-11 17:25:20.563055+08
4	4	\nSELECT\n  rm.rm_id,\n  rm.rm_name,\n  SUM(CASE WHEN tx.txn_type='OPEN' THEN tx.amount ELSE 0 END) AS new_open_amount\nFROM deposit_txn tx\nJOIN deposit_contract dc ON dc.contract_id = tx.contract_id\nJOIN deposit_product p ON p.prod_id = dc.prod_id\nJOIN relationship_manager rm ON rm.rm_id = dc.created_by_rm_id\nWHERE tx.txn_time >= (TIMESTAMP '2026-02-09' - INTERVAL '90 days')\n  AND tx.txn_type = 'OPEN'\n  AND p.deposit_type IN ('TIME','STRUCTURED')\nGROUP BY rm.rm_id, rm.rm_name\nORDER BY new_open_amount DESC\nLIMIT 10;\n	{deposit_contract,deposit_product,deposit_txn,relationship_manager}	2026-02-11 17:25:20.564446+08
5	5	\nSELECT\n  c.kyc_status,\n  COUNT(*) AS cust_cnt\nFROM corp_customer c\nWHERE c.rm_id = 7\nGROUP BY c.kyc_status\nORDER BY cust_cnt DESC;\n	{corp_customer}	2026-02-11 17:25:20.565714+08
6	6	\nSELECT\n  c.cust_no,\n  c.cust_name,\n  c.kyc_status,\n  SUM(dc.principal) AS active_principal_sum\nFROM corp_customer c\nJOIN corp_account a ON a.cust_id = c.cust_id\nJOIN deposit_contract dc ON dc.acct_id = a.acct_id\nWHERE c.kyc_status <> 'PASSED'\n  AND dc.status = 'ACTIVE'\nGROUP BY c.cust_no, c.cust_name, c.kyc_status\nORDER BY active_principal_sum DESC;\n	{corp_account,corp_customer,deposit_contract}	2026-02-11 17:25:20.56688+08
7	7	\nSELECT\n  p.prod_code,\n  p.prod_name,\n  p.base_rate,\n  ROUND(AVG(dc.agreed_rate)::numeric, 6) AS avg_agreed_rate,\n  ROUND((AVG(dc.agreed_rate) - p.base_rate) * 10000, 2) AS avg_spread_bp\nFROM deposit_contract dc\nJOIN deposit_product p ON p.prod_id = dc.prod_id\nGROUP BY p.prod_code, p.prod_name, p.base_rate\nORDER BY avg_spread_bp DESC;\n	{deposit_contract,deposit_product}	2026-02-11 17:25:20.568012+08
8	8	\nSELECT\n  dc.contract_no,\n  p.prod_code,\n  p.base_rate,\n  dc.agreed_rate,\n  ROUND((dc.agreed_rate - p.base_rate)*10000,2) AS spread_bp,\n  ar.status AS approval_status\nFROM deposit_contract dc\nJOIN deposit_product p ON p.prod_id = dc.prod_id\nLEFT JOIN approval_request ar ON ar.contract_id = dc.contract_id\nWHERE (dc.agreed_rate - p.base_rate) >= 0.0020\nORDER BY spread_bp DESC;\n	{approval_request,deposit_contract,deposit_product}	2026-02-11 17:25:20.569178+08
9	9	\nWITH s AS (\n  SELECT\n    status,\n    COUNT(*) AS cnt,\n    AVG(EXTRACT(EPOCH FROM (approved_at - requested_at))/3600) AS avg_hours\n  FROM approval_request\n  GROUP BY status\n)\nSELECT * FROM s\nORDER BY cnt DESC;\n	{approval_request,s}	2026-02-11 17:25:20.570511+08
10	10	\nSELECT\n  tx.txn_time,\n  tx.txn_type,\n  tx.amount,\n  tx.balance_after,\n  tx.channel,\n  tx.remark\nFROM deposit_txn tx\nJOIN deposit_contract dc ON dc.contract_id = tx.contract_id\nWHERE dc.contract_no = 'DCT202500010'\nORDER BY tx.txn_time;\n	{deposit_contract,deposit_txn}	2026-02-11 17:25:20.571681+08
11	11	\nSELECT\n  a.acct_id,\n  SUM(\n    CASE\n      WHEN tx.txn_type IN ('OPEN','ADD','INTEREST') THEN tx.amount\n      WHEN tx.txn_type IN ('WITHDRAW','CLOSE') THEN tx.amount  -- 这里WITHDRAW/CLOSE为负数\n      ELSE 0\n    END\n  ) AS net_inflow\nFROM corp_account a\nJOIN deposit_txn tx ON tx.acct_id = a.acct_id\nWHERE a.acct_id = 12\n  AND tx.txn_time >= TIMESTAMP '2025-12-01'\n  AND tx.txn_time <  TIMESTAMP '2026-01-01'\nGROUP BY a.acct_id;\n	{corp_account,deposit_txn}	2026-02-11 17:25:20.573287+08
12	12	\nSELECT\n  DATE_TRUNC('month', tx.txn_time) AS month,\n  SUM(tx.amount) AS interest_paid_sum\nFROM deposit_txn tx\nWHERE tx.txn_type = 'INTEREST'\nGROUP BY DATE_TRUNC('month', tx.txn_time)\nORDER BY month;\n	{deposit_txn}	2026-02-11 17:25:20.574507+08
13	13	\nSELECT\n  b.branch_name,\n  SUM(ia.accrual_amount) AS unposted_interest_sum\nFROM interest_accrual ia\nJOIN deposit_contract dc ON dc.contract_id = ia.contract_id\nJOIN corp_account a ON a.acct_id = dc.acct_id\nJOIN branch b ON b.branch_id = a.branch_id\nWHERE ia.posted = 'N'\n  AND ia.accrual_date <= DATE '2026-02-09'\nGROUP BY b.branch_name\nORDER BY unposted_interest_sum DESC;\n	{branch,corp_account,deposit_contract,interest_accrual}	2026-02-11 17:25:20.576106+08
14	14	\nSELECT\n  dc.contract_no,\n  c.cust_name,\n  COUNT(*) AS withdraw_cnt\nFROM deposit_txn tx\nJOIN deposit_contract dc ON dc.contract_id = tx.contract_id\nJOIN corp_account a ON a.acct_id = dc.acct_id\nJOIN corp_customer c ON c.cust_id = a.cust_id\nWHERE tx.txn_type = 'WITHDRAW'\n  AND tx.txn_time >= (TIMESTAMP '2026-02-09' - INTERVAL '30 days')\nGROUP BY dc.contract_no, c.cust_name\nHAVING COUNT(*) >= 2\nORDER BY withdraw_cnt DESC;\n	{corp_account,corp_customer,deposit_contract,deposit_txn}	2026-02-11 17:25:20.577396+08
15	15	\nSELECT\n  dc.contract_no,\n  c.cust_name,\n  dc.maturity_date,\n  MIN(tx.txn_time) FILTER (WHERE tx.txn_type='CLOSE') AS close_time\nFROM deposit_contract dc\nJOIN corp_account a ON a.acct_id = dc.acct_id\nJOIN corp_customer c ON c.cust_id = a.cust_id\nJOIN deposit_txn tx ON tx.contract_id = dc.contract_id\nWHERE dc.maturity_date IS NOT NULL\nGROUP BY dc.contract_no, c.cust_name, dc.maturity_date\nHAVING MIN(tx.txn_time) FILTER (WHERE tx.txn_type='CLOSE')::date < dc.maturity_date\nORDER BY close_time;\n	{corp_account,corp_customer,deposit_contract,deposit_txn}	2026-02-11 17:25:20.578682+08
16	16	\nSELECT\n  renew_times,\n  COUNT(*) AS contract_cnt,\n  SUM(principal) AS principal_sum\nFROM deposit_contract\nWHERE auto_renew='Y'\nGROUP BY renew_times\nORDER BY renew_times;\n	{deposit_contract}	2026-02-11 17:25:20.58194+08
17	17	\nSELECT\n  c.industry,\n  SUM(dc.principal) AS principal_sum,\n  ROUND(AVG(dc.agreed_rate)::numeric, 6) AS avg_rate\nFROM corp_customer c\nJOIN corp_account a ON a.cust_id = c.cust_id\nJOIN deposit_contract dc ON dc.acct_id = a.acct_id\nWHERE dc.status='ACTIVE'\nGROUP BY c.industry\nORDER BY principal_sum DESC;\n	{corp_account,corp_customer,deposit_contract}	2026-02-11 17:25:20.583558+08
18	18	\nWITH total AS (\n  SELECT SUM(principal) AS total_amt\n  FROM deposit_contract\n  WHERE status='ACTIVE'\n),\nstructured AS (\n  SELECT SUM(dc.principal) AS structured_amt\n  FROM deposit_contract dc\n  JOIN deposit_product p ON p.prod_id = dc.prod_id\n  WHERE dc.status='ACTIVE' AND p.deposit_type='STRUCTURED'\n)\nSELECT\n  structured.structured_amt,\n  total.total_amt,\n  ROUND(structured.structured_amt / NULLIF(total.total_amt,0) * 100, 2) AS pct\nFROM structured, total;\n	{deposit_contract,deposit_product,structured}	2026-02-11 17:25:20.585053+08
19	19	\nWITH base AS (\n  SELECT\n    city,\n    COUNT(*) AS lead_cnt,\n    SUM(CASE WHEN stage='WON' THEN 1 ELSE 0 END) AS won_cnt,\n    SUM(CASE WHEN stage='WON' THEN est_deposit_amount ELSE 0 END) AS won_est_amount\n  FROM lead\n  GROUP BY city\n)\nSELECT\n  city,\n  lead_cnt,\n  won_cnt,\n  ROUND(won_cnt::numeric / NULLIF(lead_cnt,0) * 100, 2) AS won_rate_pct,\n  won_est_amount\nFROM base\nORDER BY won_rate_pct DESC, won_est_amount DESC;\n	{base,lead}	2026-02-11 17:25:20.586399+08
20	20	\nSELECT\n  l.stage,\n  COUNT(*) AS cnt,\n  SUM(l.est_deposit_amount) AS est_amount_sum\nFROM lead l\nJOIN campaign c ON c.camp_id = l.camp_id\nWHERE c.camp_code = 'CAM2025009'\nGROUP BY l.stage\nORDER BY cnt DESC;\n	{campaign,lead}	2026-02-11 17:25:20.587538+08
21	21	\nSELECT\n  l.lead_id,\n  l.lead_name,\n  l.est_deposit_amount,\n  cc.cust_no,\n  cc.cust_name,\n  COALESCE(SUM(dc.principal) FILTER (WHERE dc.status='ACTIVE'),0) AS active_principal,\n  (COALESCE(SUM(dc.principal) FILTER (WHERE dc.status='ACTIVE'),0) - l.est_deposit_amount) AS diff\nFROM lead l\nJOIN corp_customer cc ON cc.cust_id = l.converted_cust_id\nLEFT JOIN corp_account a ON a.cust_id = cc.cust_id\nLEFT JOIN deposit_contract dc ON dc.acct_id = a.acct_id\nWHERE l.stage='WON'\n  AND l.converted_cust_id IS NOT NULL\nGROUP BY l.lead_id, l.lead_name, l.est_deposit_amount, cc.cust_no, cc.cust_name\nORDER BY diff DESC;\n	{corp_account,corp_customer,deposit_contract,lead}	2026-02-11 17:25:20.588679+08
22	22	\nWITH won AS (\n  SELECT rm_id,\n         COUNT(*) AS won_lead_cnt,\n         SUM(est_deposit_amount) AS won_est_amount\n  FROM lead\n  WHERE stage='WON'\n  GROUP BY rm_id\n),\ncontracts AS (\n  SELECT created_by_rm_id AS rm_id,\n         COUNT(*) AS contract_cnt,\n         SUM(principal) AS principal_sum\n  FROM deposit_contract\n  GROUP BY created_by_rm_id\n)\nSELECT\n  rm.rm_id,\n  rm.rm_name,\n  COALESCE(w.won_lead_cnt,0) AS won_lead_cnt,\n  COALESCE(w.won_est_amount,0) AS won_est_amount,\n  COALESCE(c.contract_cnt,0) AS contract_cnt,\n  COALESCE(c.principal_sum,0) AS principal_sum\nFROM relationship_manager rm\nLEFT JOIN won w ON w.rm_id = rm.rm_id\nLEFT JOIN contracts c ON c.rm_id = rm.rm_id\nORDER BY principal_sum DESC, won_est_amount DESC;\n	{contracts,deposit_contract,lead,relationship_manager,won}	2026-02-11 17:25:20.589816+08
23	23	\nSELECT\n  b.branch_name,\n  COUNT(DISTINCT c.camp_id) AS camp_cnt,\n  COUNT(l.lead_id) AS lead_cnt\nFROM branch b\nLEFT JOIN campaign c ON c.owner_branch_id = b.branch_id\nLEFT JOIN lead l ON l.camp_id = c.camp_id\nGROUP BY b.branch_name\nORDER BY lead_cnt DESC;\n	{branch,campaign,lead}	2026-02-11 17:25:20.59092+08
24	24	\nWITH active_total AS (\n  SELECT\n    c.cust_id,\n    SUM(dc.principal) AS total_active\n  FROM corp_customer c\n  JOIN corp_account a ON a.cust_id=c.cust_id\n  JOIN deposit_contract dc ON dc.acct_id=a.acct_id\n  WHERE dc.status='ACTIVE'\n  GROUP BY c.cust_id\n),\ndue_30 AS (\n  SELECT\n    c.cust_id,\n    SUM(dc.principal) AS due_30_amt\n  FROM corp_customer c\n  JOIN corp_account a ON a.cust_id=c.cust_id\n  JOIN deposit_contract dc ON dc.acct_id=a.acct_id\n  WHERE dc.status='ACTIVE'\n    AND dc.maturity_date IS NOT NULL\n    AND dc.maturity_date BETWEEN DATE '2026-02-09' AND (DATE '2026-02-09' + INTERVAL '30 days')\n  GROUP BY c.cust_id\n)\nSELECT\n  c.cust_no,\n  c.cust_name,\n  at.total_active,\n  COALESCE(d30.due_30_amt,0) AS due_30_amt,\n  ROUND(COALESCE(d30.due_30_amt,0) / NULLIF(at.total_active,0) * 100, 2) AS due_30_pct\nFROM corp_customer c\nJOIN active_total at ON at.cust_id=c.cust_id\nLEFT JOIN due_30 d30 ON d30.cust_id=c.cust_id\nORDER BY due_30_pct DESC NULLS LAST, due_30_amt DESC;\n	{active_total,corp_account,corp_customer,deposit_contract,due_30}	2026-02-11 17:25:20.592407+08
25	25	\nSELECT\n  dc.contract_no,\n  c.cust_name,\n  dc.principal,\n  dc.maturity_date\nFROM deposit_contract dc\nJOIN corp_account a ON a.acct_id = dc.acct_id\nJOIN corp_customer c ON c.cust_id = a.cust_id\nWHERE dc.maturity_date IS NOT NULL\n  AND EXTRACT(MONTH FROM dc.maturity_date) = 12\nORDER BY dc.maturity_date;\n	{corp_account,corp_customer,dc.maturity_date,deposit_contract}	2026-02-11 17:25:20.593481+08
26	26	\nSELECT\n  a.acct_no,\n  c.cust_name,\n  MAX(tx.txn_time) AS last_txn_time,\n  COUNT(*) AS txn_cnt_30d\nFROM corp_account a\nJOIN corp_customer c ON c.cust_id = a.cust_id\nJOIN deposit_txn tx ON tx.acct_id = a.acct_id\nWHERE a.status='FROZEN'\n  AND tx.txn_time >= (TIMESTAMP '2026-02-09' - INTERVAL '30 days')\nGROUP BY a.acct_no, c.cust_name\nORDER BY last_txn_time DESC;\n	{corp_account,corp_customer,deposit_txn}	2026-02-11 17:25:20.594731+08
27	27	\nSELECT\n  dc.contract_no,\n  p.prod_code,\n  p.min_amount,\n  dc.principal\nFROM deposit_contract dc\nJOIN deposit_product p ON p.prod_id = dc.prod_id\nWHERE dc.principal < p.min_amount\nORDER BY (p.min_amount - dc.principal) DESC;\n	{deposit_contract,deposit_product}	2026-02-11 17:25:20.59632+08
28	28	\nSELECT\n  dc.contract_no,\n  c.cust_name,\n  COUNT(*) AS withdraw_cnt\nFROM deposit_txn tx\nJOIN deposit_contract dc ON dc.contract_id = tx.contract_id\nJOIN deposit_product p ON p.prod_id = dc.prod_id\nJOIN corp_account a ON a.acct_id = dc.acct_id\nJOIN corp_customer c ON c.cust_id = a.cust_id\nWHERE p.deposit_type='NOTICE'\n  AND tx.txn_type='WITHDRAW'\nGROUP BY dc.contract_no, c.cust_name\nORDER BY withdraw_cnt DESC, dc.contract_no;\n	{corp_account,corp_customer,deposit_contract,deposit_product,deposit_txn}	2026-02-11 17:25:20.597427+08
29	29	\nSELECT\n  c.cust_no,\n  c.cust_name,\n  ct.contact_name,\n  ct.role_title,\n  ct.phone,\n  ct.email\nFROM corp_customer c\nJOIN corp_contact ct ON ct.cust_id = c.cust_id\nWHERE c.cust_no='C300016'\nORDER BY ct.role_title, ct.contact_name;\n	{corp_contact,corp_customer}	2026-02-11 17:25:20.5985+08
30	30	\nSELECT\n  c.cust_no,\n  c.cust_name,\n  MAX(tx.txn_time) AS last_txn_time,\n  (ARRAY_AGG(tx.txn_type ORDER BY tx.txn_time DESC))[1] AS last_txn_type\nFROM corp_customer c\nJOIN corp_account a ON a.cust_id=c.cust_id\nJOIN deposit_txn tx ON tx.acct_id=a.acct_id\nGROUP BY c.cust_no, c.cust_name\nORDER BY last_txn_time DESC;\n	{corp_account,corp_customer,deposit_txn}	2026-02-11 17:25:20.599683+08
31	31	\nSELECT\n  c.risk_level,\n  COUNT(DISTINCT dc.contract_id) AS opened_contract_cnt,\n  SUM(tx.amount) AS opened_amount_sum\nFROM deposit_txn tx\nJOIN deposit_contract dc ON dc.contract_id = tx.contract_id\nJOIN corp_account a ON a.acct_id = dc.acct_id\nJOIN corp_customer c ON c.cust_id = a.cust_id\nWHERE tx.txn_type='OPEN'\n  AND tx.txn_time >= (TIMESTAMP '2026-02-09' - INTERVAL '180 days')\nGROUP BY c.risk_level\nORDER BY opened_amount_sum DESC;\n	{corp_account,corp_customer,deposit_contract,deposit_txn}	2026-02-11 17:25:20.601456+08
32	32	\nSELECT\n  c.cust_no,\n  c.cust_name,\n  c.branch_id AS cust_branch_id,\n  a.branch_id AS acct_branch_id,\n  COUNT(*) AS acct_cnt\nFROM corp_customer c\nJOIN corp_account a ON a.cust_id=c.cust_id\nWHERE c.branch_id <> a.branch_id\nGROUP BY c.cust_no, c.cust_name, c.branch_id, a.branch_id\nORDER BY acct_cnt DESC;\n	{corp_account,corp_customer}	2026-02-11 17:25:20.60275+08
33	33	\nSELECT\n  p.deposit_type,\n  AVG(p.term_days) AS avg_term_days,\n  COUNT(*) AS contract_cnt\nFROM deposit_contract dc\nJOIN deposit_product p ON p.prod_id = dc.prod_id\nGROUP BY p.deposit_type\nORDER BY contract_cnt DESC;\n	{deposit_contract,deposit_product}	2026-02-11 17:25:20.60382+08
34	34	\nSELECT\n  b.branch_name,\n  SUM(ABS(tx.amount)) AS closed_amount_sum\nFROM deposit_txn tx\nJOIN deposit_contract dc ON dc.contract_id = tx.contract_id\nJOIN corp_account a ON a.acct_id = dc.acct_id\nJOIN branch b ON b.branch_id = a.branch_id\nWHERE tx.txn_type='CLOSE'\n  AND tx.txn_time >= (TIMESTAMP '2026-02-09' - INTERVAL '60 days')\nGROUP BY b.branch_name\nORDER BY closed_amount_sum DESC;\n	{branch,corp_account,deposit_contract,deposit_txn}	2026-02-11 17:25:20.604958+08
35	35	\nSELECT\n  rm.rm_id,\n  rm.rm_name,\n  COUNT(*) AS contract_cnt,\n  ROUND(AVG(dc.principal)::numeric,2) AS avg_principal\nFROM deposit_contract dc\nJOIN relationship_manager rm ON rm.rm_id = dc.created_by_rm_id\nGROUP BY rm.rm_id, rm.rm_name\nORDER BY avg_principal DESC;\n	{deposit_contract,relationship_manager}	2026-02-11 17:25:20.60607+08
36	36	\nWITH active AS (\n  SELECT\n    c.cust_id,\n    SUM(dc.principal) AS active_principal,\n    AVG(dc.agreed_rate) AS avg_rate\n  FROM corp_customer c\n  JOIN corp_account a ON a.cust_id=c.cust_id\n  JOIN deposit_contract dc ON dc.acct_id=a.acct_id\n  WHERE c.risk_level='HIGH' AND dc.status='ACTIVE'\n  GROUP BY c.cust_id\n),\ninterest_paid AS (\n  SELECT\n    c.cust_id,\n    SUM(tx.amount) AS interest_paid_sum\n  FROM corp_customer c\n  JOIN corp_account a ON a.cust_id=c.cust_id\n  JOIN deposit_txn tx ON tx.acct_id=a.acct_id\n  WHERE c.risk_level='HIGH' AND tx.txn_type='INTEREST'\n  GROUP BY c.cust_id\n)\nSELECT\n  c.cust_no,\n  c.cust_name,\n  active.active_principal,\n  ROUND(active.avg_rate::numeric,6) AS avg_rate,\n  COALESCE(ip.interest_paid_sum,0) AS interest_paid_sum\nFROM corp_customer c\nLEFT JOIN active ON active.cust_id=c.cust_id\nLEFT JOIN interest_paid ip ON ip.cust_id=c.cust_id\nWHERE c.risk_level='HIGH'\nORDER BY active.active_principal DESC NULLS LAST;\n	{active,corp_account,corp_customer,deposit_contract,deposit_txn,interest_paid}	2026-02-11 17:25:20.607096+08
37	37	\nSELECT\n  appr_type,\n  ROUND(AVG((requested_rate - base_rate) * 10000)::numeric, 2) AS avg_override_bp,\n  COUNT(*) AS cnt\nFROM approval_request\nWHERE appr_type='RATE_OVERRIDE' AND requested_rate IS NOT NULL\nGROUP BY appr_type;\n	{approval_request}	2026-02-11 17:25:20.608351+08
38	38	\nSELECT\n  camp_code,\n  camp_name,\n  start_date,\n  end_date,\n  (end_date - DATE '2026-02-09') AS days_left\nFROM campaign\nWHERE status='RUNNING'\n  AND DATE '2026-02-09' BETWEEN start_date AND end_date\nORDER BY days_left, camp_code;\n	{campaign}	2026-02-11 17:25:20.609549+08
39	39	\nSELECT\n  c.target_industry,\n  COUNT(*) FILTER (WHERE l.stage='WON') AS won_cnt,\n  SUM(l.est_deposit_amount) FILTER (WHERE l.stage='WON') AS won_est_amount\nFROM campaign c\nLEFT JOIN lead l ON l.camp_id=c.camp_id\nWHERE c.start_date >= (DATE '2026-02-09' - INTERVAL '365 days')\nGROUP BY c.target_industry\nORDER BY won_est_amount DESC NULLS LAST;\n	{campaign,lead}	2026-02-11 17:25:20.610619+08
40	40	\nWITH seq AS (\n  SELECT\n    acct_id,\n    txn_time,\n    txn_type,\n    LAG(txn_time) OVER (PARTITION BY acct_id ORDER BY txn_time) AS prev_time,\n    LAG(txn_type) OVER (PARTITION BY acct_id ORDER BY txn_time) AS prev_type\n  FROM deposit_txn\n)\nSELECT\n  acct_id,\n  prev_time AS close_time,\n  txn_time  AS reopen_time\nFROM seq\nWHERE txn_type='OPEN'\n  AND prev_type='CLOSE'\n  AND txn_time <= (prev_time + INTERVAL '7 days')\nORDER BY reopen_time DESC;\n	{deposit_txn,seq}	2026-02-11 17:25:20.61166+08
41	41	\nSELECT\n  p.prod_code,\n  p.prod_name,\n  COUNT(DISTINCT dc.contract_id) AS contract_cnt,\n  SUM(tx.amount) AS opened_amount_sum\nFROM deposit_txn tx\nJOIN deposit_contract dc ON dc.contract_id=tx.contract_id\nJOIN deposit_product p ON p.prod_id=dc.prod_id\nWHERE tx.txn_type='OPEN'\n  AND tx.txn_time >= TIMESTAMP '2025-01-01'\n  AND tx.txn_time <  TIMESTAMP '2026-01-01'\nGROUP BY p.prod_code, p.prod_name\nORDER BY opened_amount_sum DESC;\n	{deposit_contract,deposit_product,deposit_txn}	2026-02-11 17:25:20.61286+08
42	42	\nSELECT\n  c.cust_no,\n  c.cust_name,\n  COUNT(DISTINCT dc.prod_id) AS active_product_cnt\nFROM corp_customer c\nJOIN corp_account a ON a.cust_id=c.cust_id\nJOIN deposit_contract dc ON dc.acct_id=a.acct_id\nWHERE dc.status='ACTIVE'\nGROUP BY c.cust_no, c.cust_name\nORDER BY active_product_cnt DESC, c.cust_no;\n	{corp_account,corp_customer,deposit_contract}	2026-02-11 17:25:20.614061+08
43	43	\nSELECT\n  dc.created_by_rm_id,\n  rm.rm_name,\n  dc.start_date,\n  COUNT(*) AS contract_cnt,\n  SUM(dc.principal) AS principal_sum\nFROM deposit_contract dc\nJOIN relationship_manager rm ON rm.rm_id = dc.created_by_rm_id\nGROUP BY dc.created_by_rm_id, rm.rm_name, dc.start_date\nHAVING COUNT(*) >= 2\nORDER BY contract_cnt DESC, principal_sum DESC;\n	{deposit_contract,relationship_manager}	2026-02-11 17:25:20.615116+08
44	44	\nSELECT\n  dc.channel,\n  COUNT(*) AS contract_cnt,\n  SUM(dc.principal) AS principal_sum,\n  ROUND(AVG(dc.agreed_rate)::numeric,6) AS avg_rate\nFROM deposit_contract dc\nGROUP BY dc.channel\nORDER BY principal_sum DESC;\n	{deposit_contract}	2026-02-11 17:25:20.616244+08
45	45	\nSELECT\n  c.cust_no,\n  c.cust_name,\n  SUM(tx.amount) FILTER (WHERE tx.txn_type='INTEREST') AS interest_paid_sum,\n  MAX(tx.txn_time) FILTER (WHERE tx.txn_type='INTEREST') AS last_interest_time\nFROM corp_customer c\nJOIN corp_account a ON a.cust_id=c.cust_id\nJOIN deposit_txn tx ON tx.acct_id=a.acct_id\nGROUP BY c.cust_no, c.cust_name\nORDER BY interest_paid_sum DESC NULLS LAST;\n	{corp_account,corp_customer,deposit_txn}	2026-02-11 17:25:20.617359+08
46	46	\nSELECT\n  ar.appr_id,\n  ar.requested_at,\n  c.cust_name,\n  p.prod_name,\n  dc.principal,\n  dc.agreed_rate,\n  ar.appr_type\nFROM approval_request ar\nJOIN deposit_contract dc ON dc.contract_id=ar.contract_id\nJOIN corp_account a ON a.acct_id=dc.acct_id\nJOIN corp_customer c ON c.cust_id=a.cust_id\nJOIN deposit_product p ON p.prod_id=dc.prod_id\nWHERE ar.status='PENDING'\nORDER BY ar.requested_at;\n	{approval_request,corp_account,corp_customer,deposit_contract,deposit_product}	2026-02-11 17:25:20.619291+08
47	47	\nSELECT\n  b.branch_name,\n  COUNT(DISTINCT c.cust_id) FILTER (WHERE c.kyc_status<>'PASSED') AS non_passed_cust_cnt,\n  SUM(dc.principal) FILTER (WHERE c.kyc_status<>'PASSED' AND dc.status='ACTIVE') AS non_passed_active_principal\nFROM branch b\nLEFT JOIN corp_customer c ON c.branch_id=b.branch_id\nLEFT JOIN corp_account a ON a.cust_id=c.cust_id\nLEFT JOIN deposit_contract dc ON dc.acct_id=a.acct_id\nGROUP BY b.branch_name\nORDER BY non_passed_active_principal DESC NULLS LAST;\n	{branch,corp_account,corp_customer,deposit_contract}	2026-02-11 17:25:20.620947+08
48	48	\nSELECT\n  c.cust_no,\n  c.cust_name,\n  SUM(dc.principal) AS total_principal,\n  ROUND(SUM(dc.principal*dc.agreed_rate)/NULLIF(SUM(dc.principal),0), 6) AS wavg_rate\nFROM corp_customer c\nJOIN corp_account a ON a.cust_id=c.cust_id\nJOIN deposit_contract dc ON dc.acct_id=a.acct_id\nWHERE dc.status='ACTIVE'\nGROUP BY c.cust_no, c.cust_name\nORDER BY total_principal DESC;\n	{corp_account,corp_customer,deposit_contract}	2026-02-11 17:25:20.622135+08
49	49	\nSELECT\n  *\nFROM interest_accrual\nWHERE posted='Y' AND post_txn_id IS NULL;\n	{interest_accrual}	2026-02-11 17:25:20.623642+08
50	50	\nWITH flow AS (\n  SELECT\n    c.cust_id,\n    SUM(\n      CASE\n        WHEN tx.txn_type IN ('OPEN','ADD','INTEREST') THEN tx.amount\n        WHEN tx.txn_type IN ('WITHDRAW','CLOSE') THEN tx.amount\n        ELSE 0\n      END\n    ) AS net_change\n  FROM corp_customer c\n  JOIN corp_account a ON a.cust_id=c.cust_id\n  JOIN deposit_txn tx ON tx.acct_id=a.acct_id\n  WHERE tx.txn_time >= (TIMESTAMP '2026-02-09' - INTERVAL '90 days')\n  GROUP BY c.cust_id\n)\nSELECT\n  c.cust_no,\n  c.cust_name,\n  f.net_change\nFROM flow f\nJOIN corp_customer c ON c.cust_id=f.cust_id\nORDER BY f.net_change DESC;\n	{corp_account,corp_customer,deposit_txn,flow}	2026-02-11 17:25:20.624781+08
\.


--
-- TOC entry 3577 (class 0 OID 16550)
-- Dependencies: 224
-- Data for Name: interest_accrual; Type: TABLE DATA; Schema: public; Owner: root
--

COPY public.interest_accrual (accrual_id, contract_id, accrual_date, accrual_amount, accrual_rate, day_count, posted, post_txn_id) FROM stdin;
1	1	2025-02-23	9287.67	0.011300	15	Y	2
2	2	2025-06-24	168904.11	0.013700	90	Y	5
3	3	2026-04-15	316000.00	0.015800	365	Y	8
4	5	2025-11-09	48986.30	0.014900	150	Y	13
5	6	2026-09-13	68000.00	0.013600	365	Y	16
6	7	2026-01-09	10389.04	0.015800	240	Y	18
7	8	2025-09-28	16643.84	0.013500	150	Y	21
8	9	2027-01-11	140800.00	0.017600	365	Y	23
9	10	2025-07-26	220931.51	0.016800	240	Y	25
10	11	2024-11-23	2876.71	0.010000	7	Y	27
11	12	2025-12-03	12526.03	0.012700	45	Y	30
12	13	2025-04-11	399452.05	0.016200	180	Y	32
13	14	2025-05-13	904.11	0.011000	15	Y	35
14	15	2025-02-28	29095.89	0.011800	30	Y	38
15	16	2024-12-05	10027.40	0.012200	15	Y	41
16	17	2025-08-14	18616.44	0.015100	90	Y	44
17	18	2025-03-05	2473.97	0.012900	14	Y	47
18	19	2025-03-03	83835.62	0.013600	45	Y	49
19	20	2025-11-05	480000.00	0.016000	365	Y	52
20	24	2026-02-01	35260.27	0.014300	90	Y	61
21	25	2025-11-19	28356.16	0.011500	180	Y	63
22	27	2025-05-19	180000.00	0.014600	90	Y	68
23	28	2026-08-06	235500.00	0.015700	365	Y	71
24	29	2026-03-29	17260.27	0.014000	90	Y	74
25	31	2024-11-30	820.82	0.010700	14	Y	79
26	32	2026-10-31	1990000.00	0.019900	730	Y	82
27	34	2025-08-22	29589.04	0.012000	30	Y	85
28	37	2030-09-01	1624000.00	0.040600	1825	Y	90
29	38	2030-03-22	2025000.00	0.040500	1825	Y	92
30	40	2025-06-20	9780.82	0.011900	30	Y	97
31	6	2026-01-31	5589.04	0.013600	30	N	\N
32	8	2026-01-31	3328.77	0.013500	30	N	\N
33	9	2026-01-31	11572.60	0.017600	30	N	\N
34	10	2026-01-31	27616.44	0.016800	30	N	\N
35	12	2026-01-31	8350.68	0.012700	30	N	\N
36	18	2026-01-31	5301.37	0.012900	30	N	\N
37	24	2026-01-31	11753.42	0.014300	30	N	\N
38	29	2026-01-31	5753.42	0.014000	30	N	\N
39	32	2026-01-31	81780.82	0.019900	30	N	\N
40	33	2026-01-31	16890.41	0.013700	30	N	\N
41	35	2026-01-31	16191.78	0.019700	30	N	\N
42	36	2026-01-31	24164.38	0.019600	30	N	\N
43	37	2026-01-31	26695.89	0.040600	30	N	\N
\.


--
-- TOC entry 3579 (class 0 OID 16583)
-- Dependencies: 226
-- Data for Name: lead; Type: TABLE DATA; Schema: public; Owner: root
--

COPY public.lead (lead_id, camp_id, lead_name, industry, city, est_deposit_amount, stage, rm_id, created_date, converted_cust_id, note) FROM stdin;
1	4	南山材料有限公司	新能源	宁波	30000000.00	WON	10	2025-01-20	8	需先完成KYC更新和受益所有人确认
2	\N	鼎盛材料有限公司	金融服务	大连	20000000.00	WON	1	2025-02-10	1	客户对通知存款灵活性敏感，需结合现金管理
3	9	云帆医药股份有限公司	文旅餐饮	大连	30000000.00	WON	10	2025-05-02	11	客户对通知存款灵活性敏感，需结合现金管理
4	3	星河智能集团有限公司	农林牧渔	重庆	5000000.00	WON	20	2025-09-13	4	资金来源：经营性回款，计划分批入账
5	13	盛景食品股份有限公司	批发零售	深圳	15000000.00	WON	20	2025-01-01	23	客户对通知存款灵活性敏感，需结合现金管理
6	16	中科科技股份有限公司	教育培训	北京	20000000.00	WON	17	2025-10-06	21	资金来源：经营性回款，计划分批入账
7	8	明德供应链股份有限公司	建筑业	广州	15000000.00	WON	1	2026-01-18	28	竞争行给出上浮20bp报价
8	1	博远智能有限公司	文旅餐饮	天津	30000000.00	WON	18	2025-06-30	5	竞争行给出上浮20bp报价
9	4	瑞辰新材料有限公司	建筑业	北京	15000000.00	PROPOSAL	23	2025-02-02	\N	资金来源：经营性回款，计划分批入账
10	16	云帆投资集团有限公司	建筑业	武汉	15000000.00	LOST	18	2025-07-23	\N	客户对通知存款灵活性敏感，需结合现金管理
11	20	明德制造股份有限公司	医疗健康	天津	20000000.00	NEW	9	2025-06-19	\N	资金来源：经营性回款，计划分批入账
12	5	启明农业集团有限公司	交通物流	深圳	20000000.00	LOST	23	2025-09-12	\N	客户对通知存款灵活性敏感，需结合现金管理
13	13	瑞辰电子有限公司	软件与信息服务	西安	10000000.00	LOST	6	2025-11-05	\N	资金来源：经营性回款，计划分批入账
14	14	南山汽车股份有限公司	教育培训	北京	15000000.00	PROPOSAL	23	2025-11-05	\N	需先完成KYC更新和受益所有人确认
15	13	蓝海数据集团有限公司	医疗健康	长沙	5000000.00	NEW	21	2025-05-21	\N	客户对通知存款灵活性敏感，需结合现金管理
16	4	智汇供应链有限公司	文旅餐饮	长沙	15000000.00	PROPOSAL	22	2025-11-08	\N	对结构性存款有兴趣，关注最低保障收益
17	18	北辰汽车股份有限公司	能源化工	天津	3000000.00	CONTACTED	20	2025-01-17	\N	需先完成KYC更新和受益所有人确认
18	4	西成教育有限公司	软件与信息服务	上海	5000000.00	LOST	12	2025-09-29	\N	对结构性存款有兴趣，关注最低保障收益
19	16	启航投资股份有限公司	新能源	天津	8000000.00	NEW	18	2025-07-18	\N	需先完成KYC更新和受益所有人确认
20	9	天启建工有限公司	教育培训	南京	30000000.00	CONTACTED	16	2025-12-22	\N	客户对通知存款灵活性敏感，需结合现金管理
21	10	中科咨询股份有限公司	交通物流	南京	5000000.00	NEW	12	2025-12-08	\N	资金来源：经营性回款，计划分批入账
22	16	明德建工有限公司	教育培训	上海	15000000.00	CONTACTED	4	2025-04-25	\N	需先完成KYC更新和受益所有人确认
23	18	智汇装备有限公司	软件与信息服务	武汉	20000000.00	LOST	15	2025-07-08	\N	对结构性存款有兴趣，关注最低保障收益
24	16	蓝海建工股份有限公司	文旅餐饮	深圳	30000000.00	LOST	14	2025-07-30	\N	对结构性存款有兴趣，关注最低保障收益
25	16	西成食品有限公司	批发零售	厦门	2000000.00	LOST	5	2025-06-26	\N	客户对通知存款灵活性敏感，需结合现金管理
26	16	宏达电子集团有限公司	建筑业	长沙	10000000.00	CONTACTED	10	2025-03-20	\N	客户对通知存款灵活性敏感，需结合现金管理
27	8	启航建工集团有限公司	交通物流	大连	3000000.00	LOST	21	2025-04-11	\N	需先完成KYC更新和受益所有人确认
28	20	智汇物流集团有限公司	农林牧渔	大连	15000000.00	LOST	19	2025-03-28	\N	需先完成KYC更新和受益所有人确认
29	1	西成投资集团有限公司	交通物流	成都	20000000.00	NEW	3	2025-01-15	\N	需先完成KYC更新和受益所有人确认
30	20	瑞辰智能股份有限公司	教育培训	重庆	20000000.00	LOST	16	2025-01-16	\N	资金来源：经营性回款，计划分批入账
\.


--
-- TOC entry 3569 (class 0 OID 16396)
-- Dependencies: 216
-- Data for Name: relationship_manager; Type: TABLE DATA; Schema: public; Owner: root
--

COPY public.relationship_manager (rm_id, employee_no, rm_name, branch_id, hire_date, grade, phone, email) FROM stdin;
1	E20001	朱桂英娟	6	2023-07-25	G7	13122448136	rm01@demo-bank.example
2	E20002	赵飞	13	2021-10-08	G7	13071662963	rm02@demo-bank.example
3	E20003	赵桂兰霞	18	2024-04-20	G7	13935808537	rm03@demo-bank.example
4	E20004	王涛	3	2015-11-23	G6	13161019678	rm04@demo-bank.example
5	E20005	高玲飞	9	2017-05-08	G7	13191756179	rm05@demo-bank.example
6	E20006	郭明桂兰	6	2018-01-10	G6	13517507864	rm06@demo-bank.example
7	E20007	王刚	8	2015-09-29	G6	13952235350	rm07@demo-bank.example
8	E20008	林丹	7	2022-03-18	G8	13245551614	rm08@demo-bank.example
9	E20009	黄超	5	2019-10-21	G8	13539436733	rm09@demo-bank.example
10	E20010	何宇敏	5	2024-08-28	G5	13294214382	rm10@demo-bank.example
11	E20011	朱静	6	2021-09-06	G8	13843744231	rm11@demo-bank.example
12	E20012	张磊	18	2021-01-08	G7	13524972279	rm12@demo-bank.example
13	E20013	朱勇	10	2023-02-05	G7	13833978249	rm13@demo-bank.example
14	E20014	赵平	17	2020-09-10	G6	13260185867	rm14@demo-bank.example
15	E20015	郭睿	6	2021-09-19	G7	13712614124	rm15@demo-bank.example
16	E20016	孙平明	4	2024-11-05	G5	13175228535	rm16@demo-bank.example
17	E20017	郭军晨	3	2021-03-01	G6	13480823176	rm17@demo-bank.example
18	E20018	朱娟	20	2023-06-21	G6	13463551839	rm18@demo-bank.example
19	E20019	高睿	12	2017-10-12	G6	13155377076	rm19@demo-bank.example
20	E20020	马涛	1	2015-01-30	G5	13040728046	rm20@demo-bank.example
21	E20021	王桂英明	3	2018-02-14	G8	13382374753	rm21@demo-bank.example
22	E20022	马晨晨	5	2024-01-21	G8	13322660194	rm22@demo-bank.example
23	E20023	朱飞	4	2020-03-27	G5	13118135295	rm23@demo-bank.example
24	E20024	徐强杰	13	2021-01-05	G8	13266623995	rm24@demo-bank.example
\.


--
-- TOC entry 3589 (class 0 OID 0)
-- Dependencies: 227
-- Name: historical_sql_id_seq; Type: SEQUENCE SET; Schema: public; Owner: root
--

SELECT pg_catalog.setval('public.historical_sql_id_seq', 50, true);


--
-- TOC entry 3379 (class 2606 OID 16518)
-- Name: approval_request approval_request_pkey; Type: CONSTRAINT; Schema: public; Owner: root
--

ALTER TABLE ONLY public.approval_request
    ADD CONSTRAINT approval_request_pkey PRIMARY KEY (appr_id);


--
-- TOC entry 3339 (class 2606 OID 16395)
-- Name: branch branch_branch_code_key; Type: CONSTRAINT; Schema: public; Owner: root
--

ALTER TABLE ONLY public.branch
    ADD CONSTRAINT branch_branch_code_key UNIQUE (branch_code);


--
-- TOC entry 3341 (class 2606 OID 16393)
-- Name: branch branch_pkey; Type: CONSTRAINT; Schema: public; Owner: root
--

ALTER TABLE ONLY public.branch
    ADD CONSTRAINT branch_pkey PRIMARY KEY (branch_id);


--
-- TOC entry 3392 (class 2606 OID 16575)
-- Name: campaign campaign_camp_code_key; Type: CONSTRAINT; Schema: public; Owner: root
--

ALTER TABLE ONLY public.campaign
    ADD CONSTRAINT campaign_camp_code_key UNIQUE (camp_code);


--
-- TOC entry 3394 (class 2606 OID 16573)
-- Name: campaign campaign_pkey; Type: CONSTRAINT; Schema: public; Owner: root
--

ALTER TABLE ONLY public.campaign
    ADD CONSTRAINT campaign_pkey PRIMARY KEY (camp_id);


--
-- TOC entry 3360 (class 2606 OID 16452)
-- Name: corp_account corp_account_acct_no_key; Type: CONSTRAINT; Schema: public; Owner: root
--

ALTER TABLE ONLY public.corp_account
    ADD CONSTRAINT corp_account_acct_no_key UNIQUE (acct_no);


--
-- TOC entry 3362 (class 2606 OID 16450)
-- Name: corp_account corp_account_pkey; Type: CONSTRAINT; Schema: public; Owner: root
--

ALTER TABLE ONLY public.corp_account
    ADD CONSTRAINT corp_account_pkey PRIMARY KEY (acct_id);


--
-- TOC entry 3357 (class 2606 OID 16437)
-- Name: corp_contact corp_contact_pkey; Type: CONSTRAINT; Schema: public; Owner: root
--

ALTER TABLE ONLY public.corp_contact
    ADD CONSTRAINT corp_contact_pkey PRIMARY KEY (contact_id);


--
-- TOC entry 3348 (class 2606 OID 16417)
-- Name: corp_customer corp_customer_cust_no_key; Type: CONSTRAINT; Schema: public; Owner: root
--

ALTER TABLE ONLY public.corp_customer
    ADD CONSTRAINT corp_customer_cust_no_key UNIQUE (cust_no);


--
-- TOC entry 3350 (class 2606 OID 16415)
-- Name: corp_customer corp_customer_pkey; Type: CONSTRAINT; Schema: public; Owner: root
--

ALTER TABLE ONLY public.corp_customer
    ADD CONSTRAINT corp_customer_pkey PRIMARY KEY (cust_id);


--
-- TOC entry 3352 (class 2606 OID 16419)
-- Name: corp_customer corp_customer_reg_no_key; Type: CONSTRAINT; Schema: public; Owner: root
--

ALTER TABLE ONLY public.corp_customer
    ADD CONSTRAINT corp_customer_reg_no_key UNIQUE (reg_no);


--
-- TOC entry 3371 (class 2606 OID 16492)
-- Name: deposit_contract deposit_contract_contract_no_key; Type: CONSTRAINT; Schema: public; Owner: root
--

ALTER TABLE ONLY public.deposit_contract
    ADD CONSTRAINT deposit_contract_contract_no_key UNIQUE (contract_no);


--
-- TOC entry 3373 (class 2606 OID 16490)
-- Name: deposit_contract deposit_contract_pkey; Type: CONSTRAINT; Schema: public; Owner: root
--

ALTER TABLE ONLY public.deposit_contract
    ADD CONSTRAINT deposit_contract_pkey PRIMARY KEY (contract_id);


--
-- TOC entry 3366 (class 2606 OID 16476)
-- Name: deposit_product deposit_product_pkey; Type: CONSTRAINT; Schema: public; Owner: root
--

ALTER TABLE ONLY public.deposit_product
    ADD CONSTRAINT deposit_product_pkey PRIMARY KEY (prod_id);


--
-- TOC entry 3368 (class 2606 OID 16478)
-- Name: deposit_product deposit_product_prod_code_key; Type: CONSTRAINT; Schema: public; Owner: root
--

ALTER TABLE ONLY public.deposit_product
    ADD CONSTRAINT deposit_product_prod_code_key UNIQUE (prod_code);


--
-- TOC entry 3383 (class 2606 OID 16536)
-- Name: deposit_txn deposit_txn_pkey; Type: CONSTRAINT; Schema: public; Owner: root
--

ALTER TABLE ONLY public.deposit_txn
    ADD CONSTRAINT deposit_txn_pkey PRIMARY KEY (txn_id);


--
-- TOC entry 3403 (class 2606 OID 16923)
-- Name: historical_sql historical_sql_pkey; Type: CONSTRAINT; Schema: public; Owner: root
--

ALTER TABLE ONLY public.historical_sql
    ADD CONSTRAINT historical_sql_pkey PRIMARY KEY (id);


--
-- TOC entry 3390 (class 2606 OID 16555)
-- Name: interest_accrual interest_accrual_pkey; Type: CONSTRAINT; Schema: public; Owner: root
--

ALTER TABLE ONLY public.interest_accrual
    ADD CONSTRAINT interest_accrual_pkey PRIMARY KEY (accrual_id);


--
-- TOC entry 3401 (class 2606 OID 16590)
-- Name: lead lead_pkey; Type: CONSTRAINT; Schema: public; Owner: root
--

ALTER TABLE ONLY public.lead
    ADD CONSTRAINT lead_pkey PRIMARY KEY (lead_id);


--
-- TOC entry 3344 (class 2606 OID 16402)
-- Name: relationship_manager relationship_manager_employee_no_key; Type: CONSTRAINT; Schema: public; Owner: root
--

ALTER TABLE ONLY public.relationship_manager
    ADD CONSTRAINT relationship_manager_employee_no_key UNIQUE (employee_no);


--
-- TOC entry 3346 (class 2606 OID 16400)
-- Name: relationship_manager relationship_manager_pkey; Type: CONSTRAINT; Schema: public; Owner: root
--

ALTER TABLE ONLY public.relationship_manager
    ADD CONSTRAINT relationship_manager_pkey PRIMARY KEY (rm_id);


--
-- TOC entry 3387 (class 1259 OID 16566)
-- Name: idx_accrual_contract_date; Type: INDEX; Schema: public; Owner: root
--

CREATE INDEX idx_accrual_contract_date ON public.interest_accrual USING btree (contract_id, accrual_date);


--
-- TOC entry 3388 (class 1259 OID 16567)
-- Name: idx_accrual_posted; Type: INDEX; Schema: public; Owner: root
--

CREATE INDEX idx_accrual_posted ON public.interest_accrual USING btree (posted);


--
-- TOC entry 3363 (class 1259 OID 16464)
-- Name: idx_acct_branch; Type: INDEX; Schema: public; Owner: root
--

CREATE INDEX idx_acct_branch ON public.corp_account USING btree (branch_id);


--
-- TOC entry 3364 (class 1259 OID 16463)
-- Name: idx_acct_cust; Type: INDEX; Schema: public; Owner: root
--

CREATE INDEX idx_acct_cust ON public.corp_account USING btree (cust_id);


--
-- TOC entry 3380 (class 1259 OID 16529)
-- Name: idx_appr_contract; Type: INDEX; Schema: public; Owner: root
--

CREATE INDEX idx_appr_contract ON public.approval_request USING btree (contract_id);


--
-- TOC entry 3381 (class 1259 OID 16530)
-- Name: idx_appr_status; Type: INDEX; Schema: public; Owner: root
--

CREATE INDEX idx_appr_status ON public.approval_request USING btree (status);


--
-- TOC entry 3395 (class 1259 OID 16581)
-- Name: idx_camp_date; Type: INDEX; Schema: public; Owner: root
--

CREATE INDEX idx_camp_date ON public.campaign USING btree (start_date, end_date);


--
-- TOC entry 3396 (class 1259 OID 16582)
-- Name: idx_camp_owner_branch; Type: INDEX; Schema: public; Owner: root
--

CREATE INDEX idx_camp_owner_branch ON public.campaign USING btree (owner_branch_id);


--
-- TOC entry 3358 (class 1259 OID 16443)
-- Name: idx_contact_cust; Type: INDEX; Schema: public; Owner: root
--

CREATE INDEX idx_contact_cust ON public.corp_contact USING btree (cust_id);


--
-- TOC entry 3374 (class 1259 OID 16508)
-- Name: idx_contract_acct; Type: INDEX; Schema: public; Owner: root
--

CREATE INDEX idx_contract_acct ON public.deposit_contract USING btree (acct_id);


--
-- TOC entry 3375 (class 1259 OID 16511)
-- Name: idx_contract_maturity; Type: INDEX; Schema: public; Owner: root
--

CREATE INDEX idx_contract_maturity ON public.deposit_contract USING btree (maturity_date);


--
-- TOC entry 3376 (class 1259 OID 16509)
-- Name: idx_contract_prod; Type: INDEX; Schema: public; Owner: root
--

CREATE INDEX idx_contract_prod ON public.deposit_contract USING btree (prod_id);


--
-- TOC entry 3377 (class 1259 OID 16510)
-- Name: idx_contract_status; Type: INDEX; Schema: public; Owner: root
--

CREATE INDEX idx_contract_status ON public.deposit_contract USING btree (status);


--
-- TOC entry 3353 (class 1259 OID 16431)
-- Name: idx_cust_branch; Type: INDEX; Schema: public; Owner: root
--

CREATE INDEX idx_cust_branch ON public.corp_customer USING btree (branch_id);


--
-- TOC entry 3354 (class 1259 OID 16432)
-- Name: idx_cust_industry; Type: INDEX; Schema: public; Owner: root
--

CREATE INDEX idx_cust_industry ON public.corp_customer USING btree (industry);


--
-- TOC entry 3355 (class 1259 OID 16430)
-- Name: idx_cust_rm; Type: INDEX; Schema: public; Owner: root
--

CREATE INDEX idx_cust_rm ON public.corp_customer USING btree (rm_id);


--
-- TOC entry 3404 (class 1259 OID 16924)
-- Name: idx_historical_sql_query_no; Type: INDEX; Schema: public; Owner: root
--

CREATE INDEX idx_historical_sql_query_no ON public.historical_sql USING btree (query_no);


--
-- TOC entry 3405 (class 1259 OID 16925)
-- Name: idx_historical_sql_tables_gin; Type: INDEX; Schema: public; Owner: root
--

CREATE INDEX idx_historical_sql_tables_gin ON public.historical_sql USING gin (tables_involved);


--
-- TOC entry 3397 (class 1259 OID 16608)
-- Name: idx_lead_campaign; Type: INDEX; Schema: public; Owner: root
--

CREATE INDEX idx_lead_campaign ON public.lead USING btree (camp_id);


--
-- TOC entry 3398 (class 1259 OID 16607)
-- Name: idx_lead_rm; Type: INDEX; Schema: public; Owner: root
--

CREATE INDEX idx_lead_rm ON public.lead USING btree (rm_id);


--
-- TOC entry 3399 (class 1259 OID 16606)
-- Name: idx_lead_stage; Type: INDEX; Schema: public; Owner: root
--

CREATE INDEX idx_lead_stage ON public.lead USING btree (stage);


--
-- TOC entry 3369 (class 1259 OID 16479)
-- Name: idx_prod_type; Type: INDEX; Schema: public; Owner: root
--

CREATE INDEX idx_prod_type ON public.deposit_product USING btree (deposit_type);


--
-- TOC entry 3342 (class 1259 OID 16408)
-- Name: idx_rm_branch; Type: INDEX; Schema: public; Owner: root
--

CREATE INDEX idx_rm_branch ON public.relationship_manager USING btree (branch_id);


--
-- TOC entry 3384 (class 1259 OID 16548)
-- Name: idx_txn_acct_time; Type: INDEX; Schema: public; Owner: root
--

CREATE INDEX idx_txn_acct_time ON public.deposit_txn USING btree (acct_id, txn_time);


--
-- TOC entry 3385 (class 1259 OID 16547)
-- Name: idx_txn_contract_time; Type: INDEX; Schema: public; Owner: root
--

CREATE INDEX idx_txn_contract_time ON public.deposit_txn USING btree (contract_id, txn_time);


--
-- TOC entry 3386 (class 1259 OID 16549)
-- Name: idx_txn_type; Type: INDEX; Schema: public; Owner: root
--

CREATE INDEX idx_txn_type ON public.deposit_txn USING btree (txn_type);


--
-- TOC entry 3415 (class 2606 OID 16519)
-- Name: approval_request approval_request_contract_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: root
--

ALTER TABLE ONLY public.approval_request
    ADD CONSTRAINT approval_request_contract_id_fkey FOREIGN KEY (contract_id) REFERENCES public.deposit_contract(contract_id);


--
-- TOC entry 3416 (class 2606 OID 16524)
-- Name: approval_request approval_request_requested_by_rm_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: root
--

ALTER TABLE ONLY public.approval_request
    ADD CONSTRAINT approval_request_requested_by_rm_id_fkey FOREIGN KEY (requested_by_rm_id) REFERENCES public.relationship_manager(rm_id);


--
-- TOC entry 3421 (class 2606 OID 16576)
-- Name: campaign campaign_owner_branch_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: root
--

ALTER TABLE ONLY public.campaign
    ADD CONSTRAINT campaign_owner_branch_id_fkey FOREIGN KEY (owner_branch_id) REFERENCES public.branch(branch_id);


--
-- TOC entry 3410 (class 2606 OID 16458)
-- Name: corp_account corp_account_branch_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: root
--

ALTER TABLE ONLY public.corp_account
    ADD CONSTRAINT corp_account_branch_id_fkey FOREIGN KEY (branch_id) REFERENCES public.branch(branch_id);


--
-- TOC entry 3411 (class 2606 OID 16453)
-- Name: corp_account corp_account_cust_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: root
--

ALTER TABLE ONLY public.corp_account
    ADD CONSTRAINT corp_account_cust_id_fkey FOREIGN KEY (cust_id) REFERENCES public.corp_customer(cust_id);


--
-- TOC entry 3409 (class 2606 OID 16438)
-- Name: corp_contact corp_contact_cust_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: root
--

ALTER TABLE ONLY public.corp_contact
    ADD CONSTRAINT corp_contact_cust_id_fkey FOREIGN KEY (cust_id) REFERENCES public.corp_customer(cust_id);


--
-- TOC entry 3407 (class 2606 OID 16425)
-- Name: corp_customer corp_customer_branch_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: root
--

ALTER TABLE ONLY public.corp_customer
    ADD CONSTRAINT corp_customer_branch_id_fkey FOREIGN KEY (branch_id) REFERENCES public.branch(branch_id);


--
-- TOC entry 3408 (class 2606 OID 16420)
-- Name: corp_customer corp_customer_rm_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: root
--

ALTER TABLE ONLY public.corp_customer
    ADD CONSTRAINT corp_customer_rm_id_fkey FOREIGN KEY (rm_id) REFERENCES public.relationship_manager(rm_id);


--
-- TOC entry 3412 (class 2606 OID 16493)
-- Name: deposit_contract deposit_contract_acct_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: root
--

ALTER TABLE ONLY public.deposit_contract
    ADD CONSTRAINT deposit_contract_acct_id_fkey FOREIGN KEY (acct_id) REFERENCES public.corp_account(acct_id);


--
-- TOC entry 3413 (class 2606 OID 16503)
-- Name: deposit_contract deposit_contract_created_by_rm_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: root
--

ALTER TABLE ONLY public.deposit_contract
    ADD CONSTRAINT deposit_contract_created_by_rm_id_fkey FOREIGN KEY (created_by_rm_id) REFERENCES public.relationship_manager(rm_id);


--
-- TOC entry 3414 (class 2606 OID 16498)
-- Name: deposit_contract deposit_contract_prod_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: root
--

ALTER TABLE ONLY public.deposit_contract
    ADD CONSTRAINT deposit_contract_prod_id_fkey FOREIGN KEY (prod_id) REFERENCES public.deposit_product(prod_id);


--
-- TOC entry 3417 (class 2606 OID 16537)
-- Name: deposit_txn deposit_txn_acct_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: root
--

ALTER TABLE ONLY public.deposit_txn
    ADD CONSTRAINT deposit_txn_acct_id_fkey FOREIGN KEY (acct_id) REFERENCES public.corp_account(acct_id);


--
-- TOC entry 3418 (class 2606 OID 16542)
-- Name: deposit_txn deposit_txn_contract_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: root
--

ALTER TABLE ONLY public.deposit_txn
    ADD CONSTRAINT deposit_txn_contract_id_fkey FOREIGN KEY (contract_id) REFERENCES public.deposit_contract(contract_id);


--
-- TOC entry 3419 (class 2606 OID 16556)
-- Name: interest_accrual interest_accrual_contract_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: root
--

ALTER TABLE ONLY public.interest_accrual
    ADD CONSTRAINT interest_accrual_contract_id_fkey FOREIGN KEY (contract_id) REFERENCES public.deposit_contract(contract_id);


--
-- TOC entry 3420 (class 2606 OID 16561)
-- Name: interest_accrual interest_accrual_post_txn_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: root
--

ALTER TABLE ONLY public.interest_accrual
    ADD CONSTRAINT interest_accrual_post_txn_id_fkey FOREIGN KEY (post_txn_id) REFERENCES public.deposit_txn(txn_id);


--
-- TOC entry 3422 (class 2606 OID 16591)
-- Name: lead lead_camp_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: root
--

ALTER TABLE ONLY public.lead
    ADD CONSTRAINT lead_camp_id_fkey FOREIGN KEY (camp_id) REFERENCES public.campaign(camp_id);


--
-- TOC entry 3423 (class 2606 OID 16601)
-- Name: lead lead_converted_cust_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: root
--

ALTER TABLE ONLY public.lead
    ADD CONSTRAINT lead_converted_cust_id_fkey FOREIGN KEY (converted_cust_id) REFERENCES public.corp_customer(cust_id);


--
-- TOC entry 3424 (class 2606 OID 16596)
-- Name: lead lead_rm_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: root
--

ALTER TABLE ONLY public.lead
    ADD CONSTRAINT lead_rm_id_fkey FOREIGN KEY (rm_id) REFERENCES public.relationship_manager(rm_id);


--
-- TOC entry 3406 (class 2606 OID 16403)
-- Name: relationship_manager relationship_manager_branch_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: root
--

ALTER TABLE ONLY public.relationship_manager
    ADD CONSTRAINT relationship_manager_branch_id_fkey FOREIGN KEY (branch_id) REFERENCES public.branch(branch_id);


-- Completed on 2026-02-12 20:15:13

--
-- PostgreSQL database dump complete
--

-- Completed on 2026-02-12 20:15:13

--
-- PostgreSQL database cluster dump complete
--

