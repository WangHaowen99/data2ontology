# 本体定义填报模板

## 1. 本体信息
- **本体名称**: `Data2Ontology Ontology Model`
- **生成时间**: `2026-03-09T15:36:07.271091`

## 2. 实体类型定义

说明：
- 每个实体使用一个小节，标题固定为 `### 类 e数字`
- `类别` 只允许填写：`entity`、`event`、`action`、`logic`
- 普通实体 `entity` 只需要填写“属性列表”
- `action`、`event`、`logic` 不再填写“属性列表”，改为填写“属性字典”
- `action`、`event`、`logic` 的“属性字典”中必须包含全部字段，如果为空，写""即可，不可缺少字段。

### 类 e1
- **实体ID**: `e1`
- **实体类型名称**: `分行`
- **类别**: `entity`
- **来源类型**: `structured`
- **来源表**: `branch`
- **属性列表**: `["branch_id", "branch_code", "branch_name", "city", "region", "open_date"]`

### 类 e2
- **实体ID**: `e2`
- **实体类型名称**: `客户经理`
- **类别**: `entity`
- **来源类型**: `structured`
- **来源表**: `relationship_manager`
- **属性列表**: `["rm_id", "employee_no", "rm_name", "branch_id", "hire_date", "grade", "phone", "email", "constraints"]`

### 类 e3
- **实体ID**: `e3`
- **实体类型名称**: `存款产品`
- **类别**: `entity`
- **来源类型**: `structured`
- **来源表**: `deposit_product`
- **属性列表**: `["prod_id", "prod_code", "prod_name", "deposit_type", "term_days", "min_amount", "base_rate", "allow_withdrawal", "interest_calc_method", "currency", "status"]`

### 类 e4
- **实体ID**: `e4`
- **实体类型名称**: `企业客户`
- **类别**: `entity`
- **来源类型**: `structured`
- **来源表**: `corp_customer`
- **属性列表**: `["cust_id", "cust_no", "cust_name", "industry", "reg_no", "tax_no", "city", "risk_level", "kyc_status", "onboarding_date", "rm_id", "branch_id", "constraints"]`

### 类 e5
- **实体ID**: `e5`
- **实体类型名称**: `企业联系人`
- **类别**: `entity`
- **来源类型**: `structured`
- **来源表**: `corp_contact`
- **属性列表**: `["contact_id", "cust_id", "contact_name", "role_title", "phone", "email"]`

### 类 e6
- **实体ID**: `e6`
- **实体类型名称**: `企业账户`
- **类别**: `entity`
- **来源类型**: `structured`
- **来源表**: `corp_account`
- **属性列表**: `["acct_id", "acct_no", "cust_id", "branch_id", "currency", "acct_type", "open_date", "status"]`

### 类 e7
- **实体ID**: `e7`
- **实体类型名称**: `审批申请`
- **类别**: `entity`
- **来源类型**: `structured`
- **来源表**: `approval_request`
- **属性列表**: `["appr_id", "contract_id", "appr_type", "requested_rate", "base_rate", "requested_by_rm_id", "requested_at", "status", "approver", "approved_at", "comment"]`

### 类 e8
- **实体ID**: `e8`
- **实体类型名称**: `存款合同`
- **类别**: `entity`
- **来源类型**: `structured`
- **来源表**: `deposit_contract`
- **属性列表**: `["contract_id", "contract_no", "acct_id", "prod_id", "start_date", "maturity_date", "principal", "agreed_rate", "auto_renew", "renew_times", "status", "channel", "created_by_rm_id", "created_at", "constraints"]`

### 类 e9
- **实体ID**: `e9`
- **实体类型名称**: `存款交易`
- **类别**: `entity`
- **来源类型**: `structured`
- **来源表**: `deposit_txn`
- **属性列表**: `["txn_id", "acct_id", "contract_id", "txn_time", "txn_type", "amount", "balance_after", "counterparty", "channel", "remark"]`

### 类 e10
- **实体ID**: `e10`
- **实体类型名称**: `营销活动`
- **类别**: `entity`
- **来源类型**: `structured`
- **来源表**: `campaign`
- **属性列表**: `["camp_id", "camp_code", "camp_name", "start_date", "end_date", "target_industry", "offer_desc", "owner_branch_id", "status"]`

### 类 e11
- **实体ID**: `e11`
- **实体类型名称**: `销售线索`
- **类别**: `entity`
- **来源类型**: `structured`
- **来源表**: `lead`
- **属性列表**: `["lead_id", "camp_id", "lead_name", "industry", "city", "est_deposit_amount", "stage", "rm_id", "created_date", "converted_cust_id", "note"]`

### 类 e12
- **实体ID**: `e12`
- **实体类型名称**: `利息计提`
- **类别**: `entity`
- **来源类型**: `structured`
- **来源表**: `interest_accrual`
- **属性列表**: `["accrual_id", "contract_id", "accrual_date", "accrual_amount", "accrual_rate", "day_count", "posted", "post_txn_id"]`

### 类 e13
- **实体ID**: `e13`
- **实体类型名称**: `稽核动作Action`
- **类别**: `action`
- **来源类型**: `unstructured`
- **属性字典**: `{
    "has_agent": "客户经理",
    "has_target": "存款合同",
    "instance": "[{\"agent_entity_type\": \"relationship_manager\", \"target_entity_type\": \"deposit_contract\", \"agent\": \"赵飞\", \"target\": \"DCT202500006\"}, {\"agent_entity_type\": \"relationship_manager\", \"target_entity_type\": \"deposit_contract\", \"agent\": \"王涛\", \"target\": \"DCT202500007\"}, {\"agent_entity_type\": \"relationship_manager\", \"target_entity_type\": \"deposit_contract\", \"agent\": \"林丹\", \"target\": \"DCT202500008\"}]",
    "has_purpose": "确保合同信息的合规性与准确性",
    "has_manner": "系统审核方式",
    "implementation_code": "ACT_0C31F6F12848；ACT_39CA159554C2；ACT_BF3748C951DF"
}`

### 类 e14
- **实体ID**: `e14`
- **实体类型名称**: `资金回流事件Event`
- **类别**: `event`
- **来源类型**: `unstructured`
- **属性字典**: `{
    "at_time": "2026年2月15日09:30；2026年2月18日14:10；2026年2月20日11:05；短时间内",
    "at_place": "",
    "instance": "[{\"corp_customer\": \"宏达教育股份有限公司\", \"deposit_contract\": \"DCT202500001\"}, {\"corp_customer\": \"宏达化工股份有限公司\", \"deposit_contract\": \"DCT202500002\"}, {\"corp_customer\": \"新源通信集团有限公司\", \"deposit_contract\": \"DCT202500003\"}]",
    "has_participant": "[\"corp_customer\", \"deposit_contract\"]",
    "has_result": "资金已完成入账；需要结合客户经营情况判断",
    "has_precondition": "该合同当前状态满足资金回流入账条件；到期CLOSE后短时间内再次OPEN"
}`

### 类 e15
- **实体ID**: `e15`
- **实体类型名称**: `咨询Event`
- **类别**: `event`
- **来源类型**: `unstructured`
- **属性字典**: `{
    "at_time": "2025-11-28 15:00",
    "at_place": "华东分行-杭州营业部",
    "instance": "[{\"relationship_manager\": \"赵飞\", \"corp_customer\": \"客户\", \"branch\": \"华东分行-杭州营业部\"}]",
    "has_participant": "[\"relationship_manager\", \"corp_customer\", \"branch\"]",
    "has_result": "客户表达了资金需求和产品偏好",
    "has_precondition": "客户有闲置资金和业务需求"
}`

### 类 e16
- **实体ID**: `e16`
- **实体类型名称**: `申请Action`
- **类别**: `action`
- **来源类型**: `unstructured`
- **属性字典**: `{
    "has_agent": "客户经理",
    "has_target": "审批申请",
    "instance": "[{\"agent_entity_type\": \"relationship_manager\", \"target_entity_type\": \"approval_request\", \"agent\": \"赵飞\", \"target\": \"RATE_OVERRIDE\"}]",
    "has_purpose": "业务处理",
    "has_manner": "常规流程",
    "implementation_code": "ACT_5432A2CE5292"
}`

### 类 e17
- **实体ID**: `e17`
- **实体类型名称**: `频繁支取事件Event`
- **类别**: `event`
- **来源类型**: `unstructured`
- **属性字典**: `{
    "at_time": "30天内",
    "at_place": "",
    "instance": "[{\"deposit_contract\": \"同一合同\", \"corp_account\": \"同一账户\"}]",
    "has_participant": "[\"deposit_contract\", \"corp_account\"]",
    "has_result": "触发核验",
    "has_precondition": "同一合同/账户出现多次WITHDRAW"
}`

### 类 e18
- **实体ID**: `e18`
- **实体类型名称**: `客户经理稽核职责Logic`
- **类别**: `logic`
- **来源类型**: `unstructured`
- **属性字典**: `{
    "logic_title": "客户经理稽核职责Logic",
    "logic_content": "客户经理负责对其管理的存款合同执行稽核。；触发条件: 存款合同需要稽核时；规则动作: 客户经理执行稽核",
    "involved_entities": "[\"relationship_manager\"]"
}`

### 类 e19
- **实体ID**: `e19`
- **实体类型名称**: `资金回流入账状态约束Logic`
- **类别**: `logic`
- **来源类型**: `unstructured`
- **属性字典**: `{
    "logic_title": "资金回流入账状态约束Logic",
    "logic_content": "存款合同发生资金回流事件时，资金入账操作需要满足合同当前状态符合资金回流入账条件；触发条件: 存款合同发生资金回流事件时；规则动作: 检查合同状态，满足条件则允许入账",
    "involved_entities": "[\"deposit_contract\"]"
}`

### 类 e20
- **实体ID**: `e20`
- **实体类型名称**: `KYC到期前需更新材料Logic`
- **类别**: `logic`
- **来源类型**: `unstructured`
- **属性字典**: `{
    "logic_title": "KYC到期前需更新材料Logic",
    "logic_content": "客户KYC状态即将到期时，需要提前更新受益所有人材料，否则会影响后续业务续作。；触发条件: 客户KYC状态即将到期，且计划进行存款续作等业务时；规则动作: 阻止后续业务办理，直至材料更新完成",
    "involved_entities": "[\"corp_customer\"]"
}`

### 类 e21
- **实体ID**: `e21`
- **实体类型名称**: `存款合同稽核流程Logic`
- **类别**: `logic`
- **来源类型**: `unstructured`
- **属性字典**: `{
    "logic_title": "存款合同稽核流程Logic",
    "logic_content": "客户经理依据《存款业务稽核规范》，通过系统审核方式，对指定的存款合同执行稽核，以确保合同信息的合规性与准确性。",
    "involved_entities": "[\"relationship_manager\", \"deposit_contract\", \"audit_action\"]"
}`

### 类 e22
- **实体ID**: `e22`
- **实体类型名称**: `存款合同资金回流入账流程Logic`
- **类别**: `logic`
- **来源类型**: `unstructured`
- **属性字典**: `{
    "logic_title": "存款合同资金回流入账流程Logic",
    "logic_content": "当对公客户名下的存款合同发生资金回流时，系统会检查该合同的当前状态是否满足资金回流入账条件；若满足条件，则资金完成入账。",
    "involved_entities": "[\"corp_customer\", \"deposit_contract\"]"
}`

## 3. 关系定义

说明：每个关系使用一个小节，标题固定为 `### 关系 r数字`

### 关系 r1
- **关系ID**: `r1`
- **中文关系名**: `隶属`
- **起点实体ID**: `e2`
- **终点实体ID**: `e1`
- **关系类型**: `belongs_to`

### 关系 r2
- **关系ID**: `r2`
- **中文关系名**: `负责`
- **起点实体ID**: `e2`
- **终点实体ID**: `e4`
- **关系类型**: `manages`

### 关系 r3
- **关系ID**: `r3`
- **中文关系名**: `负责`
- **起点实体ID**: `e2`
- **终点实体ID**: `e11`
- **关系类型**: `manages`

### 关系 r4
- **关系ID**: `r4`
- **中文关系名**: `创建`
- **起点实体ID**: `e2`
- **终点实体ID**: `e8`
- **关系类型**: `creates`

### 关系 r5
- **关系ID**: `r5`
- **中文关系名**: `发起`
- **起点实体ID**: `e2`
- **终点实体ID**: `e7`
- **关系类型**: `initiates`

### 关系 r6
- **关系ID**: `r6`
- **中文关系名**: `归属`
- **起点实体ID**: `e4`
- **终点实体ID**: `e1`
- **关系类型**: `belongs_to`

### 关系 r7
- **关系ID**: `r7`
- **中文关系名**: `拥有`
- **起点实体ID**: `e4`
- **终点实体ID**: `e5`
- **关系类型**: `has`

### 关系 r8
- **关系ID**: `r8`
- **中文关系名**: `拥有`
- **起点实体ID**: `e4`
- **终点实体ID**: `e6`
- **关系类型**: `has`

### 关系 r9
- **关系ID**: `r9`
- **中文关系名**: `转化自`
- **起点实体ID**: `e4`
- **终点实体ID**: `e11`
- **关系类型**: `converted_from`

### 关系 r10
- **关系ID**: `r10`
- **中文关系名**: `归属`
- **起点实体ID**: `e6`
- **终点实体ID**: `e1`
- **关系类型**: `belongs_to`

### 关系 r11
- **关系ID**: `r11`
- **中文关系名**: `使用`
- **起点实体ID**: `e8`
- **终点实体ID**: `e3`
- **关系类型**: `uses`

### 关系 r12
- **关系ID**: `r12`
- **中文关系名**: `产生`
- **起点实体ID**: `e8`
- **终点实体ID**: `e9`
- **关系类型**: `generates`

### 关系 r13
- **关系ID**: `r13`
- **中文关系名**: `产生`
- **起点实体ID**: `e8`
- **终点实体ID**: `e12`
- **关系类型**: `generates`

### 关系 r14
- **关系ID**: `r14`
- **中文关系名**: `归属`
- **起点实体ID**: `e10`
- **终点实体ID**: `e1`
- **关系类型**: `belongs_to`

### 关系 r15
- **关系ID**: `r15`
- **中文关系名**: `产生`
- **起点实体ID**: `e10`
- **终点实体ID**: `e11`
- **关系类型**: `generates`

### 关系 r16
- **关系ID**: `r16`
- **中文关系名**: `执行主体`
- **起点实体ID**: `e13`
- **终点实体ID**: `e2`
- **关系类型**: `has_agent`

### 关系 r17
- **关系ID**: `r17`
- **中文关系名**: `稽核目标`
- **起点实体ID**: `e13`
- **终点实体ID**: `e8`
- **关系类型**: `has_target`

### 关系 r18
- **关系ID**: `r18`
- **中文关系名**: `参与主体`
- **起点实体ID**: `e14`
- **终点实体ID**: `e4`
- **关系类型**: `has_participant`

### 关系 r19
- **关系ID**: `r19`
- **中文关系名**: `参与主体`
- **起点实体ID**: `e14`
- **终点实体ID**: `e8`
- **关系类型**: `has_participant`

### 关系 r20
- **关系ID**: `r20`
- **中文关系名**: `参与者`
- **起点实体ID**: `e15`
- **终点实体ID**: `e2`
- **关系类型**: `has_participant`

### 关系 r21
- **关系ID**: `r21`
- **中文关系名**: `参与者`
- **起点实体ID**: `e15`
- **终点实体ID**: `e4`
- **关系类型**: `has_participant`

### 关系 r22
- **关系ID**: `r22`
- **中文关系名**: `发生地点`
- **起点实体ID**: `e15`
- **终点实体ID**: `e1`
- **关系类型**: `at_place`

### 关系 r23
- **关系ID**: `r23`
- **中文关系名**: `执行主体`
- **起点实体ID**: `e16`
- **终点实体ID**: `e2`
- **关系类型**: `has_agent`

### 关系 r24
- **关系ID**: `r24`
- **中文关系名**: `目标对象`
- **起点实体ID**: `e16`
- **终点实体ID**: `e7`
- **关系类型**: `has_target`

### 关系 r25
- **关系ID**: `r25`
- **中文关系名**: `涉及合同`
- **起点实体ID**: `e17`
- **终点实体ID**: `e8`
- **关系类型**: `has_participant`

### 关系 r26
- **关系ID**: `r26`
- **中文关系名**: `涉及账户`
- **起点实体ID**: `e17`
- **终点实体ID**: `e6`
- **关系类型**: `has_participant`

### 关系 r27
- **关系ID**: `r27`
- **中文关系名**: `审批`
- **起点实体ID**: `e7`
- **终点实体ID**: `e8`
- **关系类型**: `approves`

### 关系 r28
- **关系ID**: `r28`
- **中文关系名**: `绑定`
- **起点实体ID**: `e8`
- **终点实体ID**: `e6`
- **关系类型**: `binds_to`

### 关系 r29
- **关系ID**: `r29`
- **中文关系名**: `记录`
- **起点实体ID**: `e9`
- **终点实体ID**: `e6`
- **关系类型**: `records`

### 关系 r30
- **关系ID**: `r30`
- **中文关系名**: `记录`
- **起点实体ID**: `e12`
- **终点实体ID**: `e9`
- **关系类型**: `records`

### 关系 r31
- **关系ID**: `r31`
- **中文关系名**: `管理`
- **起点实体ID**: `e2`
- **终点实体ID**: `e6`
- **关系类型**: `manages`

### 关系 r32
- **关系ID**: `r32`
- **中文关系名**: `审批`
- **起点实体ID**: `e7`
- **终点实体ID**: `e9`
- **关系类型**: `approves`

### 关系 r33
- **关系ID**: `r33`
- **中文关系名**: `审批`
- **起点实体ID**: `e7`
- **终点实体ID**: `e12`
- **关系类型**: `approves`

### 关系 r34
- **关系ID**: `r34`
- **中文关系名**: `约束`
- **起点实体ID**: `e18`
- **终点实体ID**: `e2`
- **关系类型**: `applies_to`

### 关系 r35
- **关系ID**: `r35`
- **中文关系名**: `约束`
- **起点实体ID**: `e19`
- **终点实体ID**: `e8`
- **关系类型**: `applies_to`

### 关系 r36
- **关系ID**: `r36`
- **中文关系名**: `约束`
- **起点实体ID**: `e20`
- **终点实体ID**: `e4`
- **关系类型**: `applies_to`

### 关系 r37
- **关系ID**: `r37`
- **中文关系名**: `约束`
- **起点实体ID**: `e21`
- **终点实体ID**: `e2`
- **关系类型**: `applies_to`

### 关系 r38
- **关系ID**: `r38`
- **中文关系名**: `约束`
- **起点实体ID**: `e21`
- **终点实体ID**: `e8`
- **关系类型**: `applies_to`

### 关系 r39
- **关系ID**: `r39`
- **中文关系名**: `约束`
- **起点实体ID**: `e22`
- **终点实体ID**: `e4`
- **关系类型**: `applies_to`

### 关系 r40
- **关系ID**: `r40`
- **中文关系名**: `约束`
- **起点实体ID**: `e22`
- **终点实体ID**: `e8`
- **关系类型**: `applies_to`
