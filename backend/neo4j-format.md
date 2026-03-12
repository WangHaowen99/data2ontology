# 格式实例：

## 普通实体
```json
{
    "identity": 1358,
    "labels": [
    "存款交易"
    ],
    "properties": {
        "record_key": "deposit_txn:89",
        "class_kind": "entity",
        "user_id": 20,
        "source_table": "deposit_txn",
        "workspace_name": "默认工作空间"
        // 余下为该source_table数据库表中所有字段的数据列举。
    },
    "elementId": "4:574134d4-a5e2-4ca9-9130-9e72348e8fb8:1358"
}
```

## Action
```json
{
    "identity": 1853,
    "labels": [
    "稽核动作Action"
    ],
    "properties": {
        "record_key": "稽核动作Action::action_97433b1c16b5::1",
        "instance": "[{\"relationship_manager\": \"赵飞\", \"deposit_contract\": \"DCT202500006\"}]",
        "user_id": 20,
        "class_kind": "action",
        "source_table": "unstructured_data_action_core",
        "workspace_name": "默认工作空间",
        "implementation_code": "ACT_97433B1C16B5；ACT_E4AA45FE7CBD；ACT_A84220F355D9"
    },
    "elementId": "4:574134d4-a5e2-4ca9-9130-9e72348e8fb8:1853"
}
```

## Event
```json
{
    "identity": 1851,
    "labels": [
    "资金回流事件Event"
    ],
    "properties": {
        "record_key": "资金回流事件Event::event_4de475827a39::1",
        "instance": "[{\"corp_customer\": \"宏达教育股份有限公司\", \"deposit_contract\": \"DCT202500001\"}]",
        "has_precondition": "该合同当前状态满足资金回流入账条件",
        "class_kind": "event",
        "user_id": 20,
        "has_result": "资金已完成入账",
        "has_participant": "[\"corp_customer\", \"deposit_contract\"]",
        "source_table": "unstructured_data_event_core",
        "workspace_name": "默认工作空间"
    },
    "elementId": "4:574134d4-a5e2-4ca9-9130-9e72348e8fb8:1851"
}
```

## Logic
```json
{
    "identity": 1860,
    "labels": [
    "客户经理对存款合同的稽核流程Logic"
    ],
    "properties": {
        "record_key": "logic::08bd75c1ff8e",
        "class_kind": "logic",
        "user_id": 20,
        "involved_entitiyes": "[\"relationship_manager\", \"deposit_contract\"]",
        "title": "客户经理对存款合同的稽核流程Logic",
        "source_table": "unstructured_data_logic_core",
        "workspace_name": "默认工作空间",
        "content": "客户经理对其负责的存款合同执行稽核动作，这是存款合同管理流程中的一个环节。"
    },
    "elementId": "4:574134d4-a5e2-4ca9-9130-9e72348e8fb8:1860"
}
```

## 关系边
```json
{
  "identity": 11024,
  "start": 1842,
  "end": 1635,
  "type": "D2O_RELATION",
  "properties": {
        "join_column": "prod_id",
        "join_mode": "foreign_key",
        "user_id": 20,
        "target_key": "deposit_product:11",
        "relation_key": "r1:deposit_contract:1->deposit_product:11:prod_id->prod_id",
        "relation_type": "based_on",
        "relation_name": "基于",
        "workspace_name": "默认工作空间",
        "source_key": "deposit_contract:1"
  },
  "elementId": "5:574134d4-a5e2-4ca9-9130-9e72348e8fb8:11024",
  "startNodeElementId": "4:574134d4-a5e2-4ca9-9130-9e72348e8fb8:1842",
  "endNodeElementId": "4:574134d4-a5e2-4ca9-9130-9e72348e8fb8:1635"
}
```

## 新增实体类型-.md文档来源
```json
{
    "identity": 1941,
    "labels": [
    "客户经理-test"
    ],
    "properties": {
        "instance_name": "赵飞",
        "record_key": "客户经理-test::unstructured_e1772595043986_1::1",
        "class_kind": "entity_from_md",
        "user_id": 20,
        "sex": "",
        "name": "赵飞",
        "source_table": "unstructured_data_entity_core",
        "age": "",
        "workspace_name": "默认工作空间",
        "info": "客户经理，维护企业客户、进行资金归集与存款产品推荐、报价谈判、发起审批、跟进到期续作；参与电话会议，与客户资金经理讨论存款方案；稽核存款合同DCT202500006"
    },
    "elementId": "4:574134d4-a5e2-4ca9-9130-9e72348e8fb8:1941"
}

```