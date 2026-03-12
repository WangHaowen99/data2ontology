# Backend API 测试用例清单（全接口覆盖）

## 1. 测试目标与范围
- 覆盖 `backend/app/main.py` 中已注册的全部路由。
- 覆盖正常流程、参数校验、鉴权、跨工作空间隔离、外部依赖异常分支。
- 覆盖同步接口与流式接口（NDJSON）。

## 2. 通用测试前置
- 准备用户：`userA`、`userB`（各 2 个 workspace）。
- 准备 token：有效 token、无效 token、过期 token。
- 准备基础数据：文件、DB 连接、competency question、planning state。
- 对外部依赖统一 mock：LLM（OpenAI）、外部数据库连接、Neo4j。

## 3. 鉴权与隔离基线（适用于全部受保护接口）
- 无 `Authorization`：返回 `401`。
- 伪造/过期 token：返回 `401`。
- 使用 `userA` 访问 `userB` workspace 资源：返回 `403` 或 `404`（按接口实现）。

## 4. 分模块用例

### 4.1 Auth `/api/auth`
- `POST /register`：成功；用户名长度不足；密码长度不足；用户名重复。
- `POST /login`：成功；用户名不存在；密码错误；空用户名/空密码。
- `GET /me`：成功；未登录；无效 token。

### 4.2 AI `/api/ai`
- `POST /optimize`：成功转发；缺少 API Key（500）；上游 4xx/5xx 透传；网络异常（502）。

### 4.3 Data `/api`
- `GET /tables`：有表；无表；跨 workspace 隔离。
- `GET /tables/{table_name}/preview`：成功；表不存在；无权限 workspace。

### 4.4 Files `/api/files`
- `POST /upload`：上传成功；缺 filename（400）；未登录（401）。
- `GET /api/files`：列表成功；空列表。
- `GET /api/files/{file_id}`：成功；文件不存在（404）；跨 workspace 不可见。
- `PUT /api/files/{file_id}`：成功；文件不存在（404）；路径缺失（500）。
- `DELETE /api/files/{file_id}`：成功；重复删除（404）。

### 4.5 DB `/api/db`
- `POST /ping`：连接成功；连接失败；不支持 db_type。
- `POST /tables`：成功；连接失败；不支持 db_type。
- `POST /preview`：成功；非法表名（400）；`limit` 边界（<1, >200）校验。
- `GET /connections`：成功；去重逻辑生效。
- `POST /connections`：新增成功；同连接更新不重复；越权 workspace（403）。
- `DELETE /connections/{connection_id}`：成功；不存在（404）；越权（403）。

### 4.6 Workspaces `/api/workspaces`
- `GET /api/workspaces`：登录用户仅看自己；未登录仅看公共用户工作区。
- `POST /api/workspaces`：成功；空名（400）；重名（400）。
- `PUT /api/workspaces/{id}/activate`：成功；不存在（404）；越权（403）；唯一激活校验。
- `DELETE /api/workspaces/{id}`：成功；最后一个 workspace 禁删（400）；删除激活 workspace 自动切换。

### 4.7 Fusion `/api/fusion`
- `POST/GET /api/fusion`：创建与列表成功。
- `GET/PUT /api/fusion/state`：默认空状态；更新后读取一致。
- `GET/POST/DELETE /api/fusion/folders`：成功；重名（400）；不存在（404）。
- `GET/POST/GET/PUT/DELETE /api/fusion/docs`：全链路 CRUD；重名（400）；不存在（404）。
- `userA/userB` 数据严格隔离。

### 4.8 Model API Config `/api/model-api-config`
- `GET`：未配置 `configured=false`；已配置返回脱敏 `api_key_masked`。
- `PUT`：成功；`base_url` 非 http(s)（400）；空 `api_key`（400）；空 `model_name`（400）。

### 4.9 Ontology `/api/ontology`
- `GET/PUT /doc`：读写成功；首次自动建空文档。
- `GET /config`：返回配置结构与版本名规则。
- `GET /graph`：无模型空图；有模型返回实体关系。
- `POST /model`、`GET /model`、`GET /model/{id}`、`GET /models`：保存/查询/列表成功；无数据 404 分支。
- `GET /versions`、`GET /versions/{id}`：成功；不存在（404）。
- `POST /versions/publish`：成功；版本名非法（400）；新发布后旧版本 `is_published=false`。
- `DELETE /versions/{id}`：成功；不存在（404）。
- `POST /versions/{id}/rollback`：成功生成新 model；不存在（404）。
- `POST /export-ttl`：按 `data` 导出；按 `model_id` 导出；无模型（404）；无实体（400）。
- `POST /deploy`：成功；版本不存在（404）；Neo4j 异常分支。
- `GET /instantiation/graph`：成功；`question_id` 不存在（404）；`k_hop` 越界（422）。
- `GET /instantiation/instances`：成功；空列表分支。

### 4.10 Competency & Planning `/api`
- `GET/POST/PUT/DELETE /competency/questions`：增删改查全覆盖；空问题（400）；重复问题（400）；不存在（404）。
- `GET/DELETE /competency/chat/messages`：列表与清空。
- `POST /competency/chat`：成功；空消息（400）；引用问题数不为 1（400）；引用不存在（404）；LLM 失败（502）；确认分支。
- `POST /competency/chat/stream`：`assistant_delta` + `final/error` 事件；参数异常分支。
- `GET/PUT /planning/state`：默认空；更新成功。
- `GET/DELETE /planning/chat/messages`：列表与清空。
- `GET /planning/history-sql/config`：未配置/已配置两分支；表列存在性标志验证。
- `GET /planning/history-sql/tables`：成功；`connection_id` 非法（422）；越权连接。
- `PUT /planning/history-sql/config`：成功；缺参数（400）；表不存在（400）；列不存在（400）。
- `POST /planning/history-sql/stats`：成功；未配置场景。
- `POST /planning/chat`：成功；空消息（400）；LLM 失败（502）。
- `POST /planning/chat/stream`：流式成功；异常返回 `error` 事件。
- `POST /planning/concept-nodes`：自动推导与手动节点分支。
- `POST /planning/build-ontology`：成功；未选数据源（400）；无实体可建模（400）。
- `POST /planning/modeling/draft`：成功；未选数据源（400）。
- `POST /planning/modeling/table-existence`：成功；缺连接（400）；空表列表返回空映射。
- `POST /planning/modeling/execute`：成功；无实体（400）；连接回退分支；非结构化入库启用/跳过分支。

## 5. 建议测试组织（pytest）
- `backend/tests/test_api_auth.py`
- `backend/tests/test_api_ai.py`
- `backend/tests/test_api_data_files.py`
- `backend/tests/test_api_db_workspaces.py`
- `backend/tests/test_api_fusion.py`
- `backend/tests/test_api_model_api_config.py`
- `backend/tests/test_api_ontology.py`
- `backend/tests/test_api_competency.py`
- `backend/tests/test_api_planning.py`

## 6. 覆盖率建议
- 路由分支覆盖率目标：`>= 90%`。
- 关键失败路径覆盖：鉴权失败、参数失败、外部依赖失败、跨 workspace 越权。
