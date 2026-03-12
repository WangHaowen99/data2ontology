# 本地部署文档（Neo4j + PostgreSQL + data2ontology + ontology-search）

本文档说明在单机环境下，从零部署 Neo4j、PostgreSQL、data2ontology 前后端，以及 ontology-search（Agent 服务，对应前端 `VITE_AGENT_API_URL`）所需的环境与配置修改。

**路径说明：** 下文中 `data2ontology`、`data2ontology-db`、`ontology-search` 均指与项目同级的目录；命令里的路径以「项目所在根目录」（如 `/home/wzq`）为基准，请按实际部署目录替换。

---

## 一、环境与目录约定

- **Docker**、**Docker Compose**（`docker-compose` 或 `docker compose` 任一可用）
- **Python 3.10+**（data2ontology 后端、ontology-search）
- **Node.js 18+**（data2ontology 前端）
- 数据目录约定：与 `data2ontology` 项目**平级**建目录 `data2ontology-db`，用于存放 PG/Neo4j 数据，与代码分离。

目录结构示例：

```
/home/wzq/
  data2ontology/           # 本体建模项目（前端 + 后端）
  data2ontology-db/        # 数据库数据（PG + Neo4j 持久化）
    neo4j/{logs,config,data,plugins}
    postgres-db/postgres-data
  ontology-search/         # 图谱检索 Agent 服务（前端 VITE_AGENT_API_URL 指向其 7471 端口）
```

---

## 二、Neo4j

### 2.1 需要改动的配置

**文件：** `data2ontology/db/neo4j/docker-compose.yml`

| 配置项 | 说明 | 本地示例 |
|--------|------|----------|
| volumes | 数据持久化路径 | 使用 `../../../data2ontology-db/neo4j/{logs,config,data,plugins}` |
| environment NEO4J_AUTH | 登录账号与密码 | `neo4j/zhujunjie`（格式：用户名/密码） |
| ports | 端口映射 | 7474（浏览器）、7687（Bolt） |

若数据目录不存在，需先创建：

```bash
mkdir -p data2ontology-db/neo4j/{logs,config,data,plugins}
```

### 2.2 启动方式

```bash
cd data2ontology/db/neo4j
docker-compose up -d
```

### 2.3 其他服务如何连接 Neo4j

- 本机进程（如 data2ontology 后端）：`NEO4J_URI=bolt://localhost:7687`，用户名/密码与 NEO4J_AUTH 一致。
- 其他 Docker 容器：使用宿主机在 Docker 网桥的 IP，例如 `bolt://172.17.0.1:7687`。

---

## 三、PostgreSQL

### 3.1 需要改动的配置

**文件：** `data2ontology/db/postgres-db/docker-compose.yml`

| 配置项 | 说明 | 本地示例 |
|--------|------|----------|
| container_name | 容器名 | `postgres-db` |
| environment | 初始用户与库 | POSTGRES_USER=root, POSTGRES_PASSWORD=root, POSTGRES_DB=dev |
| volumes | 数据持久化路径 | `../../../data2ontology-db/postgres-db/postgres-data` |

数据目录需存在：

```bash
mkdir -p data2ontology-db/postgres-db/postgres-data
```

### 3.2 启动方式

```bash
cd data2ontology/db/postgres-db
docker-compose up -d
```

### 3.3 首次导入 data2ontology 所需库与数据

容器启动后，从项目 dump 导入（在项目根目录执行）：

```bash
docker cp db/dump-dev-202602122015.sql postgres-db:/tmp/dump-dev.sql
docker cp db/dump-ontology-202602122015.sql postgres-db:/tmp/dump-ontology.sql
docker cp db/dump-unstructured_data-202602122015.sql postgres-db:/tmp/dump-unstructured_data.sql

docker exec -i postgres-db psql -U root -d postgres -f /tmp/dump-dev.sql
docker exec -i postgres-db psql -U root -d postgres -f /tmp/dump-ontology.sql
docker exec -i postgres-db psql -U root -d postgres -f /tmp/dump-unstructured_data.sql

docker exec postgres-db psql -U root -d postgres -c "CREATE DATABASE mydb;"
```

### 3.4 其他服务如何连接 PostgreSQL

- 本机进程：ONTOLOGY_DB_HOST=localhost, ONTOLOGY_DB_PORT=5432。
- 其他 Docker 容器：ONTOLOGY_DB_HOST=172.17.0.1。

---

## 四、data2ontology 后端

### 4.1 需要改动的配置

**文件：** `data2ontology/backend/.env`

| 配置项 | 说明 | 本地示例 |
|--------|------|----------|
| OPENAI_API_KEY | LLM 接口密钥 | 按实际填写 |
| OPENAI_BASE_URL | LLM 接口地址 | 如 https://api.modelarts-maas.com/v2 |
| OPENAI_MODEL | 模型名 | 如 DeepSeek-V3.2 |
| CORS_ORIGINS | 允许的前端来源 | http://localhost:5173,http://127.0.0.1:5173 |
| ONTOLOGY_DB_HOST | 本体库 PG 地址 | localhost |
| ONTOLOGY_DB_PORT | 本体库端口 | 5432 |
| ONTOLOGY_DB_NAME | 本体库名 | ontology |
| ONTOLOGY_DB_USER / ONTOLOGY_DB_PASSWORD | PG 用户与密码 | 与 postgres-db 一致（如 root/root） |
| UNSTRUCTURED_DATA_TARGET_DB_NAME | 非结构化数据库名 | unstructured_data |
| DEFAULT_DB_* | 新用户默认工作空间 PG | 本地可设为 localhost、root、mydb 等 |
| NEO4J_URI | Neo4j Bolt 地址 | bolt://localhost:7687 |
| NEO4J_USER / NEO4J_PASSWORD | Neo4j 用户与密码 | 与 db/neo4j 的 NEO4J_AUTH 一致 |
| JWT_SECRET | 登录令牌密钥 | 生产环境务必改为随机长字符串 |

依赖：requirements.txt 中建议 bcrypt>=4.0,<5，避免与 passlib 不兼容导致注册 500。

### 4.2 启动方式

```bash
cd data2ontology/backend
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
python3 -m uvicorn app.main:app --host 0.0.0.0 --port 8001
```

---

## 五、data2ontology 前端

### 5.1 需要改动的配置

**文件：** `data2ontology/front/.env`

| 配置项 | 说明 | 本地示例 |
|--------|------|----------|
| VITE_API_BASE_URL | data2ontology 后端地址 | http://127.0.0.1:8001 |
| VITE_AGENT_API_URL | ontology-search Agent 服务地址 | http://127.0.0.1:7471（与六、ontology-search 的 agent_app 端口一致） |

修改后需重新执行 npm run dev。

### 5.2 启动方式

```bash
cd data2ontology/front
npm install
npm run dev
```

默认访问：http://localhost:5173

---

## 六、ontology-search（Agent 服务）

ontology-search 提供图谱检索与对话 Agent，前端通过 `VITE_AGENT_API_URL` 调用其 `agent_app`（7471）。需先启动内部检索服务 `search_server`（8000），再启动 `agent_app`。

### 6.1 需要改动的配置

**文件：** `ontology-search/.env`（由 `.env.example` 复制后修改）

| 配置项 | 说明 | 本地示例（与 data2ontology 共用 PG/Neo4j） |
|--------|------|---------------------------------------------|
| NEO4J_URI | Neo4j Bolt 地址 | bolt://localhost:7687 |
| NEO4J_USER / NEO4J_PASSWORD | Neo4j 用户与密码 | 与 db/neo4j 的 NEO4J_AUTH 一致（如 neo4j/zhujunjie） |
| NEO4J_DATABASE | Neo4j 库名 | neo4j |
| OPENAI_API_BASE | LLM 接口基础 URL | 如 https://api.modelarts-maas.com/v2 |
| OPENAI_API_KEY | LLM 接口密钥 | 必填，否则对话报 401/授权错误 |
| LANGCHAIN_MODEL | 模型名 | 如 openai:DeepSeek-V3.2 |
| JWT_SECRET / JWT_ALGORITHM | JWT 密钥与算法 | 与 data2ontology 后端**完全一致**，否则前端携带的 token 无法通过鉴权 |
| ONTOLOGY_DB_URL 或 ONTOLOGY_DB_* | 主后端 PostgreSQL（鉴权解析 workspace） | 与 data2ontology 共用：host=localhost, port=5432, dbname=ontology, user=root, password=root。可用 `ONTOLOGY_DB_HOST`/`PORT`/`NAME`/`USER`/`PASSWORD` 或单条 `ONTOLOGY_DB_URL` |
| AGENT_SESSION_DB_*（可选） | Agent 会话持久化 PG | 不配则默认使用 ONTOLOGY_DB_* 同一库 |

说明：JWT_SECRET 必须与 data2ontology 后端一致，前端登录后携带的 Bearer token 才能被 ontology-search 鉴权通过。

### 6.2 启动方式

先启动检索服务（仅本机或容器内访问），再启动 Agent 服务（对外 7471）：

```bash
# 终端一：检索服务（端口 8000）
cd ontology-search
cp .env.example .env
# 编辑 .env 后执行
pip install -r requirements.txt
python search_server_app.py --host 0.0.0.0 --port 8000 --log-level INFO

# 终端二：Agent 服务（端口 7471，前端 VITE_AGENT_API_URL 指向此端口）
cd ontology-search
python agent_app.py --host 0.0.0.0 --port 7471 --log-level INFO
```

开发时可使用 `--log-level DEBUG`。生产建议 `--log-level INFO` 且使用进程守护（systemd/supervisor 等）管理两个进程。

### 6.3 校验

- search_server：http://127.0.0.1:8000/health、http://127.0.0.1:8000/docs
- agent_app：http://127.0.0.1:7471/health
- 会话流式接口（需先登录 data2ontology 获取 JWT）：`POST http://127.0.0.1:7471/api/v1/chat/stream_events`，Header `Authorization: Bearer <token>`

---

## 七、启动顺序与校验

建议顺序：Neo4j、PostgreSQL（并完成 PG 首次导入）-> data2ontology 后端（8001）-> ontology-search（search_server 8000 -> agent_app 7471）-> data2ontology 前端（5173）。

校验：

- Neo4j 浏览器：http://127.0.0.1:7474
- PostgreSQL：docker exec postgres-db psql -U root -d ontology -c "\dt"
- data2ontology 后端：http://127.0.0.1:8001/docs
- ontology-search agent_app：http://127.0.0.1:7471/health
- 前端：http://127.0.0.1:5173

---

## 八、配置对照速查

| 组件 | 配置文件 | 关键修改点 |
|------|----------|------------|
| Neo4j | db/neo4j/docker-compose.yml | volumes 指向 data2ontology-db/neo4j，NEO4J_AUTH |
| PostgreSQL | db/postgres-db/docker-compose.yml | volumes 指向 data2ontology-db/postgres-db，用户/密码/初始库 |
| data2ontology 后端 | backend/.env | PG/Neo4j/LLM/CORS/JWT/默认工作空间库 |
| data2ontology 前端 | front/.env | VITE_API_BASE_URL、VITE_AGENT_API_URL（指向 7471） |
| ontology-search | ontology-search/.env | Neo4j/PG/LLM/JWT（JWT 与 data2ontology 一致）、OPENAI_API_KEY 必填 |
