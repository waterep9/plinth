# Plinth — 数据库 Schema 变更编排平台

> **Plinth（基座）**：把一次数据库 Schema 变更变成可规划、可审批、可恢复、可回滚的发布流水线。
>
> 不是「执行 SQL 的脚本」：变更计划先经静态护栏在内存 Schema 上推演；变更集不可变且按目标版本递增；
> 发布单两阶段审批且提交人与审批人职责分离；执行器基于租约 + 围栏令牌推进 DDL / 在线分批回填 / 契约校验；
> 目标库漂移会触发 fail-closed 门禁；失败或发布后可验证回滚，支持索引反演重建；
> 全程哈希链审计、幂等键与 Prometheus 指标，并自带单页中文控制台。

**业务域**：数据库变更管理 / Schema 演进编排（expand-contract、在线回填、漂移治理、可验证回滚）。

---

## 解决的问题

生产环境改表最危险的从来不是 `ALTER TABLE` 本身，而是：

1. **计划不可预演**：多步变更（先建表、再加列、再回填、再建索引、再收缩）之间的依赖和破坏性风险靠人脑判断；
2. **执行不可恢复**：回填跑到一半进程挂了 / 被取消，下一轮要么重跑全表、要么漏数据；
3. **状态不可信任**：审批期间有人手工连库改表，发布已经把落伍的 Schema 假设执行下去；
4. **回滚不可验证**：删掉的索引怎么恢复？不可逆步骤怎么诚实记录？失败发布单怎么回到一致状态；
5. **审计不可追溯**：谁在什么时候提交/审批/取消了哪个版本，记录是否被改过。

Plinth 用「变更集（不可变）+ 发布单（状态机）+ 作业队列（租约/围栏）+ 检查点 + 目标库指纹」把这些问题收敛成一套可测试的领域模型。

## 核心能力

- **静态护栏（内存 Schema 推演）**：`create_table / add_column / create_index / drop_index / drop_column / drop_table / backfill / verify`
  8 类步骤，逐步骤在目标 Schema 副本上推演，产出 block/warn/info 发现；破坏性操作必须显式 `allow_destructive=true`，
  并给出 `E_* / W_* / I_*` 明细。发布单创建时按目标当前实时 Schema **再校验一次**。
- **不可变变更集与版本**：同目标版本从 1 递增，保存 checksum 与完整 findings；内容不可修改，只能提交新版本。
- **两阶段审批与职责分离**：提交人不能审批自己创建的发布单（即使 Key 带 `approve`）；审批 / 驳回 / 取消；每目标至多一张活跃发布单；
  驳回或取消后终态不可逆。
- **可恢复执行引擎**：SQLite 控制面作业队列，租约 `lease_owner + lease_token + lease_until`，所有步骤/检查点/发布单写回均经围栏校验；
  锁冲突或可重试异常按 `backoff_base * 2^(attempt-1)` 退避，超过 `max_attempts` 进入 `dead` 并判发布失败。
- **崩溃幂等**：DDL 步骤执行前探测“是否已生效”（`already_applied`）；回填每批提交后才保存检查点；
  `drop_index` 先落 SQLite 反演信息再删除，重放可安全重建。
- **在线分批回填**：按主键 keyset 分页（`WHERE key > ? ORDER BY key LIMIT ?`）、批内独立事务、批间限速可中断；
  检查点身份 `sha256(表, 键列, 赋值, 谓词)[:16]`，与批量/限速无关；支持 `restart`、`max_rows`、`resume`、取消后由新发布单续跑。
- **数据契约门禁（verify）**：`zero_rows`（条件命中行数必须为 0）与 `min_rows`；失败即 `verify_failed`，后续步骤不执行。
- **漂移检测与门禁**：目标现场 Schema 与期望指纹不一致即 `drift`；建单时钉住基线指纹，执行前复核，不一致直接 `drift_detected`
  且**不执行任何步骤**；支持人工 `check` 与 `adopt`（无漂移时 409）。
- **可验证回滚**：按步骤逆序撤销成功步骤；`create_table/add_column/create_index` 用 DROP 撤销且幂等探测，
  `drop_index` 按落库反演重建，`verify` 为 no-op；不可逆步骤（`backfill/drop_column/drop_table`）标记 `rollback_skipped`，
  存在时回滚请求必须 `force=true`；失败发布单也可回滚并产出 `rollback_report`。
- **安全与治理**：API Key 只存前缀与 sha256 摘要；7 种作用域；每 Key 令牌桶（429 + `Retry-After`）；
  请求体上限 1 MiB（413）；`Idempotency-Key` 同一写事务内查重/落响应，同键异体 409 并带 `Idempotent-Replay`；
  防篡改审计哈希链；Prometheus 文本指标；完整性巡检接口与 CLI。
- **中文单页控制台**：总览、目标库（Schema 指纹与漂移明细）、变更集（护栏发现/步骤）、发布单（审批/取消/回滚操作）、
  回填、作业、审计（链校验）、密钥管理；`?token=<API Key>#releases/<id>` 深链直达。

## 控制台截图

| 总览 | 目标库（漂移明细） |
| --- | --- |
| ![总览](docs/console-overview.png) | ![目标库](docs/console-targets.png) |

| 变更集（静态护栏） | 发布单（审批与回滚操作） |
| --- | --- |
| ![变更集](docs/console-changeset.png) | ![发布单](docs/console-release.png) |

| 审计日志（哈希链） | API Key |
| --- | --- |
| ![审计](docs/console-audit.png) | ![密钥](docs/console-keys.png) |

## 架构总览

```
         ┌────────────────────── 单页控制台 static/index.html ─────────────────────┐
         │  总览 · 目标库 · 变更集 · 发布单 · 回填 · 作业 · 审计 · 密钥               │
         └───────────────────────────────┬────────────────────────────────────────┘
                                         │ HTTP (X-API-Key / Bearer)
┌────────────────────────────────────────▼────────────────────────────────────────┐
│ FastAPI 接入层（api.py）：严格请求模型 · 作用域鉴权 · 令牌桶 · 413 · 幂等键解析      │
├─────────────────────────────────────────────────────────────────────────────────┤
│ Engine（engine.py）                                                              │
│  目标注册/漂移检测与采纳 · 变更集发布 & 静态护栏 · 发布单状态机 · 作业租约与围栏      │
│  DDL / 批量回填 / 契约校验 / 回滚执行 · 幂等落库 · 审计哈希链 · 指标 · 完整性巡检     │
├──────────────────────┬───────────────────────────┬──────────────────────────────┤
│ plan.py 纯函数内核    │ schema.py 目标自省与 diff   │ security / audit / metrics    │
│ 归一化 · SQL 渲染     │ 快照指纹 · 漂移门禁比较      │ Key 摘要 · 作用域 · 哈希链 · 指标 │
│ 内存 Schema 推演 lint │                           │                              │
├──────────────────────┴───────────────────────────┴──────────────────────────────┤
│ 控制面 SQLite（WAL）：targets · changesets · releases · step_runs · jobs ·       │
│   backfill_state · api_keys · idempotency · audit_log                           │
│ 目标库：每个目标一份独立 SQLite 文件（targets/t_xxxx.db），真实执行 DDL / 回填    │
└─────────────────────────────────────────────────────────────────────────────────┘
```

更详细的分层、流程、约束与设计取舍见 [`docs/architecture.md`](docs/architecture.md)。

## 快速开始

环境：Python 3.10+（本机验证用 3.12）。

```bash
cd plinth
python -m venv .venv
.venv/Scripts/python.exe -m pip install -e ".[dev]"     # Linux/macOS 用 .venv/bin/python

# 1) 生成演示数据（3 个目标库：完整扩展发布 / 契约门禁拦截 / 外部漂移）
.venv/Scripts/python.exe -m plinth.cli --db data/plinth.db seed

# 2) 启动服务与控制台（默认 127.0.0.1:8080）
.venv/Scripts/python.exe -m plinth.cli --db data/plinth.db serve

# 3) 打开控制台（管理员令牌在 data/plinth.token，全部演示令牌在 data/demo_tokens.json）
#    http://127.0.0.1:8080/?token=<管理员或任意演示 Key>
```

`seed` 会写入 5 个 Key（`admin/*`、`ops: read+write`、`release-manager: read+approve`、`auditor: read+audit`、
`viewer: read+metrics`）以及 7 张发布单（含 2 张待审批与 1 张 verify 失败），并输出各令牌明文。

常用命令：

```bash
plinth serve [--host 127.0.0.1] [--port 8080] [--no-worker]   # 控制台 + API + 可选进程内 worker
plinth seed [--tokens-file data/demo_tokens.json]              # 演示数据（仅空库）
plinth worker [--once --max-jobs 1] [--interval 0.2]           # 独立 worker 进程（可多开）
plinth verify [--json]                                         # 审计链 + 完整性问题报告（退出码 0/1）
plinth info                                                    # 总览计数 JSON
```

## API 文档

统一前缀 `/api/v1`；鉴权用 `X-API-Key: pl_<prefix>.<secret>` 或 `Authorization: Bearer <token>`。
错误统一为 `{"error": "<code>", "message": "...", ...}`。任何写请求可带 `Idempotency-Key`。

| 方法 | 路径 | 作用域 | 说明 |
| --- | --- | --- | --- |
| GET | `/healthz` | 无 | 健康检查 |
| GET | `/` | 无 | 单页控制台（`?token=` 可预填） |
| GET | `/metrics` | metrics | Prometheus 文本指标 |
| GET | `/api/v1/overview` | read | 目标/变更集/发布/回填/作业/审计/Key 总览 |
| POST | `/api/v1/targets` | write | 注册目标库（创建独立 SQLite 文件） |
| GET | `/api/v1/targets` | read | 目标列表（含 drifted 标记） |
| GET | `/api/v1/targets/{id}` | read | 目标详情：现场 Schema、指纹、漂移 diff |
| GET | `/api/v1/targets/{id}/schema` | read | 仅现场 Schema 快照 |
| GET | `/api/v1/targets/{id}/drift` | read | 实时计算漂移（不落库） |
| POST | `/api/v1/targets/{id}/drift/check` | write | 检测漂移并更新标记与观测指纹 |
| POST | `/api/v1/targets/{id}/drift/adopt` | write | 采纳现场 Schema 为新的期望（无漂移 409） |
| POST | `/api/v1/targets/{id}/changesets/lint` | read | 对步骤做静态护栏推演，不落库 |
| POST | `/api/v1/targets/{id}/changesets` | write | 发布不可变变更集（阻断级发现返回 422） |
| GET | `/api/v1/targets/{id}/changesets` | read | 该目标变更集版本列表 |
| GET | `/api/v1/changesets` / `/api/v1/changesets/{id}` | read | 全局列表 / 详情（含护栏发现） |
| POST | `/api/v1/targets/{id}/releases` | write | 基于变更集创建发布单（`pending_approval`） |
| GET | `/api/v1/releases?target_id=&state=&limit=` | read | 发布单列表 |
| GET | `/api/v1/releases/{id}` | read | 发布单详情（步骤、计划、作业、回滚报告） |
| POST | `/api/v1/releases/{id}/approve` | approve | 审批通过并入队（提交人自批 403） |
| POST | `/api/v1/releases/{id}/reject` | approve | 驳回（body `{"reason": "..."}`） |
| POST | `/api/v1/releases/{id}/cancel` | write | 取消（待审批/排队立即取消；执行中置取消请求） |
| POST | `/api/v1/releases/{id}/rollback` | write | 发起回滚（body `{"force": false}`，不可逆步骤需 force） |
| GET | `/api/v1/backfills?target_id=` | read | 回填检查点列表 |
| GET | `/api/v1/jobs?limit=` | read | 作业队列列表 |
| POST | `/api/v1/admin/tick` | admin | 手动推进一步队列（body `{"max_jobs": 1}`，0..20） |
| GET | `/api/v1/audit?limit=&offset=&after=&action=&target=` | audit | 审计日志分页/过滤 |
| GET | `/api/v1/audit/verify` | audit | 校验审计哈希链（返回 `ok/checked/total/broken_at/head`） |
| GET | `/api/v1/keys` | admin | Key 列表（只显示前缀） |
| POST | `/api/v1/keys` | admin | 创建 Key（`{"name","scopes"}`，明文只返回一次） |
| POST | `/api/v1/keys/{id}/disable` | admin | 停用 Key（不能停用当前 Key） |
| GET | `/api/v1/admin/integrity` | admin | 完整性巡检报告 |

示例（expand-contract 一轮）：

```bash
BASE=http://127.0.0.1:8080
KEY=$(cat data/plinth.token)      # 或 demo_tokens.json 里的 ops / release-manager
OPS=$(python -c "import json;print(json.load(open('data/demo_tokens.json'))['ops'])")
APPR=$(python -c "import json;print(json.load(open('data/demo_tokens.json'))['release-manager'])")

# 1) 注册目标
curl -s -X POST $BASE/api/v1/targets -H "X-API-Key: $KEY" -H 'Content-Type: application/json' \
  -d '{"name":"billing-db","note":"计费库"}'

# 2) 提交变更集（静态护栏在发布时执行）
CS=$(curl -s -X POST $BASE/api/v1/targets/<tid>/changesets -H "X-API-Key: $OPS" \
  -H 'Content-Type: application/json' -d '{
    "title":"订单渠道扩展",
    "steps":[
      {"op":"create_table","table":"orders","columns":[
        {"name":"id","type":"INTEGER","primary_key":true},
        {"name":"status","type":"TEXT","not_null":true}]},
      {"op":"add_column","table":"orders","column":{"name":"channel","type":"TEXT"}},
      {"op":"backfill","table":"orders","key_column":"id","set":{"channel":"'"'"'legacy'"'"'"},
       "where":"channel IS NULL","batch_size":500},
      {"op":"verify","table":"orders","check":"zero_rows","condition":"channel IS NULL"},
      {"op":"create_index","table":"orders","name":"idx_orders_channel","columns":["channel"]}
    ]}' | python -c "import json,sys;print(json.load(sys.stdin)['changeset']['id'])")

# 3) 建单 → 提交人审批被拒 403 → 审批人通过 → 执行
REL=$(curl -s -X POST $BASE/api/v1/targets/<tid>/releases -H "X-API-Key: $OPS" \
  -H 'Content-Type: application/json' -d "{\"changeset_id\":\"$CS\"}" \
  | python -c "import json,sys;print(json.load(sys.stdin)['release']['id'])")
curl -s -X POST $BASE/api/v1/releases/$REL/approve -H "X-API-Key: $OPS"        # 403 self_approval_forbidden
curl -s -X POST $BASE/api/v1/releases/$REL/approve -H "X-API-Key: $APPR"        # 200 queued
curl -s -X POST $BASE/api/v1/admin/tick -H "X-API-Key: $KEY" \
  -H 'Content-Type: application/json' -d '{"max_jobs":1}'
curl -s $BASE/api/v1/releases/$REL -H "X-API-Key: $OPS"                          # 查看步骤与状态

# 4) 回滚（无不可逆步骤时可直接回滚）
curl -s -X POST $BASE/api/v1/releases/$REL/rollback -H "X-API-Key: $OPS" \
  -H 'Content-Type: application/json' -d '{"force":false}'
curl -s -X POST $BASE/api/v1/admin/tick -H "X-API-Key: $KEY" \
  -H 'Content-Type: application/json' -d '{"max_jobs":1}'
```

变更集步骤字段速查：

| op | 必填字段 | 说明 |
| --- | --- | --- |
| `create_table` | `table`, `columns[]`（`name,type,not_null,primary_key,default`） | 单列整型主键走 inline；复合/非整型主键走表级 PRIMARY KEY |
| `add_column` | `table`, `column` | `not_null=true` 时已有表必须给 default |
| `create_index` | `table`, `name`, `columns[]`, `unique?` | 索引名全局唯一（SQLite 语义） |
| `drop_index` | `table`, `name` | 执行前记录原定义反演信息，回滚时重建 |
| `drop_column` | `table`, `column` | 破坏性；列被索引引用会被护栏阻断 |
| `drop_table` | `table` | 破坏性 |
| `backfill` | `table`, `key_column`, `set{col: SQL 字面量}`, `where?`, `batch_size?`, `rate_per_sec?`, `max_rows?`, `restart?` | keyset 分页；`batch_size` 1..2000；`max_rows` 防失控 |
| `verify` | `table`, `check: zero_rows\|min_rows`，`condition?` / `min_rows?` | 契约门禁；`condition` 拒绝 `; -- /* */ ?` 等注入片段 |

## 配置（环境变量）

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `PLINTH_DB` | `data/plinth.db` | 控制面 SQLite 路径（也可 `--db`） |
| `PLINTH_TARGETS_DIR` | `<db 目录>/targets` | 目标库文件目录 |
| `PLINTH_TOKEN_FILE` | `<db 路径>.token` | 引导管理员令牌输出文件 |
| `PLINTH_WORKERS` | `1` | 是否启动进程内 worker 线程（`0` 关闭，测试/场景用 `admin/tick` 驱动） |
| `PLINTH_WORKER_INTERVAL` | `0.1` | worker 空闲轮询间隔（秒） |
| `PLINTH_LEASE_TTL` | `30` | 作业租约时长（秒） |
| `PLINTH_MAX_ATTEMPTS` | `4` | 作业最大尝试次数 |
| `PLINTH_BACKOFF_BASE` | `0.5` | 重试退避基数（秒） |
| `PLINTH_TARGET_TIMEOUT` | `5.0` | 打开/读取目标 SQLite 的超时（秒） |
| `PLINTH_MAX_BODY_BYTES` | `1048576` | 请求体上限（超出 413） |
| `PLINTH_RATE_CAPACITY` / `PLINTH_RATE_REFILL` | `1200` / `600` | 每 Key 令牌桶容量 / 每秒补充 |
| `PLINTH_ADMIN_TOKEN` | 空 | 指定引导管理员令牌（`pl_<8hex>.<secret>` 格式） |
| `PLINTH_STATIC_DIR` | 包内 `static/` | 控制台静态目录 |

## 验证结果

在 Windows + Python 3.12 单进程环境实测：

- **单元/集成测试**：`pytest tests` → **108 passed**；`pyflakes src tests scripts` 无输出。
- **端到端场景演练** `scripts/scenarios.py`：**90/90** 断言通过，覆盖：
  - s01 请求校验与静态护栏 12 项；s02 变更集版本与幂等 6 项；s03 审批流与职责分离 13 项；
  - s04 expand-contract 全流程 12 项（120 行分 5 批回填、破坏性收缩 opt-in）；
  - s05 契约校验失败与恢复计划 7 项；s06 漂移检测与漂移门禁 7 项（建单后外部改表 → `drift_detected`）；
  - s07 可验证回滚与索引反演 18 项（force 跳过不可逆、`drop_index` 反演重建、失败发布单回滚）；
  - s08 回填中途取消与检查点续跑 8 项；s09 413 / 429 限流 3 项；s10 审计链与完整性巡检 4 项。
- **基准压测** `scripts/bench.py`（每线程 20 次，`run_id=93566`，0 错误）：

  | 模式 | c=1 | c=4 | c=8 | 说明 |
  | --- | --- | --- | --- | --- |
  | read（overview/目标详情/发布列表轮转） | 274.8 rps · p50 3.55ms | 625.9 rps · p50 4.95ms | 594.1 rps · p50 12.97ms | 读路径无写锁 |
  | lint（静态护栏推演） | 339.6 rps · p50 2.78ms | 481.2 rps · p50 6.99ms | 486.8 rps · p50 14.50ms | 纯内存推演 + 读取现场快照 |
  | publish（不可变变更集版本递增） | 363.6 rps · p50 2.62ms | 420.2 rps · p50 9.53ms | 416.7 rps · p50 18.48ms | 写事务含 lint/版本/审计 |
  | cycle（提交→建单→审批→执行→终态） | 20.8 周期/s · p50 47.7ms | 39.4 周期/s · p50 83.5ms | 41.5 周期/s · p50 58.6ms（p99 733ms） | 单 worker 串行执行队列，c=8 排队拉高 p99 |

  结论：吞吐随并发趋平、延迟线性上升，是单进程运行时与单 worker 串行执行的饱和特征，不是锁竞争或架构瓶颈；
  需要更高吞吐时可关进程内 worker 多开 `plinth worker`，控制面可平滑替换为共享数据库。
- **演示数据**：`seed` 生成 3 目标（1 漂移）/ 7 变更集 / 7 发布单（2 活跃）/ 2 回填检查点 / 48 条审计；
  `plinth verify` 返回 `integrity: OK`，`audit.ok=true`。
- **控制台**：已用 Chrome headless 截图验证 6 个面板（见上图），接口与静态资源均 200。

## 容器与部署

```bash
# 方式 A：Docker Compose
docker compose up --build -d
docker compose run --rm plinth plinth seed          # 可选：写入演示数据
# 打开 http://127.0.0.1:8080/

# 方式 B：本地
make venv && make seed && make serve
make test && make lint
```

说明：本开发机没有 Docker，`Dockerfile` 与 `docker-compose.yml` 未在本机实际构建运行；
已做 compose YAML 结构校验与 `pip install --no-deps --target` 打包验证（确认 `static/index.html` 随 `package-data` 打入）。
镜像默认以非 root 用户 `plinth` 运行、数据卷挂载 `/data`（控制面库、目标库与 `.token` 文件都在此处），
内置 `/healthz` HEALTHCHECK。

## 目录结构

```
plinth/
├── src/plinth/
│   ├── api.py            FastAPI 应用与全部路由/中间件/异常映射
│   ├── engine.py         领域编排（目标/变更集/发布单/作业/回填/回滚/审计/巡检）
│   ├── plan.py           步骤归一化、SQL 渲染、内存 Schema 推演护栏
│   ├── schema.py         目标 SQLite 自省、快照指纹与 diff
│   ├── db.py             控制面 SQLite Schema、连接与写事务
│   ├── security.py       API Key 摘要/作用域/令牌桶
│   ├── audit.py          审计哈希链；metrics.py 自实现 Prometheus 文本指标
│   ├── config.py · clock.py · errors.py · util.py · bootstrap.py
│   ├── seed.py · cli.py  演示数据与命令行
│   └── static/index.html 单页中文控制台
├── tests/                108 个 pytest 用例（含崩溃注入/租约抢占/回滚）
├── scripts/
│   ├── scenarios.py      90 项 HTTP 端到端场景演练
│   └── bench.py          四模式基准压测
├── docs/
│   ├── architecture.md   架构说明、流程与设计取舍
│   └── console-*.png     控制台截图
├── Dockerfile · docker-compose.yml · Makefile · pyproject.toml
└── README.md
```

## 已知边界与后续扩展

- **目标库为 SQLite**：DDL 走 SQLite 语法；目标库文件在本地磁盘，因此执行器与目标是同机文件系统。
  要支持 MySQL/PostgreSQL，只需替换 `schema.py` 的快照器与执行器中的方言渲染，领域模型与队列/检查点/审批不变。
- **单进程控制面**：SQLite + 进程级写锁适合单控制台实例；多 worker 进程共享同一库使用 `BEGIN IMMEDIATE` 串行化，
  更高并发可替换为 PostgreSQL 并在 `claims` 上加 `FOR UPDATE SKIP LOCKED`。
- **回填以主键/唯一键 keyset 分页**：要求键列可排序且非 NULL（可空会给出 `W_BACKFILL_NULLABLE_KEY` 告警，因为 NULL 行不会被扫到）；
  大表回填按批提交，不保证跨表事务原子性，这正是 expand-contract 模式的取舍。
- **不可逆步骤**：删列/删表/回填不做数据还原，只做显式标记与 `force` 门禁；如需保留数据请在变更前自行备份。
- **后续方向**：变更窗口/维护窗口、审批策略（多级审批、按破坏性自动要求指定角色）、执行计划 dry-run 输出 SQL 预览、
  目标库只读副本校验、将控制面数据库后端抽象为可插拔。

## License

MIT
