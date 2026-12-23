# Plinth 架构说明

> Plinth 把「数据库 Schema 变更」当作一次可规划、可审批、可恢复、可回滚的发布流水线来管理：
> 变更计划先经静态护栏推演，再进入两阶段审批，由带租约与围栏令牌的执行器逐步推进，
> 回填按主键 keyset 在线分批并落检查点，每一步都可以被契约校验门禁、漂移门禁或人工取消拦住。

## 1. 分层与模块

```
┌──────────────────────────────────────────────────────────────────────┐
│  接入层  api.py（FastAPI 路由 / 严格请求模型 / 作用域鉴权 / 限流 / 413）  │
│         static/index.html（单页控制台：总览 / 目标库 / 变更集 / 发布单 /   │
│         回填 / 作业 / 审计 / 密钥，Hash 深链 ?token=）                   │
├──────────────────────────────────────────────────────────────────────┤
│  编排层  engine.py（Engine）                                           │
│   目标库注册与漂移检测/采纳 · 变更集发布与静态护栏调用 · 发布单状态机 ·      │
│   作业认领（租约 + 围栏令牌）· 迁移/回填/回滚执行 · 幂等键 · 完整性巡检     │
│   可注入故障钩子 fault_hook（崩溃恢复测试）                               │
├──────────────────────────────────────────────────────────────────────┤
│  领域内核（纯函数，无 IO）                                              │
│   plan.py   步骤归一化 / 合法性校验 / SQL 渲染 / 内存 Schema 推演 lint     │
│   schema.py 目标 SQLite 自省快照 / 指纹 / 集合级 diff / 漂移门禁比较       │
│   security.py  API Key 解析与摘要校验 / 作用域判定 / 令牌桶                │
│   audit.py   哈希链追加与校验         metrics.py  Prometheus 文本指标      │
├──────────────────────────────────────────────────────────────────────┤
│  持久化层  db.py（控制面 SQLite，WAL + 线程局部连接 + 进程级写锁）          │
│    targets / changesets / releases / step_runs / jobs / backfill_state /  │
│    api_keys / idempotency / audit_log                                     │
│  目标库：每个目标是独立的 SQLite 文件（默认 <db 目录>/targets/t_xxxx.db）     │
└──────────────────────────────────────────────────────────────────────┘
```

控制面数据库与目标库物理分离：控制面保存在线状态、队列与审计；目标库是真实被测对象，
执行器每次只通过 `sqlite3` 打开目标文件、在单步内提交并 `PRAGMA` 校验结构。
`tests/` 用 `fault_hook` 注入崩溃，`scripts/scenarios.py` 直接用第二个连接改写目标文件模拟外部漂移。

## 2. 核心流程

### 2.1 变更集：不可变版本 + 静态护栏

`POST /api/v1/targets/{id}/changesets` 在一个写事务里：

1. `plan.normalize_steps` 归一化步骤（默认 `key=s01...`、默认 `batch_size/rate/max_rows` 等，拒绝未知字段与非法标识符）；
2. 读取目标现场 Schema 快照，`plan.lint_steps` 在**内存副本**上按顺序推演每一步，产出 `block/warn/info` 发现；
3. 有任何 `block` → 422 `lint_failed` 并返回全部发现，不落库；
4. 否则版本号 `MAX(version)+1` 写入 `changesets`（不可变，checksum 记录步骤与 `allow_destructive`），同事务写审计。

静态护栏编码：

| 级别 | 编码 | 含义 |
| --- | --- | --- |
| block | `E_TABLE_MISSING / E_TABLE_EXISTS / E_COLUMN_EXISTS / E_COLUMN_MISSING` | 结构前提不成立 |
| block | `E_INDEX_EXISTS / E_INDEX_MISSING / E_INDEX_MISMATCH` | 索引冲突、缺失或定义不符 |
| block | `E_NOT_NULL_WITHOUT_DEFAULT` | 向已有表加 NOT NULL 列但无默认值 |
| block | `E_DROP_COLUMN_DEPENDENT` | 待删列仍被索引引用 |
| block | `E_DESTRUCTIVE_NOT_ALLOWED` | 破坏性步骤（`drop_column/drop_table`）未显式 `allow_destructive=true` |
| block | `E_EMPTY_STEPS` | 空变更集 |
| warn | `W_TABLE_WITHOUT_PRIMARY_KEY` | 建表无主键 |
| warn | `W_BACKFILL_UNINDEXED_KEY / W_BACKFILL_NULLABLE_KEY` | 回填分页键非索引首列 / 可为 NULL（NULL 行不会被 keyset 扫到） |
| warn | `W_LARGE_BATCH` | `batch_size > 1000`，长事务放大锁持有时间 |
| warn | `W_BACKFILL_NO_VERIFY` | 回填后没有 verify 契约门禁 |
| info | `I_DESTRUCTIVE_ALLOWED` | 已显式允许的破坏性操作 |

发布单创建时还会对**目标当前实时 Schema** 再执行一次同样的 lint（`plan_invalid` 409），
防止变更集发布后目标又变化导致计划过期。

### 2.2 发布单：两阶段审批与职责分离

状态机：

```
pending_approval ──approve──▶ queued ──claim──▶ running ──finish──▶ succeeded
      │                        │                  │                  │
      ├─reject──▶ rejected     ├─cancel──▶ cancelled ◀──cancel────────┤
      └─cancel──▶ cancelled    │                  │                  └─rollback──▶ rolling_back
                               └──worker/lease────┘                                │
                                                                   rolled_back ◀──┴──▶ rollback_failed
```

- 提交人（`created_by_id`）不能审批自己创建的发布单（403 `self_approval_forbidden`），即使 Key 带 `approve` 作用域；
- 审批通过时条件 `UPDATE ... WHERE state='pending_approval'`，重复/并发审批只有一方成功（409）；
- 部分唯一索引 `idx_one_active_release` 保证每个目标同时至多一张活跃发布单（待审批 / 排队 / 执行 / 回滚中），
  冲突时返回 409 `target_busy` 与 `active_release_id`；
- 已进入 `queued` 后再取消会同步把队列作业置为 `cancelled`；`running` 时取消只置 `cancel_requested`，
  执行器在步骤边界或回填批次之间检查并转入 `cancelled`。

### 2.3 作业队列：租约、围栏与崩溃恢复

`jobs` 表同时承载 `migrate` 与 `rollback` 两类作业：

- 认领：`UPDATE jobs SET state='leased', lease_owner=?, lease_token=lease_token+1, attempt=attempt+1, ...`，
  只取 `state='queued' AND visible_at<=now` 或租约已过期的记录；`lease_token` 单调递增；
- 围栏：所有后续状态写回（步骤完成、检查点保存、发布单状态推进）都在同一写事务里先执行
  `UPDATE jobs SET updated_at=? WHERE id=? AND lease_token=? AND state='leased'`，rowcount=0 立即抛 `LeaseLost`，
  旧 worker 无法覆盖新持有者的结果；
- 失败分类：
  - `DomainFailure`（如 `verify_failed`、`drift_detected`、`backfill_max_rows_exceeded`）→ 不重试，步骤与发布单直接 `failed`；
  - `RetryableFailure` / 目标库/控制面 `OperationalError`（锁冲突）→ 退避 `backoff_base * 2^(attempts-1)` 写 `visible_at` 重新排队；
  - 超过 `max_attempts` → 作业置 `dead`、发布单进入 `failed`（回滚作业为 `rollback_failed`）并记 `retries_exhausted`。
- 崩溃幂等：DDL 步骤先探测“是否已生效”（`already_applied`），重放不会重复建表/建索引；
  `drop_index` 先把 inverse 定义写入 `step_runs` 再执行删除；回填每批提交后才保存检查点。

### 2.4 在线分批回填

- 分页方式：`WHERE <key> > ? ORDER BY <key> ASC LIMIT ?`（keyset），每批在目标库 `BEGIN IMMEDIATE ... UPDATE ... COMMIT`；
- 检查点身份：`checkpoint_key = sha256(canonical({table, key_column, set, where}))[:16]`，
  与 `batch_size` / 限速无关；`backfill_state` 按 `(target_id, checkpoint_key)` 保存 `last_key/rows_scanned/rows_changed/batches/state`；
- 完成后再次执行同一回填直接复用 `completed` 检查点（`resumed=completed`）；`restart=true` 删除检查点从头再来；
- 限速：批次间可中断 sleep，取消信号会立刻打断等待；
- `max_rows` 超限在执行前一批前判定并抛 `DomainFailure("backfill_max_rows_exceeded")`；
- 取消或崩溃后，新发布单以相同检查点继续（`resumed=true`，`rows_scanned_run` 只统计本轮）。

### 2.5 契约校验与漂移门禁

- `verify` 支持 `zero_rows`（条件 SQL 命中行数必须为 0）与 `min_rows`（表行数下限）；失败即 `verify_failed`，
  后续步骤不再执行；
- 首次执行前 `_drift_gate` 比对目标实时 Schema 指纹与发布单创建时钉住的 `base_fingerprint`：
  不一致则失败 `drift_detected` 并附 `diff_vs_expected`，**不执行任何步骤**；
- 人工检测 `POST /targets/{id}/drift/check` 只更新观测指纹与漂移标记；`POST /targets/{id}/drift/adopt`
  把现场 Schema 采纳为新的期望指纹（有漂移才能采纳；无漂移返回 409 `no_drift`）。

### 2.6 可验证回滚

- 只撤销 `status='succeeded'` 的步骤，按 `step_index DESC` 执行；
- 可逆操作：`create_table / add_column / create_index` 用 `DROP` 撤销并探测“已不存在 → already_absent”保证幂等；
  `drop_index` 用落库的 inverse 定义重建；`verify` 为 no-op；
- 不可逆操作：`backfill / drop_column / drop_table` 不尝试还原数据；存在不可逆步骤时回滚请求必须 `force=true`（否则 409
  `irreversible_steps` 列出明细），执行时标记 `rollback_skipped`；
- 回滚报告 `rollback_report = {undone:[...], skipped_irreversible:[...], error}`；回滚成功/失败都会把目标
  expected 指纹刷新回现场（`rolled_back` 时两者一致，`rollback_failed` 时保留错误与报告，可再次发起回滚）；
- 回滚后目标上不允许再有其他活跃发布单，且 `rolled_back` / `rolling_back` 状态不可重复请求（409）。

### 2.7 幂等、鉴权与审计

- **请求幂等**：`Idempotency-Key` 按 `(key_id, idem_key)` 落 `idempotency` 表，保存 `(method, path, body_sha256)` 与完整响应；
  同一写事务内先查后写，重放返回原状态码与响应体并带 `Idempotent-Replay: true`；同键异体/异路径 409 `idempotency_conflict`；
  键长 1..128。
- **API Key**：`pl_<prefix>.<secret>`，数据库只存 prefix 与 `sha256(secret)`，校验用 `hmac.compare_digest`；
  作用域 `* / read / write / approve / audit / metrics / admin`；不能停用正在使用的自己的 Key（403）；
- **限流**：每 Key 令牌桶（容量 / 每秒补充可配），超限 429 + `Retry-After`（向上取整秒）；
- **请求体上限**：中间件包装 `receive` 累计字节，超过 `max_body_bytes`（默认 1 MiB）返回 413 `payload_too_large`；
- **审计哈希链**：`hash = sha256(prev_hash | ts(%.6f) | actor | action | target | detail_json)`，创世 `64 个 0`；
  校验直接对落库字符串重算，`/api/v1/audit/verify` 与 `plinth verify` 都能定位断裂位置；
- **完整性巡检**（`/api/v1/admin/integrity`）：活跃发布单唯一性、版本一致性、终态时间、步运行孤儿等。

### 2.8 数据库结构（控制面）

见 `src/plinth/db.py::SCHEMA`，核心表：

| 表 | 关键字段 | 用途 |
| --- | --- | --- |
| `targets` | baseline/expected/observed_fingerprint, expected_snapshot, drifted, drift_detail | 目标库登记与期望 Schema |
| `changesets` | target_id, version, steps, checksum, allow_destructive, lint_findings | 不可变变更版本 |
| `releases` | changeset_id/version, state, base_fingerprint, approved_by, rollback_report, error_* | 发布单状态机 |
| `step_runs` | release_id, step_index, step_key, op, status, attempts, detail, inverse | 每步执行与反演信息 |
| `jobs` | kind, release_id, state, attempts, max_attempts, lease_owner, lease_token, lease_until, visible_at | 租约队列 |
| `backfill_state` | target_id, checkpoint_key, table_name, key_col, last_key, rows_scanned/changed, batches, state | 回填检查点 |
| `api_keys` | id, prefix, key_hash, scopes, disabled | API Key 摘要与作用域 |
| `idempotency` | key_id, idem_key, method, path, body_sha, status, response | 幂等重放 |
| `audit_log` | ts, actor, action, target, detail, prev_hash, hash | 审计哈希链 |

## 3. 关键取舍

1. **SQLite 控制面 + 目标 SQLite 文件**：不依赖外部数据库，单二进制即可运行；目标库独立文件可被外部进程直接访问，
   因此才能真实模拟“外部手工改表 → 漂移”。代价是并发吞吐受单进程写锁限制，定位为单控台、可水平换 PostgreSQL 的控制面。
2. **每连接设置 PRAGMA + 线程局部连接 + 进程级写锁**：SQLite 的 `synchronous`/`busy_timeout` 是 per-connection 设置，
   统一在建连工厂里设置；写路径用 `RLock + BEGIN IMMEDIATE` 显式串行化，避免随机 `SQLITE_BUSY` 和 SQLAlchemy 隐式锁竞争
   （历史项目踩坑：只初始化连接设置 PRAGMA 会让每 commit 都 fsync，吞吐差 25 倍）。
3. **静态护栏用“内存 Schema 推演”而非只做字段校验**：逐步骤在副本上应用结构变更，使“同一变更集里先建表再回填再建索引”
   这样的多步计划能准确呈现依赖顺序与破坏性风险，且 lint 可在不触碰目标库的情况下预演；发布、建单时按相同规则复算。
4. **回填检查点身份只含“表 + 键 + 目标赋值 + 谓词”**：这样调整批量或限速不会造成检查点漂移；
   谓词变了则意味着不同工作集，必须生成新检查点（恢复计划正依赖这一点）。
5. **漂移门禁采用“建单钉基线 + 执行前复核”**：审批期间目标被外部修改时 fail-closed，而不是悄悄覆盖外部变更；
   同时提供人工检测与显式采纳通道，避免把正常工具链操作当作事故。
6. **回滚是“可逆步骤撤销 + 不可逆步骤显式豁免”而非假装全量撤销**：数据回填与删列无法凭空还原，
   系统如实标记 `rollback_skipped` 并要求 `force=true` 才允许部分回滚；索引删除通过落库反演信息精确重建。
7. **队列与发布单/审计同库同事务**：审批通过、入队、幂等记录、审计写入共用一个事务边界，
   不会出现“状态成功但作业丢失”或“重放返回了未提交结果”。

## 4. 测试与故障验证

- `tests/` 共 108 个 pytest 用例（`test_plan_lint.py`、`test_targets_api.py`、`test_changeset_api.py`、
  `test_release_flow.py`、`test_execution.py`、`test_backfill.py`、`test_faults.py`、`test_rollback.py`），覆盖：
  - 归一化/护栏/渲染结果与 SQLite 自省一致性、检查点身份；
  - 严格模型、Key 生命周期、令牌桶 429、请求体 413、幂等键冲突与重放；
  - 审批职责分离、单活跃发布、取消语义、建单复检；
  - expand-contract 全流程、verify 门禁、漂移阻断、索引反演、回滚与失败恢复；
  - 锁冲突退避与重试耗尽、租约过期抢占与旧 worker 围栏拒绝、DDL 提交后/回填中途崩溃的幂等重放、并发 tick 不重复执行。
- `scripts/scenarios.py` 90 项 HTTP 端到端断言（覆盖护栏、版本与幂等、审批治理、expand-contract、契约失败恢复、
  漂移检测与门禁、回滚反演、回填取消续跑、413/429、审计链与巡检）。
- `scripts/bench.py` 在 Windows 单进程上测得的指示性数据见根目录 README「验证结果」；瓶颈在单进程 Python 写锁/HTTP 运行时，
  不代表架构极限。
