# 接口与模块规格说明

## 1. 七大领域子包规格

| 子包名称 | 门面文件 | 核心职责 |
| :--- | :--- | :--- |
| `timber_spec_ingest` | `models.py`, `service.py` | 实木密度与刃型候选批解析、因果水位截断、钝刀/空刀位/哨兵掩码、规范排序与摘要 |
| `flute_feed_norm` | `models.py`, `service.py` | 高基线主轴转速与单齿切屑负载平移中心化缩放、可合并分片矩统计、零方差与空桶保护 |
| `cutter_rank_reduce` | `models.py`, `service.py` | 24 位定点十进制多木种刃型分片归约、五态精确等价排序、迟到刀型逆向撤回与序列化 |
| `chipload_grad_step` | `models.py`, `service.py` | 微批与整批精确等价梯度累积、L2 范数限幅、步进衰减调度、换版陈旧梯度隔离清空 |
| `tearout_risk_gate` | `models.py`, `service.py` | 逆纹崩茬与烧焦风险监测、极端分值平移防上下溢归一化权重、离群刀型隔离与滚动漂移告警 |
| `tooling_snap_wal` | `models.py`, `service.py` | SQLite WAL 持久化（`tooling_rules` / `cutter_commits` / `chipload_snapshots`）、乐观锁、幂等重放与回滚 |
| `cutter_parity_probe` | `models.py`, `service.py` | 确定性合成工单生成、五态等价与撤回对拍验证器、`tracemalloc` O(N) 吞吐与内存基准 |

## 2. SQLite WAL 表结构

- **`tooling_rules`**：主键 `version`，记录 `rule_name`、`watermark_ts`、`target_chipload_mm`、`max_grad_norm`、`tearout_limit`、`lr_base`、`is_active`、`created_at`。仅允许单个活跃版本。
- **`cutter_commits`**：主键 `commit_key`，记录 `rule_version`、`status`（`COMMITTED` / `RETRACTED`）、`record_count`、`active_count`、`digest`、`payload_json`、`retract_reason`、`created_at`。同一 `commit_key` 相同摘要重放返回 `replayed=true`，摘要冲突抛出 `CommitConflictError`。
- **`chipload_snapshots`**：自增主键 `snapshot_id`，唯一约束 `(rule_version, seq_no)`，保存 `weights_json`、`accum_json`、`audit_json`、`digest`。写入前在 `BEGIN IMMEDIATE` 事务中校验 `expected_seq`，不匹配抛出 `VersionConflictError`。

## 3. HTTP API 契约

服务基于标准库 `http.server.ThreadingHTTPServer` 实现，统一使用 JSON 负载：

| 方法 | 路径 | 说明 |
| :--- | :--- | :--- |
| `GET` | `/healthz` | 健康探针，返回 `status`、`active_rule_version`、`watermark_ts` |
| `GET` | `/routes` | 返回全部已注册路由目录 |
| `POST` | `/api/v1/tooling/matches` | 提交 `commit_key` 与 `records` 候选批，执行对齐、排序、风险门控与快照落盘 |
| `GET` | `/api/v1/tooling/state` | 查询当前活跃规则版本、权重向量、累加计数、排序榜单及最新快照摘要 |
| `GET` | `/api/v1/tooling/audit` | 查询 WAL 提交/快照审计列表、离群隔离记录、漂移指标与陈旧梯度清空次数 |
| `POST` | `/api/v1/tooling/rollback` | 支持版本回滚（`target_version`）、规则发布（`action=publish`）与迟到批撤回（`action=retract`） |

### 错误状态码约定

- `400 Bad Request`：JSON 非法、缺失必填字段或参数越界。
- `404 Not Found`：未知路由、目标规则版本或撤回键不存在。
- `409 Conflict`：乐观锁版本/序列冲突（`version_conflict`）或幂等提交键摘要冲突（`commit_conflict`）。

## 4. CLI 子命令规格

- `python3 -m router_bit_reduce.cli demo [--items 48] [--db-path :memory:]`：运行全链路对齐、幂等重放与五态对拍，输出结构化 JSON 诊断。
- `python3 -m router_bit_reduce.cli bench [--items 400] [--batches 8]`：执行流式吞吐、P95 延迟与 `tracemalloc` 峰值内存基准。
- `python3 -m router_bit_reduce.cli fault-replay [--items 48]`（别名 `fuzz`）：执行五态等价、高基线偏移、极端分值、迟到撤回、并发乐观锁冲突与版本回滚回归验证。
- `python3 -m router_bit_reduce.cli serve [--host 127.0.0.1] [--port 8000] [--db-path :memory:]`：启动 HTTP API 服务。

## 5. 第二阶段演进契约（已落地）

第二阶段能力以三个新增领域子包 + 引擎影子车道的形式交付，严格保持 v1 契约与摘要不变：

| 子包名称 | 门面文件 | 核心职责 |
| :--- | :--- | :--- |
| `mixed_batch_packing` | `models.py`, `service.py` | 按板材厚度档 × 干湿档（stratum）的确定性动态打包，复用 `merge_species_stats` 产出与独立整批比特一致的分层矩统计；分层标签存于 `StratumIndex` side-car，热路径对象零增容 |
| `canary_release_gate` | `models.py`, `service.py` | 影子榜单放行仲裁：覆盖度门控（每档最少刀型数/样本数）、影子 vs 独立整批名次与分值对拍、`HOLD_ALL` / `PARTIAL_RELEASE` / `RELEASE_ALL` 裁决及逐档理由 |
| `canary_shadow` | `models.py`, `service.py` | 双版本影子执行车道：独立规则版本、独立 WAL 命名空间与累积矩，流式重算保证各 stratum 名次与独立整批严格一致；权重冻结为基线向量，钝刀/空刀零贡献，幂等重放不重复计数 |

### 5.1 分层契约

- 厚度档由 `IngestBatchPolicy.thickness_tier_edges_mm`（默认 `15/22/30mm`）切为 `thickness_t0..t3`；干湿档由 `kiln_dry_moisture_pct`（默认 `18%`）切为 `dry/wet`，组合为 8 个 canonical stratum。
- `CutterCandidateRecord` 新增 `board_thickness_mm`、`moisture_content_pct`（默认 0）。无元数据的纯 v1 负载不构建任何分层 side-car，峰值内存与摘要保持原值。
- 影子车道按 stratum 维护累积平移中心矩，每批以累积矩全量重算该档排名，因此逐条/微批/整批/乱序/分片任意到达方式下，各档 `ranking_digest` 与该档独立整批完全一致（`max_score_delta = 0`）。

### 5.2 影子隔离、放行与回滚

- `RouterBitAlignmentEngine.enable_canary()` 启动影子车道；在产 v1 的累加器、权重、门控历史与 WAL 快照不被触碰，相同负载下启用/停用 canary 的在产 `ranking_digest` 逐批严格相等。
- 放行裁决 `evaluate_canary_release(reference_records)`：以独立整批记录为对拍证据；覆盖不足判 `HOLD_ALL`，部分 stratum 就绪判 `PARTIAL_RELEASE` 并逐档说明依据；未提供对拍记录时显式标注“仅覆盖度、无对拍证据”，不会误判为已验证。
- `promote_canary()` 在非 `force` 下被 `HOLD_ALL` 拦截；切换前记录在产 digest，`rollback_after_promotion()` 回滚后断言原榜单字节级复现。

### 5.3 新增 HTTP 端点

| 方法 | 路径 | 说明 |
| :--- | :--- | :--- |
| `POST` | `/api/v1/tooling/canary/enable` | 启动隔离的 v2 分层影子车道（可带影子规则与 db_path） |
| `GET` | `/api/v1/tooling/canary/status` | 查询影子已观测 stratum、分层 digest 与在产 digest |
| `POST` | `/api/v1/tooling/canary/release` | 执行放行仲裁，返回裁决、逐档覆盖、对拍结果与理由 |
| `POST` | `/api/v1/tooling/canary/promote` | 门控通过后切换为新规则；`HOLD_ALL` 且非 force 返回 409 |
| `POST` | `/api/v1/tooling/canary/disable` | 拆除影子车道，在产状态不变 |

### 5.4 预留扩展（未启用）

- **影子版本对比快照表**：可在 `chipload_snapshots` 增加可选 `shadow_rule_version` 扩展表，实现灰度版本与主版本并行对拍及无损回滚（当前影子车道使用独立 WAL 命名空间达到同等隔离）。
- **分片置信权重降权策略**：后续可在 `TearoutGateConfig` 增加按 `shard_id` 维度的动态降权表，对持续产生高崩茬告警的机床分片自动平滑降权。
