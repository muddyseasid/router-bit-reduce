# 系统架构设计：木工数控刀具刃型木种适配微批分片聚合与重排等价

## 1. 背景与核心不变量

在数控木工铣削产线中，同一批实木板材（如白橡、黑胡桃、硬枫、桦木、柚木、樱桃木）往往由多台数控加工中心按不同分片上报刀具刃型适配候选（直刀、上排屑螺旋刀、下排屑螺旋刀、双刃压缩刀、三刃修边刀）。当候选流分别以逐条流式、微批切分、整批离线、网络乱序或多分片归并方式进入排序引擎时，标准 IEEE-754 浮点累加的非结合律与大基线主轴转速相减误差会导致不同执行路径产出的刃型排序与权重更新出现漂移。

本系统基于纯 Python 3.11 标准库实现，确立以下七项数值与状态不变量：

1. **五态重排等价性**：同一候选集在逐条、微批、整批、乱序以及按加工中心分片归约后再合并五种模式下，归约累加器与最终刃型排序分差异严格控制在 `1e-12` 以内（定点量化下摘要完全一致）。
2. **大基线中心化抗抵消**：当主轴转速基准叠加超高偏移量（例如 `1e8 + 18000.0 + delta`）时，使用锚点平移中心矩与 28 位十进制精度合并，避免平方和相减造成的精度塌陷。
3. **零方差与空木种桶保护**：当某木种桶内全部候选转速一致或全部被掩码过滤时，标准化输出安全归零并记录保护标记，杜绝除零与 `NaN` 扩散。
4. **钝刀与空刀位零贡献隔离**：钝刀掩码、空刀位标记、非有限值以及缺失哨兵值均在接入阶段置零隔离，对均值、方差、排序和梯度均产生严格零贡献。
5. **因果水位截断**：严格拦截 `event_ts > watermark_ts` 的未来时间戳记录，杜绝未来工单数据泄漏到当前排序窗口。
6. **极端分值防上下溢与离群崩茬隔离**：采用平移最大值指数缩放归一化权重，保障 `+1200` 与 `-1500` 等极端分值下权重和严格收敛于 `1.0`；对逆纹崩茬指数或烧焦转速超限刃型自动隔离审计。
7. **SQLite WAL 事务与跨模块版本传播**：规则发布、幂等提交、迟到分片撤回及版本回滚均在 `BEGIN IMMEDIATE` 锁与乐观锁校验下原子执行，并将生效规则同步传播至接入、缩放、梯度与风险门控模块，同时清空陈旧梯度缓存。

## 2. 模块边界与严格 DAG 依赖

系统在 `src/router_bit_reduce/` 下划分为七个物理独立的领域子包，均采用 `models.py` + `service.py` + `__init__.py` 公开门面组织，模块间仅允许导入公开门面且严格无环：

```text
timber_spec_ingest
   └──► flute_feed_norm
           └──► cutter_rank_reduce ──► chipload_grad_step
                       │                        │
                       ▼                        ▼
                tearout_risk_gate ◄─────────────┘
                       │
                       ▼
                tooling_snap_wal
                       │
                       ▼
               cutter_parity_probe (端到端对拍与内存基准)
```

顶层编排器 `engine.py` 持有单一 `RouterBitAlignmentEngine` 实例，协调规则版本传播、幂等去重、迟到分片精准逆向撤回以及快照恢复。

## 3. 关键算法设计

### 3.1 24 位定点十进制分片归约

`cutter_rank_reduce` 在 24 位 `decimal.Decimal` 上下文内按固定刻度 `1e-16` 量化累加每个 `(species_code, cutter_profile)` 桶的各项特征和与加权排序分。由于定点十进制加法满足严格交换律与结合律，分片合并 `merge_shards` 与迟到撤回 `retract_shard` 均可达到比特级确定性一致。

### 3.2 可合并平移中心矩

`flute_feed_norm` 为每个木种维护 `(active_count, anchor, sum_delta, sum_sq_delta)`，以桶内最小观测值为规范锚点。当两个分片合并时，取两者锚点较小者作为新锚点，并按二次恒等式精确重定位一阶与二阶偏置和，彻底消除分片顺序依赖与高基线数值抵消。

### 3.3 边界内存流式处理

所有在线状态仅按 `(木种, 刃型)` 维度的固定大小累加器与定长滚动窗口（`deque(maxlen=N)`）保存，不缓存平方级两两候选对历史矩阵，确保流式处理的峰值内存呈 `O(N)` 线性可控。

## 4. 第二阶段演进：混合分层、影子车道与放行仲裁（已落地）

第二阶段在保持 v1 七模块 DAG 与数值不变量的前提下，新增三个领域子包并在编排引擎上挂接可选影子车道，解决“厚薄/干湿混批导致厚板首选刀型被池化归一化排反”的产线缺陷。

### 4.1 混合微批动态打包（`mixed_batch_packing`）

打包器插入在 `timber_spec_ingest` 与 `flute_feed_norm` 之间，按板材厚度档（默认 `15/22/30mm` 四档）× 干湿档（默认 `18%` 阈值的 `dry/wet`）把候选确定性分区为 8 个 stratum。分层标签不放在高频 `NormalizedIngestItem` 上，而由 `StratumIndex` side-car 以驻留字符串承载：纯 v1 负载（厚度/含水率全为 0）不构建 side-car，因此 v1 峰值内存与 canonical digest 完全不变。每个 stratum 复用既有 `compute_species_stats` / `merge_species_stats`，分层矩统计与该档独立整批比特一致。

### 4.2 双版本影子执行（`canary_shadow`）

`CanaryShadowService` 拥有独立的 ingest/norm/reduce/grad/gate 服务实例与独立 SQLite WAL（`:memory:` 或独立 db 文件），影子规则版本（默认 9001）与在产规则命名空间隔离，任何影子对象都无法写在产累加器、权重、门控历史或快照。车道为每个 stratum 维护：

- 有界条目缓冲（总量 O(N)，不缓存两两候选矩阵）；
- 可结合的平移中心矩 `merge_species_stats` 累积量；
- 固定基线 `RankWeightVector`（梯度仅累积与换版清空，不施加到影子权重）。

每批用累积矩对该 stratum 全量重算排名，使任意微批/乱序/分片到达下的 `ranking_digest` 等于该档独立整批结果，分层维度复现五态等价。影子 commit 以 `canary::<commit_key>` 幂等注册，重放在任何状态变更前短路，杜绝重复计数。

### 4.3 放行仲裁（`canary_release_gate`）

门控是覆盖度与对拍证据的纯函数，裁决两种失败模式的张力：等齐所有 stratum 会拖延急单，提前出榜会漏配刀型。

- 覆盖度：每个 `(stratum, species)` 桶至少 `min_profiles_per_bucket` 个不同在产刀型、每 stratum 至少 `min_active_per_stratum` 个有效样本，否则记 `insufficient_distinct_profiles` / `below_min_active_samples` 并持榜；
- 对拍：影子名次顺序与独立整批须完全一致，分值差不超过 `score_parity_tolerance`（默认 `1e-12`）；
- 裁决：全部门控满足 `RELEASE_ALL`，部分满足 `PARTIAL_RELEASE`（就绪档先放行、缺口档持榜并给出理由），无就绪档 `HOLD_ALL`；未提供独立整批参考时显式标注“无对拍证据”，禁止把覆盖度冒充等价性。

### 4.4 切换与无损回滚

`promote_canary` 在非 `force` 时被 `HOLD_ALL` 拦截；放行后经既有 `publish_rule_version` 的 `BEGIN IMMEDIATE` 乐观锁切换，并在切换前固化在产 `ranking_digest`。`rollback_after_promotion` 复用 v1 WAL 快照恢复，回滚后断言榜单 digest 与切换前严格相等，实现“并发切换工艺后回滚须复现原榜单”。

### 4.5 性能边界

- 在产路径：canary 关闭时零额外分配；启用时仅多一次 side-car 字典写入与旁路调用，实测在产提交 P95 时延钩子开销约 3%，v1 基准峰值内存基本不变（约 +2%、绝对差约 4KB）。
- 影子路径：状态仅按 stratum × species × profile 的定长累加器与有界条目缓冲保存，tracemalloc 峰值随总条目数 O(N) 线性变化（bytes/item 随 N 增大而下降），不引入平方级两两矩阵。

### 4.6 后续可选扩展

- **自适应离群分片降权与增量对账快照**：在 `tearout_risk_gate` 与 `cutter_rank_reduce` 之间扩展按机床分片健康度动态衰减的置信系数，并在 `chipload_snapshots` 附加增量对账摘要以支持跨班次审计。
