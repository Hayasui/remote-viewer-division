## 一、阶段 5 审核结论

**结论：带说明通过。**

阶段 5C（提交 `d2127c0`）已清除 Codex 回执中的全部 4 项阻断（S5-01..S5-04）与 3 项非阻断（S5-05..S5-07），代码逻辑、既有 v1 兼容性与测试基线整体成立，**允许进入阶段 6A 采集授权单提交用户签字**（联网执行仍须用户另行签字，且十档验速规模门槛顺延须获用户明示确认）。

本次独立复审未发现新的阻断缺陷，但发现 **1 项中风险并发边界缺陷（N1）**、**3 项轻微代码/测试缺口（N2–N4）** 与 **2 项低风险边界/文档残留（N5–N6）**，均不阻断 6A 探针，但建议在 6B 扩量前用极小离线补丁收口（若 6A 签字前顺手修完 N1 更稳妥）。

---

## 二、修复正确性逐条核对与新发现

### 1. Codex 原回执 S5-01..S5-07 核对

- **S5-01（阻断）已清除**：[ledger.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/ledger.py#L322-L357) 的 v2 `left` 与 `check_limits` 统一为 `min(deadline - wall, window_s - (mono - mono0))` 并保留 `CLOCK_TOLERANCE = 5.0`；[collect.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/collect.py#L424-L432) 建批时已用 `valid_until` 截短 `window_s` 并固化 `deadline = started + window_s`。调度（[collect.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/collect.py#L579)）、预留（[ledger.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/ledger.py#L768)）、发送前检查（[collect.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/collect.py#L89)）、硬定时器（[collect.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/collect.py#L688-L692)）与状态查询（[ledger.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/ledger.py#L1061)）全部同口径；旧 v1 分支未动。新增与修正回归覆盖了双向 `min()` 约束、截短窗口与 `get_once` 发送前拒发（[test_production_collect.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/tests/test_production_collect.py#L1138-L1243)）。
- **S5-02（阻断）已清除**：[model.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/model.py#L756-L766) 在 `with db:` 内、`register` 前显式执行 `if not db.in_transaction: db.execute("BEGIN IMMEDIATE")`，把已登记路径的只读 `register`、逐条观察的嵌套 `SAVEPOINT` 和 `reindex_after=True` 的 `reindex(db)` 纳入同一最外层事务。核对 `reindex(db)`（[model.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/model.py#L784-L790)）自身 `with db:` 语义：在 Python `sqlite3` 下，内层 `with db:` 正常退出时提交这唯一的最外层事务（外层 `with db:` 退出时因 `in_transaction=False` 为空操作，整次调用 1 次 `COMMIT`）；若 `reindex` 中途抛错，内层 `with db:` 调用 `db.rollback()` 整次回滚（登记、观察与部分 FTS 变更一并撤销），且 `reindex` 后无其他语句，确实保持整次原子化。独立 `apply`/`reindex` 提交语义未改。真实触发器回滚测试扎实（[test_incremental_series.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/tests/test_incremental_series.py#L809-L856)）；仅 `reindex_after` 回归略弱（见下方 N4）。
- **S5-03（阻断）已清除**：[ledger.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/ledger.py#L724-L748) 的 `valid_catalog_job`/`require_catalog_only` 与 [collect.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/collect.py#L681-L685) 的 `run_batch`（独占锁内、配置/marker 核验后、`restore`/`worker_start`/首次调度前）及 [ledger.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/ledger.py#L786-L793) 的 `reserve`（按 `id` 重读 `jobs` 权威行再验 `valid_catalog_job`）组成双防线。合法目录任务由 `create` 与 `advance` 生成，恒为 `cohort='catalog'`、`stage='catalog'`、`arg∈{'page','tail'}`、非负整数 AppID，无误伤；6 类污染账本与伪造 job 视图回归充分（[test_scale_offline.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/tests/test_scale_offline.py#L1706-L1803)）。
- **S5-04（阻断）原回执情景已清除，存在并发叠加阻断响应的残留边界（见 N1–N4）**：
  - **派发下限含 `last_wall` 的取舍合理且必要**：[package.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/package.py#L806) 的 `scan_overlap` 要求墙钟区间峰值并发不超配额。若下限不含 `last_wall`，前一条已落盘 `finished` 晚于回拨后墙钟时再派发新任务，并发 1 也会触发 `CONCURRENCY_EXCEEDED`；纳入 `last_wall` 同时在 `left`/`check_limits` 保留 5 秒回拨容忍是正确权衡。
  - 正常串行/无阻断响应路径的 `reserve`、`attempt` 倒序零长度 `CLOCK_INVERSION`、`finish` `TIME_ORDER`、`worker_stop` 钳位、`close-abandoned` 与 `seal_shard` 全链闭合，且旧 v1 路径未受影响。
- **S5-05（非阻断）已清除**：[plan.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/plan.py#L504-L507) 统一校验合并/切片/`retry_gap` 的 `batch_id` 两两唯一（冲突 `BATCH_CONFLICT`）；[verify.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/verify.py#L138-L161) 的 `_plan_targets`/`_write_plans` 覆盖了 `_plan_command` 全部四条写盘分支（`ladder`、`incremental`、`bench`、`full-shards`，见 L258/L292/L322/L332），先预检再写。Windows 大小写冲突细节见 N5。
- **S5-06（非阻断）已清除**：[package.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/package.py#L1151-L1182) 的 `sidecar_bytes`/`parse_sidecar` 与 [verify.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/verify.py#L70-L83) 的 `open_v2_archive` 约定统一，无空格名输出与历史侧边逐字节一致，含空格文件名往返与 9 类畸形侧边测试完备（[test_scale_offline.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/tests/test_scale_offline.py#L1970-L2124)）。
- **S5-07（非阻断）已清除**：三份过程文档（[Steam_阶段5B现实数据形态体检报告_20261223.md](file:///C:/Agent/UR/Remote%20Viewers%20Division/过程记录/Steam_阶段5B现实数据形态体检报告_20261223.md#L14)、[Steam_阶段5B验收回执_20261223.md](file:///C:/Agent/UR/Remote%20Viewers%20Division/过程记录/Steam_阶段5B验收回执_20261223.md#L37)、[Steam_阶段4复盘裁决_20261223.md](file:///C:/Agent/UR/Remote%20Viewers%20Division/过程记录/Steam_阶段4复盘裁决_20261223.md#L22)）的 302 口径（57 次尝试 / 49 条批次×AppID 明细 / 46 个全历史去重 AppID）、`age_gate_any` 定义与双条件守卫均已订正。两处轻微文档残留见 N6。

---

### 2. 本轮新发现（均为非阻断）

#### N1｜并发 ≥ 2 时，容忍内墙钟回拨叠加阻断响应仍可产生 `REQUEST_AFTER_BLOCK` 不可封包账本，或掩盖真实 429/403 阻断信号（中风险，非阻断）
- **位置**：[collect.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/collect.py#L115-L130)、[collect.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/collect.py#L165-L190)、[collect.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/collect.py#L610-L620)；[package.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/package.py#L808-L812)
- **最小输入（静态推导）**：
  1. **不可封包情景**：`concurrency=2`（阶段 6 数据片默认 4），Attempt #1（`review`）于 `1010.0` 预留，拿到控制快照 `last_wall=1010.0`；Attempt #2（`store` 通道 `detail`/`html`）于 `1010.5` 预留，账本 `last_wall` 升至 `1010.5`。在途期间墙钟回拨 0.4 s（在 5 s 容忍内）至 `1010.1`，Attempt #1 收到 `HTTP 429`（或 401/403/`BLOCK_ERRORS`）。`attempt()` 只与自身 `reserved=1010.0` 比较，`1010.1 >= 1010.0` 成立，落盘 `events/000001.json` 记 `finished=1010.1, http=429`；`finish()` 通过；停批后 `seal_shard` 调 `verify_bundle` 在 [package.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/package.py#L810-L812) 校验 `all(row["started"] <= block_finished)` 时，因 Attempt #2 的 `started=1010.5 > 1010.1` 报 **`REQUEST_AFTER_BLOCK`**，该片无法封包。
  2. **吞掉真实阻断信号情景**：同上若回拨 1.5 s 至 `1009.0 < 1010.0` 时 Attempt #1 返回 `429`，[collect.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/collect.py#L166-L170)（异常路径同 L185-L189）先置位 `stop.set()`，随即返回 `L.event(seq, 1010.0, None, "CLOCK_INVERSION")`——抹掉 `http=429` 与 `HTTP_429`。批次虽仍以 `CLOCK`（退出码 2）立即停机、不会静默续跑，但破坏了 `BLOCKED` 优先于 `CLOCK` 的设计，且 `metrics-shard` 的 `rate_limited=0`、`first_block_at=None`。
- **为何定为非阻断**：需同时满足「并发多请求错峰在途 + 该 0.5–3 s 窗口内发生容忍内向后跳钟 + 较早请求恰收 401/403/429/`BLOCK_ERRORS`」三个条件（历史 14,327 次真实请求中 401/403/429 为 0），且不会静默污染库或继续采集。
- **可落地修法**：在 `work_batch` 引入一把 `threading.Lock` 保护 `stop_dispatch` 与共享高水位 `max_reserved`：主线程持锁检查 `stop_dispatch`、取 `started`、验 `dispatch_floor` 并更新 `max_reserved = max(max_reserved, started)`；工作线程收到 `code in BLOCK_HTTP or reason in L.BLOCK_ERRORS` 时持锁置位 `stop_dispatch`，取 `completed = max(time.time(), max_reserved)`，直接落真实阻断事件而不降级为 `CLOCK_INVERSION`（因 `max_reserved <= deadline - reserve_s`，`finished <= deadline` 仍成立）。

#### N2｜多 worker `resume` 遇墙钟回拨时 `worker_start` 未钳位到 `last_wall`，可导致 `report.metrics` 出现负暂停时长（低风险，非阻断）
- **位置**：[ledger.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/ledger.py#L1022-L1031)；[report.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/report.py#L394)
- **最小输入**：Worker 1 在 `1050.0` 以 `PAUSED`/`PAUSE_TEST` 结束（`last_wall=1050.0`），墙钟回拨 2 s 至 `1048.0` 时执行 `resume`。`worker_start` 仅钳位到 `c["started"]`（`1000.0`），记录 `worker2.started=1048.0 < worker1.ended=1050.0`。验包与派发不受影响，但 `report.metrics()["resume"][0]["pause_seconds"]` 为 `-2.0`。
- **可落地修法**：`worker_start` v2 分支改为 `low = max(c["started"], c["last_wall"])`，若 `now < low` 则钳位到 `low`。

#### N3｜`work_batch` 在任务已清空且无在途时仍先等待 `now < floor`（低风险，非阻断）
- **位置**：[collect.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/collect.py#L591-L642)
- **说明**：最后一条任务完成后若墙钟在容忍内回拨，`if now < floor: time.sleep(...); continue` 排在 `if not inflight and pending == 0` 之前，会空等最多 5 s；若恰好跨过 `reserve_s`，原本应 `DONE` 的批次会改以 `TIME` 收尾。
- **可落地修法**：仅在准备 `pick_many`/`reserve` 时检查 `now < floor`（将无在途且 `pending == 0` 的正常收尾判断前移）。

#### N4｜5C 新增测试的未覆盖分支（低风险，非阻断）
- **位置**：[test_production_collect.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/tests/test_production_collect.py#L1246-L1437)；[test_incremental_series.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/tests/test_incremental_series.py#L858-L876)
- **具体缺口**：
  1. S5-04 三个用例均为直调底层函数，未覆盖 `work_batch` 内的 `now < floor` 等待循环与同波次 `started < dispatch_floor` 跳出（[collect.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/collect.py#L593-L599)）、`ledger.finish` 直接拒收 `TIME_ORDER`（[ledger.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/ledger.py#L873-L875)）、`worker_start` 钳位、`attempt` 中本地 `INTERRUPTED` 钳位与异常分支倒序，以及 `concurrency >= 2` 场景；且第三个用例 `test_s5_04_close_abandoned_settles_after_rollback_and_seals` 施工回报已注明修前即通过。
  2. S5-02 的 `test_s5_02_reindex_refresh_is_inside_the_whole_call_transaction` 仅通过 `patch.object(M, "reindex", side_effect=...)` 在进入 `reindex` 前抛错，未测 `reindex` 执行 `DELETE FROM game_fts` 后中途失败，也未断言 `reindex_after=True` 成功时 `COMMIT` 次数为 1（静态已核正确）。

#### N5｜Windows 大小写不敏感文件系统下 `_plan_targets` 未折合文件名大小写（低风险，非阻断）
- **位置**：[verify.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/verify.py#L138-L146)；[batch.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/batch.py#L29)
- **最小输入**：`BATCH_ID_RE` 允许大写字母；在 Windows 下传 `batch_id="inc"`、`cohort="update"`、`shard_size=1`、`gap_filter={"stage":"html"}`、`retry_batch_id="INC-UPDATE-001"`，因 `set(names)` 区分大小写会通过预检，写出 `inc-update-001.json` 后在第二份 `open("xb")` 报 `FileExistsError`，留下一份半成品计划。
- **可落地修法**：`_plan_targets` 中用 `os.path.normcase(path.name)` 去重判冲突。

#### N6｜两处轻微文档措辞残留（低风险，非阻断）
- **位置**：
  1. [Steam_阶段5B现实数据形态体检报告_20261223.md](file:///C:/Agent/UR/Remote%20Viewers%20Division/过程记录/Steam_阶段5B现实数据形态体检报告_20261223.md#L130)：补记用户 14:50 裁决后，句末残留原问句「并明确高段若复现 >3% 是接受披露还是暂停复盘」，与前句「已由上述裁决取代」矛盾，删去该半句即可。
  2. [Steam_本机说明.md](file:///C:/Agent/UR/Remote%20Viewers%20Division/Steam_本机说明.md#L100)：`close-abandoned` 说明仍写「以 `BLOCKED`/`CHECK` 关闭，否则以 `TIME` 关闭」，未同步 5C 后 `halt_reason` 可返回 `CLOCK` 的终态（[verify.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/verify.py#L224)、[ledger.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/ledger.py#L921-L924)）。其余 `Steam_本机说明.md` 条目与当前代码一致。

---

## 三、能否进入阶段 6A 及 6A 草案必写要点

**可以提交阶段 6A 采集授权单草案请用户签字**，但联网执行前须同时满足两项前置：用户正式签认 6A 授权单 + 用户明示确认十档验速规模门槛顺延。

6A 授权单草案建议写死以下要点：

1. **B1 硬停补入 `CLOCK` 终态**：将现行「任一片终态 `BLOCKED`/非预期 `CHECK`」扩为「任一片终态 `BLOCKED` / **`CLOCK`** / 非预期 `CHECK`」，确保 5C 新增的 `CLOCK_INVERSION` 停批同样触发片间硬停，且结合 N1 防止回拨叠加异常时误续跑。
2. **非英文回退仅披露（落地用户 14:50 裁决）**：写明明显非英文回退原样纳入数据库、不打回、不剔除、不设 3% 暂停复盘线；6A 两个 0–5% 探针片出口仍按片单列回退款数/字段数/占比、`NO_CURRENT_TEXT`（源媒体无文字块 vs 键缺失分列）与 `about_the_game == detailed_description` 重复率。
3. **`age_gate_any` 完整表达式与双条件守卫写死**：写明 `age_gate_any` = `details.required_age` 非 0 或 `details.adult_signal == 1` 或 `details.age_evidence` JSON 中 `content_descriptors.ids` 非空；按单片内 **distinct AppID** 计；仅当「`age_gate_any == 0` 款数 `>= 3` 且占该片 302 去重款数 `>= 20%`」两条件同时成立才暂停复盘。
4. **十档验速规模门槛顺延单列请用户确认**：写明 10 份真实归档实测为 858 款 / 14,327 请求，未达原定 5,000 款 / 25,000 请求工程校准门槛；6A 总请求上限约 12,000 次（小于已实测的 14,327 次），故申请将规模门槛顺延至后续已授权批次达标后补验，并补采 `build-series`/`audit-series`/`rebuild-series` 峰值内存；顺延确认前不锁全量 75 片排期与审计频率。
5. **把 `mode="catalog"` 第 1 片当作实网探针闸门**：此前 `mode="catalog"` 仅在离线合成账本验证，未做真实 Steam `IStoreService/GetAppList` 端到端联网。6A 授权单应写明：先独立完成目录快照 1 片并验证 `DONE` + `seal-shard` + `metrics-shard`，通过后再从该 T0 目录切片并启动两片 0–5% 探针（`2 × 1,200`）；同时报备独立纯 v2 新库起、不挂 `--s1-baseline`、不并入 S1/B5/B6/B7 试跑包。0–5% 探针出口携带 `pre_2010` 占已验型比例、`date_unknown`/`non_game` 折损、`DETAIL_UNAVAILABLE` 与未预料错误码、302 率读数。
6. **Searchlight 下游口径同步（不阻断 6A 采集，但阻断新库向 Searchlight 移交）**：两侧口径说明送签时应落地五点前提——`games` 无失败码直列须联 `gaps` 取 `HTTP_302` 原因；`tags` 对未知无行须 `LEFT JOIN games.html_status` 或 `gaps` 显式标未知；`age_gate_any` 为派生规则须联 `details.age_evidence`（`games` 视图不暴露）；`game_fts` 与 `M.locate` 存在多词短语连字符召回差（754 款样本中 `open world` 差 15 款）且 `locate` 仅查三列正文；`about == detailed` 高重复（样本 81.58%）不计双份独立证据；并注明读数分母与样本日期，不外推全量。

**是否还有阻断 6A 的证据缺口**：无技术阻断缺口。唯有一项**建议但不硬阻断的纯离线小复核**：5C 改了 `model.apply_bundle` 与 `package.parse_sidecar`，目前仅只读复核了 9 份真实侧边，**未用改后代码（`d2127c0`）对既有真实归档重跑一次 `_scratch` 临时 `build-series`/`audit-series`/`rebuild-series`〔未验证〕**；建议在 6A 签字前后顺手补跑一次（耗时约 4.5 分钟、0 联网），确认改后主路径在真实归档上零回归。

---

## 四、审核覆盖与限制

### 实际读取材料
- 求援与过程件：[request_S5C.md](file:///C:/Agent/UR/Remote%20Viewers%20Division/外审/20261223_阶段5返工独立审核_Neon/request_S5C.md)、[stage5c_code.diff](file:///C:/Agent/UR/Remote%20Viewers%20Division/外审/20261223_阶段5返工独立审核_Neon/stage5c_code.diff)（全文 1,526 行）、[Steam_阶段5C返工验收回执_20261223.md](file:///C:/Agent/UR/Remote%20Viewers%20Division/过程记录/Steam_阶段5C返工验收回执_20261223.md)、[施工回报_5C.md](file:///C:/Agent/UR/Remote%20Viewers%20Division/_scratch/阶段5C_20261223/施工回报_5C.md)、[receipt_codex_high.md](file:///C:/Agent/UR/Remote%20Viewers%20Division/外审/20261223_阶段5独立审核_Codex/receipt_codex_high.md)、[Steam_阶段5B验收回执_20261223.md](file:///C:/Agent/UR/Remote%20Viewers%20Division/过程记录/Steam_阶段5B验收回执_20261223.md)、[Steam_阶段5B现实数据形态体检报告_20261223.md](file:///C:/Agent/UR/Remote%20Viewers%20Division/过程记录/Steam_阶段5B现实数据形态体检报告_20261223.md)、[Steam_阶段4复盘裁决_20261223.md](file:///C:/Agent/UR/Remote%20Viewers%20Division/过程记录/Steam_阶段4复盘裁决_20261223.md)、[lead_unittest_5C_final.txt](file:///C:/Agent/UR/Remote%20Viewers%20Division/_scratch/阶段5C_20261223/lead_unittest_5C_final.txt)、[CURRENT_STATE.md](file:///C:/Agent/UR/Remote%20Viewers%20Division/CURRENT_STATE.md)、[_TODO.md](file:///C:/Agent/UR/Remote%20Viewers%20Division/_TODO.md)、[Steam_本机说明.md](file:///C:/Agent/UR/Remote%20Viewers%20Division/Steam_本机说明.md#L85-L124)。
- 源码与测试：[ledger.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/ledger.py)、[collect.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/collect.py)、[model.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/model.py#L1-L800)、[verify.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/verify.py)、[package.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/package.py#L600-L1380)、[plan.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/plan.py)、[batch.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/batch.py)、[report.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/report.py)、[export.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/export.py#L1-L750) 及 [export.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/export.py#L950-L1198)；[test_incremental_series.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/tests/test_incremental_series.py#L680-L800)、[test_production_collect.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/tests/test_production_collect.py#L1100-L1165) 及 diff 中全部 4 个测试文件变更。

### 未能静态验证的部分〔未验证〕
- 未执行 `git show`/`git status` 核对 `d2127c0` 提交树与 `stage5c_code.diff` 逐字节一致（已核对 diff 与当前工作树源码一致）。
- 未独立运行单测（`Ran 145 tests / OK (skipped=1)` 来自 `lead_unittest_5C_final.txt` 静态核对）；`test_full_scale_offline_benchmark`（28k 压测）按设计跳过。
- 9 份真实归档侧边解析 9/9 通过仅据 5C 验收回执记录；**改后代码对真实归档重跑 `build-series`/`audit-series`/`rebuild-series` 尚未执行**。
- `_scratch\阶段5_20261223\reality_audit\` 原始 `summary.json`/CSV 与十档验速原始 JSON 本轮未重读（沿用 Codex 回执已交叉核对读数与 5B 回执）。
- 真实联网 `mode="catalog"`、真实 NTP 回拨表现、210k 全目录与 75 片耗时/峰值内存、0–5% 大样本形态均未验证。

### 只读审核边界
全程仅调用只读文件读取，未修改任何文件、未运行任何命令或测试、未联网、未读凭据、未调用其他代理；N1–N3、N5 的最小反例均为基于当前源码的静态推导。
