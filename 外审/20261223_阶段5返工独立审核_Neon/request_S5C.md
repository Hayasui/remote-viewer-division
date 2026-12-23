# 阶段 5（5A/5B 施工 + 5C 返工）独立审核请求 · Neon high（只读）

你是独立审核人（反重力 CLI Neon high，全新会话）。只做一次只读静态审核：不改文件、不运行命令或测试、不联网、不调用其他代理。直接交付简体中文 Markdown 审核意见，先结论后要点。实跑读数只能从附件与日志静态核对，无法核对的标「未验证」。

## 背景

Remote Viewers Division 的 Steam 管线。阶段 5（全量前离线规模化改造：F7b 事务与性能、F9 增量切片、D10 目录快照 0 样本批、D1 静态阶梯、10 片真实归档验速、6 项纯离线现实体检）由施工小助理（`three-seven/deepseek-v4.1-flash` high）完成 5A（`4d2a157`）与 5B（`c5fec6f`），管家独立复测 132 项通过 131、设计内 skip 1。按用户 2026-12-23 14:10 临时指示改由 Codex CLI `gpt-6.3-astra` high 做阶段 5 独立审核，2026-12-23 14:16 判 `changes_required`：阻断 S5-01..S5-04、非阻断 S5-05..S5-07（回执见 `外审\20261223_阶段5独立审核_Codex\receipt_codex_high.md`）。反重力 CLI 已恢复（用户最新指示），用户 2026-12-23 14:40 指示 5C 返工，返工完成后按既有预授权恢复正常由反重力 CLI Neon high 独立复审。本轮 Codex 审核仅作回执留档。

## 本轮返工与提交（只读材料见下）

- 代码提交：`d2127c0d142e9c57d70b98b4ae9b93ebfd580046`（`fix(stage5c): 按 Codex 阶段5审核修 S5-01..S5-06 并补离线回归`；本地 commit，未推送）；基线 `8aa5f76`（代码本体 `c5fec6f`）；11 个已跟踪文件 +1084 / −51（`steam\ledger.py`、`collect.py`、`model.py`、`plan.py`、`verify.py`、`package.py`；`tests\test_production_collect.py`、`test_incremental_series.py`、`test_plan_ingest.py`、`test_scale_offline.py`；`Steam_本机说明.md`）。其后治理/回执提交只改 `.gitignore`、`AGENTS.md`、`CURRENT_STATE.md`、`_TODO.md` 与 `过程记录\*.md`。
- 改前备份：`C:\Agent\UR\_工作台\_tmp\backup_阶段5C_20261223\`；施工回报：`_scratch\阶段5C_20261223\施工回报_5C.md`（施工自述，只作线索）；管家验收回执：`过程记录\Steam_阶段5C返工验收回执_20261223.md`；代码差异附件：`外审\20261223_阶段5返工独立审核_Neon\stage5c_code.diff`。
- 管家独立复测：提交后干净 HEAD 两次完整默认套件均为 `Ran 145 tests / OK (skipped=1) / EXIT=0`（日志 `_scratch\阶段5C_20261223\lead_unittest_5C.txt`、`lead_unittest_5C_final.txt`；145＝基线 132＋新增 13；唯一 skip 为设计内 `test_full_scale_offline_benchmark`，需 `RV_RUN_SCALE_OFFLINE=1`，28k 压测未验证）。测试 diff 删除的既有行只有回执点名的 `test_production_collect.py` 旧前跳预期两行断言与注释（回执定位 1136-1142），其余既有断言未改。
- 管家另只读复核：`_scratch\阶段5_20261223\speed10\archives.txt` 的 9 份 v2 真实归档侧边摘要经新 `parse_sidecar` 解析 9/9 通过（S1 v1 基线不适用侧边）；真实归档未用改后代码重跑 build/audit/rebuild〔未验证〕。

## 修了什么（对应原回执）

- **S5-01**：`ledger.left`/`check_limits` v2 统一 `min(deadline-wall, window_s-(mono-mono0))`，保留 5 秒回拨容忍；调度、预留、`get_once` 发送前检查与硬定时器同口径。新增回归 `test_s5_01_valid_until_truncates_window_and_send_precheck_refuses`、`test_s5_01_forward_wall_jump_crossing_reserve_and_deadline_blocks_reserve`；既有 `test_f10_4_v2_clock_tolerance_and_monotonic_window` 仅按回执修正旧前跳预期。施工修前失败记录：截短窗口旧 left 85.0 应 40.0、check_limits 返回 None；前跳跨 reserve 旧 left 47.0 应 27.0；旧前跳预期 `None != 'TIME'`；修后三例通过。
- **S5-02**：`model.apply_bundle` 进入 `with db:` 后、`register` 前显式 `BEGIN IMMEDIATE` 开最外层事务（已登记路径 `register` 只读），全部观察嵌套 `SAVEPOINT` 与 `reindex_after` 的 FTS 刷新纳入同一外层事务；失败整次回滚，先前已提交内容既不回退也不污染；独立 `apply`/`reindex` 语义未动。取回执允许的较严语义「整次调用含索引刷新原子化」。新增回归 `test_s5_02_registered_partial_replay_failure_rolls_back_whole_shard`（真实 SQLite 触发器令第三条观察失败）、`test_s5_02_reindex_refresh_is_inside_the_whole_call_transaction`。施工修前：失败后残留 900132 行、刷新失败 batches=1；修后整片回滚、刷新失败全表 0。
- **S5-03**：`ledger.valid_catalog_job`/`require_catalog_only`：`sample` 为空、全部 `jobs` 必须 `cohort='catalog'`、`stage='catalog'`、`arg∈{page,tail}`、AppID 非负整数；`collect.run_batch` 在独占锁内配置核验后、`restore`/`worker_start`/首次调度前对 `mode=='catalog'` 调用；`ledger.reserve` 改按 `jobs` 表按 id 重读权威行（不信调用方 job 视图），catalog 模式下再验 `valid_catalog_job`，不合法抛 `MISSING_OR_EXTRA_JOB` 且不写 attempts/lane_state/last_wall。新增 `test_s5_03_polluted_catalog_ledger_refused_before_any_transport_call`（6 污染子情形：COHORT / MISSING_OR_EXTRA_JOB，transport calls=[]，账本原样）、`test_s5_03_reserve_rechecks_catalog_task_stage_cohort_and_arg`。施工修前均未拒跑并触达 transport；修后通过。
- **S5-04**：`ledger.dispatch_floor(control, worker_started)=max(批次 started, last_wall 高水位, worker.started)`；`reserve` v2 更新 `last_wall=max(last_wall, now)` 只升不降，要求 `now >= floor` 否则 `CLOCK` 不写行；`work_batch` 墙钟低于下限时短暂等待不预留、同波次每次 reserve 前复检；`worker_start` 不早于批次起点；`worker_stop` 的 ended/stopped 钳位到不低于 worker 起点、批次起点与 `last_wall`。在途完成早于自身 `started`：`collect.attempt` 丢弃 body/result/wire，按预留起点落零长度异常记录 `error='CLOCK_INVERSION'`（`http=None`、无 artifact/bytes/sha256，finished=started→`started<=finished`），任务回 `wait`（try 2 时 `failed`），`halt_reason` 以 `CLOCK` 停批（`BLOCKED` 优先级仍在前）；本地 `INTERRUPTED` 只钳位不丢弃；`finish` 对 v2 其它倒序事件拒 `TIME_ORDER` 不写任何记录。新增 `test_s5_04_rollback_full_chain_reserve_finish_worker_stop_close_seal`、`test_s5_04_inflight_completion_earlier_than_start_is_abnormal_clock_stop`、`test_s5_04_close_abandoned_settles_after_rollback_and_seals`（第三个修前即通过，保留为整链覆盖）。**取舍待你复核**：派发下限含 `last_wall` 高水位，比原回执字面「批次/worker 起点」更严——施工方理由：仅按两起点时，前一条已记录 `finished` 晚于回拨后墙钟再派发，会使并发 1 的墙钟区间重叠，`verify_bundle` 的 `scan_overlap` 报 `CONCURRENCY_EXCEEDED`，仍产生不可验包记录；`left`/`check_limits` 的 5 秒容忍判定未变。
- **S5-05**：`plan.plan_incremental` 生成完全部计划后统一校验合并计划、全部子计划与 `retry_gap` 的 `batch_id` 两两唯一，冲突抛 `BATCH_CONFLICT` 且不返回计划；`verify.py` 新增 `_plan_targets`/`_write_plans`，对 incremental、ladder、bench、full-shards 四条写盘分支全部先预检目标（重名 `BATCH_CONFLICT`、任一已存在 `PLAN_EXISTS`）后才逐份写，不留第一份。新增 `test_s5_05_sliced_incremental_plan_and_retry_gap_batch_ids_are_unique`、`test_s5_05_cli_preflights_all_targets_before_writing_any_plan`。
- **S5-06**：`package.sidecar_bytes`/`parse_sidecar` 统一写读约定：`<64 位小写 hex>`＋恰好两空格＋完整文件名，可选一个结尾 LF，文件名内部空格保留；非 UTF-8、CRLF、多余换行、摘要/分隔/空名/文件名不符统一 `DETACHED_HASH`；缺失侧边仍 `ARCHIVE_DIGEST`；`verify.open_v2_archive` 改用之。写端对无空格文件名的输出与旧格式逐字节一致。新增回归分别覆盖含空格文件名的 `seal-shard`/`metrics-shard`/`archive-list` 往返与 9 个畸形侧例子例。
- **S5-07**：已订正 `过程记录\Steam_阶段5B现实数据形态体检报告_20261223.md`、`Steam_阶段5B验收回执_20261223.md`、`Steam_阶段4复盘裁决_20261223.md` 的 302 口径与守卫表述：全历史 57 次尝试、49 条批次×AppID 明细（B6-C 3 款与 S1 重复列示）、46 个全历史去重 AppID；仅按 `adult_signal` 时低/中段 2/6=33.33%、B7 s1 单片 2/3≈66.67%，比例超 20% 但款数仅 2 不足 `>=3`，删除「会触发正式暂停守卫」类表述，明确正式单片守卫需「款数 `>=3` 且占比 `>=20%`」双条件同时成立；`age_gate_any` 定义补全含 `content_descriptors`、按 distinct AppID 计。原始 `_scratch` 体检产物未改。
- **文档同步**：`Steam_本机说明.md` 已更新 v2 剩余时间与证据时间顺序、catalog 恢复预检、`apply_bundle` 原子边界、plan 批号唯一与写盘预检、侧边摘要格式约定。

## 用户已裁决与仍待决

- **非英文回退（用户 2026-12-23 约 14:50 口头裁决）**：明显非英文回退文本原样纳入数据库，不因语种打回、不剔除、不据此停批；体检的 3% 停止阈值不升级为阶段 6A 暂停复盘线，仅保留为每片描述性读数与披露项（款数、字段数、占比；`NO_CURRENT_TEXT` 照旧分列）。理由：面向特定地区受众开发的游戏合法存在。已写入 `_TODO.md`、体检报告与 5B 回执。
- **十档验速规模门槛**：原定「10 片真实 ZIP ≥5,000 款 / ≥25,000 请求全路径验速」，实际 10 份真实归档为 858 款 / 14,327 请求（旧批授权关闭，无新采集），build 113.226s / audit 60.906s / rebuild 102.125s、`byte_identical=true`。是否按「顺延到后续已授权批次补验、不阻断 6A」处理**尚未获用户确认**；管家已向用户说明该门槛出自工程规划校准项（阶段 5 任务条目与 2026-12-23 第 5 节咨询回执），非业务口径也不是 6A 硬阻断，6A 仅目录快照 1 片＋0–5% 探针 2 片（上限约 12,000 次），小于已实测的 14,327 次。阶段 6A 授权单未落档、联网未授权，S1-local/B5/B6/B7 授权已关闭未重跑。

## 请回答

1. **阶段 5 结论**：从「通过／带说明通过／需修改后复核／阻断」选一档。5C 是否已清除 Codex 回执 S5-01..S5-07？是否存在新的阻断或非阻断问题？若认为有，请附最小输入示例与可落地修法。
2. **修复正确性核对**：逐条看 `stage5c_code.diff` 与源码，重点：S5-01 公式与所有调用点是否统一（调度、预留、发送前检查、硬定时器）；S5-02 外层事务/`SAVEPOINT`/`reindex_after`（`reindex(db)` 自身 `with db:` 在外层事务中的提交语义是否真的保持整次原子）；S5-03 恢复与 `reserve` 双防线是否有漏洞或误伤合法 catalog 任务；S5-04 含 `last_wall` 的派发下限、`CLOCK_INVERSION` 零长度记录、`TIME_ORDER`、`halt_reason` 优先级、`attempt` 各路径与 v1 旧路径是否安全；S5-05 批号唯一与写前预检覆盖是否完备；S5-06 严格解析是否与既有真实侧边格式兼容；`Steam_本机说明.md` 与代码是否一致。测试是否足以证明，有无弱断言或未覆盖分支。
3. **能否进入 6A**：若阶段 5 通过，阶段 6A 采集授权单草案是否可提交用户签字（联网仍须另签）？对 6A 草案的必写要点有何补充：非英文回退仅披露、`age_gate_any` 完整定义与双条件守卫、十档规模门槛顺延（若用户同意）、Searchlight 下游口径（`games.html_status`/`gaps` 联查、`age_gate_any` 为派生规则、`open world` 连字符召回差）。还有哪些证据缺口会阻断 6A？
4. **覆盖与限制**：写明你实际读到的材料、未能静态验证的部分，以及只读审核的边界。

直接给结论与要点，勿复述背景。
