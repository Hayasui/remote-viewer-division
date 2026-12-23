# 阶段 5D 收口极小离线补丁独立审核请求 · Neon high（只读）

你是独立审核人（反重力 CLI Neon high，全新会话）。只做一次只读静态审核：不改文件、不运行命令或测试、不联网、不调用其他代理。直接交付简体中文 Markdown 审核意见，先结论后要点。实跑读数只能从附件与日志静态核对，无法核对的标「未验证」。

## 背景

Remote Viewers Division 的 Steam 管线。你上一轮（2026-12-23 15:50，回执 `外审\20261223_阶段5返工独立审核_Neon\receipt_neon_high.md`）对阶段 5（5A/5B + 5C 返工）判「带说明通过」，新发现 N1 中风险与 N2–N6 低风险/测试缺口/文档残留，均非阻断，建议 6B 扩量前用极小离线补丁收口（N1 建议 6A 签字前修）。用户 2026-12-23 16:19 已：① 按你「带说明通过」签认阶段 5 整体验收；② 确认十档验速规模门槛顺延、不阻断 6A；③ 批准先派施工小助理做极小离线补丁修 N1–N6，修完再送你做独立审核；④ 确认 Searchlight 口径前提。本轮即 5D 收口补丁审核。

## 本轮提交与材料（项目根 `C:\Agent\UR\Remote Viewers Division`）

- 代码提交：`879273ab8baeff3cfb4e7937e0cf64a0c61a1d51`（`fix(stage5d): 按 Neon 复审 N1-N6 极小离线收口并补回归`；本地未推送）；基线 `3f96aaf`（代码同 `d2127c0`）；7 个文件 +782 / −36：`steam/collect.py`、`steam/ledger.py`、`steam/verify.py`、`tests/test_production_collect.py`、`tests/test_incremental_series.py`、`tests/test_plan_ingest.py`、`Steam_本机说明.md`。测试 diff 无删除行（只新增用例）。
- 后续治理/回执提交（只文档）：`4b0d931`（用户签认登记、N6 体检报告残留清理、`Searchlight下游口径同步草案_20261223.md` 草案等）、`3aaec54`（阶段 5D 验收回执）。当前 HEAD `3aaec54`，工作树干净。
- 施工回报：`_scratch\阶段5D_20261223\施工回报_5D.md`（施工自述，只作线索）；管家验收回执：`过程记录\Steam_阶段5D收口验收回执_20261223.md`；代码差异附件：`外审\20261223_阶段5D收口独立审核_Neon\stage5d_code.diff`；上一轮回执：`外审\20261223_阶段5返工独立审核_Neon\receipt_neon_high.md`；上一轮验收回执：`过程记录\Steam_阶段5C返工验收回执_20261223.md`。
- 管家独立复测：提交后干净 HEAD `4b0d931`（代码提交 `879273a`）完整默认套件 `Ran 156 tests in 215.775s / OK (skipped=1) / EXIT=0`，日志 `_scratch\阶段5D_20261223\lead_unittest_5D.txt`；156＝5C 基线 145＋新增 11；唯一 skip 为设计内 `test_full_scale_offline_benchmark`（28k 压测未验证）。施工在未提交树上实跑修前/修后回归，管家仅核回报未独立复跑修前树。

## 修了什么

- **N1**（`steam/collect.py`）：新增 `_DispatchGuard`（`threading.Lock` 同时保护 `stop` Event 与共享 `max_reserved` 高水位）。主线程在锁内「查 `stop` → 取 `started`/`started_mono` → 核验 `dispatch_floor` → 更新 `max_reserved = max(max_reserved, started)`」，出锁后再 `reserve`/`submit`；`attempt` 收到 401/403/429（`BLOCK_HTTP`）或 `BLOCK_ERRORS` 类错误（异常路径如 `CHALLENGE`/`TLS`/`CREDENTIAL`/`INTERNAL`）经 `_block_completion`→`guard.mark_block(reserved)` 在锁内置位 `stop` 再取完成时刻，并在锁外上钳到 `max(max_reserved, reserved)`；真实 `http` 与 `HTTP_*`/阻断错误码原样落盘，不再降级为 `CLOCK_INVERSION`。非阻断结果完成早于自身预留起点仍落零长度 `CLOCK_INVERSION`；F3 预置位 `INTERRUPTED`、`stop` 可单独传（无 guard）的旧调用与 v1/旧 control 路径未改；锁不跨传输调用与 SQLite。新增回归 3 个：① 并发 2、回拨 0.4 s、较早请求 429，封包验包通过且 `rate_limited=1`/`first_block_at` 保留；② 回拨使完成早于自身预留起点，`halt_reason=="BLOCKED"`、记录 `(2001,429,'HTTP_429')` 而非 `CLOCK_INVERSION`；③ 正常并发路径峰值 2、无回归。施工修前 ① 报 `REQUEST_AFTER_BLOCK`、② `'CLOCK' != 'BLOCKED'`；修后通过。
- **N2**（`steam/ledger.py`）：`worker_start` v2 `low = max(c["started"], c["last_wall"])`，`now < low` 钳位。回归 `test_5d_n2_worker_start_clamps_resume_to_last_wall` 修前 `start+48 != start+50`，修后 `started=start+50`、`metrics["resume"][0]["pause_seconds"] == 0.0`，无回拨 resume 仍记真实时刻。**残留已知（施工回报要点 1，待你判断是否接受）**：`worker_stop` 不更新 `last_wall`，真实运行中 `worker1.ended` 可比 `last_wall` 晚微秒级；若回拨恰落在二者之间，`worker_start` 只钳到 `max(started,last_wall)` 时 `pause_seconds` 仍可能为极小负数（−ε）。本轮按你字面修法收口，未扩大为 `max(workers.ended)` 或抬 `last_wall`。
- **N3**（`steam/collect.py`）：`work_batch` 下限等待改为仅 `if inflight or pending:` 时生效；无在途且 `pending==0` 直接走原收尾判断（含 sample anchor 补样分支）。回归 `test_5d_n3_rollback_after_last_job_still_finishes_done`（修前 `'TIME' != 'DONE'`，修后 `DONE`、约 0.3 s、封包验包通过）与 `test_5d_n3_pending_and_inflight_still_wait_for_dispatch_floor`（待办/在途仍遵守地板等待）。
- **N4**（测试，不改生产代码）：共新增 11 用例。`Stage5DRegressionTests` 中补：`work_batch` 同波次 `started < dispatch_floor` 跳出后地板等待再派发（两次 reserve 间隔 ≥0.9 s）；`finish` 直接拒 `finished` 早于 `started` 或批次 `started` 报 `TIME_ORDER` 且零写入；`attempt` 本地 `INTERRUPTED` 钳位（早于预留起点钳回）、非阻断 `TimeoutError` 倒序 → `CLOCK_INVERSION`、阻断类 `CHALLENGE` 保留并钳位；并发 ≥2 由 N1 三例覆盖。`MergeTests.test_5d_n4_s502_reindex_after_midrefresh_failure_rolls_back_whole_call`：可控注入使真实 `reindex` 在 `DELETE FROM game_fts` 并插入第 1 行后抛 `FTS_MID_FAIL`，实测日志含 DELETE/INSERT、`COMMIT` 0、`ROLLBACK` 1，`game_fts` 与全部业务表回滚；成功调用 `reindex_after=True` 时 `COMMIT` 恰 1、`SAVEPOINT/RELEASE` 各 2、`game_fts=3`、`locate("farm")` 命中 3 款。
- **N5**（`steam/verify.py`）：`_plan_targets` 用 `os.path.normcase(path.name)` 判重。回归 `test_5d_n5_windows_case_insensitive_targets_refused_before_first_write` 修前写出两份后 `FileExistsError`，修后写出前 `BATCH_CONFLICT` 且目录为空；不冲突的 `INC-UPDATE-GAP` 正常写出三份且字节/摘要一致。`normcase` 只在 Windows 折合。
- **N6**（文档）：`Steam_本机说明.md` 四处更新（`close-abandoned` 终态 `BLOCKED`→`CLOCK`→`CHECK`→`TIME`；`plan` 补 normcase 预检；并发阻断竞态改为加锁/高水位钳位/阻断码不降级；v2 回拨与时间顺序补 N3 等待条件、N2 钳位、阻断类保留）；体检报告残留问句由管家在 `4b0d931` 删除。
- **Searchlight 口径草案**（供参考，不是本轮代码审核对象）：`过程记录\Searchlight下游口径同步草案_20261223.md`，按你上轮第五节五点前提与 754 款只读复核起草，含可复制 SQL 模板与样本限定，待两侧记录送签。

## 请回答

1. **阶段 5D 结论**：从「通过／带说明通过／需修改后复核／阻断」选一档。N1–N6 是否已按你的回执清除？N2 微秒级残留是否可接受或需立即修？是否有新的阻断或非阻断问题（附最小输入示例与修法）？
2. **修复正确性核对**：重点看 `stage5d_code.diff` 与源码：N1 `_DispatchGuard` 锁顺序、`max_reserved` 发布/钳位、`_block_completion` 对 401/403/429 与 `BLOCK_ERRORS` 路径、非阻断倒序与 `INTERRUPTED` 行为、F3 语义是否保持、是否可能有死锁/竞态/误改事实；N3 改循环顺序是否误伤 wait/due 重试、sample anchor、catalog 或资源清理；N2 钳位；N5 normcase；新测试是否真实驱动、有无弱断言；`Steam_本机说明.md` 与实现是否一致。
3. **后续**：5D 通过后能否按既有安排落阶段 6A 采集授权单草案请用户签（用户已确认规模门槛顺延；联网仍须另签）？对 6A 草案或 Searchlight 草案有无新的必改点？还有哪些未验证项需要写明？
4. **覆盖与限制**：写明实际读到的材料、未能静态验证的部分与只读边界。

直接给结论与要点，勿复述背景。
