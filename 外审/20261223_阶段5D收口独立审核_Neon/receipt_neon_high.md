## 一、阶段 5D 审核结论

**结论：通过。**

阶段 5D（代码提交 `879273a` + 治理提交 `4b0d931`）已按上一轮回执清除 **N1–N6 全部 6 项发现**，未引入新的阻断缺陷或主路径回归，测试基线由 145 增至 156（干净 HEAD 复跑 `155 ok / 1 skipped / EXIT=0`，见日志静态核对）。**本轮不需再做 5E 返工，可直接落阶段 6A 采集授权单草案报用户签认**（联网采集仍须用户另签）。

关于两处轻微残留与 1 处极低概率新边界（均**非阻断**，可接受）：
1. **N2 残留可接受（需纠正幅度估计）**：施工回报称残留为「微秒级」，实际若 worker 1 在等待 `wait`/`due` 重试期间被 `PAUSED`，`worker1.ended` 可比 `last_wall` 晚多秒；若墙钟回拨恰落入二者之间，`worker_start` 仅钳到 `max(started, last_wall)` 仍会让 `report.metrics()["resume"][i]["pause_seconds"]` 出现负值（幅度不超过容忍窗口 5 s）。但 `verify_bundle`（[package.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/package.py#L616-L633)）不要求跨 worker 区间不重叠，`pause_overlaps`（[report.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/report.py#L155-L157)）已用 `max(0., ...)` 兜底，吞吐与验包均不受影响。不必为此重开 5D；后续若再动 `ledger.py`，在 `worker_start` 把 `max(ended)` 并入 `low` 即可彻底消除。
2. **新发现（极低风险，非阻断）——200 响应体含 `CHALLENGE` 且回拨早于自身 `reserved` 时仍走 `CLOCK_INVERSION`**：[collect.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/collect.py#L228-L233) 在 `code == 200` 后先判 `completed < reserved` 返回 `CLOCK_INVERSION`，再调 `decode()`。真实链路上 `CHALLENGE` 只在 `decode()`→`store_tags()`（[protocol.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/protocol.py#L276)）抛出，不从 `get_once()` 抛出。**最小输入**：并发在途期间墙钟回拨早于该尝试 `started`，Steam 对 `html` 返回 `HTTP 200` + `<div id="captcha">` 页面 → L229 提前返回 `CLOCK_INVERSION`，不进入 L245 的 `BLOCK_ERRORS` 分支，停批终态为 `CLOCK` 而非 `BLOCKED`。由于该路径仍以 `CLOCK`（退出码 2）立即停机且不写污染正文，不构成阻断；后续若想收口，仅需对 `code == 200` 先跑 `decode()` 或在倒序前检查 `store_tags` 的 `CHALLENGE` 异常，暂不必为之加轮次。

---

## 二、修复正确性逐条核对

### 1. N1（`_DispatchGuard` 与 `_block_completion`）——已清除
- **锁顺序与无死锁**：[collect.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/collect.py#L133-L168)、[collect.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/collect.py#L694-L709)。主线程持 `guard.lock` 仅执行 `stop.is_set()`、取 `started`/`started_mono`、只读 `L.head(db)` 核验 `dispatch_floor`、更新 `max_reserved`；工作线程持同一把锁仅执行 `stop.set()`、取 `time.time()`、读 `max_reserved`。SQLite 写入（`L.reserve`/`L.finish`）、网络传输与 `futures_wait` 全部在锁外，且工作线程永不触碰 `db`，无死锁与并发串行化问题。
- **`REQUEST_AFTER_BLOCK` 与 `scan_overlap` 数学守卫成立**：主线程若先获锁，其 `started` 必写入 `max_reserved` 之后工作线程才在锁内读 `high` 并上钳，故所有已预留尝试满足 `started <= block_finished`；工作线程若先获锁并置位 `stop`，主线程获锁后即 `break` 不再 `reserve`。延长阻断完成时刻到 `max_reserved` 不会抬高峰值并发，因为被延长的窗口内该阻断尝试本就在途，且 [package.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/package.py#L439-L441) 的 `scan_overlap` 在同一时刻先减 `ends` 再加 `starts`，端点重合不计重叠。
- **两处可接受的微观边界**：
  1. `max_reserved` 在 `L.reserve` 前发布是 F3 必需；只有极端出现「墙钟先在锁内前跳超 `deadline` 致 `reserve` 拒 `TIME`，又在毫秒内回拨至 `deadline` 内且另一在途线程恰收 429」的双跳才会令钳位值超过 `deadline`，现实中无需加锁包住 `reserve`。
  2. [collect.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/collect.py#L213) 仅查 `stop is not None and stop.is_set()`，未兜底「只传 `guard` 不传 `stop`」的调用；`work_batch`（L609/L614）同时传入同一 `guard.stop`，线上路径无影响。
- **F3、非阻断倒序与兼容路径**：预置位跳过传输并记本地钳位 `INTERRUPTED`（L213–L220）、401/403/429（L223–L227）与异常路径 `BLOCK_ERRORS`（L245–L249）保留原码不降级、非阻断倒序仍落零长度 `CLOCK_INVERSION`（L228–L230、L250–L252），旧 v1（`_reserved_start` 返回 `None`）与单线程 `work()` 均未改变。

### 2. N2（`worker_start` 钳位）——已清除
- [ledger.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/ledger.py#L1025-L1033) 在 v2 分支取 `low = max(c["started"], c["last_wall"])` 钳位 `now`，v1 分支未动，正常无回拨 `resume` 保持真实时刻。残留情况见第一节第 1 点。

### 3. N3（`work_batch` 地板等待条件）——已清除
- [collect.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/collect.py#L676-L684) 将 `now < floor` 短睡改为仅 `if inflight or pending:` 时进入。
- **边界核对**：
  - `wait`/`due` 重试任务计入 `pending >= 1`，仍等待墙钟追平地板后再进 `pick_many`，不受误伤；
  - `mode="sample"` 且 `fetch_catalog=True` 清空常规任务后，`inflight` 空且 `pending == 0` 直接进入 L717–L726 补样 `anchor_end`；补样后 `pending` 变为 1，下一轮循环重新命中 `if inflight or pending:`，不会越过地板调用 `reserve`；
  - `mode="catalog"` 在 `tail` 完成后 `inflight` 空且 `pending == 0`，直接 `DONE`；
  - `inflight` 非空而 `pending == 0` 时最多按 50 ms 轮询一次 `future.done()`（不阻塞 `harvest`），退出路径的 `drain()` 与 `executor.shutdown(wait=True)`（L735–L738）未改，无资源泄漏。

### 4. N4（11 个新增回归测试）——已清除
- 逐例核对 [test_production_collect.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/tests/test_production_collect.py#L1441-L1954)、[test_incremental_series.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/tests/test_incremental_series.py#L878-L952)、[test_plan_ingest.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/tests/test_plan_ingest.py#L1170-L1215)，全部真实驱动目标代码路径，无弱断言或删减既有断言。
- 亮点：`test_5d_n4_s502_reindex_after_midrefresh_failure_rolls_back_whole_call` 借 `index_rows` 注入故障，在 `DELETE FROM game_fts` 且写入第 1 行后中断，并用 `set_trace_callback` 验证 `COMMIT=0 / ROLLBACK=1` 与整库回滚，再测成功路径 `COMMIT=1`、`SAVEPOINT/RELEASE=2`、`locate("farm")` 命中 3 款，彻底补齐了上一轮指出的 S5-02 测试缺口。
- 两处微小测试注记（非缺陷）：① `test_5d_n1_rollback_with_concurrent_block_still_seals_and_verifies`（[test_production_collect.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/tests/test_production_collect.py#L1484-L1492)）用 `calls[0][1]` 假定 2001 先 append，不如第二例的局部 `own_entry` 稳健（在 0.5 s 间隔下实际无碍）；② `test_5d_n4_attempt_interrupted_clamp_and_exception_branch_inversion` 子例 (c)（L1941–L1953）从 `transport` 抛 `Invalid("CHALLENGE")`，覆盖的是 `except` 阻断异常分支（对应 `TLS`/`SECRET_GUARD`/`CREDENTIAL`/`INTERNAL`），未覆盖 200+HTML 经 `decode()` 的 `CHALLENGE`（见第一节第 2 点）。

### 5. N5（`_plan_targets` 大小写折合）——已清除
- [verify.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/verify.py#L6)、[verify.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/verify.py#L139-L154) 引入 `os.path.normcase(path.name)` 判重，覆盖 `_plan_command` 全部 4 条写盘分支（L259/L292/L322/L333），Windows 下冲突在第一份写盘前报 `BATCH_CONFLICT` 且不建目录、不留半成品；POSIX 不折合，符合预期。

### 6. N6（文档同步与体检报告残留）——已清除
- [Steam_阶段5B现实数据形态体检报告_20261223.md](file:///C:/Agent/UR/Remote%20Viewers%20Division/过程记录/Steam_阶段5B现实数据形态体检报告_20261223.md#L130) 矛盾问句已删除。
- [Steam_本机说明.md](file:///C:/Agent/UR/Remote%20Viewers%20Division/Steam_本机说明.md#L100)、[L103](file:///C:/Agent/UR/Remote%20Viewers%20Division/Steam_本机说明.md#L103)、[L120](file:///C:/Agent/UR/Remote%20Viewers%20Division/Steam_本机说明.md#L120)、[L123](file:///C:/Agent/UR/Remote%20Viewers%20Division/Steam_本机说明.md#L123) 四处说明均已同步，与当前实现基本一致；仅 L123「使 `report.metrics` 的 `resume[].pause_seconds` 不为负」未注明 N2 残留例外（worker 停批晚于 `last_wall` 时仍可小幅为负），L120 对 200+HTML `CHALLENGE` 与 `started` 窗口检查时机措辞略偏理想，均属微瑕，不构成文档误导。

---

## 三、后续建议（阶段 6A 草案与 Searchlight 草案）

### 1. 阶段 6A 采集授权单草案
**可以按既有安排起草并报用户签认**（十档验速规模门槛顺延已由用户确认；联网执行仍须用户另签授权单）。6A 草案沿用上一轮回执第三节 6 条要点即可（尤其 B1 硬停补入 `CLOCK`、非英文回退仅披露不设 3% 暂停线、`age_gate_any` 完整表达式与双条件守卫、第 1 片 `mode="catalog"` 独立通关后再启两片 0–5% 探针、独立纯 v2 新库起）。**本轮无新增 6A 必改点。**

需在 6A 草案或附注里继续标明的**未验证项**：
- 28k 全量离线压测（`test_full_scale_offline_benchmark` 按设计跳过）与 `build-series`/`audit-series`/`rebuild-series` 峰值内存；
- 真实联网 `mode="catalog"`（`IStoreService/GetAppList` 分页与 `tail` 收尾）端到端行为；
- 真实 4 路并发下的 NTP 步进/回拨与真实阻断响应分布；
- 5D 改后代码未对 10 份历史真实归档重跑 `build-series`/`audit-series`/`rebuild-series`（5C 改后代码已在 15:55 重跑通过，5D 未改 `model.py`/`package.py`/`export.py`，风险极低，仍如实标明即可）。

### 2. Searchlight 下游口径同步草案（参考复核，不阻断 6A 采集）
[Searchlight下游口径同步草案_20261223.md](file:///C:/Agent/UR/Remote%20Viewers%20Division/过程记录/Searchlight下游口径同步草案_20261223.md) 整体准确，落地了上一轮五点前提与 14:50 非英文裁决，但在**两侧正式签认前建议修订两处 SQL/口径细节**：
1. **`html_status` 取值与「未知标签」SQL 模板**（[第 20 行](file:///C:/Agent/UR/Remote%20Viewers%20Division/过程记录/Searchlight下游口径同步草案_20261223.md#L20)、[第 29–33 行](file:///C:/Agent/UR/Remote%20Viewers%20Division/过程记录/Searchlight下游口径同步草案_20261223.md#L29-L33)）：`games` 视图对 `stage_status` 做的是 `LEFT JOIN`（[model.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/model.py#L124)），[export.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/export.py#L72) 注明 `html_status`「空为无记录」，中断分片下还可为 `NOT_STARTED`，并非只有 `OK`/`RETRY`。第二段 SQL 用内联 `JOIN gaps` 会漏掉 `html_status IS NULL` 的游戏；建议改 `LEFT JOIN gaps p ON ...`，条件写 `WHERE (g.html_status IS NULL OR g.html_status != 'OK') AND NOT EXISTS (SELECT 1 FROM tags t WHERE t.appid = g.appid AND t.active = 1)`，并补一句提示：跨批先成功、后 302 的游戏会同时满足 `html_status='RETRY'` 且 `tags` 保留历史 `active=1` 标签。
2. **`age_gate_any` SQL 模板的基表口径**（[第 62–68 行](file:///C:/Agent/UR/Remote%20Viewers%20Division/过程记录/Searchlight下游口径同步草案_20261223.md#L62-L68)）：模板查的是 `default_games`（已过滤 `software_suspect=1`），但注释写「已准入游戏」。建议在注释写清「日常口径查 `default_games`（不含 `software_suspect=1`）；若按 RVD B1 守卫全量复算须改查 `games` 或 `details`」。

---

## 四、覆盖与限制

### 实际读取材料
- 求援与回执：[request_S5D.md](file:///C:/Agent/UR/Remote%20Viewers%20Division/外审/20261223_阶段5D收口独立审核_Neon/request_S5D.md)、[stage5d_code.diff](file:///C:/Agent/UR/Remote%20Viewers%20Division/外审/20261223_阶段5D收口独立审核_Neon/stage5d_code.diff)（全文 990 行）、[Steam_阶段5D收口验收回执_20261223.md](file:///C:/Agent/UR/Remote%20Viewers%20Division/过程记录/Steam_阶段5D收口验收回执_20261223.md)、[施工回报_5D.md](file:///C:/Agent/UR/Remote%20Viewers%20Division/_scratch/阶段5D_20261223/施工回报_5D.md)、[receipt_neon_high.md](file:///C:/Agent/UR/Remote%20Viewers%20Division/外审/20261223_阶段5返工独立审核_Neon/receipt_neon_high.md)、[lead_unittest_5D.txt](file:///C:/Agent/UR/Remote%20Viewers%20Division/_scratch/阶段5D_20261223/lead_unittest_5D.txt)、[Searchlight下游口径同步草案_20261223.md](file:///C:/Agent/UR/Remote%20Viewers%20Division/过程记录/Searchlight下游口径同步草案_20261223.md)、[Steam_阶段5B现实数据形态体检报告_20261223.md](file:///C:/Agent/UR/Remote%20Viewers%20Division/过程记录/Steam_阶段5B现实数据形态体检报告_20261223.md#L110-L147)、[Steam_本机说明.md](file:///C:/Agent/UR/Remote%20Viewers%20Division/Steam_本机说明.md#L90-L124)。
- 源码核对：[collect.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/collect.py#L1-L800)、[ledger.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/ledger.py#L1-L120) / [L290-L370](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/ledger.py#L290-L370) / [L700-L1093](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/ledger.py#L700-L1093)、[verify.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/verify.py#L1-L350)、[package.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/package.py#L1-L160) / [L360-L860](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/package.py#L360-L860)、[protocol.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/protocol.py#L1-L302)、[report.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/report.py#L1-L416)、[model.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/model.py#L1-L160) / [L740-L810](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/model.py#L740-L810)、[export.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/export.py#L1-L160)。

### 未能静态验证的部分〔未验证〕
- 未运行 `git show` / `git status` 校验提交 `879273a` / `4b0d931` / `3aaec54` 的工作树与对象哈希（已核对 `stage5d_code.diff` 与当前工作树源码一致）。
- 未独立执行单测；`Ran 156 tests in 215.775s / OK (skipped=1)` 系静态核对 [lead_unittest_5D.txt](file:///C:/Agent/UR/Remote%20Viewers%20Division/_scratch/阶段5D_20261223/lead_unittest_5D.txt) 得出，修前失败结果系核对施工回报文字记录得出，管家未复跑修前树。
- 28k 重型离线压测按设计跳过；未在 5D 改后代码上重跑真实归档 `build-series`/`audit-series`/`rebuild-series`；无真实联网、无真实 NTP 回拨与 4 路真实并发阻断实测。

### 只读边界
全程仅调用只读文件读取，未修改任何文件、未运行任何命令或测试、未联网、未读凭据、未调用其他代理。
