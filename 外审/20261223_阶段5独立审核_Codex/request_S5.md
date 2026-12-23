# 阶段 5 独立审核求援件 · Codex CLI gpt-6.3-astra · high · 2026-12-23

> 审核方：Codex CLI `gpt-6.3-astra`，思维强度 `high`（用户 2026-12-23 14:10 指定，替代本轮 Neon 外审），只读审阅，不改文件、不运行命令、不联网、不输出结案判词。按 `review_v1` schema 返回 JSON：schema_version=`codex-review-result/v1`、verdict（pass / pass_with_notes / changes_required / inconclusive）、summary≤600字、findings、coverage、open_questions。结论先行；每条发现给文件与行号；拿不准标〔待核〕。

## 一、背景与审核对象

项目 `C:\Agent\UR\Remote Viewers Division`（工作区根 `C:\Agent\UR`）。用户 2026-12-23 复盘裁决已采纳 Neon 建议并登记于 `过程记录\Steam_阶段4复盘裁决_20261223.md`：A1 维持匿名无 Cookie；B1 做法 3 改进版三档门禁（302 单列覆盖率监控 + 极端硬顶 + 离线无成人信号守卫，阶段 6 才生效）；C1 阶段 5/6 暂不做脱敏跳转类别；D1 3+1 档静态阶梯 + 独立纯 v2 新库起。阶段 1–4 已验收。阶段 5 纯离线，由施工小助理 `three-seven/deepseek-v4.1-flash` high 施工、管家小助理独立验收提交；本轮按用户 14:10 指令由 Codex CLI 做阶段 5 独立审核（此前 11:21 用户要求 Neon 外审前先停，故尚无 Neon 阶段 5 审核）。

- **基线与提交**：阶段 4 后治理基线 `4678480`（代码等价阶段 2 封板 `887aaff`）→ 阶段 5A 代码 `4d2a157`（本地）→ 治理 `aae550f`/`14b6fd3`/`6905876` → 阶段 5B 代码 `c5fec6f`（本地）→ 验收回执等 `042843a`（当前 HEAD，工作树干净；均未推送）。请直接读当前工作树文件（HEAD `042843a`，代码与 `c5fec6f` 相同），可用 `git diff 4678480 c5fec6f -- steam tests` 查看阶段 5 全部代码/测试净差异。
- **审核文件范围**：`steam/` 全部（重点：`model.py`、`export.py`、`verify.py`、`plan.py`、`report.py`、`ledger.py`、`batch.py`、`collect.py`、`package.py`、`protocol.py`、`__init__.py`）；`tests/` 全部（重点 `test_incremental_series.py`、`test_plan_ingest.py`、`test_production_collect.py`、`test_scale_offline.py`、`test_sharded_archive.py`、`test_collection.py`）；`Steam_本机说明.md`；阶段 5 回执与证据。

## 二、阶段 5 实际改动（请逐项独立核对，不采信自述）

**阶段 5A（`4d2a157`，11 文件 +837/−52）**
1. F7b：`steam/model.py` 的 `apply_bundle` 将 `register` + 同片全部 `apply` 合为一个外层事务，每条观察用 `SAVEPOINT apply_observation`（独立 `apply` 保持原 `with db:` 逐条提交）；`steam/export.py` `_check_texts` 按 `(appid,batch_id,seq)` 分组每 detail 只读解一次，`requests` 先 count 再流式不 `fetchall()`，`build_series` 在 `prepare_series` 后、`audit_series` 前关闭首套 v2 `BundleReader`（`_S1Baseline` 不关）；`steam/verify.py` 新增 `read_archive_list` 与 `--archive-list`（与 `--archive` 互斥、相对路径按清单目录、忽略空行/`#` 整行注释），series 命令单档可用 `--archive-sha` 显式摘要。
2. F9：`steam/plan.py` `IncrementalPlan.shards`，`plan_incremental(..., cohort=None, shard_size=None)` 按 update/rescan/new 各自切片，子计划标准 `rv-steam-plan-1` `kind=mode=incremental`、`batch_id=<base>-<cohort>-<NNN>`、ordinal 从 1 起；缺省逐字节保持旧合并计划；非法 `COHORT`/`SHARD_SIZE`；`verify.py plan --db` 透传并输出 `shards`。
3. D3/D4/F10.4：`verify.py` `_close_abandoned` 的 `settled` 移到 `L.restore` 后取最新 `latest["last_wall"]/deadline`；`report.py` `residual_system_jobs` 判据 `final is None or final["stage"]=="catalog" or final_error not in L.ITEM_ERRORS`；`report.py` 新增只读键 `non_302_item_failure_ratio = (item_failed - html_302)/lanes.store.attempts`（旧键公式不变）；`ledger.py` 新增 `CLOCK_TOLERANCE=5.0`：仅 v2 账本墙钟回拨 >5s 或单调钟倒走才 `CLOCK`，剩余窗口由单调钟 `window_s-(mono-mono0)` 控制，v1 S1-local 保持原 1ms 严格行为（保既有测试）；`open_v2_archive` 无显式摘要且无 `.sha256` 侧边拒收 `ARCHIVE_DIGEST`，坏侧边 `DETACHED_HASH`；多档配单个 `--archive-sha` 报 `ARCHIVE_ARGS`。
4. 新增 11 项离线回归，默认套件 110→121；管家在干净 HEAD `4d2a157` 复跑 `Ran 121 tests / OK (skipped=1) / EXIT=0`。

**阶段 5B（`c5fec6f`，9 文件 +814/−7）**
1. 0 样本纯目录快照批：`steam/batch.py` `MODES` 增 `"catalog"`，强制 `fetch_catalog=true`、`include_anchors=false`、`plan_path/plan_sha256=null`（违反 `CONFIG_CATALOG`）；`collect.load_plan` 对 catalog 走无计划路径；`package._v2_config` 允许 catalog 无计划，`_validate_v2_jobs` 增 catalog 分支（有样本行 `COHORT`、非目录 job `MISSING_OR_EXTRA_JOB`）；无计划/无 sample/无业务 job，仅目录页→尾页自然 `DONE`；可与正常 v2 分片按时间序 `build/audit/rebuild-series` 兼容。
2. 静态阶梯切片：`steam/plan.py` `parse_ladder`、`plan_ladder_shards(catalog_ids, ladder, *, batch_prefix="ladder")`：精确有理数 `ceil(N×upper_fraction)` 分带，每带按自身 `appids_per_shard` 切片，标准 `rv-steam-plan-1` `kind=mode="shard"`、全局唯一 `batch_id="<prefix>-<NNN>"`、`ladder_index/ladder_band_total/ladder_upper_fraction` 等；`verify.py plan --catalog --ladder "..."` 输出 `kind="ladder-shards"`+`plans`；错误码 `LADDER_FORMAT/FRACTION/SIZE/CONFLICT`；旧 `--shard-size` 路径不变。
3. `steam/protocol.py` 仅重写 `StorePage` 文档注释为实际行为（不滤可见性、`+` 无特殊排除、仅 `popular_tags` div 内 `<a class="app_tag">`、最多前 20 个非空），解析逻辑未改。
4. 新增 11 项（共 132 项），管家在干净 HEAD `c5fec6f` 独立复跑 `Ran 132 tests in 203.969s / OK (skipped=1) / EXIT=0`（日志 `_scratch\阶段5_20261223\lead_unittest_5B.txt`）。`Steam_本机说明.md` 已补记上述新约定。

## 三、请重点独立核查（找真缺陷，不凑风格意见）

1. **正确性与回归**：`apply_bundle` 单事务 + SAVEPOINT 在异常/重放/部分已存在观察/`reindex_after` 下是否保持原语义与原子回滚；`_check_texts` 分组查询与 `P.details` 解析是否正确处理同一 detail 三字段、以及流式游标内访问 bundle 的并发安全；`build_series` 关闭 v2 读者后 `audit_series`/`rebuild_series`/`_S1Baseline` 语义是否不变；`ledger.left/check_limits` 改为单调钟主导后，**是否仍严格受 `valid_until` 截短的 `window_s`/`deadline` 约束**、墙钟前跳/回拨与 `reserve_seconds`/v1 兼容是否正确；`open_v2_archive` 强摘要/`--archive-list`/单档 `--archive-sha` 是否误伤既有合法调用；`plan_incremental --shard-size/--cohort` 的互斥/并集/ordinal/batch_id/旧缺省输出是否完全兼容、`--gap-filter` 与 `retry_gap` 交互；`plan_ladder_shards` 的精确分位取整、最后=1、空段/边界/重复目录、每片能否真被 `collect.load_plan`/`seal_shard` 接受；`report` 新键与 D4 判据；`residual_system_jobs` 改动是否影响既有指标语义。
2. **`mode="catalog"` 是否安全且最小**：配置约束是否足够（不会借 catalog 绕过计划/样本；是否允许不该有的 `fetch_catalog` 缺失/凭据路径/空库；`begin_batch(require_plan=True)` 与 `check_credentials=True` 在真实 `collect.py --config start` 下行为是否合理）；`verify_bundle`/`metrics-shard`/`report.metrics`/目录投影/`registry`/`catalog_present`/`catalog_batch_id`/别名是否只按预期来源产生；与既有 `sample/shard/incremental/retry_gap/bench` 是否互不破坏；测试是否真正覆盖而非自证。
3. **测试与文档**：新增回归是否可能被 mock/stub 掩盖真缺陷（如 patch `worktree_head` 仅测试内是否越界、patch `apply`/`BundleReader.body` 的断言是否可靠）；`Steam_本机说明.md` 新增描述是否与实际代码一致；还有没有阶段 5 应写而未写的说明/风险。
4. **证据与验收结论是否站得住**：请核以下文件与读数是否自洽、是否被夸大：
   - `过程记录\Steam_阶段5A验收回执_20261223.md`、`过程记录\Steam_阶段5B验收回执_20261223.md`；
   - `过程记录\Steam_阶段5B现实数据形态体检报告_20261223.md`（6 项体检；注意 **第④项标红：明显非英文回退全库 10/754=1.33% 未过 3%，但高段 B7 s3 5/121=4.13% >3%**；9 条 `NO_CURRENT_TEXT` 为源媒体无文字；第③项 302 实际为 57 尝试/46 不同 AppID，非派工单混合口径 51）；`_scratch\阶段5_20261223\reality_audit\summary.json` 与 CSV 可只读参考（不要改）；
   - `过程记录\附件_阶段5B十档验速_results_20261223.json`：10 份真实归档（S1 baseline + 9 份 v2）build 113.226s / audit 60.906s / rebuild 102.125s，`byte_identical=true`、17 表一致，但只有 858 款/14,327 请求，**未达**原定 ≥5,000 款/≥25,000 请求规模门槛〔待核〕；本次为管家实跑。
   - `过程记录\极小验证_旧脚本Cookie_回执_20261223.md` 与 `极小验证授权单_20261223.md`：旧脚本匿名 Cookie 6 个 302 两臂 0 标签、对照成功，已放弃搬入、维持 A1。
   - 请判断：阶段 5 验收是否成立？可否凭此进入阶段 6A 授权单起草（仍待用户签）？4.13% 标红项、10 档规模不足、真实 `mode="catalog"` 联网未验、真实 210k 全量未验等应算阻断、带说明通过、还是待用户业务裁决？若判 `changes_required`，请给可复现最小输入与精确改法。不替用户做业务阈值（3% 暂停线等）的最终决定，但可给工程建议。

## 四、只读边界

只读本项目文件与上述证据；可读 `_工作台\_tmp\consult_20261223_01\receipt.md`、`_工作台\_tmp\consult_20261223_02\receipt.md` 与 `过程记录\参考_Neon*.md` 作规划背景；不要读取/转述任何凭据（不读 `Steam API Key.txt`）；不要运行命令、改文件、联网；不要查看研究内容（本项目无问卷/访谈数据）。输出仅按 `review_v1` JSON 字段，不写额外叙述；拿不准标〔待核〕并放 `open_questions`。
