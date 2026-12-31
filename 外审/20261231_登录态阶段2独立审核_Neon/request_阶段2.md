# 阶段审核请求 · 登录态补采阶段 2 离线代码改造 · Neon high（只读独立审核）

你是独立审核人（反重力 CLI Neon high，全新会话）。只做一次**只读**代码审核：不改任何文件、不运行命令或测试、不联网、不调用其他代理。直接交付简体中文 Markdown，先结论后要点。实跑读数只能从附件与日志静态核对，你无法核对的标「未验证」。审核结论请按项目既有口径（通过／带说明通过／需返工等）明确给出，并把问题分为「阻断（必须返工）」「必改（修订回执/说明或小修后可结项）」「应改/建议」。

## 一、背景与授权

- 项目：Remote Viewers Division，Steam 数据管线。用户 2026-12-31 09:27 签认《Steam 登录态补采改造规格》v1，09:36 点名你做规划审核；你判「修改规格后再施工（5 阻断、4 应改）」。管家据此出修订稿 v2，用户 2026-12-31 10:01 签认 v2 并授权阶段 2 离线代码改造（纯本机、无联网、无真实登录态），点名内部施工子代理 `executor-login-retry`（three-seven / kimi-k3.2-flash，默认档）。
- 施工已完成，最终 HEAD `0057341fc2b3c6ae0568eaaadfb5a487caa3ab13`，工作树干净；6 个本地提交（`341ace2`→`fd4a239`→`baa8954`→`bfefd0e`→`e4679f7`→`0057341`，均在 af09cbd 之后，未推送）。管家已在同 HEAD 独立复跑并写《阶段 2 验收记录》（附件 3）。
- 这是**阶段 3 独立代码审核**，按项目规程与预授权发起；不是阶段 4 联网授权，也不是最终发布。
- 阶段 2 全程纯离线：未访问 Steam/GCS、未调 gcloud、未使用真实 Cookie 或登录态；真实联网路径、真实 `cred check`、真实 InPrivate 登录导出、线上恢复率均标「未验证」留阶段 4。

## 二、主审材料

1. **签认生效的规格 v2**：附件 `attachment_spec_v2_signed.md`（也是 `过程记录\Steam_登录态补采改造规格_签认稿v2_20261231.md`）——你的施工前审核意见已逐项吸收。
2. **代码差异**：附件 `diff_af09cbd_0057341.patch`（`git diff af09cbd..0057341`，约 240 KB，15 个已跟踪文件：`steam/` 11 个 `.py` + `tests/` 4 个 `test_*.py`）。
3. **完工时源码**：工作区 `C:\Agent\UR\Remote Viewers Division\steam\*.py` 与 `tests\*.py` 当前即 HEAD `0057341`，可直接只读打开查看完整上下文（重点：`steam/collect.py` 尾部 b0.2 协议与 DPAPI 凭据段、`steam/ledger.py`、`steam/package.py`、`steam/protocol.py`、`steam/plan.py`、`steam/export.py`、`steam/report.py`、`steam/verify.py`、`steam/batch.py`、`steam/model.py`、`steam/__init__.py`；测试 `tests/test_scale_offline.py`、`test_production_collect.py`、`test_plan_ingest.py`、`test_sharded_archive.py`）。
4. **验收记录（主审依据之一）**：附件 `attachment_stage2_acceptance.md`（`过程记录\Steam_登录态补采阶段2验收记录_20261231.md`）。
5. **施工方回报（线索，不替代代码）**：附件 `attachment_stage2_builder_report.md`（`_scratch\7a_20261231\施工回报_阶段2离线改造_20261231.md`，详细列实现细则、运行读数、未覆盖项、请审核确认点）。
6. **你的规划审核回执**：附件 `attachment_planning_review.md`（`过程记录\Steam_登录态补采规划审核_Neon_high_20261231.md`，对照 5 阻断/4 应改/复用建议是否真的落地）。

## 三、管家已做的独立复验（供你核对口径，不必重跑）

- `python -I -B -X utf8 -m unittest discover -s tests -k "SpecV2SampleTests" -v`：`Ran 7 tests in 23.889s OK`（S1–S6 + b0.2 崩溃恢复）。
- 全量 `python -I -B -X utf8 -m unittest discover -s tests -v`：`Ran 183 tests in 230.343s OK (skipped=1)`（182 过 / 1 skip；基线开工前 156 tests =155 过/1 skip）。**如实披露**：管家第一次全量运行时同时并发跑了重型 golden/CLI 脚本，导致 1 个**未改动**的旧并发定时测试 `test_production_collect.ConcurrencyTests.test_429_stops_new_dispatch_drains_inflight_and_blocks` 因调度抖动断言失败（`AssertionError: 1 != 2`，日志 `_scratch\7a_20261231\lead_verify\full_unittest_lead.log` 保留）；该测试单独重跑 8/8 过、单独 1 次过，无并发单独全量重跑全过（`full_unittest_lead2.log`）。请判断这是否只是环境时序抖动、是否需要在测试稳定性上提必改。
- `check_6c_zero_drift.py` 退出 0：6C 77/77 `config_sha256`/`plan_sha256` 零漂移且 `config_json` 无 protocol 键；`run_golden_b01.py` 退出 0：纯 b0.1 跨版本 23 个产物文件逐字节一致、新代码可审计/重建旧系列且 byte_identical；`check_6c_planner.py` 退出 0：6C 临时库只读 302 选 2,297、排除 12140/234080 后 2,295、500 切 5 片、库未改；`verify_all_tier_codes.py` 退出 0：tier1=10/tier2=3/tier3=10；`test_cred_cli_offline.py` 退出 0 离线无联网；`static_leak_scan.py` 退出 0 passed=true；`run_real_cli_e2e.py` 退出 0（真实无 mock 子进程 CLI 11 步，mixed series，byte_identical=true，auth_retry recovered=1/site_error=1/redirect_other=1，合库后复选只剩未执行款 `[965004]`）。
- 过程脚本与日志都在 `_scratch\7a_20261231\`；注意这些脚本由施工方或管家编写，属于证据线索，你主要审**产品代码与测试断言本身**是否真正覆盖规格。

## 四、请重点审核的问题

### A. 我上次提的 5 阻断是否真解决

1. **协议/配置硬编码与混协议契约**：`BatchConfig.protocol` 是否只在 b0.2 进入 canonical（b0.1 零漂移是否真成立）；`BatchConfig`/ledger/package/model.register/export._check_batches/audit/rebuild/字段字典 是否所有路径都按实际 protocol 传递与校验，有无漏掉的硬编码 `PROTOCOL` 分支；混协议 series 的 `series_format` 沿用 `steam-series-manifest-1`、顶层 `protocol="mixed"`、`included_batches[*]` 增列 `protocol`、`series_id` 形状差异是否安全、旧纯 b0.1 是否真逐字节不变、新代码审旧系列是否可靠。
2. **`html_tags_only` schema 与四处冲突**：投影严格 canonical、幂等、不含时间/摘要/敏感字段；`RAW_WIRE` 豁免是否严格限定 `(b0.2, html)` 且仍校验 `wire_bytes>0`/`wire_sha` 格式与来源；`decode`、`_restore_v2`、`REPARSE`、`model.observations`、`check_lineage_series` 分派是否完整；新增 `index/auth_diag.jsonl` 与 `diag/` 白名单是否有漏洞（例如能否写入任意 `html_lang`、`tag_count` 失败为 None、原始 Location 不落盘）；旧 b0.1 ZIP 成员是否不变。
3. **错误三层、停线与诊断白名单**：10 个第 1 层是否全零重试立即 BLOCKED；第 2 层 `SITE_ERROR`/`REDIRECT_OTHER`/`HTTP_404` 是否 `try_no=1` 终态且不计 3 连 CHECK、受 8 连单品断路器约束；第 3 层同批最多 1 次重试、3 连 CHECK；`classify_location` 封闭值与映射；200 登录/年龄门页映射 `LOGIN_REDIRECT`/`AGECHECK_302` 是否合理；非列出非 200 状态归 `TRANSPORT` 是否会掩盖风险；运行时响应体守卫只查 `steamLoginSecure`、静态扫描查两类值与键名，是否在所有路径一致；`SECRET_GUARD`/`CHALLENGE`/`LOGIN_REDIRECT` 等停线路径有没有可能把原始 HTML/头/Location/会话值写入 `raw/`、`events/`、`diag/`、`attempts`、`stdout`、异常消息或日志。
4. **通用 retry_gap 规划与切片器**：免 `--catalog`、只读 `mode=ro&immutable=1`、关联 `admissions`、`exclude_failures` 默认、`NOT_STARTED` 纳入、`--exclude-appids`、`--appids/--limit/--shard-size/--shard-offset` 语义；同库同参字节可复现；批次名规范与撞名防护；有无隐藏耦合或误选（例如未准入款、永久失败重复入队、已有 success 但仍有旧 gap 等）。
5. **停线留证与泄露红线**：请逐分支核对凭据（`steamLoginSecure`/`sessionid` 值）与登录态原始 HTML 在新代码任何路径都不落盘、不出现在测试断言捕获输出；DPAPI `CurrentUser`、仓外路径守卫、ACL、符号链接、`clear` 覆写、`cred_check` 台账 `import_id` 每导入最多 1 次、双 `allow_network`+`auth_ticket` 门禁是否足以满足 D4；是否有可能绕过云隔离/宿主守卫（非 Windows、非目标域、非 html、concurrency>1 等）。

### B. 可复用与工程质量

6. **常设能力**：是否真的不写死 6C 数据、规划器/协议/凭据工具可跨波次复用；停线后重登续采路径（`NOT_STARTED`、LOGIN_REDIRECT 已尝试款如何被下一轮 `--failure` 捞回、永久失败默认排除）是否闭环且不会误重试永久失败款。
7. **旧匿名零漂移与回归**：你对 diff 的静态判断——b0.1 行为改动是否真为零（除合理的新增可选参数/adapter）；新增 27 个测试是否覆盖 S1–S6 语义与边界，还是存在只对实现自洽、缺少独立断言的空转测试；旧测试是否有被弱化或跳过。
8. **实现取舍是否可接受**：`SERIES_FORMAT` 沿用 `steam-series-manifest-1`；`exclude_failures` 默认含 `HTTP_404`；`--date` 必填；`--limit` argparse 默认改 None 并在 legacy find 回退 5；凭据/协议加在 `collect.py`、规划器加在 `plan.py`、样例加在 `test_scale_offline.py`（因 `.gitignore` 不在施工白名单、未新建文件，导致单文件很长）。哪些是阻断、哪些只记建议。
9. **面向阶段 4 的遗留风险**：哪些必须在签阶段 4 冒烟授权单前补掉或显式接受；哪些只能靠真实联网冒烟验证；给阶段 4 冒烟的最小验收关注点（4 款阶段 0 已证恢复 + 1 款无年龄信号 302 探路，不重试 12140/234080；允许可选 1 次凭据自检 GET）。
10. 其他任何你发现的问题（安全、正确性、兼容、可维护、成本、验收证据不足、施工回报与实际代码不符之处）。

## 五、输出要求

- 先给总体结论与一句话理由；再分「阻断（必须返工）」「必改」「应改/建议」「已确认无问题/可接受的设计取舍」。
- 每条问题：级别、位置（文件与函数/行号或 diff hunk）、问题、为什么、最小修法或需补的测试；能附最小复现输入/断言更好。若只是推断，注明需核对什么。
- 单列一节回答你上次的 5 阻断 + 4 应改 + 复用建议哪些真正落地、哪些仍欠缺。
- 不写代码补丁、不改任何文件；结论只写在回执中。

## 六、附件

1. `attachment_spec_v2_signed.md`
2. `diff_af09cbd_0057341.patch`
3. `attachment_stage2_acceptance.md`
4. `attachment_stage2_builder_report.md`
5. `attachment_planning_review.md`

（工作区 `C:\Agent\UR\Remote Viewers Division` 可只读访问；本请求不含任何真实凭据值或 Cookie 值，测试用值均为带 SYNTHETIC 前缀的合成占位。）

落款：管家小助理
