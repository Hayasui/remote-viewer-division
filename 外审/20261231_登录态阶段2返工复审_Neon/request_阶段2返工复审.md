# 阶段 3 返工复审请求 · 登录态补采阶段 2 离线代码改造（B1–B3 / M1–M5）· Neon high（只读独立审核）

你是独立审核人（反重力 CLI Neon high，全新会话）。只做一次**只读**代码审核：不改任何文件、不运行命令或测试、不联网、不调用其他代理。直接交付简体中文 Markdown，先结论后要点。实跑读数只能从附件与工作区静态核对，你无法核对的标「未验证」。审核结论请沿用本项目既有口径（通过／带说明通过／需返工等），并把问题分为「阻断（必须返工）」「必改」「应改/建议」。

## 一、背景与授权

- 项目：Remote Viewers Division（工作区 `C:\Agent\UR\Remote Viewers Division`），Steam 数据管线。当前阶段：Steam 登录态补采阶段 2（纯本机、纯离线代码改造）。
- 前情：用户 2026-12-31 10:01 签认《Steam 登录态补采改造规格（签认生效版 v2）》（唯一施工依据，未改口径）；首轮施工最终代码 HEAD `0057341`，管家独立复验通过后按项目规程与预授权送你做阶段 3 独立代码审核。你在 11:25 出的回执判「**需返工（3 项阻断 B1–B3、5 项必改 M1–M5、6 项应改/建议不阻断）**」。
- 返工授权：用户 2026-12-31 11:39 明确批准下一轮按 Neon 的建议（3 处阻断 + 5 处必改）由 `three-seven / kimi-k3.2-flash`（思维强度 high）执行，限定纯离线；内部施工子代理 `executor-login-retry-r2` 已完成返工轮并经管家独立复验通过。
- 本次是**阶段 3 返工复审**（只读独立代码审核，按项目规程与预授权发起），不是阶段 4 联网授权，也不是最终发布。阶段 4 起任何真实联网、真实登录态/凭据使用仍须另签授权单。
- 返工轮全程纯离线：无真实联网、无云端调用、未读取或写入真实 `%LOCALAPPDATA%\RemoteViewersDivision\steam_auth\cred.dpapi`、未读取 `Steam API Key.txt`、测试 Cookie/DPAPI 负载均为带 `SYNTHETIC` 的合成占位串。真实联网路径、真实 `cred check`、真人 InPrivate 导出导入、线上恢复率等仍标「未验证」留阶段 4。

## 二、代码基线与主审材料

- 首轮审核对象：代码 HEAD `0057341`（第一轮 6 个本地提交，基线 `af09cbd`），其完整改动见原审核目录 `外审\20261231_登录态阶段2独立审核_Neon\diff_af09cbd_0057341.patch`（仍可只读参考）。
- 返工轮基线：`21b991a`（首轮代码 `0057341` 之上的治理/审核文档提交，工作树干净）。
- 返工轮最终代码 HEAD：`6a0d959179b805319fcc5ef099c9705920972f93`，在 `21b991a` 上顺序追加 3 个本地提交（未 push、未 amend）：
  - `91f2776` 批 A `r2-cred`（B1、B3、M3、M5）；
  - `e27d151` 批 B `r2-ledger-package`（B2、M4）；
  - `6a0d959` 批 C `r2-report-classify`（M1、M2）。
- 其后仅管家验收记录提交 `ac920df`（只改 `过程记录\Steam_登录态补采阶段2验收记录_20261231.md`，代码与测试未再变动）；当前工作树干净。
- 当前工作区 `steam\*.py` 与 `tests\*.py` 即最终代码 `6a0d959`，可直接只读打开查看完整上下文。

主审附件（随请求附上或工作区可读）：
1. **你的阶段 3 原回执（重点对照）**：`attachment_neon_stage3_receipt.md`（`外审\20261231_登录态阶段2独立审核_Neon\receipt_neon_high.md`，含 B1–B3/M1–M5 位置、最小修法与必补测试）。
2. **返工轮增量代码差异**：`diff_21b991a_6a0d959.patch`（`git diff 21b991a..6a0d959`，约 73 KB，7 个已跟踪文件：`steam/collect.py`、`steam/ledger.py`、`steam/package.py`、`steam/report.py`、`tests/test_production_collect.py`、`tests/test_scale_offline.py`、`tests/test_sharded_archive.py`）。
3. **签认生效的规格 v2**：`attachment_spec_v2_signed.md`（`过程记录\Steam_登录态补采改造规格_签认稿v2_20261231.md`，未改口径）。
4. **更新后的阶段 2 验收记录**：`attachment_stage2_acceptance_rework.md`（`过程记录\Steam_登录态补采阶段2验收记录_20261231.md`；第一至五节为首轮原文，第六节为返工轮管家复验）。
5. **返工轮施工回报（线索，不替代代码）**：`attachment_builder_rework_report.md`（`_scratch\7b_20261231\施工回报_阶段2返工轮_20261231.md`）。
6. （可选参考）首轮完整阶段 2 diff 仍在原审核目录 `外审\20261231_登录态阶段2独立审核_Neon\diff_af09cbd_0057341.patch`，可结合工作区当前源码核对完整上下文。

## 三、管家独立复验读数（供你核对口径；你无需运行）

管家小助理在最终代码 HEAD `6a0d959`、工作树干净时以 PATH `python -I -B -X utf8` 亲自实跑（日志在 `_scratch\7b_20261231\lead_verify\`）：

- 全量单测（单独运行，未并发重型脚本）：`Ran 193 tests in 238.753s`、`OK (skipped=1)`，退出码 0（唯一 skip 为既有 `RV_RUN_SCALE_OFFLINE=1` 重型基准；测试方法由基线 183 增至 193，净增 10 个新测试；独立 AST 对照：删除测试方法 0、既有方法断言数减少 0）。
- S1–S6 + b0.2 崩溃恢复：`python -I -B -X utf8 -m unittest discover -s tests -k "SpecV2SampleTests" -v`，`Ran 7 tests in 22.081s`、`OK`。
- 静态泄露扫描：`passed=true`（6C 写死数字/AppID 命中 0；测试 Cookie 字面量 14 处全部 `SYNTHETIC`、违规 0；`21b991a..HEAD`、`af09cbd..HEAD` 与工作区 diff 新增行 32 位 hex 均 0；`steam/` 无测试合成值）。
- 6C 77 份旧 plans/configs 哈希零漂移：77/77 `config_sha256`、config 字节、plan 摘要与 canonical 字节、冻结 ladder 重生成哈希全一致。
- 纯 b0.1 跨版本 golden：旧代码 `5879e39` vs 本 HEAD，23 个产物文件逐字节一致（含 manifest、SHA256.txt、steam.sqlite、字段字典、17 CSV、2 个分片 ZIP），`byte_diffs=[]`；新代码 audit/rebuild 旧系列 `byte_identical=true`。
- 真实无 mock 子进程 CLI 端到端：`verify.py` 11 步全退出 0；mixed series、`byte_identical=true`、合库后复选只剩 `[965004]`；b0.2 `concurrency.item_failed=2`、`residual_system_jobs=0`，b0.1 `item_failed=4`。
- 三层 23 错误码矩阵：`tier1=10, tier2=3, tier3=10`；凭据 CLI 离线闭环退出 0，M3 真实子进程 `cred clear --ptha` 退出 2、stdout `STOP COMMAND`、合成目标文件未动、`all_offline_no_network=true`。
- 说明：本机 PATH `python` 实际为 3.15.3（首轮材料写 3.15.2，差一个补丁号）。施工方自述只作线索，上述由管家独立重跑；你主要审**产品代码与测试断言本身**是否真正覆盖原回执要求。

## 四、请重点审核的问题

### A. 原 3 阻断是否真正关闭

1. **B1 DPAPI `_dpapi_call` 悬空指针与明文未清零**：`in_buf` 是否绑定局部变量再 cast；`func` 调用是否在 `try` 内；`finally` 是否在 `LocalFree` 前对输入与输出明文都 `ctypes.memset(..., 0, ...)`；保护/解保护两条路径是否都覆盖；测试是否真的在长负载 + `gc.collect()`/堆扰动下往返并验证清零（不是只看结果值）。
2. **B2 崩溃恢复缺 diag 砖化**：`_restore_v2` 在只写 `events/raw` 未写 `diag` 窗口为成功行补建 diag 时，`tag_count` 是否来自可信 `jobs.result.tags` 且为正整数、`html_lang`/`has_canonical_app` 是否补齐；是否同时通过 `validate_auth_diag` 与 `package.py` 的 `tag_count == jobs.result.tags` 核验；新子例是否真的「只 `L.save`、不 `L.save_auth_diag`」再 `restore+seal`（覆盖 `before_finish` 与 `after_finish` 两窗口）；非成功行是否仍不误记成功 diag。
3. **B3 `cred_check` 真实联网异常漏 D4 台账**：`transport is None` 真实路径异常是否按 `attempt_auth` 同口径转为 `classify_auth_response(..., transport_error=...)`；`Invalid`、TLS、超时、HTTPException/OSError 是否都落 `cred_checks.jsonl`（`ok=False`、`requests_sent=1`、正确 error 枚举）并返回结果；同 `import_id` 二次调用是否仍抛 `AUTH_CHECK_ALREADY_USED` 且不再发请求；测试是否为 `transport=None` 真路径（仅 patch 连接，不建真实 socket）。

### B. 原 5 必改是否真正关闭

4. **M1 `report.concurrency_metrics` 协议分派**：b0.2 是否按 `control["protocol"]` 用 `L.item_errors_for(proto)` 与 `L.is_block(proto, ...)`；`SITE_ERROR`/`REDIRECT_OTHER` 是否不再计入系统残差、`LOGIN_REDIRECT`/`AGECHECK_302` 停线是否能进 `first_block_seq/at`；纯 b0.1 输出是否逐字节不变；测试是否覆盖 b0.2 两场景、`metrics-shard` CLI 与 b0.1 旧公式对照。
5. **M2 `analyze_auth_200` 分类顺序与 200 正常页保护**：`challenge` 是否先于 `site_error`；`normal_page_ok`（`canonical_normal` 且 `store_tags` 成功）是否只保护真正的正常页，不放过真实登录页/年龄门页；`page_kind`/`markers` 是否不一致或泄露未白名单内容；测试是否覆盖「captcha id + Site Error 标题必返 CHALLENGE 并停线」「正常 200 含 Sign In 标题且 canonical+tags 正常恢复」以及防过放反例。
6. **M3 `credential_cli` 参数白名单**：四个子命令允许的 value/bool flag 是否精确；未知/跨子命令/位置参数/缺值/值以 `--` 开头是否都在任何凭据动作之前退出 2 报 `COMMAND`；是否可能误伤合法参数（如 `--path`、`--input`、`--replace`、`--delete-source`、`--stdin`、`--allow-network`、`--auth-ticket`、`--appid`）；真实子进程测试是否不触真实默认凭据库。
7. **M4 `package.py` b0.2 边界与成员上限**：无 plan 归档是否锁 `tokens == ["html"]`；`validate_v2_attempts` 是否对 b0.2 所有 attempt（含失败 `detail`/`review`）校验 `stage=="html"` 且 `arg=="english"`；`verify_bundle` 成员上限是否随 `AUTH_DIAG_MEMBER` 是否存在取 `+3/+2`，满载正反例是否正确；是否有旁路或漏算。
8. **M5 运行时 `SECRET_GUARD` 大小写与 S6 夹具**：是否在 `wire.lower()` 上匹配所有小写化后的 `steam_secret_bytes` 形态；是否可能误杀正常页面；S6 夹具 B 是否用含 `%7C%7C` 的合成值端到端覆盖 raw/unquoted `||`/小写 `%7c%7c` 三种回显、停线且零落盘；纯函数测试是否覆盖。

### C. 回归、新风险与质量

9. 返工 diff 是否引入新缺陷、边界回归或削弱旧行为：重点检查 `analyze_auth_200` 的正常页保护是否可能放过真实登录/年龄门页；`cred_check` 兜底 `Exception -> INTERNAL` 是否吞掉不该吞的错误；`_restore_v2` 从 `jobs.result.tags` 取 `tag_count` 是否可能类型异常/空值；`package.py` 新校验是否误伤纯 b0.1 或正常 b0.2 无 plan 归档；`credential_cli` 参数解析是否有边界回归；`report.concurrency_metrics` 对缺失 `protocol` 键的旧控制行是否兼容。
10. 测试是否为空转：新增/修改的回归测试断言是否真正落到行为，不是只测辅助函数或自洽；是否删除/弱化既有测试。可接受的既有设计取舍是否仍成立。
11. 可选 S1–S6 建议本轮未做，是否仍属不阻断；是否有任何必须在阶段 4 冒烟授权单前补掉的项，或只能留阶段 4 真实联网验证的关注点。

## 五、输出要求

- 先给总体结论与一句话理由；再分「阻断（必须返工）」「必改」「应改/建议」「已确认无问题/可接受的设计取舍」。
- 每条问题给级别、位置（文件与函数/行号或 diff hunk）、问题、为什么、最小修法或必补测试；若只是推断注明需核对什么。
- 单列一节逐项回答 B1–B3 与 M1–M5 是否关闭（已关闭／仍欠缺，附证据位置）。
- 不写代码补丁、不改任何文件；结论只写在回执中。

## 六、附件

1. `attachment_neon_stage3_receipt.md`
2. `diff_21b991a_6a0d959.patch`
3. `attachment_spec_v2_signed.md`
4. `attachment_stage2_acceptance_rework.md`
5. `attachment_builder_rework_report.md`

（本请求及附件不含任何真实凭据值、Cookie 值或研究正文；测试用值均为带 `SYNTHETIC` 前缀的合成占位。）

落款：管家小助理
