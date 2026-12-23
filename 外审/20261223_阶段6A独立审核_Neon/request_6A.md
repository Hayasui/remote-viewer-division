# 阶段 6A 真实联网执行与验收独立审核请求 · Neon high（只读）

你是独立审核人（反重力 CLI Neon high，全新会话）。只做一次只读审核：不改文件、不运行命令或测试、不联网、不调用其他代理。直接交付简体中文 Markdown，先结论后要点。实跑读数只能从附件与日志静态核对，无法核对的标「未验证」。

## 背景与授权

Remote Viewers Division 的 Steam 管线。用户 2026-12-22 签认生产化改造阶段 1–7 并按既有预授权每阶段完成后由你独立审核；你 2026-12-23 15:50 对阶段 5 判「带说明通过」，17:04 对 5D 收口判「通过」。用户 2026-12-23 17:24 签认阶段 6A 采集授权单 `RV-6A-20261223`（`过程记录\6A_采集授权单_20261223.md`：6A-1 目录快照 1 片 + 6A-2 0–5% 探针 2 片，有效窗 `2026-12-23T09:15:00Z`–`2026-12-24T09:15:00Z`，名义硬顶 12,020 次）；本轮用户「gogogo」开工。

本轮执行与验收已完成，代码仍冻结于阶段 5D `879273ab8baeff3cfb4e7937e0cf64a0c61a1d51`（`steam/`、`tests/` 相对该提交零改动，未改任何代码、配置模板、口径或门禁）；未写真实 `交付\`，未提交/推送远端（本轮仅本地文档与回执），旧批 S1-local/B5/B6/B7/RV-COOKIE 均未重跑。目录批按授权在进程内使用本机密钥、值未进入任何附件/日志/文档；两片 `mode="shard"` 匿名且未读取密钥。

**授权单内部命名冲突与用户已批的修正（请一并核对）**：授权单第五节要求 `plan_ladder_shards(ids, ladder, batch_prefix="steam-6a-20261223-p")`（确定性计划 `batch_id` 为 `steam-6a-20261223-p-001`/`-p-002`），同节表格却把配置与运行批次名写成 `steam-6a-20261223-p1-001`/`-p2-001`；`steam/collect.py` 的 `validate_plan` 硬性要求计划 `batch_id == cfg.batch_id`（否则 `PLAN_BATCH_ID`）。6A-1 闸门通过后离线预备发现该冲突并按授权单「参数异常即停」报用户；用户回复「同意方案 A」，即保留计划生成规则/阶梯/参数/边界/哈希不变，仅把配置与运行批次名对齐为计划的 `steam-6a-20261223-p-001` / `-p-002`。计划 SHA-256 与配置 SHA-256 已写入预备日志并在启动前报备。

## 本轮材料（项目根 `C:\Agent\UR\Remote Viewers Division`）

- 验收回执（主审对象）：`过程记录\Steam_阶段6A验收回执_20261223.md`
- 授权单：`过程记录\6A_采集授权单_20261223.md`
- 预备日志与 T0 切片：`_scratch\6A_20261223\预备日志_6A-2_20261223.md`、`prep_6a2.json`（`p1.plan.json`/`p2.plan.json`/`p1.json`/`p2.json`，未附全文，哈希见回执）
- 施工回报（施工自述，只作线索）：`_scratch\6A_20261223\施工回报_6A-1.md`、`施工回报_6A-2_p1.md`、`施工回报_6A-2_p2.md`
- 管家独立重跑 metrics 读数：`_scratch\6A_20261223\logs\lead_6a1_metrics_recheck.json`、`lead_6a2_p1_metrics_recheck.json`、`lead_6a2_p2_metrics_recheck.json`
- 离线合库输出：`_scratch\6A_20261223\series_validation\build_series.json`、`audit_series.json`、`rebuild_series.json`；峰值内存：`series_validation\memory_check\memory_summary.json`
- 出口核对：`_scratch\6A_20261223\exit_checks\exit_checks.json`（另生成 CSV 清单 `exit_date_unknown.csv`、`exit_gaps.csv`、`exit_non_english_fallback.csv`、`exit_no_current_text.csv`）

## 关键事实摘要（详细数字以回执与附件为准）

- **6A-1**：`cat.json` 哈希 `7cb93f1e…81078` 与签认一致；真实 `mode="catalog"` 自然 `DONE`，6/20 次目录请求全 HTTP 200，无样本/业务任务；`seal-shard`/`metrics-shard` 退出 0；归档 SHA-256 `2c97720b2457589d559c33b14f0f67b7a6343728143b172d2b1a459a477f7c7b`，zip 5,118,980 B、未压缩 21,328,186 B；目录 210,393 个唯一 AppID（rows 50,000×4+10,393+0）。
- **6A-2**：两片串行执行，均自然 `DONE`（非 COUNT/TIME），四命令均退出 0。
  - p1 `steam-6a-20261223-p-001`：used 4,675/6,000；attempts 4,675（valid 4,661）；`executed_jobs=4,673`；`residual_system_jobs=2`、`residual_system_ratio=0.000428`（0.0428%）；`non_302_item_failure_ratio=10/1439=0.006949`（0.6949%）；`html_attempts=476`、`html_302=0`；`error_counts={"DETAIL_ID":2,"DETAIL_UNAVAILABLE":10,"HTML_ID":2}`；`system_failed=4` 尝试；归档 SHA-256 `63ffdc13…8f24c6`，未压缩 82,853,088 B，zip 17,025,727 B。
  - p2 `steam-6a-20261223-p-002`：used 5,491/6,000；attempts 5,491（valid 5,474）；`executed_jobs=5,489`；`residual_system_jobs=2`、`residual_system_ratio=0.000364`（0.0364%）；`non_302_item_failure_ratio=13/2083=0.006241`（0.6241%）；`html_attempts=1,029`、`html_302=0`；`error_counts={"DETAIL_UNAVAILABLE":13,"HTML_ID":4}`；`system_failed=4` 尝试；归档 SHA-256 `0f8f0630…9d7c37`，未压缩 165,822,497 B，zip 32,832,080 B。
  - 两片无 401/403/429、挑战页、TLS/凭据/传输/时钟异常、`REQUEST_AFTER_BLOCK`；硬停线与暂停复盘线均未命中；无 `COUNT`/`TIME`，无 `NOT_STARTED` 尾巴。
  - **残差与口径冲突（请重点裁量）**：两片各 `residual_system_jobs=2` 且 `system_failed=4` 尝试；p1 为 `DETAIL_ID` 1 任务（`appid=201270`，2 次尝试均 HTTP 200、重试 1 次仍失败）与 `HTML_ID` 1 任务（`appid=12140`）；p2 为 `HTML_ID` 2 任务（`appid=234080`、`235460`，各 2 次尝试 HTTP 200）。均属 `steam/protocol.py` `Invalid` 的 AppID 校验类错误，不在 `ITEM_ERRORS` 内，`report.py` 计入 `residual_system_jobs`/`system_failed`。授权单第七节暂停线为 `residual_system_ratio > 0.01`（均远低于），但授权单第十节第 2 条字面要求「零系统错误」；回执未记零、未宣称 6A 无条件通过，留请你复审与用户签认。
- **三片离线合库**（T0+p1+p2，不挂 `--s1-baseline`）：`build-series`→`audit-series --manifest-sha`→`rebuild-series` 均退出 0；`series_id=steam-series-eeb3f9bb20665a07`、`manifest_sha256=dfbd7718e8aff267b83ed04bb610367e361f21aea16f32d493063c7c3588bdd8`、`sqlite_sha256=725639edab5abd311eabfc0bdefaf0e9d723227b4308dd6f831f7f9e3a6bcd98`、`byte_identical=true`、17 逻辑表一致；峰值内存 build 415.79 / audit 415.11 / rebuild 414.91 MiB（aux 补测）；仅写 `_scratch\6A_20261223\series_validation\`。
- **出口核对（逐片）**：p1/p2 样本各 1,200；过评论关 962/1,054；detail 成功 951/1,041；准入 475/1,027（合计 1,502/2,400=62.58%）；`pre_2010` 465/3（占已验型 48.90%/0.29%，合计 468/1,992=23.49%）；`date_unknown` 11/11（均 `release_raw=""`，合计 22）；`non_game`/`unreleased` 0/0；`detail_unknown` 11/13；`software_suspect`/`name_anomaly` 均 0；`default_games=games`；`html_302=0/0`、`html_status` OK 474/1,025、RETRY 1/2（均 `HTML_ID`，非 302），无 302 标签缺口；`texts` 行 1,425/3,078；明显非英文回退 0/0（仅披露，用户 14:50 裁决不作暂停线）；`plain_text` 重算一致 1,425/1,425 与 3,078/3,078；乱码标记 0；`about_the_game==detailed_description` 原始/plain 相等 425/475=89.47%、878/1,025=85.66%；`NO_CURRENT_TEXT` 0/3，3 条均为 p2 源媒体/排版无文字块（`M.Plain` 未吞正文，键存在、非空），疑似误吞 0；未压缩合计 237.16 MiB、zip 47.55 MiB、含目录总请求 10,172 次。

## 请回答

1. **阶段 6A 独立审核结论**：请在结论首行给出明确档位（沿用既有：通过／带说明通过／需修改后复核／阻断，或按你方口径列明）。重点裁量：p1/p2 各 2 个 `residual_system_jobs`（`DETAIL_ID`/`HTML_ID`，HTTP 200 响应的 AppID 校验类协议错误，`residual_system_ratio` 0.0428%/0.0364% ≤1% 暂停线，但使授权单第十节第 2 条字面「零系统错误」不为零）——这是否可接受为「带说明通过／已知非阻断披露项」，还是构成 6A 验收阻断或需 6B 前另签工程处理？授权的有效窗到 2026-12-24T09:15:00Z，旧批与真实 `交付\` 未被触碰；本轮未改代码。
2. **执行与口径一致性核对**：核对 6A-1 闸门与 6A-2 两片读数是否满足授权单第四、五、七、九、十节；方案 A 把配置/运行批次名对齐计划 `p-001`/`p-002` 是否属可接受的最小修正（计划生成规则、参数、边界、哈希未改）、是否有未披露的偏离；两片是否按单串行、只启动一次、未续跑/扩量/改配置；三片合库是否按 T0+p1+p2 且未挂旧基线；回执是否有数字、断言、口径或证据链错误（逐条指出）。
3. **出口核对解读**：`exit_checks.json` 与回执第六节的口径是否自洽（`pre_2010` 48.90% vs 0.29% 的带内差异、`date_unknown` 22 全为空 `release_raw`、`NO_CURRENT_TEXT` 3 全为源媒体无文字块、0 非英文回退、`about==detailed` 85–89%、`HTML_ID` 3 款缺标签与 302 区分）；有无需要补测/补列的项，或对回执措辞的必改/应改建议。
4. **6A→6B 校准与授权建议**：p1 请求密度 3.896 次/AppID、p2 4.576 次/AppID（p2 已用 91.5% 的 6,000 硬顶）与 0–5% 带不均质、协议 ID 残差、`date_unknown` 等，对 6B 授权单的参数（请求硬顶/片大小/窗口/是否先处理残差）有哪些必须明确写入的约束？哪些读数不能外推、哪些未测区间必须在 6B 前补验？请勿把读数当排期。
5. **覆盖与边界**：写明你实际读到的材料、无法静态验证而标「未验证」的部分，以及只读边界；如认为 6A 需补充证据或返工，请附最小可复现输入/步骤与优先级。
