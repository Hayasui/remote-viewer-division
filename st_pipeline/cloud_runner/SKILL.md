---
name: st-cloud-runner
description: ST 首期云端受控采集执行包（纯 Python 标准库、严格串行 concurrency=1、单工单调用硬顶 <=30、四档原始捕获、错误重试与熔断矩阵、安全封包回传）。仅按本机下发的 work_order 执行 ST MCP 白名单只读工具并输出 st_bundle zip。当收到 ST work_order JSON、bootstrap_<run_id>.md 或 cloud_runner_v*.zip 时使用。
---

# ST 首期云端执行包（`st_cloud_runner`）

- 基线：`ST-OFFLINE-v1.0-20261229`（签认生效版与文末补记 1–4 为唯一口径；云端不自行改口径、不重排任务语义）。
- 版本与依赖：见 `VERSION.json`（`pipeline_version` 与本机规划器 `pipeline_version` 对齐）；全部脚本只用 Python 标准库，零第三方依赖，不 import 本机 `st_rvd`。
- 详细操作命令见同目录 `RUNBOOK_PROMPT.md`。

## 一、硬纪律（违反任何一条立即停止并 `pack` 回传）

1. **严格串行 `concurrency=1`**：同一时刻只发起 1 次 ST MCP 调用，绝不并行、不批量同时发多个工具调用，不多会话共跑同一 `run_id`。严格按 `python st_cloud_helper.py next-task ...` 返回的单条任务执行。
2. **只调工单 `allowed_tools`**：仅调用 `next-task` 输出中给出的 `tool` 与 `params`，不得自行换工具、加参数、改入参或发明新任务。
   - 永久禁用工具绝不调用：`sensortower-get-unified-app-details`、`sensortower-get-app-details`、`sensortower-export-custom-csv`、`sensortower-list-custom-fields`，以及一切非工单白名单工具。
   - 绝不传 `custom_fields` 过滤参数；`sensortower-get-top-apps` 只有工单 `allowed_tools` 显式列出时才允许。
   - 若 MCP 返回入参校验错（`input_validation_error`），0 重试、立即停单封包回传本机修 `planner`，绝不自己改参数反复试。
3. **不手改业务数据**：不改写、不手抄、不格式化重排任何工具返回正文；不删改 `raw/`、`calls_ledger.jsonl`、`checkpoint.json` 已有内容；不跨工单去重、不建数据库、不导出 A/B/C 交付表。
4. **不读、不存、不输出凭据**：绝不读取任何存放登录令牌、密钥或会话 Cookie 的配置/环境变量/凭据文件，绝不把授权头、令牌、Cookie 写进脚本、日志、提示词、台账或压缩包。提取会话 `transcript` 时只用本助手按 `tool_use_id` 提取 `tool_result` 块，不打开凭据配置。
5. **大回包交给助手复制**：工具返回提示已转存 `tool-results/*.txt` 时，直接把该文件路径传给 `record --spillover-file`，由 Python 助手逐字节复制并算 SHA-256；模型绝不手抄大包正文进上下文或写文件工具。
6. **绝不把离线合成测试当实跑**：离线单测/回放只证明代码逻辑正确。只有真实云 harness 跑过授权工单、产出 `.zip` 且通过本机 `verify-bundle`（退出码 0）的数据才算真实观测；回执必须如实标注 `capture_mode` 实测分布与 `stopped_reason`。

## 二、标准执行闭环（循环到 `next-task` 返回 `action="stop"`）

设运行目录 `RUN_DIR`（默认 `/data-cfs-extra/project_data/<project_id>/st_runs/<run_id>`），工单文件 `WORK_ORDER`（`work_order_<run_id>.json`）：

```bash
# 每次循环第 1 步：取下一动作（严格一次只取一条）
python st_cloud_helper.py next-task --run-dir "$RUN_DIR" --work-order "$WORK_ORDER"
```

- 若返回 `"action": "capture_pending"`：说明上一次 `next-task` 已发出但还没 `record`，先完成捕获回写，不要重复调 MCP。
- 若返回 `"action": "call_tool"`：
  1. 若 `sleep_before_call_seconds > 0`（退避重试），先按秒数等待（可用 `sleep <秒>`）再调用。
  2. 由模型调用**唯一一次** MCP 工具 `tool`，参数严格用返回的 `params`。
  3. 立即用 `record` 回写结果（按第三节四档捕获优先级选一种），不要凭记忆总结结果代替落盘。
- 若返回 `"action": "stop"`：停止调用 MCP，执行 `pack` 打包并回传 zip（见第四节）。

## 三、四档捕获与 `record` 参数选择（按顺序取第一个可用者）

1. **`harness_spillover_copied`（首选大回包通道）**：harness 返回提示结果已写入 `tool-results/...txt`（或模型从返回提示中看到该路径）：
   `python st_cloud_helper.py record --run-dir "$RUN_DIR" --work-order "$WORK_ORDER" --spillover-file "<完整路径>"`
   （也可把提示原文传给 `--tool-response-text` 自动提取路径。）助手 `shutil.copyfile` 原件、解析 JSON、算 SHA-256 并做强校验。
2. **`transcript_extracted`（小回包优先原样抽取）**：拿到工具返回的 `tool_use_id`：
   `python st_cloud_helper.py record --run-dir "$RUN_DIR" --work-order "$WORK_ORDER" --tool-use-id "<tool_use_id>"`
   （可附 `--transcript-path <会话.jsonl>` 或 `--transcript-dir <.claude/projects 路径>`；不传时助手自动在 `.claude/projects` 下定位最新 JSONL。）从 transcript 抽取的原始返回体逐字节一致落盘。
3. **`agent_inline_serialized`（transcript 不可读/未命中时的保底）**：仅对**小回包**（详情/小指标/搜索结果）可把工具返回的完整 JSON 原样交给助手（不要增删键）：
   先把完整 JSON 原样写入技能与 `raw/` 之外的临时文件（如 `$RUN_DIR/tmp_inline_last.json`），再执行：
   `python st_cloud_helper.py record --run-dir "$RUN_DIR" --work-order "$WORK_ORDER" --inline-file "$RUN_DIR/tmp_inline_last.json" --tool-use-id "<tool_use_id>"`
   （当同时传 `--tool-use-id` 且 transcript 可读时会优先 transcript，不可读时自动降级 inline 强校验；若希望直接走 inline 可加 `--prefer inline`。）也可 `--inline-json '<json>'`。
   - 助手用 `schemas_minimal.py` 强校验 50 个详情顶层键、`app_id`/`country` 回显一致、无字符串化 `"null"`、合法 UTF-8 JSON；脏 JSON 一律拒收，绝不作为 `ok` 写入。
4. **`error_text`（工具报错）**：工具返回错误或抛出错误文本时：
   `python st_cloud_helper.py record --run-dir "$RUN_DIR" --work-order "$WORK_ORDER" --error-text "<原始错误文本>" --status-code <HTTP码，若已知>`（或 `--error-file <错误文本文件>`）。原错误文本原样存 `.txt`。

## 四、错误矩阵、预算硬闸与停单封包

本助手按 §6.8.1 自动执行分类、退避、降档与熔断，模型只负责按 `next-task` 与 `record` 循环，**不要自行决定是否重试**：

- **401 / 403**：**绝不自动重试**。0 重试立即触发全局熔断停单（`stopped_reason="circuit_breaker"`），封包回传排查权限。
- **429 / 5xx / 超时**：按 `15s → 45s` 退避、最多重试 2 次；单工单累计 **2 次 429** 或 **3 次 5xx/超时** 立即 `circuit_breaker` 停单并打包已成功项。
- **入参校验错（`Invalid arguments` 等）**：0 重试立即停单（`manual_stop`），回传修 `planner`。
- **输出校验错 / 404 / 422**：0 重试，原错误存 `.txt`；枚举 404 记 `not_enumerable`，详情/指标与输出校验错标 `fetch_failed`，继续下一任务（`fetch_failed` 原样入账，绝不改标 `not_requested`）。
- **结果体超限 `Result size ... exceeds limit`**：枚举同 `offset` 按 `100→50→25→10` 降 `limit` 重试（`10` 仍超限标 `failed` 安全退出）；指标批按 `50→25→10` 降批大小（`10` 仍超限安全退出）。
- **500 行软护栏**：首包 `meta.count > 500` 且未特批 `allow_large_full_enum=true` → 存首包即停，`partial` + `stopped_reason="soft_page_cap_paused"`，上报用户/Ads02 裁定。
- **预算硬闸**：每次调用（含失败/重试）前核减，`calls_made` 达到 `budget_cap_calls`（≤30）立即停单，`stopped_reason="budget_cap"`。

### 打包与回传

`next-task` 返回 `stop` 后（或任何时候需要安全中断回传时）执行：

```bash
python st_cloud_helper.py pack --run-dir "$RUN_DIR" --work-order "$WORK_ORDER"
```

- 产物：`$RUN_DIR/st_bundle_<run_id>.zip`（内含 `bundle_manifest.json`、`calls_ledger.jsonl`、`raw/...`）。
- 在回复中输出下载卡片（指向该 `.zip` 文件）并附上：`zip` 文件路径、文件大小、SHA-256、`stopped_reason`、`calls_total / calls_ok / calls_error` 以及本次实际用到的 `capture_mode` 列表。
- 不要在本机未 `verify-bundle` 验真前把回传包内容当成已确认结论。
