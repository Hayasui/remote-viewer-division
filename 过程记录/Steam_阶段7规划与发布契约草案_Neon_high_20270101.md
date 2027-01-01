# 草案要点摘要

1. **源码只读实查补正（对 Carbon 回执三处「待核」的落锤结论）**：
   - **`steam/package.py` 必须同步改造（否则 `seal-shard` / `verify_bundle` 必败）**：现行代码有两处硬拦截——`_validate_v2_jobs`（[attachment_16_steam_package_py.txt:L776-L777](file:///C:/Agent/UR/_工作台/_tmp/consult_20270101_02/attachment_16_steam_package_py.txt#L776-L777)）强制 `cohort == "update"` 必须 `target_stages is None`，否则抛 `COHORT`；`_expected_tasks`（[attachment_16_steam_package_py.txt:L630-L648](file:///C:/Agent/UR/_工作台/_tmp/consult_20270101_02/attachment_16_steam_package_py.txt#L630-L648)、[L787](file:///C:/Agent/UR/_工作台/_tmp/consult_20270101_02/attachment_16_steam_package_py.txt#L787)）在 `detail.gate == "eligible"` 时无条件要求存在 `("html", "english")` 任务，否则抛 `MISSING_OR_EXTRA_JOB`。二者均须放行 `update` 四阶段组合。
   - **`steam/report.py` 无需强制改动**：`concurrency_metrics`（[attachment_17_steam_report_py.txt:L245-L363](file:///C:/Agent/UR/_工作台/_tmp/consult_20270101_02/attachment_17_steam_report_py.txt#L245-L363)）与 `auth_retry_metrics`（[L414-L485](file:///C:/Agent/UR/_工作台/_tmp/consult_20270101_02/attachment_17_steam_report_py.txt#L414-L485)）均按实际 `jobs`/`attempts` 计算，无 `update` 必含 `html` 的硬编码假设；`html_attempts == 0` 时比率安全返 `None`。
   - **`steam/verify.py` 需透传新参数**：`_plan_command` 与 `main`（[attachment_15_steam_verify_py.txt:L313-L354](file:///C:/Agent/UR/_工作台/_tmp/consult_20270101_02/attachment_15_steam_verify_py.txt#L313-L354)、[L580-L625](file:///C:/Agent/UR/_工作台/_tmp/consult_20270101_02/attachment_15_steam_verify_py.txt#L580-L625)）当前未向 `plan_incremental` 透传 `--update-html-policy` 与 `--exclude-html-appids`；`_inspect_plan`（[L159-L179](file:///C:/Agent/UR/_工作台/_tmp/consult_20270101_02/attachment_15_steam_verify_py.txt#L159-L179)）经由 `collect.validate_plan` 校验，改完 `collect.py` 后自动兼容。
   - **`steam/export.py` 与 85 批首版发布的文案取舍**：现行 `prepare_series`（[attachment_13_steam_export_py.txt:L1177](file:///C:/Agent/UR/_工作台/_tmp/consult_20270101_02/attachment_13_steam_export_py.txt#L1177)）与 `dictionary`（[L176](file:///C:/Agent/UR/_工作台/_tmp/consult_20270101_02/attachment_13_steam_export_py.txt#L176)、[L191](file:///C:/Agent/UR/_工作台/_tmp/consult_20270101_02/attachment_13_steam_export_py.txt#L191)）仍写着「仅限本机复核，未作正式跨项目发布」。首版若不动 `export.py`，可直接将已验 85 批库迁入 `交付\` 并保持 `manifest_sha256`、`series_id`、`sqlite_sha256` 逐字节不变，另以发布清单签认正式生效；若要求改字样，则需重跑建库并换新 `manifest_sha256`（已列为待拍板项）。
2. **阶段 7（B10）拆分为 4 个逻辑阶段**：`7A 离线工程批` → `7B 正式首版累积库发布批` → `7C 2027 年 3 月初首轮双月采集批包（目录 + update + rescan + new + 按需登录态小批）` → `7D 验收、累积合库与发布切换批`。**规划签字只构成方案冻结，绝不等于联网采集、租机、登录态使用、正式发布或远端推送授权。**
3. **双月采集量级与硬约束**：基于 85 批实库，2027 年 3 月初 `update`（25,531 款）在 `skip_auth` 档下确定正常请求为 **125,357 次**（23,233×5 + 2,298×4，建议切 26 片）；`rescan`（184,385 款）正常请求下界 **184,385 次**、预计 18.5–20.0 万次〔待核〕（建议切 47 片，支持分波次/多日滚动）；`catalog` 1 批（约 6 次）必须正式封包并排入系列；`new` 待目录落地后实算。全轮预计约 31.3–33.1 万次匿名请求〔待核〕。由于 `export._ordered_bundles`（[attachment_13_steam_export_py.txt:L641-L643](file:///C:/Agent/UR/_工作台/_tmp/consult_20270101_02/attachment_13_steam_export_py.txt#L641-L643)）强约束同系列批次时间非重叠，所有批次须严格串行，不得重叠运行。
4. **运行环境暂定「待定」**：草案分别给出「本机匿名」与「6C 式 GCP 云匿名」对预算、工期、授权与出口覆盖的影响对比（本机匿名长时吞吐与非美区锁区退化均未实测，标「待核」）；登录态小批不论主干环境如何，**永远仅限本机执行、凭据绝不上云**。
5. **发布契约（首版）**：正式累积库锁定 `rv-steam-local-3` 与 17 张导出 CSV 表头零变更；`交付\` 只留最新一版 `交付\Steam_累积_<series_id>\` 及只读发布清单，旧版整目录移入归档留存以便随时无损回滚。

---

# 草案 A：《Steam 阶段 7（B10 常规增量维护）规划草案》

> **文档性质**：阶段一规划草案（待用户审定签认）。
> **授权边界声明**：本草案经用户签认后，仅冻结阶段 7 的批次架构、工程口径与验收标准；**不自动构成**离线施工以外的任何授权——包括但不限于真实联网采集、租用云端资源、登录态凭据使用与自检、正式 `交付\` 发布、6C 独立外审及远端 `git push`。每一项真实联网批包与正式发布均须另签独立授权单。

## 一、目标、范围与上下游关系

### 1.1 目标

建立并首次跑通 Steam 英文达标游戏资料库的**双月常规增量维护闭环**（源自 2026-12-22 独立审查回执的阶段 7｜B10，见 [attachment_09_neon_20261222_review.md:L196-L197](file:///C:/Agent/UR/_工作台/_tmp/consult_20270101_02/attachment_09_neon_20261222_review.md#L196-L197)）：

1. 完成离线工程改造，使常规匿名 `update` 按库内既有证据自动跳过登录态专属款与永久排除款的 HTML 请求（`skip_auth`），消除匿名重采把已恢复 2,287 款打回 `RETRY` 及覆写 8 款 `SITE_ERROR` 永久排除标记的隐患（[attachment_01_carbon_receipt.md:L3-L5](file:///C:/Agent/UR/_工作台/_tmp/consult_20270101_02/attachment_01_carbon_receipt.md#L3-L5)）；
2. 将已签认的 85 批混合验证库正式落地为首版正式累积库（v1），确立 `交付\` 基准；
3. 在 **2027 年 3 月初**执行首轮双月增量采集（目录快照 + `update` + `rescan` + `new` + 按需新增 302 登录态小批），完成合库、审计、逐字节重建并切换正式发布版本。

### 1.2 范围（本阶段做什么）

- 离线实现 `update_html_policy`（默认 `all` 零漂移，运行推荐档 `skip_auth`，保留备选档 `missing_only`）、受控永久排除名单文件入版本库、`plan_retry_gap` 历史终态穿透排除，以及 `package.py`/`collect.py`/`ledger.py`/`verify.py` 配套改造与回归测试；
- 签认并执行正式首版累积库（v1）入 `交付\`；
- 规划并执行 2027 年 3 月初首轮双月常规增量采集（匿名主干 + 如有新增 302 则另签登录态小批）、全链路合库验收与版本切换。

### 1.3 非范围（明确不做）

- 不重跑、不修改已封存的阶段 6C 77 片归档、T0 目录批及登录态首轮 7 批（冒烟 1 + 规模化六片）；
- 不修改既有准入口径（`all ≥ 200` 或 `100–199` 英文/简中 `≥ 100`、`type=game`、已发行且 `≥ 2010`）、不修改 `rv-steam-local-3` 17 张逻辑表结构与 CSV 列契约；
- 不对 `text/NO_CURRENT_TEXT` 173 条（涉 98 款）做人工补采（只披露）；不对未准入的 127 款未决项（`detail_unknown` 98 + `date_unknown` 25 + `review_unknown` 4）做登录态干预（交由 `rescan` 自然复扫）；
- 不对已补回的 2,287 款设定固定双月/半年标签重刷周期（由用户在每轮双月更新后视业务需要另行发起并单签登录态授权）；
- 不含 6C 独立外审（另办）、Sensor Tower（ST）采集线、Searchlight 下游分析改造、远端 `git push`（用户已明确「暂不推送」）。

### 1.4 与其他里程碑的关系

| 关联里程碑 | 现状（截至 2027-01-01） | 与阶段 7 的衔接 |
|---|---|---|
| 阶段 6C（首次全量） | 已本机验收并用户签认（2026-12-30），云端六项核销完毕（[attachment_06_6c_receipt.md:L9-L16](file:///C:/Agent/UR/_工作台/_tmp/consult_20270101_02/attachment_06_6c_receipt.md#L9-L16)） | 78 批源归档作为只读历史基底保留，永不改动 |
| 登录态补采首轮 | 六片已验收并用户签认（2027-01-01），85 批混合验证库已成（[attachment_07_scale_receipt.md:L3](file:///C:/Agent/UR/_工作台/_tmp/consult_20270101_02/attachment_07_scale_receipt.md#L3)） | 85 批混合验证库直接作为 7B 正式首版候选 |
| 6C 独立外审 | 未送，另办 | 独立治理动作，不阻断 7A 离线工程改造；是否在 7B 正式发布前完成由用户决定 |
| 正式发布契约（草案 B） | 随本回执同提交审定 | 7B 首版落盘与 7D 双月切换严格执行草案 B |

---

## 二、既有实测基线与用户已定裁定（直接锁定，不再重议）

### 2.1 85 批起点库实测读数

来源：[attachment_07_scale_receipt.md:L83-L108](file:///C:/Agent/UR/_工作台/_tmp/consult_20270101_02/attachment_07_scale_receipt.md#L83-L108)、[attachment_01_carbon_receipt.md:L87-L95](file:///C:/Agent/UR/_工作台/_tmp/consult_20270101_02/attachment_01_carbon_receipt.md#L87-L95)。

- **身份**：`series_id=steam-series-0dea7eee63d0b07e`，`schema=rv-steam-local-3`，`protocol=mixed`（78 批 `rv-s1-b0.1` + 7 批 `rv-s1-b0.2`），`manifest_sha256=21701875612209a435c876af098c1df2d980558dfc3d3543e68085f9448cb91d`，`sqlite_sha256=f6de2d1fd8aec4c8e0aaa6933dd87d8eb002c7e6ed2b1c4ef8ddc6f02fa28f29`，`steam.sqlite` 1,021,562,880 B，`rebuilt.byte_identical=true`。
- **队列守恒**：`registry` 210,393 = `update` **25,531**（`admitted` 23,236 + `retained` 2,295）+ `rescan` **184,385**（`below_threshold` 184,258 + `detail_unknown` 98 + `date_unknown` 25 + `review_unknown` 4）+ `excluded` **477**（`pre_2010`）。
- **HTML 标签覆盖**：`games.html_status` OK **25,520**（匿名 OK **23,233** + 登录态补回 **2,287**）/ RETRY **11**（`SITE_ERROR` 8 + `HTTP_302` 2 + `TAGS_UNKNOWN` 1）。
- **缺口守恒**：`gaps` 286 = 已准入 html 11 + 未准入 detail/review 102（`DETAIL_UNAVAILABLE` 97 + `DETAIL_ID` 1 + `NO_SUMMARY` 4）+ `text/NO_CURRENT_TEXT` 173（about 98、detailed 72、short 3）。

### 2.2 已定运行口径（2027-01-01 本会话用户裁定）

1. **`update` 策略（`skip_auth`）**：25,531 款已准入款每双月照常刷新三语评论（`all`/`english`/`schinese`）与英文详情（`detail`）；匿名 HTML 仅抓 **23,233 款**；跳过 **2,298 款**（登录态补回 2,287 + 永久排除受控名单 11 款），其标签与 `tags_verified_at` 保持上次好值。不另建外部 302 名单，由库内 `stage_status.last_good_batch → batches.protocol='rv-s1-b0.2'` 与 `requests` 历史自动派生。
2. **永久排除受控名单（11 款，入版本库留痕）**：
   - 阶段 0 已证港区不可用（2 款）：`12140`、`234080`；
   - 首轮登录态 `SITE_ERROR`（8 款）：`115320`、`212410`、`239250`、`282530`、`301120`、`1023970`、`1599340`、`3061570`；
   - 源页确无用户标签（1 款，用户已核实为 DayZ Tools 官方 mod 工具套件）：`830640`。
3. **周期与节奏**：双月更新，首轮定于 **2027 年 3 月初**；登录态补回款的标签重刷不设固定周期，由用户按需另签。
4. **运行环境**：**待定**（本机匿名 vs 6C 式 GCP 云匿名）；登录态小批固定本机。

---

## 三、批次划分与逐批施工规格

阶段 7 按「离线改造 → 首版发布 → 双月采集 → 验收切换」拆为 4 个大阶段（共 8 个执行子批）：

| 阶段/子批 | 名称 | 性质 | 所需独立签认节点 |
|---|---|---|---|
| **7A** | 离线工程改造批（方案 B + 永久排除 + `package.py` 适配） | 纯离线代码与单测 | 规划签字（可含 7A 施工授权） |
| **7B** | 正式首版累积库（v1）发布批 | 纯离线落盘与审计 | **另签首版发布授权** |
| **7C-0** | 2027 年 3 月初新目录快照批（`mode="catalog"`） | 真实联网（API Key） | **另签采集授权**（须先定环境） |
| **7C-1** | 2027 年 3 月初离线规划与切片冻结 | 纯离线 | 无（产出冻结哈希表供下批签认） |
| **7C-2** | `update` 队列分片采集（25,531 款，建议 26 片） | 真实联网（匿名） | **另签采集授权**（逐片/分波次解冻） |
| **7C-3** | `rescan` 队列分片采集（184,385 款，建议 47 片） | 真实联网（匿名） | **另签采集授权**（分波次/多日滚动） |
| **7C-4** | `new` 队列分片采集（待 `7C-0` 实算） | 真实联网（匿名） | **另签采集授权** |
| **7C-5** | 新增 302 登录态补采小批（及可选存量重刷） | 本机登录态（按需） | **另签登录态授权** |
| **7D** | 全系列合库验收、发布切换与旧版归档批 | 纯离线（+云核销如适用） | **另签双月发布授权** |

---

### 批次 7A｜离线工程改造批（方案 B 与防覆写补强）

- **目标**：实现 `update_html_policy`（`all`/`skip_auth`/`missing_only`）、永久排除受控名单、`plan_retry_gap` 历史穿透排除，并打通 `plan → collect → ledger → package → verify` 全链路，确保默认零漂移。
- **输入与前置条件**：
  - 干净本地工作树（`git status --porcelain` 为空），记录开工前 `HEAD` 提交号作回滚基线；
  - 85 批混合验证库只读路径（仅用于只读规划计数验收，打开方式强制 `mode=ro&immutable=1`）。
- **写入白名单（仅允许修改/新增以下路径）**：
  1. `steam/plan.py`：
     - `plan_incremental`（[attachment_10_steam_plan_py.txt:L335-L496](file:///C:/Agent/UR/_工作台/_tmp/consult_20270101_02/attachment_10_steam_plan_py.txt#L335-L496)）：新增 `update_html_policy="all"`（允许 `"all" | "skip_auth" | "missing_only"`）与 `exclude_html_appids=()`（复用 `load_appid_file`，[L551-L598](file:///C:/Agent/UR/_工作台/_tmp/consult_20270101_02/attachment_10_steam_plan_py.txt#L551-L598)）。
       - `all` 且无 `exclude_html_appids`：输出 JSON 字节与 `plan_sha256` 逐字节不变（不新增顶层键）。
       - `skip_auth`：只读查询旧库，对满足任一条件的 `admissions` 款设置 `target_stages=["review:all","review:english","review:schinese","detail"]`（其余保持 `None`）：① `stage_status`（`stage='html' AND arg='english'`）的 `last_good_batch` 对应 `batches.protocol='rv-s1-b0.2'`；② `stage_status` 当前 `failure` 属 `DEFAULT_AUTH_EXCLUDE_FAILURES`，或 `requests JOIN batches` 曾有 `protocol='rv-s1-b0.2' AND stage='html' AND failure IN DEFAULT_AUTH_EXCLUDE_FAILURES`；③ 命中 `exclude_html_appids`。
       - `missing_only`：条件①扩为 `stage_status`（`stage='html' AND arg='english'`）中 `status='OK'` 的全部已准入款，条件②③同上。
     - `plan_retry_gap`（[attachment_10_steam_plan_py.txt:L655-L774](file:///C:/Agent/UR/_工作台/_tmp/consult_20270101_02/attachment_10_steam_plan_py.txt#L655-L774)）：补强历史终态排除——除过滤当前 `gaps.failure` 外，额外从 `requests JOIN batches` 查出曾在 `rv-s1-b0.2` 落过 `exclude_failure_set` 的 AppID 并强制排除（双重防护，防 `SITE_ERROR` 被冲掉后误入队）；〔可选，待用户拍板：增加 `refresh_auth_ok=False` / `include_auth_ok_before=None` 供日后用户主动发起存量登录态标签重刷时切片〕。
  2. `steam/collect.py`：
     - `validate_plan`（[attachment_11_steam_collect_py.txt:L593-L605](file:///C:/Agent/UR/_工作台/_tmp/consult_20270101_02/attachment_11_steam_collect_py.txt#L593-L605)）：当 `cohort == "update"` 时，除 `targets is None` 外，放行规范列表 `["review:all", "review:english", "review:schinese", "detail"]`（仍强约束 `force_full == 1`）；`rescan`/`new`/`shard`/`bench` 仍强制 `targets is None`。
  3. `steam/ledger.py`：
     - `add_sample`（[attachment_12_steam_ledger_py.txt:L540-L567](file:///C:/Agent/UR/_工作台/_tmp/consult_20270101_02/attachment_12_steam_ledger_py.txt#L540-L567)）与 `ingest_plan`（[L570-L598](file:///C:/Agent/UR/_工作台/_tmp/consult_20270101_02/attachment_12_steam_ledger_py.txt#L570-L598)）：允许 `cohort == "update"` 将上述 4 阶段列表以 canonical JSON 写入 `sample.target_stages`，初始仍只排入 `("review", "all")`（保持 `review/all` 失败不扩散的短路保护）。
     - `advance`（[attachment_12_steam_ledger_py.txt:L670-L673](file:///C:/Agent/UR/_工作台/_tmp/consult_20270101_02/attachment_12_steam_ledger_py.txt#L670-L673)）：在 `stage == "detail"` 且 `result["gate"] == "eligible"` 准备排入 `("html", "english")` 前，查 `sample.target_stages`；若非空且不含 `"html"`（及 `"html:english"`），直接返回不入队。
  4. `steam/package.py`（**本次源码实查确认必改**）：
     - `_validate_v2_jobs`（[attachment_16_steam_package_py.txt:L776-L777](file:///C:/Agent/UR/_工作台/_tmp/consult_20270101_02/attachment_16_steam_package_py.txt#L776-L777)）：`cohort == "update"` 除 `target_stages is None` 外，放行规范 JSON `["review:all","review:english","review:schinese","detail"]`（仍要求 `force_full == 1`）。
     - `_expected_tasks`（[attachment_16_steam_package_py.txt:L630-L648](file:///C:/Agent/UR/_工作台/_tmp/consult_20270101_02/attachment_16_steam_package_py.txt#L630-L648)）及调用处（[L787](file:///C:/Agent/UR/_工作台/_tmp/consult_20270101_02/attachment_16_steam_package_py.txt#L787)）：传入 `target_stages`；若非空且不含 `"html"`/`"html:english"`，`detail.gate == "eligible"` 时不把 `("html", "english")` 加入期望集合。
  5. `steam/verify.py`：
     - `_plan_command` 与 `main`（[attachment_15_steam_verify_py.txt:L313-L354](file:///C:/Agent/UR/_工作台/_tmp/consult_20270101_02/attachment_15_steam_verify_py.txt#L313-L354)、[L580-L625](file:///C:/Agent/UR/_工作台/_tmp/consult_20270101_02/attachment_15_steam_verify_py.txt#L580-L625)）：在 `plan --db` 增量分支透传 `--update-html-policy {all,skip-auth,missing-only}`（默认 `all`）与 `--exclude-html-appids <file>`。
  6. 受控永久排除名单文件（入版本库留痕，推荐路径 `config/steam_html_permanent_exclude.json`，格式兼容 `load_appid_file` 的 `{"appids": [...], "notes": {...}}`；具体路径待用户拍板）：列入已定 11 款 AppID（`12140`、`115320`、`212410`、`234080`、`239250`、`282530`、`301120`、`830640`、`1023970`、`1599340`、`3061570`）。
  7. `tests/` 下新增阶段 7 离线回归测试（不改动既有测试对 R1/R3/R4、S1–S6 的断言）。
- **不可动项**：
  - `steam/model.py`、`steam/export.py`（除非用户在拍板项中要求修改正式发布 `scope`/字典文案）、`steam/report.py`（已核无阻断）、17 张表 DDL 与 CSV 表头；
  - `归档\` 全部既有归档、`_scratch\6C_20261226\`、`_scratch\7c_20261231\`、`交付\`；
  - 仓外凭据文件与 Steam API Key 文件（零接触）。
- **请求预算与硬顶**：**0 次外部请求**（纯离线，硬顶 0）。
- **停止条件**：任何既有单测失败；默认 `all` 策略的计划字节/哈希发生漂移；对既有 78 批纯匿名或 85 批混合系列 `audit-series` 出现任何不兼容；改码触及 `model.py`/`export.py` 17 表结构。
- **验收标准与固定输入验收样例（T1–T7，随规划冻结）**：

| 编号 | 固定输入 | 期望输出与判定 |
|---|---|---|
| **T1 默认零漂移** | 不传 `--update-html-policy`（或显式 `all`）、不传排除文件，对既有合成库跑 `plan_incremental`；并跑全套既有单测 | 输出字节与 `plan_sha256` 与改动前逐字节相等；全套既有单测全绿（不低于前序基线） |
| **T2 85 批实库只读计数** | `mode=ro&immutable=1` 打开 85 批混合验证库，输入 T0 目录 210,393 ID，传入 11 款永久排除文件，分别跑 `skip_auth` 与 `missing_only` | `update` 总数均 25,531；`skip_auth` 下跳过 HTML（4 阶段）恰 **2,298 款**（2,287 登录 OK + 8 `SITE_ERROR` + 2 `HTTP_302` + `830640`），照抓 HTML（`target_stages=None`）恰 **23,233 款**；`missing_only`（含同一排除文件）跳过恰 **25,531 款**（不传排除文件则为 **25,528 款**，仅剩 `12140`/`234080`/`830640`）；原库目录无 `-wal`/`-shm` 生成 |
| **T3 账本 4/5 阶段派发与短路** | 离线假 transport 跑 1 片混合 `update` 分片：含普通 5 阶段款、跳过 HTML 4 阶段款、以及两类各 1 款 `review/all` 失败 | 普通款执行 5 项（三语 review + detail + html）后 `DONE`；跳过 HTML 款 `detail` 判 `eligible` 后只执行 4 项即 `DONE`（0 次 html 请求）；`review/all` 失败的两款均不派发 `english`/`schinese`/`detail`；`seal-shard` 与 `metrics-shard` 退出 0 |
| **T4 验包负向守卫** | 篡改上述归档 `sample.jsonl` 中某 4 阶段 `update` 项的 `target_stages` 为非法列表（如 `["html"]` 或 `["review:all"]`），或给 4 阶段项多插一条 `html` job | `collect.validate_plan` / `package.verify_bundle` 均拒绝（退出 2，报 `PLAN_TARGET_STAGES`/`COHORT`/`MISSING_OR_EXTRA_JOB`） |
| **T5 合库状态保持与防覆写** | 小型离线三批系列（匿名基线 + `rv-s1-b0.2` 补采含恢复款与 `SITE_ERROR` 款 + 含跳过 HTML 的匿名 `update` 批） | 恢复款：`reviews`/`details`/`texts` 刷新至第 3 批时间，`games.html_status='OK'`，`tags` 序列与 `game_fts` 不变，`tags_verified_at` 保持第 2 批时间戳，`gaps` 零新增；`SITE_ERROR` 款：`reviews`/`details` 刷新，`stage_status.failure` 与 `gaps.failure` **仍为 `'SITE_ERROR'`**；普通匿名 OK 款在本轮若新返 302，正常翻 `RETRY` 进 `gaps` 并可被 `plan_retry_gap` 选中 |
| **T6 历史穿透排除防护** | 人工构造一枚将历史 `rv-s1-b0.2` `SITE_ERROR` 款的 `stage_status.failure` 改回 `HTTP_302` 的合成库，再跑 `plan_retry_gap` | 因历史 `requests JOIN batches` 已记过 `rv-s1-b0.2` `SITE_ERROR`，`plan_retry_gap` 仍选出 **0 款**（验证防覆写双保险） |
| **T7 审计与逐字节重建** | 对 T5 的三批合成系列依次执行 `verify.py build-series → audit-series → rebuild-series` | 三命令均退出 0，`rebuilt.byte_identical=true`，17 张逻辑表与 17 张 CSV 表头零变化 |

- **验收与审核**：按《工序卡：技能工程》，7A 涉及 `plan`/`collect`/`ledger`/`package`/`verify` 多个核心模块且影响后续全量采集数据完整性，建议纳入**常规核验或独立外审**（过独立代码 diff 复核后本地提交，不推送）。
- **回滚点**：开工前记录的干净 Git `HEAD` 提交号（单批一个或逻辑清晰分拆的本地提交，`git revert` / `git reset` 可一键回退；零数据文件变动）。

---

### 批次 7B｜正式首版累积库（v1）发布批

- **目标**：按《草案 B》把已签认的 85 批混合验证库正式落地为首版正式累积库，确立 `交付\` 基准，供下游消费与后续双月 `plan_incremental --db` 指向。
- **输入与前置条件**：
  - 用户签认《草案 B》并单独签发「正式首版发布授权」；
  - 候选库 `_scratch\7c_20261231\series_20261231\mixed_series\` 完整可读；
  - 全部 85 个源归档（`归档\steam-6a-20261223-cat-001\`、6C `p-001..p-077`、阶段 4 冒烟、登录态首轮 `p-001..p-006`）哈希与侧车一致。
- **落地方式（两条路径对比，待用户二选一）**：
  - **推荐路径（零重算迁入 + 全量独立审计）**：由于 85 批验证库内 `manifest.json` 的 `included_batches[*].archive` 均已指向 `归档\...` 相对路径（[attachment_13_steam_export_py.txt:L688-L706](file:///C:/Agent/UR/_工作台/_tmp/consult_20270101_02/attachment_13_steam_export_py.txt#L688-L706)），直接将 `mixed_series\` 完整复制至 `交付\Steam_累积_steam-series-0dea7eee63d0b07e\`，对目标目录执行独立 `audit-series` + `rebuild-series` + 静态泄露复核 + 只读设权，保留原 `series_id`、`manifest_sha256`、`sqlite_sha256` 逐字节不变，并在 `交付\RELEASE_INDEX.json` 与首版发布回执中正式登记生效（省去约 30 分钟重 build；仅留 `manifest.scope` 沿用现行字符串）。
  - **备选路径（改 `scope`/字典文案后重建）**：若用户要求正式版 `manifest.json` 的 `scope` 与 `字段字典.md` 去掉「仅限本机复核」字样，则在 7A 增加发布态文案开关后，直接向 `交付\Steam_累积_<series_id>\` 重新跑一遍 `build-series → audit-series → rebuild-series`（耗时约 72 分钟〔实测基线〕，`manifest_sha256` 将变化，`sqlite_sha256` 不变）。
- **写入白名单**：`交付\Steam_累积_steam-series-0dea7eee63d0b07e\`、`交付\RELEASE_INDEX.json`（或用户选定的清单文件名）、`过程记录\` 本批发布回执。
- **不可动项**：`归档\` 全部 85 个源归档；`_scratch\7c_20261231\` 与 `_scratch\6C_20261226\`（首版签收稳定前先保留原验证现场）；`steam/`、`tests/`。
- **请求预算**：0 次外部请求。
- **停止条件**：`audit-series` 或 `rebuild-series` 非零退出；`manifest_sha256`/`sqlite_sha256` 与已签回执不符（推荐路径下）；静态泄露扫描出现非白名单命中；磁盘剩余空间不足（要求执行前 ≥ 15 GiB）。
- **验收标准**：`audit-series` 退出 0、`rebuild-series` 退出 0 且 `rebuilt.byte_identical=true`；17 张逻辑表计数与 [attachment_07_scale_receipt.md:L87-L106](file:///C:/Agent/UR/_工作台/_tmp/consult_20270101_02/attachment_07_scale_receipt.md#L87-L106) 逐表相等；`SHA256.txt` 与实算一致；目录文件已设只读属性。
- **回滚点**：删除未生效的新建 `交付\Steam_累积_...` 目录（`_scratch\7c_20261231\series_20261231\mixed_series\` 原件完好未删）。

---

### 批次 7C｜2027 年 3 月初首轮双月采集批包

> **时间序硬闸（必守）**：`export._ordered_bundles`（[attachment_13_steam_export_py.txt:L641-L643](file:///C:/Agent/UR/_工作台/_tmp/consult_20270101_02/attachment_13_steam_export_py.txt#L641-L643)）要求同一系列内所有归档满足 `current.started >= previous.stopped`。因此 `7C-0` → `7C-2` → `7C-3` → `7C-4` → `7C-5` 及其内部每一片**必须严格串行、时间互不重叠**，绝不可并行跑两片（哪怕本机与云端跨机也不允许重叠）。

#### 子批 7C-0｜新目录快照批（`mode="catalog"`）

- **目的**：拉取 2027 年 3 月初最新官方仅游戏目录，作为正式 `mode="catalog"`（`fetch_catalog=1`、0 样本）归档封包并排入后续 `archives.txt`，确保 `_project_catalogs`（[attachment_13_steam_export_py.txt:L752-L808](file:///C:/Agent/UR/_工作台/_tmp/consult_20270101_02/attachment_13_steam_export_py.txt#L752-L808)）正常更新全库 `catalog_present`/`catalog_absent_since` 与新增款的目录元数据。
- **输入与前置条件**：另签 `RV-7C-CAT-202703` 独立采集授权单；干净工作树；根目录 Steam API Key 仅本机内存使用（不入云、不落盘；注：若主干后续选云端运行，目录批仍建议在本机执行，避免 Steam API Key 上云）。
- **批次命名**：`steam-7-202703-cat-001`；协议 `rv-s1-b0.1`、`mode="catalog"`、`fetch_catalog=true`、`concurrency=1`。
- **写入白名单**：`_scratch\steam-7-202703-cat-001\` 及 `.once`、`归档\steam-7-202703-cat-001\`、`_scratch\7_202703\` 过程日志。
- **不可动项**：`steam/`、`tests/`、`交付\`、既有 85 个归档。
- **请求预算与硬顶**：T0 目录 210,393 款实测 6 次（每页 50,000 款 + 1 次 `tail`）；2027 年 3 月初预计 6–7 次〔待核〕；硬顶 `max_calls=15`、`window_seconds=600`。
- **停止条件**：任何 401/403/429/`SECRET_GUARD`/`TLS`/`CREDENTIAL` 即停；`tail` 未完成或目录总数较 210,393 异常骤降超过 5% 即停核查。
- **验收标准**：`collect.py start` 终态 `DONE`、`seal-shard` 与 `metrics-shard` 退出 0、存在无错 `catalog/tail` 尝试、导出目录 AppID JSON（供 7C-1 使用）并记录唯一数与增减量。
- **回滚点**：未并入系列前仅删除/隔离本批 `_scratch` 与 `归档`（正式库与 85 批基底零改动）。

#### 子批 7C-1｜离线规划与切片冻结

- **输入与前置条件**：`7B` 正式库 `交付\Steam_累积_...\steam.sqlite`（只读 `mode=ro&immutable=1`）+ `7C-0` 导出的最新目录 AppID 列表 + 版本库内 11 款永久排除文件。
- **执行动作**：以 `verify.py plan --db ... --catalog ... --update-html-policy skip-auth --exclude-html-appids <受控文件> --cohort <update|rescan|new> --shard-size <N> --batch-id steam-7-202703 --out-dir _scratch\7_202703\plans` 分别产出三大队列的规范切片计划，并离线核对 `plan_sha256`、`config_sha256` 与队列互斥/并集守恒，编入 `7C-2/3/4` 各自授权单。
- **写入白名单**：`_scratch\7_202703\plans\` 与离线规划核对回执。
- **请求预算**：0 次。
- **验收标准**：`update` = 25,531（4 阶段 2,298 + 5 阶段 23,233）、`rescan` = 184,385、`new` = 实测新增款数；三队列两两互斥、无未分类 `unclassified` 遗漏；所有计划通过 `verify.py plan --plan <file>` 与 `BatchConfig.from_file` 回读。

#### 子批 7C-2｜`update` 队列分片采集（25,531 款）

- **切片与参数**：建议 `shard_size=1,000` 款/片 → **26 片**（`steam-7-202703-update-001` … `026`，前 25 片各 1,000 款，尾片 531 款）；`protocol=rv-s1-b0.1`、`mode="incremental"`、`fetch_catalog=false`、`concurrency=4`、`review_min_gap_s=0.6`、`store_min_gap_s=1.0`、`reserve_seconds=45`（运行环境定后再最后锁参）。
- **请求预算算式与硬顶**：
  - 确定正常请求：`23,233 × 5 + 2,298 × 4 = 125,357` 次（含 2,298 款 `skip_auth` 不发 HTML）；
  - 单片正常请求 ≤ 5,000 次（尾片 ≤ 2,655 次），预估未压缩归档 ~140–170 MiB〔待核，6C §7.4 未算，参考 6C 最大片 `p-002` 1,035 HTML 占 143.09 MiB〕；
  - 单片硬顶 `max_calls=5,500`（尾片 `3,000`），26 片总硬顶 **140,500 次**；单片 `window_seconds=3,600`（按 6C 云端 ~120 次/分估算需 ~40–45 分钟/片〔待核〕；若选本机，首片实测后再校窗口）。
- **前置与授权**：须另签 `RV-7C-UPD-202703` 采集授权包（列明 26 片冻结 `plan_sha256`/`config_sha256`、逐片硬顶、总有效窗、环境及若用云端的租机授权）；**首片 `update-001` 单独实跑并经管家复验通过（核实 4 阶段款 0 HTML 请求、5 阶段款正常抓 HTML、未压缩体积 < 350 MiB）后，才解冻后续分片**。
- **写入白名单**：`_scratch\steam-7-202703-update-NNN\`、`_scratch\7_202703\`、`归档\steam-7-202703-update-NNN\`（若用云端则含授权单列明的专用临时桶，拉回后校验 SHA-256）。
- **停止条件（沿用 6C 硬停线与暂停线，见 [attachment_06_6c_receipt.md:L60-L72](file:///C:/Agent/UR/_工作台/_tmp/consult_20270101_02/attachment_06_6c_receipt.md#L60-L72)）**：
  - 片内硬停：任意 `401`/`403`/`429`/`CHALLENGE`/`SECRET_GUARD`/`TLS`/`CREDENTIAL`/`INTERNAL`/`CLOCK`/`CHECK` 即停，不启后片；
  - 片间门禁暂停：系统残差率 `residual_system_ratio ≥ 1%`、非 302 单品失败率 `≥ 5%`、HTML 302 率 `≥ 30%`（6C 基线仅 9.00%，本轮已排除 2,298 款后预期极低；若新 302 突增至 ≥ 5% 即提前预警复盘）、单片未压缩体积 `≥ 350 MiB`（硬限 512 MiB）、本机磁盘剩余 `< 30 GiB`。
- **验收标准**：26/26 片 `terminal_state=DONE`、`seal-shard` 与 `metrics-shard` 退出 0、零停线码、无 `REQUEST_AFTER_BLOCK`、抽核/全核 4 阶段款 `html` attempts 为 0。
- **回滚点**：未并入系列前隔离当轮归档；若中途某片停线，仅对滞留账本按 `close-abandoned`（离线）封存留证，不污染正式库。

#### 子批 7C-3｜`rescan` 队列分片采集（184,385 款）

- **切片与参数**：建议 `shard_size=4,000` 款/片 → **47 片**（`steam-7-202703-rescan-001` … `047`，前 46 片各 4,000 款，尾片 385 款）；参数同匿名主干。
- **分波次/多日策略**：因总量大（184,385 款），建议拆为 **3–4 个受控波次（或跨 2–4 日）**推进：
  - **校准波（前 3–5 片，含低 AppID 段）**：先跑并复验真实双月跨线率（从 `<100` 涨过线的比例）、实际请求倍数与单片体积；若发现低段跨线率高导致单片逼近 5,500 请求或 350 MiB，可于剩余波次前重切未启动片段的 `shard_size`（绝不重跑已封存片）；
  - **主体滚动波**：按日或按 10–15 片为一个验收窗口，每波结束做本地拉回、SHA-256 与 `metrics-shard` 复验。
- **请求预算算式与硬顶**：
  - 正常请求下界：`184,385 × 1 = 184,385` 次；按双月新增跨线率 `r`（假设 0.5%–2%〔待核〕）+ 127 款历史未决项（约 400–600 次），预计正常总请求 **185,000–200,000 次**〔待核，以校准波实测修正〕；
  - 单片硬顶 `max_calls=5,500`（尾片 `1,000`），47 片总硬顶 **254,000 次**；单片 `window_seconds=3,600`。
- **前置与授权**：须另签 `RV-7C-RES-202703` 采集授权包（且须在 `7C-2` 全部关账停稳之后启动，保证时间戳严序）。
- **停止条件、写入白名单、验收标准与回滚点**：同 `7C-2`；重点额外核查 127 款历史未决项（98 `detail_unknown` + 25 `date_unknown` + 4 `review_unknown`）的当轮变化明细（只披露不强改口径）。

#### 子批 7C-4｜`new` 队列分片采集（量级待 `7C-0` 落地实算）

- **切片与参数**：待 `7C-0` 跑出精确新增 AppID 数 `N_new` 后（经验估算 2,500–4,500 款〔待核〕），按 `shard_size=2,500` 切片（预计 1–2 片：`steam-7-202703-new-001…`）。
- **请求预算算式与硬顶**：按 `1.1–1.5 × N_new` 估正常请求（约 3,000–6,000 次〔待核〕），单片硬顶 `max_calls=5,000`、`window_seconds=3,600`。
- **前置与授权**：须在 `7C-3` 全部关账停稳之后启动，另签 `RV-7C-NEW-202703` 授权单（或与 `7C-3` 收尾同包审批但时间严序分离）。
- **验收标准**：`DONE`、`seal-shard`/`metrics-shard` 退出 0、新增款准入与 302 数量清晰统计。

#### 子批 7C-5｜按需登录态补采小批（新增 302）& 可选存量标签重刷

- **触发条件与衔接**：
  - **路径 A（新增 302 补采）**：在 `7C-2/3/4` 临时试合库（或直接对 `7C-2/3/4` 归档扫描）统计出本轮新产生的已准入 `HTTP_302` 缺口数 `M_302`（含 `new`/`rescan` 新过线款及极少数新挂年龄门的存量款；外推约 30–100 款〔待核〕）。若 `M_302 > 0`，由用户另签本机登录态小批授权单（沿用 [attachment_05_spec_v2_signed.md](file:///C:/Agent/UR/_工作台/_tmp/consult_20270101_02/attachment_05_spec_v2_signed.md) 全部硬约束：`rv-s1-b0.2`、仅 Windows 本机、单线程 `≥2.6 s` + `0–0.6 s` 抖动、`html_tags_only` 投影、DPAPI 仓外凭据、凭据 `import` 及如需 1 次 `cred check` 须明文写入授权单）；`plan_retry_gap` 传入 11 款永久排除文件，按 `steam-7-auth-202703-p-NNN` 切片（≤500 款/片，`max_calls = 2 × 款数`）。补回成功后，下一轮（2027 年 5 月）将自动归入 `skip_auth` 跳过集合。
  - **路径 B（存量 2,287 款登录态标签重刷，不设固定周期）**：每轮双月常规更新完成后，管家向用户简报 `tags_verified_at` 距今时长及新增 302 概况；**仅当用户主动决定有必要重刷时**，另行签发独立登录态刷新授权包（参考首轮实测 2,290 款 ≈ 100 分钟、分 5–6 片）。本草案不预排此项。
- **停止条件与安全底线**：沿用 v2 规格第 6 节三层错误码与静态泄露零容忍（任一 1 层停线码立即停片留现场，不自动续跑）。

---

### 批次 7D｜双月验收、累积合库与发布切换批

- **输入与前置条件**：`7C-0` 至 `7C-5`（如有）所有归档已拉回本机并逐片通过 `verify.py metrics-shard` 与 SHA-256 校验；干净工作树；本机磁盘剩余空间 ≥ 30 GiB。
- **执行步骤**：
  1. 编制新有序归档清单 `_scratch\7_202703\series\archives.txt`（严格时间序：既有 85 批 → `7C-0` 目录批 → `7C-2` `update` 全片 → `7C-3` `rescan` 全片 → `7C-4` `new` 全片 → `7C-5` 登录态小批）；
  2. 先在隔离目录 `_scratch\7_202703\series\candidate\` 执行 `verify.py build-series` → `audit-series` → `rebuild-series`；
  3. 跑只读语义对账脚本（核对 17 表计数守恒、原 2,287 登录态款 `html_status` 保持 `OK` 且 `tags_verified_at` 未被冲刷、11 款永久排除 `stage_status.failure` 未被覆写、`catalog_present`/`catalog_absent_since` 更新准确、`new` 款 `catalog_batch_id` 指向 `7C-0`、`gaps` 增量变化逐项解释、4 类已知形态边界更新读数）；
  4. 执行静态凭据与原始 HTML 泄露终检（若本轮执行了 `7C-5`，必跑全量内存凭据扫描）；
  5. 向用户提交双月验收回执并申请**发布切换签认**；
  6. 获签后按《草案 B》第三节切换 `交付\`（旧正式版移入历史归档目录，新版迁入 `交付\Steam_累积_<new_series_id>\`，设只读，更新发布清单）；
  7. 若 7C 使用了云端资源，获签后执行云端六项核销（VM、盘、IP、快照、桶、专用 SA 全部回读为空，参考 [attachment_06_6c_receipt.md:L231-L246](file:///C:/Agent/UR/_工作台/_tmp/consult_20270101_02/attachment_06_6c_receipt.md#L231-L246)）。
- **写入白名单**：`_scratch\7_202703\series\`、`过程记录\` 本轮验收与发布回执；**仅获签后**允许写 `交付\` 与历史版本归档目录。
- **验收标准**：`build/audit/rebuild-series` 三命令均退出 0、`rebuilt.byte_identical=true`、17 张表与 CSV 表头零变更、语义对账 `passed=true`、静态泄露扫描 `passed=true`、旧版归档完整可回读。
- **回滚点**：切换前旧正式版完好位于 `交付\`；切换后旧正式版完整存于历史归档目录，随时可整目录切回。

---

## 四、预算、工期与运行环境影响对比

> **硬声明**：以下凡基于外推或跨环境换算的耗时与请求量均标注 `〔待核〕`，**不作为排期承诺**；真实排期须待运行环境敲定并由首片/校准波实测修正。

### 4.1 实测锚点与首轮双月预算算式

| 模块 | 确定/实测基线 | 2027 年 3 月初正常请求算式 | 建议分片与硬顶 | 备注 |
|---|---|---|---|---|
| `7C-0` 目录 | T0 210,393 款实测 6 次 | `ceil(N_cat / 50000) + 1` ≈ 6–7 次〔待核〕 | 1 片，硬顶 15 | 仅需 Steam API Key |
| `7C-2` `update` | 85 批库实测 25,531 款 | `23,233 × 5 + 2,298 × 4 = 125,357` 次（确定） | 26 片（1,000/片），硬顶 140,500 | 较原 `all` 省 2,298 次必败 HTML；若未来切 `missing_only` 则为 102,124 次，再省 23,233 次及约 3.2–3.5 GiB 未压缩 HTML〔待核〕 |
| `7C-3` `rescan` | 85 批库实测 184,385 款 | `184,385 + 跨线款 × ~4 + 未决 127 × ~3` ≈ 185,000–200,000 次〔待核〕 | 47 片（4,000/片），硬顶 254,000 | 校准波（前 3–5 片）实测跨线率后定型 |
| `7C-4` `new` | 待 `7C-0` 实算 | `N_new × (1.1–1.5)` ≈ 3,000–6,000 次〔待核〕 | 约 1–2 片（2,500/片），硬顶 5,000/片 | 参考 B6-B 新增 50 款全 0 评 |
| `7C-5` 新增 302 | 6C 302 率 9.00%；登录实测 ~23 款/分 | `M_302 × 1` ≈ 30–100 次〔待核〕 | 1 片（≤500/片），硬顶 `2 × M_302` | 仅本机，约 2–5 分钟〔待核〕 |
| **匿名主干合计** | 6C 全量实测 328,000 次 / 77 片 | **约 31.3 万 – 33.1 万次**〔待核〕 | **约 75–77 片**，总硬顶 ~40.5 万次 | 硬顶仅为重试留白，非预期实耗 |
| **离线合库重建** | 85 批本机实测 72.5 分钟、峰值 ~4.7 GiB | 增至 ~161 批后预计 **2–3 小时**〔待核〕 | 本机离线下跑完 | 需预留 ≥ 30 GiB 磁盘空间 |

### 4.2 运行环境待定：本机匿名 vs 6C 式 GCP 云匿名对比

| 维度 | 方案 I：沿用 6C 式 GCP 美区云匿名（`us-central1-a`） | 方案 II：本机匿名直连 |
|---|---|---|
| **出口一致性与数据覆盖** | **与 6C 完全一致（美区匿名）**；保留 23,233 款美区可采覆盖（含 `235460` 等美区可看、港区锁区款），6C 门禁阈值可直接复用 | **出口变更风险高〔待核〕**：若本机出口在港区/非美区，部分原美区 OK 款可能新出现锁区 `HTTP_302` 或地区限制，导致缺口反弹 |
| **吞吐与工期〔待核，非排期〕** | 6C 实测 `c4` 98.86–152.23 次/分（均 ~120 次/分）；32 万次纯跑约 **45–50 小时**〔待核〕（约 2–3 天连跑），不占本机带宽与电源 | 本机 `c4` 长时吞吐**未实测**〔待核〕；若按 80–110 次/分估且避开日常用机时段，拆 4–6 天滚动〔待核〕，受家庭网络波动与本机休眠/断电影响 |
| **费用与运维成本** | 有云 VM + 临时 GCS 桶少量费用〔待核，参考 6C 账单〕；须走建桶、建专用 SA、上传/拉回、六项云核销全流程 | **零云费用**，无拉回与云核销步骤；但需处理本机防休眠、长时占网及可能的本地 IP 限流风险 |
| **安全与凭据边界** | **目录批（Steam API Key）与登录态小批（Cookie）仍绝不上云，必须在本地跑**，仅匿名业务片上云；云端与本机严禁时间重叠 | 全流程本机，零上云面；但同样严禁不同批次重叠 |
| **额外授权要求** | 须另签「云资源租用/建桶/专用 SA 授权」与「六项核销」 | 免租机授权；但首次本机匿名长跑前建议加 1 片小样校准本机出口 302 率与速率 |

---

## 五、风险清单与回滚策略

| 编号 | 风险与来源 | 影响 | 缓解与回滚措施 |
|---|---|---|---|
| **R1** | **`package.py` 两处硬拦漏改**（本次源码实查：`package.py:L630-648, L776-777`） | 4 阶段 `update` 分片在 `seal-shard`/`verify_bundle` 直接报 `COHORT` 或 `MISSING_OR_EXTRA_JOB` | 已明确列为 7A 必改项，并设验收样例 T3/T4 覆盖正反两向 |
| **R2** | **`SITE_ERROR` 永久排除被匿名 302 覆写**（[attachment_01_carbon_receipt.md:L5, L28](file:///C:/Agent/UR/_工作台/_tmp/consult_20270101_02/attachment_01_carbon_receipt.md#L5)） | 8 款 `SITE_ERROR` 重新进入登录态队列，违反「不二次尝试」硬约束 | 双保险：① `skip_auth` 不对这 8 款发匿名 HTML；② `plan_retry_gap` 穿透查 `requests JOIN batches` 历史终态（验收样例 T5/T6） |
| **R3** | **目录批未正式封包入系列**（[attachment_01_carbon_receipt.md:L112-L113](file:///C:/Agent/UR/_工作台/_tmp/consult_20270101_02/attachment_01_carbon_receipt.md#L112-L113)；`export.py:L752-808`） | `catalog_present`/`catalog_absent_since` 不更新，`new` 款缺失 `directory_name` 与 `catalog_batch_id` | 强制独立执行 `7C-0`（`mode="catalog"`），并将其排在当轮 `archives.txt` 首位；`7D` 对账必检 `catalog_batch_id` |
| **R4** | **批次时间重叠触发 `OUT_OF_ORDER`**（`export.py:L641-643`） | 合库直接拒收，已采归档无法直接并入同一系列 | 全流程硬锁严格串行（一片 `DONE` 并停稳后才启下一片）；本机与云端严禁跨机并发 |
| **R5** | **消费端直扫 `details` 踩 502 行非准入陷阱**（[attachment_01_carbon_receipt.md:L102](file:///C:/Agent/UR/_工作台/_tmp/consult_20270101_02/attachment_01_carbon_receipt.md#L102)） | 把 477 款 `pre_2010` 与 25 款 `date_unknown` 混入已准入游戏分析 | 写入《草案 B》消费须知，要求下游一律以 `default_games`/`admissions` 为主表联接 |
| **R6** | **`status=OK` 内 4 类数据形态边界被误读**（1,593 非拉丁回退、3 款零文本、48 空 `genres`、7 Demo 尾缀，[attachment_06_6c_receipt.md:L170-L204](file:///C:/Agent/UR/_工作台/_tmp/consult_20270101_02/attachment_06_6c_receipt.md#L170-L204)） | 下游英文检索/统计失真或 `INNER JOIN texts` 漏掉 3 款游戏 | 保持只披露不改口径，每轮 `7D` 验收回执更新这 4 项计数并在《草案 B》明示 `LEFT JOIN` 与语种自检提示 |
| **R7** | **全量累积合库耗时与磁盘膨胀**（85 批已达 72.5 分钟、4.7 GiB 峰值内存、1.02 GB SQLite） | 叠加至 161 批后建库/审计/重建耗时升至 2–3 小时〔待核〕，若磁盘不足导致重建中断 | 开工前预检本机剩余空间 ≥ 30 GiB；仅在收齐整轮归档后做一次完整 `build/audit/rebuild`，中间不逐片全量合库；如未来体积/耗时接近瓶颈，可在后续波次启用 `missing_only` 档省 HTML 膨胀 |
| **R8** | **新正式版发布后发现隐性回归** | 下游读取异常版本 | 遵循《草案 B》旧版整目录归档保留原则，随时可零重算将旧正式版切回 `交付\` |

---

# 草案 B：《Steam 正式累积库与发布契约草案（首版）》

> **文档性质**：正式发布契约首版草案（待用户审定签认）。
> **适用范围**：Remote Viewers Division 项目本机交付的 Steam 正式累积库（`rv-steam-local-3`）；不包含 Sensor Tower（ST）线与下游研究报告。

## 一、正式累积库定义与目录结构

### 1.1 正式累积库的定义

1. **物理形态**：一套由若干不可变封存原包（`归档\` 下的 `steam-batch-evidence-2` 分片 ZIP）按严格时间顺序经 `verify.py build-series` 确定性构建、并通过 `audit-series` 与 `rebuild-series`（`rebuilt.byte_identical=true`）独立验真的**只读快照目录**。
2. **数据版本与边界**：
   - 数据库 schema 锁定 `rv-steam-local-3`（SQLite，含派生 `game_fts` 全文索引）；
   - 导出 17 张逻辑表及对应 17 张 UTF-8 BOM 无损 CSV（表清单见 `steam/export.py` `TABLES`，[attachment_13_steam_export_py.txt:L26-L45](file:///C:/Agent/UR/_工作台/_tmp/consult_20270101_02/attachment_13_steam_export_py.txt#L26-L45)）；
   - 允许混协议归档合入（`rv-s1-b0.1` 匿名主干 + `rv-s1-b0.2` 本机登录态标签补采），含 `b0.2` 批次时 `manifest.json` 顶层 `protocol="mixed"` 且 `included_batches[*]` 逐批标注实际 `protocol`（[attachment_13_steam_export_py.txt:L560-L570](file:///C:/Agent/UR/_工作台/_tmp/consult_20270101_02/attachment_13_steam_export_py.txt#L560-L570)）；
   - **不可变原则**：一经签认发布，目录内任何文件均设只读，严禁就地 `UPDATE`/`VACUUM`/手改；任何数据更新必须通过追加新封存原包、生成新 `series_id` 目录并执行发布切换完成。

### 1.2 版本命名与 `交付\` 目录结构

沿用代码既定 `export.series_target` 命名（[attachment_13_steam_export_py.txt:L620-L625](file:///C:/Agent/UR/_工作台/_tmp/consult_20270101_02/attachment_13_steam_export_py.txt#L620-L625)）：`Steam_累积_<series_id>`，其中 `<series_id>` 为 `steam-series-<16位小写十六进制>`，由有序批次列表、各批原包 SHA-256 与协议标识确定性哈希生成（同一组归档永远得同一 ID，不同内容绝不撞名）。

**`交付\` 目录只保留最新一版正式累积库**，结构如下：

```text
交付\
├── Steam_累积_<latest_series_id>\     # 唯一现役最新正式版（只读，不可就地修改）
│   ├── steam.sqlite                   # rv-steam-local-3 主库（含可重建 game_fts）
│   ├── manifest.json                  # 系列清单（批次列表、records、logical_sha256、文件哈希）
│   ├── SHA256.txt                     # manifest.json 独立摘要侧车
│   ├── 字段字典.md                     # 17 张表字段与读数口径说明
│   └── csv\                           # 17 张全量逻辑表 CSV
│       ├── admissions.csv
│       ├── aliases.csv
│       ├── batches.csv
│       ├── classifications.csv
│       ├── companies.csv
│       ├── default_games.csv
│       ├── details.csv
│       ├── games.csv
│       ├── gaps.csv
│       ├── observations.csv
│       ├── registry.csv
│       ├── requests.csv
│       ├── review_state.csv
│       ├── reviews.csv
│       ├── stage_status.csv
│       ├── tags.csv
│       └── texts.csv
├── RELEASE_INDEX.json                 # 正式发布总台账（记录当前版本指针、历史版本列表、归档路径、签认日期与回滚记录）
└── (历史小样 Steam_本机小样_20261222 等非累积正式版按现状单列或另行归档，不混入累积版指针)
```

### 1.3 旧版归档目录与保留策略

- **旧版归档位置**（建议默认路径，待用户拍板确认）：`归档\_正式库历史\Steam_累积_<old_series_id>\`（或 `交付\_历史版本\Steam_累积_<old_series_id>\`；**推荐放在 `归档\_正式库历史\`**，使 `交付\` 下物理层面真正只剩最新正式版目录与索引文件，杜绝下游误读旧目录）。
- **保留策略**：
  - 每次新正式版切换生效时，先将上一正式版整目录原子移入旧版归档目录，保持其原有只读属性、`manifest.json`、`SHA256.txt` 及 17 张 CSV 完整无损；
  - 默认保留**至少最近 3 个正式双月版本 + 正式首版（v1）**，满额前不删；任何历史正式版的删除或冷备迁移须由用户单独确认（且仍不触碰 `归档\` 下的原始分片 ZIP——只要源原包全在，任何历史版本均可随时由 `archives.txt` 重建）。
  - 同步在 `交付\RELEASE_INDEX.json` 留存每版的 `release_tag`（如 `v1-202701`、`v2-202703`）、`series_id`、`manifest_sha256`、`sqlite_sha256`、`batch_count`、`period`、`status`（`active`/`archived`/`rolled_back`）、`location`、`archives_list_path`、`signed_at`、`signed_by_note`。

---

## 二、首版（v1）发布步骤

以已签认的 85 批混合验证库（临时位于 `_scratch\7c_20261231\series_20261231\mixed_series\`，`series_id=steam-series-0dea7eee63d0b07e`）为候选，按以下步骤执行正式首版发布（**须在用户单独签认首版发布授权后执行**）：

1. **前置核验**：确认本地工作树干净；确认全部 85 个源归档在 `归档\` 下完好且 SHA-256 与各自 `.zip.sha256` 侧车一致；确认 `交付\Steam_累积_steam-series-0dea7eee63d0b07e\` 尚不存在；保存不可变归档清单副本 `过程记录\发布清单\archives_steam-series-0dea7eee63d0b07e.txt`（或存于受控发布目录，全部路径使用相对项目根的 `归档/...`）。
2. **落盘构建（二选一，按用户拍板执行）**：
   - **推荐（零重算迁入）**：将 `mixed_series\` 完整复制至 `交付\_staging_v1\`，核对文件数（21 个文件：4 顶层 + 17 CSV）及逐文件 SHA-256 与 `manifest.json` 完全一致后，原子改名为 `交付\Steam_累积_steam-series-0dea7eee63d0b07e\`。
   - **备选（若改 `scope`/字典文案）**：直接以 85 批清单跑 `verify.py build-series` 输出至 `交付\Steam_累积_<series_id>\`。
3. **独立全量审计与逐字节重建**：对已落位的 `交付\Steam_累积_<series_id>\` 实跑：
   - `verify.py audit-series --archive-list <85批清单> --target 交付\Steam_累积_<series_id> --manifest-sha <sha>`（要求退出 0）；
   - `verify.py rebuild-series --archive-list <85批清单> --target 交付\Steam_累积_<series_id> --manifest-sha <sha>`（要求退出 0 且 `rebuilt.byte_identical=true`、`logical_tables=17`）。
4. **哈希与安全终核**：独立复算 `manifest.json` 与 `steam.sqlite` 的 SHA-256 并与 `SHA256.txt`、已签回执比对一致；确认无凭据/原始登录态 HTML 泄露；为 `交付\Steam_累积_<series_id>\` 下全部文件设置只读属性。
5. **登记与生效**：写入 `交付\RELEASE_INDEX.json`（标 `release_tag="v1-202701"`、`status="active"`）；出具首版发布回执，记录 `series_id`、全量哈希与命令退出码；原 `_scratch\7c_20261231\series_20261231\mixed_series\` 在首版签收稳定后按定期打扫规程另行清理，发布当刻不立即删。

---

## 三、后续双月更新发布流程与回滚规程

### 3.1 常规双月更新发布流（6 步门禁）

1. **收齐与验片**：本轮全部新增封存原包（目录批 + `update`/`rescan`/`new` + 如有则登录态小批）落 `归档\`，逐片 `verify.py metrics-shard` 退出 0 且 SHA-256 与侧车一致；确认新批与前序全部历史批次时间严序非重叠。
2. **临时隔离合库**：追加新批形成新一期有序清单 `archives_<wave>.txt`，在 `_scratch\<wave>\series\candidate\` 执行 `build-series` → `audit-series` → `rebuild-series`（禁止直接覆写 `交付\` 现役目录）。
3. **语义对账与安全扫描**：跑只读语义对账（对比上一正式版的 17 表增量、准入单调不减、`admissions` 不可变、`html_status` 与 `tags_verified_at` 保持规则、`catalog_present` 更新、`gaps` 变动逐项归因）与静态泄露扫描。
4. **发布签认**：将候选 `series_id`、17 表对照、增量读数与异常披露报用户签认「正式发布授权」。
5. **原子切换与旧版归档**：
   - 将现役 `交付\Steam_累积_<old_series_id>\` 整目录移入旧版归档目录（如 `归档\_正式库历史\`）；
   - 将经审计的候选目录移入 `交付\Steam_累积_<new_series_id>\`，对其补跑一次轻量哈希核验（核 `SHA256.txt`、`manifest.json`、`steam.sqlite` 与 17 CSV 摘要无搬运损坏）并设只读；
   - 更新 `交付\RELEASE_INDEX.json`（旧版标 `archived` 并记新路径，新版标 `active`），留存不可变 `archives_<new_series_id>.txt`。
6. **治理回写**：更新项目 `CURRENT_STATE.md` 与发布回执；若使用了云资源，完成六项核销。

### 3.2 回滚规程（发现新正式版有缺陷时）

1. **冻结消费**：立即停止下游对问题版本的读取，并保留问题版本用于排障（不直接物理删除）。
2. **目录切回**：
   - 将问题目录 `交付\Steam_累积_<bad_series_id>\` 移出至 `_scratch\rollback_<YYYYMMDD>_<bad_series_id>\`（隔离留证）；
   - 将旧版归档目录中的 `Steam_累积_<old_series_id>\` 整目录移回 `交付\Steam_累积_<old_series_id>\`。
3. **回滚验真**：对切回的旧版核对 `SHA256.txt` 与 `manifest.json`/`steam.sqlite` SHA-256（必要时跑 `verify.py audit-series` 验证与源归档一致）。
4. **台账留痕**：在 `交付\RELEASE_INDEX.json` 将问题版标为 `rolled_back`（附原因与隔离路径）、旧版恢复为 `active`，并补记回滚回执。整个过程无需重新建库，可在分钟级完成。

---

## 四、对外接口契约与下游消费须知

### 4.1 锁定不变的接口契约（v1 冻结）

以下六项构成正式对外接口契约，**未经用户书面签认不得变更**：

1. **SQLite 主库**：`steam.sqlite`，schema 固定 `rv-steam-local-3`（只读打开建议附 `?mode=ro&immutable=1`），含 `game_fts`（FTS5 派生索引，`rowid = appid`）。
2. **17 张逻辑表与导出 CSV 契约**：表名、列名、导出排序键固定与 `steam/export.py` `TABLES` 一致（`games`、`default_games`、`admissions`、`registry`、`aliases`、`details`、`texts`、`companies`、`classifications`、`tags`、`reviews`、`review_state`、`stage_status`、`observations`、`requests`、`batches`、`gaps`）；CSV 固定 UTF-8 BOM、逗号分隔、全双引号、`CRLF`、空值字面量 `\N`、以反斜线开头的字符串前置转义 `\\`（[attachment_13_steam_export_py.txt:L207-L234](file:///C:/Agent/UR/_工作台/_tmp/consult_20270101_02/attachment_13_steam_export_py.txt#L207-L234)）。
3. **清单与防篡改侧车**：`manifest.json`（`series_format="steam-series-manifest-1"`，含 `series_id`、`schema`、`protocol`、`period`、`included_batches`、`records`、`logical_sha256`、`files`）与 `SHA256.txt`（验包不通过即拒收）。
4. **字段字典**：`字段字典.md` 随每版自动生成并纳入 `manifest.json` 哈希校验。
5. **版本身份**：`series_id` 与每批的 `archive_sha256`、`build_commit`、`source_commit` 完整可追溯至 `归档\` 下的不可变源包。
6. **核心数据语义保证**：
   - `admissions` 首次准入证据一经写入永不修改或删除（触发器硬保护，[attachment_14_steam_model_py.txt:L69-L72](file:///C:/Agent/UR/_工作台/_tmp/consult_20270101_02/attachment_14_steam_model_py.txt#L69-L72)）；
   - 失败、未启动、缺文与真零严格分离；旧好值受保护，请求失败不清空已存 `tags` 或 `texts`；
   - `catalog_present=0` 仅作「疑似下架信号」，不删库、不撤销准入。

### 4.2 下游消费必须知情的 5 条读数边界

1. **查游戏主入口**：日常检索一律用 `default_games`（已隔离 `software_suspect=1`），全量准入查 `games`/`admissions`；**切勿直扫 `details` 表**——`details` 包含已验型但未准入的 477 款 `pre_2010` 与 25 款 `date_unknown`（多出 502 行，见 [attachment_01_carbon_receipt.md:L102](file:///C:/Agent/UR/_工作台/_tmp/consult_20270101_02/attachment_01_carbon_receipt.md#L102)）。
2. **查英文正文须 `LEFT JOIN texts` 并留意语种回退**：有 3 款准入款在 `texts` 中为 0 行（源字段全空），另有 98 款共 173 条 `NO_CURRENT_TEXT` 缺口；此外 `texts` 中约 2.08%（首版 1,593 行 / 556 款）为 Steam 接口返回的非拉丁语种回退，做英文词频/分词前须自加语种判断（[attachment_06_6c_receipt.md:L196-L204](file:///C:/Agent/UR/_工作台/_tmp/consult_20270101_02/attachment_06_6c_receipt.md#L196-L204)）。
3. **查标签须结合时点与有效位**：查当前标签须过滤 `tags.active=1` 并按 `tag_rank` 升序；在 `skip_auth` 策略下，登录态补回款（首版 2,287 款）的 `games.tags_verified_at` 会早于 `games.last_detail`，属如实标注（不伪造刷新时间）。
4. **已知形态标记**：`name_anomaly=1`（首版 7 款 Demo 尾缀）与空 `genres`（首版 48 款，`early_access` 为 `NULL`、`software_suspect=0`）仍保留在 `default_games` 内，按需过滤。
5. **跨项目同步边界**：本契约与下游项目（如 Searchlight）之间的字段依赖、读取入口或版本切换对接，仍严格沿用《跨项目交接》（`过程记录\跨项目交接_20261221.md`）既有跨项目签认流程，本库不擅自改动接口适配单一课题。

---

## 五、契约变更与签认流程

1. **分类管理**：
   - **纯工程内部变更**（不影响 SQLite 表结构/列/视图语义、不影响 17 张 CSV 表头与排序、不影响 `manifest.json` 既有键含义、不影响准入与统计口径，例如性能优化、离线校验加固）：可按《工序卡：技能工程》常规离线流程施工并留回执。
   - **对外契约或业务/统计口径变更**（包括增删表或列、修改视图过滤条件、改动准入阈值、修改 CSV 编码格式、修改 `manifest.json` 既有字段定义、调整永久排除规则或更改发布目录结构）：**必须停下报用户拍板签认**。
2. **签认与同步顺序**：
   - 先由管家起草变更说明（写清影响面、对旧版本的兼容性与版本号是否升档如 `rv-steam-local-4`）；
   - 用户书面签认后，先同步更新本契约与跨项目交接记录（如涉及 Searchlight 等下游，两边同步留痕）；
   - 最后才允许修改代码并执行新版本构建与发布。

---

# 需要用户签认 / 拍板的事项

> 说明：以下事项中，**第 1–4 项**关系到 7A 离线改造与 7B 首版发布的落地细节，建议本次与两份草案一并拍板；**第 5–9 项**属于独立硬授权节点，可留待对应阶段前再逐项签认（不在本次自动放行）。

### 一、本次建议随草案一并拍板的事项（决定 7A/7B 具体做法）

1. **批准草案 A 与草案 B 定稿（规划签字）**：确认阶段 7 四阶段拆分、方案 B（含 `package.py` 必改项）改动面、验收样例 T1–T7 与发布契约正文；同时确认是否同步授权进入 **7A 纯离线工程施工**（不涉及联网、发布或推送）。
2. **正式首版（7B）`manifest.scope` 与 `字段字典.md` 文案取舍（二选一）**：
   - **推荐（方案 1）**：不动 `export.py` 文案，直接将已签认 85 批库迁入 `交付\Steam_累积_steam-series-0dea7eee63d0b07e\` 并复跑 `audit/rebuild-series`，保持 `manifest_sha256`、`series_id`、`sqlite_sha256` 逐字节不变，以 `RELEASE_INDEX.json` 与发布回执正式宣告生效。
   - **备选（方案 2）**：在 7A 为 `export.py` 增加正式发布态文案（去掉「仅限本机复核，未作正式跨项目发布」），再耗时 ~72 分钟重新构建首版（会产生新 `manifest_sha256`）。
3. **旧版正式库归档目录与永久排除受控文件路径确认**：
   - 旧正式版归档目录：推荐 `归档\_正式库历史\`（备选 `交付\_历史版本\`）；
   - 11 款永久排除名单文件（入版本库留痕）：推荐 `config/steam_html_permanent_exclude.json`（含 `12140`、`234080`、8 款 `SITE_ERROR`、`830640`）。
4. **7A 是否顺手在 `plan_retry_gap` 预留「存量登录态款主动重刷」可选开关**（如 `--refresh-auth-ok` / `include_auth_ok_before`）：默认关闭、不影响常规缺口选款；仅当您日后主动提出想重刷那 2,287 款标签时能直接用工具切片（推荐顺手预留，改动约十余行；或留待真需要时再加）。

### 二、后续分节点另行签认的硬授权事项（本次不放行）

5. **7B 正式首版发布授权**：确认是否立即（或在 6C 独立外审之后）将 85 批库正式落 `交付\` 成为 v1。
6. **2027 年 3 月初采集运行环境拍板（2027 年 2 月底前决定即可）**：选择「6C 式 GCP 美区云匿名（保持美区出口一致、需另签租机与云核销）」还是「本机匿名直连（零云费、需先跑小片校准本机出口 302 率与速率）」。
7. **2027 年 3 月初联网采集授权单（逐块/逐波次另签）**：`7C-0` 目录批、`7C-2` `update`（26 片）、`7C-3` `rescan`（47 片分波次）、`7C-4` `new`、以及（若用云端）云资源租用授权。
8. **登录态使用授权（按需另签）**：本轮若出现新增 302 缺口，或日后您决定主动刷新存量登录态标签时，按片另签 `rv-s1-b0.2` 本机授权单（含凭据重新导入及是否包含 1 次 `cred check`）。
9. **其他独立挂起项**：`7D` 双月正式发布切换授权、6C 独立外审时机、以及远端 `git push`（目前维持「暂不推送」）。
