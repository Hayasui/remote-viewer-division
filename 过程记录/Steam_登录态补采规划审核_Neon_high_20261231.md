### 总体判断

**修改规格后再施工。** 现稿与冻结源码存在五处会直接撞墙的协议/格式契约缺口，且整体按 6C 这一次 2,297 款任务单写成，尚未抽象出可供未来多波次复用的规划、切片、续采与凭据闭环；需先修订规格补齐契约，再进入阶段 2 施工。

---

### 一、阻断项（必须先改规格/设计）

#### 1. `PROTOCOL = "rv-s1-b0.1"` 在全链路硬编码，混协议配置哈希与 Series 契约未定义
- **问题**：[attachment_01_spec_signed.md](file:///C:/Agent/UR/_工作台/_tmp/consult_20261231_01/attachment_01_spec_signed.md#L44-L46) 与 [#L54-L57](file:///C:/Agent/UR/_工作台/_tmp/consult_20261231_01/attachment_01_spec_signed.md#L54-L57) 要求新增 `rv-s1-b0.2`、靠 `batches.protocol` 区分两协议、且“旧匿名配置哈希零漂移”，但未给出 `protocol` 如何进入配置、账本、归档与合库契约。冻结源码中有 9 处硬锁单协议常量：
  - `BatchConfig` 的字段列表无 `protocol` 且拒绝未知键（[batch.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/batch.py#L32-L38)、[#L145-L146](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/batch.py#L145-L146)），`config_sha256` 对 `ALL_FIELDS` 规范化 JSON 计算（[#L124-L130](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/batch.py#L124-L130)）；若直接追加字段，旧匿名配置哈希必漂移。
  - 账本写入与校验硬锁 `PROTOCOL`（[__init__.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/__init__.py#L4)、[ledger.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/ledger.py#L216)、[#L254](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/ledger.py#L254)）。
  - 封包与归档校验硬锁 `PROTOCOL`（[package.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/package.py#L424)、[#L513](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/package.py#L513)、[#L1346](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/package.py#L1346)）。
  - 合库与审计硬锁 `PROTOCOL`：`register` 写死全局常量而非读取 bundle（[model.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/model.py#L322)）；`_check_batches`、顶层 `manifest.json` 与 `audit_series` 均校死单一 `PROTOCOL`（[export.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/export.py#L645)、[#L1079](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/export.py#L1079)、[#L1132](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/export.py#L1132)），`included_batches` 单批记录不含 `protocol`（[export.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/export.py#L512-L516)、[#L620-L632](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/export.py#L620-L632)），字段字典也写死单协议（[export.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/export.py#L194)）。
- **为什么阻断**：不先在规格定死这些接口，施工方无法同时满足“支持 `rv-s1-b0.2` 混协议合库”和“旧匿名配置哈希与旧测试零漂移”。
- **最小修法**：
  1. 规定 `BatchConfig` 新增可选字段 `protocol`（允许值 `rv-s1-b0.1` / `rv-s1-b0.2`，缺省为 `rv-s1-b0.1`）；**仅当值为 `rv-s1-b0.2` 时才写入 canonical `body()` 参与 `config_sha256`**（`rv-s1-b0.1` 保持原 15 键结构不变），确保旧匿名配置哈希零漂移。
  2. 规定 `ledger`、`package`、`model.register`、`export._check_batches` 一律改为允许协议集合并从配置/控制行/manifest 传递实际 `protocol`。
  3. 明确混协议 `series` 的 `manifest.json` 规则：纯 `rv-s1-b0.1` series 保持原状；一旦包含 `rv-s1-b0.2` 批，需明确顶层 `protocol` 取值（如 `"mixed"` 或保持清单）以及 `included_batches[*]` 是否补充 `protocol`（需用户拍板）。

#### 2. `html_tags_only` 投影缺 Schema 定义，且与归档校验、重解析、审计溯源四处硬冲突
- **问题**：[attachment_01_spec_signed.md](file:///C:/Agent/UR/_工作台/_tmp/consult_20261231_01/attachment_01_spec_signed.md#L53) 只笼统提到“保留标签及其顺序、状态、解析时间、源摘要等字段（`html_tags_only`）”，未给格式定义，且与冻结源码存在四处直接冲突：
  1. **`RAW_WIRE` 字节强等**：[package.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/package.py#L865-L867) 仅对 `stage == "review"` 放行投影字节与原始 `wire` 字节不同；`html` 存投影必炸 `RAW_WIRE`。
  2. **`kind` 白名单**：[package.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/package.py#L870)、[#L944-L946](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/package.py#L944-L946)、[#L1330-L1331](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/package.py#L1330-L1331) 把 `raw/*.body` 的 `kind` 写死为 `("catalog", "review_counts_only", "detail", "html")`。
  3. **离线二次解析假设存盘的是原始 HTML**：`decode`（[protocol.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/protocol.py#L293-L302)）、崩溃恢复 `_restore_v2`（[ledger.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/ledger.py#L979)）、封包自检 `REPARSE`（[package.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/package.py#L868-L869)）、入库 `observations`（[model.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/model.py#L290-L292)）以及合库审计 `check_lineage_series`（[export.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/export.py#L948)、[#L959](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/export.py#L959)）全都直接对存盘字节调用 `P.store_tags(body, appid)`；而且 `package.py:869` 要求二次 `decode` 产出与存盘字节严格相等（`data == normalized`）。若投影体里塞入非确定性“解析时间”，`REPARSE` 会直接失败。
  4. **`source_spec` 请求记录**：[package.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/package.py#L61-L63) 与 [#L846](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/package.py#L846) 按匿名 `request_spec` 校对 `attempts.jsonl` 里的 `request` 字段，未说明 `rv-s1-b0.2` 的年龄/语言参数属于 query 还是 Cookie、哪些记入 `request` 哪些禁入。
- **为什么阻断**：存证格式是整条管线的核心产物，不先冻结 schema 与解析契约，采集、封包、合库、审计四段会各自失配。
- **最小修法**：
  1. 在规格中冻结 `html_tags_only` 为 canonical JSON，效仿 `review_counts_only`（[protocol.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/protocol.py#L298)）保持极简幂等结构，如 `{"appid": <int>, "format": "html_tags_only", "lang": "en", "tags": [...]}`；时间戳与原始响摘要继续由 `attempts.finished`、`attempts.wire_bytes`、`attempts.wire_sha` 承载（不重复写入投影体），保证 `decode` 幂等满足 `data == normalized`。
  2. 明确 `rv-s1-b0.2` 的 `html` 成员 `kind` 为 `"html_tags_only"`，并仅对 `(protocol == "rv-s1-b0.2", stage == "html")` 豁免 `RAW_WIRE` 字节相等校验（同时仍校验 `wire_bytes > 0`、`wire_sha` 格式及 `bytes/sha256` 一致）。
  3. 明确按 `protocol` 分派 `decode` 与离线标签读取（`rv-s1-b0.1` 走原 HTML `store_tags`，`rv-s1-b0.2` 存盘读 `parse_html_tags_only`）。
  4. 明确 `rv-s1-b0.2` 的公开请求参数与 Cookie 边界：只有无敏感信息的公开 query（如 `l=english`）写入 `source_spec`；Cookie 与固定年龄会话参数只在请求头携带，绝不写入 `request`。

#### 3. 302 停线与 `200 site_error` 分类在规格内部自相矛盾，且与账本断路器冲突
- **问题**：
  1. **302 口径打架且缺少 `Location` 内存归类**：[attachment_01_spec_signed.md](file:///C:/Agent/UR/_工作台/_tmp/consult_20261231_01/attachment_01_spec_signed.md#L52) 与 S3（[#L84](file:///C:/Agent/UR/_工作台/_tmp/consult_20261231_01/attachment_01_spec_signed.md#L84)）规定“仍返回 302 立即停线”，但 [#L37](file:///C:/Agent/UR/_工作台/_tmp/consult_20261231_01/attachment_01_spec_signed.md#L37) 又把 32 款无年龄信号 302 纳入同批“由实跑结果归类”。302 成因混合（年龄门、登录跳转、已下架跳转首页），若任何 302 都停线，碰上 1 款下架跳转首页的游戏就会打断整片。而源码侧正好相反：[ledger.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/ledger.py#L55) 把 `HTTP_302` 归为 `ITEM_ERRORS`（不重试、不停线，需 8 连错才 `CHECK`），且 [collect.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/collect.py#L86-L90) 对非 200 响应完全不读 `Location` 头，无法区分登录跳转、年龄门跳转还是下架跳转。
  2. **`200 site_error` 在源码里会落成 `HTML_ID` 并触发重试与 3 连错停线**：[protocol.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/protocol.py#L276-L290) 现无 `site_error` 识别，港区锁区页会被判成 `HTML_ID`；而 `HTML_ID` 不在 `ITEM_ERRORS` 中，账本会自动等 30 秒重试第 2 次（违背 S2“不重试硬碰”，[attachment_01_spec_signed.md](file:///C:/Agent/UR/_工作台/_tmp/consult_20261231_01/attachment_01_spec_signed.md#L83)），且连续碰到 3 款港区锁区游戏就会触发 3 连系统错 `CHECK` 停线（[ledger.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/ledger.py#L944-L949)）。
- **为什么阻断**：不拆清错误码层级，实跑要么漏停（登录失效仍继续发请求），要么误停（单个下架款或 3 个连续锁区款直接杀片）。
- **最小修法**：在规格中冻结 `rv-s1-b0.2` 的三层错误码与内存判定规则：
  - **1 次即停线（`BLOCKED`，零重试）**：`HTTP_401`、`HTTP_403`、`HTTP_429`、`CHALLENGE`、`SECRET_GUARD`、`TLS`、`CREDENTIAL`、`INTERNAL`，以及在内存中检查 `Location` 归类出的 `LOGIN_REDIRECT`（指向登录路径）与 `AGECHECK_302`（仍被拦在 `/agecheck/`，说明年龄参数/Cookie 未生效）。**原始 `Location` URL 仅在内存判定后丢弃，绝不落盘。**
  - **单品终态缺口（`failed`，`try_no=1` 不重试，不计入 3 连系统错，受单品连续断路器保护）**：`SITE_ERROR`（明确页面特征判定为港区/地区不可用）、`HTTP_404`、`REDIRECT_OTHER`（非登录/非年龄门 302，如下架跳首页 `/`）。
  - **可重试 1 次的系统/解析错（3 连错停 `CHECK`）**：`TIMEOUT`、`TRANSPORT`、`HTML_INCOMPLETE`、`HTML_LANGUAGE`、`HTML_ID`、`TAGS_UNKNOWN`、`BAD_HTML`、`EMPTY`、`BODY_LENGTH`、`ENCODING`。

#### 4. 冻结 `plan.py` 不支持对 `retry_gap` 切片，且强绑全量目录，卡死分片授权与多次复用
- **问题**：[attachment_01_spec_signed.md](file:///C:/Agent/UR/_工作台/_tmp/consult_20261231_01/attachment_01_spec_signed.md#L54) 假设“复用冻结代码已有的 `retry_gap` 规划能力”，并在 [#L66-L67](file:///C:/Agent/UR/_工作台/_tmp/consult_20261231_01/attachment_01_spec_signed.md#L66-L67) 要求先出 4 款冒烟、再按 200–500 款/片分 5 片。但查冻结源码：
  1. `plan_incremental` 的 `shard_size` 只切 `update`/`rescan`/`new`（[plan.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/plan.py#L451-L470)），`retry_gap` 永远只产出**一整张单计划**（[#L472-L484](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/plan.py#L472-L484)），无法按片切出合法的 `rv-steam-plan-1` 文件。
  2. `plan_incremental` 与 `verify.py plan` 强制要求传入全量 `--catalog` JSON（[plan.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/plan.py#L345)、[verify.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/verify.py#L268)），且查询 `gaps` 时不关联 `admissions`（[plan.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/plan.py#L362-L366)）；未来复用时若库中存在未准入款的 `html` 缺口，会被无效拉入登录队列白耗额度（即使 [model.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/model.py#L613) 与 [export.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/export.py#L953) 不为其写 `tags`）。
  3. 停片续采或跨波次重跑时，单靠 `{"stage":"html","failure":"HTTP_302"}` 无法表达“同时捞回上次偶发 `TIMEOUT`/`TRANSPORT`、排除已证实 `SITE_ERROR`、跳过尚未合库但已封存的补采片”。
- **为什么阻断**：没有独立的 `retry_gap` 规划与切片器，连阶段 4 冒烟单和 500 款授权片都无法通过既有 `plan.json` 哈希校验链路生成，更谈不上跨波次复用。
- **最小修法**：在规格中明确新增纯离线 `plan_retry_gap`（及对应 `verify.py plan` 子模式）：无需 `--catalog`，只读目标 SQLite `gaps`；支持 `admitted_only=True`（`html` 默认开启）、`failure` 列表匹配与 `exclude_failures`、`--shard-size` 确定性切片（`<prefix>-001`…`<prefix>-NNN`）、`--appids` / `--limit` 冒烟抽样，以及可选 `--exclude-appids`（用于未合库前快速剔除已跑片）。

#### 5. 停线“保留证据”与禁止泄露 `g_sessionID`/登录态 HTML 存在安全缺口
- **问题**：[attachment_01_spec_signed.md](file:///C:/Agent/UR/_工作台/_tmp/consult_20261231_01/attachment_01_spec_signed.md#L84)、[#L91](file:///C:/Agent/UR/_工作台/_tmp/consult_20261231_01/attachment_01_spec_signed.md#L91) 要求停线时“保留证据”，而 [#L108](file:///C:/Agent/UR/_工作台/_tmp/consult_20261231_01/attachment_01_spec_signed.md#L108) 与 [attachment_02_stage0_decision.md](file:///C:/Agent/UR/_工作台/_tmp/consult_20261231_01/attachment_02_stage0_decision.md#L20) 已证实 `g_sessionID` 在响应体中 15/15 出现。现稿没有定义“失败/停线时允许落哪些诊断字段、禁止落哪些字段”。若只按冻结 `collect.py` 不存任何诊断（仅 `error` + `wire_sha`），遇 Steam 改版或挑战页难以排障；若施工方自行落 HTML 片段或响应头（含 `Set-Cookie`/`Location`），会直接踩泄露红线。
- **为什么阻断**：这是明确的安全红线，不能留给施工阶段自由发挥。
- **最小修法**：规格中明文冻结失败/停线诊断白名单：禁止落原始 HTML、请求头、响应头（`Cookie`/`Set-Cookie`/原始 `Location`）；仅允许记录 `http`、固定枚举 `error`、`wire_bytes`、`wire_sha`、重定向分类枚举（`login`/`agecheck`/`store_home`/`other`）、`<html lang>`、页面特征布尔标记（`has_canonical_app`、`has_site_error_marker`、`has_challenge_marker`、`tag_count`）。

---

### 二、应改项

#### 1. 凭据边界与防误用护栏不够具体
- **问题**：[attachment_01_spec_signed.md](file:///C:/Agent/UR/_工作台/_tmp/consult_20261231_01/attachment_01_spec_signed.md#L55) 未冻结四项关键细节：
  1. **白名单 Cookie 名单缺失**：未写明只导出哪些 Cookie 键，及年龄参数属于 Cookie 还是 query。
  2. **响应体回显扫描与落盘扫描混为一谈**：[#L55](file:///C:/Agent/UR/_工作台/_tmp/consult_20261231_01/attachment_01_spec_signed.md#L55) 说“密钥/Cookie 字样扫描与回显检查”，但 `g_sessionID` 15/15 出现在正常响应体中（[#L108](file:///C:/Agent/UR/_工作台/_tmp/consult_20261231_01/attachment_01_spec_signed.md#L108)），若把它纳入运行时响应体 `SECRET_GUARD` 检查会 100% 误杀正常请求。
  3. **DPAPI 作用域与路径守卫未定**：未规定必须用 Windows `CurrentUser` 作用域（非 `LocalMachine`）、仓外固定用户目录（如 `%LOCALAPPDATA%` 下）、以及非符号链接与体积上限校验（参照 [collect.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/collect.py#L55-L62)）。
  4. **代码级云隔离与主机守卫未定**：未要求代码强制限制 `rv-s1-b0.2` 仅限 Windows 本机、仅限 `mode="retry_gap"`、`concurrency=1`、`target_stages=["html"]`，且仅向 `store.steampowered.com/app/<appid>/` 发送 Cookie（仿 [collect.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/collect.py#L76)）。
- **最小修法**：补齐上述四条硬约束；明确区分两类检查——**响应体运行时守卫**只查 `steamLoginSecure` 值（零容忍，命中即 `SECRET_GUARD` 停线），**落盘与回执静态扫描**同时查 `steamLoginSecure`、`sessionid`/`g_sessionID` 值及 Cookie 键名片段。

#### 2. 采集鲁棒性：缺少凭据预检、忽略 `Set-Cookie` 约定与节奏微调
- **问题**：
  1. 跨天/跨月复用时，Cookie 可能已静默过期。若直接启动正式批次，第 1 条即 `BLOCKED`，直接作废该 `batch_id` 与一次性 `.once` 标记（[collect.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/collect.py#L372-L383)）。
  2. 裸 `http.client` 遇到响应 `Set-Cookie` 时如何处理未写明；若施工方改用带状态 cookie jar 会破坏“不自动回写凭据”的安全边界。
  3. 500 款连续访问用死固定 2.600 s 节奏略显机械；且港区账号在仅带 `?l=english`、未固定 `Accept-Language: en-US,en;q=0.9` 时存在标签回退繁体中文的风险，[protocol.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/protocol.py#L288) 只查 `<html lang>` 不查标签文本语种。
- **最小修法**：
  1. 在规格中明文约定**无状态忽略所有 `Set-Cookie`**，会话失效即停线交人工重登。
  2. 保持 `store_min_gap_s >= 2.6` 硬下限（继续通过 `package.py` 的 `PACING` 校验），允许发送层加小幅正向随机抖动（如 `0–0.6 s`）。
  3. 固定请求头（明确 UA 与 `Accept-Language: en-US,en;q=0.9`、`Accept-Encoding: identity`），并在阶段 4 冒烟增加“人工抽检导出标签确为英文而非繁中”的验收项。
  4. 增加凭据有效性预检路径（是否允许导入工具附带 1 次自检 GET，见末节拍板项）。

#### 3. 阶段 2 离线验收与阶段 4 冒烟样本覆盖不足
- **问题**：
  1. [attachment_01_spec_signed.md](file:///C:/Agent/UR/_工作台/_tmp/consult_20261231_01/attachment_01_spec_signed.md#L75) 把“候选数等于 2,297”写成了阶段 2 通用验收条款，与 6C 强绑定；且固定样例 S1–S3（[#L79-L85](file:///C:/Agent/UR/_工作台/_tmp/consult_20261231_01/attachment_01_spec_signed.md#L79-L85)）只验了单条采集，未覆盖混协议合库与二次复用。
  2. 阶段 4 冒烟只选 4 款阶段 0 已证可恢复的正常目标（[#L86](file:///C:/Agent/UR/_工作台/_tmp/consult_20261231_01/attachment_01_spec_signed.md#L86)），测不到真实线上 `200 site_error`（S2）与无年龄信号 302 的判定。
- **最小修法**：
  1. 阶段 2 新增三条离线必过样例：**S4（混协议合库与重建）**验证 `b0.1 + b0.2` 跑通 `build-series/audit-series/rebuild-series`、`byte_identical=true`、`html_status` 翻 `OK`、`gaps` 消除、17 CSV 列结构不变、`game_fts` 可搜到新标签；**S5（复用幂等与断后续采）**验证已恢复和 `SITE_ERROR` 款不再入队，而停线未执行的 `NOT_STARTED` 款（因 [model.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/model.py#L350-L355) F2 保护）自动重入下一片；**S6（凭据攻防）**验证含 `g_sessionID` 的 HTML 正常通过且零落盘残留、含 `steamLoginSecure` 的 HTML 立即 `SECRET_GUARD` 停线且零落盘。
  2. 阶段 4 冒烟建议扩为 5–6 款：3–4 款阶段 0 已证可恢复款 + **1 款已知港区锁区边界（12140）** + **1 款 6C `ge16_signal=False` 的 302 款**；冒烟放行门槛增加：英文标签人工抽检零繁中回退、12140 准确落为 `SITE_ERROR` 且零重试零停线、`metrics-shard` 新增错误细分计数准确。

#### 4. `report.py` 缺口细分与合库时间序约束未写入规格
- **问题**：
  1. [report.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/report.py#L249-L360) 的 `concurrency_metrics` 仅单列 `html_302` 与旧 `ITEM_ERRORS`，不足以支撑 `rv-s1-b0.2` 每片验收（需要看清恢复率、`SITE_ERROR` 占比、`REDIRECT_OTHER` 占比、停线码）。
  2. [export.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/export.py#L591-L592) 强制同一 series 内各批时间严格非重叠（`current.started >= previous.stopped`）。未来若在云端跑新匿名增量批的同时，本机并发跑登录补采，将因 `OUT_OF_ORDER` 无法合入同一 series。
- **最小修法**：规格补充 `metrics-shard` 对 `rv-s1-b0.2` 细化错误码的只读汇总要求（不改旧匿名键语义）；并在运维红线写明**本机登录补采不得与同一目标 series 的其他批次时间重叠**。

---

### 三、面向“多次重复使用”的规格补充建议

现稿把“常设管线能力”与“6C 2,297 款本次作业”混写在一起（[attachment_01_spec_signed.md](file:///C:/Agent/UR/_工作台/_tmp/consult_20261231_01/attachment_01_spec_signed.md#L11-L39)、[#L66-L67](file:///C:/Agent/UR/_工作台/_tmp/consult_20261231_01/attachment_01_spec_signed.md#L66-L67)、[#L75](file:///C:/Agent/UR/_工作台/_tmp/consult_20261231_01/attachment_01_spec_signed.md#L75)）。建议按如下分工修订：

#### 应立即补进签认稿（随阶段 2 落地）
1. **能力与实例分离**：正文写“通用登录态补采管线规格（`rv-s1-b0.2`）”，把 6C 的 2,297 款读数、5 片估算、冒烟候选名单移作“附录：首轮 6C 实例作业参数”；代码与单测零硬编码 6C 数据。
2. **通用离线 `retry_gap` 规划与切片器**：只读任意 `rv-steam-local-3` 库即可工作，支持多失败码筛选、排除永久不可恢复码（`SITE_ERROR`/`REDIRECT_OTHER`）、默认 `admitted_only=True`、定长切片与冒烟子集生成。
3. **可持续批次命名规则**：改为 `steam-<wave>-auth-<YYYYMMDD>-p-<NNN>`（例：`steam-6c-auth-20261231-p-001`，未来 6D/7 顺延），严守 64 字符 `BATCH_ID_RE`（[batch.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/batch.py#L27)），跨波次、跨月、停片重开永不撞名。
4. **凭据维护最小工具闭环**：提供 `import`（从专用 InPrivate 离线导出白名单 Cookie → DPAPI 加密落仓外并提示清理临时目录）、`status`（只读看更新时间、键名清单与文件大小，绝不输出值）、`clear`（安全删除）三个子命令；固化“失效停线 → 封片（若未正常关账先跑 `close-abandoned`）→ 人工重登 `import` → 基于最新状态重算剩余缺口开新片”的标准接续 SOP。
5. **跨波次指标与回执口径**：统一用 `metrics-shard` 的恢复率/地区不可用率/残差读数作为任意波次分片放行门槛。

#### 明确留待后续迭代（现在不做，避免过度工程）
1. **不泛化到 `detail`/`review` 阶段的登录补采**：代码层硬锁 `rv-s1-b0.2` 仅接受 `target_stages=["html"]`，不为未验证的其他接口提前做抽象。
2. **不做多账号/多地区（美区/日区等）账号池调度**：遵循已定裁决，仅保留单槽 DPAPI 密文（可在密文外层元数据里留无敏感信息的 `region_hint` 文本位即可，不写调度代码）。
3. **不做自动续跑、无人值守刷新 Cookie 或浏览器自动化登录**：坚持人工登录 + 逐片授权红线。
4. **不引入浏览器 transport**：坚持阶段 0 裁定的纯 Python `http.client` 直连，仅当未来 Steam 改版击穿纯 HTTP 时再立 `rv-s1-b0.3`。

---

### 四、可选优化

1. **分片推进期避免每片重跑全量合库**：[attachment_03_6c_receipt.md](file:///C:/Agent/UR/_工作台/_tmp/consult_20261231_01/attachment_03_6c_receipt.md#L138-L141) 实测 78 批全量 `build + audit + rebuild` 耗时近 2 小时（3,047 s + 1,691 s + 2,282 s）。若 5 片每片跑完都重做一次全量合库，仅合库就会消耗近 10 小时。建议规模化期间按单片 `seal-shard + metrics-shard` 过门禁，仅在**冒烟片后**与**全部补采片收齐后**做两次全量合库；中途停片续采时直接用 `--exclude-appids` 跳过已封存片。
2. **首片试水阶梯**：冒烟（5–6 款）通过后，首片可用 200 款验证连续 10 分钟稳定性，确认零异常后再拉到 500 款/片（约 22 分钟），兼顾安全与人工登录频次。

---

### 五、需核对的事实（拿不准处）

1. **阶段 0 探针的具体请求头与年龄参数形式**：[attachment_02_stage0_decision.md](file:///C:/Agent/UR/_工作台/_tmp/consult_20261231_01/attachment_02_stage0_decision.md#L10) 只写了“legacy UA”与“固定年龄/语言参数”，未写明具体 UA 字串（是否为 [collect.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/collect.py#L72) 的 `RV-Steam-local-sample/1.0`）、具体 Cookie 键名（如 `birthtime`、`wants_mature_content` 等）及是否发送了 `Accept-Language`。修订规格前须回查阶段 0 探针脚本或原始记录核准并冻结。
2. **阶段 0 对 `200 site_error` 的具体页面判定特征**：[attachment_02_stage0_decision.md](file:///C:/Agent/UR/_工作台/_tmp/consult_20261231_01/attachment_02_stage0_decision.md#L19) 未给出判定 `site_error` 的 DOM/title 规则；需回查阶段 0 探针代码核对后再写入规格与 S2 夹具。
3. **2026-12-24 工程咨询 `consult_20261224_02/03` 是否已约定投影细节**：[attachment_02_stage0_decision.md](file:///C:/Agent/UR/_工作台/_tmp/consult_20261231_01/attachment_02_stage0_decision.md#L3)、[#L24](file:///C:/Agent/UR/_工作台/_tmp/consult_20261231_01/attachment_02_stage0_decision.md#L24) 引用了这两份记录，本次未附；若其中已对 `html_tags_only` schema 或混协议 manifest 有明文约定，修订规格前应核对保持一致。

---

### 六、仍应由用户拍板的问题

1. **302 分类停线口径**：是否同意在内存中按 `Location` 把 302 分为两类——`LOGIN_REDIRECT` / `AGECHECK_302` 触发 1 次即停（`BLOCKED`），而 `REDIRECT_OTHER`（如已下架跳商店首页 `/`）记为单品终态缺口继续跑（受单品连续断路器保护），以避免单个下架款反复打断整片？
2. **混协议 `series/manifest.json` 兼容方案**：在 `steam.sqlite` 保持 `rv-steam-local-3`、17 张导出 CSV 列不变、纯 `rv-s1-b0.1` series 逐字节不变的前提下，合入 `rv-s1-b0.2` 后，是否同意在 `series/manifest.json` 中将顶层 `protocol` 标为 `"mixed"`（或升级 `series_format` 并在 `included_batches` 增列各批 `protocol`）？
3. **阶段 4 冒烟样本扩为 5–6 款**：是否同意在 3–4 款已知可恢复 302 样本之外，加入 1 款已知港区锁区边界（`12140`）与 1 款无年龄信号 302 款，一次冒烟把 S1、S2 与非年龄门 302 全验证到位？
4. **凭据导入后单次自检权限**：是否同意本机凭据更新工具在您手工完成 InPrivate 登录导出后，提供可选的“单次只读自检 GET”（1 次请求确认 Cookie 有效），以免失效凭据开跑正式批次时浪费一个 `batch_id` 与 `.once` 标记？
