---
kind: spec
status: draft
domain: skill-dev
when: 与 Searchlight 对齐 Steam 库下游读取口径、联查模板与前提限定时阅读
---

# Searchlight 下游口径同步说明（草案 · 待两侧记录与用户签认）· 2026-12-23

> 状态：**草案，未生效**。依据用户 2026-12-23 16:19 对前提核对结论与样本限定的确认起草；按跨项目流程需在 RVD 与 Searchlight 两侧各记一份、由用户签认后生效；签认前不改 Searchlight 库结构或检索代码，不直写 Searchlight 工作目录。落款：管家小助理（Remote Viewers Division）。

## 一、适用范围与样本限定

- 适用对象：RVD 发布的 Steam 累积库（当前 `rv-steam-local-3`，及阶段 6A 起按 D1 独立建立的纯 v2 新库）。只读消费，不修改上游库。
- 本草案的结构性规则来自现行源码（`steam/model.py` `games`/`default_games` 视图与 `tags`/`details` 表、`steam/export.py` `gaps` 视图、`steam/model.py` `game_fts` 与 `locate`）与 2026-12-23 只读复核；文中数字来自 RVD 阶段 5B 临时验证库（754 款已准入：S1 + B6-A + B7；`html_status` OK 710 / RETRY 44），并在 `mode=ro&immutable=1` 下独立复算。**数字是截至 2026-12-23 的样本读数，不是全量承诺或排期；阶段 6A 正式库建成后须按同口径复验。**

## 二、口径规则

### 1. 标签检索与聚合必须显式处理「未知标签」

- `games.html_status` 来自 `games` 视图对 `stage_status`（`stage='html' AND arg='english'`）的 `LEFT JOIN`：英文页成功取到为 `OK`，该阶段未成功可为 `RETRY`（当前样本 44 款全部 `HTTP_302`），中断分片下还可能出现 `NOT_STARTED`；`NULL` 表示无记录（`steam/export.py` 字典注明「空为无记录」）。**不要把 `html_status` 只当成 `OK`/`RETRY` 两种取值**；当前 754 款样本的 `OK 710 / RETRY 44` 只是该样本分布。
- `tags` 表按 `(appid, tag)` 存历史，当前有效标签读 `active=1`（`tag_rank` 1–20 保序）。对未知标签游戏（当前样本 44 款 `RETRY` 且 `tags` 表没有任何行），**「查不到某标签」可能只是该款标签未知，不等于没有该标签**。按标签检索、计数、聚合或做否定条件时，须用 `LEFT JOIN games.html_status` 或 `gaps` 显式分出「有／明确无／未知」；不要把未知并入「无」。样本中 Horror/Indie/Simulation 等标签的「无该标签」聚合，若不排除未知，会把 44 款未知静默计入。
- 跨批注意：若某游戏在较早批次英文页成功取到标签、较晚批次又遇 302，可能出现 `html_status='RETRY'` 与 `tags` 保留历史 `active=1` 行并存；判断「未知标签」时以「无 `active=1` 标签行且 `html_status` 不是 `OK`」为准，不要仅凭 `html_status` 推断标签存在与否。

```sql
-- 有某 active 标签的游戏
SELECT g.appid, g.name
FROM default_games g
JOIN tags t ON t.appid = g.appid AND t.active = 1
WHERE t.tag = :tag;

-- 未知标签游戏及原因（不可当作“无该标签”；LEFT JOIN 以覆盖 html_status 为 NULL/NOT_STARTED 等无记录情形）
SELECT g.appid, g.name, g.html_status, p.failure
FROM default_games g
LEFT JOIN gaps p ON p.appid = g.appid AND p.stage = 'html' AND p.arg = 'english'
WHERE (g.html_status IS NULL OR g.html_status != 'OK')
  AND NOT EXISTS (SELECT 1 FROM tags t WHERE t.appid = g.appid AND t.active = 1);

-- 明确没有某标签：仅在 html_status='OK' 且无该 active 标签时成立
SELECT g.appid, g.name
FROM default_games g
WHERE g.html_status = 'OK'
  AND NOT EXISTS (SELECT 1 FROM tags t
                  WHERE t.appid = g.appid AND t.active = 1 AND t.tag = :tag);
```

### 2. `games` 没有失败码直列，取原因必须联 `gaps`

- `games` 共 23 列，只有 `html_status`（OK/RETRY）与 `tags_verified_at`，没有 `HTTP_302` 等失败码列。
- `gaps` 视图（`stage, arg, status, failure, checked_at, batch_id, seq, last_good_at`）同时含不同阶段的缺口：样本中 `html/english/RETRY/HTTP_302` 44、`review/all/NOT_STARTED/NOT_STARTED` 2,715、`detail/english/RETRY/DETAIL_UNAVAILABLE` 3、`text/*/MISSING/NO_CURRENT_TEXT` 9。联查时必须带 `stage`、`arg`（需要时再带 `failure`）过滤，不能只按 appid 联。

```sql
-- 例：取英文页 302 缺口原因（44/44 可经此联回）
SELECT g.appid, g.name, p.failure, p.checked_at
FROM default_games g
JOIN gaps p ON p.appid = g.appid AND p.stage = 'html' AND p.arg = 'english'
WHERE g.html_status = 'RETRY';
```

### 3. `age_gate_any` 是派生规则，不是现成列

- 现行 `games` 视图只有 `required_age` 与 `adult_signal`；`age_gate_any` 不在任何已发布表/视图里，是 RVD 用于 B1 离线无成人信号 302 守卫的离线派生表达式；`details.age_evidence` 是含 `content_descriptors`、`ratings`、`adult_signal_sources` 的 JSON（`games` 视图不暴露该列，复算须联 `details`）。
- 完整表达式：`age_gate_any = details.required_age 非 0 或 details.adult_signal == 1 或 details.age_evidence -> content_descriptors.ids 非空`。按 **distinct AppID** 计，不按尝试计。B1 正式单片守卫需同时满足「单片 `html/HTTP_302` 中 `age_gate_any == 0` 款数 `>= 3` 且占该片 302 去重款数 `>= 20%`」，两条件缺一不触发。
- `adult_signal` 窄于 `age_gate_any`：只在 `required_age` 显式 ≥18 或地区 `ratings` 明示 18/18+ 时记 1，否则为空（空不是「全年龄结论」，也不是「没有成人内容」）。样本 754 款中 `adult_signal=1` 147 款（19.50%），含主流 M 级/暴力向游戏（地区 18+ 年龄提示），不能当作「是否成人内容」的判定。仅看 `adult_signal` 会把 533540、535490 等仅靠内容描述符命中 302 的游戏误算作无成人信号。
- 若 Searchlight 需要该字段做筛选或分析，建议由 RVD 在后续版本以只读视图或导出列提供时另走变更签认；在此之前请在 Searchlight 侧用上述表达式从 `details` 联算，并注明是派生字段。

- 基表口径提示：下面模板查 `default_games`（已过滤 `software_suspect=1`），用于日常检索口径；若要按 RVD B1 守卫对全部已准入游戏（含软件疑点）复算，改查 `games` 或直接以 `details` 为基表（`games` 为 `admissions JOIN registry JOIN details LEFT JOIN stage_status`，754 款样本中 `default_games` 与 `games` 均为 754 行）。

```sql
-- 派生 age_gate_any（日常口径：default_games，已过滤 software_suspect=1；按 distinct AppID；需联 details）
SELECT g.appid,
       CASE WHEN COALESCE(CAST(NULLIF(d.required_age, '') AS INTEGER), 0) <> 0
              OR d.adult_signal = 1
              OR COALESCE(json_array_length(json_extract(d.age_evidence, '$.content_descriptors.ids')), 0) > 0
            THEN 1 ELSE 0 END AS age_gate_any
FROM default_games g
JOIN details d ON d.appid = g.appid;
```

### 4. `game_fts` 与 `M.locate` 的检索面与连字符差

- `game_fts`（FTS5，`unicode61 remove_diacritics 2`）覆盖 `name`、`aliases`、三列正文（`short_description`、`about_the_game`、`detailed_description`）、`genres`、`categories`、`tags`。
- `M.locate`（`verify.py find` 同一函数）只回查三列正文；它先用同一个 FTS 取候选，再用**字面词**正则（保留空格）定位并给出偏移与上下文。`unicode61` 把连字符当分隔符，`open-world` 在 FTS 中等价于 `open world`，但字面空格正则不匹配 `open-world`。
- 样本实测：`open world` FTS 命中 44 款，字面空格正则在三列正文命中 29 款；仅 FTS 命中的 15 款原文全部写 `open-world`（0 款为其它原因漏配）。该差异只在 754 款样本、单个短语上实测，不能外推所有短语的规模。
- 建议：Searchlight 做多词短语回查前，对连字符/空白做归一化（或同时对 `open-world` 变体回查），并披露「FTS 候选集」与「`locate` 可定位片段」口径不同：FTS 命中但 `locate` 未返回片段时，不等于原文没有该词。`locate` 只覆盖三列正文，名称/别名/分类/标签的 FTS 命中不能靠 `locate` 取片段。

### 5. 证据重复与缺口语义

- `about_the_game` 与 `detailed_description` 同时存在 749 款中 611 款原串完全相等（`plain_text` 相等同数，81.58%）。两列独立保留但在证据计数/引用时不能当两份独立证据。
- `NO_CURRENT_TEXT`（样本 9 条字段）是源字段只有视频/图片/排版标签、没有文字节点，不是键缺失、不是空串、不是 `plain_text` 清洗吞字；报告与下游披露应把「源媒体无文字」与「字段缺失」分列。全样本 `plain_text` 与原文重算一致、705/705 处 `locate` 返回偏移/上下文/原 JSON 指针核验全等。

### 6. 非英文回退文本原样入库（用户 2026-12-23 约 14:50 裁决）

- 三列正文是请求 `l=english` 时 Steam 返回的原文；少数游戏仍返回本地化文案（样本 754 款中明显非英文回退 10 款＝1.33%，9 中文、1 俄文；高 AppID 段 s3 为 5/121＝4.13%）。用户已裁决：**原样纳入数据库，不因语种打回、不剔除、不据此停批；3% 不设为暂停复盘线，只保留每片披露**。面向特定地区受众开发的游戏合法存在，本地化文本是 Steam 数据形态而非解析缺陷。
- 下游影响：英文关键词检索可能漏掉正文为本地化文本的游戏，这是已知特征而非入库缺陷；Searchlight 若做英文检索/主题召回，应在方法说明中披露此局限，不能把英文检索零命中直接解释为「游戏不涉及该主题」。当前库没有单独的语种列；是否增加语言标记属后续变更，另行签认。

## 三、版本与变更

- 本说明为 RVD 侧草案；Searchlight 侧记录同一版本（文件名、日期、内容哈希或逐字副本）后，报用户签认生效。
- 任何字段/语义变更按跨项目流程处理：先在两侧记录变更并由用户签认，再改代码或查询；破坏性变更升级主版本并双边签认；字段或版本不兼容时停在接入前，不静默回退到旧在线方案。
- 正式全量库由阶段 6A 独立纯 v2 新系列起建；其规模、样本与拒收/披露数字在全量库落成后按同口径复验并回写本说明的样本限定节。
