**审核结论：带说明通过（含回执必改项，无需重跑 6A；改完回执正文后交用户签认残差口径）**

阶段 6A 的真实联网执行（6A-1 目录快照 1 片 + 6A-2 探针 2 片）与三片离线合库（`build-series`→`audit-series`→`rebuild-series`）已达成核心验证目标，未命中任何硬停线或暂停复盘线，代码与旧批冻结边界按静态材料核对未见越界。不给无条件「通过」，原因有二：一是 p1/p2 各有 2 个协议 AppID 校验残差任务（`DETAIL_ID`/`HTML_ID`），使 [6A_采集授权单_20261223.md](file:///C:/Agent/UR/Remote%20Viewers%20Division/过程记录/6A_采集授权单_20261223.md#L115) 第十节第 2 条字面「零系统错误」不为零，需要用户按「已知非阻断披露项」显式签认；二是主审回执存在 1 处明确的字节合计口径错误（把两片探针合计写成三片合计）和 1 处授权单必录项漏列（每片 HTML 平均字节数与压缩率），须改完文本再归档，但不必重跑采集或合库。

---

## 一、阶段 6A 独立审核结论与残差裁量

**裁量结论：`residual_system_jobs=2`/片可接受为「带说明通过／已知非阻断披露项」，不构成 6A 验收阻断，也不必在 6A 收口前改代码；但在 6B 授权单动笔前，必须书面消解授权单口径冲突，并决定是否另签排查这 4 个 AppID。**

支持这一判断的静态证据有三层：

1. **它不是限流、阻断、传输或时钟故障。** 管家独立复核 [lead_6a2_p1_metrics_recheck.json](file:///C:/Agent/UR/Remote%20Viewers%20Division/_scratch/6A_20261223/logs/lead_6a2_p1_metrics_recheck.json#L1) 与 [lead_6a2_p2_metrics_recheck.json](file:///C:/Agent/UR/Remote%20Viewers%20Division/_scratch/6A_20261223/logs/lead_6a2_p2_metrics_recheck.json#L1) 显示，两片 10,166 次尝试全部 HTTP 200，`rate_limited=0`、`first_block_at=null`、`starts_after_block=0`、`html_302=0`，无 `CHALLENGE`、`TLS`、`TIMEOUT`、`TRANSPORT`、`CLOCK_INVERSION`。两片任务级 `residual_system_ratio` 分别为 `2/4673 = 0.0428%` 与 `2/5489 = 0.0364%`，不到 [6A_采集授权单_20261223.md](file:///C:/Agent/UR/Remote%20Viewers%20Division/过程记录/6A_采集授权单_20261223.md#L86) 第七节暂停线（`> 1%`）的二十分之一。
2. **失败形态高度指向单品上游响应异常。** 查 4 个残差任务对应的 8 份事件元数据，每次重试隔 30 秒以上仍返回完全相同的 HTTP 200 载荷字节数：
   - p1 `appid=201270`（`DETAIL_ID`）：[004605.json](file:///C:/Agent/UR/Remote%20Viewers%20Division/_scratch/steam-6a-20261223-p-001/events/004605.json#L1) 与 [004675.json](file:///C:/Agent/UR/Remote%20Viewers%20Division/_scratch/steam-6a-20261223-p-001/events/004675.json#L1) 均为 `http=200, wire_bytes=34208`；按 [protocol.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/protocol.py#L118-L123)，触发条件是 `appdetails` 缺少 `str(appid)` 键或 `data.steam_appid != appid`。
   - p1 `appid=12140` 与 p2 `appid=234080`、`235460`（`HTML_ID`）：[001106.json](file:///C:/Agent/UR/Remote%20Viewers%20Division/_scratch/steam-6a-20261223-p-001/events/001106.json#L1)、[001174.json](file:///C:/Agent/UR/Remote%20Viewers%20Division/_scratch/steam-6a-20261223-p-001/events/001174.json#L1) 均为 `29,245 B`，[002232.json](file:///C:/Agent/UR/Remote%20Viewers%20Division/_scratch/steam-6a-20261223-p-002/events/002232.json#L1)、[002314.json](file:///C:/Agent/UR/Remote%20Viewers%20Division/_scratch/steam-6a-20261223-p-002/events/002314.json#L1)、[002340.json](file:///C:/Agent/UR/Remote%20Viewers%20Division/_scratch/steam-6a-20261223-p-002/events/002340.json#L1)、[002422.json](file:///C:/Agent/UR/Remote%20Viewers%20Division/_scratch/steam-6a-20261223-p-002/events/002422.json#L1) 均为 `29,247 B`（正常商店页在 `95–491 KB`）；按 [protocol.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/protocol.py#L258-L270)，它们已通过 `CHALLENGE`、`HTML_INCOMPLETE`、`HTML_LANGUAGE`，只因缺少指向 `/app/<appid>/` 的 canonical 链接落入 `HTML_ID`。因失败尝试不落 `raw/*.body`，响应原文具体内容标「未验证」。
3. **冲突根源在授权单内部措辞与代码归类规则。** [ledger.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/ledger.py#L55) 仅把 `("HTTP_302", "HTTP_404", "DETAIL_UNAVAILABLE")` 列入 `ITEM_ERRORS`，其余错误一律由 [report.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/report.py#L275-L277) 与 [report.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/report.py#L307-L315) 计入 `system_failed` 与 `residual_system_jobs`。授权单第七节容许 `residual_system_ratio <= 0.01`，第十节第 2 条却写成字面「零系统错误」，两者本身打架。回执未把这 4 个任务抹零、未宣称无条件通过，做法恰当。

**6B 前的工程隐患提示（不阻断 6A）：** 因为 `DETAIL_ID`/`HTML_ID` 不在 `ITEM_ERRORS` 内，[ledger.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/ledger.py#L888-L899) 会对它们各多打 1 次 30 秒重试，更关键的是 [ledger.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/ledger.py#L928-L935) 的 `halt_reason()` 会把它们计入「连续 3 次系统错误→`CHECK` 停批」熔断器。6A 未撞线，是因为评论请求穿插在中间打断了连续计数；6B 若在老游戏或商店尾段遇到连续 3 个同类 AppID，可能误触 `CHECK` 硬停。但**不要**在未验正文前盲目把它们移入 `ITEM_ERRORS`，否则会削弱对 Steam 全站软返回首页的检测。

---

## 二、执行与口径一致性核对

### 2.1 授权单条款对照结果

- **6A-1 闸门（第四节）**：符合。[6a1_status.json](file:///C:/Agent/UR/Remote%20Viewers%20Division/_scratch/6A_20261223/logs/6a1_status.json#L1)、[6a1_seal.txt](file:///C:/Agent/UR/Remote%20Viewers%20Division/_scratch/6A_20261223/logs/6a1_seal.txt#L1) 与 [lead_6a1_metrics_recheck.json](file:///C:/Agent/UR/Remote%20Viewers%20Division/_scratch/6A_20261223/logs/lead_6a1_metrics_recheck.json#L1) 一致：自然 `DONE`，`used=6/20`，全 HTTP 200，`samples=0`，review/store 通道 0 次，`residual_system_jobs=0`，未压缩 `21,328,186 B`（20.34 MiB ≤ 512 MiB），归档 SHA-256 跨四处日志一致，目录 210,393 条无重复。
- **方案 A 批次名修正（第五节）**：属可接受的最小修正。[6A_采集授权单_20261223.md](file:///C:/Agent/UR/Remote%20Viewers%20Division/过程记录/6A_采集授权单_20261223.md#L54) 正文规则本就写定 `batch_prefix="steam-6a-20261223-p"` 并点名产出 `p-001`/`p-002`，仅 [L58](file:///C:/Agent/UR/Remote%20Viewers%20Division/过程记录/6A_采集授权单_20261223.md#L58) 表格与 [L23](file:///C:/Agent/UR/Remote%20Viewers%20Division/过程记录/6A_采集授权单_20261223.md#L23) 笔误为 `p1-001`/`p2-001`；而 [collect.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/collect.py#L442) 硬性要求 `document["batch_id"] == cfg.batch_id`。核对 [p1.json](file:///C:/Agent/UR/Remote%20Viewers%20Division/_scratch/6A_20261223/p1.json#L1)、[p2.json](file:///C:/Agent/UR/Remote%20Viewers%20Division/_scratch/6A_20261223/p2.json#L1) 与 [prep_6a2.json](file:///C:/Agent/UR/Remote%20Viewers%20Division/_scratch/6A_20261223/prep_6a2.json#L37-L79)，除 `batch_id` 对齐外，全部参数、窗口、阶梯（77 片只写前 2 片）、AppID 边界（`[10, 202310]` 与 `[202370, 268910]`）及哈希均与授权单一致，未见未披露偏离。用户确认方案 A 的原始对话记录不在附件内，标「未验证」。
- **串行执行与单次启动（第五、七、九节）**：符合。三片 `period` 严格串行不重叠（`09:34:08–09:34:29Z` → `09:42:18–10:15:58Z` → `10:21:56–10:57:40Z`），均在 `2026-12-23T09:15:00Z`–`2026-12-24T09:15:00Z` 窗内；三份 `*_status.json` 各自仅 1 条 `workers` 记录（`id=1, start_used=0, outcome=DONE`），无续跑、扩量或改配痕迹；施工指标与管家重跑三对 JSON 逐字节相同。
- **三片离线合库（第三、十节）**：符合。[build_series.json](file:///C:/Agent/UR/Remote%20Viewers%20Division/_scratch/6A_20261223/series_validation/build_series.json#L1)、[audit_series.json](file:///C:/Agent/UR/Remote%20Viewers%20Division/_scratch/6A_20261223/series_validation/audit_series.json#L1)、[rebuild_series.json](file:///C:/Agent/UR/Remote%20Viewers%20Division/_scratch/6A_20261223/series_validation/rebuild_series.json#L1) 证实按 `cat-001`→`p-001`→`p-002` 顺序合库，无旧包、无 `--s1-baseline`，落点在 `_scratch\6A_20261223\series_validation\series`，`byte_identical=true`，17 张表记录数全部闭环（如 `requests=6+4675+5491=10172`、`stage_status=6644+2016+1502=10162`、`texts=1502×3-3=4503`、`gaps=12+18=30`）。

### 2.2 逐条发现的回执与材料误差

| 级别 | 位置 | 问题描述与核对值 |
|---|---|---|
| **必改** | [Steam_阶段6A验收回执_20261223.md](file:///C:/Agent/UR/Remote%20Viewers%20Division/过程记录/Steam_阶段6A验收回执_20261223.md#L161)（另见 [request_6A.md](file:///C:/Agent/UR/Remote%20Viewers%20Division/外审/20261223_阶段6A独立审核_Neon/request_6A.md#L32)） | 写「两片合计实耗 10,172 次（含目录 6 次）、**三片合计未压缩 237.16 MiB、zip 47.55 MiB**」。查 [exit_checks_6a.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/_scratch/6A_20261223/exit_checks_6a.py#L405-L406) 与 [exit_checks.json](file:///C:/Agent/UR/Remote%20Viewers%20Division/_scratch/6A_20261223/exit_checks/exit_checks.json#L905-L906)，`248,675,585 B`（237.16 MiB）和 `49,857,807 B`（47.55 MiB）**只是 p1+p2 两片合计**，漏算了 6A-1 目录片（未压缩 `21,328,186 B`、zip `5,118,980 B`）。真实三片合计为未压缩 **`270,003,771 B`（257.50 MiB）**、zip **`54,976,787 B`（52.43 MiB）**；两片探针请求合计是 `10,166` 次，含目录三片合计才是 `10,172` 次。 |
| **必改** | [Steam_阶段6A验收回执_20261223.md](file:///C:/Agent/UR/Remote%20Viewers%20Division/过程记录/Steam_阶段6A验收回执_20261223.md#L57-L70) 与 [L151-L159](file:///C:/Agent/UR/Remote%20Viewers%20Division/过程记录/Steam_阶段6A验收回执_20261223.md#L151-L159) | 漏列 [6A_采集授权单_20261223.md](file:///C:/Agent/UR/Remote%20Viewers%20Division/过程记录/6A_采集授权单_20261223.md#L99) 第七节规定的每片必录项「**HTML 平均字节数与压缩率**」（只录了整包 zip/未压缩比）。这两项目前只在施工自述 [施工回报_6A-2_p1.md](file:///C:/Agent/UR/Remote%20Viewers%20Division/_scratch/6A_20261223/施工回报_6A-2_p1.md#L198)（`137,551.62 B` / `18.90%`）与 [施工回报_6A-2_p2.md](file:///C:/Agent/UR/Remote%20Viewers%20Division/_scratch/6A_20261223/施工回报_6A-2_p2.md#L155)（`139,426.6 B` / `18.83%`）出现，须补入回执并标明是否经管家独立复核。 |
| **应改** | [Steam_阶段6A验收回执_20261223.md](file:///C:/Agent/UR/Remote%20Viewers%20Division/过程记录/Steam_阶段6A验收回执_20261223.md#L67)、[L157](file:///C:/Agent/UR/Remote%20Viewers%20Division/过程记录/Steam_阶段6A验收回执_20261223.md#L157)、[L179](file:///C:/Agent/UR/Remote%20Viewers%20Division/过程记录/Steam_阶段6A验收回执_20261223.md#L179) | 字节换算与单位不统一：p1 未压缩 `82,853,088 B / 1,048,576 = 79.0149 MiB`，应舍入为 **`79.01 MiB`** 而非 `79.02 MiB`（沿用了 [施工回报_6A-2_p1.md](file:///C:/Agent/UR/Remote%20Viewers%20Division/_scratch/6A_20261223/施工回报_6A-2_p1.md#L127) 笔误）；L179 将 6A-1 zip `5,118,980 B` 写为十进制 `5.12 MB`，而全文均用二进制 `MiB`（应统一写作 **`4.88 MiB`**）。 |
| **应改** | [Steam_阶段6A验收回执_20261223.md](file:///C:/Agent/UR/Remote%20Viewers%20Division/过程记录/Steam_阶段6A验收回执_20261223.md#L80) 与 [L165-L181](file:///C:/Agent/UR/Remote%20Viewers%20Division/过程记录/Steam_阶段6A验收回执_20261223.md#L165-L181) | L80 前后半程有效响应率差，p1 取按完成序（`0.2568 pp`），p2 取按时间中点（`0.396 pp`，且未注正负方向，实为后半更高），两者均为施工自述派生值、未见管家独立复核，建议统一口径并标出来源。另外，授权单第十节第 4 条（[L117](file:///C:/Agent/UR/Remote%20Viewers%20Division/过程记录/6A_采集授权单_20261223.md#L117)）要求「静态证据／运行证据分列」，现回执只做了观测覆盖三分法，建议显式补一栏静态 vs 运行证据索引。 |
| **附注（施工自述，不改原日志）** | [施工回报_6A-1.md](file:///C:/Agent/UR/Remote%20Viewers%20Division/_scratch/6A_20261223/施工回报_6A-1.md#L90)；[施工回报_6A-2_p1.md](file:///C:/Agent/UR/Remote%20Viewers%20Division/_scratch/6A_20261223/施工回报_6A-2_p1.md#L110) | `施工回报_6A-1.md:90` 将 512 MiB 上限余量误算为 `493.11 MiB`（实为 `491.66 MiB`）；`施工回报_6A-2_p1.md:110` 称 `6a2_p1_metrics.json` 的 `period` 用 `+08:00` 表示，实读 [6a2_p1_metrics.json](file:///C:/Agent/UR/Remote%20Viewers%20Division/_scratch/6A_20261223/logs/6a2_p1_metrics.json#L1) 原文是 `+00:00`（UTC 数值本身没错）。 |

---

## 三、出口核对解读

对照 [exit_checks_6a.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/_scratch/6A_20261223/exit_checks_6a.py#L1-L460)、[exit_checks.json](file:///C:/Agent/UR/Remote%20Viewers%20Division/_scratch/6A_20261223/exit_checks/exit_checks.json#L1-L908) 及四份 CSV，回执第六节除 6.4 字节合计错误与漏列 HTML 平均字节/压缩率外，其余数字与逻辑基本自洽，但有一处内容形态值得点透：

- **带内陡崖合理且核对闭环**：p1（AppID `10–202310`）`pre_2010` 占已验型 `465/951 = 48.90%`，p2（AppID `202370–268910`）骤降至 `3/1041 = 0.29%`，反映了 Steam 2010 年前后 AppID 分配区间恰好切在 20 万附近，两片样本分流全部加总闭环（p1 `238+11+475+465+11=1200`；p2 `146+13+1027+3+11=1200`）。
- **`date_unknown` 22 款暗含工具类条目（应补披露）**：22 条均 `release_raw=""`、`coming_soon=0`、`app_type="game"`（[exit_date_unknown.csv](file:///C:/Agent/UR/Remote%20Viewers%20Division/_scratch/6A_20261223/exit_checks/exit_date_unknown.csv#L1-L23)）。但逐行看 p2 清单（[exit_checks.json](file:///C:/Agent/UR/Remote%20Viewers%20Division/_scratch/6A_20261223/exit_checks/exit_checks.json#L570-L614)），里面包含 **`appid=233800`（`Arma 3 Tools`）** 和 **`appid=250820`（`SteamVR`）**，两者的 `early_access=null`（意味着 `genres` 为空）。按 [model.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/model.py#L378)，`software_suspect = int(bool(genres) and genres <= SOFTWARE)`，因此 `genres` 为空时 `software_suspect` 恒为 0。这两款这次因无发售日期落入 `date_unknown` 而未进 `games`，但暴露出「官方目录带 `include_software=false` 仍会返回少量 `type="game"` 且无 `genres` 的工具/运行时条目，且现有 `software_suspect` 对空 `genres` 无检测能力」。建议在回执 6.1 补一句风险说明，供 6B 留意。
- **`NO_CURRENT_TEXT`、非英文回退、`about==detailed` 与 302 区分**：
  - `NO_CURRENT_TEXT` 3 条全在 p2（`appid=251230` 两字段、`265830` 一字段），[exit_no_current_text.csv](file:///C:/Agent/UR/Remote%20Viewers%20Division/_scratch/6A_20261223/exit_checks/exit_no_current_text.csv#L1-L4) 与 [exit_checks_6a.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/_scratch/6A_20261223/exit_checks_6a.py#L326-L370) 证实原体哈希一致、键存在非空、`all_data_nonws=0`（仅含 `video`/`source`/`img`/`br`/`span`），分列「源媒体无文字块 3 / 键缺失 0 / 疑似误吞 0」成立。
  - 非英文回退 0/0（[exit_non_english_fallback.csv](file:///C:/Agent/UR/Remote%20Viewers%20Division/_scratch/6A_20261223/exit_checks/exit_non_english_fallback.csv#L1) 仅表头），按用户既定裁决只披露不作门禁；`plain_text` 重算 `4503/4503` 一致、乱码 0；`about_the_game == detailed_description` 分母取两字段均在（475 与 1,025），89.47% / 85.66% 自洽。
  - 3 款缺标签（`12140`、`234080`、`235460`）均归因于 `HTML_ID` 而非 `HTTP_302`，分列清楚；零 302 下 `age_gate_any` 守卫无样本可判的表述准确。

---

## 四、6A → 6B 校准与授权单必写约束

1. **必须重定单片 `max_calls` 或缩片大小**：单款过审且准入的游戏无重试上限是 **5 次请求**（3 次 `review` + 1 次 `detail` + 1 次 `html`），1,200 款的理论无重试顶线就是 6,000 次。p2 准入率 85.58% 已打到 `5,491/6,000`（91.52%，4.576 次/AppID），后续 0–5% 分片（`p-003` 起）一旦准入率逼近 90% 或稍多重试，沿用 `1,200×6,000` 极易撞 `COUNT`。6B 授权单须明确写出按「`5 × shard_size` 再留约 10% 重试余量」核定 `max_calls`（如 1,200 款配 `6,500–6,600` 次，或缩片保 6,000 硬顶），并继续写明未用额度不结转。
2. **必须在 6B 授权单内消除「零系统错误」与「≤1% 暂停线」的条款打架**：把第十节拆分写清——401/403/429、`BLOCK_ERRORS`、`CLOCK`/`CLOCK_INVERSION`、`REQUEST_AFTER_BLOCK` 要求硬零；协议校验类残差（`DETAIL_ID`/`HTML_ID`）与偶发传输残差服从第七节 `residual_system_ratio <= 0.01` 并逐条入 `exit_gaps.csv`。同时由用户在 6B 前二选一拍板：
   - **选项 A（不改代码）**：冻结 `879273a` 继续 6B，授权单明示若因连续 3 个 `DETAIL_ID`/`HTML_ID` 误触 `CHECK`（[ledger.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/ledger.py#L928-L935)）须按暂停复盘处理而非自动重开；
   - **选项 B（先另签只读诊断再决定是否改代码）**：先对这 4 个 AppID 做窄范围单次诊断，确认上游载荷形态后再评估是否细分错误码与独立熔断器。
3. **高阶梯分片须防 `512 MiB` 未压缩硬顶**：p2 含 1,025 个有效 HTML，未压缩已达 `158.14 MiB`（约每准入款 154 KiB）。若后续阶梯（`2,000` / `3,000` / `4,500` 款/片）遇到高准入段，`4,500` 款片可能突破 512 MiB 硬停线；当然高 AppID 段评论过关率可能明显走低（待测）。6B 进入每个新阶梯段（`0.05–0.25`、`0.25–0.65`、`0.65–1.0`）时，须先跑单片或双片探针核定实际准入率与未压缩字节，再放行整段。
4. **6B 出口核对新增两项常规观察**：沿用逐片分列与 CSV 清单，并增加检查 `genres` 为空但进入 `admissions`/`default_games` 的条目（防工具/运行时漏进游戏库）。
5. **不可外推的读数与 6B 前/中须补验区间**：
   - **不可外推**：p1/p2 的 `pre_2010`（48.90% vs 0.29%）、请求密度（3.896 vs 4.576）、准入率（39.58% vs 85.58%）均仅代表 `AppID 10–268,910` 的两小段，不能推算 0–5% 余部或后 95% 目录，也不得折算成排期；`html_302=0`（1,505 次）不能外推至中高段（`>1.5M` / `>=3.5M`）；约 70 分钟总运行时长、10,166 次请求零 429 不能外推长时间连续采集的限流阈值；2,400 款 / 415 MiB 峰值内存不能外推全量合库内存曲线。
   - **待补验区间**：0–5% 剩余分片（`p-003` 起，AppID > 268,910）；`0.05–0.25`、`0.25–0.65`、`0.65–1.0` 三段真实准入率、302 率（含 B1 `age_gate_any` 守卫实测）、非英文回退率与未压缩体积；顺延中的 `≥5,000 款 / ≥25,000 请求` 十档验速与峰值内存门槛（待 6A+6B 累积跨线后补验）。

---

## 五、审阅覆盖、未验证边界与最小收口步骤

### 5.1 实际已读材料（纯只读，零命令、零修改）

- 求援件、回执与授权单：`request_6A.md`、`过程记录\Steam_阶段6A验收回执_20261223.md`、`过程记录\6A_采集授权单_20261223.md`。
- 预备与配置：`预备日志_6A-2_20261223.md`、`prep_6a2.json`、`cat.json`、`p1.json`、`p2.json`。
- 施工回报与全套日志：`施工回报_6A-1.md`、`施工回报_6A-2_p1.md`、`施工回报_6A-2_p2.md`；`logs\` 下三组 `lead_*_metrics_recheck.json`、`*_metrics.json`、`*_status.json`、`*_seal.txt`、`*_collect.log`；4 个残差任务对应的 8 份 `events\*.json`。
- 合库与出口核对：`series_validation\` 下 `build_series.json`、`audit_series.json`、`rebuild_series.json`、`memory_check\memory_summary.json`；`exit_checks_6a.py`、`exit_checks\exit_checks.json` 及 4 份 CSV。
- 冻结代码（静态对照口径）：`steam\protocol.py`、`steam\report.py`、`steam\ledger.py`、`steam\collect.py`、`steam\plan.py`、`steam\model.py`。

### 5.2 无法静态核对而标「未验证」的部分

1. 实时仓库与文件状态：`git status --porcelain`、`git diff 879273a -- steam/ tests/`、`HEAD=48124db...`，以及旧批、`交付\` 未被改动的实时现场。
2. 归档与配置文件的实算 SHA-256（含未附全文的 `p1.plan.json`/`p2.plan.json` 及三个二进制 zip 包），本次只核对了跨文档/JSON 哈希字符串一致。
3. 用户「同意方案 A」及 14:50、16:19 裁决的原始对话上下文（仅据附件转述）。
4. `Steam API Key.txt` 进程内隔离（静态日志中未见密钥明文，但无法静态证明进程外无其他访问）。
5. 正式合库墙钟耗时（139.602 / 75.843 / 140.227 s）、各 CLI 命令真实退出码（仅 `memory_summary.json` 内嵌 `exit_code: 0`）、以及施工自述派生的两片分半有效率差与 HTML 平均字节/压缩率。
6. 4 个 `DETAIL_ID`/`HTML_ID` 任务的真实上游响应正文内容（失败未落 `raw/*.body`）。
7. 未实测边界：真实 NTP 回拨/阻断分布、28k 重型压测（skip）、`≥5,000 款/≥25,000 请求`十档验速门槛、AppID > 268,910 的目录区间。

### 5.3 6A 收口最小修订清单（无需重跑采集或合库）

1. **P0（送用户签认前必改）**：修正 [Steam_阶段6A验收回执_20261223.md](file:///C:/Agent/UR/Remote%20Viewers%20Division/过程记录/Steam_阶段6A验收回执_20261223.md#L161) 将「三片合计未压缩 237.16 MiB、zip 47.55 MiB」改为区分列明「两片探针合计 `237.16 MiB` / `47.55 MiB`（10,166 次）；含 T0 三片合计 **`257.50 MiB` / `52.43 MiB`（10,172 次）**」；在 4.2 或 6.4 补齐每片 HTML 平均字节数与压缩率（优先由管家对两归档离线复核一次，或显式注明引自施工自述）。
2. **P1（同轮顺手改齐）**：将 p1 未压缩体积 `79.02 MiB` 改为 `79.01 MiB`、6A-1 zip `5.12 MB` 统一为 `4.88 MiB`；在 6.1 补一句 `date_unknown` 含 `Arma 3 Tools`/`SteamVR` 与空 `genres` 对 `software_suspect` 盲区的观察；显式补一栏「静态证据 vs 运行证据」索引，统一 4.3 两片分半有效率的切分口径。
3. **P0（治理拍板）**：回执改定后，请用户签认两件事——① 阶段 6A 按「带说明通过」结项（将 4 个协议 AppID 残差记为已知非阻断披露项）；② 6B 授权单采用上文选项 A 还是选项 B 处理 `DETAIL_ID`/`HTML_ID` 及重定单片请求硬顶。
