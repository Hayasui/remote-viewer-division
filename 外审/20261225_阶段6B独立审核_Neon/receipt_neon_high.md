# 阶段 6B 真实联网执行与验收独立审核回执 · Neon high（只读）

**审核结论：带说明通过（含回执 3 项必改、无需重跑阶段 6B 或临时合库）。**

---

## 一、阶段 6B 独立审核结论与重点裁量

阶段 6B 的真实联网执行、暂停复盘处置、十归档临时合库与离线出口核对核心事实成立，未见阻断项；但主审文件 [Steam_阶段6B验收回执_20261225.md](file:///C:/Agent/UR/Remote%20Viewers%20Division/过程记录/Steam_阶段6B验收回执_20261225.md) 存在 **3 处必须修订的文本/算术不一致**（见下表与第四节），修订回执后即可按既有结论结项，无需重跑任何分片或合库命令。

1. **(a) p003 旧口径第 4 条命中后的暂停复盘、第十节补签与保持封存不重跑：可接受。**
   - p003 自然 `DONE` 后，旧口径下 4 个 302 去重 AppID 中 3 个（`270090`、`297350`、`313080`）无信号（3 ≥ 3 且 75% ≥ 20%），执行方按授权单停启 p004、保留现场、完成离线查因，并经用户授权做匿名 Edge InPrivate 实机核对后由用户于 `2026-12-24 20:48 UTC+8` 签认 [6B_采集授权单_20261224.md](file:///C:/Agent/UR/Remote%20Viewers%20Division/过程记录/6B_采集授权单_20261224.md#L103-L110) 第十节补充条款；p004 实际启动时间 `2026-12-24T12:50:48.568Z`（UTC+8 20:50:48，见 [memory_summary.json](file:///C:/Agent/UR/Remote%20Viewers%20Division/_scratch/6B_20261224/series_validation/memory_summary.json#L239-L242)），严格晚于签认时刻。
   - p003 归档内容完整、无系统错误，保留原 `DONE` 封存不重跑、不改归档，同时在回执中保留旧口径命中历史事实并将新口径重判（0/4）限定为披露项，符合审计可追溯原则。
   - **风险提示（面向 6C/7，不阻断 6B）**：第十节增补的「任一地区 `required_age` 为正整数（≥1）」阈值偏宽（多数低龄分级如 12/13 甚至 3/7 岁游戏均满足），在 6B 因整体 302 率极低（0.46%–1.11%）未造成误放行，但进入 6C/7 大规模阶段前应评估是否收紧（如要求 `use_age_gate=true` 或地区年龄 ≥16/18），防止削弱第 4 条守卫对真实异常 302 的敏感度。
2. **(b) p004–p009 过闸与整体执行形态：达到「带说明通过」条件，无阻断。**
   - 七片均单次启动、串行执行、自然 `DONE`、`pending=0`、`NOT_STARTED=0`，无 401/403/429、无 `BLOCK_ERRORS`、无 `CLOCK`/`CLOCK_INVERSION`、无 `REQUEST_AFTER_BLOCK`，`rate_limited=0`、`first_block_at=null`、`starts_after_block=0`。
   - 偶发系统类失败共 4 次尝试（p005 `TIMEOUT`×1、p006 `HTTP_502`×1、p007 `TIMEOUT`×2，均在 `review` 阶段，`try_no` 分布各见对应 `derive.json`），全部自动重试成功，七片 `residual_system_jobs=0`、`DETAIL_ID`/`HTML_ID`=0。6A 的 4 个协议 AppID 残差沿用已签「已知非阻断披露项」，不构成 6B 阻断。
3. **(c) 四类数据形态观察：均不构成 6B 阻断，无需先改代码或重跑。**
   - **源响应 mojibake 2 字段行**（[exit_checks.json](file:///C:/Agent/UR/Remote%20Viewers%20Division/_scratch/6B_20261224/exit_checks/exit_checks.json#L1293-L1298) p-003 `"mojibake_â€": 2`）：`plain_text` 与 `M.plain(raw_html)` 重算 16,198/16,198 全一致（`mismatch=0`），属上游响应自带而非解析器引入；授权单 [6B_采集授权单_20261224.md](file:///C:/Agent/UR/Remote%20Viewers%20Division/过程记录/6B_采集授权单_20261224.md#L75) 的「乱码标记全 0」位于第六节出口核对而非硬停/硬零门禁，回执按「不记零」如实披露处理得当（但机读层未落具体 AppID/字段，见第四节应改项）。
   - **明显非英文回退 3 字段 / 1 款**（[exit_non_english_fallback.csv](file:///C:/Agent/UR/Remote%20Viewers%20Division/_scratch/6B_20261224/exit_checks/exit_non_english_fallback.csv#L1-L4)，p-008 `473460`）：按用户 2026-12-23 约 14:50 裁决仅作披露项，非暂停线。
   - **`genres` 为空但准入 6 款**（[exit_genres_empty_admitted.csv](file:///C:/Agent/UR/Remote%20Viewers%20Division/_scratch/6B_20261224/exit_checks/exit_genres_empty_admitted.csv#L1-L7)）：其中 5 款（`71250`、`202530`、`241930`、`243020`、`457600`）从名称看均为常规游戏（含 AAA 游戏 `Middle-earth™: Shadow of Mordor™`），仅 `104600`（`Portal 2 - The Final Hours`）疑似互动电子书/幕后特辑（仅据库内名称推断，实际内容未验证）。盲目过滤空 `genres` 会误杀真实游戏，而 `software_suspect` 对空 `genres` 恒 0 确已印证已知盲区；属下游口径裁量问题，本轮冻结代码仅作登记披露合理。
   - **`name_anomaly=1` 1 款**（[exit_checks.json](file:///C:/Agent/UR/Remote%20Viewers%20Division/_scratch/6B_20261224/exit_checks/exit_checks.json#L2535-L2547)，p-007 `434430` `Abbot's Book Demo`）：按既有设计仅打标、不过滤，留人工复核，非阻断。

---

## 二、执行与口径一致性核对

### 2.1 授权单第三至五、七、八、九、十节对照

| 核对维度 | 依据（原始日志/文件） | 结论 |
|---|---|---|
| 计划/配置哈希与共同参数 | 授权单第三节 [6B_采集授权单_20261224.md](file:///C:/Agent/UR/Remote%20Viewers%20Division/过程记录/6B_采集授权单_20261224.md#L27-L37) vs [prep_6b.json](file:///C:/Agent/UR/Remote%20Viewers%20Division/_scratch/6B_20261224/prep_6b.json#L12-L138)、`6b_p003..p009_status.json`、`6b_p003..p009_seal.txt`、`6b_p003..p009_metrics.json`、[audit_series.json](file:///C:/Agent/UR/Remote%20Viewers%20Division/_scratch/6B_20261224/series_validation/audit_series.json#L1) | 七片 `plan_sha256`、`config_sha256`、`max_calls`（6×6,600+5,060）、`concurrency=4`、`window_s=3600`、`reserve_s=40` 全一致（p003–p008 磁盘原 `.plan.json`/`.json` 字节未独立重算哈希，见第五节） |
| 有效窗、单次启动、严格串行 | `6b_p003..p009_status.json` 的 `workers` 数组与 [memory_summary.json](file:///C:/Agent/UR/Remote%20Viewers%20Division/_scratch/6B_20261224/series_validation/memory_summary.json#L214-L320) 的 `period` | 七片 `workers` 均仅 1 条（`id=1, start_used=0, outcome="DONE"`，PID 依次 `15528/4644/19892/48756/33840/56488/2412`）；起止 UTC 依次 `05:41:44Z–06:14:14Z`、`12:50:48Z–13:19:42Z`、`13:25:23Z–13:52:46Z`、`13:58:56Z–14:26:48Z`、`14:31:47Z–14:58:46Z`、`15:05:24Z–15:30:51Z`、`12-25T01:39:44Z–01:56:46Z`，严格串行无重叠，全在有效窗 `2026-12-24T04:00:00Z`–`2026-12-26T04:00:00Z` 内且早于建议最晚启动 `2026-12-25T18:00:00Z` |
| 预算硬顶与体积/磁盘 | `6b_p003..p009_metrics.json`、`6b_p003..p009_seal.txt` | 七片 `used` 合计 `25,447 / 44,660`（43.24%–71.98%）；最大 `uncompressed_bytes` 为 p003 `128,145,258 B`（≤512 MiB）；磁盘空间静态不可重测（标「未验证」） |
| 硬停、暂停 1–7、仅告警 | `6b_p003..p009_metrics.json`、`6b_p004..p009_derive.json`、[暂停复盘_p003_20261224.md](file:///C:/Agent/UR/Remote%20Viewers%20Division/_scratch/6B_20261224/暂停复盘_p003_20261224.md#L22-L35) | 硬停全 0；暂停 1 最大 0.0%（≤1%）；暂停 2 最大 p004 `0.3808%`（≤5%）；暂停 3 最大 p009 `1.1070%`（≤30%），连续两片远低于 25%；暂停 4 旧口径仅 p003 命中（3/4=75%），新口径七片均 0 无信号；暂停 5 半程有效率最大差 `0.1361 pp`（≤3 pp），吞吐较前序同带均值最大降幅 p009 `-6.36%`（未骤降 >40%）；暂停 6 均自然 `DONE`；暂停 7 零 `DETAIL_ID`/`HTML_ID`；仅告警低段最大 `1.1070% < 5%`，累计 `27/5,403 = 0.4997% < 8%` |
| 管家独立复核 | [lead_6b_p003_metrics_recheck.json](file:///C:/Agent/UR/Remote%20Viewers%20Division/_scratch/6B_20261224/logs/lead_6b_p003_metrics_recheck.json#L1)、[lead_6b_p009_metrics_recheck.json](file:///C:/Agent/UR/Remote%20Viewers%20Division/_scratch/6B_20261224/logs/lead_6b_p009_metrics_recheck.json#L1)、[lead_6b_p009_derive_recheck.json](file:///C:/Agent/UR/Remote%20Viewers%20Division/_scratch/6B_20261224/logs/lead_6b_p009_derive_recheck.json#L1) | p003 `lead` 复核与 `6b_p003_metrics.json` 逐字节一致；p009 `lead` 复核与施工版 metrics/derive 除 `archive` 绝对/相对路径写法外全部字段一致。注：p004–p008 未见独立 `lead_6b_p004..p008_*_recheck.json` 留档（由 [exit_checks_6b.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/_scratch/6B_20261224/exit_checks/exit_checks_6b.py#L221) 独立按 SHA 打开归档复读） |
| 代码冻结与工作树/外发边界 | `seal.txt`/`metrics.json`/`audit_series.json` 中 `script_commit` | 观察到三组不同提交：`d531d29…`（p003）、`b4e9bd5…`（p004–p008）、`98c5de8…`（p009 与合库），与「纯文档提交」陈述相容，但静态只读无法验证 `git diff 879273a -- steam/ tests/` 为空及未碰 `交付\`/旧批/密钥，均标「未验证」 |

### 2.2 回执、`exit_checks.json` 与原始日志交叉比对发现的错误与偏差

1. **【必改 1】归档数与批次数自相矛盾（10 归档/10 批误写作「9 归档/九批」）**
   - 事实：T0（`steam-6a-20261223-cat-001`）+ 9 个分片（`p-001`…`p-009`）共 **10 个归档、10 个批次**（见 [memory_summary.json](file:///C:/Agent/UR/Remote%20Viewers%20Division/_scratch/6B_20261224/series_validation/memory_summary.json#L19-L39) 10 组 `--archive` 参数及 `records.batches=10`）。
   - 矛盾位置：回执 [Steam_阶段6B验收回执_20261225.md](file:///C:/Agent/UR/Remote%20Viewers%20Division/过程记录/Steam_阶段6B验收回执_20261225.md#L21)（`九归档…（9 个归档`）、[L124](file:///C:/Agent/UR/Remote%20Viewers%20Division/过程记录/Steam_阶段6B验收回执_20261225.md#L124)（`九归档临时合库`）、[L130](file:///C:/Agent/UR/Remote%20Viewers%20Division/过程记录/Steam_阶段6B验收回执_20261225.md#L130)（`--archive …(9)…`）、[L209](file:///C:/Agent/UR/Remote%20Viewers%20Division/过程记录/Steam_阶段6B验收回执_20261225.md#L209)（`含 T0 目录批（九批）`）、[L233](file:///C:/Agent/UR/Remote%20Viewers%20Division/过程记录/Steam_阶段6B验收回执_20261225.md#L233)（`真实 9 归档临时合库`）、[L256](file:///C:/Agent/UR/Remote%20Viewers%20Division/过程记录/Steam_阶段6B验收回执_20261225.md#L256)（`九归档 build-series…`），与回执自身 [L141](file:///C:/Agent/UR/Remote%20Viewers%20Division/过程记录/Steam_阶段6B验收回执_20261225.md#L141)（`纳入批次（10）`、`batches=10`）及 [L255](file:///C:/Agent/UR/Remote%20Viewers%20Division/过程记录/Steam_阶段6B验收回执_20261225.md#L255)（`10 个归档（T0 + p-001…p-009）`）直接冲突。
   - 溯源：该笔误源起授权单 [6B_采集授权单_20261224.md](file:///C:/Agent/UR/Remote%20Viewers%20Division/过程记录/6B_采集授权单_20261224.md#L77)（`共 9 个归档`），并延续到 [run_series.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/_scratch/6B_20261224/series_validation/run_series.py#L4) 注释及 [exit_checks.json](file:///C:/Agent/UR/Remote%20Viewers%20Division/_scratch/6B_20261224/exit_checks/exit_checks.json#L3822-L3824) 键名 `nine_batch_*_incl_catalog`（实算值 `35,619 / 882,044,172 / 177,290,364` 均为 10 批合计数）。
2. **【必改 2】6B 新请求 HTTP 状态加总错误（漏算 12 次 HTTP 200 的 `DETAIL_UNAVAILABLE`）**
   - 位置：[Steam_阶段6B验收回执_20261225.md](file:///C:/Agent/UR/Remote%20Viewers%20Division/过程记录/Steam_阶段6B验收回执_20261225.md#L233) 写「`25,447 次 6B 新请求中 HTTP 200×25,404、302×27、502 重试成功 1、TIMEOUT 重试成功 3`」，四项加总 `25,404 + 27 + 1 + 3 = 25,435 ≠ 25,447`。
   - 原始日志核对：各片 `HTTP 200` 实数为 p003 `4,747`（[暂停复盘_p003_20261224.md](file:///C:/Agent/UR/Remote%20Viewers%20Division/_scratch/6B_20261224/暂停复盘_p003_20261224.md#L16)）+ p004 `4,060`（[6b_p004_derive.json](file:///C:/Agent/UR/Remote%20Viewers%20Division/_scratch/6B_20261224/logs/6b_p004_derive.json#L456)）+ p005 `3,680`（[6b_p005_derive.json](file:///C:/Agent/UR/Remote%20Viewers%20Division/_scratch/6B_20261224/logs/6b_p005_derive.json#L559)）+ p006 `3,770`（[6b_p006_derive.json](file:///C:/Agent/UR/Remote%20Viewers%20Division/_scratch/6B_20261224/logs/6b_p006_derive.json#L433)）+ p007 `3,560`（[6b_p007_derive.json](file:///C:/Agent/UR/Remote%20Viewers%20Division/_scratch/6B_20261224/logs/6b_p007_derive.json#L608)）+ p008 `3,414`（[6b_p008_derive.json](file:///C:/Agent/UR/Remote%20Viewers%20Division/_scratch/6B_20261224/logs/6b_p008_derive.json#L350)）+ p009 `2,185`（[6b_p009_derive.json](file:///C:/Agent/UR/Remote%20Viewers%20Division/_scratch/6B_20261224/logs/6b_p009_derive.json#L354)）= **25,416**（含 25,404 有效 + 12 条返回 HTTP 200 的 `DETAIL_UNAVAILABLE`）；`25,416 + 27 + 1 + 3 = 25,447`。回执将 `valid=25,404` 误作 `HTTP 200`。
3. **【必改 3】p009 第 4 条守卫新增项命中描述失实**
   - 位置：[Steam_阶段6B验收回执_20261225.md](file:///C:/Agent/UR/Remote%20Viewers%20Division/过程记录/Steam_阶段6B验收回执_20261225.md#L117) 写「`507010、509800、510660 旧口径均已有 ids 信号，新口径均另行命中新增两项`」。
   - 原始日志核对：[6b_p009_derive.json](file:///C:/Agent/UR/Remote%20Viewers%20Division/_scratch/6B_20261224/logs/6b_p009_derive.json#L194-L246)、[lead_6b_p009_derive_recheck.json](file:///C:/Agent/UR/Remote%20Viewers%20Division/_scratch/6B_20261224/logs/lead_6b_p009_derive_recheck.json#L194-L246)、[exit_302_age_gate.csv](file:///C:/Agent/UR/Remote%20Viewers%20Division/_scratch/6B_20261224/exit_checks/exit_302_age_gate.csv#L27) 与回执自身 [L122](file:///C:/Agent/UR/Remote%20Viewers%20Division/过程记录/Steam_阶段6B验收回执_20261225.md#L122) 均表明：`509800` 的 `new_clause_hit_use_age_gate=false`（`use_age_gate_true_regions_count=0`），仅命中 `new_clause_hit_regional_required_age=true`（13 地区），并非三款「均另行命中新增两项」（该笔误沿自施工回报 [施工回报_6B_p009.md](file:///C:/Agent/UR/Remote%20Viewers%20Division/_scratch/6B_20261224/施工回报_6B_p009.md#L16)）。
4. **其余核对均一致**：七片 `attempts`/`valid`/`failed`/`item_failed`/`system_failed`/`executed_jobs`/`non_302_item_failure_ratio`/`html_302_ratio`/`uncompressed_bytes`/`zip_bytes`/吞吐漂移/SHA-256 逐项与 `metrics.json`、`seal.txt`、`exit_checks.json` 对齐。注：`exit_checks.json` 的半程有效率按 `(finished, seq)` 均分，`derive.json` 按 `seq` 均分，造成 p004/p006/p007 约 0.0001–0.0003 pp 微差，对 3 pp 阈值无任何影响。

---

## 三、合库与十档验速核对

1. **输入顺序、隔离与完整性**：[memory_summary.json](file:///C:/Agent/UR/Remote%20Viewers%20Division/_scratch/6B_20261224/series_validation/memory_summary.json#L10-L397)、[build_series.json](file:///C:/Agent/UR/Remote%20Viewers%20Division/_scratch/6B_20261224/series_validation/build_series.json#L1)、[audit_series.json](file:///C:/Agent/UR/Remote%20Viewers%20Division/_scratch/6B_20261224/series_validation/audit_series.json#L1)、[rebuild_series.json](file:///C:/Agent/UR/Remote%20Viewers%20Division/_scratch/6B_20261224/series_validation/rebuild_series.json#L1) 相互一致：
   - 实际传入 **10 个归档**（`cat-001` → `p-001` → `p-002` → `p-003`…`p-009`），未挂 `--s1-baseline`，目标目录仅指向 `_scratch/6B_20261224/series_validation/series`。
   - 三条命令均 `exit_code=0`、`stderr_bytes=0`；`series_id=steam-series-df11d6a0f7835e7c`、`schema=rv-steam-local-3`、`manifest_sha256=bed3c37d5226799debb066527483b55c87e7c0ab6394a1ee57b0cfd53f9d0a85`、`sqlite_sha256=366fb415ce4676a813a0174ed72339f016978da010197a52f1f17d7dae7552cf`、`rebuilt.byte_identical=true`、`logical_tables=17`。
   - 17 表记录数在 `audit_series.json`、`rebuild_series.json`、[exit_checks.json](file:///C:/Agent/UR/Remote%20Viewers%20Division/_scratch/6B_20261224/exit_checks/exit_checks.json#L3925-L3943) 与回执 [L142](file:///C:/Agent/UR/Remote%20Viewers%20Division/过程记录/Steam_阶段6B验收回执_20261225.md#L142) 全部吻合，且底层账目严格守恒：`requests=35,619` = 9 片 attempts `35,613` + T0 `6`；`stage_status=35,605` = 9 片 `executed_jobs`（`35,613 - 8` 次重试：6A 4 次 + 6B 4 次）；`gaps=77` = `DETAIL_ID(1) + DETAIL_UNAVAILABLE(35) + HTML_ID(3) + HTTP_302(27) + NO_CURRENT_TEXT(11)`，与 [exit_gaps.csv](file:///C:/Agent/UR/Remote%20Viewers%20Division/_scratch/6B_20261224/exit_checks/exit_gaps.csv#L1-L78)（77 条数据行）逐条相等。
2. **顺延门槛（≥5,000 款 / ≥25,000 请求）与峰值内存评估**：
   - **规模门槛已结清**：无论按严格准入款（`games=admissions=5,403 ≥ 5,000`）还是样本数（`10,520 ≥ 5,000`），无论按全库 `requests=35,619` 还是纯分片 attempts `35,613` / `executed_jobs=35,605`（均 ≥25,000），均已清晰过线。
   - **峰值内存采样方法评价**：[run_series.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/_scratch/6B_20261224/series_validation/run_series.py#L52-L77) 调用 Win32 `GetProcessMemoryInfo` 读取内核维护的进程高水位 `PeakWorkingSetSize`（每 50 ms 轮询并在子进程退出后补读一次），不会因 50 ms 间隔漏掉瞬时尖峰；读数为 build `820.48 MiB`（506.963 s）、audit `814.57 MiB`（209.518 s）、rebuild `818.90 MiB`（墙钟 532.819 s，内部 `rebuild_seconds=260.610 s`）。
   - **剩余局限（不阻断结清，但需知悉）**：`PeakWorkingSetSize` 为物理工作集而非提交内存 `PeakPagefileUsage`（结构体已定义但未落盘），且仅针对单一主进程、属「管家自测」口径；同时 10,520 样本下 build/rebuild 已达 8.4–8.9 分钟与 ~820 MiB，**不可线性外推至 77 片全量**（210k AppID 时单机耗时与内存可能是 6C/7 的实操瓶颈，需另行关注）。

---

## 四、出口核对解读、回执修改建议与不可外推边界

### 4.1 出口核对自洽性

- [exit_checks.json](file:///C:/Agent/UR/Remote%20Viewers%20Division/_scratch/6B_20261224/exit_checks/exit_checks.json) 与 6 份 CSV 在核心账目上自洽：`pre_2010=469`（469/5,894 = `7.96%`，集中在 p-001 的 465 款，p004–p009 归零；注：[request_6B.md](file:///C:/Agent/UR/Remote%20Viewers%20Division/外审/20261225_阶段6B独立审核_Neon/request_6B.md#L25) 摘要简写为 `8.0%`，回执 [L22](file:///C:/Agent/UR/Remote%20Viewers%20Division/过程记录/Steam_阶段6B验收回执_20261225.md#L22) 与 [L167](file:///C:/Agent/UR/Remote%20Viewers%20Division/过程记录/Steam_阶段6B验收回执_20261225.md#L167) 写 `7.96%` 更准确）；`date_unknown=22` 全落 6A（[exit_date_unknown.csv](file:///C:/Agent/UR/Remote%20Viewers%20Division/_scratch/6B_20261224/exit_checks/exit_date_unknown.csv#L1-L23)）；`NO_CURRENT_TEXT=11`（[exit_no_current_text.csv](file:///C:/Agent/UR/Remote%20Viewers%20Division/_scratch/6B_20261224/exit_checks/exit_no_current_text.csv#L1-L12)）全为 `media_or_markup_only_no_text` 且 `sha_verified=1`、`all_data_nonws=0`、`swallow_suspects=0`；`about==detailed` 4,561/5,396（84.53%）；缺标签 30 = `27 HTTP_302 + 3 HTML_ID`（每片 `admitted_games_with_tags == games_html_status["OK"]`，无「HTML 成功却 0 标签」情形）；`default_games == games == admissions = 5,403`。
- **两处追溯链小缺口**：
  1. [exit_checks_6b.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/_scratch/6B_20261224/exit_checks/exit_checks_6b.py#L117-L129) 对 p003 第 4 条守卫采用硬编码（转引自 `暂停复盘_p003_20261224.md`），未从 `p-003.zip` 派生，导致 [exit_302_age_gate.csv](file:///C:/Agent/UR/Remote%20Viewers%20Division/_scratch/6B_20261224/exit_checks/exit_302_age_gate.csv#L2-L5) 的 p003 四行缺失 `old_*`/`new_*`/`use_age_gate_true_regions_count`/`detail_seq`/`detail_bytes` 共 8 列，与回执 [L120](file:///C:/Agent/UR/Remote%20Viewers%20Division/过程记录/Steam_阶段6B验收回执_20261225.md#L120)「逐 302 AppID 的旧/新口径判定、地区计数与 `detail_seq` 见 `exit_302_age_gate.csv`」不完全匹配。
  2. [exit_checks.json](file:///C:/Agent/UR/Remote%20Viewers%20Division/_scratch/6B_20261224/exit_checks/exit_checks.json#L1297) 仅记录 p-003 聚合计数 `"mojibake_â€": 2`，未输出具体 AppID 与字段；回执 [L22](file:///C:/Agent/UR/Remote%20Viewers%20Division/过程记录/Steam_阶段6B验收回执_20261225.md#L22)、[L196](file:///C:/Agent/UR/Remote%20Viewers%20Division/过程记录/Steam_阶段6B验收回执_20261225.md#L196)、[L246](file:///C:/Agent/UR/Remote%20Viewers%20Division/过程记录/Steam_阶段6B验收回执_20261225.md#L246) 给出的 `292160`、`about_the_game`/`detailed_description` 与 `soldierâ€™s` 断面在当前附件机读文件中无对应记录（标「未验证」）。

### 4.2 回执措辞与披露修改清单

- **必改项（P0，改回执即可，不重跑）**：
  1. [Steam_阶段6B验收回执_20261225.md](file:///C:/Agent/UR/Remote%20Viewers%20Division/过程记录/Steam_阶段6B验收回执_20261225.md#L21)、[L124](file:///C:/Agent/UR/Remote%20Viewers%20Division/过程记录/Steam_阶段6B验收回执_20261225.md#L124)、[L130](file:///C:/Agent/UR/Remote%20Viewers%20Division/过程记录/Steam_阶段6B验收回执_20261225.md#L130)、[L209](file:///C:/Agent/UR/Remote%20Viewers%20Division/过程记录/Steam_阶段6B验收回执_20261225.md#L209)、[L233](file:///C:/Agent/UR/Remote%20Viewers%20Division/过程记录/Steam_阶段6B验收回执_20261225.md#L233)、[L256](file:///C:/Agent/UR/Remote%20Viewers%20Division/过程记录/Steam_阶段6B验收回执_20261225.md#L256)：统一将「九归档 / 9 个归档 / 含 T0 目录批（九批）」改为「**十归档 / 10 个归档 / 含 T0 目录批（十批）**」（可附注：系更正授权单第六节原「9 个归档」笔误，实际一直纳入 T0 + 9 分片共 10 个归档）。
  2. [Steam_阶段6B验收回执_20261225.md](file:///C:/Agent/UR/Remote%20Viewers%20Division/过程记录/Steam_阶段6B验收回执_20261225.md#L233)：将 `HTTP 200×25,404` 改为 `HTTP 200×25,416（其中有效 25,404 + DETAIL_UNAVAILABLE 12）`，使 `25,416 + 27 + 1 + 3 = 25,447` 严格闭合。
  3. [Steam_阶段6B验收回执_20261225.md](file:///C:/Agent/UR/Remote%20Viewers%20Division/过程记录/Steam_阶段6B验收回执_20261225.md#L117)：将 p009 说明「`新口径均另行命中新增两项`」改为「`新口径均另行命中新增项（507010、510660 命中两项，509800 仅命中地区 required_age ≥ 1，use_age_gate 0 地区）`」，与同节 [L122](file:///C:/Agent/UR/Remote%20Viewers%20Division/过程记录/Steam_阶段6B验收回执_20261225.md#L122) 及原始日志一致。
- **应改/建议项（P1，提升严谨度）**：
  1. [Steam_阶段6B验收回执_20261225.md](file:///C:/Agent/UR/Remote%20Viewers%20Division/过程记录/Steam_阶段6B验收回执_20261225.md#L120)：注明 `exit_302_age_gate.csv` 中 p003 四行未填地区计数与 `detail_seq`（详见 `暂停复盘_p003_20261224.md` 第三节）。
  2. [Steam_阶段6B验收回执_20261225.md](file:///C:/Agent/UR/Remote%20Viewers%20Division/过程记录/Steam_阶段6B验收回执_20261225.md#L196)：注明 `292160` 具体字段与 `soldierâ€™s` 断面由管家离线单查归档确认，当前 `exit_checks.json` 仅落聚合计数 `2`。
  3. [Steam_阶段6B验收回执_20261225.md](file:///C:/Agent/UR/Remote%20Viewers%20Division/过程记录/Steam_阶段6B验收回执_20261225.md#L99) 判定口径 `>3` 补单位 `>3%`；[L115](file:///C:/Agent/UR/Remote%20Viewers%20Division/过程记录/Steam_阶段6B验收回执_20261225.md#L115) `445230` 的 `required_age ≤16` 按 [6b_p007_derive.json](file:///C:/Agent/UR/Remote%20Viewers%20Division/_scratch/6B_20261224/logs/6b_p007_derive.json#L474) 改为 `=16`（13 地区均为 16）；[L227](file:///C:/Agent/UR/Remote%20Viewers%20Division/过程记录/Steam_阶段6B验收回执_20261225.md#L227) 注明授权单原写「按第七节读数」实指本回执第五、七节。

### 4.3 不可外推到 6C/7 或全量的结论

- **低段（0–5%，AppID ≤522,010）的 302 率（0.46%–1.11%）、非英文回退率（0.0185%）、`genres` 空值比例（6/5,403）与准入率下降斜率**，不可外推至 1.5M–3.5M 中段与 ≥3.5M 高段（新发独立游戏、成人内容、非英文商店页与下架/测试条目占比可能显著变化）。
- **单机 4 路并发连续数小时无 429/阻断**，不可外推至 68 片多日长跑、云主机 IP 段或多机并行场景。
- **10,520 样本下的合库耗时（build ~507 s / rebuild ~533 s）与工作集峰值（~820 MiB）**，不可线性外推至 77 片 210k AppID 全量；6C/7 前应确认合库内存与耗时增长形态。
- **p003 三款的 InPrivate 实机确认**，不可替代对 p004–p009 及后续段 302 `Location` 的实测验证。

---

## 五、覆盖与边界

- **本次实际读取的文件**（纯只读 `read_file`，共 32 份）：
  - 主件与治理：[request_6B.md](file:///C:/Agent/UR/Remote%20Viewers%20Division/外审/20261225_阶段6B独立审核_Neon/request_6B.md)、[Steam_阶段6B验收回执_20261225.md](file:///C:/Agent/UR/Remote%20Viewers%20Division/过程记录/Steam_阶段6B验收回执_20261225.md)、[6B_采集授权单_20261224.md](file:///C:/Agent/UR/Remote%20Viewers%20Division/过程记录/6B_采集授权单_20261224.md)、[暂停复盘_p003_20261224.md](file:///C:/Agent/UR/Remote%20Viewers%20Division/_scratch/6B_20261224/暂停复盘_p003_20261224.md)
  - 预备与 p009 派工回报：[prep_6b.json](file:///C:/Agent/UR/Remote%20Viewers%20Division/_scratch/6B_20261224/prep_6b.json)、[预备日志_6B_20261224.md](file:///C:/Agent/UR/Remote%20Viewers%20Division/_scratch/6B_20261224/预备日志_6B_20261224.md)、[p009.json](file:///C:/Agent/UR/Remote%20Viewers%20Division/_scratch/6B_20261224/p009.json)、[派工单_6B_p009_20261225.md](file:///C:/Agent/UR/Remote%20Viewers%20Division/_scratch/6B_20261224/派工单_6B_p009_20261225.md)、[施工回报_6B_p009.md](file:///C:/Agent/UR/Remote%20Viewers%20Division/_scratch/6B_20261224/施工回报_6B_p009.md)（前半部分 L1–L270 范围）
  - 逐片日志：`6b_p003..p009_{metrics.json, status.json, seal.txt}`、`6b_p004..p009_derive.json`、`lead_6b_p003_metrics_recheck.json`、`lead_6b_p009_metrics_recheck.json`、`lead_6b_p009_derive_recheck.json`
  - 合库与出口：[memory_summary.json](file:///C:/Agent/UR/Remote%20Viewers%20Division/_scratch/6B_20261224/series_validation/memory_summary.json)、[build_series.json](file:///C:/Agent/UR/Remote%20Viewers%20Division/_scratch/6B_20261224/series_validation/build_series.json)、[audit_series.json](file:///C:/Agent/UR/Remote%20Viewers%20Division/_scratch/6B_20261224/series_validation/audit_series.json)、[rebuild_series.json](file:///C:/Agent/UR/Remote%20Viewers%20Division/_scratch/6B_20261224/series_validation/rebuild_series.json)、[run_series.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/_scratch/6B_20261224/series_validation/run_series.py)、[exit_checks_6b.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/_scratch/6B_20261224/exit_checks/exit_checks_6b.py)、[exit_checks.json](file:///C:/Agent/UR/Remote%20Viewers%20Division/_scratch/6B_20261224/exit_checks/exit_checks.json) 及全部 6 份 `exit_*.csv`。
- **无法静态验证而标「未验证」的部分**：
  1. `git status` 为空及 `steam/`、`tests/` 相对 `879273a` 零改动（日志出现 `d531d29`/`b4e9bd5`/`98c5de8` 三个 HEAD，无法运行 git 核验 diff）——**未验证**。
  2. 10 个 `.zip` 归档与 `steam.sqlite` 的二进制完整性、侧边 `.zip.sha256`、`Get-FileHash` 实算、p003–p008 磁盘 `.plan.json`/`.json` 原文件字节哈希、各 `*.exitcode.txt` 原件与 `施工回报_6B_p003..p008.md`——**未验证**。
  3. 源 mojibake 2 字段行归属具体 AppID `292160`、`about_the_game`/`detailed_description` 与 `soldierâ€™s` 断面（机读 `exit_checks.json` 仅含计数 `2`）——**未验证**。
  4. p004–p009 共 23 个 302 AppID 的实际 `Location` 落点（按 A1/C1 不记录不跟随），以及 p003 四款的桌面 InPrivate 手测过程——**未验证**。
  5. 运行期未读取 `Steam API Key.txt`、未越域名白名单、未动 `交付\` 与旧批、未改系统时间、盘剩 ≥50 GiB、未推送远端——**未验证**。
- **只读边界确认**：本轮全程未修改任何文件、未运行任何命令或测试、未联网、未调用其他代理。
- **最小修订步骤与优先级**：
  - **P0（立即修改回执，无需重跑）**：按第四节 4.2 的 3 项必改修订 [Steam_阶段6B验收回执_20261225.md](file:///C:/Agent/UR/Remote%20Viewers%20Division/过程记录/Steam_阶段6B验收回执_20261225.md)（10 归档/10 批口径、HTTP 200 = 25,416、p009 `509800` 仅命中地区年龄一项），并在第十一节补记本审核结论；完成后即可呈用户结项 6B。
  - **P1（顺手补齐，不阻断 6B 结项）**：按第四节 4.2 补齐回执 3 处措辞精度；进入 6C/7 立项前，单独评审第十节第 4 条守卫地区年龄下限（是否由 `≥1` 收紧）与 `genres` 空值/`name_anomaly` 的下游处置口径。
