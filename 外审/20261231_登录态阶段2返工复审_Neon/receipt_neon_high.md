### 总体结论

**带说明通过（0 项阻断、0 项必改、3 项新增应改/建议；原 3 项阻断 B1–B3 与 5 项必改 M1–M5 均已关闭）**。返工轮 3 个提交（`21b991a..6a0d959`）把首轮外审指出的 8 项问题逐一修实，对应回归测试覆盖真代码路径且未弱化既有测试，未发现新的阻断或必改回归；阶段 2 离线改造可结项，待按规程起草并由用户另签阶段 4 极小实网冒烟授权单。

> **只读审核与未验证说明**：本次复审严格只读，未改文件、未跑命令或测试，结论基于对 [diff_21b991a_6a0d959.patch](file:///C:/Agent/UR/Remote%20Viewers%20Division/外审/20261231_登录态阶段2返工复审_Neon/diff_21b991a_6a0d959.patch)、工作区 `HEAD 6a0d959` 源码、签认规格 v2 与原回执的静态核对。附件中 193 项单测、77 份 6C 零漂移、23 文件跨版本 golden、11 步子进程 CLI 端到端与静态泄露扫描的实跑读数取自管家验收记录（[attachment_stage2_acceptance_rework.md](file:///C:/Agent/UR/Remote%20Viewers%20Division/外审/20261231_登录态阶段2返工复审_Neon/attachment_stage2_acceptance_rework.md)），本审未重跑复算；真实联网请求、真实 `cred check`、真人 InPrivate 导出导入与线上恢复率均属**未验证**，留阶段 4。

---

### 一、原 3 阻断与 5 必改关闭核对

| 编号 | 状态 | 代码与测试证据位置 | 核对要点 |
|---|---|---|---|
| **B1** | **已关闭** | [collect.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/collect.py#L1510-L1556)；[test_production_collect.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/tests/test_production_collect.py#L2507-L2553) | `in_buf` 先绑定局部变量再 `cast`，生命周期覆盖整个调用；`CryptProtectData`/`CryptUnprotectData` 调用移入 `try` 内；`finally` 在 `LocalFree` 前对 `in_buf` 与 `out_blob.pbData`（按 `cbData`）统一 `ctypes.memset(..., 0, ...)`。测试覆盖 4 KiB/4104/16 KiB × 20 轮堆扰动 + `gc.collect()` 往返，并用 `memset` spy 核验加解密两条路径的输入/输出清零字节数。 |
| **B2** | **已关闭** | [ledger.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/ledger.py#L1095-L1110)；[test_scale_offline.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/tests/test_scale_offline.py#L3203-L3256) | `_restore_v2` 在首段 `finish` 完成后重查 `trace`；缺失 `diag` 且 `error is None and http == 200` 时，从 `jobs.result` 读 `tags` 作 `tag_count` 并置 `html_lang="en"`、`has_canonical_app=True`，同时满足 `validate_auth_diag` 与 `package.py:946-951` 的 `tag_count == jobs.result.tags` 核验；非成功行仍保持 `tag_count=None`。新增 `before_finish_no_diag` 与 `after_finish_no_diag` 两子例，均只调 `L.save` 不调 `L.save_auth_diag` 后再 `restore` + `seal_shard` 验证通过。 |
| **B3** | **已关闭** | [collect.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/collect.py#L1804-L1848)；[test_production_collect.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/tests/test_production_collect.py#L2555-L2655) | `cred_check` 的请求分支（含 `transport=None` 真路径）统一包进内层 `try`，按 `attempt_auth` 同口径依次捕获 `Invalid`、`ssl.SSLError`、`TimeoutError`/`socket.timeout`、`HTTPException`/`OSError` 与兜底 `Exception`（不吞 `BaseException`，前置参数/权限/重复检查仍在 `try` 外不误扣配额），转 `classify_auth_response` 后照常写 `cred_checks.jsonl`（`ok=False, requests_sent=1`）。测试在 `transport=None` 下仅 patch `HTTPSConnection`（零真实 socket）覆盖 8 组异常 + 2 组注入 `transport` 异常，并断言同 `import_id` 二次调用报 `AUTH_CHECK_ALREADY_USED` 且连接构造次数不增。 |
| **M1** | **已关闭** | [report.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/report.py#L258-L259)、[#L280](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/report.py#L280)、[#L301](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/report.py#L301)、[#L326](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/report.py#L326)；[test_scale_offline.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/tests/test_scale_offline.py#L2407-L2512) | `concurrency_metrics` 按 `c["protocol"]`（缺失 `protocol` 键的旧控制行回退 `PROTOCOL`）分派 `L.item_errors_for(proto)` 与 `L.is_block(proto, ...)`。b0.2 的 `SITE_ERROR`/`REDIRECT_OTHER` 计入 `item_failed` 且 `residual_system_jobs==0`，`LOGIN_REDIRECT` 停线写入 `first_block_seq/at`；纯 b0.1 公式完全等价。测试覆盖 b0.2 两场景、`verify.py metrics-shard` CLI 与 b0.1 旧公式对照。 |
| **M2** | **已关闭** | [collect.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/collect.py#L1126-L1164)；[test_scale_offline.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/tests/test_scale_offline.py#L3260-L3441) | `if challenge:` 已调至 `if site_error:` 之前；200 页先跑 `P.store_tags`，以 `normal_page_ok = bool(canonical_normal and tags_error is None and tags)` 保护正常游戏页免受标题/表单词误杀，真实登录页与年龄门页因无匹配 canonical 或无法提取 `popular_tags` 仍可靠拦截；`page_kind` 在每条分支与生效判定一致且仅留内存。`AuthClassify200GuardTests` 覆盖双命中必停线、`"Sign In to Adventure"` 端到端合库恢复、5 组附加保护正例及 3 组防过放反例。 |
| **M3** | **已关闭** | [collect.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/collect.py#L1910-L1980)；[test_production_collect.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/tests/test_production_collect.py#L2657-L2755) | 按 4 个子命令定义精确的 `allowed_value_flags` 与 `allowed_bool_flags`，未知/跨子命令/位置参数/缺值/值以 `--` 开头与非整数 `--appid` 均在任何凭据操作前报 `COMMAND`（退出码 2）。测试覆盖 19 组非法 argv、4 组合法路由，以及 3 组真实子进程调用（不碰真实默认凭据路径，断言退出码 2、`STOP COMMAND` 且目标合成文件未改）。 |
| **M4** | **已关闭** | [package.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/package.py#L771-L772)、[#L858-L859](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/package.py#L858-L859)、[#L981-L982](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/package.py#L981-L982)；[test_sharded_archive.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/tests/test_sharded_archive.py#L2113-L2225) | `_validate_v2_jobs` 对 b0.2 锁 `tokens == ["html"]`（无 plan 归档同步受控）；`validate_v2_attempts` 在错误早退前对每条 b0.2 attempt 锁 `stage == "html" and arg == "english"`；`verify_bundle` 成员上限按 `AUTH_DIAG_MEMBER in names` 取 `+3/+2`（b0.1 夹带 `auth_diag` 仍会被第 1018 行 `ARCHIVE_PATH` 拒绝，无旁路）。3 组单测覆盖无 plan 正反例、隔离测失败 attempt 与满载 `+2/+3` 精确上下界。 |
| **M5** | **已关闭** | [collect.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/collect.py#L1241-L1244)；[test_scale_offline.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/tests/test_scale_offline.py#L3087-L3150)；[test_production_collect.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/tests/test_production_collect.py#L2338-L2362) | `classify_auth_response` 改为在 `wire.lower()` 上匹配小写化后的 `steam_secret_bytes`，同时覆盖 `%7C%7C`、`||` 与 `%7c%7c`，且仍不拦截 `sessionid`/`g_sessionID`。S6 夹具 B 删去未用变量，换用含 `%7C%7C` 的 `SYNTHETIC_` 占位串端到端验证 3 种回显均 `SECRET_GUARD` 停线且零落盘；另补纯函数单测与负对照。 |

---

### 二、阻断（必须返工）

无。

---

### 三、必改

无。

---

### 四、应改 / 建议（不阻断）

#### 本轮新增观察（3 项，均不阻断阶段 4 冒烟起草）

1. **R1（`credential_cli` 对 `--path ""` 空串仍会回退到真实默认凭据路径）**
   - **级别**：应改 / 建议（不阻断；但阶段 4 操作脚本需注意）
   - **位置**：[collect.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/collect.py#L1945-L1950)（`credential_cli`）
   - **问题**：解析循环只校验 `not args[i + 1].startswith("--")`，若传入 `--path ""`（例如 PowerShell 中未定义变量展开为空串），`opts["path"]` 会收到 `""`，随后第 1950 行 `Path(opts["path"]) if opts.get("path") else None` 会把它当作未传 `--path`，静默回退到 `default_cred_path()`。若命令是 `cred clear --path ""`，仍会删除真实默认凭据文件。
   - **最小修法与建议测试**：第 1945 行追加 `bool(args[i + 1].strip())` 校验（并可顺手拒绝重复出现同一 value flag），使 `--path ""` 直接退出码 2 报 `COMMAND`。补一条 `["clear", "--path", ""]` 断言 `Invalid("COMMAND")`。
2. **R2（`classify_auth_response` 在 `any(...)` 中重复调用 `wire.lower()`）**
   - **级别**：建议（不阻断）
   - **位置**：[collect.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/collect.py#L1242)（`classify_auth_response`）
   - **问题**：`any(form in wire.lower() for form in s_forms)` 会在每个形态上重复生成一次 `wire.lower()` 副本（最多 3 次）。当前单线程 ≥2.6 s 间隔下开销极小，但提到循环外 `wire_lower = wire.lower()` 更干净。
3. **R3（单测微小清理与异常归一化）**
   - **级别**：建议（不阻断）
   - **位置**：[test_production_collect.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/tests/test_production_collect.py#L2537)（`ct_probe` 未被使用）、[ledger.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/ledger.py#L1106)（`json.loads(jrow["result"])`）
   - **说明**：`ct_probe` 为测试内冗余变量，后续清理即可；`_restore_v2` 的 `json.loads(jrow["result"])` 在正常崩溃场景下 `jobs.result` 必为 `finish` 写入的合法 JSON，仅在 SQLite 文件遭外部篡改损坏时会抛 `JSONDecodeError` 而非 `Invalid("AUTH_DIAG")`，风险很低，可按需用 `try/except ValueError` 归一。

#### 上轮保留建议（S1–S6，本轮未做，仍属不阻断）

首轮回执第三节的 S1–S6（`get_once_auth` 冗余 `cookie_header`、`run_config` 异常清理与 `resume` 前凭据预检、`plan.py` SQL 显式 `g.arg='english'` 与 `verify.py --appids ""`、`verify_cred_acl` 负例测试、旧并发测试 50 ms 时序竞争、后续文件拆分与常量引用）本轮按授权未改，经复核仍均不阻断阶段 4 冒烟。

---

### 五、已确认无问题与回归核对结论

1. **无新引入的逻辑回归**：
   - `analyze_auth_200` 的 `normal_page_ok` 同时要求精确匹配本站 `/app/<appid>` 的 canonical 与 `P.store_tags` 成功提取非空唯一标签；真实 200 登录页与年龄门页不会同时满足这两项，不会误放。一个极端双故障边角（正常游戏页回退成非英文 `<html lang="zh-tw">` 且标题恰含 `"Sign In"`）会因 `store_tags` 先报 `HTML_LANGUAGE` 而走 `LOGIN_REDIRECT` 停线，属于偏保守停线，不构成放过风险。
   - `cred_check` 异常捕获顺序正确：`Invalid`、`ssl.SSLError`、`TimeoutError`/`socket.timeout` 均在 `OSError` 之前（避免 Python 3 下子类被 `OSError` 吞成 `TRANSPORT`）；`Exception` 兜底不吞 `KeyboardInterrupt`/`SystemExit`，且不覆盖请求前的鉴权/重复检查。
   - `report.concurrency_metrics` 对缺失 `protocol` 键的旧控制行安全回退 `PROTOCOL`；`package.py` 新增两处 `TARGET_STAGES` 锁均限定在 `cfg.protocol == PROTOCOL_AUTH` 分支，不影响纯 b0.1 与合法的无 plan b0.2 归档。
2. **测试质量**：新增 10 个测试方法与 2 处既有方法扩充全部直接断言真实代码路径与端到端行为，不是空转自洽测试；未见删除或弱化既有断言（静态核对 diff 与管家 AST 核对一致）。

---

### 六、面向阶段 4 极小实网冒烟的关注点（当前均标「未验证」）

阶段 3 代码审核现已清零阻断与必改项，起草阶段 4 冒烟授权单及执行实网冒烟时仍须守住以下事项：
1. **授权与操作边界**：阶段 4 授权单另签新编号，明文写明 D3 5 款冒烟 AppID、对应 `batch_id`/`plan_sha256`、时间窗、请求上限及是否允许 D4 单次 `cred check`（允许时写明 `--auth-ticket`）；本机冒烟时间窗不得与同目标 series 其他批次重叠；调用 `cred clear --path` 时勿传入未校验的空变量（见 R1）。
2. **留阶段 4 实测验证项（当前未验证）**：真实 InPrivate 导出→`cred import`→`cred status`→单次 `cred check` 与 `cred_checks.jsonl` 增行；真实 Steam 200 页标记组合下 `analyze_auth_200` 判定与标签英文纯度人工抽检（防繁中回退）；无年龄信号 302 探路款（如 `39670`）真实落盘的 `auth_diag` 形态；冒烟封片与合库产物静态防泄露终检。
