### 总体结论

**需返工（3 项阻断、5 项必改、6 项应改/建议）**。本次离线代码改造的主干设计扎实，旧匿名 `rv-s1-b0.1` 零漂移边界、通用 `plan_retry_gap` 切片器与混协议 series 契约基本落地；但静态审码发现 **3 处必须返工的硬缺陷**（DPAPI `ctypes` 悬空指针、崩溃恢复在缺失 `diag` 时砖化成功账本、`cred_check` 真实联网异常漏记 D4 台账）与 **5 处进入阶段 4 冒烟前须收口的必改项**，阻断与必改清零并复跑验证后方可起草阶段 4 冒烟授权单。

> **只读审核声明**：本回执基于对签认规格 v2、补丁 diff、工作区 `HEAD 0057341` 源码、阶段 0 探针源码及附件记录的纯静态只读核对，未修改文件、未运行命令或测试。附件中 183 项单测、77 份 6C 哈希、23 文件跨版本 golden 与 11 步子进程 CLI 实跑读数来源于管家验收记录与施工回报，本审未重跑复算；真实 Steam 联网响应、真实 DPAPI 凭据导出/自检、线上 `SITE_ERROR`/年龄门恢复率均属**未验证**，留阶段 4。

---

### 一、阻断（必须返工）

#### B1. `_dpapi_call` 存在 `ctypes` 悬空指针（Use-After-Free），且明文缓冲释放前未清零
- **位置**：[collect.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/collect.py#L1500-L1531)（`_dpapi_call`）
- **问题**：第 1500–1501 行写成：
  ```python
  in_blob = DataBlob(len(data), ctypes.cast(ctypes.create_string_buffer(bytes(data)),
                                            ctypes.c_void_p))
  ```
  `ctypes.create_string_buffer(bytes(data))` 是未绑定局部变量的临时对象。下一行（第 1502 行）特意把 `entropy_buf` 存成了局部变量，唯独漏了 `in_buf`。此外，第 1525–1531 行 `finally` 只调用 `LocalFree`，未在释放前清零明文缓冲。
- **为什么阻断**：CPython `ctypes` 给 `Structure` 的 `c_void_p` 字段赋值时只拷贝裸指针地址，**不保留**源 `c_char_Array` 的引用计数（`_objects` 不持有它）。该赋值表达式结束时临时缓冲立即释放，随后的 `CryptProtectData` / `CryptUnprotectData` 实际在读已释放内存。测试阶段偶然通过仅因堆内存未被立刻覆写（典型 Heisenbug）；在真实长 Cookie、并发分配或 GC 触发时会静默加密脏字节或进程崩溃。
- **最小修法与必补测试**：
  1. 先写 `in_buf = ctypes.create_string_buffer(bytes(data))`，再把 `in_buf` 传给 `ctypes.cast(in_buf, ctypes.c_void_p)`；
  2. 在 `finally` 中对 `in_buf` 与 `out_blob.pbData`（仅 `CryptUnprotectData` 或统一 `cbData` 字节）调用 `ctypes.memset(..., 0, ...)` 后再 `LocalFree`；
  3. 单测补充连续分配/触发 `gc.collect()` 下的 `dpapi_protect` / `dpapi_unprotect` 往返压力用例（含 4 KiB 级长负载）。

#### B2. `_restore_v2` 在“已落 `events/raw`、未落 `diag`”窗口崩溃时必抛 `AUTH_DIAG`，永久砖化成功账本
- **位置**：[collect.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/collect.py#L573-L577)（`_perform`）、[ledger.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/ledger.py#L235-L250)（`validate_auth_diag`、`default_auth_diag`）、[ledger.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/ledger.py#L1095-L1100)（`_restore_v2`）
- **问题**：`_perform` 按顺序先调 `L.save(folder, ev, body)` 再调 `L.save_auth_diag(folder, seq, diag)`。若进程（或硬定时器 `os._exit(124)`）在两步之间退出，且该尝试是 HTTP 200 成功：
  1. 恢复或 `verify.py close-abandoned` 运行 `_restore_v2`，先从 `events/<seq>.json` 补完 `finish(db, folder, ev)`（库里落 `http=200, error=None`）；
  2. 随后第 1095–1100 行发现 `diag/<seq>.json` 不存在，调用 `default_auth_diag(r)` 生成 `tag_count=None` 的诊断字典；
  3. `save_auth_diag` 调用 `validate_auth_diag`，命中第 235 行硬约束 `(diag["error"] is None) == (diag["http"] == 200 and tc is not None)`——左边 `True`、右边 `False`，必抛 `Invalid("AUTH_DIAG")`！
  4. 现有单测 [test_scale_offline.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/tests/test_scale_offline.py#L3036-L3040) 在模拟崩溃前手动调用了 `L.save_auth_diag(...)`，未覆盖该崩溃窗口。
- **为什么阻断**：阶段 4 及后续 500 款分片若在成功请求写盘与写 `diag` 之间被硬定时器或异常中断，整片账本将既无法 `resume` 也无法 `close-abandoned` 封包。
- **最小修法与必补测试**：
  1. `_restore_v2` 补建缺失 `diag` 时，对 `r["error"] is None` 的成功行从 `jobs.result`（或 `read_body` 重解析投影）取出正整数 `tag_count`（并置 `html_lang="en"`、`has_canonical_app=True`），使生成的 `diag` 同时通过 `validate_auth_diag` 与 `package.py:946-949` 的 `tag_count == jobs.result.tags` 核验；
  2. **最小复现断言**：在 `test_b0_2_crash_restore_reparse_projection_body` 中新增子例——只调 `L.save(folder, ev, out["body_out"], width=6)`、**不调 `L.save_auth_diag`**，随后调用 `L.restore(db, folder, ...)` 与 `B.seal_shard(...)`，断言均成功且 `reader.auth_diag[0]["tag_count"] == 2`。

#### B3. `cred_check` 真实联网分支未捕获传输异常，网络故障时漏写 D4 审计台账
- **位置**：[collect.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/collect.py#L1765-L1787)（`cred_check`）
- **问题**：当 `transport is None`（阶段 4 真实 `cred check` 路径）调用 `get_once_auth(...)` 时，外层没有捕获 `ssl.SSLError`、`TimeoutError` / `socket.timeout`、`http.client.HTTPException` / `OSError`（`get_once_auth` 自身也不捕获这些异常，只由 `attempt_auth` 捕获）。一旦真实 GET 超时、TLS 失败或连接重置，函数直接抛异常退出，第 1782–1785 行的 `cred_checks.jsonl` 追加写入被跳过。
- **为什么阻断**：规格 v2 D4 明确规定每次导入最多发 1 次只读自检 GET 且**必须计入台账**。异常漏记后，同一 `import_id` 不会进入 `cred_checks.jsonl`，二次执行 `cred check` 将突破“每次导入 ≤1 次”硬门禁，且失败的真实请求无台账留痕。
- **最小修法与必补测试**：
  1. 在 `cred_check` 的请求分支按 `attempt_auth` 同口径捕获 `Invalid`、`ssl.SSLError`、`TimeoutError`/`socket.timeout`、`http.client.HTTPException`/`OSError`，转为 `classify_auth_response(check_appid, None, transport_error=...)`，照常落盘 `cred_checks.jsonl`（`ok=False`, `requests_sent=1`, `error="TIMEOUT"/"TLS"/"TRANSPORT"`）并返回结果字典；
  2. **最小复现断言**：单测以 `patch.object(C.http.client, "HTTPSConnection", ...)`（或让 `transport` 抛 `TimeoutError`）调用 `cred_check(..., allow_network=True, auth_ticket="T1")`，断言返回 `ok=False, error="TIMEOUT", requests_sent=1`、`cred_checks.jsonl` 新增 1 条记录，且同 `import_id` 第二次调用必报 `AUTH_CHECK_ALREADY_USED`。

---

### 二、必改（小修并补测后可结项）

#### M1. `report.concurrency_metrics` 对 b0.2 分片仍硬编码 b0.1 错误集合，导致指标自相矛盾
- **位置**：[report.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/report.py#L284-L286)、[#L305-L306](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/report.py#L305-L306)、[#L326-L328](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/report.py#L326-L328)
- **问题**：`concurrency_metrics(bundle)` 在三处写死了 `L.ITEM_ERRORS` 与 `L.BLOCK_ERRORS`，未按 `control["protocol"]` 分派：
  1. `SITE_ERROR`、`REDIRECT_OTHER` 不在 `L.ITEM_ERRORS` 内，导致 b0.2 分片的 `concurrency.item_failed` 漏计它们，反而把它们计入 `system_failed`、`residual_system_jobs` 与 `residual_system_ratio`；
  2. `LOGIN_REDIRECT`、`AGECHECK_302` 不在 `L.BLOCK_ERRORS` 内，导致凭据失效触发 `BLOCKED` 停线时，`concurrency.first_block_at` 与 `first_block_seq` 全为 `None`，与同响应中 `auth_retry.first_stop_error` 直接矛盾。
- **为什么必改**：阶段 4 及规模化分片用 `verify.py metrics-shard` 过门禁，若 `concurrency.residual_system_ratio` 把港区锁区算作系统残差故障，会误触发人工介入或口径打架。
- **最小修法与必补测试**：在 `concurrency_metrics` 中取 `proto = c["protocol"] if "protocol" in keys else PROTOCOL`，改用 `item_errs = L.item_errors_for(proto)` 与 `L.is_block(proto, r["http"], r["error"])`（纯 b0.1 输出逐字节不变）。在 `AuthMixedSeriesTests` / `AuthShardProtocolTests` 中补断言：`SITE_ERROR`/`REDIRECT_OTHER` 计入 `concurrency.item_failed` 且 `residual_system_jobs == 0`；`LOGIN_REDIRECT` 停线时 `concurrency.first_block_seq` 非空。

#### M2. `analyze_auth_200` 存在停线优先级倒置与 200 正常页误杀风险
- **位置**：[collect.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/collect.py#L1110-L1137)（`analyze_auth_200`）
- **问题**：
  1. **优先级倒置**：第 1118–1124 行 `page_kind` 先判 `challenge` 再判 `site_error`（与阶段 0 [probe_py.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/_scratch/authprobe_py_20261224/probe_py.py#L259-L264) 一致），但紧接其后的第 1126–1129 行把 `if site_error` 写在了 `if challenge` 前面。若某响应同时命中挑战特征与地区不可用文本，会被降级成第 2 层 `SITE_ERROR` 继续发带凭据请求，而不是按第 1 层 `CHALLENGE` 立即 `BLOCKED`。
  2. **200 `login_page`/`agecheck_page` 缺正常页保护**：`challenge`（`title_hit and not canonical_normal`）与 `site_error`（`region_text and not canonical_normal`）都用 `canonical_normal` 防止游戏标题/正文误报，但第 1110–1113 行 `login_page` 与 `agecheck_page` 未受 `canonical_normal` 或“提取不到标签”制约。若某款正常 200 游戏页标题碰巧含 `"sign in"` / `"age gate"` / `"age check"`，或商店页未来局部含 `action="/login"` 表单，会直接 `BLOCKED` 杀掉整片。
- **最小修法与必补测试**：
  1. 将 `if challenge:` 调至 `if site_error:` 之前；
  2. 对 200 页面：若 `canonical_normal` 为真且 `P.store_tags(plain, appid)` 能正常提取标签，不应被 `login_page`/`agecheck_page` 抢判停线；仅当 `not canonical_normal`（或 `store_tags` 失败）且命中 `login_page`/`agecheck_page` 时才返 `LOGIN_REDIRECT`/`AGECHECK_302`（仍可可靠拦截 200 登录页与原地 200 年龄门页）；
  3. 补两条单测：(a) 同时含 `captcha` id 与 `Site Error` 标题 -> 必返 `CHALLENGE`；(b) 正常 200 游戏页标题含 `"Sign In to Adventure"` 且带正确 canonical 与 `popular_tags` -> 正常恢复，不误触发 `LOGIN_REDIRECT`。

#### M3. `credential_cli` 静默忽略未知 `--` 参数，拼错 `--path` 会误删真实默认凭据
- **位置**：[collect.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/collect.py#L1851-L1909)（`credential_cli`）
- **问题**：第 1873–1875 行把任意 `--<key> <val>` 放入 `opts` 而不校验合法参数集合。若人工或脚本执行 `collect.py cred clear --ptha C:\tmp\test.dpapi`（拼错 `--path`），CLI 不会报错，而是 `opts["path"]` 仍为 `None`，**静默覆写并删除 `%LOCALAPPDATA%\RemoteViewersDivision\steam_auth\cred.dpapi` 中的真实凭据**。同理 `cred import --relpace` 会静默变成不覆盖。
- **最小修法与必补测试**：按 `cmd`（`import`/`status`/`clear`/`check`）定义精确允许的 flag 集合，遇到未知参数或非该子命令参数直接 `require(..., "COMMAND")` 退出码 2；补单测验证 `cred clear --ptha ...` 报 `COMMAND` 且目标文件不受影响。

#### M4. `package.py` 两处 b0.2 边界校验遗漏（无 plan 归档漏锁 `target_stages` + 成员上限少算 1）
- **位置**：[package.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/package.py#L747-L760)（`_validate_v2_jobs`）与 [#L973](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/package.py#L973)（`verify_bundle`）
- **问题**：
  1. `_validate_v2_jobs` 在 `cohort == "retry_gap"` 分支校验 `tokens` 属于 `L.TARGET_TOKENS`，但当 `cfg.protocol == PROTOCOL_AUTH` 且归档不含 `plan.json`（`PLAN_REQUIRED_MODES` 仅含 `shard`/`incremental`）时，未锁定 `tokens == ["html"]`；`validate_v2_attempts` 也仅对成功行调 `decode` 检查 `stage == "html"`，若构造出含失败 `detail`/`review` 任务的无 plan b0.2 归档可通过 `verify_bundle`；
  2. `verify_bundle` 第 973 行 `len(names) <= BATCH.HARD_MAX_CALLS + len(INDEX) + 2` 仍按旧成员数计算（`manifest.json` + `plan.json` = 2），未把 b0.2 新增的 `index/auth_diag.jsonl` 计入（满载 20,000 次成功 + `plan.json` + `auth_diag.jsonl` 共 `HARD_MAX_CALLS + len(INDEX) + 3` 个成员，会越界 1 个误报 `DUPLICATE_MEMBER`）。
- **最小修法与必补测试**：
  1. 在 `_validate_v2_jobs` 第 759 行附近加 `if cfg.protocol == PROTOCOL_AUTH: P.require(tokens == ["html"], "TARGET_STAGES")`，并在 `validate_v2_attempts` 循环内对 b0.2 校验 `stage == "html" and arg == "english"`；
  2. 第 973 行上限改为 `BATCH.HARD_MAX_CALLS + len(INDEX) + (3 if AUTH_DIAG_MEMBER in names else 2)`。

#### M5. 运行时 `SECRET_GUARD` 未覆盖小写 URL 编码形态，且 S6 夹具 B 存在未用变量
- **位置**：[collect.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/collect.py#L1184-L1187)（`classify_auth_response`）、[test_scale_offline.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/tests/test_scale_offline.py#L2960-L2961)（`test_S6_credential_offense_defense`）
- **问题**：
  1. 真实 Steam `steamLoginSecure` 形态常含 `%7C%7C` 百分号编码。`value_forms` 的 `quote` 只生成大写 `%7C%7C`，`classify_auth_response` 第 1185 行做大小写敏感的 `form in wire` 检查，若页面或反代以小写 `%7c%7c` 回显，运行时守卫会漏判（而静态扫描 `scan_secret_leaks` 已是大小写不敏感）；
  2. `test_scale_offline.py:2960-2961` 计算了 `encoded_steam` 却未放入循环（循环元组仅含 `("raw", ...)` 一项，且测试占位串全为 `[A-Za-z0-9_]`，`quote` 后与原串相同）。
- **最小修法与必补测试**：`classify_auth_response` 改为在 `wire.lower()` 上匹配 `[f.lower() for f in s_forms]`（`steamLoginSecure` ≥16 字节，大小写不敏感无误报风险）；S6 夹具 B 改用含 `%7C%7C` 的合成占位值并端到端测 raw、unquoted（`||`）与小写 `%7c%7c` 三种回显均触发 `SECRET_GUARD` 停线且零落盘。

---

### 三、应改 / 建议（不阻断）

1. **S1（`get_once_auth` 冗余变量与余量检查）**：[collect.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/collect.py#L1205-L1206) 先算了 `cookie_header = build_auth_cookie_header(creds)` 却未传给下一行 `auth_request_headers(creds)`（后者重复构造一次），留下无用明文串变量；建议删除第 1205 行冗余调用。另可对照 `get_once` 第 86 行，在 `control is not None` 时于连接前核对 `L.left(control, ...) > AUTH_TIMEOUT_S + 3`（当前受 `concurrency=1` 与 `reserve_s>=40` 保护，风险低）。
2. **S2（`run_config` 凭据内存清理与 `resume` 预检）**：[collect.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/collect.py#L867-L875) 在 `action == "start"` 加载 `auth_creds` 后若 `begin_batch` 抛异常，未在 `finally` 显式 `_wipe_dict(auth_creds)`；且 `action == "resume"` 未像 `start` 那样在 `worker_start` 前预检 `cred_load()`（若忘导入凭据就 `resume`，会把 `PAUSED` 批直接关成 `CHECK`）。
3. **S3（`plan_retry_gap` SQL 与 CLI 空串边界）**：[plan.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/plan.py#L719) SQL 建议显式补 `AND g.arg='english'` 与 `filter_doc` 一致；[verify.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/verify.py#L273) 对 `--appids ""` 当前会静默按 `None` 选全量，建议改为 `if getattr(args, "appids", None) is not None:` 拒绝空串，防脚本空变量误拉全库。
4. **S4（ACL 负例测试与 Windows 路径细节）**：`AuthCredentialStoreTests` 未测 `verify_cred_acl` 遇到 `Everyone` 或 `BUILTIN\Users` 时必抛 `CRED_ACL`，建议用 mock `_run_icacls` 补一条负例测试。另注：[collect.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/collect.py#L1435-L1439) 的 `Path.is_symlink()` 在 Windows Python 3.12+ 不覆盖 NTFS directory junction（`os.path.isjunction()` 单独判断），且 `restrict_cred_acl` 拒绝含空格用户名；在当前本机 `%LOCALAPPDATA%` 场景可接受，留作便携性备注。
5. **S5（关于披露的旧并发测试抖动）**：已核对 [test_production_collect.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/tests/test_production_collect.py#L727-L768)（`test_429_stops_new_dispatch_drains_inflight_and_blocks`，本次零改动）。其失败根因清晰：测试把 `html/2001` 的 429 延迟设为 50 ms，而主线程在 `reserve` 第 1 条后紧接着 `reserve` 第 2 条需落 `PRAGMA synchronous=FULL` 磁盘 fsync；在同时并发跑重型脚本的高 I/O 下，fsync 超过 50 ms 使工作线程 1 先置位 `guard.stop`，主线程按设计阻止了第 2 条派发（`1 != 2`）。**判定为与阶段 2 完全无关的旧测试环境时序竞争，不构成阶段 2 必改**；后续维护可按需用 `threading.Event` 同步替换 50 ms 竞态。
6. **S6（文件体积与后续拆分）**：因 `.gitignore` 不在白名单而把全部 b0.2 逻辑塞入 `collect.py`（1,972 行）与 `test_scale_offline.py`（3,060 行），阶段 2 可接受；未来获批调整 `.gitignore` 后建议拆出独立凭据模块与 b0.2 独立测试文件。另 [verify.py](file:///C:/Agent/UR/Remote%20Viewers%20Division/steam/verify.py#L461) 的 `"rv-s1-b0.2"` 可改为引用 `C.PROTOCOL_AUTH`。

---

### 四、上次规划审核「5 阻断 + 4 应改 + 复用建议」落地核对

| 上次审项 | 落地状态 | 核对结论 |
|---|---|---|
| **阻断 1：全链路 `PROTOCOL` 硬编码与混协议契约** | **基本落地（1 处必改 M1）** | `BatchConfig.protocol` 仅在 b0.2 进 canonical，b0.1 15 键与哈希零漂移成立；`ledger`/`package`/`model.register`/`export` 全链路按实际 `protocol` 传递校验，混协议顶层 `mixed` + 逐批 `protocol` + 三元组 `series_id` + 字典切换均闭环。唯一遗漏在 `report.concurrency_metrics`（见 **M1**）。 |
| **阻断 2：`html_tags_only` schema 与四处冲突** | **部分落地（1 处阻断 B2 + 1 处必改 M4）** | `protocol.py` canonical 投影幂等无时间/摘要/敏感字段；`RAW_WIRE` 豁免严限 `(b0.2, html)` 且保留 `wire_bytes>0`/`wire_sha` 校验；`decode`/`REPARSE`/`model.observations`/`export.check_lineage_series` 四处分派正确；`index/auth_diag.jsonl` 与纯 b0.1 隔离良好。但 `_restore_v2` 缺失 `diag` 补建有崩溃缺陷（**B2**），`package.py` 缺无 plan 归档 `target_stages` 锁与成员上限 `+1`（**M4**）。 |
| **阻断 3：三层错误码、停线与诊断白名单** | **基本落地（1 处必改 M2）** | 三层 23 码常量、第 1 层 10 码零重试 `BLOCKED`、第 2 层 3 码 `try_no=1` 终态不计 3 连且受 8 连断路器保护、第 3 层 10 码重试 1 次 3 连 `CHECK`、`classify_location` 5 值封闭集、原始 Location/头/HTML 零落盘均实现。但 `analyze_auth_200` 的 `site_error`/`challenge` 顺序倒置且 200 登录/年龄门缺正常页保护（**M2**）。 |
| **阻断 4：通用 `retry_gap` 规划与切片器** | **已落地** | `plan_retry_gap` 与 `verify.py plan --retry-gap` 免 `--catalog`、只读 `mode=ro&immutable=1`、默认 `admitted_only=True`、默认排除永久终态码、自动纳入 `NOT_STARTED`、支持 `--exclude-appids`/`--appids`/`--limit`/`--shard-size`/`--shard-offset`、必填 `--date` 保证字节可复现、批次名不撞名。仅小建议 **S3**。 |
| **阻断 5：停线留证与凭据零泄露红线** | **部分落地（2 处阻断 B1/B3 + 2 处必改 M3/M5）** | 诊断白名单 12 键封闭校验严密、无原始 HTML/头/Location/Cookie 落盘、仓外路径与 symlink/ACL 守卫已建、运行时守卫与静态扫描区分明确。但 DPAPI `ctypes` 存在 UAF 风险（**B1**）、`cred_check` 网络异常漏记台账（**B3**）、CLI 未知 flag 静默忽略（**M3**）、运行时守卫未做大小写不敏感匹配（**M5**）。 |
| **应改 1：凭据边界与防误用护栏** | **基本落地** | 白名单仅 `steamLoginSecure`+`sessionid`、Windows/目标域/单线程/`retry_gap`/html 硬锁均已写死（`batch.py` + `ledger.py` + `collect.py`）；需随 **B1/M3/M5** 补齐底层细节。 |
| **应改 2：采集鲁棒性（预检、忽略 `Set-Cookie`、抖动、头）** | **基本落地（1 处阻断 B3）** | 无状态 `http.client`、从不读 `Set-Cookie`、固定 UA/`Accept-Language`/`identity`、0–0.6 s 正向抖动均与阶段 0 对齐；`cred check` 需修 **B3** 保证异常也入台账。 |
| **应改 3：阶段 2 离线样例 S1–S6 覆盖** | **基本落地** | S1–S6 全进正式 `unittest`（非空转测试，含真实账本/封包/合库/重建/FTS/静态泄露扫描），旧测试 0 弱化 0 跳过；需按 **B2/M1/M2/M5** 补齐漏测边界。 |
| **应改 4：`report.py` 指标细分与时间序约束** | **基本落地（1 处必改 M1）** | 新增 `auth_retry_metrics` 覆盖恢复率/地区不可用率/其他跳转率/停线码/跳转细类/重试计数，纯 b0.1 `metrics-shard` 键不变；合库非重叠时间序原样保留。需按 **M1** 修齐同响应 `concurrency` 块。 |
| **复用建议（能力与实例分离、SOP 闭环）** | **已落地** | `steam/` 与 `tests/` 零硬编码 6C 数据；批次命名规范、停线后 `NOT_STARTED` 自动重入 + 停线已尝试款经 `--failure` 捞回 + 永久终态默认排除已形成完整闭环。 |

---

### 五、已确认无问题与可接受的设计取舍

以下实现取舍与路径经静态核对**无问题、可接受**：
1. **`SERIES_FORMAT` 沿用 `steam-series-manifest-1`**：以顶层 `protocol`（`rv-s1-b0.1` vs `mixed`）区分 `included_batches` 14 键/15 键与 `series_id` 二元组/三元组，在 `audit_series`/`rebuild_series` 双向强校验防伪标；既保纯 b0.1 逐字节零漂移，又保证新代码可审计重建旧纯匿名系列。
2. **`exclude_failures` 默认含 `HTTP_404`**：与规格 v2 第 6 节第 2 层三码（`SITE_ERROR`、`REDIRECT_OTHER`、`HTTP_404`）完全一致，不二次重试永久不可用款。
3. **`--date` 必填与 `--limit` 默认改 `None`**：`--date` 强制传入保证同库同参 100% 字节可复现；`--limit` 在 legacy `find` 分支显式回退 `5` 且有单测覆盖，无破坏性回归。
4. **非列出非 200 状态（如 5xx）归 `TRANSPORT`**：落在第 3 层闭集内、可重试 1 次、不误写入永久排除，合理且安全；需注意若遇到非 401/403/429 的连续 5xx，3 连错会触发 `CHECK` 停线，不会静默掩盖服务端故障。
5. **b0.1 行为零改动与旧测试零弱化**：diff 中所有既有 `tests/` 测试用例零修改；b0.1 路径在 `batch.py`/`ledger.py`/`package.py`/`protocol.py`/`model.py`/`export.py`/`report.py` 中均有显式隔离分支。
6. **凭据值与原始 HTML 落盘路径审查**：除上述 B1/B3/M2/M3/M5 外，核对了 `_perform`、`attempt_auth`、`classify_auth_response`、`get_once_auth`、`save_auth_diag`、`ledger.status`、`work_batch` stdout 与 `__main__` 异常处理，确认原始 HTML、请求/响应头、`Set-Cookie`、原始 `Location` 与 Cookie 值均无落盘或打印路径。

---

### 六、面向阶段 4 极小实网冒烟的遗留风险与验收关注点

#### 签阶段 4 冒烟授权单前须完成
1. 必须先修复 **B1、B2、B3** 与 **M1–M5**，补充对应单测并在干净工作树复跑全量 `unittest` + 静态泄露扫描。
2. 阶段 4 授权单须明文列明：新授权编号、D3 选定 5 款冒烟 AppID（4 款已证恢复 + 1 款无年龄信号 302 探路，不含 12140/234080）、对应 `batch_id` 与 `plan_sha256`、时间窗、请求上限，以及是否允许 D4 单次 `cred check`（允许时写明 `--auth-ticket` 与上限 1 次，并要求操作后核对 `cred_checks.jsonl` 仅增 1 行）。
3. 操作纪律确认：本机冒烟时间窗不得与同一目标 series 的其他批次重叠（否则合库报 `OUT_OF_ORDER`）。

#### 只能留阶段 4 真实联网验证的关注点（当前均标「未验证」）
1. **真实登录导出与凭据闭环**：专用 InPrivate 手工登录 → 导出 JSON → `cred import --delete-source`（或 `--stdin`）→ `cred status`（确认 `decryptable=true` 且零值输出）→ 授权单允许时执行 1 次 `cred check --allow-network --auth-ticket <编号>` 并核对 `cred_checks.jsonl`。
2. **语言纯度人工抽检**：5 款冒烟中恢复成功的款，合库后人工抽检 `tags` 表**确为英文而非繁体中文回退**（`Accept-Language: en-US,en;q=0.9` + `Steam_Language=english` 线上实效）。
3. **无年龄信号 302 探路款实况**：核对第 5 款（如 `39670`）真实响应在 `auth_diag` 中的 `http`/`error`/`redirect_class`/`has_site_error_marker`，确认线下判定规则与线上真实页面形态一致，且未因 200 页内非预期标记误触发停线。
4. **线上防泄露终检**：冒烟封片与合库完成后，在真实产物目录（账本、分片 ZIP、合库 `steam.sqlite`、17 张 CSV、回执文档）上运行静态扫描，确认零原始 HTML、零原始 `Location`、零 Cookie 值与会话键名残留。
