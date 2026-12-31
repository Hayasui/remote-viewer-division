# ST 首期离线数据底座（B1：`st_rvd`）

- 基线标识：`ST-OFFLINE-v1.0-20261229`
- 唯一执行依据：`过程记录/ST_首期离线规格与施工计划_签认稿_20261229.md`（冻结 SHA-256 前 16 位 `3ae3844e494c8df5`）及文末「签认后施工口径补记」四条（补记与正文构成同一基线）。
- 本目录当前范围：**仅 B1**（10 表 SQLite DDL、`verifier` 验包、`parsers` 解析与公共纯逻辑、`ingest` 幂等入库与 `rebuild-db`、config 模板/策略、两份离线测试）。
- **不在 B1 范围（未创建，留对应批次）**：B2 的 `planner.py`、`exporter.py`、`cli.py` 及 `test_planner_and_fallback.py`、`test_exporter_and_e2e.py`；B3 的 `cloud_runner/`（含云端 `st_cloud_helper.py` 与 `schemas_minimal.py`）及 `test_cloud_runner.py`。
- 边界：B1 全部代码纯 Python 标准库、全程离线，不调用 ST MCP、不读取或存储任何 ST 凭据；不触碰 `steam/`、根目录 `tests/` 与既有冻结文件。

## 1. 环境与测试运行

- Python 3.15.3；测试框架 `pytest 9.2.0`（安装在用户级 site-packages，**运行时不要用 `-I`**）。
- 运行内核无需第三方依赖，标准 `src/` 布局导入方式：`sys.path.insert(0, "st_pipeline/src")`（测试文件内已自动加入，命令行可设 `PYTHONPATH=st_pipeline/src`）。
- 签认 B1 验收命令（仓库根目录 `Remote Viewers Division` 下执行）：

```powershell
python -m pytest st_pipeline/tests/test_schema_and_verifier.py st_pipeline/tests/test_parsers_and_ingest.py
```

- 避免字节码与 `.pytest_cache` 落到非预期位置的等价命令（派工单推荐口径）：

```powershell
$env:PYTHONDONTWRITEBYTECODE = '1'
$env:PYTHONIOENCODING = 'utf-8'
python -m pytest -o cache_dir=st_pipeline/.pytest_cache st_pipeline/tests/test_schema_and_verifier.py st_pipeline/tests/test_parsers_and_ingest.py
```

- 导入自检：

```powershell
python -c "import sys; sys.path.insert(0, r'st_pipeline/src'); import st_rvd; print('ok')"
```

> 证据两分提醒：以上全部属于**本机离线静态夹具/探针归档原包回放测试**，证明代码对离线规则与已归档回包逻辑正确，**不等于 ST 接口实跑已验通**。云端实跑须按签认稿过 Gate-1 授权单与 B4 烟雾另行认定。

## 2. 目录与文件布局

```text
st_pipeline/
├── README.md                                  # 本文件（B1 使用与契约说明）
├── config/
│   ├── batch_policy.json                      # 窗口、分页阶梯、500 行软护栏、批大小、熔断与哨兵参数
│   ├── seed_publishers_template.csv           # 空表头模板（无预置未签字主体）
│   └── candidates_p1_template.csv             # 空表头模板（无预置未签字候选）
├── src/st_rvd/
│   ├── __init__.py                            # 包入口与核心 API 再导出
│   ├── constants.py                           # 基线常量、工具白名单/禁用名单、七态等枚举、50 顶层键、凭据正则
│   ├── schema_sql.py                          # 10 张表独立 SQLite DDL（PK、CHECK 枚举与布尔约束、索引）
│   ├── verifier.py                            # verify_bundle / validate_inline_payload / verify-bundle CLI
│   ├── parsers.py                             # 日期、详情、素材、指标差集、窗位、选包选区回退、错误分类、分页与左连接纯逻辑
│   └── ingest.py                              # 幂等入库、优先级受控合并、验包入库编排、rebuild-db 与模块 CLI
└── tests/
    ├── fixtures/
    │   ├── golden_refs/probe_refs.json         # 只读指向 _scratch 下 S1–S6 原包相对路径 + S4 表 3.1 等基准常量
    │   └── synthetic/                         # T1 合成夹具（Chatterbox、光明勇士、61ba 404）、G09 P0 子包元数据、#9 脏 JSON
    ├── test_schema_and_verifier.py
    └── test_parsers_and_ingest.py
```

运行时产物目录（B4/B5 或本地实跑时使用；离线 pytest 全部写入 pytest `tmp_path`，不在仓库内生成这些目录）：

- `raw_archive/<batch_id>/<run_id>/`：验真通过后的只读原包归档，含 `raw/...`、`bundle_manifest.json`、`calls_ledger.jsonl`、`archive_meta.json`（记录原 zip 整包 SHA-256）以及传入时的 `work_order.json`。
- `quarantine/`：验包失败或冲突隔离区；原 zip 移入此处（不覆盖已有同名文件），并附 `<文件名>.reasons.txt` 写明失败原因与整包 SHA-256。严禁自动删除隔离包。
- `db/st_rvd.sqlite`（及入库前快照 `st_rvd.sqlite.bak.<run_id>`）：正式库；B1 测试中数据库与备份均位于临时目录。

## 3. 十张表与状态字典（§6.6 + 补记）

表名与主键固定如下（共 10 张，无额外表；仅建辅助索引）：

| 表 | 主键 | B1 写入与合并要点 |
|---|---|---|
| `st_batches` | `(batch_id)` | 批次窗口与开关元数据；`created_at_utc` 冲突取 `MIN` 保证顺序无关 |
| `st_publisher_coverage` | `(batch_id, seed_key)` | P0 覆盖汇总，四态 `complete` / `partial` / `not_enumerable` / `failed`；`partial` 具体原因写入 `coverage_note`（含 `soft_page_cap_paused`、`paused_pending_scope_decision`、重复 ID、`meta.count` 漂移等） |
| `st_unified_apps` | `(batch_id, unified_app_id)` | 去重产品主表；含补记 1 新增 `pre_cutoff_activity_flag`（0/1）与三态 `window_eligibility`；`primary_*` 取亲主体优先胜出的观察；`earliest_known_release_date` 与窗位跨 `unified`/`sub`/`store_pages` 派生 |
| `st_publisher_app_observations` | `(batch_id, queried_publisher_id, unified_app_id)` | 查询主体×产品多路径命中全留痕；`is_cross_publisher_row`、`enum_30d_*`（附 `enum_30d_note='sort_reference_only'`）原样保留跨主体 `0/0` 假零 |
| `st_sub_apps` | `(batch_id, unified_app_id, os, sub_app_id)` | 平台子包目录；`sub_*_30d_*_status` 为 `positive_value` / `explicit_zero` / `field_null`；跨查询主体合并按 `(source_is_native_publisher, observed_at_utc, source_queried_publisher_id, source_call_id)` 取 max，亲主体子包值不被跨主体 `null` 覆盖 |
| `st_p1_candidates` | `(batch_id, unified_app_id)` | 候选签字基准表（`candidate_source` 三态、`selection_tier` 三态）；B1 提供 `upsert_p1_candidates` 与 `ingest_candidates_csv` 入库入口 |
| `st_store_pages` | `(batch_id, page_id)` | `page_id = f"{sub_app_id}:{requested_country}"`；8 态 `store_hit_status`；详情月展示占位状态写入 `sub_last_month_dl_status` / `sub_last_month_rev_status`；失败调用写 `fetch_failed` 行（`game_intel_status='fetch_failed'`）而非丢行或改 `not_requested` |
| `st_store_media_assets` | `(batch_id, page_id, asset_type, device_group, dedup_order)` | `icon` / `feature_graphic` 的 `device_group='all'`；截图按设备键分组、`dedup_order` 从 0 递增，`first_raw_index` 为该设备原始列表 0-based 首次下标，`raw_occurrence_count` 为原始出现次数；`trailers` 非空字典拆 `trailer_video`（`vid`）与 `trailer_poster`（`img`），空 `{}` 跳过 |
| `st_app_metrics` | `(batch_id, unified_app_id, window_type, metric_name)` | 仅存产品级 `get-app-performance-metrics`（`window_type` 为 `cumulative_2010` / `recent_6m`），七态 `value_status`；`display_placeholder` 在 DDL 字典层保留但解析层**绝不写入本表**（物理隔离）；`not_requested` 强制 `not_requested_reason` 非空且限四枚举（CHECK 约束）；publisher 级合并指标（`unified_publisher_ids`）只进 `st_call_audit` 不写本表 |
| `st_call_audit` | `(batch_id, run_id, call_seq)` | `calls_ledger.jsonl` 全量 17 字段（`summary_counts` 存 JSON 文本）+ `batch_id`、`bundle_sha256`、`ingested_at_utc`；`outcome='error'` 且台账未填 `error_class` 时由 `classify_error` 自动归类落账；所有 `fetch_failed` 调用在此永久留痕 |

通用约定：
- 日期：详情 epoch 毫秒一律按 UTC 转 `YYYY-MM-DD`（整数 `timedelta` 运算，不受宿主东八区影响），原始值存 `*_ms_raw` / `*_date_raw`；P0 枚举 ISO 时间串（如 `2022-09-09T00:00:00Z`）同样归一到 UTC 日期并保留 `_raw` 原串。`st_publisher_app_observations.row_release_date` / `row_updated_date` 存归一后的 `YYYY-MM-DD`（该表无 `_raw` 列，原串在 `raw_archive` 原包中）。
- `source_call_id`：统一格式 `<run_id>:<call_seq:04d>`，可 100% 反查到 `st_call_audit`（B1 已在测试中做 SQL 级反查断言）。
- ID 文本化：iOS 原生 `app_id`（数字）与子包 `publisher_id`（数字或带 `+` 串）统一转 `TEXT` 存储，保持跨平台一致（`sub_app_id` 查询时用字符串如 `'1437737337'`）。

## 4. 四处施工口径补记的落点

1. **补记 1（窗口资格与截止前活动解耦）**：
   - `window_eligibility` 只看发行证据集合 `R`（`unified_release_date` ∪ 各 `sub.sub_release_date` ∪ `page.release_date_iso` / `worldwide_release_date_iso` / `country_release_date_iso`）：
     - 存在任一 `d ∈ R` 满足 `d <= cutoff_date` → `in_window`；
     - `R` 非空且全部 `> cutoff_date`、且没有任何 `sub_release_date IS NULL` 的子包 → `post_cutoff_launch`；
     - 其余（`R` 为空，或已知发行日均在截止后但存在无发行日子包）→ `release_date_unknown`。
   - `pre_cutoff_activity_flag`：活动集合 `A`（`unified_updated_date` ∪ `sub.sub_updated_date` ∪ `page.store_removal_date_iso`）中任一非空日期 `<= cutoff_date` 为 `1`，否则 `0`。活动日不再把状态并入 `in_window`。纯函数入口：`parsers.compute_window_eligibility`。
2. **补记 2（全下架选代表子包按最后更新日优先）**：`parsers.select_rep_sub_app` 在候选没有任何 `active=true 且 valid_countries 非空` 子包时，按 `(updated_date 降序（空串最小）, prefer_ios, valid_country_count, app_id)` 取第一，`rep_selection_reason='last_updated_desc_all_inactive'`；有现售有效子包时严格按 §6.7.4.1 原排序键。
3. **补记 3（B1 一款可多行验收口径）**：
   - B1 入库侧在 `recompute_batch_derived` 中为每个有 `st_store_pages` 记录的候选产品维持**恰一条 `is_primary_rep=1` 主代表页**（优先 `planned_rep_sub_app_id` / `preferred_sub_app_id` 对应子包，其次按命中等级、`observed_at_utc`、`source_call_id` 定序，其余页面 `is_primary_rep=0` 保留在表中）。
   - B2 `exporter` 应调用 `parsers.build_b1_page_records` 与 `parsers.validate_b1_candidate_coverage`（或执行同语义 `LEFT JOIN`）：判据为去重 `unified_app_id` 覆盖非 `skip` 候选 **100%** 且每款恰一条 `is_primary_rep=1`，**不要求 `B1` 行数等于候选数**。`C1`、`C2` 仍一款一行（`parsers.build_c1_metric_records` 已按双 `LEFT JOIN` 透视实现）。
4. **补记 4（收入哨兵告警）**：`parsers.check_revenue_sentinel(..., strict=...)`：离线金样 G01 用 `strict=True` 要求与 `621898001.17` 绝对差 `== 0.00`；正式采集用 `strict=False`，偏差 `> 0.01` 仅返回 `warning_type="sentinel_drift_warning"` 告警字典，保留原 `raw_value`、不改值、不阻断交付。B2 `exporter` 负责把该告警写入批次清单与覆盖报告。

## 5. 验包（`verifier`）

`verify_bundle(zip_path, *, work_order=None, allowed_tools=None, quarantine_dir=None, move_to_quarantine=True, extract_to_dir=None) -> VerifyResult`：

- 压缩包安全（读取成员字节前先检查 `ZipInfo` 元数据）：
  - 查 **`orig_filename`**（Python 3.15 的 `ZipInfo.filename` 会经 `_sanitize_filename` 把 `\` 规范化为 `/` 并在 NUL 处截断，原始头部文件名存于 `orig_filename`；B1 同时审查两者并拦截不一致，防反斜杠/截断绕过）；
  - 拦截 `..`、前导 `/` 或 `\`、任何 `\`、冒号 `:`（盘符与 NTFS ADS）、空路径段、NUL 字符、symlink、非普通文件、Windows reparse point 属性、重复 zip 成员名；
  - 扩展名仅允许 `.json` / `.jsonl` / `.txt` / `.md`；单文件解压 `> 10 MiB`、总解压 `> 100 MiB`、单文件或整包压缩比 `> 50:1` 一律拒收；
  - 仅在结构安全通过后才把成员读入内存，落盘用 `write_verified_members` 逐文件写入（不用 `extractall`，并逐文件校验 `resolve()` 不越出目标根目录）。
- 完整性核对：
  - `bundle_manifest.json`（`schema_version="st-bm-1.0"`，必填 `batch_id`/`run_id`/`stage`/`files`）存在，且**不得把自身列入 `files`**；zip 实际非 manifest 文件集与 `manifest.files` 集合完全相等（多一个或少一个都拒收）；每个文件的 `bytes` 与 `sha256` 与实际字节 100% 匹配（#10 篡改 1 字节即在此硬拦）。
  - `calls_ledger.jsonl`：17 个必填字段齐；`call_seq` 从 `1`（`0001`）连续递增无重号无跳号；`raw_relpath` 位于 `raw/` 下且文件名以 `<call_seq:04d>_` 开头；每行唯一对应一个 `raw/` 文件（1:1，无多行共用同一文件），zip 内所有 `raw/` 文件均被台账引用；`raw_bytes`/`raw_sha256` 与文件一致；`manifest.files` 中对应 raw 的 `call_seq`（非空时）一致；`manifest.run_id`、各行 `run_id`、`work_order.batch_id`/`run_id` 一致；`calls_total`/`calls_ok`/`calls_error` 与台账计数一致；台账条数不超过 `work_order.budget_cap_calls`。
- 工具白名单：`tool_name` 兼容剥离 `mcp__...__` 连接器前缀；永久禁用名单 `FORBIDDEN_TOOLS` 即使被塞进 `allowed_tools` 也硬拦；默认只允许 4 个核心工具，`sensortower-get-top-apps` 仅在工单 `policy.allowed_tools`（或显式 `allowed_tools` 参数）明确列出时放行。
- 内容与凭据：
  - `outcome="ok"` 的 `.json` 回包必须是合法 UTF-8 JSON 对象并通过 `validate_inline_payload`：详情校验全部 **50 个顶层键**、拒绝字符串化 `"null"`（`prefix`/`value` 字段递归扫描）、核对回显 `app_id` 与 `country` 同 `params_json` 一致；P0 指标校验 `data`/`meta.count` 结构。失败注入 #9 三类脏 JSON 均在此拒收。
  - 全部 zip 成员字节做凭据正则扫描（`Authorization:`、`Bearer <token>`、`Cookie:`、`Set-Cookie:`、`api_key`、`x-api-key`、JSON `access_token`/`refresh_token` 等），正则已对探针全部 `.json`/`.txt` 文件验证 0 误伤。
- 失败处置：`verify_bundle` 把整包原 zip 移入 `quarantine/`（附 `.reasons.txt`），`VerifyResult.ok=False` 并给出非空 `reasons`；`ingest.verify_and_ingest` 在验包失败时**根本不打开也不创建 SQLite 文件**，也不写 `raw_archive/`，返回 `exit_code=2`、`sqlite_written=False`。命令行 `python -m st_rvd.verifier verify-bundle ...` 验包失败退出码为 `2`，通过为 `0`（见第 7 节命令）。

## 6. 入库、幂等与 `rebuild-db`（`ingest`）

- 顺序无关受控合并（统一取确定性 `max` 优先级元组，因此正序、逆序入库同一批包的结果在全 10 表按主键排序后逐位一致）：
  - `st_unified_apps`（观察级字段）：`(int(queried_publisher_id == row_publisher_id), observed_at_utc, queried_publisher_id, source_call_id)`；
  - `st_sub_apps`：`(source_is_native_publisher, observed_at_utc, source_queried_publisher_id, source_call_id)`（保留已有 `is_selected_rep_primary`/`rep_selection_reason`）；
  - `st_publisher_app_observations` / `st_app_metrics` / `st_store_pages` / `st_publisher_coverage`：按 `(observed_at_utc, source_call_id)` 定胜出版本（同页重复写入幂等收敛；`st_store_pages` 覆盖时同步整页替换 `st_store_media_assets`）。
- `st_unified_apps` 跨批次/跨表派生列（`earliest_known_release_date`、`window_eligibility`、`pre_cutoff_activity_flag`、`hit_publisher_count`、`sub_app_count_ios`/`android`、`hint_*`、`first_observed_at_utc`/`last_observed_at_utc`）每次事务末尾由当前库状态统一重算；`hint_duplicate_name_in_batch` 按同一 `batch_id` 下不同 `unified_app_id` 共享同一 `app_name` 计数 `>1` 判定（因此 `Havisham Park` 两个不同 ID 为 `1`，跨查询重复出现的同一 ID 不误判同名异品）。
- `run_id` 幂等与冲突硬闸：按 `st_call_audit` 中该 `run_id` 已入账的 `bundle_sha256` 判断——相同则返回 `status="skipped_duplicate_run"` 且零业务写入；不同则抛 `RunConflictError`（事务开始前/执行中硬拦回滚，已有数据与已有归档不变）。`raw_archive` 同 `run_id` 已存在且 `archive_meta.json` 的 SHA-256 不同也抛 `RunConflictError`。
- `rebuild_db(db_path, raw_archive_dir, ...)`：扫描 `raw_archive` 下所有含 `bundle_manifest.json` 与 `calls_ledger.jsonl` 的已归档包，复核每个归档文件字节与 SHA-256，按 `(batch_id, run_id)` 确定性顺序重放到同目录临时 SQLite，成功后 `os.replace` 原子替换目标库。入库时间 `ingested_at_utc` 默认取 `manifest.packed_at_utc`，因此重放库与直接入库库**全 10 表逐位一致**（`st_call_audit.ingested_at_utc` 也一致）。

## 7. 调用示例（供 B2 `cli.py` 直接包装）

Python API：

```python
import sys
sys.path.insert(0, "st_pipeline/src")
from st_rvd import verify_and_ingest, rebuild_db, upsert_p1_candidates, ingest_candidates_csv

# 1) 验包 -> 通过则归档 raw_archive 并入库，失败则整包入 quarantine 且 SQLite 零写入
res = verify_and_ingest(
    "inbox/st_bundle_<run_id>.zip",
    "db/st_rvd.sqlite",
    work_order_path="work_orders/<batch_id>/<run_id>_work_order.json",  # 或直接传 work_order=dict
    raw_archive_dir="raw_archive",
    quarantine_dir="quarantine",
)
if not res["ok"]:
    print("验包失败已隔离：", res["quarantine_path"], res["reasons"])

# 2) 一键全量重放
rebuild_db("db/st_rvd.sqlite", "raw_archive")

# 3) 签字候选入库（Ads02 回传 CSV）
ingest_candidates_csv("db/st_rvd.sqlite", "config/candidates_for_p1.csv", candidate_source="ads02_signed_csv")
```

命令行（B1 自带 `verifier` 与 `ingest` 模块入口，不替代也不创建 B2 的 `cli.py`）：

```powershell
$env:PYTHONPATH = "st_pipeline/src"
$env:PYTHONDONTWRITEBYTECODE = "1"

# 仅验包（退出码 0=通过，2=失败并移入 quarantine）
python -m st_rvd.verifier verify-bundle inbox/st_bundle_<run_id>.zip `
  --work-order work_orders/<batch_id>/<run_id>_work_order.json `
  --quarantine-dir quarantine

# 验包并在通过时入库（失败退出码 2，SQLite 零写入）
python -m st_rvd.verifier verify-bundle inbox/st_bundle_<run_id>.zip `
  --work-order work_orders/<batch_id>/<run_id>_work_order.json `
  --raw-archive-dir raw_archive --quarantine-dir quarantine --db db/st_rvd.sqlite

# 等价入库子命令
python -m st_rvd.ingest verify-and-ingest --zip inbox/st_bundle_<run_id>.zip --db db/st_rvd.sqlite `
  --work-order work_orders/<batch_id>/<run_id>_work_order.json `
  --raw-archive-dir raw_archive --quarantine-dir quarantine

# rebuild-db 重放（退出码 0=成功）
python -m st_rvd.ingest rebuild-db --db db/st_rvd.sqlite --raw-archive-dir raw_archive
```

## 8. 供 B2/B3 复用的公共纯逻辑（已在 B1 实跑测试）

为避免 B2/B3 重复实现口径，以下纯函数已放在 `parsers.py` / `constants.py`（不创建 B2 文件）：
- `parsers.validate_cutoff_date(cutoff_date, run_date)`：§6.7.5.1 截止日硬闸（自然月末且严格早于运行日所在月第一天），B2 `planner` 应在出单前直接调用。
- `C.validate_tool_allowed(tool_name, allowed_tools=None)`：禁用名单与 `allowed_tools` 白名单守卫，B2 `planner` 出单前调用。
- `parsers.summarize_p0_pages` / `next_limit_after_size_error` / `next_metrics_batch_size` / `filter_non_recursive_enum_targets`：500 行软护栏、非空页 `meta.count` 恒定与去重完整性判定、`100→50→25→10` 降档（`10` 再超限返回 `None`）、禁递归枚举目标过滤（只保留当次查询主体，绝不从行内 `row_publisher_id` 派生递归任务）。
- `parsers.select_rep_sub_app` / `sub_app_rank_key` / `plan_initial_country` / `build_fallback_countries` / `classify_store_hit` / `plan_p1_first_lookup` / `plan_p1_after_fallback`：§6.7.4 选包、选区、回退与命中判定（补记 2 已并入）。
- `parsers.parse_metrics_response` / `build_not_requested_metric_rows` / `build_fetch_failed_metric_rows` / `check_revenue_sentinel` / `build_c1_metric_records` / `build_b1_page_records` / `validate_b1_candidate_coverage`：七态与差集对账、哨兵比对、补记 3 验收与 A/B/C 左连接保全语义（B2 `exporter` 写 UTF-8-SIG CSV 时直接复用）。
- `parsers.classify_error` / `parsers.CircuitBreakerTracker` / `parsers.resumable_task_keys`：§6.8.1 错误矩阵与熔断/退避阈值纯逻辑、§6.8.2 续跑终态排除。B3 `st_cloud_helper.py` 应调用或严格对齐同一矩阵执行真实重试退避与封包。

## 9. 验收映射与留 B2/B3 清单

B1 两份测试当前共 **47 项全部通过（0 失败、0 跳过）**。逐项编号映射详见回执与 `_scratch/ST_B1_20261231/施工记录_B1.md`：
- 金样（B1 必测）：G01–G04、G06–G08、G10–G13（G07 额外校验同一对 zip 正序/逆序入库全 10 表逐位一致，`rebuild-db` 一致；G08 也做正逆序一致校验）。
- 失败注入（B1 必测）：#2、#3、#7、#8、#9、#10 的 B1 可测部分全部通过；其中 #10 同时跑 CLI 子进程退出码非 0 与 SQLite 文件 SHA-256 零变化。
- 纯逻辑顺手覆盖（**不等于对应金样/失败注入全项闭环，正式端到端项仍按下表留批次**）：补记 1/2/3/4 纯规则与 DB 不变量；G05 纯逻辑中的软护栏暂停、整除空尾页判 `complete`、`100→50→25→10` 降档与失败退出；G09 纯函数部分的选包选区、`.ru` 首查未命中回退 `hit_canonical_fallback`、同设备首索引保序；#5/#6 的纯降档与软护栏逻辑；#1/#4 的分类与 `CircuitBreakerTracker` 熔断阈值纯状态机。

| 留批次项 | 所属批次 | B1 已完成的前置部分 | 留待原因 |
|---|---|---|---|
| G05 完整金样（T1 `limit=200` 超限首包 → `limit=100` 三页 300/2825 `partial` 的 planner 自动翻页/降档链路） | B2（`planner` 链路），云端执行在 B3/B5 | `Result size` 分类、降档纯函数、软护栏、`partial`/`complete` 判定与入库已测 | `planner.py` 不在 B1 白名单 |
| G09 完整金样（P1 planner 代表子包+首查地区+单次回退端到端任务编排与 `hit_*` 落库验收） | B2 | 选包、选区、回退队列与命中/回退后纯函数已对真 S1/S2 原包测过（含 G09①③ 核心数值路径） | `planner.py` 不在 B1 白名单 |
| #2 的 `planner` 硬拦禁用工具出单集成断言；G13 的 `planner` 不派生 `61ba18d7...` 枚举任务的模块级断言 | B2 | `C.validate_tool_allowed` 与 `verifier` 工具白名单双层硬拦已测；`filter_non_recursive_enum_targets` 禁递归纯逻辑已测 | `planner.py` 不在 B1 白名单 |
| #7 / 补记 3 的 CSV 文件导出（`B1_*.csv` UTF-8-SIG 落盘、`data_dictionary.csv`、`batch_manifest.json`）与 `len(B1)` 文件行口径断言 | B2（`exporter.py`） | SQLite 同语义 `LEFT JOIN` SQL 实查与 `build_c1_metric_records`/`build_b1_page_records`/`validate_b1_candidate_coverage` 已测 | `exporter.py` 不在 B1 白名单 |
| `cli.py` 统一子命令（`plan → verify-bundle → ingest → export → rebuild-db` 全链串联） | B2 | `verify-bundle`（在 `verifier.py`）与 `rebuild-db`、`verify-and-ingest`（在 `ingest.py`）模块级 CLI 已实现并子进程实跑通过 | `cli.py` 不在 B1 白名单 |
| #1（429/5xx 重试后退避熔断并打包成功项）、#4（401/403 停单封包）、#5/#6 云端执行循环、#3/#2 的云端触发路径 | B3（`cloud_runner`） | 错误分类、0 重试/退避秒数/熔断阈值纯状态机已测；本机 ingest 已覆盖错误结果落账与续跑终态排除 | `cloud_runner/` 不在 B1 白名单 |
| #9 云端 `cloud_runner/schemas_minimal.py` 拒收脏 JSON 的“双重拒收”中云端那一半 | B3 | 本机 `verifier.validate_inline_payload` 与 `verify_bundle` 拒收层已测 3 类脏 JSON + `country` 变体，坏包入隔离且 SQLite 零写入 | `schemas_minimal.py` 属 B3 `cloud_runner` |
| 真实 ST MCP 接口与云端 harness 投递/`transcript`/`zip` 回传实跑 | B4/B5（须先过 Gate-1 授权单与 Q1/Q2 签字配置） | 全部离线测试只读使用已归档探针原包与显式标注的合成夹具 | 离线批次边界与授权硬约束 |
