"""ST 首期 B2 A/B/C 导出器：A0–A4、B1–B3、C1–C3、披露声明、data_dictionary.csv 与 batch_manifest.json。

基线：ST-OFFLINE-v1.0-20261229（签认生效版 SHA-256 前 16 位 3ae3844e494c8df5 + 文末四条施工口径补记）。
- 全部交付 CSV：UTF-8-SIG、标准双引号转义（csv 模块 doublequote=True、QUOTE_MINIMAL）。
- 左连接与覆盖口径复用 B1 `parsers` 纯函数：
  - B1 以非 `skip` 候选 LEFT JOIN `st_store_pages`：去重 `unified_app_id` 覆盖 100% 且每候选恰一条
    `is_primary_rep=1`，不要求 B1 行数等于候选数（补记 3）；
  - C1/C2 一款一行，`C2` 仅 `recent_enabled=true` 时输出；`C3` 按下载/收入分别披露并七态守恒。
- 哨兵（补记 4）：正式导出 `strict=False` 偏差 >0.01 仅记 `sentinel_drift_warning`（写入批次清单与覆盖报告），
  保留原值不阻断；`strict_sentinel=True` 时严格 0.00，偏差即拒导。
- 只读打开 SQLite（URI mode=ro），不修改库内任何数据；纯标准库、全程离线。
"""

from __future__ import annotations

import csv
import json
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable

from . import constants as C
from . import parsers, schema_sql, verifier
from .planner import B2_PIPELINE_VERSION

EXPORT_MANIFEST_SCHEMA_VERSION = "st-export-manifest-1.0"

# 确认函「对外建议表述」原文（签认稿 §6.10.1 指向确认函 L23 锚点，原文句在第 21 行）
STANDARD_DISCLOSURE_STATEMENT = (
    "本批覆盖指定主体在采集日按 ST 当前归属可观察到的产品，包含可见的非活跃记录。"
    "部分主体仅覆盖指定子公司或已知产品。历史转让、早期测试和未收录产品可能遗漏。"
)

A_DIR = "A_catalog_and_coverage"
B_DIR = "B_candidate_store_pages"
C_DIR = "C_candidate_scale_metrics"

A0_FILENAME = "A0_interim_minimal_handoff.csv"
A1_FILENAME = "A1_publisher_coverage.csv"
A2_FILENAME = "A2_unified_catalog.csv"
A3_FILENAME = "A3_sub_apps_catalog.csv"
A4_FILENAME = "A4_publisher_hit_paths.csv"
A_DISCLOSURE_FILENAME = "A_coverage_disclosure.md"
B1_FILENAME = "B1_candidate_store_pages.csv"
B2_FILENAME = "B2_store_media_urls.csv"
B3_FILENAME = "B3_p1_coverage_summary.csv"
C1_FILENAME = "C1_candidate_cumulative_metrics.csv"
C2_FILENAME = "C2_candidate_recent_metrics.csv"
C3_FILENAME = "C3_metrics_coverage_report.csv"
DICT_FILENAME = "data_dictionary.csv"
MANIFEST_FILENAME = "batch_manifest.json"

A0_COLUMNS = ("unified_app_id", "app_name", "queried_publisher_id", "row_publisher_id", "source", "batch_id")

B2_COLUMNS = (
    "batch_id",
    "page_id",
    "unified_app_id",
    "sub_app_id",
    "asset_type",
    "device_group",
    "dedup_order",
    "url",
    "first_raw_index",
    "raw_occurrence_count",
    "has_pcsb_signature",
    "store_hit_status",
    "is_delisted_or_residual",
    "priority_review_flag",
    "priority_review_reason",
    "observed_at_utc",
    "source_call_id",
)

B3_COLUMNS = (
    "batch_id",
    "store_hit_status",
    "primary_rep_candidate_count",
    "b1_all_rows_count",
    "non_skip_candidate_count",
    "b1_total_row_count",
)

C_METRIC_COLUMNS = (
    "unified_app_id",
    "region_scope",
    "os_scope",
    "start_date",
    "end_date",
    "window_eligibility",
    "metric_source",
    "downloads_requested",
    "downloads_raw",
    "downloads_status",
    "revenue_requested",
    "revenue_usd_raw",
    "revenue_status",
    "currency",
    "revenue_scope_note",
    "observed_at_utc",
    "downloads_source_call_id",
    "revenue_source_call_id",
    "downloads_not_requested_reason",
    "revenue_not_requested_reason",
)

C3_COLUMNS = (
    "batch_id",
    "window_type",
    "metric_name",
    "window_enabled",
    "start_date",
    "end_date",
    "non_skip_candidate_count",
    "skip_candidate_count",
    "total_candidate_count",
    "requested_count",
    "returned_count",
    "positive_value_count",
    "explicit_zero_count",
    "field_null_count",
    "no_data_in_window_count",
    "display_placeholder_count",
    "fetch_failed_count",
    "not_requested_count",
    "seven_state_sum",
    "post_cutoff_launch_count",
    "release_date_unknown_count",
    "in_window_count",
    "not_requested_post_cutoff_skipped_count",
    "not_requested_optional_window_disabled_count",
    "not_requested_budget_deferred_count",
    "status_conservation_ok",
    "sentinel_warning_type",
    "sentinel_abs_diff",
    "sentinel_observed_raw_value",
    "sentinel_expected_baseline",
)

DICT_COLUMNS = (
    "file_name",
    "relative_path",
    "column_name",
    "ordinal_position",
    "data_type",
    "source_table_or_rule",
    "description",
)


class ExportError(RuntimeError):
    pass


class ExportValidationError(ValueError):
    pass


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


# ---------------------------------------------------------------------------
# CSV 写入与哈希/行数工具
# ---------------------------------------------------------------------------


def _cell(v: Any) -> Any:
    if v is None:
        return ""
    if isinstance(v, bool):
        return int(v)
    if isinstance(v, (dict, list)):
        return json.dumps(v, ensure_ascii=False, sort_keys=True)
    return v


def write_utf8_sig_csv(path: Path, columns: Iterable[str], rows: Iterable[dict[str, Any]]) -> dict[str, Any]:
    """以 UTF-8-SIG 与标准双引号转义写 CSV（lineterminator='\\r\\n'，newline=''）。"""
    cols = list(columns)
    path.parent.mkdir(parents=True, exist_ok=True)
    n_rows = 0
    with open(path, "w", encoding="utf-8-sig", newline="") as f:
        writer = csv.writer(f, quoting=csv.QUOTE_MINIMAL, doublequote=True, lineterminator="\r\n")
        writer.writerow(cols)
        for r in rows:
            writer.writerow([_cell(r.get(c)) for c in cols])
            n_rows += 1
    return _file_stats(path, encoding="utf-8-sig", expected_csv_rows=n_rows)


def write_utf8_text(path: Path, text: str) -> dict[str, Any]:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8", newline="\n")
    return _file_stats(path, encoding="utf-8", expected_csv_rows=None)


def _file_stats(path: Path, *, encoding: str, expected_csv_rows: int | None) -> dict[str, Any]:
    raw = path.read_bytes()
    sha = verifier.sha256_bytes(raw)
    text = raw.decode(encoding)
    physical_lines = len(text.splitlines())
    if encoding == "utf-8-sig":
        if not raw.startswith(b"\xef\xbb\xbf"):
            raise ExportError(f"internal error: CSV missing UTF-8 BOM: {path}")
        import io

        parsed_rows = list(csv.reader(io.StringIO(text, newline="")))
        logical_data_rows = max(0, len(parsed_rows) - 1)
        if expected_csv_rows is not None and logical_data_rows != expected_csv_rows:
            raise ExportError(f"CSV round-trip row count mismatch: {logical_data_rows} != {expected_csv_rows}")
        rows_val = logical_data_rows
    else:
        rows_val = physical_lines
    return {
        "bytes": len(raw),
        "sha256": sha,
        "rows": rows_val,
        "lines": physical_lines,
        "encoding": encoding,
    }


def verify_batch_manifest(manifest_path: str | Path, *, check_extra_files: bool = False) -> dict[str, Any]:
    """复核 `batch_manifest.json` 所列每个文件的字节数、SHA-256、行数。

    `check_extra_files=True` 时额外检查导出根目录下不存在未登记文件（适用于独立干净交付目录）；
    默认 False 以便同一父目录下并存其他浪次子目录（如 `wave_a_after_p0/`）时仍可独立核验本批清单文件。
    """
    mp = Path(manifest_path)
    root = mp.parent
    mf = json.loads(mp.read_text(encoding="utf-8"))
    entries = mf.get("files") or []
    mismatches: list[dict[str, Any]] = []
    listed_rel: set[str] = set()

    for e in entries:
        rel = e["relpath"]
        listed_rel.add(rel)
        fp = root / Path(*rel.split("/"))
        if not fp.is_file():
            mismatches.append({"relpath": rel, "kind": "missing_file"})
            continue
        stats = _file_stats(fp, encoding=e.get("encoding") or ("utf-8-sig" if rel.endswith(".csv") else "utf-8"), expected_csv_rows=None)
        for field in ("bytes", "sha256", "rows", "lines"):
            if stats[field] != e.get(field):
                mismatches.append({"relpath": rel, "field": field, "manifest": e.get(field), "actual": stats[field]})

    extra: list[str] = []
    missing_listed: list[str] = []
    if check_extra_files:
        actual_rel: set[str] = set()
        for p in root.rglob("*"):
            if p.is_file():
                r = p.relative_to(root).as_posix()
                if r != MANIFEST_FILENAME:
                    actual_rel.add(r)
        extra = sorted(actual_rel - listed_rel)
        missing_listed = sorted(listed_rel - actual_rel)
    return {
        "ok": not mismatches and not extra and not missing_listed,
        "checked_files": len(entries),
        "mismatches": mismatches,
        "extra_files_not_in_manifest": extra,
        "manifest_files_missing_on_disk": missing_listed,
        "check_extra_files": check_extra_files,
    }


# ---------------------------------------------------------------------------
# 字段字典描述
# ---------------------------------------------------------------------------


_COLUMN_DESCRIPTIONS: dict[str, str] = {
    "unified_app_id": "ST 统一产品 ID（24 位 hex，跨平台产品去重主键，不自建内部产品主键）",
    "app_name": "统一行产品原名",
    "queried_publisher_id": "本次查询的 24 位 hex 发行主体 unified_publisher_id",
    "row_publisher_id": "枚举行内归属发行主体 ID（保留子公司/归属标签原样）",
    "source": "数据来源标识",
    "batch_id": "批次 ID",
    "run_id": "工单运行 ID",
    "source_call_id": "来源调用 ID，格式 <run_id>:<call_seq:04d>，可 100% 反查 st_call_audit",
    "coverage_status": "主体覆盖四态 complete/partial/not_enumerable/failed（partial 具体原因见 coverage_note）",
    "coverage_note": "覆盖缺口、软护栏暂停、分页漂移或 404 等具体原因说明",
    "scope_policy": "覆盖范围策略 full_enum/subsidiary_only/known_apps_only",
    "allow_large_full_enum": "是否显式特批 >500 行主体全量枚举（0/1）",
    "meta_count": "ST 返回的非空页全量命中数 meta.count",
    "rows_fetched": "实际取得总行数（含跨页重复行）",
    "unique_apps_fetched": "去重后取得产品数",
    "pagination_drift_flag": "翻页漂移或未完成标记（1=存在漂移/非完整，0=完整）",
    "unified_release_date": "统一行层原生发行日（UTC 日期；区别于跨层派生 earliest_known_release_date）",
    "unified_updated_date": "统一行层更新日（UTC 日期）",
    "unified_active": "统一行层 active 状态（1/0/空）",
    "unified_canonical_country": "统一行层 canonical_country",
    "unified_valid_countries_json": "统一行层 valid_countries JSON 数组",
    "earliest_known_release_date": "跨统一行/子包/商店页派生的已知最早发行日",
    "window_eligibility": "窗位资格（补记 1，只看正式发行证据）：in_window/post_cutoff_launch/release_date_unknown",
    "pre_cutoff_activity_flag": "截止日前活动标记（补记 1，0/1；任一更新日或下架日 <= 截止日，不用于推定首发）",
    "hint_name_has_merge": "纯机械提示：名称含 merge（仅辅助 Ads02 阅览，不作筛选）",
    "hint_keyword_hits": "纯机械提示：命中关键词列表（仅辅助阅览，不作筛选）",
    "hint_in_seed_top30": "纯机械提示：是否在种子 Top30 名单（仅辅助阅览，不作筛选）",
    "hint_duplicate_name_in_batch": "纯机械提示：同批同名异 ID 标记（1=同名异 unified_app_id）",
    "store_hit_status": "代表商店页 8 态命中状态（含 fetch_failed 与 not_requested）",
    "confirmed_country": "实际可确认命中地区（未满足四条件硬判据则为空）",
    "requested_country": "本次详情请求国家/地区代码",
    "sub_app_id": "平台原生或子包 ID（iOS 数字串或 Android 包名）",
    "is_primary_rep": "是否主代表页（补记 3：每个有记录候选恰一条 1，其余回退/增补页为 0）",
    "full_description": "商店长描述原文",
    "ios_subtitle": "iOS subtitle 原字段（与 Android short_description 分列不混填）",
    "android_short_description": "Android short_description 原字段（与 iOS subtitle 分列不混填）",
    "icon_url": "图标 URL（只交 URL，不下载二进制；时效未承诺）",
    "feature_graphic_url": "置顶大图 URL",
    "derived_store_url": "按原生 ID 与 confirmed_country 派生的商店直链（可访问性未验）",
    "derived_url_note": "派生链接未验声明 derived_from_native_id_and_confirmed_country_accessibility_unverified",
    "categories_json": "商店 categories JSON 数组",
    "game_intel_status": "Game IQ 状态 populated/empty_object/key_missing/fetch_failed/not_requested",
    "gi_genre": "Game IQ genre 标签名（.name 文本）",
    "gi_sub_genre": "Game IQ sub_genre 标签名（如 Match Merge 2，仅辅助参考）",
    "gi_theme": "Game IQ theme 标签名",
    "gi_setting": "Game IQ setting 标签名",
    "gi_art_style": "Game IQ art_style 标签名",
    "store_removal_date_iso": "下架日期（UTC YYYY-MM-DD）",
    "country_release_date_iso": "所请求国家/地区发行日（UTC YYYY-MM-DD）",
    "release_date_iso": "详情包 release_date（UTC 日期）",
    "release_status": "详情返回发行状态原值（如 REGIONAL_RELEASE / INACTIVE）",
    "downloads_requested": "下载指标是否已请求（1/0）",
    "downloads_raw": "下载估算原值（NULL 原样为空，不补 0）",
    "downloads_status": "下载数值质量七态（positive_value/explicit_zero/field_null/no_data_in_window/display_placeholder/fetch_failed/not_requested）",
    "revenue_requested": "收入指标是否已请求（1/0）",
    "revenue_usd_raw": "收入 USD 估算原值（NULL 原样为空，不补 0，不篡改哨兵值）",
    "revenue_status": "收入数值质量七态",
    "revenue_scope_note": "收入口径说明（单一 USD 商店 IAP 估算，不含广告，毛净税未明）",
    "downloads_source_call_id": "下载指标来源调用 ID（可反查 st_call_audit）",
    "revenue_source_call_id": "收入指标来源调用 ID（可反查 st_call_audit）",
    "downloads_not_requested_reason": "下载未请求原因（post_cutoff_skipped/candidate_marked_skip/optional_window_disabled/budget_deferred）",
    "revenue_not_requested_reason": "收入未请求原因（同上四枚举）",
    "not_requested_reason": "未请求原因四枚举之一",
    "value_status": "数值质量状态枚举",
    "enum_30d_note": "枚举 30 天值口径注记 sort_reference_only（仅供排序参考）",
    "enum_30d_downloads": "枚举行 30 天下载原值（仅供排序参考）",
    "enum_30d_revenue": "枚举行 30 天收入原值（仅供排序参考）",
    "has_pcsb_signature": "URL 是否含 /pcsb/ 签名特征（1/0）",
    "raw_occurrence_count": "该 URL 在该设备原始列表中的出现次数",
    "first_raw_index": "该 URL 在该设备原始列表中的 0-based 首次下标",
    "priority_review_flag": "优先复看标记（下架/残存款或含 /pcsb/ 素材为 1）",
    "priority_review_reason": "优先复看原因说明",
    "returned_count": "实际返回行数（positive_value + explicit_zero + field_null，即出现在指标返回 data 中的产品数）",
    "requested_count": "已请求产品数（is_requested=1 的非 skip 候选数）",
    "seven_state_sum": "七态计数之和（守恒校验：应等于非 skip 候选数）",
    "status_conservation_ok": "七态与请求数守恒校验（1=通过：七态和=候选数且 requested+not_requested=候选数）",
}

_DATA_TYPE_INT_HINTS = {
    "is_primary_rep",
    "unified_active",
    "pre_cutoff_activity_flag",
    "hint_name_has_merge",
    "hint_in_seed_top30",
    "hint_duplicate_name_in_batch",
    "icon_has_pcsb",
    "feature_graphic_has_pcsb",
    "has_pcsb_signature",
    "active",
    "row_active",
    "sub_active",
    "is_cross_publisher_row",
    "pagination_drift_flag",
    "allow_large_full_enum",
    "primary_observation_is_native",
    "source_is_native_publisher",
    "is_selected_rep_primary",
    "is_requested",
    "recent_enabled",
    "skip_p2_for_post_cutoff",
    "window_enabled",
    "status_conservation_ok",
    "is_delisted_or_residual",
    "priority_review_flag",
    "downloads_requested",
    "revenue_requested",
}


def _infer_type(col: str) -> str:
    if col in _DATA_TYPE_INT_HINTS or col.endswith("_count") or col.endswith("_flag") or col in ("dedup_order", "first_raw_index", "raw_occurrence_count", "rank_in_query", "meta_count", "rows_fetched", "pages_fetched", "unique_apps_fetched", "non_primary_publisher_rows", "sub_valid_country_count", "sub_app_count_ios", "sub_app_count_android", "hit_publisher_count", "call_seq", "attempt"):
        return "INTEGER"
    if col.endswith("_ms_raw") or (col.endswith("_raw") and col not in ("unified_release_date_raw", "unified_updated_date_raw", "sub_release_date_raw", "sub_updated_date_raw")):
        if col in ("downloads_raw", "revenue_usd_raw", "sub_last_month_dl_raw", "sub_last_month_rev_cent_raw"):
            return "NUMERIC"
        if col.endswith("_ms_raw"):
            return "INTEGER"
    if col in ("enum_30d_downloads", "enum_30d_revenue", "sub_enum_30d_downloads", "sub_enum_30d_revenue", "elapsed_ms"):
        return "NUMERIC"
    return "TEXT"


def _col_description(col: str, table_hint: str = "") -> tuple[str, str]:
    desc = _COLUMN_DESCRIPTIONS.get(col)
    if desc is None:
        if col.startswith("gi_"):
            desc = f"Game IQ {col[3:]} 标签名（取自子对象 .name；空则为空）"
        elif col.endswith("_iso"):
            desc = f"{col}（UTC YYYY-MM-DD 日期）"
        elif col.endswith("_json"):
            desc = f"{col}（JSON 序列化文本）"
        elif col.startswith("sub_"):
            desc = f"平台子包字段 {col}（子包原生层）"
        elif col.startswith("row_"):
            desc = f"枚举产品行字段 {col}（行内发行归属层）"
        else:
            desc = f"{table_hint} 字段 {col}" if table_hint else f"字段 {col}"
    dtype = _infer_type(col)
    source = table_hint or "导出派生规则"
    return dtype, f"{desc}｜来源/规则：{source}"


# ---------------------------------------------------------------------------
# 行构造与披露 Markdown
# ---------------------------------------------------------------------------


def _md_escape(v: Any) -> str:
    if v is None:
        return ""
    s = str(v).replace("|", "\\|").replace("\r\n", " ").replace("\n", " ").replace("\r", " ")
    return s


def _build_disclosure_md(
    *,
    batch_id: str,
    coverage_rows: list[dict[str, Any]],
    generated_at_utc: str,
    policy: dict[str, Any],
    non_skip_candidate_count: int,
    skip_candidate_count: int,
    b1_rows: int,
    c1_rows: int,
    c2_rows: int | None,
    sentinel_result: dict[str, Any],
) -> str:
    status_counts = {st: 0 for st in C.COVERAGE_STATUSES}
    for r in coverage_rows:
        st = r.get("coverage_status")
        if st in status_counts:
            status_counts[st] += 1

    lines: list[str] = [
        f"# 交付件 A｜批次覆盖披露（batch_id={batch_id}）",
        "",
        f"- 生成时间（UTC）：{generated_at_utc}",
        f"- 基线标识：{C.BASELINE_ID}（冻结签认稿 SHA-256 前 16 位 `{C.BASELINE_SPEC_SHA256_PREFIX}`）",
        f"- 指标截止日：`{policy.get('cutoff_date')}`；累计起点：`{policy.get('cum_start_date')}`；近期窗开关 `recent_enabled`：`{str(bool(policy.get('recent_enabled'))).lower()}`",
        "",
        "## 一、标准对外披露声明（确认函标准表述，原样嵌入）",
        "",
        STANDARD_DISCLOSURE_STATEMENT,
        "",
        "以下同时附本批主体清单、各自覆盖状态与数量；仅完整枚举（`coverage_status=complete`）的主体可称为该次 ST 可观察全集，截取页或未补翻完的部分名单仅作线索。",
        "",
        "## 二、覆盖状态四态统计",
        "",
        "| 覆盖状态 coverage_status | 主体数 |",
        "|---|---:|",
    ]
    for st in C.COVERAGE_STATUSES:
        lines.append(f"| {st} | {status_counts[st]} |")
    lines.extend([
        f"| **合计主体数** | **{len(coverage_rows)}** |",
        "",
        "## 三、逐主体清单与覆盖状态、数量",
        "",
        "| seed_key | 主体名称 | queried_publisher_id | 查询主体名称 | scope_policy | coverage_status | meta_count | 实取行数 | 去重产品数 | 来源 | 缺口说明 |",
        "|---|---|---|---|---|---|---:|---:|---:|---|---|",
    ])
    for r in sorted(coverage_rows, key=lambda x: str(x.get("seed_key"))):
        lines.append(
            "| "
            + " | ".join(
                _md_escape(r.get(k))
                for k in (
                    "seed_key",
                    "seed_name",
                    "queried_publisher_id",
                    "queried_publisher_name",
                    "scope_policy",
                    "coverage_status",
                    "meta_count",
                    "rows_fetched",
                    "unique_apps_fetched",
                    "source",
                    "coverage_note",
                )
            )
            + " |"
        )

    lines.extend([
        "",
        "## 四、候选交付行数与口径说明",
        "",
        f"- 签字候选总数（含 skip）：{skip_candidate_count + non_skip_candidate_count}；其中非 `skip` 候选：{non_skip_candidate_count}，`skip` 候选：{skip_candidate_count}。",
        f"- 交付件 B `B1_candidate_store_pages.csv` 行数：{b1_rows}（按补记 3，以非 `skip` 候选覆盖 100% 且每候选恰一条 `is_primary_rep=1` 验收，允许多行保留回退/增补页；`fetch_failed` 与 `not_requested` 候选均保留）。",
        f"- 交付件 C `C1_candidate_cumulative_metrics.csv` 行数：{c1_rows}（一款一行，等于非 `skip` 候选数）。" + (
            f" `C2_candidate_recent_metrics.csv` 行数：{c2_rows}。" if c2_rows is not None else " 近期窗未开启（`recent_enabled=false`），本批不输出 `C2`。"
        ),
        "- 窗口资格（补记 1）：`window_eligibility` 只表正式发行证据（`in_window` / `post_cutoff_launch` / `release_date_unknown`）；`pre_cutoff_activity_flag`（0/1）独立记录截止日前更新或下架活动，不用活动日推定首发。",
        "",
        "## 五、机械提示与数值边界声明",
        "",
        "- `hint_name_has_merge`、`hint_keyword_hits`、`hint_in_seed_top30`、`hint_duplicate_name_in_batch` 为纯机械提示列，仅辅助 Ads02 阅览，DSH 不据此删一字一行，也不输出最终玩法或题材标签。",
        "- 枚举 30 天值（`enum_30d_*`）仅为 `sort_reference_only` 排序参考，跨主体行可能出现 `0/0` 假零，不代替正式指标。",
        "- 商店截图与图标只交 URL（不下载二进制），URL 长期可访问性未承诺；派生商店直链可访问性未验（见 `derived_url_note`）。",
        "",
        "## 六、收入哨兵核验与告警",
        "",
    ])
    if sentinel_result.get("warning"):
        w = sentinel_result["warning"]
        lines.extend([
            f"- 告警类型：`{w['warning_type']}`（正式模式偏差 > {w['tolerance']}，按补记 4 仅告警不阻断交付、不篡改原值）",
            f"- 哨兵产品 `unified_app_id`：{w['unified_app_id']}；基准值：{w['expected_baseline']}；原返回值：{w['observed_raw_value']}；绝对差：{w['abs_diff']}（原值已原样保留在 C1/C2 与 `st_app_metrics`）",
        ])
    elif sentinel_result.get("present"):
        lines.append(f"- 哨兵 Gossip Harbor 近期收入已返回并与基准比对：绝对差 `{sentinel_result.get('abs_diff')}`，无漂移告警。")
    else:
        lines.append("- 本批指标结果中未包含哨兵 Gossip Harbor 近期收入返回值（`present=false`）。")
    lines.append("")
    return "\n".join(lines)


# ---------------------------------------------------------------------------
# 主入口：export_deliverables
# ---------------------------------------------------------------------------


def _resolve_batch_id(conn: sqlite3.Connection, batch_id: str | None) -> str:
    if batch_id:
        return str(batch_id)
    bids: set[str] = set()
    for t in ("st_batches", "st_p1_candidates", "st_unified_apps", "st_publisher_coverage"):
        for r in conn.execute(f"SELECT DISTINCT batch_id FROM {t}"):
            if r[0] is not None:
                bids.add(str(r[0]))
    if len(bids) == 1:
        return next(iter(bids))
    if not bids:
        raise ExportValidationError("database has no batch data to export")
    raise ExportValidationError(f"database has multiple batch_ids {sorted(bids)}; specify batch_id explicitly")


def _not_requested_reason_for(
    cand: dict[str, Any], *, window_type: str, skip_post: bool, recent_enabled: bool
) -> str:
    if window_type == "recent_6m" and not recent_enabled:
        return "optional_window_disabled"
    if skip_post and cand.get("window_eligibility") == "post_cutoff_launch":
        return "post_cutoff_skipped"
    return "budget_deferred"


def _build_c_records(
    cands_with_welig: list[dict[str, Any]],
    metric_rows: list[dict[str, Any]],
    *,
    window_type: str,
    start_date: str,
    end_date: str,
    skip_post: bool,
    recent_enabled: bool,
) -> list[dict[str, Any]]:
    groups: dict[str, list[dict[str, Any]]] = {}
    for c in cands_with_welig:
        if (c.get("selection_tier") or "must_p1") == "skip":
            continue
        reason = _not_requested_reason_for(c, window_type=window_type, skip_post=skip_post, recent_enabled=recent_enabled)
        groups.setdefault(reason, []).append(c)

    out: list[dict[str, Any]] = []
    for reason, group_cands in groups.items():
        recs = parsers.build_c1_metric_records(
            group_cands,
            metric_rows,
            window_type=window_type,
            start_date=start_date,
            end_date=end_date,
            default_not_requested_reason=reason,
        )
        for r in recs:
            out.append({col: r.get(col) for col in C_METRIC_COLUMNS})
    out.sort(key=lambda r: str(r["unified_app_id"]))
    return out


def _build_c3_rows(
    *,
    batch_id: str,
    cands: list[dict[str, Any]],
    c1_records: list[dict[str, Any]],
    recent_records_for_c3: list[dict[str, Any]],
    cutoff_date: str,
    cum_start: str,
    recent_start: str,
    recent_enabled: bool,
    sentinel_warning: dict[str, Any] | None,
) -> list[dict[str, Any]]:
    non_skip = [c for c in cands if (c.get("selection_tier") or "must_p1") != "skip"]
    skip_cnt = len(cands) - len(non_skip)
    welig_counts = {w: sum(1 for c in non_skip if c.get("window_eligibility") == w) for w in C.WINDOW_ELIGIBILITY_VALUES}

    rows: list[dict[str, Any]] = []
    for wtype, start_d, enabled, recs in (
        ("cumulative_2010", cum_start, True, c1_records),
        ("recent_6m", recent_start, recent_enabled, recent_records_for_c3),
    ):
        for mname, prefix in (("downloads", "downloads"), ("revenue", "revenue")):
            st_col = f"{prefix}_status"
            req_col = f"{prefix}_requested"
            nr_col = f"{prefix}_not_requested_reason"
            st_counts = {st: 0 for st in C.VALUE_STATUSES}
            req_cnt = 0
            for r in recs:
                st_counts[r[st_col]] = st_counts.get(r[st_col], 0) + 1
                req_cnt += int(int(r.get(req_col) or 0) == 1)

            seven_sum = sum(st_counts.values())
            nr_skip_post = sum(1 for r in recs if r.get(nr_col) == "post_cutoff_skipped")
            nr_opt_dis = sum(1 for r in recs if r.get(nr_col) == "optional_window_disabled")
            nr_bud_def = sum(1 for r in recs if r.get(nr_col) == "budget_deferred")

            sw_type = None
            sw_diff = None
            sw_obs = None
            sw_base = None
            if sentinel_warning and wtype == "recent_6m" and mname == "revenue":
                sw_type = sentinel_warning.get("warning_type")
                sw_diff = sentinel_warning.get("abs_diff")
                sw_obs = sentinel_warning.get("observed_raw_value")
                sw_base = sentinel_warning.get("expected_baseline")

            conservation_ok = int(
                seven_sum == len(non_skip) and (req_cnt + st_counts["not_requested"] == len(non_skip))
            )
            rows.append(
                {
                    "batch_id": batch_id,
                    "window_type": wtype,
                    "metric_name": mname,
                    "window_enabled": int(enabled),
                    "start_date": start_d,
                    "end_date": cutoff_date,
                    "non_skip_candidate_count": len(non_skip),
                    "skip_candidate_count": skip_cnt,
                    "total_candidate_count": len(cands),
                    "requested_count": req_cnt,
                    "returned_count": st_counts["positive_value"] + st_counts["explicit_zero"] + st_counts["field_null"],
                    "positive_value_count": st_counts["positive_value"],
                    "explicit_zero_count": st_counts["explicit_zero"],
                    "field_null_count": st_counts["field_null"],
                    "no_data_in_window_count": st_counts["no_data_in_window"],
                    "display_placeholder_count": st_counts["display_placeholder"],
                    "fetch_failed_count": st_counts["fetch_failed"],
                    "not_requested_count": st_counts["not_requested"],
                    "seven_state_sum": seven_sum,
                    "post_cutoff_launch_count": welig_counts["post_cutoff_launch"],
                    "release_date_unknown_count": welig_counts["release_date_unknown"],
                    "in_window_count": welig_counts["in_window"],
                    "not_requested_post_cutoff_skipped_count": nr_skip_post,
                    "not_requested_optional_window_disabled_count": nr_opt_dis,
                    "not_requested_budget_deferred_count": nr_bud_def,
                    "status_conservation_ok": conservation_ok,
                    "sentinel_warning_type": sw_type,
                    "sentinel_abs_diff": sw_diff,
                    "sentinel_observed_raw_value": sw_obs,
                    "sentinel_expected_baseline": sw_base,
                }
            )
    return rows


def export_deliverables(
    db: str | Path,
    out_dir: str | Path,
    *,
    batch_id: str | None = None,
    recent_enabled: bool | None = None,
    skip_p2_for_post_cutoff: bool | None = None,
    strict_sentinel: bool = False,
    generated_at_utc: str | None = None,
) -> dict[str, Any]:
    """导出指定批次的 A/B/C 三份独立交付、披露文、字典与 `batch_manifest.json`。

    - `C2` 仅在 `recent_enabled=true`（默认取 `st_batches.recent_enabled`）时输出；
    - B1 覆盖不满足补记 3 或哨兵 strict 失败时抛 `ExportValidationError`，不交付错误文件；
    - 返回摘要含文件清单、行数、覆盖核验与告警列表。
    """
    db_path = Path(db)
    if not db_path.is_file():
        raise ExportError(f"SQLite DB not found: {db_path}")

    root = Path(out_dir)
    root.mkdir(parents=True, exist_ok=True)
    gen_at = generated_at_utc or utc_now_iso()

    conn = sqlite3.connect(f"file:{db_path.resolve()}?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row
    try:
        bid = _resolve_batch_id(conn, batch_id)

        def fetch_all(table: str) -> list[dict[str, Any]]:
            pk = schema_sql.TABLE_PRIMARY_KEYS[table]
            order_sql = ", ".join(pk)
            return [dict(r) for r in conn.execute(f"SELECT * FROM {table} WHERE batch_id = ? ORDER BY {order_sql}", (bid,))]

        b_row = conn.execute("SELECT * FROM st_batches WHERE batch_id = ?", (bid,)).fetchone()
        b_dict = dict(b_row) if b_row is not None else {}

        cov_rows = fetch_all("st_publisher_coverage")
        unified_rows = fetch_all("st_unified_apps")
        obs_rows = fetch_all("st_publisher_app_observations")
        sub_rows = fetch_all("st_sub_apps")
        cand_rows = fetch_all("st_p1_candidates")
        page_rows = fetch_all("st_store_pages")
        media_rows = fetch_all("st_store_media_assets")
        metric_rows = fetch_all("st_app_metrics")

        run_ids = sorted({str(r[0]) for r in conn.execute("SELECT DISTINCT run_id FROM st_call_audit WHERE batch_id = ? ORDER BY run_id", (bid,))})
    finally:
        conn.close()

    r_enabled = bool(recent_enabled) if recent_enabled is not None else (
        bool(b_dict.get("recent_enabled")) if "recent_enabled" in b_dict else bool(C.DEFAULT_POLICY["recent_enabled"])
    )
    skip_post = bool(skip_p2_for_post_cutoff) if skip_p2_for_post_cutoff is not None else (
        bool(b_dict.get("skip_p2_for_post_cutoff")) if "skip_p2_for_post_cutoff" in b_dict else bool(C.DEFAULT_POLICY["skip_p2_for_post_cutoff"])
    )
    cutoff_date = b_dict.get("cutoff_date") or C.CUTOFF_DATE
    cum_start = b_dict.get("cum_start_date") or C.CUM_START_DATE
    recent_start = b_dict.get("recent_start_date") or C.RECENT_START_DATE

    # 哨兵核验（补记 4）
    recent_rev_metrics = [m for m in metric_rows if m.get("window_type") == "recent_6m" and m.get("metric_name") == "revenue"]
    sentinel_res = parsers.check_revenue_sentinel(recent_rev_metrics, strict=strict_sentinel)
    if strict_sentinel and not sentinel_res["ok"]:
        raise ExportValidationError(
            f"offline strict revenue sentinel check failed: {sentinel_res} (strict requires 0.00 diff and sentinel present)"
        )
    sentinel_warning = sentinel_res.get("warning") if not strict_sentinel else None
    warnings: list[dict[str, Any]] = [sentinel_warning] if sentinel_warning else []

    u_map = {str(r["unified_app_id"]): r for r in unified_rows}
    cand_by_uid = {str(c["unified_app_id"]): c for c in cand_rows}
    cands_enriched: list[dict[str, Any]] = []
    for c in cand_rows:
        d = dict(c)
        uid = str(d["unified_app_id"])
        d["window_eligibility"] = (u_map.get(uid) or {}).get("window_eligibility") or "release_date_unknown"
        cands_enriched.append(d)
    non_skip_cands = [c for c in cands_enriched if (c.get("selection_tier") or "must_p1") != "skip"]
    non_skip_cnt = len(non_skip_cands)
    skip_cnt = len(cand_rows) - non_skip_cnt

    # ---- A0：极简交接（多路径保留） ----
    a0_rows = []
    for o in obs_rows:
        uid = str(o["unified_app_id"])
        a0_rows.append(
            {
                "unified_app_id": uid,
                "app_name": (u_map.get(uid) or {}).get("app_name"),
                "queried_publisher_id": o.get("queried_publisher_id"),
                "row_publisher_id": o.get("row_publisher_id"),
                "source": C.PUB_APPS_SOURCE,
                "batch_id": bid,
            }
        )
    a0_rows.sort(key=lambda r: (str(r["queried_publisher_id"]), str(r["unified_app_id"])))

    # ---- B1：非 skip 候选 LEFT JOIN st_store_pages（补记 3） ----
    b1_raw = parsers.build_b1_page_records(cands_enriched, page_rows)
    b1_check = parsers.validate_b1_candidate_coverage(b1_raw, cands_enriched)
    if not b1_check["ok"]:
        raise ExportValidationError(f"B1 candidate coverage check failed (补记 3): {b1_check}")

    conn_ro = sqlite3.connect(f"file:{db_path.resolve()}?mode=ro", uri=True)
    try:
        page_cols = list(schema_sql.table_columns(conn_ro, "st_store_pages"))
        cov_cols = list(schema_sql.table_columns(conn_ro, "st_publisher_coverage"))
        unified_cols = list(schema_sql.table_columns(conn_ro, "st_unified_apps"))
        sub_cols = list(schema_sql.table_columns(conn_ro, "st_sub_apps"))
        obs_cols = list(schema_sql.table_columns(conn_ro, "st_publisher_app_observations"))
    finally:
        conn_ro.close()

    b1_cols = (
        ["batch_id", "unified_app_id", "candidate_source", "selection_tier", "window_eligibility", "preferred_sub_app_id", "preferred_country", "planned_rep_sub_app_id", "planned_country", "ads02_note"]
        + [c for c in page_cols if c not in ("batch_id", "unified_app_id")]
    )
    b1_rows: list[dict[str, Any]] = []
    for rec in b1_raw:
        uid = str(rec["unified_app_id"])
        c = cand_by_uid.get(uid, {})
        merged: dict[str, Any] = dict(rec)
        merged["batch_id"] = bid
        merged["candidate_source"] = c.get("candidate_source")
        merged["selection_tier"] = c.get("selection_tier")
        merged["window_eligibility"] = (u_map.get(uid) or {}).get("window_eligibility")
        merged["preferred_sub_app_id"] = c.get("preferred_sub_app_id")
        merged["preferred_country"] = c.get("preferred_country")
        merged["planned_rep_sub_app_id"] = c.get("planned_rep_sub_app_id") or rec.get("sub_app_id")
        merged["planned_country"] = c.get("planned_country") or rec.get("requested_country")
        merged["ads02_note"] = c.get("ads02_note")
        if merged.get("game_intel_status") is None and merged.get("store_hit_status") == "not_requested":
            merged["game_intel_status"] = "not_requested"
        b1_rows.append({col: merged.get(col) for col in b1_cols})
    b1_rows.sort(key=lambda r: (str(r["unified_app_id"]), int(r.get("is_primary_rep") or 0) * -1, str(r.get("page_id"))))

    # ---- B2：素材 URL 表（附 pcsb / 优先复看标记） ----
    page_map = {str(p["page_id"]): p for p in page_rows}
    b2_rows: list[dict[str, Any]] = []
    for m in sorted(media_rows, key=lambda x: (str(x["page_id"]), str(x["asset_type"]), str(x["device_group"]), int(x["dedup_order"]))):
        p = page_map.get(str(m["page_id"]), {})
        delisted = int(
            p.get("store_hit_status") == "inactive_or_delisted_residual"
            or p.get("active") == 0
            or p.get("release_status") == "INACTIVE"
            or p.get("store_removal_date_iso") is not None
        )
        pcsb = int(m.get("has_pcsb_signature") or 0)
        reasons = []
        if delisted:
            reasons.append("delisted_or_residual")
        if pcsb:
            reasons.append("pcsb_signature")
        b2_rows.append(
            {
                "batch_id": bid,
                "page_id": m.get("page_id"),
                "unified_app_id": m.get("unified_app_id"),
                "sub_app_id": m.get("sub_app_id"),
                "asset_type": m.get("asset_type"),
                "device_group": m.get("device_group"),
                "dedup_order": m.get("dedup_order"),
                "url": m.get("url"),
                "first_raw_index": m.get("first_raw_index"),
                "raw_occurrence_count": m.get("raw_occurrence_count"),
                "has_pcsb_signature": pcsb,
                "store_hit_status": p.get("store_hit_status"),
                "is_delisted_or_residual": delisted,
                "priority_review_flag": int(bool(delisted or pcsb)),
                "priority_review_reason": ",".join(reasons) if reasons else None,
                "observed_at_utc": m.get("observed_at_utc"),
                "source_call_id": m.get("source_call_id"),
            }
        )

    # ---- B3：代表页命中状态汇总 ----
    b3_rows: list[dict[str, Any]] = []
    for st in C.STORE_HIT_STATUSES:
        prim_cnt = sum(1 for r in b1_rows if r.get("store_hit_status") == st and int(r.get("is_primary_rep") or 0) == 1)
        all_cnt = sum(1 for r in b1_rows if r.get("store_hit_status") == st)
        b3_rows.append(
            {
                "batch_id": bid,
                "store_hit_status": st,
                "primary_rep_candidate_count": prim_cnt,
                "b1_all_rows_count": all_cnt,
                "non_skip_candidate_count": non_skip_cnt,
                "b1_total_row_count": len(b1_rows),
            }
        )

    # ---- C1 / C2 / C3 ----
    c1_recs = _build_c_records(
        cands_enriched,
        metric_rows,
        window_type="cumulative_2010",
        start_date=cum_start,
        end_date=cutoff_date,
        skip_post=skip_post,
        recent_enabled=r_enabled,
    )
    c2_recs = _build_c_records(
        cands_enriched,
        metric_rows,
        window_type="recent_6m",
        start_date=recent_start,
        end_date=cutoff_date,
        skip_post=skip_post,
        recent_enabled=True,  # C3 内部核算近期未请求时区分 post_cutoff/budget；真正禁用时单独核算 optional_window_disabled
    )
    recent_c3_recs = _build_c_records(
        cands_enriched,
        metric_rows,
        window_type="recent_6m",
        start_date=recent_start,
        end_date=cutoff_date,
        skip_post=skip_post,
        recent_enabled=r_enabled,
    )

    if len(c1_recs) != non_skip_cnt:
        raise ExportValidationError(f"C1 row count {len(c1_recs)} != non-skip candidate count {non_skip_cnt}")
    if r_enabled and len(c2_recs) != non_skip_cnt:
        raise ExportValidationError(f"C2 row count {len(c2_recs)} != non-skip candidate count {non_skip_cnt}")

    c3_rows = _build_c3_rows(
        batch_id=bid,
        cands=cands_enriched,
        c1_records=c1_recs,
        recent_records_for_c3=recent_c3_recs,
        cutoff_date=cutoff_date,
        cum_start=cum_start,
        recent_start=recent_start,
        recent_enabled=r_enabled,
        sentinel_warning=sentinel_warning,
    )
    for r in c3_rows:
        if not r["status_conservation_ok"]:
            raise ExportValidationError(f"C3 status conservation failed: {r}")

    # ---- 写文件 ----
    table_specs = [
        (A_DIR, A0_FILENAME, A0_COLUMNS, a0_rows, "st_publisher_app_observations + st_unified_apps"),
        (A_DIR, A1_FILENAME, cov_cols, cov_rows, "st_publisher_coverage"),
        (A_DIR, A2_FILENAME, unified_cols, unified_rows, "st_unified_apps"),
        (A_DIR, A3_FILENAME, sub_cols, sub_rows, "st_sub_apps"),
        (A_DIR, A4_FILENAME, obs_cols, obs_rows, "st_publisher_app_observations"),
        (B_DIR, B1_FILENAME, b1_cols, b1_rows, "st_p1_candidates LEFT JOIN st_store_pages (build_b1_page_records)"),
        (B_DIR, B2_FILENAME, B2_COLUMNS, b2_rows, "st_store_media_assets + st_store_pages"),
        (B_DIR, B3_FILENAME, B3_COLUMNS, b3_rows, "B1 primary_rep 与全行命中状态汇总"),
        (C_DIR, C1_FILENAME, C_METRIC_COLUMNS, c1_recs, "st_p1_candidates LEFT JOIN st_app_metrics (cumulative_2010)"),
    ]
    if r_enabled:
        table_specs.append(
            (C_DIR, C2_FILENAME, C_METRIC_COLUMNS, c2_recs, "st_p1_candidates LEFT JOIN st_app_metrics (recent_6m, recent_enabled=true)")
        )
    table_specs.append(
        (C_DIR, C3_FILENAME, C3_COLUMNS, c3_rows, "C1/C2 七态与请求覆盖汇总（分下载/收入）")
    )

    # 仅清理本批确切路径下可能过期的 C2（recent_enabled=false 时），绝不递归删除任何子目录或其他浪次目录的文件
    if not r_enabled:
        stale_c2 = root / C_DIR / C2_FILENAME
        if stale_c2.is_file():
            stale_c2.unlink()

    files_entries: list[dict[str, Any]] = []
    dict_rows: list[dict[str, Any]] = []

    for sub, fn, cols, rows, src_hint in table_specs:
        relpath = f"{sub}/{fn}"
        stats = write_utf8_sig_csv(root / Path(*relpath.split("/")), cols, rows)
        files_entries.append({"relpath": relpath, "kind": "csv", **stats})
        for pos, col in enumerate(cols, start=1):
            dtype, desc = _col_description(col, src_hint)
            dict_rows.append(
                {
                    "file_name": fn,
                    "relative_path": relpath,
                    "column_name": col,
                    "ordinal_position": pos,
                    "data_type": dtype,
                    "source_table_or_rule": src_hint,
                    "description": desc,
                }
            )

    # 披露声明 md
    disc_rel = f"{A_DIR}/{A_DISCLOSURE_FILENAME}"
    disc_md = _build_disclosure_md(
        batch_id=bid,
        coverage_rows=cov_rows,
        generated_at_utc=gen_at,
        policy={
            "cutoff_date": cutoff_date,
            "cum_start_date": cum_start,
            "recent_enabled": r_enabled,
        },
        non_skip_candidate_count=non_skip_cnt,
        skip_candidate_count=skip_cnt,
        b1_rows=len(b1_rows),
        c1_rows=len(c1_recs),
        c2_rows=(len(c2_recs) if r_enabled else None),
        sentinel_result=sentinel_res,
    )
    stats = write_utf8_text(root / Path(*disc_rel.split("/")), disc_md)
    files_entries.append({"relpath": disc_rel, "kind": "markdown", **stats})

    # data_dictionary.csv（含自身列说明）
    dict_rel = DICT_FILENAME
    for pos, col in enumerate(DICT_COLUMNS, start=1):
        dtype, desc = _col_description(col, "data_dictionary.csv")
        dict_rows.append(
            {
                "file_name": DICT_FILENAME,
                "relative_path": dict_rel,
                "column_name": col,
                "ordinal_position": pos,
                "data_type": dtype,
                "source_table_or_rule": "data_dictionary.csv",
                "description": desc,
            }
        )
    stats = write_utf8_sig_csv(root / dict_rel, DICT_COLUMNS, dict_rows)
    files_entries.append({"relpath": dict_rel, "kind": "csv", **stats})

    files_entries.sort(key=lambda e: e["relpath"])
    manifest = {
        "schema_version": EXPORT_MANIFEST_SCHEMA_VERSION,
        "baseline_id": C.BASELINE_ID,
        "baseline_spec_sha256_prefix": C.BASELINE_SPEC_SHA256_PREFIX,
        "batch_id": bid,
        "pipeline_version": B2_PIPELINE_VERSION,
        "generated_at_utc": gen_at,
        "run_ids": run_ids,
        "associated_run_ids": run_ids,
        "policy": {
            "cutoff_date": cutoff_date,
            "cum_start_date": cum_start,
            "recent_start_date": recent_start,
            "recent_enabled": r_enabled,
            "skip_p2_for_post_cutoff": skip_post,
        },
        "counts": {
            "candidate_total": len(cand_rows),
            "candidate_non_skip": non_skip_cnt,
            "candidate_skip": skip_cnt,
            "A0_rows": len(a0_rows),
            "A1_rows": len(cov_rows),
            "A2_rows": len(unified_rows),
            "A3_rows": len(sub_rows),
            "A4_rows": len(obs_rows),
            "B1_rows": len(b1_rows),
            "B2_rows": len(b2_rows),
            "B3_rows": len(b3_rows),
            "C1_rows": len(c1_recs),
            "C2_rows": len(c2_recs) if r_enabled else None,
            "C3_rows": len(c3_rows),
        },
        "b1_candidate_coverage_check": b1_check,
        "revenue_sentinel": sentinel_res,
        "warnings": warnings,
        "manifest_fields_note": "files[].bytes=文件字节数；sha256=文件SHA-256；rows=CSV数据行数(不含表头，md为文本行数)；lines=文件物理总行数；manifest不列自身",
        "files": files_entries,
    }
    mf_path = root / MANIFEST_FILENAME
    mf_path.write_text(json.dumps(manifest, ensure_ascii=False, indent=2) + "\n", encoding="utf-8", newline="\n")

    ver = verify_batch_manifest(mf_path)
    if not ver["ok"]:
        raise ExportError(f"self-check of written batch_manifest.json failed: {ver}")

    return {
        "ok": True,
        "batch_id": bid,
        "out_dir": str(root.resolve()),
        "manifest_path": str(mf_path.resolve()),
        "data_dictionary_path": str((root / DICT_FILENAME).resolve()),
        "run_ids": run_ids,
        "recent_enabled": r_enabled,
        "c2_written": r_enabled,
        "counts": manifest["counts"],
        "b1_candidate_coverage_check": b1_check,
        "revenue_sentinel": sentinel_res,
        "warnings": warnings,
        "files": files_entries,
        "manifest_self_check": ver,
    }
