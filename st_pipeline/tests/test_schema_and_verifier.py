"""B1 验收测试（一）：10 表 Schema/状态字典、config 模板、verifier 安全验包与失败注入 #9/#10。"""

from __future__ import annotations

import csv
import hashlib
import io
import json
import os
import stat
import subprocess
import sys
import zipfile
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
SRC_DIR = REPO_ROOT / "st_pipeline" / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from st_rvd import constants as C  # noqa: E402
from st_rvd import ingest, schema_sql, verifier  # noqa: E402

FIXTURES = Path(__file__).resolve().parent / "fixtures"
SYN = FIXTURES / "synthetic"
REFS = json.loads((FIXTURES / "golden_refs" / "probe_refs.json").read_text(encoding="utf-8"))
PROBE_ROOT = REPO_ROOT / REFS["probe_root_rel"]


# ---------------------------------------------------------------------------
# 测试辅助：构造合规合成 zip 包（不复制探针大包入库，运行时读只读探针字节）
# ---------------------------------------------------------------------------


def _safe_entity(s: str) -> str:
    return "".join(ch if (ch.isalnum() or ch in "._-") else "_" for ch in str(s))[:48]


def build_zip_entries(
    calls: list[dict],
    *,
    batch_id: str = "b_test",
    run_id: str = "run_test_0001",
    stage: str = "P0",
    stopped_reason: str = "completed",
    packed_at_utc: str = "2026-12-28T10:00:00Z",
) -> tuple[dict[str, bytes], dict]:
    """返回 (zip 内全部文件 relpath->bytes[含 bundle_manifest.json], manifest)。"""
    entries: dict[str, bytes] = {}
    mfiles: list[dict] = []
    ledger_rows: list[dict] = []
    n_ok = 0
    n_err = 0

    for idx, call in enumerate(calls):
        cs = int(call.get("call_seq", idx + 1))
        canon_tool = C.canonical_tool_name(call["tool_name"])
        outcome = call.get("outcome", "ok")
        short_tool = C.TOOL_SHORT_NAMES.get(canon_tool, "tool")
        entity = _safe_entity(call.get("entity_key") or f"e{cs}")

        if outcome == "ok":
            n_ok += 1
            ext = ".json"
            if "raw_bytes" in call:
                raw_b = call["raw_bytes"]
            else:
                raw_b = json.dumps(call["payload"], ensure_ascii=False, separators=(",", ":")).encode("utf-8")
            capture_mode = call.get("capture_mode", "harness_spillover_copied")
            err_msg = None
            err_cls = call.get("error_class")
        else:
            n_err += 1
            ext = ".txt"
            if "raw_bytes" in call:
                raw_b = call["raw_bytes"]
            else:
                raw_b = str(call.get("error_text", "error")).encode("utf-8")
            capture_mode = call.get("capture_mode", "error_text")
            err_msg = call.get("error_message", raw_b.decode("utf-8", errors="replace"))
            err_cls = call.get("error_class")

        raw_name = f"{cs:04d}_{stage}_{short_tool}_{entity}{ext}"
        raw_rel = f"raw/{raw_name}"
        entries[raw_rel] = raw_b
        sha = verifier.sha256_bytes(raw_b)
        mfiles.append(
            {
                "relpath": raw_rel,
                "bytes": len(raw_b),
                "sha256": sha,
                "call_seq": cs,
                "capture_mode": capture_mode,
            }
        )
        ledger_rows.append(
            {
                "call_seq": cs,
                "run_id": run_id,
                "task_key": call.get("task_key") or f"task_{idx + 1:04d}",
                "attempt": call.get("attempt", 1),
                "tool_name": canon_tool,
                "params_json": json.dumps(call.get("params") or {}, ensure_ascii=False, sort_keys=True),
                "started_at_utc": call.get("started_at_utc", packed_at_utc),
                "finished_at_utc": call.get("finished_at_utc", packed_at_utc),
                "elapsed_ms": call.get("elapsed_ms", 8000),
                "outcome": outcome,
                "error_class": err_cls,
                "error_message": err_msg,
                "raw_relpath": raw_rel,
                "raw_bytes": len(raw_b),
                "raw_sha256": sha,
                "capture_mode": capture_mode,
                "summary_counts": call.get("summary_counts", {}),
            }
        )

    ledger_b = ("\n".join(json.dumps(r, ensure_ascii=False) for r in ledger_rows) + ("\n" if ledger_rows else "")).encode("utf-8")
    entries[C.LEDGER_FILENAME] = ledger_b
    mfiles.append(
        {
            "relpath": C.LEDGER_FILENAME,
            "bytes": len(ledger_b),
            "sha256": verifier.sha256_bytes(ledger_b),
            "call_seq": None,
            "capture_mode": "harness_spillover_copied",
        }
    )
    manifest = {
        "schema_version": C.BUNDLE_MANIFEST_SCHEMA_VERSION,
        "batch_id": batch_id,
        "run_id": run_id,
        "stage": stage,
        "runner_version": "b1-test-runner-1.0",
        "packed_at_utc": packed_at_utc,
        "calls_total": len(calls),
        "calls_ok": n_ok,
        "calls_error": n_err,
        "stopped_reason": stopped_reason,
        "files": mfiles,
    }
    entries[C.MANIFEST_FILENAME] = json.dumps(manifest, ensure_ascii=False, indent=2).encode("utf-8")
    return entries, manifest


def write_zip(
    zip_path: Path,
    entries: dict[str, bytes],
    *,
    extra_infos: list[tuple[zipfile.ZipInfo, bytes]] | None = None,
    compress_type: int = zipfile.ZIP_DEFLATED,
) -> Path:
    zip_path.parent.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(zip_path, "w", compression=compress_type) as zf:
        for name, data in entries.items():
            zf.writestr(name, data, compress_type=compress_type)
        for zi, data in extra_infos or []:
            zf.writestr(zi, data)
    return zip_path


def make_bundle(
    zip_path: Path,
    calls: list[dict],
    *,
    batch_id: str = "b_test",
    run_id: str = "run_test_0001",
    stage: str = "P0",
    stopped_reason: str = "completed",
    packed_at_utc: str = "2026-12-28T10:00:00Z",
    extra_infos: list[tuple[zipfile.ZipInfo, bytes]] | None = None,
    compress_type: int = zipfile.ZIP_DEFLATED,
    hook=None,
) -> tuple[Path, dict]:
    entries, manifest = build_zip_entries(
        calls,
        batch_id=batch_id,
        run_id=run_id,
        stage=stage,
        stopped_reason=stopped_reason,
        packed_at_utc=packed_at_utc,
    )
    if hook is not None:
        hook(entries, manifest)
        entries[C.MANIFEST_FILENAME] = json.dumps(manifest, ensure_ascii=False, indent=2).encode("utf-8")
    write_zip(zip_path, entries, extra_infos=extra_infos, compress_type=compress_type)
    return zip_path, manifest


def make_work_order(
    batch_id: str,
    run_id: str,
    tasks: list[dict],
    *,
    stage: str = "P0",
    allowed_tools: list[str] | None = None,
    budget_cap_calls: int = 30,
) -> dict:
    policy = dict(C.DEFAULT_POLICY)
    policy["allowed_tools"] = list(allowed_tools or C.CORE_ALLOWED_TOOLS)
    return {
        "schema_version": C.WORK_ORDER_SCHEMA_VERSION,
        "batch_id": batch_id,
        "run_id": run_id,
        "stage": stage,
        "created_at_utc": "2026-12-28T09:00:00Z",
        "pipeline_version": C.PIPELINE_VERSION,
        "authorization_ref": "OFFLINE-B1-SYNTHETIC-TEST",
        "budget_cap_calls": budget_cap_calls,
        "policy": policy,
        "tasks": tasks,
    }


def file_sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def probe_bytes(key: str) -> bytes:
    return (PROBE_ROOT / REFS["files"][key]).read_bytes()


# ---------------------------------------------------------------------------
# 1. Schema 与状态字典验收
# ---------------------------------------------------------------------------

EXPECTED_PKS = {
    "st_batches": ["batch_id"],
    "st_publisher_coverage": ["batch_id", "seed_key"],
    "st_unified_apps": ["batch_id", "unified_app_id"],
    "st_publisher_app_observations": ["batch_id", "queried_publisher_id", "unified_app_id"],
    "st_sub_apps": ["batch_id", "unified_app_id", "os", "sub_app_id"],
    "st_p1_candidates": ["batch_id", "unified_app_id"],
    "st_store_pages": ["batch_id", "page_id"],
    "st_store_media_assets": ["batch_id", "page_id", "asset_type", "device_group", "dedup_order"],
    "st_app_metrics": ["batch_id", "unified_app_id", "window_type", "metric_name"],
    "st_call_audit": ["batch_id", "run_id", "call_seq"],
}

EXPECTED_COLUMNS = {
    "st_batches": [
        "batch_id", "created_at_utc", "cutoff_date", "cum_start_date", "recent_start_date",
        "recent_enabled", "skip_p2_for_post_cutoff", "pipeline_version", "authorization_ref",
        "authorized_call_cap", "notes",
    ],
    "st_publisher_coverage": [
        "batch_id", "seed_key", "seed_name", "selection_basis", "anchor_app_name",
        "anchor_unified_app_id", "queried_publisher_id", "queried_publisher_name", "source",
        "scope_policy", "allow_large_full_enum", "coverage_status", "observed_at_utc",
        "meta_count", "rows_fetched", "unique_apps_fetched", "pages_fetched",
        "non_primary_publisher_rows", "pagination_drift_flag", "source_call_id", "coverage_note",
    ],
    "st_unified_apps": [
        "batch_id", "unified_app_id", "app_name", "humanized_name", "primary_row_publisher_id",
        "primary_row_publisher_name", "primary_queried_publisher_id", "primary_observation_is_native",
        "os_primary", "unified_active", "unified_canonical_country", "unified_valid_countries_json",
        "unified_release_date_raw", "unified_release_date", "unified_updated_date_raw",
        "unified_updated_date", "earliest_known_release_date", "window_eligibility",
        "pre_cutoff_activity_flag", "icon_url_enum", "sub_app_count_ios", "sub_app_count_android",
        "hit_publisher_count", "hint_name_has_merge", "hint_keyword_hits", "hint_in_seed_top30",
        "hint_duplicate_name_in_batch", "first_observed_at_utc", "last_observed_at_utc", "source_call_id",
    ],
    "st_publisher_app_observations": [
        "batch_id", "queried_publisher_id", "unified_app_id", "seed_key", "rank_in_query", "sort_by",
        "row_publisher_id", "row_publisher_name", "row_publisher_ids_json", "is_cross_publisher_row",
        "row_active", "row_canonical_country", "row_valid_countries_json", "row_release_date",
        "row_updated_date", "enum_30d_downloads", "enum_30d_revenue", "enum_30d_note",
        "observed_at_utc", "source_call_id",
    ],
    "st_sub_apps": [
        "batch_id", "unified_app_id", "os", "sub_app_id", "sub_app_name", "sub_humanized_name",
        "sub_publisher_id", "sub_publisher_name", "sub_active", "sub_canonical_country",
        "sub_valid_countries_json", "sub_valid_country_count", "sub_release_date_raw",
        "sub_release_date", "sub_updated_date_raw", "sub_updated_date", "sub_enum_30d_downloads",
        "sub_enum_30d_dl_status", "sub_enum_30d_revenue", "sub_enum_30d_rev_status",
        "source_is_native_publisher", "is_selected_rep_primary", "rep_selection_reason",
        "source_queried_publisher_id", "observed_at_utc", "source_call_id",
    ],
    "st_p1_candidates": [
        "batch_id", "unified_app_id", "candidate_source", "selection_tier", "preferred_sub_app_id",
        "preferred_country", "ads02_note", "approved_at_utc", "planned_rep_sub_app_id",
        "planned_rep_os", "planned_rep_sub_canonical_country", "planned_country",
    ],
    "st_store_pages": [
        "batch_id", "page_id", "unified_app_id", "sub_app_id", "os", "is_primary_rep",
        "requested_country", "store_hit_status", "confirmed_country", "observed_at_utc", "store_name",
        "sub_publisher_id", "sub_publisher_name", "sub_publisher_country", "full_description",
        "ios_subtitle", "ios_promo_text", "android_short_description", "icon_url", "icon_has_pcsb",
        "feature_graphic_url", "feature_graphic_has_pcsb", "app_view_url_relative", "derived_store_url",
        "derived_url_note", "categories_json", "game_intel_status", "gi_category", "gi_genre",
        "gi_sub_genre", "gi_theme", "gi_setting", "gi_art_style", "gi_product_model", "gi_camera_pov",
        "game_intel_raw_json", "active", "release_status", "release_date_ms_raw", "release_date_iso",
        "worldwide_release_date_ms_raw", "worldwide_release_date_iso", "country_release_date_ms_raw",
        "country_release_date_iso", "recent_release_date_ms_raw", "recent_release_date_iso",
        "store_removal_date_ms_raw", "store_removal_date_iso", "current_version", "valid_countries_json",
        "available_countries_json", "top_countries_json", "first_released_in_json",
        "sub_last_month_dl_raw", "sub_last_month_dl_humanized", "sub_last_month_dl_status",
        "sub_last_month_rev_cent_raw", "sub_last_month_rev_humanized", "sub_last_month_rev_status",
        "source_call_id",
    ],
    "st_store_media_assets": [
        "batch_id", "page_id", "asset_type", "device_group", "dedup_order", "unified_app_id",
        "sub_app_id", "url", "first_raw_index", "raw_occurrence_count", "has_pcsb_signature",
        "observed_at_utc", "source_call_id",
    ],
    "st_app_metrics": [
        "batch_id", "unified_app_id", "window_type", "metric_name", "metric_source", "os_scope",
        "region_scope", "start_date", "end_date", "is_requested", "currency", "raw_value",
        "value_status", "not_requested_reason", "revenue_scope_note", "observed_at_utc", "source_call_id",
    ],
    "st_call_audit": [
        "batch_id", "call_seq", "run_id", "task_key", "attempt", "tool_name", "params_json",
        "started_at_utc", "finished_at_utc", "elapsed_ms", "outcome", "error_class", "error_message",
        "raw_relpath", "raw_bytes", "raw_sha256", "capture_mode", "summary_counts",
        "bundle_sha256", "ingested_at_utc",
    ],
}


def test_schema_exact_10_tables_pks_and_columns():
    import sqlite3

    conn = sqlite3.connect(":memory:")
    schema_sql.create_schema(conn)
    tables = [
        r[0]
        for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name")
    ]
    assert len(tables) == 10
    assert set(tables) == set(EXPECTED_PKS)
    assert set(schema_sql.TABLE_NAMES) == set(EXPECTED_PKS)

    for t, exp_pk in EXPECTED_PKS.items():
        info = conn.execute(f"PRAGMA table_info({t})").fetchall()
        cols = [r[1] for r in info]
        pk_cols = [r[1] for r in sorted((r for r in info if r[5]), key=lambda r: r[5])]
        assert pk_cols == exp_pk, f"{t} PK mismatch: {pk_cols} != {exp_pk}"
        assert set(cols) == set(EXPECTED_COLUMNS[t]), f"{t} columns diff: {set(cols) ^ set(EXPECTED_COLUMNS[t])}"
        assert len(cols) == len(EXPECTED_COLUMNS[t])

    assert conn.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
    conn.close()


def test_schema_enum_checks_and_boolean_constraints():
    import sqlite3

    conn = sqlite3.connect(":memory:")
    schema_sql.create_schema(conn)

    # window_eligibility 三态 + pre_cutoff_activity_flag 0/1
    for i, val in enumerate(C.WINDOW_ELIGIBILITY_VALUES):
        conn.execute(
            "INSERT INTO st_unified_apps (batch_id, unified_app_id, window_eligibility, pre_cutoff_activity_flag) VALUES (?, ?, ?, ?)",
            ("b", f"app{i}", val, i % 2),
        )
    with pytest.raises(sqlite3.IntegrityError):
        conn.execute("INSERT INTO st_unified_apps (batch_id, unified_app_id, window_eligibility) VALUES ('b', 'badw', 'in_window_by_activity')")
    with pytest.raises(sqlite3.IntegrityError):
        conn.execute("INSERT INTO st_unified_apps (batch_id, unified_app_id, pre_cutoff_activity_flag) VALUES ('b', 'badf', 2)")

    # store_hit_status 8 态
    for i, val in enumerate(C.STORE_HIT_STATUSES):
        conn.execute("INSERT INTO st_store_pages (batch_id, page_id, store_hit_status) VALUES ('b', ?, ?)", (f"p{i}", val))
    with pytest.raises(sqlite3.IntegrityError):
        conn.execute("INSERT INTO st_store_pages (batch_id, page_id, store_hit_status) VALUES ('b', 'badp', 'not_requested_typo')")

    # game_intel_status 5 态
    for i, val in enumerate(C.GAME_INTEL_STATUSES):
        conn.execute("INSERT INTO st_store_pages (batch_id, page_id, store_hit_status, game_intel_status) VALUES ('b', ?, 'not_requested', ?)", (f"gp{i}", val))
    with pytest.raises(sqlite3.IntegrityError):
        conn.execute("INSERT INTO st_store_pages (batch_id, page_id, store_hit_status, game_intel_status) VALUES ('b', 'badgi', 'not_requested', 'non_empty')")

    # coverage_status 4 态
    for i, val in enumerate(C.COVERAGE_STATUSES):
        conn.execute("INSERT INTO st_publisher_coverage (batch_id, seed_key, coverage_status) VALUES ('b', ?, ?)", (f"s{i}", val))
    with pytest.raises(sqlite3.IntegrityError):
        conn.execute("INSERT INTO st_publisher_coverage (batch_id, seed_key, coverage_status) VALUES ('b', 'badc', 'complete_unverified')")

    # value_status 七态与 not_requested_reason 必填约束
    for i, val in enumerate(C.VALUE_STATUSES):
        reason = C.NOT_REQUESTED_REASONS[i % 4] if val == "not_requested" else None
        conn.execute(
            "INSERT INTO st_app_metrics (batch_id, unified_app_id, window_type, metric_name, start_date, end_date, value_status, not_requested_reason) "
            "VALUES ('b', ?, 'cumulative_2010', ?, '2010-01-01', '2026-11-30', ?, ?)",
            (f"m{i}", "downloads" if i % 2 == 0 else "revenue", val, reason),
        )
    with pytest.raises(sqlite3.IntegrityError):
        conn.execute(
            "INSERT INTO st_app_metrics (batch_id, unified_app_id, window_type, metric_name, start_date, end_date, value_status, not_requested_reason) "
            "VALUES ('b', 'no_reason', 'cumulative_2010', 'downloads', '2010-01-01', '2026-11-30', 'not_requested', NULL)"
        )
    with pytest.raises(sqlite3.IntegrityError):
        conn.execute(
            "INSERT INTO st_app_metrics (batch_id, unified_app_id, window_type, metric_name, start_date, end_date, value_status) "
            "VALUES ('b', 'bad_vs', 'cumulative_2010', 'downloads', '2010-01-01', '2026-11-30', 'zero_guess')"
        )
    # 物理隔离约束验证：display_placeholder 不在正常指标写入路径（DDL 七态字典保留，解析层禁止写入由 G12/#7 覆盖）
    conn.close()


def test_config_templates_valid_and_unsigned():
    pol = json.loads((REPO_ROOT / "st_pipeline" / "config" / "batch_policy.json").read_text(encoding="utf-8"))
    for k in (
        "cutoff_date", "cum_start_date", "recent_start_date", "recent_enabled", "enum_limit_ladder",
        "enum_auto_page_soft_cap_rows", "metrics_batch_size", "skip_p2_for_post_cutoff", "allowed_tools",
    ):
        assert k in pol, f"missing policy key {k}"
    assert pol["cutoff_date"] == "2026-11-30"
    assert pol["cum_start_date"] == "2010-01-01"
    assert pol["recent_start_date"] == "2026-06-01"
    assert isinstance(pol["recent_enabled"], bool)
    assert pol["enum_limit_ladder"] == [100, 50, 25, 10]
    assert pol["enum_auto_page_soft_cap_rows"] == 500
    assert pol["skip_p2_for_post_cutoff"] is False
    assert pol["allowed_tools"] == list(C.CORE_ALLOWED_TOOLS)
    assert not (set(pol["allowed_tools"]) & C.FORBIDDEN_TOOLS)
    # batch_policy.json 与代码 DEFAULT_POLICY 完全一致（单一源镜像）
    for k, v in C.DEFAULT_POLICY.items():
        assert pol.get(k) == v, f"batch_policy.json differs from DEFAULT_POLICY on {k}"

    for csv_name, must_cols in (
        ("seed_publishers_template.csv", ["seed_key", "seed_name", "anchor_unified_app_id", "queried_publisher_id", "scope_policy", "allow_large_full_enum"]),
        ("candidates_p1_template.csv", ["unified_app_id", "candidate_source", "selection_tier", "preferred_sub_app_id", "preferred_country", "planned_rep_sub_app_id"]),
    ):
        p = REPO_ROOT / "st_pipeline" / "config" / csv_name
        with p.open("r", encoding="utf-8", newline="") as f:
            reader = csv.DictReader(f)
            cols = reader.fieldnames or []
            rows = list(reader)
        for mc in must_cols:
            assert mc in cols, f"{csv_name} missing column {mc}"
        assert rows == [], f"{csv_name} 模板不应预置未签字数据行"


# ---------------------------------------------------------------------------
# 2. verifier 正路径与安全拒绝
# ---------------------------------------------------------------------------


def test_verifier_happy_path_and_archive_layout(tmp_path: Path):
    payload = {"meta": {"count": 1, "estimates_period": "P30D"}, "data": [{"app_id": "a1", "id": "a1", "name": "X", "publisher_id": "5dd8e16fb2a8d1595f67dae0"}]}
    # app_id/id 简单合成行可通过解析，但详情校验更严；此处用真原包 Century 小子集或直接读真原包
    raw_real = probe_bytes("s3_15_magmatic_602663")
    pid = REFS["publisher_ids"]["magmatic_602663"]
    calls = [
        {
            "tool_name": "sensortower-get-publisher-apps",
            "params": {"publisher_id": pid, "sort_by": "downloads", "limit": 200, "offset": 0},
            "raw_bytes": raw_real,
        }
    ]
    tasks = [
        {
            "task_key": "task_0001",
            "tool": "sensortower-get-publisher-apps",
            "mode": "paginate_publisher_apps",
            "params": {"publisher_id": pid, "sort_by": "downloads", "limit": 200, "offset": 0},
            "context": {"seed_key": "magmatic_602663", "scope_policy": "full_enum"},
        }
    ]
    wo = make_work_order("b_test", "run_test_0001", tasks)
    zp, _ = make_bundle(tmp_path / "inbox" / "st_bundle_run_test_0001.zip", calls, batch_id="b_test", run_id="run_test_0001")
    qdir = tmp_path / "quarantine"
    arch = tmp_path / "raw_archive"
    db_path = tmp_path / "db" / "st_rvd.sqlite"

    vr = verifier.verify_bundle(zp, work_order=wo, quarantine_dir=qdir)
    assert vr.ok is True and vr.reasons == []

    res = ingest.verify_and_ingest(zp, db_path, work_order=wo, raw_archive_dir=arch, quarantine_dir=qdir)
    assert res["ok"] is True and res["status"] == "ingested" and res["exit_code"] == 0
    assert db_path.exists()
    bdir = arch / "b_test" / "run_test_0001"
    assert (bdir / "bundle_manifest.json").is_file()
    assert (bdir / "calls_ledger.jsonl").is_file()
    assert (bdir / "work_order.json").is_file()
    assert (bdir / "archive_meta.json").is_file()
    raw_files = list((bdir / "raw").glob("*.json"))
    assert len(raw_files) == 1
    assert raw_files[0].read_bytes() == raw_real  # 原始字节逐字节保留

    import sqlite3

    conn = sqlite3.connect(str(db_path))
    assert conn.execute("SELECT COUNT(*) FROM st_unified_apps").fetchone()[0] == 1
    assert conn.execute("SELECT coverage_status FROM st_publisher_coverage WHERE seed_key='magmatic_602663'").fetchone()[0] == "complete"
    conn.close()


@pytest.mark.parametrize(
    "case_id,expected_kw",
    [
        ("traversal", "unsafe path"),
        ("nested_traversal", "unsafe path"),
        ("leading_slash", "unsafe path"),
        ("backslash", "unsafe path"),
        ("drive_letter", "unsafe path"),
        ("bad_ext_exe", "extension not in whitelist"),
        ("bad_ext_csv", "extension not in whitelist"),
        ("symlink", "symlink"),
        ("oversize_single_10mb", "exceeds 10 MB"),
        ("oversize_total_100mb", "exceeds 100 MB"),
        ("zip_ratio_50", "compression ratio"),
    ],
)
def test_verifier_rejects_zip_bombs_traversal_symlink_extensions(tmp_path: Path, case_id: str, expected_kw: str):
    # 先准备一个完全合规的基础包，再针对性注入坏项（对超体积项直接新建极简包）
    if case_id == "oversize_single_10mb":
        zp = tmp_path / f"{case_id}.zip"
        entries = {
            "big.json": b"A" * (10 * 1024 * 1024 + 1024),
        }
        write_zip(zp, entries, compress_type=zipfile.ZIP_STORED)
    elif case_id == "oversize_total_100mb":
        zp = tmp_path / f"{case_id}.zip"
        # 11 个 9.5 MiB 文件，单文件均 <10 MiB 且 STORE 不触发压缩比，专门命中 >100 MiB 总量
        chunk = b"B" * int(9.5 * 1024 * 1024)
        with zipfile.ZipFile(zp, "w", compression=zipfile.ZIP_STORED) as zf:
            for i in range(11):
                zf.writestr(f"part_{i:02d}.txt", chunk)
    elif case_id == "zip_ratio_50":
        zp = tmp_path / f"{case_id}.zip"
        write_zip(zp, {"bomb.json": b" " * (2 * 1024 * 1024)})
    elif case_id == "backslash":
        # Python 3.15 zipfile 会把 filename 里的反斜杠规范化成 '/'（原文存于 orig_filename）；
        # 构造完整合规包 + 一个占位条目，再对本地头与中央目录原始字节做等长替换写入 0x5C
        zp_clean = tmp_path / "backslash_clean_base.zip"
        make_bundle(
            zp_clean,
            [{"tool_name": "sensortower-get-app-performance-metrics", "params": {"metric": "revenue"}, "raw_bytes": probe_bytes("s4_e16b_pub_rev_magmatic")}],
            run_id="run_backslash_base",
        )
        with zipfile.ZipFile(zp_clean, "a", compression=zipfile.ZIP_DEFLATED) as zf:
            zf.writestr("raw/evil2.json", b"{}")
        raw_zip_b = zp_clean.read_bytes()
        needle = b"raw/evil2.json"
        repl = b"raw" + bytes([0x5C]) + b"evil2.json"
        assert len(needle) == len(repl) == 14
        assert raw_zip_b.count(needle) == 2
        zp = tmp_path / f"{case_id}.zip"
        zp.write_bytes(raw_zip_b.replace(needle, repl))
    else:
        zp = tmp_path / f"{case_id}.zip"
        calls = [{"tool_name": "sensortower-get-app-performance-metrics", "params": {"metric": "revenue", "unified_app_ids": ["62997510bafac62d04f854a3"]}, "raw_bytes": probe_bytes("s4_e16b_pub_rev_magmatic")}]
        extra_infos = None

        def hook(entries, manifest):
            if case_id == "traversal":
                entries["../evil.json"] = b"{}"
            elif case_id == "nested_traversal":
                entries["raw/../../evil.json"] = b"{}"
            elif case_id == "leading_slash":
                entries["/evil.json"] = b"{}"
            elif case_id == "backslash":
                entries["raw\\evil.json"] = b"{}"
            elif case_id == "drive_letter":
                entries["C:/evil.json"] = b"{}"
            elif case_id == "bad_ext_exe":
                entries["raw/tool.exe"] = b"MZ"
            elif case_id == "bad_ext_csv":
                entries["raw/export.csv"] = b"a,b\n"

        if case_id == "symlink":
            zi = zipfile.ZipInfo("raw/link.json")
            zi.create_system = 3
            zi.external_attr = (stat.S_IFLNK | 0o777) << 16
            extra_infos = [(zi, b'{"target": "x"}')]
        elif case_id == "backslash":
            # zipfile.writestr 字符串入参会把反斜杠规范化掉；直接写 ZipInfo.filename 保留真实 0x5C
            zi_bs = zipfile.ZipInfo("raw_tmp.json")
            zi_bs.filename = "raw\\evil.json"
            extra_infos = [(zi_bs, b"{}")]
        use_hook = case_id not in ("symlink", "backslash")
        make_bundle(zp, calls, run_id=f"run_{case_id}", extra_infos=extra_infos, hook=hook if use_hook else None)

    original_bytes = zp.read_bytes()
    qdir = tmp_path / "quarantine"
    vr = verifier.verify_bundle(zp, quarantine_dir=qdir)
    assert vr.ok is False
    assert any(expected_kw in r for r in vr.reasons), f"{case_id}: expected '{expected_kw}' in {vr.reasons}"
    # 整包移入 quarantine/ 且原位置不再留存，绝不静默删除
    assert not zp.exists(), f"{case_id}: original zip should be moved to quarantine"
    qpath = Path(vr.quarantine_path)
    assert qpath.is_file() and qpath.parent == qdir
    assert qpath.read_bytes() == original_bytes

    # 经 verify_and_ingest 走一遍：SQLite 文件绝不创建（零写入）
    db_path = tmp_path / f"{case_id}.sqlite"
    zp2 = tmp_path / f"{case_id}_again.zip"
    zp2.write_bytes(original_bytes)
    res = ingest.verify_and_ingest(zp2, db_path, raw_archive_dir=tmp_path / f"arch_{case_id}", quarantine_dir=qdir)
    assert res["ok"] is False and res["status"] == "quarantined" and res["exit_code"] == 2
    assert res["sqlite_written"] is False
    assert not db_path.exists(), f"{case_id}: SQLite must have zero writes (file not even created)"


def _rebuild_zip_consistent(
    src_zip: Path,
    dst_zip: Path,
    *,
    replace: dict[str, bytes] | None = None,
    add: dict[str, bytes] | None = None,
    remove: set[str] | None = None,
    sync_manifest_for: set[str] | None = None,
    sync_ledger_for: set[str] | None = None,
    hook=None,
) -> Path:
    """重建 zip；可选择性同步 manifest/ledger 哈希以隔离单一校验层做精确测试。"""
    with zipfile.ZipFile(src_zip, "r") as zf:
        entries = {zi.filename: zf.read(zi) for zi in zf.infolist() if not zi.is_dir()}
    for k in remove or set():
        entries.pop(k, None)
    entries.update(replace or {})
    entries.update(add or {})

    manifest = json.loads(entries[C.MANIFEST_FILENAME].decode("utf-8"))
    ledger_rows = [json.loads(line) for line in entries[C.LEDGER_FILENAME].decode("utf-8").splitlines() if line.strip()]

    sync_m = sync_manifest_for if sync_manifest_for is not None else set(replace or {}) | set(add or {})
    sync_l = sync_ledger_for if sync_ledger_for is not None else set(replace or {}) | set(add or {})

    for f in list(manifest["files"]):
        rel = f["relpath"]
        if rel in entries and rel in sync_m:
            f["bytes"] = len(entries[rel])
            f["sha256"] = verifier.sha256_bytes(entries[rel])
    existing_m_rels = {f["relpath"] for f in manifest["files"]}
    for rel in add or {}:
        if rel not in existing_m_rels:
            manifest["files"].append({"relpath": rel, "bytes": len(entries[rel]), "sha256": verifier.sha256_bytes(entries[rel]), "call_seq": None, "capture_mode": "harness_spillover_copied"})
    manifest["files"] = [f for f in manifest["files"] if f["relpath"] in entries or f["relpath"] not in (remove or set())]

    for r in ledger_rows:
        rel = r.get("raw_relpath")
        if rel in entries and rel in sync_l:
            r["raw_bytes"] = len(entries[rel])
            r["raw_sha256"] = verifier.sha256_bytes(entries[rel])

    entries[C.LEDGER_FILENAME] = ("\n".join(json.dumps(r, ensure_ascii=False) for r in ledger_rows) + ("\n" if ledger_rows else "")).encode("utf-8")
    # manifest 中 ledger 条目哈希总是同步（ledger 改动若需测试旧哈希由调用方专门测）
    for f in manifest["files"]:
        if f["relpath"] == C.LEDGER_FILENAME:
            f["bytes"] = len(entries[C.LEDGER_FILENAME])
            f["sha256"] = verifier.sha256_bytes(entries[C.LEDGER_FILENAME])

    entries[C.MANIFEST_FILENAME] = json.dumps(manifest, ensure_ascii=False, indent=2).encode("utf-8")
    if hook:
        hook(entries, manifest)
    return write_zip(dst_zip, entries)


def test_verifier_manifest_ledger_callseq_1to1_and_hashes(tmp_path: Path):
    calls = [
        {"tool_name": "sensortower-get-app-performance-metrics", "params": {"metric": "revenue"}, "raw_bytes": probe_bytes("s4_a1_rev_unified"), "entity_key": "a1"},
        {"tool_name": "sensortower-get-app-performance-metrics", "params": {"metric": "revenue"}, "raw_bytes": probe_bytes("s4_a3_rev_ios"), "entity_key": "a3"},
    ]
    base_zp, _ = make_bundle(tmp_path / "base.zip", calls, run_id="run_int_1")
    qdir = tmp_path / "quarantine"

    # 1) manifest 字节不符（同步 ledger 哈希，排除干扰）
    def tamper_manifest_bytes(entries, manifest):
        for f in manifest["files"]:
            if f["relpath"].startswith("raw/"):
                f["bytes"] = int(f["bytes"]) + 1
                break

    zp1, _ = make_bundle(tmp_path / "mbytes.zip", calls, run_id="run_mb", hook=tamper_manifest_bytes)
    vr = verifier.verify_bundle(zp1, quarantine_dir=qdir)
    assert not vr.ok and any("bytes mismatch" in r for r in vr.reasons)

    # 2) call_seq 跳号（0001, 0003）且文件名同步 0003_，manifest/ledger 哈希一致 → 精准命中连续性校验
    entries, manifest = build_zip_entries(calls, run_id="run_gap")
    # 重建一个 call_seq 强制为 1,3 的包（make_bundle 支持 call_seq override）
    calls_gap = [dict(calls[0], call_seq=1), dict(calls[1], call_seq=3)]
    zp_gap, _ = make_bundle(tmp_path / "gap.zip", calls_gap, run_id="run_gap")
    vr_gap = verifier.verify_bundle(zp_gap, quarantine_dir=qdir)
    assert not vr_gap.ok and any("contiguous from 1" in r for r in vr_gap.reasons), vr_gap.reasons

    # 3) call_seq 重号（两行都写 call_seq=1，raw_relpath 保留不同文件）→ 拒绝
    def hook_dup_seq(entries, manifest):
        lines = entries[C.LEDGER_FILENAME].decode("utf-8").splitlines()
        r0 = json.loads(lines[0])
        r1 = json.loads(lines[1])
        r1["call_seq"] = 1
        entries[C.LEDGER_FILENAME] = (json.dumps(r0) + "\n" + json.dumps(r1) + "\n").encode("utf-8")
        for f in manifest["files"]:
            if f["relpath"] == C.LEDGER_FILENAME:
                f["bytes"] = len(entries[C.LEDGER_FILENAME])
                f["sha256"] = verifier.sha256_bytes(entries[C.LEDGER_FILENAME])

    zp_dup, _ = make_bundle(tmp_path / "dupseq.zip", calls, run_id="run_dup", hook=hook_dup_seq)
    vr_dup = verifier.verify_bundle(zp_dup, quarantine_dir=qdir)
    assert not vr_dup.ok and any("contiguous from 1" in r for r in vr_dup.reasons)

    # 4) 两个 call_seq 指向同一 raw 文件（非 1:1）
    def hook_same_raw(entries, manifest):
        lines = [json.loads(x) for x in entries[C.LEDGER_FILENAME].decode("utf-8").splitlines()]
        lines[1]["raw_relpath"] = lines[0]["raw_relpath"]
        lines[1]["raw_bytes"] = lines[0]["raw_bytes"]
        lines[1]["raw_sha256"] = lines[0]["raw_sha256"]
        entries[C.LEDGER_FILENAME] = ("\n".join(json.dumps(x) for x in lines) + "\n").encode("utf-8")
        for f in manifest["files"]:
            if f["relpath"] == C.LEDGER_FILENAME:
                f["bytes"] = len(entries[C.LEDGER_FILENAME])
                f["sha256"] = verifier.sha256_bytes(entries[C.LEDGER_FILENAME])

    zp_same, _ = make_bundle(tmp_path / "sameraw.zip", calls, run_id="run_same", hook=hook_same_raw)
    vr_same = verifier.verify_bundle(zp_same, quarantine_dir=qdir)
    assert not vr_same.ok and any("not 1:1" in r or "not referenced" in r for r in vr_same.reasons), vr_same.reasons

    # 5) zip 多出未列入 manifest 的 raw 文件（即使内容本身合规）→ 拒绝
    zp_extra = tmp_path / "extra.zip"
    make_bundle(zp_extra, calls, run_id="run_extra")
    with zipfile.ZipFile(zp_extra, "a", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("raw/0009_P0_pubapps_extra.json", b'{"meta":{"count":0},"data":[]}')
    vr_extra = verifier.verify_bundle(zp_extra, quarantine_dir=qdir)
    assert not vr_extra.ok and any("not listed in manifest" in r for r in vr_extra.reasons), vr_extra.reasons

    # 6) 孤儿 raw 文件但列入 manifest（manifest 哈希都合法，只是 ledger 未引用）→ 拒绝
    zp_orphan = tmp_path / "orphan.zip"
    make_bundle(zp_orphan, calls, run_id="run_orphan")
    new_raw = b'{"meta":{"count":0},"data":[]}'
    zp_orphan2 = _rebuild_zip_consistent(
        zp_orphan,
        tmp_path / "orphan2.zip",
        add={"raw/0009_P0_pubapps_orphan.json": new_raw},
        sync_manifest_for={"raw/0009_P0_pubapps_orphan.json"},
        sync_ledger_for=set(),
    )
    vr_orphan = verifier.verify_bundle(zp_orphan2, quarantine_dir=qdir)
    assert not vr_orphan.ok and any("not referenced by any ledger row" in r for r in vr_orphan.reasons), vr_orphan.reasons


def test_verifier_tool_whitelist_and_top_apps_explicit_auth(tmp_path: Path):
    qdir = tmp_path / "quarantine"
    raw = probe_bytes("s4_a1_rev_unified")

    # 禁用工具直接进 ledger → 拒收（即使在 allowed_tools 里塞入也被 FORBIDDEN_TOOLS 拦）
    bad_calls = [{"tool_name": "sensortower-get-unified-app-details", "params": {}, "raw_bytes": raw}]
    zp_bad, _ = make_bundle(tmp_path / "forbidden_tool.zip", bad_calls, run_id="run_ft")
    wo_allow_bad = make_work_order("b_test", "run_ft", [], allowed_tools=list(C.CORE_ALLOWED_TOOLS) + ["sensortower-get-unified-app-details"])
    vr = verifier.verify_bundle(zp_bad, work_order=wo_allow_bad, quarantine_dir=qdir)
    assert not vr.ok and any("forbidden tool" in r or "whitelist" in r for r in vr.reasons), vr.reasons

    # top-apps 未在工单显式授权 → 拒；显式授权进 allowed_tools → 通过
    top_raw = json.dumps({"data": [{"unified_app_id": "62997510bafac62d04f854a3", "name": "GH"}]}).encode("utf-8")
    zp_top, _ = make_bundle(
        tmp_path / "topapps.zip",
        [{"tool_name": C.TOP_APPS_TOOL, "params": {"metric": "revenue"}, "raw_bytes": top_raw}],
        run_id="run_top",
        stage="P0",
    )
    vr_unauth = verifier.verify_bundle(zp_top, quarantine_dir=qdir)
    assert not vr_unauth.ok and any("not in allowed_tools" in r for r in vr_unauth.reasons), vr_unauth.reasons

    # 重建同内容（上一调用失败已移入 quarantine，换 run_id 或重新生成）
    zp_top2, _ = make_bundle(
        tmp_path / "topapps2.zip",
        [{"tool_name": C.TOP_APPS_TOOL, "params": {"metric": "revenue"}, "raw_bytes": top_raw}],
        run_id="run_top2",
        stage="P0",
    )
    wo_top = make_work_order("b_test", "run_top2", [], allowed_tools=list(C.CORE_ALLOWED_TOOLS) + [C.TOP_APPS_TOOL])
    vr_auth = verifier.verify_bundle(zp_top2, work_order=wo_top, quarantine_dir=qdir)
    assert vr_auth.ok is True, vr_auth.reasons


@pytest.mark.parametrize(
    "leak_text",
    [
        "Authorization: Bearer tok_live_123456",
        "note with Bearer abcdef123456789",
        "Cookie: session=deadbeef",
        "api_key = sk-test-abcdef123456",
    ],
)
def test_verifier_credential_scan_rejects_even_with_valid_hashes(tmp_path: Path, leak_text: str):
    calls = [{"tool_name": "sensortower-get-app-performance-metrics", "params": {"metric": "revenue"}, "raw_bytes": probe_bytes("s4_e16b_pub_rev_magmatic"), "entity_key": "e16b"}]
    base_zp, _ = make_bundle(tmp_path / "clean_c.zip", calls, run_id="run_cred_clean")
    # 修改 ok payload 内附加字段（含凭据特征）并同步所有 SHA → 专门验证凭据正则层独立生效
    clean_payload = json.loads(probe_bytes("s4_e16b_pub_rev_magmatic").decode("utf-8"))
    clean_payload["note"] = leak_text
    target_rel = None
    with zipfile.ZipFile(base_zp) as zf:
        for n in zf.namelist():
            if n.startswith("raw/"):
                target_rel = n
    dirty_b = json.dumps(clean_payload).encode("utf-8")
    dirty_zip = _rebuild_zip_consistent(base_zp, tmp_path / "dirty_cred.zip", replace={target_rel: dirty_b})
    vr = verifier.verify_bundle(dirty_zip, quarantine_dir=tmp_path / "quarantine")
    assert not vr.ok and any("credential leak pattern" in r for r in vr.reasons), vr.reasons


# ---------------------------------------------------------------------------
# 3. 失败注入 #9：合成手抄污染拦截（本机 verify-bundle 层）
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "fixture_name,expected_fragment",
    [
        ("dirty_prefix_string_null.json", "stringified null"),
        ("dirty_missing_top_key.json", "missing top-level keys"),
        ("dirty_echo_app_id_mismatch.json", "echo app_id mismatch"),
    ],
)
def test_failure_9_dirty_json_rejected_by_verify_and_zero_sqlite_writes(tmp_path: Path, fixture_name: str, expected_fragment: str):
    dirty_b = (SYN / fixture_name).read_bytes()
    dirty_obj = json.loads(dirty_b.decode("utf-8"))
    params = {"app_id": 1623318294, "country": "US"}

    # 第一层：纯校验函数直接拒收
    inline_errs = verifier.validate_inline_payload(dirty_obj, "sensortower-get-sub-app-details", params)
    assert inline_errs and any(expected_fragment in e for e in inline_errs), inline_errs

    # 构造哈希/manifest/台账全部合规的 zip，只携带脏 JSON（证明是内容强校验拦截而非哈希拦截）
    batch_id = "b_f9"
    run_id = f"run_f9_{fixture_name[:8]}"
    calls = [
        {
            "tool_name": "sensortower-get-sub-app-details",
            "params": params,
            "raw_bytes": dirty_b,
            "task_key": "t_detail_1",
        }
    ]
    zp, _ = make_bundle(tmp_path / f"inbox_{fixture_name}", calls, batch_id=batch_id, run_id=run_id, stage="P1")
    tasks = [
        {
            "task_key": "t_detail_1",
            "tool": "sensortower-get-sub-app-details",
            "mode": "single_call",
            "params": params,
            "context": {"unified_app_id": REFS["unified_ids"]["gossip_harbor"], "sub_canonical_country": "US"},
        }
    ]
    wo = make_work_order(batch_id, run_id, tasks, stage="P1")

    # 先入库一个干净包作为已有 SQLite 库，记录文件 SHA-256，验证坏包到达后 SQLite 字节零变化
    clean_db = tmp_path / "st_rvd.sqlite"
    clean_raw = probe_bytes("s1_02_ios_gh")
    clean_zp, _ = make_bundle(
        tmp_path / "clean_seed.zip",
        [{"tool_name": "sensortower-get-sub-app-details", "params": params, "raw_bytes": clean_raw, "task_key": "t_clean"}],
        batch_id="b_seed",
        run_id="run_seed_clean",
        stage="P1",
    )
    clean_wo = make_work_order(
        "b_seed",
        "run_seed_clean",
        [{"task_key": "t_clean", "tool": "sensortower-get-sub-app-details", "mode": "single_call", "params": params, "context": {"unified_app_id": REFS["unified_ids"]["gossip_harbor"], "sub_canonical_country": "US"}}],
        stage="P1",
    )
    seed_res = ingest.verify_and_ingest(clean_zp, clean_db, work_order=clean_wo, raw_archive_dir=tmp_path / "raw_archive", quarantine_dir=tmp_path / "quarantine")
    assert seed_res["ok"] is True

    before_sha = file_sha256(clean_db)
    arch_before = sorted(str(p.relative_to(tmp_path / "raw_archive")) for p in (tmp_path / "raw_archive").rglob("*"))

    vr = verifier.verify_bundle(zp, work_order=wo, quarantine_dir=tmp_path / "quarantine_f9_pure")
    assert vr.ok is False and any(expected_fragment in r for r in vr.reasons), vr.reasons

    # verify_and_ingest 端到端：非零状态、入隔离、SQLite 零写入、raw_archive 零新增
    zp2, _ = make_bundle(tmp_path / f"inbox2_{fixture_name}.zip", calls, batch_id=batch_id, run_id=run_id, stage="P1")
    res = ingest.verify_and_ingest(
        zp2,
        clean_db,
        work_order=wo,
        raw_archive_dir=tmp_path / "raw_archive",
        quarantine_dir=tmp_path / "quarantine",
    )
    assert res["ok"] is False and res["exit_code"] == 2 and res["sqlite_written"] is False
    assert Path(res["quarantine_path"]).is_file()
    assert not zp2.exists()
    assert file_sha256(clean_db) == before_sha, "SQLite file bytes changed after rejected bundle!"
    arch_after = sorted(str(p.relative_to(tmp_path / "raw_archive")) for p in (tmp_path / "raw_archive").rglob("*"))
    assert arch_after == arch_before, "raw_archive changed after rejected bundle!"

    # 补充 country 回显不符（第四变体）
    d_country = json.loads(clean_raw.decode("utf-8"))
    d_country["country"] = "GB"
    errs_c = verifier.validate_inline_payload(d_country, "sensortower-get-sub-app-details", params)
    assert any("echo country mismatch" in e for e in errs_c), errs_c


# ---------------------------------------------------------------------------
# 4. 失败注入 #10：篡改 / 路径穿越 / 软链接 / 凭据注入（CLI 退出码非 0 + 隔离 + SQLite 零写入）
# ---------------------------------------------------------------------------


def test_failure_10_tamper_traversal_symlink_credential_cli_and_db_untouched(tmp_path: Path):
    env = dict(os.environ)
    env["PYTHONPATH"] = str(SRC_DIR) + (os.pathsep + env["PYTHONPATH"] if env.get("PYTHONPATH") else "")
    env["PYTHONDONTWRITEBYTECODE"] = "1"
    env["PYTHONIOENCODING"] = "utf-8"

    qdir = tmp_path / "quarantine"
    arch = tmp_path / "raw_archive"
    db_path = tmp_path / "db" / "st_rvd.sqlite"

    # 预置一份已入库数据库，记录其字节 SHA-256 与所有表内容
    pid = REFS["publisher_ids"]["magmatic_602663"]
    seed_zp, _ = make_bundle(
        tmp_path / "seed.zip",
        [{"tool_name": "sensortower-get-publisher-apps", "params": {"publisher_id": pid, "sort_by": "downloads", "limit": 200, "offset": 0}, "raw_bytes": probe_bytes("s3_15_magmatic_602663"), "task_key": "t0"}],
        batch_id="b_f10",
        run_id="run_f10_seed",
        stage="P0",
    )
    seed_wo = make_work_order(
        "b_f10",
        "run_f10_seed",
        [{"task_key": "t0", "tool": "sensortower-get-publisher-apps", "mode": "paginate_publisher_apps", "params": {"publisher_id": pid, "sort_by": "downloads", "limit": 200, "offset": 0}, "context": {"seed_key": "seed_mag"}}],
        stage="P0",
    )
    sres = ingest.verify_and_ingest(seed_zp, db_path, work_order=seed_wo, raw_archive_dir=arch, quarantine_dir=qdir)
    assert sres["ok"] is True
    db_sha_before = file_sha256(db_path)
    tables_before = ingest.dump_all_tables(db_path)
    arch_before = sorted(str(p.relative_to(arch)) for p in arch.rglob("*"))

    # 构造 4 个攻击包
    base_calls = [
        {
            "tool_name": "sensortower-get-publisher-apps",
            "params": {"publisher_id": pid, "sort_by": "downloads", "limit": 200, "offset": 0},
            "raw_bytes": probe_bytes("s3_15_magmatic_602663"),
            "task_key": "t0",
        }
    ]
    bad_specs: list[tuple[str, Path]] = []

    # A. 篡改 1 字节（等长替换一个字符，manifest/ledger 哈希均不同步 → SHA-256 硬拦）
    zp_tamper_clean, _ = make_bundle(tmp_path / "clean_t.zip", base_calls, batch_id="b_f10", run_id="run_f10_tamper", stage="P0")
    with zipfile.ZipFile(zp_tamper_clean) as zf:
        raw_rel = [n for n in zf.namelist() if n.startswith("raw/")][0]
        orig_raw = zf.read(raw_rel)
    # 找第一个字母数字位置翻转 1 字节（等长）
    b_arr = bytearray(orig_raw)
    flip_idx = next(i for i, b in enumerate(b_arr) if 65 <= b <= 90)
    b_arr[flip_idx] = ord("Z") if b_arr[flip_idx] != ord("Z") else ord("Y")
    assert sum(1 for x, y in zip(orig_raw, bytes(b_arr)) if x != y) == 1
    assert len(b_arr) == len(orig_raw)
    zp_tamper = _rebuild_zip_consistent(
        zp_tamper_clean,
        tmp_path / "inbox_tamper.zip",
        replace={raw_rel: bytes(b_arr)},
        sync_manifest_for=set(),
        sync_ledger_for=set(),
    )
    bad_specs.append(("tamper", zp_tamper))

    # A2. 攻击者同步 manifest 但漏改 ledger raw_sha256 → ledger 交叉校验硬拦
    zp_tamper_monly = _rebuild_zip_consistent(
        zp_tamper_clean,
        tmp_path / "inbox_tamper_monly.zip",
        replace={raw_rel: bytes(b_arr)},
        sync_manifest_for={raw_rel},
        sync_ledger_for=set(),
    )
    # 注意 _rebuild_zip_consistent 默认会同步 manifest 里 ledger 条目自身哈希，但不会改 ledger 行内 raw_sha256（sync_ledger_for=set()）
    vr_monly = verifier.verify_bundle(zp_tamper_monly, quarantine_dir=tmp_path / "q_monly")
    assert not vr_monly.ok and any("ledger raw_sha256 mismatch" in r for r in vr_monly.reasons), vr_monly.reasons

    # B. 路径穿越 ../evil.json
    zp_trav, _ = make_bundle(tmp_path / "inbox_trav.zip", base_calls, batch_id="b_f10", run_id="run_f10_trav", stage="P0")
    with zipfile.ZipFile(zp_trav, "a", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("../evil.json", b'{"pwned": true}')
    bad_specs.append(("traversal", zp_trav))

    # C. 软链接 symlink
    zp_sym, _ = make_bundle(tmp_path / "inbox_sym.zip", base_calls, batch_id="b_f10", run_id="run_f10_sym", stage="P0")
    with zipfile.ZipFile(zp_sym, "a", compression=zipfile.ZIP_DEFLATED) as zf:
        zi = zipfile.ZipInfo("raw/0002_P0_pubapps_evil.json")
        zi.create_system = 3
        zi.external_attr = (stat.S_IFLNK | 0o777) << 16
        zf.writestr(zi, b"../../etc/passwd")
    bad_specs.append(("symlink", zp_sym))

    # D. 凭据注入 Bearer xxx（攻击者连 manifest 与 ledger 哈希都同步伪造 → 仍被凭据正则拦截）
    cred_payload = json.loads(probe_bytes("s3_15_magmatic_602663").decode("utf-8"))
    cred_payload["debug_header"] = "Authorization: Bearer xxx123456789"
    cred_raw_b = json.dumps(cred_payload).encode("utf-8")
    cred_zp = _rebuild_zip_consistent(
        zp_tamper_clean,
        tmp_path / "inbox_cred_raw.zip",
        replace={raw_rel: cred_raw_b},
        sync_manifest_for={raw_rel},
        sync_ledger_for={raw_rel},
    )
    # _rebuild_zip_consistent 更新了 manifest 与 ledger，再生成一份干净命名的收件文件（不同 run_id 用新包更直观）
    zp_cred_clean, _ = make_bundle(
        tmp_path / "cred_clean2.zip",
        [{"tool_name": "sensortower-get-publisher-apps", "params": base_calls[0]["params"], "raw_bytes": cred_raw_b, "task_key": "t0"}],
        batch_id="b_f10",
        run_id="run_f10_cred",
        stage="P0",
    )
    # 直接在生成器里放带 Bearer 的原始字节，manifest 与 ledger 的 SHA/bytes 天然全部一致
    bad_specs.append(("credential", zp_cred_clean))

    for label, bz in bad_specs:
        assert bz.exists(), f"bad zip {label} missing before run"
        # 为每个 run_id 匹配对应 work_order
        with zipfile.ZipFile(bz) as zf:
            mf = json.loads(zf.read(C.MANIFEST_FILENAME).decode("utf-8"))
        run_id = mf["run_id"]
        tasks = [
            {
                "task_key": "t0",
                "tool": "sensortower-get-publisher-apps",
                "mode": "paginate_publisher_apps",
                "params": base_calls[0]["params"],
                "context": {"seed_key": "mag_again"},
            }
        ]
        wo = make_work_order("b_f10", run_id, tasks, stage="P0")
        wo_file = tmp_path / f"wo_{label}.json"
        wo_file.write_text(json.dumps(wo, ensure_ascii=False), encoding="utf-8")

        cmd = [
            sys.executable,
            "-m",
            "st_rvd.verifier",
            "verify-bundle",
            str(bz),
            "--db",
            str(db_path),
            "--raw-archive-dir",
            str(arch),
            "--quarantine-dir",
            str(qdir),
            "--work-order",
            str(wo_file),
        ]
        proc = subprocess.run(cmd, cwd=str(tmp_path), env=env, capture_output=True, text=True, encoding="utf-8")
        print(f"[#10 {label}] CLI exit={proc.returncode} stdout={proc.stdout.strip()[:300]}")
        assert proc.returncode != 0, f"{label}: expected non-zero exit code, got 0; stderr={proc.stderr}"
        assert proc.returncode == 2
        assert not bz.exists(), f"{label}: bad zip should have been moved out of inbox"
        assert (qdir / bz.name).is_file(), f"{label}: quarantined zip not found in {qdir}"

        # SQLite 文件字节零变化、全表内容零变化
        assert file_sha256(db_path) == db_sha_before, f"{label}: SQLite file bytes were written!"
        assert ingest.dump_all_tables(db_path) == tables_before
        # raw_archive 零新增（未验真包严禁进入 raw_archive）
        arch_after = sorted(str(p.relative_to(arch)) for p in arch.rglob("*"))
        assert arch_after == arch_before, f"{label}: raw_archive changed!"

    # 正向对照：CLI 对干净包返回退出码 0
    zp_good, _ = make_bundle(tmp_path / "inbox_good.zip", base_calls, batch_id="b_f10", run_id="run_f10_good", stage="P0")
    wo_good = make_work_order("b_f10", "run_f10_good", [{"task_key": "t0", "tool": "sensortower-get-publisher-apps", "mode": "paginate_publisher_apps", "params": base_calls[0]["params"], "context": {"seed_key": "mag_good"}}], stage="P0")
    wo_good_path = tmp_path / "wo_good.json"
    wo_good_path.write_text(json.dumps(wo_good), encoding="utf-8")
    proc_ok = subprocess.run(
        [
            sys.executable, "-m", "st_rvd.verifier", "verify-bundle", str(zp_good),
            "--db", str(db_path), "--raw-archive-dir", str(arch), "--quarantine-dir", str(qdir),
            "--work-order", str(wo_good_path),
        ],
        cwd=str(tmp_path), env=env, capture_output=True, text=True, encoding="utf-8",
    )
    assert proc_ok.returncode == 0, f"good bundle failed: {proc_ok.stdout} {proc_ok.stderr}"
