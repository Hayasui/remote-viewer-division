"""ST 首期 B1 幂等入库、验包入库编排与 rebuild-db 全量重放。

关键契约：
- 先验包后写库：验包失败整包移入 quarantine/，绝不创建/写入 SQLite，也不写 raw_archive/。
- 同一 run_id：整包 SHA-256 相同幂等跳过（零写入），不同硬拦抛 RunConflictError 并回滚。
- 亲主体优先受控更新：
  - st_unified_apps / st_publisher_app_observations 优先级 (int(queried==row), observed_at_utc, queried_publisher_id)
  - st_sub_apps 优先级 (source_is_native_publisher, observed_at_utc, source_queried_publisher_id)
  - 统一采用确定性 max 优先级合并（与入库先后顺序无关），跨页重复去重不双算。
- 所有 fetch_failed 原样保留入账（st_call_audit 全量追加 + 对应业务表 fetch_failed），不改标 not_requested。
- 所有时间来自原包台账/manifest，入库时间默认取 manifest.packed_at_utc，保证顺序无关与 rebuild 逐位一致。

命令行（B1 自带子命令入口，B2 cli.py 可直接调用同名函数）：
    python -m st_rvd.ingest verify-and-ingest --zip B.zip --db st_rvd.sqlite \
        --raw-archive-dir raw_archive --quarantine-dir quarantine [--work-order wo.json]
    python -m st_rvd.ingest rebuild-db --db st_rvd.sqlite --raw-archive-dir raw_archive
"""

from __future__ import annotations

import csv
import json
import os
import shutil
import sqlite3
import sys
from pathlib import Path
from typing import Any, Iterable

from . import constants as C
from . import parsers, verifier
from .schema_sql import DDL_STATEMENTS, INDEX_STATEMENTS, TABLE_NAMES, TABLE_PRIMARY_KEYS, create_schema, table_columns


class RunConflictError(ValueError):
    """同一 run_id 对应不同整包 SHA-256 的硬拦冲突。"""


class IngestError(RuntimeError):
    pass


# ---------------------------------------------------------------------------
# 连接与基础写入工具
# ---------------------------------------------------------------------------


def _open_db(db: str | Path | sqlite3.Connection, init: bool = True) -> tuple[sqlite3.Connection, bool, Path | None]:
    if isinstance(db, sqlite3.Connection):
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA journal_mode = DELETE")
        if init:
            create_schema(db)
        return db, False, None
    p = Path(db)
    p.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(p), isolation_level=None, timeout=30.0)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode = DELETE")
    conn.execute("PRAGMA synchronous = FULL")
    if init:
        create_schema(conn)
    return conn, True, p


def init_db(db: str | Path | sqlite3.Connection) -> sqlite3.Connection:
    conn, owns, _ = _open_db(db, init=True)
    if owns:
        conn.commit()
    return conn


def _insert_row(conn: sqlite3.Connection, table: str, row: dict[str, Any]) -> None:
    cols = table_columns(conn, table)
    missing = [c for c in cols if c not in row]
    if missing:
        raise IngestError(f"row for {table} missing columns: {missing}")
    values = [row[c] for c in cols]
    placeholders = ", ".join("?" for _ in cols)
    conn.execute(f"INSERT INTO {table} ({', '.join(cols)}) VALUES ({placeholders})", values)


def _update_row(conn: sqlite3.Connection, table: str, row: dict[str, Any], pk_cols: tuple[str, ...]) -> None:
    cols = [c for c in table_columns(conn, table) if c not in pk_cols]
    set_clause = ", ".join(f"{c} = ?" for c in cols)
    where_clause = " AND ".join(f"{c} = ?" for c in pk_cols)
    values = [row[c] for c in cols] + [row[c] for c in pk_cols]
    conn.execute(f"UPDATE {table} SET {set_clause} WHERE {where_clause}", values)


def _fetch_one(conn: sqlite3.Connection, table: str, pk: dict[str, Any]) -> dict[str, Any] | None:
    where = " AND ".join(f"{k} = ?" for k in pk)
    r = conn.execute(f"SELECT * FROM {table} WHERE {where}", list(pk.values())).fetchone()
    return dict(r) if r is not None else None


def _priority_of(mapping: dict[str, Any] | sqlite3.Row | None, keys: tuple[str, ...]) -> tuple:
    if mapping is None:
        return ()
    out = []
    for k in keys:
        v = mapping[k]
        out.append(v if v is not None else 0 if k in ("source_is_native_publisher", "primary_observation_is_native") else "")
    return tuple(out)


def upsert_batch(
    conn: sqlite3.Connection,
    batch_id: str,
    *,
    policy: dict[str, Any] | None = None,
    work_order: dict[str, Any] | None = None,
    manifest: dict[str, Any] | None = None,
    notes: str | None = None,
) -> None:
    merged_policy = dict(C.DEFAULT_POLICY)
    if policy:
        merged_policy.update({k: v for k, v in policy.items() if v is not None})
    wo_policy = (work_order or {}).get("policy") or {}
    merged_policy.update({k: v for k, v in wo_policy.items() if v is not None})

    wo = work_order or {}
    mf = manifest or {}
    created = wo.get("created_at_utc") or mf.get("packed_at_utc") or "1970-01-01T00:00:00Z"
    auth_ref = wo.get("authorization_ref")
    cap = wo.get("authorized_call_cap", merged_policy.get("authorized_call_cap"))
    pver = wo.get("pipeline_version") or C.PIPELINE_VERSION

    conn.execute(
        """
        INSERT INTO st_batches (
            batch_id, created_at_utc, cutoff_date, cum_start_date, recent_start_date,
            recent_enabled, skip_p2_for_post_cutoff, pipeline_version,
            authorization_ref, authorized_call_cap, notes
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(batch_id) DO UPDATE SET
            created_at_utc = MIN(st_batches.created_at_utc, excluded.created_at_utc),
            cutoff_date = excluded.cutoff_date,
            cum_start_date = excluded.cum_start_date,
            recent_start_date = excluded.recent_start_date,
            recent_enabled = excluded.recent_enabled,
            skip_p2_for_post_cutoff = excluded.skip_p2_for_post_cutoff,
            pipeline_version = excluded.pipeline_version,
            authorization_ref = COALESCE(excluded.authorization_ref, st_batches.authorization_ref),
            authorized_call_cap = COALESCE(excluded.authorized_call_cap, st_batches.authorized_call_cap)
        """,
        (
            batch_id,
            created,
            merged_policy.get("cutoff_date", C.CUTOFF_DATE),
            merged_policy.get("cum_start_date", C.CUM_START_DATE),
            merged_policy.get("recent_start_date", C.RECENT_START_DATE),
            int(bool(merged_policy.get("recent_enabled", True))),
            int(bool(merged_policy.get("skip_p2_for_post_cutoff", False))),
            pver,
            auth_ref,
            cap,
            notes,
        ),
    )


def upsert_p1_candidates(
    conn_or_db: sqlite3.Connection | str | Path,
    batch_id: str,
    candidates: Iterable[dict[str, Any]],
    *,
    default_source: str = "ads02_signed_csv",
) -> int:
    conn, owns, _ = _open_db(conn_or_db, init=True)
    cols = table_columns(conn, "st_p1_candidates")
    count = 0
    try:
        for c in candidates:
            row = {k: c.get(k) for k in cols}
            row["batch_id"] = c.get("batch_id") or batch_id
            row["unified_app_id"] = str(c["unified_app_id"])
            row["candidate_source"] = c.get("candidate_source") or default_source
            row["selection_tier"] = c.get("selection_tier") or "must_p1"
            for opt in ("preferred_sub_app_id", "planned_rep_sub_app_id"):
                if row.get(opt) is not None:
                    row[opt] = str(row[opt])
            _insert_or_replace_candidate(conn, row)
            count += 1
        conn.commit()
    finally:
        if owns:
            conn.close()
    return count


def _insert_or_replace_candidate(conn: sqlite3.Connection, row: dict[str, Any]) -> None:
    cols = table_columns(conn, "st_p1_candidates")
    placeholders = ", ".join("?" for _ in cols)
    updates = ", ".join(f"{c} = excluded.{c}" for c in cols if c not in ("batch_id", "unified_app_id"))
    conn.execute(
        f"INSERT INTO st_p1_candidates ({', '.join(cols)}) VALUES ({placeholders}) "
        f"ON CONFLICT(batch_id, unified_app_id) DO UPDATE SET {updates}",
        [row[c] for c in cols],
    )


def ingest_candidates_csv(
    db: sqlite3.Connection | str | Path,
    csv_path: str | Path,
    *,
    batch_id: str | None = None,
    candidate_source: str = "ads02_signed_csv",
) -> int:
    with open(csv_path, "r", encoding="utf-8-sig", newline="") as f:
        rows = list(csv.DictReader(f))
    conn, owns, _ = _open_db(db, init=True)
    try:
        bids = {r.get("batch_id") for r in rows if r.get("batch_id")}
        target_bid = batch_id or (next(iter(bids)) if len(bids) == 1 else None)
        if target_bid is None:
            raise ValueError("batch_id must be given or present and unique in CSV")
        clean_rows = []
        for r in rows:
            clean_rows.append({k: (v if v != "" else None) for k, v in r.items()} | {"candidate_source": r.get("candidate_source") or candidate_source})
        n = upsert_p1_candidates(conn, target_bid, clean_rows, default_source=candidate_source)
        return n
    finally:
        if owns:
            conn.close()


def mark_selected_rep_sub_app(
    conn: sqlite3.Connection,
    batch_id: str,
    unified_app_id: str,
    sub_app_id: str | int,
    os_name: str,
    reason: str,
) -> None:
    conn.execute(
        "UPDATE st_sub_apps SET is_selected_rep_primary = 0 WHERE batch_id = ? AND unified_app_id = ?",
        (batch_id, unified_app_id),
    )
    conn.execute(
        "UPDATE st_sub_apps SET is_selected_rep_primary = 1, rep_selection_reason = ? "
        "WHERE batch_id = ? AND unified_app_id = ? AND os = ? AND sub_app_id = ?",
        (reason, batch_id, unified_app_id, os_name, str(sub_app_id)),
    )


# ---------------------------------------------------------------------------
# 优先级合并 upsert（保证正逆序入库结果逐位一致）
# ---------------------------------------------------------------------------


def _upsert_observation(conn: sqlite3.Connection, row: dict[str, Any]) -> None:
    pk = {"batch_id": row["batch_id"], "queried_publisher_id": row["queried_publisher_id"], "unified_app_id": row["unified_app_id"]}
    ex = _fetch_one(conn, "st_publisher_app_observations", pk)
    if ex is None:
        _insert_row(conn, "st_publisher_app_observations", row)
        return
    in_pri = (row.get("observed_at_utc") or "", row.get("source_call_id") or "")
    ex_pri = (ex.get("observed_at_utc") or "", ex.get("source_call_id") or "")
    if in_pri > ex_pri:
        _update_row(conn, "st_publisher_app_observations", row, ("batch_id", "queried_publisher_id", "unified_app_id"))


def _upsert_sub_app(conn: sqlite3.Connection, row: dict[str, Any]) -> None:
    pk_cols = ("batch_id", "unified_app_id", "os", "sub_app_id")
    pk = {k: row[k] for k in pk_cols}
    ex = _fetch_one(conn, "st_sub_apps", pk)
    if ex is None:
        _insert_row(conn, "st_sub_apps", row)
        return
    in_pri = (
        row.get("source_is_native_publisher") or 0,
        row.get("observed_at_utc") or "",
        row.get("source_queried_publisher_id") or "",
        row.get("source_call_id") or "",
    )
    ex_pri = (
        ex.get("source_is_native_publisher") or 0,
        ex.get("observed_at_utc") or "",
        ex.get("source_queried_publisher_id") or "",
        ex.get("source_call_id") or "",
    )
    if in_pri > ex_pri:
        merged = dict(row)
        merged["is_selected_rep_primary"] = ex["is_selected_rep_primary"]
        merged["rep_selection_reason"] = ex["rep_selection_reason"]
        _update_row(conn, "st_sub_apps", merged, pk_cols)


def _upsert_store_page(conn: sqlite3.Connection, row: dict[str, Any], media_rows: list[dict[str, Any]] | None) -> None:
    pk_cols = ("batch_id", "page_id")
    pk = {k: row[k] for k in pk_cols}
    ex = _fetch_one(conn, "st_store_pages", pk)
    do_write = False
    if ex is None:
        _insert_row(conn, "st_store_pages", row)
        do_write = True
    else:
        in_pri = (row.get("observed_at_utc") or "", row.get("source_call_id") or "")
        ex_pri = (ex.get("observed_at_utc") or "", ex.get("source_call_id") or "")
        if in_pri > ex_pri:
            _update_row(conn, "st_store_pages", row, pk_cols)
            do_write = True
    if do_write and media_rows is not None:
        conn.execute("DELETE FROM st_store_media_assets WHERE batch_id = ? AND page_id = ?", (row["batch_id"], row["page_id"]))
        for m in media_rows:
            _insert_row(conn, "st_store_media_assets", m)


def _upsert_metric(conn: sqlite3.Connection, row: dict[str, Any]) -> None:
    pk_cols = ("batch_id", "unified_app_id", "window_type", "metric_name")
    pk = {k: row[k] for k in pk_cols}
    ex = _fetch_one(conn, "st_app_metrics", pk)
    if ex is None:
        _insert_row(conn, "st_app_metrics", row)
        return
    in_pri = (row.get("observed_at_utc") or "", row.get("source_call_id") or "")
    ex_pri = (ex.get("observed_at_utc") or "", ex.get("source_call_id") or "")
    if in_pri > ex_pri:
        _update_row(conn, "st_app_metrics", row, pk_cols)


def _upsert_unified_from_p0(
    conn: sqlite3.Connection,
    batch_id: str,
    r: dict[str, Any],
    *,
    queried_publisher_id: str,
    observed_at_utc: str | None,
    source_call_id: str | None,
) -> None:
    uid = str(r.get("app_id") if r.get("app_id") is not None else r.get("id"))
    row_pid = None if r.get("publisher_id") is None else str(r.get("publisher_id"))
    is_native = int(queried_publisher_id == row_pid)
    fields = {
        "app_name": r.get("name"),
        "humanized_name": r.get("humanized_name"),
        "primary_row_publisher_id": row_pid,
        "primary_row_publisher_name": r.get("publisher_name"),
        "primary_queried_publisher_id": queried_publisher_id,
        "primary_observation_is_native": is_native,
        "os_primary": r.get("os"),
        "unified_active": int(r["active"]) if isinstance(r.get("active"), bool) else None,
        "unified_canonical_country": r.get("canonical_country"),
        "unified_valid_countries_json": parsers.json_compact(r.get("valid_countries")),
        "unified_release_date_raw": parsers.date_raw_str(r.get("release_date")),
        "unified_release_date": parsers.normalize_date_utc(r.get("release_date")),
        "unified_updated_date_raw": parsers.date_raw_str(r.get("updated_date")),
        "unified_updated_date": parsers.normalize_date_utc(r.get("updated_date")),
        "icon_url_enum": r.get("icon_url"),
        "source_call_id": source_call_id,
    }
    in_pri = (is_native, observed_at_utc or "", queried_publisher_id, source_call_id or "")
    pk_cols = ("batch_id", "unified_app_id")
    ex = _fetch_one(conn, "st_unified_apps", {"batch_id": batch_id, "unified_app_id": uid})
    if ex is None:
        row = {c: None for c in table_columns(conn, "st_unified_apps")}
        row.update(fields)
        row.update(
            {
                "batch_id": batch_id,
                "unified_app_id": uid,
                "window_eligibility": "release_date_unknown",
                "pre_cutoff_activity_flag": 0,
                "sub_app_count_ios": 0,
                "sub_app_count_android": 0,
                "hit_publisher_count": 1,
                "hint_name_has_merge": 0,
                "hint_in_seed_top30": 0,
                "hint_duplicate_name_in_batch": 0,
                "first_observed_at_utc": observed_at_utc,
                "last_observed_at_utc": observed_at_utc,
            }
        )
        _insert_row(conn, "st_unified_apps", row)
        return

    ex_obs_at = ex.get("last_observed_at_utc") or ""
    if ex.get("primary_queried_publisher_id"):
        r_obs = conn.execute(
            "SELECT observed_at_utc FROM st_publisher_app_observations WHERE batch_id=? AND queried_publisher_id=? AND unified_app_id=?",
            (batch_id, ex["primary_queried_publisher_id"], uid),
        ).fetchone()
        if r_obs and r_obs[0]:
            ex_obs_at = r_obs[0]
    ex_pri = (
        ex.get("primary_observation_is_native") or 0,
        ex_obs_at or "",
        ex.get("primary_queried_publisher_id") or "",
        ex.get("source_call_id") or "",
    )
    if in_pri > ex_pri:
        merged = {c: ex[c] for c in table_columns(conn, "st_unified_apps")}
        merged.update(fields)
        _update_row(conn, "st_unified_apps", merged, pk_cols)


def _upsert_coverage(conn: sqlite3.Connection, row: dict[str, Any]) -> None:
    pk_cols = ("batch_id", "seed_key")
    pk = {k: row[k] for k in pk_cols}
    ex = _fetch_one(conn, "st_publisher_coverage", pk)
    if ex is None:
        _insert_row(conn, "st_publisher_coverage", row)
        return
    in_pri = (row.get("observed_at_utc") or "", row.get("source_call_id") or "")
    ex_pri = (ex.get("observed_at_utc") or "", ex.get("source_call_id") or "")
    if in_pri > ex_pri:
        _update_row(conn, "st_publisher_coverage", row, pk_cols)


def recompute_batch_derived(
    conn: sqlite3.Connection,
    batch_id: str,
    *,
    cutoff_date: str | None = None,
    seed_top30_ids: Iterable[str] | None = None,
) -> None:
    """重算跨层派生列、窗位资格（补记 1）、机械提示列与主代表页标记（补记 3）。"""
    if cutoff_date is None:
        r = conn.execute("SELECT cutoff_date FROM st_batches WHERE batch_id = ?", (batch_id,)).fetchone()
        cutoff_date = r[0] if r else C.CUTOFF_DATE
    top30_set = {str(x) for x in (seed_top30_ids or set())}

    # 补 P1 直连但没有 P0 行的产品主表占位
    page_only_apps = conn.execute(
        "SELECT DISTINCT unified_app_id FROM st_store_pages WHERE batch_id=? AND unified_app_id IS NOT NULL "
        "AND unified_app_id NOT IN (SELECT unified_app_id FROM st_unified_apps WHERE batch_id=?)",
        (batch_id, batch_id),
    ).fetchall()
    for r in page_only_apps:
        uid = r[0]
        p = conn.execute(
            "SELECT * FROM st_store_pages WHERE batch_id=? AND unified_app_id=? ORDER BY observed_at_utc, source_call_id LIMIT 1",
            (batch_id, uid),
        ).fetchone()
        row = {c: None for c in table_columns(conn, "st_unified_apps")}
        row.update(
            {
                "batch_id": batch_id,
                "unified_app_id": uid,
                "app_name": p["store_name"],
                "unified_active": p["active"],
                "window_eligibility": "release_date_unknown",
                "pre_cutoff_activity_flag": 0,
                "sub_app_count_ios": 0,
                "sub_app_count_android": 0,
                "hit_publisher_count": 0,
                "hint_name_has_merge": 0,
                "hint_in_seed_top30": 0,
                "hint_duplicate_name_in_batch": 0,
                "source_call_id": p["source_call_id"],
                "first_observed_at_utc": p["observed_at_utc"],
                "last_observed_at_utc": p["observed_at_utc"],
            }
        )
        _insert_row(conn, "st_unified_apps", row)

    dup_names = {
        r[0]
        for r in conn.execute(
            "SELECT app_name FROM st_unified_apps WHERE batch_id=? AND app_name IS NOT NULL GROUP BY app_name HAVING COUNT(*) > 1",
            (batch_id,),
        ).fetchall()
    }

    apps = conn.execute(
        "SELECT batch_id, unified_app_id, app_name, unified_release_date, unified_updated_date, unified_active "
        "FROM st_unified_apps WHERE batch_id=? ORDER BY unified_app_id",
        (batch_id,),
    ).fetchall()

    for a in apps:
        uid = a["unified_app_id"]
        subs = conn.execute(
            "SELECT os, sub_release_date, sub_updated_date FROM st_sub_apps WHERE batch_id=? AND unified_app_id=?",
            (batch_id, uid),
        ).fetchall()
        pages = conn.execute(
            "SELECT release_date_iso, worldwide_release_date_iso, country_release_date_iso, store_removal_date_iso "
            "FROM st_store_pages WHERE batch_id=? AND unified_app_id=?",
            (batch_id, uid),
        ).fetchall()

        release_dates = [a["unified_release_date"]]
        activity_dates = [a["unified_updated_date"]]
        for s in subs:
            release_dates.append(s["sub_release_date"])
            activity_dates.append(s["sub_updated_date"])
        for p in pages:
            release_dates.extend([p["release_date_iso"], p["worldwide_release_date_iso"], p["country_release_date_iso"]])
            activity_dates.append(p["store_removal_date_iso"])

        sub_rds = [s["sub_release_date"] for s in subs]
        w_elig, pre_flag = parsers.compute_window_eligibility(release_dates, activity_dates, sub_rds, cutoff_date)
        valid_r = [d for d in release_dates if d]
        earliest_r = min(valid_r) if valid_r else None
        sub_ios = sum(1 for s in subs if s["os"] == "ios")
        sub_and = sum(1 for s in subs if s["os"] == "android")

        hp = conn.execute(
            "SELECT COUNT(DISTINCT queried_publisher_id) FROM st_publisher_app_observations WHERE batch_id=? AND unified_app_id=?",
            (batch_id, uid),
        ).fetchone()[0]
        obs_bounds = conn.execute(
            "SELECT MIN(observed_at_utc), MAX(observed_at_utc) FROM st_publisher_app_observations WHERE batch_id=? AND unified_app_id=?",
            (batch_id, uid),
        ).fetchone()
        first_obs, last_obs = obs_bounds[0], obs_bounds[1]
        if first_obs is None:
            pob = conn.execute(
                "SELECT MIN(observed_at_utc), MAX(observed_at_utc) FROM st_store_pages WHERE batch_id=? AND unified_app_id=?",
                (batch_id, uid),
            ).fetchone()
            first_obs, last_obs = pob[0], pob[1]

        name_l = (a["app_name"] or "").lower()
        kw_hits = ",".join(kw for kw in C.HINT_KEYWORDS if kw in name_l) or None
        conn.execute(
            """
            UPDATE st_unified_apps SET
                earliest_known_release_date = ?,
                window_eligibility = ?,
                pre_cutoff_activity_flag = ?,
                sub_app_count_ios = ?,
                sub_app_count_android = ?,
                hit_publisher_count = ?,
                hint_name_has_merge = ?,
                hint_keyword_hits = ?,
                hint_in_seed_top30 = ?,
                hint_duplicate_name_in_batch = ?,
                first_observed_at_utc = COALESCE(?, first_observed_at_utc),
                last_observed_at_utc = COALESCE(?, last_observed_at_utc)
            WHERE batch_id = ? AND unified_app_id = ?
            """,
            (
                earliest_r,
                w_elig,
                pre_flag,
                sub_ios,
                sub_and,
                int(hp),
                int("merge" in name_l),
                kw_hits,
                int(uid in top30_set),
                int(a["app_name"] in dup_names),
                first_obs,
                last_obs,
                batch_id,
                uid,
            ),
        )

    # 主代表页标记：每个 unified_app_id 在 st_store_pages 中至多一条 is_primary_rep=1（补记 3 不变量）
    cand_rows = conn.execute(
        "SELECT unified_app_id, planned_rep_sub_app_id, preferred_sub_app_id FROM st_p1_candidates WHERE batch_id=?",
        (batch_id,),
    ).fetchall()
    cand_map = {str(r[0]): (r[1], r[2]) for r in cand_rows}
    page_app_ids = [
        r[0]
        for r in conn.execute(
            "SELECT DISTINCT unified_app_id FROM st_store_pages WHERE batch_id=? AND unified_app_id IS NOT NULL ORDER BY unified_app_id",
            (batch_id,),
        ).fetchall()
    ]
    hit_tier = {
        "hit_us": 5,
        "hit_canonical_fallback": 4,
        "hit_other_valid_fallback": 3,
        "fetch_failed": -1,
    }
    for uid in page_app_ids:
        planned, pref = cand_map.get(uid, (None, None))
        target_sub = str(planned or pref) if (planned or pref) is not None else None
        rows = conn.execute(
            "SELECT page_id, sub_app_id, store_hit_status, observed_at_utc, source_call_id FROM st_store_pages "
            "WHERE batch_id=? AND unified_app_id=?",
            (batch_id, uid),
        ).fetchall()

        def pkey(p: sqlite3.Row) -> tuple:
            sub_match = 1 if (target_sub is not None and str(p["sub_app_id"]) == target_sub) else (0 if target_sub is None else -1)
            return (
                sub_match,
                hit_tier.get(p["store_hit_status"], 0),
                p["observed_at_utc"] or "",
                p["source_call_id"] or "",
                p["page_id"],
            )

        winner = max(rows, key=pkey)
        for p in rows:
            conn.execute(
                "UPDATE st_store_pages SET is_primary_rep = ? WHERE batch_id=? AND page_id=?",
                (1 if p["page_id"] == winner["page_id"] else 0, batch_id, p["page_id"]),
            )


# ---------------------------------------------------------------------------
# 核心：已验包内容的入库（单事务原子提交）
# ---------------------------------------------------------------------------


def _parse_params(raw_params: Any) -> dict[str, Any]:
    if isinstance(raw_params, dict):
        return raw_params
    if isinstance(raw_params, str):
        try:
            v = json.loads(raw_params)
            return v if isinstance(v, dict) else {}
        except Exception:
            return {}
    return {}


def _params_json_str(raw_params: Any) -> str | None:
    if raw_params is None:
        return None
    if isinstance(raw_params, str):
        return raw_params
    return json.dumps(raw_params, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _summary_json_str(val: Any) -> str | None:
    if val is None or isinstance(val, str):
        return val
    return json.dumps(val, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _lookup_sub_app_meta(conn: sqlite3.Connection, batch_id: str, sub_app_id: str) -> sqlite3.Row | None:
    return conn.execute(
        "SELECT unified_app_id, os, sub_canonical_country FROM st_sub_apps "
        "WHERE batch_id=? AND sub_app_id=? ORDER BY sub_app_id, os LIMIT 1",
        (batch_id, sub_app_id),
    ).fetchone()


def _ingest_verified(
    conn: sqlite3.Connection,
    *,
    manifest: dict[str, Any],
    ledger: list[dict[str, Any]],
    raw_bytes_map: dict[str, bytes],
    bundle_sha256: str,
    work_order: dict[str, Any] | None = None,
    batch_policy: dict[str, Any] | None = None,
    seed_top30_ids: Iterable[str] | None = None,
    ingested_at_utc: str | None = None,
) -> dict[str, Any]:
    batch_id = str(manifest["batch_id"])
    run_id = str(manifest["run_id"])

    # 1) run_id 幂等与冲突硬闸（任何写之前）
    existing = conn.execute("SELECT DISTINCT bundle_sha256 FROM st_call_audit WHERE run_id = ?", (run_id,)).fetchall()
    if existing:
        shas = {r[0] for r in existing}
        if shas == {bundle_sha256}:
            return {
                "ok": True,
                "status": "skipped_duplicate_run",
                "batch_id": batch_id,
                "run_id": run_id,
                "bundle_sha256": bundle_sha256,
                "calls_ingested": 0,
            }
        raise RunConflictError(
            f"run_id {run_id} already ingested with bundle_sha256 {sorted(shas)}, got {bundle_sha256}"
        )

    policy = dict(C.DEFAULT_POLICY)
    if batch_policy:
        policy.update(batch_policy)
    if work_order and work_order.get("policy"):
        policy.update(work_order["policy"])
    cutoff_date = policy.get("cutoff_date", C.CUTOFF_DATE)
    ingested_ts = ingested_at_utc or manifest.get("packed_at_utc") or "1970-01-01T00:00:00Z"

    task_by_key: dict[str, dict[str, Any]] = {}
    for t in (work_order or {}).get("tasks") or []:
        if isinstance(t, dict) and t.get("task_key"):
            task_by_key[t["task_key"]] = t

    ledger_sorted = sorted(ledger, key=lambda r: int(r["call_seq"]))

    p0_groups: dict[str, dict[str, Any]] = {}
    detail_calls: list[dict[str, Any]] = []
    metric_calls: list[dict[str, Any]] = []

    try:
        conn.execute("BEGIN IMMEDIATE")
        upsert_batch(
            conn,
            batch_id,
            policy=policy,
            work_order=work_order,
            manifest=manifest,
        )

        for row in ledger_sorted:
            cs = int(row["call_seq"])
            scid = f"{run_id}:{cs:04d}"
            obs_at = row.get("finished_at_utc") or row.get("started_at_utc") or manifest.get("packed_at_utc")
            canon_tool = C.canonical_tool_name(str(row.get("tool_name") or ""))
            params = _parse_params(row.get("params_json"))
            raw_rel = row.get("raw_relpath")
            raw_b = raw_bytes_map.get(raw_rel or "", b"")
            task = task_by_key.get(row.get("task_key"), {})
            ctx = task.get("context") or {}

            outcome = row.get("outcome")
            err_class = row.get("error_class")
            err_msg = row.get("error_message")
            cls_info = None
            if outcome == "error":
                raw_text = parsers.error_text_to_str(raw_b) or (err_msg or "")
                cls_info = parsers.classify_error(raw_text, tool_name=canon_tool, params=params)
                err_class = err_class or cls_info["error_class"]
                if err_msg is None:
                    err_msg = raw_text

            audit_row = {
                "batch_id": batch_id,
                "call_seq": cs,
                "run_id": run_id,
                "task_key": row.get("task_key"),
                "attempt": row.get("attempt"),
                "tool_name": canon_tool or row.get("tool_name"),
                "params_json": _params_json_str(row.get("params_json")),
                "started_at_utc": row.get("started_at_utc"),
                "finished_at_utc": row.get("finished_at_utc"),
                "elapsed_ms": row.get("elapsed_ms"),
                "outcome": outcome,
                "error_class": err_class,
                "error_message": err_msg,
                "raw_relpath": raw_rel,
                "raw_bytes": len(raw_b) if raw_b else row.get("raw_bytes"),
                "raw_sha256": row.get("raw_sha256"),
                "capture_mode": row.get("capture_mode"),
                "summary_counts": _summary_json_str(row.get("summary_counts")),
                "bundle_sha256": bundle_sha256,
                "ingested_at_utc": ingested_ts,
            }
            _insert_row(conn, "st_call_audit", audit_row)

            if canon_tool == "sensortower-get-publisher-apps":
                seed_key = str(ctx.get("seed_key") or params.get("publisher_id") or task.get("task_key") or cs)
                qpid = str(params.get("publisher_id") or ctx.get("queried_publisher_id") or "")
                g = p0_groups.setdefault(
                    seed_key,
                    {
                        "seed_key": seed_key,
                        "queried_publisher_id": qpid,
                        "ctx": ctx,
                        "task": task,
                        "sort_by": params.get("sort_by") or "downloads",
                        "pages": [],
                        "errors": [],
                        "limits": [],
                    },
                )
                if outcome == "ok" and raw_b:
                    pj = json.loads(raw_b.decode("utf-8"))
                    eff_limit = int(params.get("limit") or policy.get("initial_enum_limit") or 100)
                    offset = int(params.get("offset") or 0)
                    g["pages"].append(
                        {
                            "data": pj.get("data") or [],
                            "meta": pj.get("meta") or {},
                            "limit": eff_limit,
                            "offset": offset,
                            "_obs_at": obs_at,
                            "_source_call_id": scid,
                        }
                    )
                    g["limits"].append(eff_limit)
                elif outcome == "error":
                    g["errors"].append({"obs_at": obs_at, "source_call_id": scid, "cls": cls_info, "text": (raw_b.decode('utf-8', errors='replace'))})
            elif canon_tool == "sensortower-get-sub-app-details":
                detail_calls.append({"cs": cs, "scid": scid, "obs_at": obs_at, "outcome": outcome, "params": params, "ctx": ctx, "raw_b": raw_b})
            elif canon_tool == "sensortower-get-app-performance-metrics":
                metric_calls.append({"cs": cs, "scid": scid, "obs_at": obs_at, "outcome": outcome, "params": params, "ctx": ctx, "raw_b": raw_b})
            # search-entities 等其他允许工具只入 st_call_audit（Stage 0 不进 A 名单主表）

        # P0 分组入库
        for seed_key in sorted(p0_groups.keys()):
            g = p0_groups[seed_key]
            qpid = g["queried_publisher_id"]
            ctx = g["ctx"]
            task = g["task"]
            pages = sorted(g["pages"], key=lambda p: (p["offset"], p["_source_call_id"]))
            errors = g["errors"]
            not_enumerable = any(e["cls"] and e["cls"].get("error_class") == "http_404" for e in errors)
            allow_large = bool(ctx.get("allow_large_full_enum", False))
            scope_policy = ctx.get("scope_policy") or "full_enum"
            budget_stopped = manifest.get("stopped_reason") == "budget_cap"

            summ = parsers.summarize_p0_pages(
                pages,
                limit=int(g["limits"][0]) if g["limits"] else int(policy.get("initial_enum_limit", 100)),
                soft_cap_rows=int(policy.get("enum_auto_page_soft_cap_rows", C.DEFAULT_SOFT_PAGE_CAP_ROWS)),
                allow_large_full_enum=allow_large,
                scope_policy=scope_policy,
                queried_publisher_id=qpid,
                not_enumerable=not_enumerable,
                hard_failed=bool(errors),
                budget_stopped=budget_stopped,
                error_note=(errors[0]["text"].strip()[:300] if errors and errors[0]["text"] else None),
            )

            obs_candidates = [p["_obs_at"] for p in pages if p["_obs_at"]] + [e["obs_at"] for e in errors if e["obs_at"]]
            cov_obs_at = max(obs_candidates) if obs_candidates else manifest.get("packed_at_utc")
            cov_scid = pages[0]["_source_call_id"] if pages else (errors[-1]["source_call_id"] if errors else f"{run_id}:0001")

            # 推导 queried_publisher_name：优先 ctx，其次亲主体行 publisher_name
            qname = ctx.get("queried_publisher_name") or task.get("queried_publisher_name")
            if not qname:
                for r in summ["dedup_rows"]:
                    if str(r.get("publisher_id")) == qpid and r.get("publisher_name"):
                        qname = r.get("publisher_name")
                        break

            cov_row = {c: None for c in table_columns(conn, "st_publisher_coverage")}
            cov_row.update(
                {
                    "batch_id": batch_id,
                    "seed_key": seed_key,
                    "seed_name": ctx.get("seed_name") or task.get("seed_name"),
                    "selection_basis": ctx.get("selection_basis") or task.get("selection_basis"),
                    "anchor_app_name": ctx.get("anchor_app_name") or task.get("anchor_app_name"),
                    "anchor_unified_app_id": ctx.get("anchor_unified_app_id") or task.get("anchor_unified_app_id"),
                    "queried_publisher_id": qpid or None,
                    "queried_publisher_name": qname,
                    "source": C.PUB_APPS_SOURCE,
                    "scope_policy": scope_policy,
                    "allow_large_full_enum": int(allow_large),
                    "coverage_status": summ["coverage_status"],
                    "observed_at_utc": cov_obs_at,
                    "meta_count": summ["meta_count"],
                    "rows_fetched": summ["rows_fetched"],
                    "unique_apps_fetched": summ["unique_apps_fetched"],
                    "pages_fetched": summ["pages_fetched"],
                    "non_primary_publisher_rows": summ["non_primary_publisher_rows"],
                    "pagination_drift_flag": summ["pagination_drift_flag"],
                    "source_call_id": cov_scid,
                    "coverage_note": summ["coverage_note"],
                }
            )
            _upsert_coverage(conn, cov_row)

            # 明细观察、子包与主表（按组内首次出现去重，rank_in_query 为 1-based 偏移序号）
            seen_group_ids: set[str] = set()
            for p in pages:
                off = int(p.get("offset") or 0)
                for idx, r in enumerate(p["data"]):
                    uid = str(r.get("app_id") if r.get("app_id") is not None else r.get("id"))
                    if uid in seen_group_ids:
                        continue
                    seen_group_ids.add(uid)
                    row_pid = None if r.get("publisher_id") is None else str(r.get("publisher_id"))
                    is_native = int(qpid == row_pid)
                    rank = off + idx + 1

                    obs_row = {
                        "batch_id": batch_id,
                        "queried_publisher_id": qpid,
                        "unified_app_id": uid,
                        "seed_key": seed_key,
                        "rank_in_query": rank,
                        "sort_by": g["sort_by"],
                        "row_publisher_id": row_pid,
                        "row_publisher_name": r.get("publisher_name"),
                        "row_publisher_ids_json": parsers.json_compact(r.get("publisher_ids")),
                        "is_cross_publisher_row": int(not is_native),
                        "row_active": int(r["active"]) if isinstance(r.get("active"), bool) else None,
                        "row_canonical_country": r.get("canonical_country"),
                        "row_valid_countries_json": parsers.json_compact(r.get("valid_countries")),
                        "row_release_date": parsers.normalize_date_utc(r.get("release_date")),
                        "row_updated_date": parsers.normalize_date_utc(r.get("updated_date")),
                        "enum_30d_downloads": r.get("worldwide_last_30_days_downloads"),
                        "enum_30d_revenue": r.get("worldwide_last_30_days_revenue"),
                        "enum_30d_note": C.ENUM_30D_NOTE,
                        "observed_at_utc": p["_obs_at"],
                        "source_call_id": p["_source_call_id"],
                    }
                    _upsert_observation(conn, obs_row)
                    _upsert_unified_from_p0(
                        conn,
                        batch_id,
                        r,
                        queried_publisher_id=qpid,
                        observed_at_utc=p["_obs_at"],
                        source_call_id=p["_source_call_id"],
                    )

                    for os_key in ("ios_apps", "android_apps"):
                        for s in r.get(os_key) or []:
                            sub_id_val = s.get("app_id") if s.get("app_id") is not None else s.get("id")
                            os_name = s.get("os") or ("ios" if os_key == "ios_apps" else "android")
                            dl_v = s.get("worldwide_last_30_days_downloads")
                            rev_v = s.get("worldwide_last_30_days_revenue")
                            sub_row = {
                                "batch_id": batch_id,
                                "unified_app_id": uid,
                                "os": os_name,
                                "sub_app_id": str(sub_id_val),
                                "sub_app_name": s.get("name"),
                                "sub_humanized_name": s.get("humanized_name"),
                                "sub_publisher_id": None if s.get("publisher_id") is None else str(s.get("publisher_id")),
                                "sub_publisher_name": s.get("publisher_name"),
                                "sub_active": int(s["active"]) if isinstance(s.get("active"), bool) else None,
                                "sub_canonical_country": s.get("canonical_country"),
                                "sub_valid_countries_json": parsers.json_compact(s.get("valid_countries")),
                                "sub_valid_country_count": len(s.get("valid_countries") or []),
                                "sub_release_date_raw": parsers.date_raw_str(s.get("release_date")),
                                "sub_release_date": parsers.normalize_date_utc(s.get("release_date")),
                                "sub_updated_date_raw": parsers.date_raw_str(s.get("updated_date")),
                                "sub_updated_date": parsers.normalize_date_utc(s.get("updated_date")),
                                "sub_enum_30d_downloads": dl_v,
                                "sub_enum_30d_dl_status": parsers.classify_numeric_value(dl_v),
                                "sub_enum_30d_revenue": rev_v,
                                "sub_enum_30d_rev_status": parsers.classify_numeric_value(rev_v),
                                "source_is_native_publisher": is_native,
                                "is_selected_rep_primary": 0,
                                "rep_selection_reason": None,
                                "source_queried_publisher_id": qpid,
                                "observed_at_utc": p["_obs_at"],
                                "source_call_id": p["_source_call_id"],
                            }
                            _upsert_sub_app(conn, sub_row)

        # P1 详情入库（ok 与 fetch_failed 均落 st_store_pages）
        for dc in detail_calls:
            params = dc["params"]
            ctx = dc["ctx"]
            payload = None
            if dc["outcome"] == "ok" and dc["raw_b"]:
                payload = json.loads(dc["raw_b"].decode("utf-8"))
            sub_id_val = params.get("app_id") if params.get("app_id") is not None else (payload.get("app_id") if payload else None)
            if sub_id_val is None:
                continue
            sub_id_str = str(sub_id_val)
            req_country = params.get("country") or (payload.get("country") if payload else None) or "US"
            meta = _lookup_sub_app_meta(conn, batch_id, sub_id_str)
            uid = ctx.get("unified_app_id") or (meta["unified_app_id"] if meta else None)
            if uid is not None:
                uid = str(uid)
            sub_canon = ctx.get("sub_canonical_country") or (meta["sub_canonical_country"] if meta else None)
            os_name = (payload.get("os") if payload else None) or (meta["os"] if meta else None)
            is_prim = int(ctx.get("is_primary_rep", 1))
            if dc["outcome"] == "ok" and payload is not None:
                page_row = parsers.parse_store_page(
                    payload,
                    batch_id=batch_id,
                    requested_country=str(req_country),
                    unified_app_id=uid,
                    sub_canonical_country=sub_canon,
                    is_primary_rep=is_prim,
                    observed_at_utc=dc["obs_at"],
                    source_call_id=dc["scid"],
                )
                media_rows = parsers.parse_store_media(
                    payload,
                    batch_id=batch_id,
                    page_id=page_row["page_id"],
                    unified_app_id=uid,
                    observed_at_utc=dc["obs_at"],
                    source_call_id=dc["scid"],
                )
                _upsert_store_page(conn, page_row, media_rows)
            else:
                page_row = parsers.build_store_fetch_failed_page(
                    batch_id=batch_id,
                    sub_app_id=sub_id_str,
                    requested_country=str(req_country),
                    unified_app_id=uid,
                    os_name=os_name,
                    is_primary_rep=is_prim,
                    observed_at_utc=dc["obs_at"],
                    source_call_id=dc["scid"],
                )
                _upsert_store_page(conn, page_row, [])

        # P2 指标入库（仅 app 级 unified_app_ids；publisher 级合并指标仅入 st_call_audit）
        for mc in metric_calls:
            params = mc["params"]
            ctx = mc["ctx"]
            metric_name = params.get("metric")
            if metric_name not in C.METRIC_NAMES:
                continue
            req_ids = params.get("unified_app_ids") or ctx.get("requested_ids") or []
            if not req_ids and params.get("unified_app_id"):
                req_ids = [params["unified_app_id"]]
            req_ids = [str(x) for x in req_ids]
            if not req_ids:
                continue
            start_d = params.get("start_date") or policy.get("cum_start_date", C.CUM_START_DATE)
            end_d = params.get("end_date") or cutoff_date
            wtype = ctx.get("window_type")
            if wtype not in C.WINDOW_TYPES:
                wtype = "recent_6m" if start_d == policy.get("recent_start_date", C.RECENT_START_DATE) and start_d != C.CUM_START_DATE else "cumulative_2010"
            if mc["outcome"] == "ok" and mc["raw_b"]:
                payload = json.loads(mc["raw_b"].decode("utf-8"))
                mrows = parsers.parse_metrics_response(
                    payload,
                    metric_name=metric_name,
                    requested_ids=req_ids,
                    window_type=wtype,
                    start_date=start_d,
                    end_date=end_d,
                    observed_at_utc=mc["obs_at"],
                    source_call_id=mc["scid"],
                    batch_id=batch_id,
                )
            else:
                mrows = parsers.build_fetch_failed_metric_rows(
                    requested_ids=req_ids,
                    metric_name=metric_name,
                    window_type=wtype,
                    start_date=start_d,
                    end_date=end_d,
                    observed_at_utc=mc["obs_at"],
                    source_call_id=mc["scid"],
                    batch_id=batch_id,
                )
            for m in mrows:
                _upsert_metric(conn, m)

        recompute_batch_derived(conn, batch_id, cutoff_date=cutoff_date, seed_top30_ids=seed_top30_ids)
        conn.execute("COMMIT")
    except Exception:
        conn.execute("ROLLBACK")
        raise

    counts = {t: conn.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0] for t in TABLE_NAMES}
    return {
        "ok": True,
        "status": "ingested",
        "batch_id": batch_id,
        "run_id": run_id,
        "bundle_sha256": bundle_sha256,
        "calls_ingested": len(ledger_sorted),
        "table_counts": counts,
    }


# ---------------------------------------------------------------------------
# 验包→隔离/归档→入库 编排（未验过绝不触碰 SQLite）
# ---------------------------------------------------------------------------


def _archive_verified_bundle(
    contents: dict[str, bytes],
    raw_archive_dir: Path,
    batch_id: str,
    run_id: str,
    bundle_sha256: str,
    manifest: dict[str, Any],
    work_order: dict[str, Any] | None,
) -> Path:
    dest_dir = (raw_archive_dir / batch_id / run_id).resolve()
    raw_root = raw_archive_dir.resolve()
    if not dest_dir.is_relative_to(raw_root):
        raise IngestError(f"archive destination escapes raw_archive_dir: {dest_dir}")

    meta_path = dest_dir / C.ARCHIVE_META_FILENAME
    if meta_path.exists():
        old_meta = json.loads(meta_path.read_text(encoding="utf-8"))
        old_sha = old_meta.get("bundle_sha256")
        if old_sha and old_sha != bundle_sha256:
            raise RunConflictError(f"raw_archive already contains run_id {run_id} with different SHA-256: {old_sha} vs {bundle_sha256}")

    verifier.write_verified_members(contents, dest_dir)
    meta = {
        "batch_id": batch_id,
        "run_id": run_id,
        "bundle_sha256": bundle_sha256,
        "packed_at_utc": manifest.get("packed_at_utc"),
    }
    meta_path.write_text(json.dumps(meta, ensure_ascii=False, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    if work_order is not None:
        (dest_dir / C.WORK_ORDER_FILENAME).write_text(
            json.dumps(work_order, ensure_ascii=False, indent=2, sort_keys=True) + "\n", encoding="utf-8"
        )
    return dest_dir


def _read_verified_members_from_zip(zip_path: Path) -> dict[str, bytes]:
    import zipfile

    out: dict[str, bytes] = {}
    with zipfile.ZipFile(zip_path, "r") as zf:
        for zi in zf.infolist():
            if zi.is_dir() or zi.filename.endswith("/"):
                continue
            out[zi.filename] = zf.read(zi)
    return out


def verify_and_ingest(
    zip_path: str | Path,
    db: str | Path | sqlite3.Connection,
    *,
    work_order: dict[str, Any] | None = None,
    work_order_path: str | Path | None = None,
    raw_archive_dir: str | Path | None = None,
    quarantine_dir: str | Path | None = None,
    batch_policy: dict[str, Any] | None = None,
    seed_top30_ids: Iterable[str] | None = None,
    backup: bool = True,
) -> dict[str, Any]:
    """验包→失败整包隔离且 SQLite 零写入；通过则归档 raw_archive/ 并幂等入库。"""
    if work_order is None and work_order_path is not None:
        work_order = json.loads(Path(work_order_path).read_text(encoding="utf-8"))

    zp = Path(zip_path)
    qdir = Path(quarantine_dir) if quarantine_dir is not None else (zp.resolve().parent / "quarantine")
    vr = verifier.verify_bundle(
        zp,
        work_order=work_order,
        quarantine_dir=qdir,
        move_to_quarantine=True,
    )
    if not vr.ok:
        # 绝不打开/创建 SQLite；整包已被 verify_bundle 移入 quarantine/
        return {
            "ok": False,
            "status": "quarantined",
            "exit_code": 2,
            "bundle_sha256": vr.bundle_sha256,
            "reasons": vr.reasons,
            "quarantine_path": vr.quarantine_path,
            "sqlite_written": False,
        }

    archive_root = Path(raw_archive_dir) if raw_archive_dir is not None else (zp.resolve().parent / "raw_archive")
    mf = vr.manifest or {}
    contents = _read_verified_members_from_zip(zp) if zp.exists() else {}
    if not contents and vr.quarantine_path is None:
        # zp 存在即正常；此处兜底防止路径异常
        raise IngestError(f"zip file disappeared before archiving: {zp}")

    # 先读连接检查幂等/冲突，再归档与写库（冲突时不产生任何写入副作用）
    conn, owns, db_file = _open_db(db, init=True)
    try:
        existing = conn.execute("SELECT DISTINCT bundle_sha256 FROM st_call_audit WHERE run_id = ?", (str(mf["run_id"]),)).fetchall()
        if existing:
            shas = {r[0] for r in existing}
            if shas == {vr.bundle_sha256}:
                return {
                    "ok": True,
                    "status": "skipped_duplicate_run",
                    "exit_code": 0,
                    "batch_id": mf["batch_id"],
                    "run_id": mf["run_id"],
                    "bundle_sha256": vr.bundle_sha256,
                    "archive_dir": str((archive_root / str(mf["batch_id"]) / str(mf["run_id"])).resolve()),
                    "calls_ingested": 0,
                }
            raise RunConflictError(f"run_id {mf['run_id']} conflict with already ingested bundle SHA-256 {sorted(shas)}")

        dest_dir = _archive_verified_bundle(
            contents,
            archive_root,
            str(mf["batch_id"]),
            str(mf["run_id"]),
            vr.bundle_sha256,
            mf,
            work_order,
        )

        if backup and db_file is not None and db_file.exists() and db_file.stat().st_size > 0:
            bak_path = db_file.with_name(db_file.name + f".bak.{mf['run_id']}")
            if not bak_path.exists():
                conn.commit()
                shutil.copy2(str(db_file), str(bak_path))

        raw_bytes_map = {
            k: v for k, v in contents.items() if k.startswith("raw/")
        }
        ledger_sorted = sorted(vr.ledger, key=lambda r: int(r["call_seq"]))
        res = _ingest_verified(
            conn,
            manifest=mf,
            ledger=ledger_sorted,
            raw_bytes_map=raw_bytes_map,
            bundle_sha256=vr.bundle_sha256,
            work_order=work_order,
            batch_policy=batch_policy,
            seed_top30_ids=seed_top30_ids,
        )
        res["exit_code"] = 0
        res["archive_dir"] = str(dest_dir)
        res["sqlite_written"] = res.get("status") == "ingested"
        return res
    finally:
        if owns:
            conn.close()


def _find_archived_bundles(raw_archive_dir: Path) -> list[Path]:
    dirs: list[Path] = []
    for mf_path in sorted(raw_archive_dir.rglob(C.MANIFEST_FILENAME), key=lambda p: str(p)):
        bdir = mf_path.parent
        if (bdir / C.LEDGER_FILENAME).is_file():
            dirs.append(bdir)
    # 按 (batch_id, run_id) 稳定排序，确定性重放
    def key_fn(d: Path) -> tuple[str, str]:
        try:
            mf = json.loads((d / C.MANIFEST_FILENAME).read_text(encoding="utf-8"))
            return (str(mf.get("batch_id")), str(mf.get("run_id")))
        except Exception:
            return (d.parent.name, d.name)

    return sorted(dirs, key=key_fn)


def _load_archived_bundle(bundle_dir: Path) -> tuple[dict[str, Any], list[dict[str, Any]], dict[str, bytes], str, dict[str, Any] | None]:
    mf_bytes = (bundle_dir / C.MANIFEST_FILENAME).read_bytes()
    manifest = json.loads(mf_bytes.decode("utf-8"))
    ledger_text = (bundle_dir / C.LEDGER_FILENAME).read_text(encoding="utf-8")
    ledger = [json.loads(line) for line in ledger_text.splitlines() if line.strip()]

    raw_bytes_map: dict[str, bytes] = {}
    for f in manifest.get("files") or []:
        rel = f["relpath"]
        data = (bundle_dir / Path(*rel.split("/"))).read_bytes()
        if len(data) != f["bytes"] or verifier.sha256_bytes(data) != str(f["sha256"]).lower():
            raise IngestError(f"archived raw file failed integrity check on rebuild: {bundle_dir / rel}")
        raw_bytes_map[rel] = data

    meta_path = bundle_dir / C.ARCHIVE_META_FILENAME
    if meta_path.exists():
        bundle_sha256 = json.loads(meta_path.read_text(encoding="utf-8"))["bundle_sha256"]
    else:
        bundle_sha256 = verifier.sha256_bytes(mf_bytes)

    wo_path = bundle_dir / C.WORK_ORDER_FILENAME
    work_order = json.loads(wo_path.read_text(encoding="utf-8")) if wo_path.exists() else None
    return manifest, ledger, raw_bytes_map, bundle_sha256, work_order


def rebuild_db(
    db: str | Path,
    raw_archive_dir: str | Path,
    *,
    batch_policy: dict[str, Any] | None = None,
    seed_top30_ids: Iterable[str] | None = None,
) -> dict[str, Any]:
    """从 raw_archive/ 全量重放生成全新 SQLite，原子替换目标库文件。"""
    target = Path(db)
    archive_root = Path(raw_archive_dir)
    bundle_dirs = _find_archived_bundles(archive_root)
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp_db = target.with_name(target.name + ".rebuild_tmp")
    if tmp_db.exists():
        tmp_db.unlink()

    conn = sqlite3.connect(str(tmp_db), isolation_level=None, timeout=30.0)
    conn.row_factory = sqlite3.Row
    try:
        conn.execute("PRAGMA journal_mode = DELETE")
        conn.execute("PRAGMA synchronous = FULL")
        create_schema(conn)
        replayed = 0
        for bdir in bundle_dirs:
            mf, ledger, raw_map, bsha, wo = _load_archived_bundle(bdir)
            res = _ingest_verified(
                conn,
                manifest=mf,
                ledger=ledger,
                raw_bytes_map=raw_map,
                bundle_sha256=bsha,
                work_order=wo,
                batch_policy=batch_policy,
                seed_top30_ids=seed_top30_ids,
            )
            if res.get("status") == "ingested":
                replayed += 1
        conn.commit()
    except Exception:
        conn.close()
        if tmp_db.exists():
            tmp_db.unlink()
        raise
    conn.close()
    os.replace(str(tmp_db), str(target))
    return {
        "ok": True,
        "status": "rebuilt",
        "bundles_replayed": replayed,
        "db_path": str(target),
        "table_counts": {t: count_table_rows(target, t) for t in TABLE_NAMES},
    }


def count_table_rows(db_path: str | Path, table: str) -> int:
    conn = sqlite3.connect(str(db_path))
    try:
        return int(conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0])
    finally:
        conn.close()


def dump_all_tables(db: str | Path | sqlite3.Connection) -> dict[str, list[tuple]]:
    """按主键排序导出全部 10 表的行元组，用于跨入库顺序与 rebuild 的逐位一致校验。"""
    owns = False
    if isinstance(db, sqlite3.Connection):
        conn = db
    else:
        conn = sqlite3.connect(str(db))
        owns = True
    try:
        out: dict[str, list[tuple]] = {}
        for t in TABLE_NAMES:
            pk_cols = ", ".join(TABLE_PRIMARY_KEYS[t])
            rows = conn.execute(f"SELECT * FROM {t} ORDER BY {pk_cols}").fetchall()
            out[t] = [tuple(r) for r in rows]
        return out
    finally:
        if owns:
            conn.close()


def main(argv: list[str] | None = None) -> int:
    import argparse

    parser = argparse.ArgumentParser(prog="st_rvd.ingest", description="ST offline idempotent ingest & rebuild-db")
    sub = parser.add_subparsers(dest="command", required=True)

    p_vi = sub.add_parser("verify-and-ingest")
    p_vi.add_argument("--zip", dest="zip_path", required=True)
    p_vi.add_argument("--db", required=True)
    p_vi.add_argument("--raw-archive-dir", default=None)
    p_vi.add_argument("--quarantine-dir", default=None)
    p_vi.add_argument("--work-order", default=None)

    p_rb = sub.add_parser("rebuild-db")
    p_rb.add_argument("--db", required=True)
    p_rb.add_argument("--raw-archive-dir", required=True)

    args = parser.parse_args(argv)
    if args.command == "verify-and-ingest":
        res = verify_and_ingest(
            args.zip_path,
            args.db,
            raw_archive_dir=args.raw_archive_dir,
            quarantine_dir=args.quarantine_dir,
            work_order_path=args.work_order,
        )
        print(json.dumps({k: v for k, v in res.items() if k != "manifest"}, ensure_ascii=False, default=str))
        return 0 if res.get("ok") else 2
    if args.command == "rebuild-db":
        res = rebuild_db(args.db, args.raw_archive_dir)
        print(json.dumps(res, ensure_ascii=False))
        return 0
    return 2


if __name__ == "__main__":
    sys.exit(main())
