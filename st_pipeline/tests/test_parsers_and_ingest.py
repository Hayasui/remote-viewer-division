"""B1 验收测试（二）：解析器、亲主体幂等入库、rebuild-db、金样 G01–G04/G06–G08/G10–G13 与失败注入 #2/#3/#7/#8。"""

from __future__ import annotations

import json
import os
import sqlite3
import subprocess
import sys
from decimal import Decimal
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
SRC_DIR = REPO_ROOT / "st_pipeline" / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from st_rvd import RunConflictError, constants as C, ingest, parsers  # noqa: E402

FIXTURES = Path(__file__).resolve().parent / "fixtures"
SYN = FIXTURES / "synthetic"
REFS = json.loads((FIXTURES / "golden_refs" / "probe_refs.json").read_text(encoding="utf-8"))
PROBE_ROOT = REPO_ROOT / REFS["probe_root_rel"]
PIDS = REFS["publisher_ids"]
UIDS = REFS["unified_ids"]


# ---------------------------------------------------------------------------
# 本地测试辅助（与 test_schema_and_verifier 同构、自包含，不跨测试文件导入）
# ---------------------------------------------------------------------------


def _safe_entity(s: str) -> str:
    return "".join(ch if (ch.isalnum() or ch in "._-") else "_" for ch in str(s))[:48]


def make_bundle(
    zip_path: Path,
    calls: list[dict],
    *,
    batch_id: str = "b_test",
    run_id: str = "run_test_0001",
    stage: str = "P0",
    stopped_reason: str = "completed",
    packed_at_utc: str = "2026-12-28T10:00:00Z",
) -> Path:
    import zipfile
    from st_rvd import verifier

    zip_path.parent.mkdir(parents=True, exist_ok=True)
    entries: dict[str, bytes] = {}
    mfiles: list[dict] = []
    ledger_rows: list[dict] = []
    n_ok = n_err = 0

    for idx, call in enumerate(calls):
        cs = int(call.get("call_seq", idx + 1))
        canon_tool = C.canonical_tool_name(call["tool_name"])
        outcome = call.get("outcome", "ok")
        short_tool = C.TOOL_SHORT_NAMES.get(canon_tool, "tool")
        entity = _safe_entity(call.get("entity_key") or f"e{cs}")

        if outcome == "ok":
            n_ok += 1
            ext = ".json"
            raw_b = call["raw_bytes"] if "raw_bytes" in call else json.dumps(call["payload"], ensure_ascii=False, separators=(",", ":")).encode("utf-8")
            capture_mode = call.get("capture_mode", "harness_spillover_copied")
            err_msg = None
        else:
            n_err += 1
            ext = ".txt"
            raw_b = call["raw_bytes"] if "raw_bytes" in call else str(call.get("error_text", "error")).encode("utf-8")
            capture_mode = call.get("capture_mode", "error_text")
            err_msg = call.get("error_message", raw_b.decode("utf-8", errors="replace"))

        raw_rel = f"raw/{cs:04d}_{stage}_{short_tool}_{entity}{ext}"
        entries[raw_rel] = raw_b
        sha = verifier.sha256_bytes(raw_b)
        mfiles.append({"relpath": raw_rel, "bytes": len(raw_b), "sha256": sha, "call_seq": cs, "capture_mode": capture_mode})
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
                "error_class": call.get("error_class"),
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
    mfiles.append({"relpath": C.LEDGER_FILENAME, "bytes": len(ledger_b), "sha256": verifier.sha256_bytes(ledger_b), "call_seq": None, "capture_mode": "harness_spillover_copied"})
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

    with zipfile.ZipFile(zip_path, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        for name, data in entries.items():
            zf.writestr(name, data)
    return zip_path


def make_work_order(
    batch_id: str,
    run_id: str,
    tasks: list[dict],
    *,
    stage: str = "P0",
    allowed_tools: list[str] | None = None,
    budget_cap_calls: int = 30,
    policy_extra: dict | None = None,
) -> dict:
    policy = dict(C.DEFAULT_POLICY)
    policy["allowed_tools"] = list(allowed_tools or C.CORE_ALLOWED_TOOLS)
    if policy_extra:
        policy.update(policy_extra)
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


def p0_call(raw_b: bytes, qpid: str, seed_key: str, *, task_key: str = "t_p0", limit: int = 200, offset: int = 0, ts: str = "2026-12-28T10:00:00Z") -> tuple[dict, dict]:
    params = {"publisher_id": qpid, "sort_by": "downloads", "limit": limit, "offset": offset}
    call = {
        "tool_name": "sensortower-get-publisher-apps",
        "params": params,
        "raw_bytes": raw_b,
        "task_key": task_key,
        "started_at_utc": ts,
        "finished_at_utc": ts,
        "entity_key": seed_key,
    }
    task = {
        "task_key": task_key,
        "tool": "sensortower-get-publisher-apps",
        "mode": "paginate_publisher_apps",
        "params": params,
        "context": {"seed_key": seed_key, "scope_policy": "full_enum", "allow_large_full_enum": False},
    }
    return call, task


def run_p0_bundle(tmp_path: Path, name: str, raw_b: bytes, qpid: str, seed_key: str, db: Path, *, batch_id: str = "b_p0", ts: str = "2026-12-28T10:00:00Z", run_id: str | None = None) -> dict:
    run_id = run_id or f"run_{name}"
    call, task = p0_call(raw_b, qpid, seed_key, ts=ts)
    zp = make_bundle(tmp_path / f"{name}.zip", [call], batch_id=batch_id, run_id=run_id, stage="P0")
    wo = make_work_order(batch_id, run_id, [task], stage="P0")
    res = ingest.verify_and_ingest(zp, db, work_order=wo, raw_archive_dir=tmp_path / "raw_archive", quarantine_dir=tmp_path / "quarantine")
    assert res["ok"] is True, res
    return res


def detail_call(detail_b: bytes, *, task_key: str, unified_app_id: str, sub_canonical_country: str | None = None, ts: str = "2026-12-28T11:00:00Z") -> tuple[dict, dict]:
    obj = json.loads(detail_b.decode("utf-8"))
    params = {"app_id": obj["app_id"], "country": obj["country"]}
    call = {
        "tool_name": "sensortower-get-sub-app-details",
        "params": params,
        "raw_bytes": detail_b,
        "task_key": task_key,
        "started_at_utc": ts,
        "finished_at_utc": ts,
        "entity_key": f"{obj['app_id']}_{obj['country']}",
    }
    ctx = {"unified_app_id": unified_app_id, "sub_canonical_country": sub_canonical_country}
    task = {
        "task_key": task_key,
        "tool": "sensortower-get-sub-app-details",
        "mode": "sub_app_with_fallback",
        "params": params,
        "context": ctx,
    }
    return call, task


def ingest_details_batch(tmp_path: Path, name: str, items: list[tuple[bytes, str, str | None]], db: Path, *, batch_id: str = "b_p1", run_id: str | None = None) -> dict:
    run_id = run_id or f"run_{name}"
    calls, tasks = [], []
    for i, (raw_b, uid, sub_canon) in enumerate(items):
        tk = f"t_p1_{i:04d}"
        c, t = detail_call(raw_b, task_key=tk, unified_app_id=uid, sub_canonical_country=sub_canon)
        calls.append(c)
        tasks.append(t)
    zp = make_bundle(tmp_path / f"{name}.zip", calls, batch_id=batch_id, run_id=run_id, stage="P1")
    wo = make_work_order(batch_id, run_id, tasks, stage="P1")
    res = ingest.verify_and_ingest(zp, db, work_order=wo, raw_archive_dir=tmp_path / "raw_archive", quarantine_dir=tmp_path / "quarantine")
    assert res["ok"] is True, res
    return res


def probe_bytes(key: str) -> bytes:
    return (PROBE_ROOT / REFS["files"][key]).read_bytes()


def probe_json(key: str) -> dict:
    return json.loads(probe_bytes(key).decode("utf-8"))


def db_connect(path: Path) -> sqlite3.Connection:
    conn = sqlite3.connect(str(path))
    conn.row_factory = sqlite3.Row
    return conn


def canonical_dump_bytes(db_path: Path) -> bytes:
    dumps = ingest.dump_all_tables(db_path)
    return json.dumps(dumps, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")


# ---------------------------------------------------------------------------
# G01 – G04 指标与窗口金样
# ---------------------------------------------------------------------------


def test_g01_s4_revenue_10_baseline_and_sentinel_0_00(tmp_path: Path):
    a1_raw = probe_bytes("s4_a1_rev_unified")
    a1_obj = json.loads(a1_raw.decode("utf-8"))
    baseline = REFS["s4_table_3_1_revenue_baseline"]
    req_ids = [r["unified_app_id"] for r in baseline]

    # 纯解析侧 10/10 绝对差 0.00
    parsed = parsers.parse_metrics_response(
        a1_obj, metric_name="revenue", requested_ids=req_ids, window_type="recent_6m", start_date="2026-06-01", end_date="2026-11-30"
    )
    assert len(parsed) == 10
    by_uid = {r["unified_app_id"]: r for r in parsed}
    for b in baseline:
        r = by_uid[b["unified_app_id"]]
        assert r["value_status"] == "positive_value"
        diff = abs(Decimal(str(r["raw_value"])) - Decimal(b["revenue"]))
        assert diff == Decimal("0.00"), (b["name"], r["raw_value"], b["revenue"], diff)
    s = parsers.check_revenue_sentinel(parsed, strict=True)
    assert s["ok"] is True and s["abs_diff"] == "0.00"
    sentinel_rows = [r for r in parsed if r["unified_app_id"] == UIDS["gossip_harbor"]]
    assert Decimal(str(sentinel_rows[0]["raw_value"])) == Decimal("621898001.17")

    # 经 bundle 验真 + 入库后在 SQLite 中复算 10/10 0.00 与哨兵值
    params = {"metric": "revenue", "unified_app_ids": req_ids, "start_date": "2026-06-01", "end_date": "2026-11-30", "os": "unified", "aggregate": True}
    zp = make_bundle(
        tmp_path / "g01.zip",
        [{"tool_name": "sensortower-get-app-performance-metrics", "params": params, "raw_bytes": a1_raw, "task_key": "t_rev"}],
        batch_id="b_g01",
        run_id="run_g01",
        stage="P2",
    )
    wo = make_work_order("b_g01", "run_g01", [{"task_key": "t_rev", "tool": "sensortower-get-app-performance-metrics", "mode": "single_call", "params": params, "context": {"window_type": "recent_6m", "requested_ids": req_ids}}], stage="P2")
    db = tmp_path / "g01.sqlite"
    res = ingest.verify_and_ingest(zp, db, work_order=wo, raw_archive_dir=tmp_path / "arch", quarantine_dir=tmp_path / "q")
    assert res["ok"] is True

    conn = db_connect(db)
    db_rows = [dict(r) for r in conn.execute("SELECT * FROM st_app_metrics WHERE batch_id='b_g01' AND window_type='recent_6m' AND metric_name='revenue'")]
    assert len(db_rows) == 10
    db_by_uid = {r["unified_app_id"]: r for r in db_rows}
    diffs = [abs(Decimal(str(db_by_uid[b["unified_app_id"]]["raw_value"])) - Decimal(b["revenue"])) for b in baseline]
    assert len(diffs) == 10 and all(d == Decimal("0.00") for d in diffs), diffs
    s_db = parsers.check_revenue_sentinel(db_rows, strict=True)
    assert s_db["ok"] is True and s_db["abs_diff"] == "0.00"
    assert Decimal(str(db_by_uid[UIDS["gossip_harbor"]]["raw_value"])) == Decimal("621898001.17")
    conn.close()


def test_g02_ios_plus_android_equals_unified_5_of_5():
    ios_obj = probe_json("s4_a3_rev_ios")
    and_obj = probe_json("s4_a4_rev_android")
    uni_obj = probe_json("s4_a1_rev_unified")
    ios_map = {r["unified_app_id"]: r["revenue"] for r in ios_obj["data"]}
    and_map = {r["unified_app_id"]: r["revenue"] for r in and_obj["data"]}
    uni_map = {r["unified_app_id"]: r["revenue"] for r in uni_obj["data"]}
    assert len(ios_map) == 5 and len(and_map) == 5
    tol = Decimal("0.000001")  # 1e-6
    matched = 0
    for uid in sorted(ios_map.keys() & and_map.keys()):
        diff = abs((Decimal(str(ios_map[uid])) + Decimal(str(and_map[uid]))) - Decimal(str(uni_map[uid])))
        assert diff < tol, (uid, ios_map[uid], and_map[uid], uni_map[uid], diff)
        matched += 1
    assert matched == 5


def test_g03_partial_month_26day_sum_and_cutoff_date_hard_gate():
    c = REFS["s4_g03_constants"]
    day_obj = probe_json("s4_c9_day_202612")
    month_obj = probe_json("s4_c10_month_202611_202612")
    agg_obj = probe_json("s4_c10b_agg_202611_202612")

    assert len(day_obj["data"]) == c["day_count"] == 26
    dates = [r["date"] for r in day_obj["data"]]
    assert dates == sorted(dates) and dates[0] == "2026-12-01" and dates[-1] == "2026-12-26"

    day_sum = parsers.sum_metric_series(day_obj, "revenue")
    assert day_sum == Decimal(c["day_sum_expected"]) == Decimal("100274930.83")

    dec_month_val = next(r["revenue"] for r in month_obj["data"] if r["date"] == "2026-12-01")
    nov_month_val = next(r["revenue"] for r in month_obj["data"] if r["date"] == "2026-11-01")
    assert Decimal(str(dec_month_val)) == day_sum == Decimal(c["dec_partial_month_expected"])
    assert Decimal(str(nov_month_val)) == Decimal(c["nov_month_expected"])

    assert len(agg_obj["data"]) == 1
    agg_val = Decimal(str(agg_obj["data"][0]["revenue"]))
    assert agg_val == Decimal(c["agg_nov_dec_expected"]) == Decimal("206497806.23")
    assert Decimal(str(nov_month_val)) + Decimal(str(dec_month_val)) == agg_val

    # 残月日期拒绝与 2026-11-30 放行（run_date = 2026-12-28）
    with pytest.raises(ValueError):
        parsers.validate_cutoff_date(c["invalid_cutoff"], c["run_date"])  # 2026-12-31
    assert parsers.validate_cutoff_date(c["valid_cutoff"], c["run_date"]) == "2026-11-30"
    with pytest.raises(ValueError):
        parsers.validate_cutoff_date("2026-11-15", c["run_date"])  # 非月末同样拒


def test_g04_century_post_cutoff_5_and_ids100_83_plus_17(tmp_path: Path):
    g4 = REFS["g04_constants"]
    # ① Century 94 款窗位：5 款 2026-12 新品为 post_cutoff_launch，且补记 1 活动日不并 in_window
    db_p0 = tmp_path / "g04_p0.sqlite"
    run_p0_bundle(tmp_path, "g04_century", probe_bytes("s4_00b_century94"), PIDS["century"], "century", db_p0, batch_id="b_g04")
    conn = db_connect(db_p0)
    assert conn.execute("SELECT COUNT(*) FROM st_unified_apps WHERE batch_id='b_g04'").fetchone()[0] == 94
    post_rows = [dict(r) for r in conn.execute("SELECT * FROM st_unified_apps WHERE batch_id='b_g04' AND window_eligibility='post_cutoff_launch'")]
    assert len(post_rows) == g4["post_cutoff_launch_count_century94"] == 5
    post_ids = {r["unified_app_id"] for r in post_rows}
    assert post_ids == {
        "6b0f683a04a4c585895c7a0f",
        "6b0e4e3e5d284976cf409d46",
        "6affe2f114af1c6ab6a92779",
        "6b2bd58e138f744615b13bcd",
        "6b1397fb21436b6f160ef188",
    }
    for r in post_rows:
        assert r["unified_release_date"] and r["unified_release_date"].startswith("2026-12")
    # 补记 1：无发行日但有截止日前活动的款仍 release_date_unknown 而非 in_window，pre_cutoff_activity_flag=1
    unk_with_act = conn.execute(
        "SELECT COUNT(*) FROM st_unified_apps WHERE batch_id='b_g04' AND window_eligibility='release_date_unknown' AND pre_cutoff_activity_flag=1 AND unified_release_date IS NULL"
    ).fetchone()[0]
    assert unk_with_act > 0
    # R 集合全空（earliest_known_release_date IS NULL）且无 release 证据时必为 release_date_unknown，绝不因活动日入 in_window
    assert conn.execute(
        "SELECT COUNT(*) FROM st_unified_apps WHERE batch_id='b_g04' AND earliest_known_release_date IS NULL AND window_eligibility != 'release_date_unknown'"
    ).fetchone()[0] == 0
    assert conn.execute(
        "SELECT COUNT(*) FROM st_unified_apps WHERE batch_id='b_g04' AND earliest_known_release_date IS NULL AND pre_cutoff_activity_flag=1 AND window_eligibility='in_window'"
    ).fetchone()[0] == 0
    assert conn.execute(
        "SELECT COUNT(*) FROM st_unified_apps WHERE batch_id='b_g04' AND earliest_known_release_date IS NOT NULL AND earliest_known_release_date <= '2026-11-30' AND window_eligibility != 'in_window'"
    ).fetchone()[0] == 0
    three_sum = sum(conn.execute("SELECT COUNT(*) FROM st_unified_apps WHERE batch_id='b_g04' AND window_eligibility=?", (w,)).fetchone()[0] for w in C.WINDOW_ELIGIBILITY_VALUES)
    assert three_sum == 94
    conn.close()

    # ② ids_100 vs 13_D13/14_D14：83 返回（revenue 9 条 explicit_zero）+ 17 no_data_in_window（raw_value=None）
    ids100 = REFS and json.loads(probe_bytes("s4_ids_100").decode("utf-8"))["ids100"]
    assert len(ids100) == len(set(ids100)) == g4["requested_count"] == 100
    calls, tasks = [], []
    for i, (metric_name, key) in enumerate((("downloads", "s4_d13_dl100"), ("revenue", "s4_d14_rev100"))):
        params = {"metric": metric_name, "unified_app_ids": ids100, "start_date": "2010-01-01", "end_date": "2026-11-30", "os": "unified", "aggregate": True}
        tk = f"t_m_{metric_name}"
        calls.append({"tool_name": "sensortower-get-app-performance-metrics", "params": params, "raw_bytes": probe_bytes(key), "task_key": tk})
        tasks.append({"task_key": tk, "tool": "sensortower-get-app-performance-metrics", "mode": "single_call", "params": params, "context": {"window_type": "cumulative_2010", "requested_ids": ids100}})
    zp = make_bundle(tmp_path / "g04_metrics.zip", calls, batch_id="b_g04m", run_id="run_g04m", stage="P2")
    wo = make_work_order("b_g04m", "run_g04m", tasks, stage="P2")
    db_m = tmp_path / "g04_m.sqlite"
    res = ingest.verify_and_ingest(zp, db_m, work_order=wo, raw_archive_dir=tmp_path / "arch_m", quarantine_dir=tmp_path / "q_m")
    assert res["ok"] is True

    conn = db_connect(db_m)
    for metric_name in ("downloads", "revenue"):
        rows = [dict(r) for r in conn.execute("SELECT * FROM st_app_metrics WHERE batch_id='b_g04m' AND window_type='cumulative_2010' AND metric_name=?", (metric_name,))]
        assert len(rows) == 100
        returned = [r for r in rows if r["value_status"] != "no_data_in_window"]
        missing = [r for r in rows if r["value_status"] == "no_data_in_window"]
        assert len(returned) == g4["returned_count"] == 83
        assert len(missing) == g4["missing_count"] == 17
        for r in missing:
            assert r["raw_value"] is None  # 严禁补 0
        assert all(r["is_requested"] == 1 and r["not_requested_reason"] is None for r in missing)
        if metric_name == "revenue":
            ez = [r for r in rows if r["value_status"] == "explicit_zero"]
            assert len(ez) == g4["revenue_explicit_zero_count"] == 9
            assert all(r["raw_value"] == 0 for r in ez)
            pv = [r for r in rows if r["value_status"] == "positive_value"]
            assert len(pv) == 74
        else:
            assert len([r for r in rows if r["value_status"] == "positive_value"]) == 83
            assert len([r for r in rows if r["value_status"] == "explicit_zero"]) == 0
    # 两个指标缺失集合一致且恰为请求集减返回集
    ret_dl = {r["unified_app_id"] for r in probe_json("s4_d13_dl100")["data"]}
    miss_dl = {r["unified_app_id"] for r in conn.execute("SELECT unified_app_id FROM st_app_metrics WHERE batch_id='b_g04m' AND metric_name='downloads' AND value_status='no_data_in_window'")}
    miss_rev = {r["unified_app_id"] for r in conn.execute("SELECT unified_app_id FROM st_app_metrics WHERE batch_id='b_g04m' AND metric_name='revenue' AND value_status='no_data_in_window'")}
    assert miss_dl == miss_rev == (set(ids100) - ret_dl) and len(miss_dl) == 17
    conn.close()


# ---------------------------------------------------------------------------
# G06 – G08 P0 名单、双路径与跨主体去重金样
# ---------------------------------------------------------------------------


def test_g06_greenpixel_23_37_moonactive_71_148_chatterbox_74_78(tmp_path: Path):
    gc = REFS["g06_constants"]

    # GreenPixel 23 / 37
    db_gp = tmp_path / "gp.sqlite"
    run_p0_bundle(tmp_path, "g06_gp", probe_bytes("s3_16_greenpixel"), PIDS["greenpixel"], "gp", db_gp)
    conn = db_connect(db_gp)
    assert conn.execute("SELECT COUNT(*) FROM st_unified_apps").fetchone()[0] == gc["greenpixel"]["unified"] == 23
    assert conn.execute("SELECT COUNT(*) FROM st_sub_apps").fetchone()[0] == gc["greenpixel"]["sub_apps"] == 37
    cov = conn.execute("SELECT * FROM st_publisher_coverage").fetchone()
    assert cov["coverage_status"] == "complete" and cov["meta_count"] == 23 and cov["rows_fetched"] == 23 and cov["unique_apps_fetched"] == 23
    conn.close()

    # Moon Active 71 / 148
    db_ma = tmp_path / "ma.sqlite"
    run_p0_bundle(tmp_path, "g06_ma", probe_bytes("s3_14_moon_active"), PIDS["moon_active"], "ma", db_ma)
    conn = db_connect(db_ma)
    assert conn.execute("SELECT COUNT(*) FROM st_unified_apps").fetchone()[0] == gc["moon_active"]["unified"] == 71
    assert conn.execute("SELECT COUNT(*) FROM st_sub_apps").fetchone()[0] == gc["moon_active"]["sub_apps"] == 148
    cov = conn.execute("SELECT * FROM st_publisher_coverage").fetchone()
    assert cov["coverage_status"] == "complete" and cov["meta_count"] == 71
    conn.close()

    # Chatterbox 合成 T1：74 款 / 78 子包（6 iOS + 72 Android），统一层 Chatterbox、子包层 StarBerry 旧名
    db_cb = tmp_path / "cb.sqlite"
    cb_raw = (SYN / "t1_chatterbox_p0.json").read_bytes()
    run_p0_bundle(tmp_path, "g06_cb", cb_raw, PIDS["chatterbox"], "cb", db_cb)
    conn = db_connect(db_cb)
    assert conn.execute("SELECT COUNT(*) FROM st_unified_apps").fetchone()[0] == gc["chatterbox"]["unified"] == 74
    assert conn.execute("SELECT COUNT(*) FROM st_sub_apps").fetchone()[0] == gc["chatterbox"]["sub_apps"] == 78
    assert conn.execute("SELECT COUNT(*) FROM st_sub_apps WHERE os='ios'").fetchone()[0] == gc["chatterbox"]["ios_sub_apps"] == 6
    assert conn.execute("SELECT COUNT(*) FROM st_sub_apps WHERE os='android'").fetchone()[0] == gc["chatterbox"]["android_sub_apps"] == 72
    assert conn.execute("SELECT COUNT(*) FROM st_unified_apps WHERE primary_row_publisher_name='Chatterbox Games'").fetchone()[0] == 74
    sub_pnames = {r[0] for r in conn.execute("SELECT DISTINCT sub_publisher_name FROM st_sub_apps")}
    assert sub_pnames == {"StarBerry Games", "Starberry Games GmbH"}, sub_pnames
    assert all(p != "Chatterbox Games" for p in sub_pnames)
    mm = conn.execute("SELECT * FROM st_unified_apps WHERE unified_app_id=?", (UIDS["merge_mayor"],)).fetchone()
    assert mm is not None and mm["app_name"] == "Merge Mayor" and mm["sub_app_count_ios"] == 1 and mm["sub_app_count_android"] == 1
    conn.close()


def test_g07_guangming_dual_path_forward_reverse_bitwise_identical(tmp_path: Path):
    gm_uid = UIDS["guangming_yongshi"]
    cent_id = PIDS["century"]
    sheng_id = PIDS["shengqu"]
    batch_id = "b_g07"

    cent_raw = probe_bytes("s5_call14_century")
    sheng_raw = (SYN / "t1_shengqu_p4_guangming.json").read_bytes()

    # 刻意让跨主体 Century 的 observed_at 更晚（12:00），亲主体 Shengqu 更早（08:00）：
    # 验证亲主体优先级 int(queried==row) 压过时间戳，且正逆序完全一致
    # 同一对 zip（相同 run_id / source_call_id / 整包 SHA）分别按正序与逆序各入库一次
    c1, t1 = p0_call(cent_raw, cent_id, "century", task_key="t_cent", ts="2026-12-28T12:00:00Z")
    c2, t2 = p0_call(sheng_raw, sheng_id, "shengqu", task_key="t_sheng", limit=200, ts="2026-12-28T08:00:00Z")
    zc = make_bundle(tmp_path / "g07_cent.zip", [c1], batch_id=batch_id, run_id="run_g07_cent", stage="P0")
    zs = make_bundle(tmp_path / "g07_sheng.zip", [c2], batch_id=batch_id, run_id="run_g07_sheng", stage="P0")
    woc = make_work_order(batch_id, "run_g07_cent", [t1], stage="P0")
    wos = make_work_order(batch_id, "run_g07_sheng", [t2], stage="P0")

    results = {}
    for mode in ("fwd", "rev"):
        db = tmp_path / f"db_{mode}.sqlite"
        arch = tmp_path / f"arch_{mode}"
        order = [(zc, woc), (zs, wos)] if mode == "fwd" else [(zs, wos), (zc, woc)]
        for z, w in order:
            r = ingest.verify_and_ingest(z, db, work_order=w, raw_archive_dir=arch, quarantine_dir=tmp_path / "q", seed_top30_ids=set())
            assert r["ok"] is True
        results[mode] = (db, arch)

        conn = db_connect(db)
        obs = [dict(r) for r in conn.execute("SELECT * FROM st_publisher_app_observations WHERE batch_id=? AND unified_app_id=? ORDER BY queried_publisher_id", (batch_id, gm_uid))]
        assert len(obs) == 2, f"{mode}: expected 2 observations for 光明勇士, got {len(obs)}"
        by_q = {r["queried_publisher_id"]: r for r in obs}
        cent_o = by_q[cent_id]
        sheng_o = by_q[sheng_id]
        # Century 跨主体 0/0 与 cross 标记照录保留
        assert cent_o["row_publisher_id"] == sheng_id
        assert cent_o["is_cross_publisher_row"] == 1
        assert cent_o["enum_30d_downloads"] == 0 and cent_o["enum_30d_revenue"] == 0
        # Shengqu 亲主体 4377/25360.93
        assert sheng_o["row_publisher_id"] == sheng_id
        assert sheng_o["is_cross_publisher_row"] == 0
        assert sheng_o["enum_30d_downloads"] == 4377
        assert abs(float(sheng_o["enum_30d_revenue"]) - 25360.93) < 1e-9

        uni = conn.execute("SELECT * FROM st_unified_apps WHERE batch_id=? AND unified_app_id=?", (batch_id, gm_uid)).fetchone()
        assert uni is not None
        assert uni["primary_queried_publisher_id"] == sheng_id
        assert uni["primary_row_publisher_id"] == sheng_id
        assert uni["primary_observation_is_native"] == 1
        assert uni["hit_publisher_count"] == 2  # Century + Shengqu 两查询主体命中

        sub = conn.execute("SELECT * FROM st_sub_apps WHERE batch_id=? AND unified_app_id=? AND sub_app_id='1437737337' AND os='ios'", (batch_id, gm_uid)).fetchone()
        assert sub is not None
        assert sub["sub_enum_30d_downloads"] == 4377
        assert sub["sub_enum_30d_revenue"] == 25360.93
        assert sub["sub_enum_30d_dl_status"] == "positive_value"
        assert sub["sub_enum_30d_rev_status"] == "positive_value"
        assert sub["source_queried_publisher_id"] == sheng_id
        assert sub["source_is_native_publisher"] == 1
        conn.close()

    # 两库全 10 表按主键排序后逐位一致（Python 元组与序列化字节双重比对）
    dump_fwd = ingest.dump_all_tables(results["fwd"][0])
    dump_rev = ingest.dump_all_tables(results["rev"][0])
    assert dump_fwd == dump_rev, "forward vs reverse table dumps differ"
    assert canonical_dump_bytes(results["fwd"][0]) == canonical_dump_bytes(results["rev"][0]), "forward vs reverse JSON bytes differ"

    # rebuild-db 从各自 raw_archive 重放，与直接入库结果一致
    rb_fwd = tmp_path / "rebuilt_fwd.sqlite"
    rb_rev = tmp_path / "rebuilt_rev.sqlite"
    ingest.rebuild_db(rb_fwd, results["fwd"][1])
    ingest.rebuild_db(rb_rev, results["rev"][1])
    assert canonical_dump_bytes(rb_fwd) == canonical_dump_bytes(results["fwd"][0])
    assert canonical_dump_bytes(rb_rev) == canonical_dump_bytes(results["rev"][0])


def test_g08_metacore_supercell_64_96_overlap_and_havisham_hint(tmp_path: Path):
    mc_id = PIDS["metacore"]
    sc_id = PIDS["supercell"]
    mc_raw = probe_bytes("s5_call02_metacore")
    sc_raw = probe_bytes("s5_call24_supercell")
    batch_id = "b_g08"

    # 同一对 zip（相同 run_id）正逆序各入库一次
    c_mc, t_mc = p0_call(mc_raw, mc_id, "metacore", task_key="t_mc", ts="2026-12-28T10:00:00Z")
    c_sc, t_sc = p0_call(sc_raw, sc_id, "supercell", task_key="t_sc", ts="2026-12-28T10:00:00Z")
    z_mc = make_bundle(tmp_path / "mc_g08.zip", [c_mc], batch_id=batch_id, run_id="run_g08_mc", stage="P0")
    z_sc = make_bundle(tmp_path / "sc_g08.zip", [c_sc], batch_id=batch_id, run_id="run_g08_sc", stage="P0")
    w_mc = make_work_order(batch_id, "run_g08_mc", [t_mc])
    w_sc = make_work_order(batch_id, "run_g08_sc", [t_sc])

    dumps = {}
    fwd_db = tmp_path / "g08_fwd.sqlite"
    for mode in ("fwd", "rev"):
        db = tmp_path / f"g08_{mode}.sqlite"
        arch = tmp_path / f"arch_{mode}"
        seq = [(z_mc, w_mc), (z_sc, w_sc)] if mode == "fwd" else [(z_sc, w_sc), (z_mc, w_mc)]
        for z, w in seq:
            r = ingest.verify_and_ingest(z, db, work_order=w, raw_archive_dir=arch, quarantine_dir=tmp_path / "q")
            assert r["ok"] is True
        dumps[mode] = ingest.dump_all_tables(db)

    assert dumps["fwd"] == dumps["rev"] and canonical_dump_bytes(tmp_path / "g08_fwd.sqlite") == canonical_dump_bytes(tmp_path / "g08_rev.sqlite")

    conn = db_connect(fwd_db)
    assert conn.execute("SELECT COUNT(*) FROM st_unified_apps WHERE batch_id=?", (batch_id,)).fetchone()[0] == 64
    assert conn.execute("SELECT COUNT(*) FROM st_publisher_app_observations WHERE batch_id=?", (batch_id,)).fetchone()[0] == 96

    mc_ids = {r["id"] for r in probe_json("s5_call02_metacore")["data"]}
    assert len(mc_ids) == 32
    rows_mc = [dict(r) for r in conn.execute("SELECT * FROM st_unified_apps WHERE batch_id=? AND unified_app_id IN (%s)" % ",".join("?" * len(mc_ids)), (batch_id, *sorted(mc_ids)))]
    assert len(rows_mc) == 32
    for r in rows_mc:
        assert r["hit_publisher_count"] == 2, (r["unified_app_id"], r["hit_publisher_count"])
        assert r["primary_queried_publisher_id"] == mc_id

    # 31 款行级即 Metacore 亲主体（primary_observation_is_native=1），1 款 Legends & Heroes 行级为 Everywear 如实保留且 native=0
    native_rows = [r for r in rows_mc if r["primary_observation_is_native"] == 1]
    nonnative_rows = [r for r in rows_mc if r["primary_observation_is_native"] == 0]
    assert len(native_rows) == 31 and len(nonnative_rows) == 1
    assert all(r["primary_row_publisher_id"] == mc_id and r["primary_row_publisher_name"] == "Metacore Games" for r in native_rows)
    ew = nonnative_rows[0]
    assert ew["unified_app_id"] == "5d156f036022477d0653e0cc"
    assert ew["primary_row_publisher_id"] == PIDS["everywear"] and ew["primary_row_publisher_name"] == "Everywear Games Oy"

    # 全库 hit_publisher_count=2 恰好这 32 款
    assert conn.execute("SELECT COUNT(*) FROM st_unified_apps WHERE batch_id=? AND hit_publisher_count=2", (batch_id,)).fetchone()[0] == 32

    # Havisham Park 同名异 ID 两款打 hint_duplicate_name_in_batch=1（且全表仅此 2 款为 1）
    hp = [dict(r) for r in conn.execute("SELECT unified_app_id, app_name, hint_duplicate_name_in_batch FROM st_unified_apps WHERE batch_id=? AND app_name='Havisham Park'", (batch_id,))]
    assert len(hp) == 2
    assert {r["unified_app_id"] for r in hp} == set(REFS["g08_constants"]["havisham_distinct_ids"])
    assert all(r["hint_duplicate_name_in_batch"] == 1 for r in hp)
    assert conn.execute("SELECT COUNT(*) FROM st_unified_apps WHERE batch_id=? AND hint_duplicate_name_in_batch=1", (batch_id,)).fetchone()[0] == 2
    conn.close()


# ---------------------------------------------------------------------------
# G10 – G13 素材、23 份详情、<5k 占位与双 Magmatic 金样
# ---------------------------------------------------------------------------


def test_g10_screenshots_pcsb_dedup_order_and_trailers(tmp_path: Path):
    items = [
        (probe_bytes("s2_02_hortor_us"), "a" * 23 + "1", None),
        (probe_bytes("s1_04_android_gh"), "a" * 23 + "4", "US"),
        (probe_bytes("s2_12_hellokitty_us"), "a" * 23 + "c", "US"),
        (probe_bytes("s2_13_hellokitty_jp"), "a" * 23 + "d", None),
        (probe_bytes("s1_02_ios_gh"), UIDS["gossip_harbor"], "US"),
        (probe_bytes("s1_03_ios_cn_gh"), UIDS["gossip_harbor"], "CN"),
    ]
    db = tmp_path / "g10.sqlite"
    ingest_details_batch(tmp_path, "g10_details", items, db, batch_id="b_g10")
    conn = db_connect(db)

    # 1) S2 02：截图 18→6 保序去重，raw_occurrence_count=3
    s2_02_raw = probe_json("s2_02_hortor_us")
    expected_order_urls = list(dict.fromkeys(s2_02_raw["screenshots"]["android"]))
    rows_s2_02 = [dict(r) for r in conn.execute("SELECT * FROM st_store_media_assets WHERE page_id='com.hortor.femsj.asia:US' AND asset_type='screenshot' ORDER BY device_group, dedup_order")]
    assert len(rows_s2_02) == 6
    assert sum(r["raw_occurrence_count"] for r in rows_s2_02) == 18
    assert all(r["raw_occurrence_count"] == 3 for r in rows_s2_02)
    assert [r["url"] for r in rows_s2_02] == expected_order_urls  # 严格保序
    assert [r["first_raw_index"] for r in rows_s2_02] == sorted(r["first_raw_index"] for r in rows_s2_02)
    # first_raw_index 与原始数组首次出现下标完全一致
    first_idx_expected = [s2_02_raw["screenshots"]["android"].index(u) for u in expected_order_urls]
    assert [r["first_raw_index"] for r in rows_s2_02] == first_idx_expected

    # 2) S1 04：原始 24 去重后 17，pcsb 原始 3 去重后 2，icon 含 pcsb、feature_graphic 不含
    ss_s1_04 = [dict(r) for r in conn.execute("SELECT * FROM st_store_media_assets WHERE page_id='com.mergegames.gossipharbor:US' AND asset_type='screenshot'")]
    assert len(ss_s1_04) == 17 and sum(r["raw_occurrence_count"] for r in ss_s1_04) == 24
    pcsb_s1_04 = [r for r in ss_s1_04 if r["has_pcsb_signature"] == 1]
    assert len(pcsb_s1_04) == 2 and sum(r["raw_occurrence_count"] for r in pcsb_s1_04) == 3
    assert len([r for r in ss_s1_04 if r["has_pcsb_signature"] == 0]) == 15
    p_s1_04 = conn.execute("SELECT * FROM st_store_pages WHERE page_id='com.mergegames.gossipharbor:US'").fetchone()
    assert p_s1_04["icon_has_pcsb"] == 1 and p_s1_04["feature_graphic_has_pcsb"] == 0
    icon_rows = [dict(r) for r in conn.execute("SELECT * FROM st_store_media_assets WHERE page_id='com.mergegames.gossipharbor:US' AND asset_type='icon'")]
    fg_rows = [dict(r) for r in conn.execute("SELECT * FROM st_store_media_assets WHERE page_id='com.mergegames.gossipharbor:US' AND asset_type='feature_graphic'")]
    assert len(icon_rows) == 1 and icon_rows[0]["has_pcsb_signature"] == 1 and icon_rows[0]["raw_occurrence_count"] == 1
    assert len(fg_rows) == 1 and fg_rows[0]["has_pcsb_signature"] == 0 and fg_rows[0]["raw_occurrence_count"] == 1

    # 3) S2 12 / 13：icon(1/1)、feature_graphic(1/1) 含 pcsb；截图原始 3/18（去重 1/6）含 pcsb、其余 5/6 不含
    for pid_str in ("com.actgames.HelloKittyMDS:US", "com.actgames.HelloKittyMDS:JP"):
        p = conn.execute("SELECT * FROM st_store_pages WHERE page_id=?", (pid_str,)).fetchone()
        assert p["icon_has_pcsb"] == 1 and p["feature_graphic_has_pcsb"] == 1
        ic = [dict(r) for r in conn.execute("SELECT * FROM st_store_media_assets WHERE page_id=? AND asset_type='icon'", (pid_str,))]
        fg = [dict(r) for r in conn.execute("SELECT * FROM st_store_media_assets WHERE page_id=? AND asset_type='feature_graphic'", (pid_str,))]
        assert len(ic) == 1 and ic[0]["has_pcsb_signature"] == 1
        assert len(fg) == 1 and fg[0]["has_pcsb_signature"] == 1
        ss = [dict(r) for r in conn.execute("SELECT * FROM st_store_media_assets WHERE page_id=? AND asset_type='screenshot'", (pid_str,))]
        assert len(ss) == 6 and sum(r["raw_occurrence_count"] for r in ss) == 18
        ss_pcsb = [r for r in ss if r["has_pcsb_signature"] == 1]
        ss_nopcsb = [r for r in ss if r["has_pcsb_signature"] == 0]
        assert len(ss_pcsb) == 1 and sum(r["raw_occurrence_count"] for r in ss_pcsb) == 3
        assert len(ss_nopcsb) == 5 and all(r["raw_occurrence_count"] == 3 for r in ss_nopcsb)

    # 4) trailers 拆出 trailer_video / trailer_poster，空 {} 不入表
    raw_s1_02 = probe_json("s1_02_ios_gh")
    expected_tr = set()
    for dev, tv in raw_s1_02["trailers"].items():
        if isinstance(tv, dict) and tv:
            if tv.get("vid"):
                expected_tr.add(("trailer_video", dev, tv["vid"]))
            if tv.get("img"):
                expected_tr.add(("trailer_poster", dev, tv["img"]))
    db_tr_s102 = {(r[0], r[1], r[2]) for r in conn.execute("SELECT asset_type, device_group, url FROM st_store_media_assets WHERE page_id='1623318294:US' AND asset_type IN ('trailer_video','trailer_poster')")}
    assert expected_tr and db_tr_s102 == expected_tr

    # S1 03 的 trailers 为 {'iphone': {}, 'ipad': {}} → 0 条 trailer 行
    tr_s103_cnt = conn.execute("SELECT COUNT(*) FROM st_store_media_assets WHERE page_id='6472696051:US' AND asset_type IN ('trailer_video','trailer_poster')").fetchone()[0]
    assert tr_s103_cnt == 0
    # S1 04 Android 预告拆出 video + poster 各 1 条
    tr_s104 = conn.execute("SELECT COUNT(*) FROM st_store_media_assets WHERE page_id='com.mergegames.gossipharbor:US' AND asset_type='trailer_video'").fetchone()[0]
    tr_s104_p = conn.execute("SELECT COUNT(*) FROM st_store_media_assets WHERE page_id='com.mergegames.gossipharbor:US' AND asset_type='trailer_poster'").fetchone()[0]
    assert tr_s104 == 1 and tr_s104_p == 1
    conn.close()


def test_g11_23_details_gameiq_delisted_and_utc_dates(tmp_path: Path):
    keys_23 = [
        "s1_02_ios_gh", "s1_03_ios_cn_gh", "s1_04_android_gh", "s1_05_cookie_delisted", "s1_07_ios", "s1_08_android",
        "s2_02_hortor_us", "s2_03_hortor_tw", "s2_04_hortor_hk", "s2_05_6758614459_us", "s2_06_6758614459_tw",
        "s2_07_6756707358_us", "s2_08_6756707358_tw", "s2_09_ru_pkg_us", "s2_10_ru_pkg_ru", "s2_11_us_pkg_us",
        "s2_12_hellokitty_us", "s2_13_hellokitty_jp",
        "s5_call05_everdale_ios", "s5_call09_mergeacres_and", "s5_call19_modelgirl_ios", "s5_call20_royalstory_ios", "s5_call21_guangming_ios",
    ]
    assert len(keys_23) == 23
    items = []
    for i, k in enumerate(keys_23):
        raw_b = probe_bytes(k)
        uid = f"{i + 1:024x}"
        obj = json.loads(raw_b.decode("utf-8"))
        items.append((raw_b, uid, None))

    db = tmp_path / "g11.sqlite"
    ingest_details_batch(tmp_path, "g11_details", items, db, batch_id="b_g11")
    conn = db_connect(db)

    assert conn.execute("SELECT COUNT(*) FROM st_store_pages WHERE batch_id='b_g11'").fetchone()[0] == 23
    assert conn.execute("SELECT COUNT(*) FROM st_store_pages WHERE batch_id='b_g11' AND game_intel_status='populated'").fetchone()[0] == 21
    empty_rows = [dict(r) for r in conn.execute("SELECT * FROM st_store_pages WHERE batch_id='b_g11' AND game_intel_status='empty_object'")]
    assert len(empty_rows) == 2
    assert {r["page_id"] for r in empty_rows} == {"com.merge.farm.game:US", "1023289230:US"}
    for r in empty_rows:
        # 不剔除：文案与素材仍保留，gi_* 维度全 NULL，原 JSON 存 '{}'
        assert r["game_intel_raw_json"] == "{}"
        for col in ("gi_category", "gi_genre", "gi_sub_genre", "gi_theme", "gi_setting", "gi_art_style", "gi_product_model", "gi_camera_pov"):
            assert r[col] is None

    gi_subs = [r[0] for r in conn.execute("SELECT DISTINCT gi_sub_genre FROM st_store_pages WHERE batch_id='b_g11' AND gi_sub_genre IS NOT NULL")]
    assert "Match Merge 2" in gi_subs
    for v in gi_subs:
        assert isinstance(v, str) and not v.startswith("{") and "'id'" not in v  # 纯 .name 文本而非 dict 串

    # 5 份下架包均 inactive_or_delisted_residual、confirmed_country=NULL、保留文案/截图/下架日
    delisted = [dict(r) for r in conn.execute("SELECT * FROM st_store_pages WHERE batch_id='b_g11' AND store_hit_status='inactive_or_delisted_residual'")]
    assert len(delisted) == 5
    exp_delisted_pids = {
        "com.mergegames.cookie:US",
        "1528285614:US",
        "com.merge.farm.game:US",
        "512150532:US",
        "1023289230:US",
    }
    assert {r["page_id"] for r in delisted} == exp_delisted_pids
    for r in delisted:
        assert r["confirmed_country"] is None
        assert r["store_removal_date_ms_raw"] is not None and r["store_removal_date_iso"] is not None
        assert r["store_removal_date_iso"] == parsers.epoch_ms_to_utc_date(r["store_removal_date_ms_raw"])
        assert r["full_description"] is not None and len(r["full_description"]) > 0
        ss_cnt = conn.execute("SELECT COUNT(*) FROM st_store_media_assets WHERE page_id=? AND asset_type='screenshot'", (r["page_id"],)).fetchone()[0]
        assert ss_cnt > 0

    # S1 05：country_release_date 非空但 valid=[] 仍判下架而非命中
    s105 = conn.execute("SELECT * FROM st_store_pages WHERE page_id='com.mergegames.cookie:US'").fetchone()
    assert s105["country_release_date_iso"] == "2022-07-07" and s105["country_release_date_iso"] is not None
    assert s105["valid_countries_json"] == "[]" and s105["store_hit_status"] == "inactive_or_delisted_residual" and s105["confirmed_country"] is None

    # UTC 日期：1654153200000 -> 2022-06-02 零跨日漂移；另测 16:00 UTC 边界证无东八区换算
    assert parsers.epoch_ms_to_utc_date(1654153200000) == "2022-06-02"
    assert parsers.epoch_ms_to_utc_date(1654185600000) == "2022-06-02"  # 2022-06-02T16:00:00Z（东八区会是 06-03 00:00）
    s102 = conn.execute("SELECT * FROM st_store_pages WHERE page_id='1623318294:US'").fetchone()
    assert s102["release_date_ms_raw"] == 1654153200000 and s102["release_date_iso"] == "2022-06-02"
    conn.close()


def test_g12_display_placeholder_cent_vs_download_isolated_from_metrics(tmp_path: Path):
    db = tmp_path / "g12.sqlite"
    files_status = [
        ("s1_05_cookie_delisted", "display_placeholder", 1000, "display_placeholder", 100000),
        ("s5_call05_everdale_ios", "display_placeholder", 1000, "display_placeholder", 100000),
        ("s5_call09_mergeacres_and", "display_placeholder", 1000, "display_placeholder", 100000),
        ("s5_call19_modelgirl_ios", "display_placeholder", 1000, "display_placeholder", 100000),
        ("s5_call20_royalstory_ios", "display_placeholder", 1000, "display_placeholder", 100000),
        ("s2_10_ru_pkg_ru", "positive_value", 100000, "display_placeholder", 100000),
    ]
    items = []
    for i, (k, *_rest) in enumerate(files_status):
        items.append((probe_bytes(k), f"{1000 + i:024x}", None))
    ingest_details_batch(tmp_path, "g12_details", items, db, batch_id="b_g12")

    conn = db_connect(db)
    for i, (k, dl_st, dl_val, rev_st, rev_cent) in enumerate(files_status):
        obj = probe_json(k)
        pid_str = f"{obj['app_id']}:{obj['country']}"
        r = conn.execute("SELECT * FROM st_store_pages WHERE page_id=?", (pid_str,)).fetchone()
        assert r is not None, pid_str
        assert r["sub_last_month_dl_status"] == dl_st, (k, r["sub_last_month_dl_status"])
        assert r["sub_last_month_dl_raw"] == dl_val
        assert r["sub_last_month_rev_status"] == rev_st, (k, r["sub_last_month_rev_status"])
        assert r["sub_last_month_rev_cent_raw"] == rev_cent
        if dl_st == "display_placeholder":
            assert r["sub_last_month_dl_humanized"] == "< 5k"
        if rev_st == "display_placeholder":
            assert r["sub_last_month_rev_humanized"] == "< $5k"
        else:
            assert r["sub_last_month_dl_humanized"] == "100k"

    # 显式 0 / field_null 纯函数覆盖
    assert parsers.classify_numeric_value(0) == "explicit_zero"
    assert parsers.classify_numeric_value(None) == "field_null"
    assert parsers.classify_numeric_value(5) == "positive_value"
    st_ph, raw_ph = parsers.classify_sub_month_value({"value": 1000}, {"string": "5k", "prefix": None})
    assert st_ph == "positive_value" and raw_ph == 1000  # 不含 < 不误判占位
    st_ph2, _ = parsers.classify_sub_month_value({"value": 1000}, {"string": "约5k", "prefix": "< "})
    assert st_ph2 == "display_placeholder"  # string 不含 < 但 prefix 含 < 也命中

    # 物理隔离：子包月展示值绝不进 st_app_metrics
    assert conn.execute("SELECT COUNT(*) FROM st_app_metrics").fetchone()[0] == 0
    assert conn.execute("SELECT COUNT(*) FROM st_app_metrics WHERE value_status='display_placeholder'").fetchone()[0] == 0
    conn.close()


def test_g13_dual_magmatic_entities_travel_town_and_no_recursion(tmp_path: Path):
    db = tmp_path / "g13.sqlite"
    batch_id = "b_g13"
    tt_uid = UIDS["travel_town"]

    # 1) S3 15: Magmatic 602663... 1 行 complete，不含 Travel Town
    run_p0_bundle(tmp_path, "g13_15", probe_bytes("s3_15_magmatic_602663"), PIDS["magmatic_602663"], "magmatic_602663", db, batch_id=batch_id, run_id="run_g13_mag602")
    # 2) S3 14: Moon Active 枚举（含 Travel Town 行级 Magmatic Games）
    run_p0_bundle(tmp_path, "g13_14", probe_bytes("s3_14_moon_active"), PIDS["moon_active"], "moon_active", db, batch_id=batch_id, run_id="run_g13_moon")
    # 3) 合成 T1 61ba18d7... 404 夹具
    err_404_b = (SYN / "t1_magmatic_61ba_404.txt").read_bytes()
    assert len(err_404_b) == 45
    params_404 = {"publisher_id": PIDS["magmatic_61ba_404"], "sort_by": "downloads", "limit": 100, "offset": 0}
    zp_404 = make_bundle(
        tmp_path / "g13_404.zip",
        [{"tool_name": "sensortower-get-publisher-apps", "params": params_404, "outcome": "error", "raw_bytes": err_404_b, "task_key": "t_mag404"}],
        batch_id=batch_id,
        run_id="run_g13_mag404",
        stage="P0",
    )
    wo_404 = make_work_order(
        batch_id,
        "run_g13_mag404",
        [{"task_key": "t_mag404", "tool": "sensortower-get-publisher-apps", "mode": "paginate_publisher_apps", "params": params_404, "context": {"seed_key": "magmatic_61ba_404", "scope_policy": "full_enum"}}],
    )
    r404 = ingest.verify_and_ingest(zp_404, db, work_order=wo_404, raw_archive_dir=tmp_path / "raw_archive", quarantine_dir=tmp_path / "quarantine")
    assert r404["ok"] is True  # 404 是已捕获的调用结果回传包，验真通过、状态标 not_enumerable

    conn = db_connect(db)
    cov_602 = conn.execute("SELECT * FROM st_publisher_coverage WHERE batch_id=? AND seed_key='magmatic_602663'", (batch_id,)).fetchone()
    assert cov_602["coverage_status"] == "complete" and cov_602["meta_count"] == 1 and cov_602["rows_fetched"] == 1 and cov_602["unique_apps_fetched"] == 1
    obs_602 = [r[0] for r in conn.execute("SELECT unified_app_id FROM st_publisher_app_observations WHERE batch_id=? AND queried_publisher_id=?", (batch_id, PIDS["magmatic_602663"]))]
    assert obs_602 == ["58a13bb5ea74bf6341006ab7"]
    assert tt_uid not in obs_602  # 不含 Travel Town

    cov_404 = conn.execute("SELECT * FROM st_publisher_coverage WHERE batch_id=? AND seed_key='magmatic_61ba_404'", (batch_id,)).fetchone()
    assert cov_404["coverage_status"] == "not_enumerable"
    assert cov_404["queried_publisher_id"] == PIDS["magmatic_61ba_404"]
    audit_404 = [dict(r) for r in conn.execute("SELECT * FROM st_call_audit WHERE run_id='run_g13_mag404'")]
    assert len(audit_404) == 1 and audit_404[0]["outcome"] == "error" and audit_404[0]["error_class"] == "http_404"
    assert audit_404[0]["raw_relpath"].endswith(".txt")
    archived_txt = tmp_path / "raw_archive" / batch_id / "run_g13_mag404" / Path(*audit_404[0]["raw_relpath"].split("/"))
    assert archived_txt.read_bytes() == err_404_b  # .txt 原样落盘保全
    assert conn.execute("SELECT COUNT(*) FROM st_publisher_app_observations WHERE queried_publisher_id=?", (PIDS["magmatic_61ba_404"],)).fetchone()[0] == 0

    # S3 14 Moon Active 入库保留 Travel Town 行级 Magmatic Games（61ba...）
    tt_obs = conn.execute("SELECT * FROM st_publisher_app_observations WHERE batch_id=? AND queried_publisher_id=? AND unified_app_id=?", (batch_id, PIDS["moon_active"], tt_uid)).fetchone()
    assert tt_obs is not None
    assert tt_obs["row_publisher_id"] == PIDS["magmatic_61ba_404"]
    assert tt_obs["row_publisher_name"] == "Magmatic Games"
    assert tt_obs["is_cross_publisher_row"] == 1

    # 禁递归纯逻辑：从 Moon Active 枚举行的非主 row publisher_id（含 61ba...）不派生新枚举目标
    row_pids = [r[0] for r in conn.execute("SELECT DISTINCT row_publisher_id FROM st_publisher_app_observations WHERE batch_id=? AND queried_publisher_id=?", (batch_id, PIDS["moon_active"]))]
    assert PIDS["magmatic_61ba_404"] in row_pids  # 行内确实出现了该归属标签
    filtered_targets = parsers.filter_non_recursive_enum_targets(row_pids, PIDS["moon_active"])
    assert filtered_targets == [PIDS["moon_active"]]
    assert PIDS["magmatic_61ba_404"] not in filtered_targets
    assert C.is_valid_unified_publisher_id(PIDS["magmatic_61ba_404"]) is True
    assert C.is_valid_unified_publisher_id("1315938649") is False  # 平台数字 publisher_id 不能喂 unified 枚举

    # S4 16 / 16b 原包佐证合并口径：16 只出 Moon Active + GreenPixel 两行（Magmatic 被合并吞掉），16b 单独查 Magmatic 为空
    e16 = probe_json("s4_e16_pub_rev_3")
    assert {r["unified_publisher_id"] for r in e16["data"]} == {PIDS["moon_active"], PIDS["greenpixel"]}
    assert Decimal(str(next(r["revenue"] for r in e16["data"] if r["unified_publisher_id"] == PIDS["moon_active"]))) == Decimal("685364702.54")
    e16b = probe_json("s4_e16b_pub_rev_magmatic")
    assert e16b == {"data": []}
    conn.close()


# ---------------------------------------------------------------------------
# 失败注入 #2 / #3 / #7 / #8（B1 可测部分全部实跑）
# ---------------------------------------------------------------------------


def test_failure_2_output_validation_error_zero_retry_txt_fetch_failed_and_tool_block(tmp_path: Path):
    s1_err_b = probe_bytes("s1_01_error_txt")
    s6_err_b = probe_bytes("s6_06_list_custom_fields_error_txt")

    for b, tool in ((s1_err_b, "sensortower-get-sub-app-details"), (s6_err_b, "sensortower-get-sub-app-details")):
        info = parsers.classify_error(b, tool_name=tool)
        assert info["error_class"] == "output_validation_error", info
        assert info["retryable"] is False and info["max_retries"] == 0
        assert info["failure_status"] == "fetch_failed"
        assert info["saved_ext"] == ".txt"
        assert info["terminal_for_resume"] is True

    # 禁用工具公共守卫硬拦（B2 planner 出单侧直接调用同一守卫）
    for bad_tool in sorted(C.FORBIDDEN_TOOLS):
        with pytest.raises(ValueError):
            C.validate_tool_allowed(bad_tool, list(C.CORE_ALLOWED_TOOLS))
        with pytest.raises(ValueError):
            C.validate_tool_allowed(bad_tool, list(C.CORE_ALLOWED_TOOLS) + [bad_tool])

    # 端到端：允许工具发生输出校验错 → 原始报错落 .txt、记 fetch_failed、审计留 error_class，不改标 not_requested
    db = tmp_path / "f2.sqlite"
    cand_uid = "d" * 24
    params = {"app_id": "1623318294", "country": "US"}
    zp = make_bundle(
        tmp_path / "f2_err.zip",
        [{"tool_name": "sensortower-get-sub-app-details", "params": params, "outcome": "error", "raw_bytes": s1_err_b, "task_key": "t_fail_out"}],
        batch_id="b_f2",
        run_id="run_f2_err",
        stage="P1",
    )
    tasks = [{"task_key": "t_fail_out", "tool": "sensortower-get-sub-app-details", "mode": "single_call", "params": params, "context": {"unified_app_id": cand_uid}}]
    wo = make_work_order("b_f2", "run_f2_err", tasks, stage="P1")
    res = ingest.verify_and_ingest(zp, db, work_order=wo, raw_archive_dir=tmp_path / "arch", quarantine_dir=tmp_path / "q")
    assert res["ok"] is True
    # 台账中的 raw .txt 文件逐字节保存
    archived_txts = list((tmp_path / "arch" / "b_f2" / "run_f2_err" / "raw").glob("*.txt"))
    assert len(archived_txts) == 1 and archived_txts[0].read_bytes() == s1_err_b

    conn = db_connect(db)
    a = conn.execute("SELECT * FROM st_call_audit WHERE batch_id='b_f2'").fetchone()
    assert a["outcome"] == "error" and a["error_class"] == "output_validation_error" and a["capture_mode"] == "error_text"
    p = conn.execute("SELECT * FROM st_store_pages WHERE batch_id='b_f2'").fetchone()
    assert p["store_hit_status"] == "fetch_failed" and p["store_hit_status"] != "not_requested"
    conn.close()

    # 禁用工具有意混入 ledger tool_name → 验包器硬拦拒收并入隔离
    zp_bad_tool = make_bundle(
        tmp_path / "f2_forbidden_ledger.zip",
        [{"tool_name": "sensortower-list-custom-fields", "params": {}, "outcome": "error", "raw_bytes": s6_err_b, "task_key": "t_bad"}],
        batch_id="b_f2b",
        run_id="run_f2_bad_tool",
        stage="P1",
    )
    db2 = tmp_path / "f2b.sqlite"
    res_bad = ingest.verify_and_ingest(zp_bad_tool, db2, raw_archive_dir=tmp_path / "arch_b", quarantine_dir=tmp_path / "q")
    assert res_bad["ok"] is False and res_bad["status"] == "quarantined"
    assert not db2.exists()


def test_failure_3_http_404_422_classification_zero_retry_and_db_status(tmp_path: Path):
    b404 = probe_bytes("s3_08_publisher_apps_404_txt")
    b422a = probe_bytes("s6_07_422_empty_id_txt")
    b422b = probe_bytes("s6_08_422_native_id_txt")

    i_enum404 = parsers.classify_error(b404, tool_name="sensortower-get-publisher-apps")
    assert i_enum404["error_class"] == "http_404" and i_enum404["max_retries"] == 0 and i_enum404["retryable"] is False
    assert i_enum404["coverage_status"] == "not_enumerable" and i_enum404["terminal_for_resume"] is True

    i_det404 = parsers.classify_error(b404, tool_name="sensortower-get-sub-app-details")
    assert i_det404["error_class"] == "http_404" and i_det404["max_retries"] == 0 and i_det404["store_hit_status"] == "fetch_failed"

    for b422 in (b422a, b422b):
        for tool, field in (
            ("sensortower-get-sub-app-details", "store_hit_status"),
            ("sensortower-get-app-performance-metrics", "value_status"),
        ):
            info = parsers.classify_error(b422, tool_name=tool)
            assert info["error_class"] == "http_422" and info["max_retries"] == 0 and info["retryable"] is False
            assert info[field] == "fetch_failed" and info["terminal_for_resume"] is True
        info_enum422 = parsers.classify_error(b422, tool_name="sensortower-get-publisher-apps")
        assert info_enum422["max_retries"] == 0 and info_enum422["retryable"] is False

    # 端到端混合包：枚举 404 + 详情 422 + 详情 404 + 指标 422 → 各表状态与台账分类全部落账
    db = tmp_path / "f3.sqlite"
    cand_a, cand_b = "1" * 24, "2" * 24
    c1 = {
        "tool_name": "sensortower-get-publisher-apps",
        "params": {"publisher_id": "123456789", "sort_by": "downloads", "limit": 100, "offset": 0},
        "outcome": "error",
        "raw_bytes": b404,
        "task_key": "t_enum_404",
    }
    p_d1 = {"app_id": "1623318294", "country": "US"}
    c2 = {"tool_name": "sensortower-get-sub-app-details", "params": p_d1, "outcome": "error", "raw_bytes": b422a, "task_key": "t_det_422"}
    p_d2 = {"app_id": "1623318295", "country": "US"}
    c3 = {"tool_name": "sensortower-get-sub-app-details", "params": p_d2, "outcome": "error", "raw_bytes": b404, "task_key": "t_det_404"}
    p_m = {"metric": "revenue", "unified_app_ids": [cand_a, cand_b], "start_date": "2010-01-01", "end_date": "2026-11-30"}
    c4 = {"tool_name": "sensortower-get-app-performance-metrics", "params": p_m, "outcome": "error", "raw_bytes": b422b, "task_key": "t_met_422"}

    batch_id, run_id = "b_f3", "run_f3_mix"
    zp = make_bundle(tmp_path / "f3.zip", [c1, c2, c3, c4], batch_id=batch_id, run_id=run_id, stage="P1")
    tasks = [
        {"task_key": "t_enum_404", "tool": c1["tool_name"], "mode": "paginate_publisher_apps", "params": c1["params"], "context": {"seed_key": "enum_404_seed"}},
        {"task_key": "t_det_422", "tool": c2["tool_name"], "mode": "single_call", "params": p_d1, "context": {"unified_app_id": cand_a}},
        {"task_key": "t_det_404", "tool": c3["tool_name"], "mode": "single_call", "params": p_d2, "context": {"unified_app_id": cand_b}},
        {"task_key": "t_met_422", "tool": c4["tool_name"], "mode": "single_call", "params": p_m, "context": {"window_type": "cumulative_2010", "requested_ids": [cand_a, cand_b]}},
    ]
    wo = make_work_order(batch_id, run_id, tasks, stage="P1")
    res = ingest.verify_and_ingest(zp, db, work_order=wo, raw_archive_dir=tmp_path / "arch_f3", quarantine_dir=tmp_path / "q_f3")
    assert res["ok"] is True

    conn = db_connect(db)
    cov = conn.execute("SELECT * FROM st_publisher_coverage WHERE batch_id=? AND seed_key='enum_404_seed'", (batch_id,)).fetchone()
    assert cov["coverage_status"] == "not_enumerable"

    pages = [dict(r) for r in conn.execute("SELECT * FROM st_store_pages WHERE batch_id=? ORDER BY page_id", (batch_id,))]
    assert len(pages) == 2 and all(p["store_hit_status"] == "fetch_failed" for p in pages)

    mrows = [dict(r) for r in conn.execute("SELECT * FROM st_app_metrics WHERE batch_id=? AND metric_name='revenue'", (batch_id,))]
    assert len(mrows) == 2 and all(m["value_status"] == "fetch_failed" and m["raw_value"] is None and m["is_requested"] == 1 for m in mrows)
    assert all(m["not_requested_reason"] is None for m in mrows)  # fetch_failed 绝不改标 not_requested

    audits = [dict(r) for r in conn.execute("SELECT * FROM st_call_audit WHERE batch_id=? ORDER BY call_seq", (batch_id,))]
    assert [a["error_class"] for a in audits] == ["http_404", "http_422", "http_404", "http_422"]
    assert all(a["outcome"] == "error" and a["raw_relpath"].endswith(".txt") for a in audits)

    # 永久 404/422 在断点续跑中视为终态不再重排（§6.8.2）
    ledger_for_resume = [{"task_key": a["task_key"], "outcome": a["outcome"], "error_class": a["error_class"], "tool_name": a["tool_name"], "error_message": a["error_message"]} for a in audits]
    assert parsers.resumable_task_keys(tasks, ledger_for_resume) == []
    conn.close()


def test_failure_7_empty_metrics_and_fetch_failed_candidate_left_join_preserved(tmp_path: Path):
    db = tmp_path / "f7.sqlite"
    batch_id = "b_f7"
    cand_a, cand_b, cand_skip = "a1" + "0" * 22, "b2" + "0" * 22, "c3" + "0" * 22

    # 写入 st_p1_candidates（2 个非 skip + 1 个 skip）
    n_cand = ingest.upsert_p1_candidates(
        db,
        batch_id,
        [
            {"unified_app_id": cand_a, "selection_tier": "must_p1", "candidate_source": "ads02_signed_csv"},
            {"unified_app_id": cand_b, "selection_tier": "must_p1", "candidate_source": "ads02_signed_csv"},
            {"unified_app_id": cand_skip, "selection_tier": "skip", "candidate_source": "ads02_signed_csv"},
        ],
    )
    assert n_cand == 3

    # 指标：喂 S5 call10 {"data":[]}（下载、收入各一次）；候选 B 的 P1 详情喂 422 fetch_failed；候选 A 给一份正常详情
    call10_b = probe_bytes("s5_call10_metrics_empty")
    assert json.loads(call10_b.decode("utf-8")) == {"data": []}
    non_skip_ids = [cand_a, cand_b]
    m_params_dl = {"metric": "downloads", "unified_app_ids": non_skip_ids, "start_date": "2010-01-01", "end_date": "2026-11-30"}
    m_params_rev = {"metric": "revenue", "unified_app_ids": non_skip_ids, "start_date": "2010-01-01", "end_date": "2026-11-30"}

    calls = [
        {"tool_name": "sensortower-get-app-performance-metrics", "params": m_params_dl, "raw_bytes": call10_b, "task_key": "t_dl"},
        {"tool_name": "sensortower-get-app-performance-metrics", "params": m_params_rev, "raw_bytes": call10_b, "task_key": "t_rev"},
    ]
    detail_a_b, task_a = detail_call(probe_bytes("s1_02_ios_gh"), task_key="t_p1_a", unified_app_id=cand_a)
    calls.append(detail_a_b)

    b422 = probe_bytes("s6_07_422_empty_id_txt")
    p_b_detail = {"app_id": "1528285614", "country": "US"}
    calls.append({"tool_name": "sensortower-get-sub-app-details", "params": p_b_detail, "outcome": "error", "raw_bytes": b422, "task_key": "t_p1_b_fail"})
    task_b = {"task_key": "t_p1_b_fail", "tool": "sensortower-get-sub-app-details", "mode": "single_call", "params": p_b_detail, "context": {"unified_app_id": cand_b}}

    tasks = [
        {"task_key": "t_dl", "tool": "sensortower-get-app-performance-metrics", "mode": "single_call", "params": m_params_dl, "context": {"window_type": "cumulative_2010", "requested_ids": non_skip_ids}},
        {"task_key": "t_rev", "tool": "sensortower-get-app-performance-metrics", "mode": "single_call", "params": m_params_rev, "context": {"window_type": "cumulative_2010", "requested_ids": non_skip_ids}},
        task_a,
        task_b,
    ]
    # 修正 task_a 的 task_key 对应
    calls[2]["task_key"] = task_a["task_key"]
    zp = make_bundle(tmp_path / "f7.zip", calls, batch_id=batch_id, run_id="run_f7", stage="P2")
    wo = make_work_order(batch_id, "run_f7", tasks, stage="P2")
    res = ingest.verify_and_ingest(zp, db, work_order=wo, raw_archive_dir=tmp_path / "arch_f7", quarantine_dir=tmp_path / "q_f7")
    assert res["ok"] is True

    conn = db_connect(db)
    # 纯 SQL LEFT JOIN（C1 一款一行双透视；B1 候选 LEFT JOIN 详情）实查
    c1_sql = conn.execute(
        """
        SELECT c.unified_app_id,
               md.raw_value AS dl_raw, md.value_status AS dl_status,
               mr.raw_value AS rev_raw, mr.value_status AS rev_status
        FROM st_p1_candidates c
        LEFT JOIN st_app_metrics md ON c.batch_id = md.batch_id AND c.unified_app_id = md.unified_app_id AND md.window_type='cumulative_2010' AND md.metric_name='downloads'
        LEFT JOIN st_app_metrics mr ON c.batch_id = mr.batch_id AND c.unified_app_id = mr.unified_app_id AND mr.window_type='cumulative_2010' AND mr.metric_name='revenue'
        WHERE c.batch_id = ? AND c.selection_tier != 'skip'
        ORDER BY c.unified_app_id
        """,
        (batch_id,),
    ).fetchall()
    assert len(c1_sql) == 2  # C1 行数 == 非 skip 候选总数（不是总候选 3）
    for r in c1_sql:
        assert r["dl_status"] == "no_data_in_window" and r["dl_raw"] is None
        assert r["rev_status"] == "no_data_in_window" and r["rev_raw"] is None

    b1_sql = conn.execute(
        """
        SELECT c.unified_app_id, p.page_id, p.store_hit_status, p.confirmed_country, p.is_primary_rep
        FROM st_p1_candidates c
        LEFT JOIN st_store_pages p ON c.batch_id = p.batch_id AND c.unified_app_id = p.unified_app_id
        WHERE c.batch_id = ? AND c.selection_tier != 'skip'
        ORDER BY c.unified_app_id, p.page_id
        """,
        (batch_id,),
    ).fetchall()
    assert len(b1_sql) == 2  # 本例每款一页，行数也恰等于候选数
    assert {r["unified_app_id"] for r in b1_sql} == {cand_a, cand_b}  # 100% 保留候选（含 fetch_failed 候选）
    by_c = {r["unified_app_id"]: r for r in b1_sql}
    assert by_c[cand_b]["store_hit_status"] == "fetch_failed"  # 候选 B 详情失败照录 fetch_failed
    assert all(r["is_primary_rep"] == 1 for r in b1_sql)

    # B1 纯逻辑导出助手与补记 3 校验函数同样保全
    cands = [dict(r) for r in conn.execute("SELECT * FROM st_p1_candidates WHERE batch_id=?", (batch_id,))]
    m_all = [dict(r) for r in conn.execute("SELECT * FROM st_app_metrics WHERE batch_id=?", (batch_id,))]
    p_all = [dict(r) for r in conn.execute("SELECT * FROM st_store_pages WHERE batch_id=?", (batch_id,))]
    c1_rec = parsers.build_c1_metric_records(cands, m_all, window_type="cumulative_2010")
    assert len(c1_rec) == 2 and all(r["downloads_status"] == "no_data_in_window" and r["downloads_raw"] is None for r in c1_rec)
    b1_rec = parsers.build_b1_page_records(cands, p_all)
    cov_check = parsers.validate_b1_candidate_coverage(b1_rec, cands)
    assert cov_check["ok"] is True and cov_check["covered_count"] == 2
    conn.close()


def test_failure_8_pagination_duplicate_ids_and_meta_count_drift(tmp_path: Path):
    def row(aid, name):
        return {"app_id": aid, "id": aid, "name": name, "publisher_id": PIDS["microfun"], "active": True}

    # 纯函数 1：跨页重复 ID（B 重复）→ 去重不双算、partial、pagination_drift_flag=1
    p1 = {"data": [row("appA", "A"), row("appB", "B")], "meta": {"count": 4}, "limit": 2, "offset": 0}
    p2_dup = {"data": [row("appB", "B"), row("appC", "C")], "meta": {"count": 4}, "limit": 2, "offset": 2}
    s_dup = parsers.summarize_p0_pages([p1, p2_dup], limit=2, queried_publisher_id=PIDS["microfun"])
    assert s_dup["coverage_status"] == "partial"
    assert s_dup["pagination_drift_flag"] == 1
    assert s_dup["rows_fetched"] == 4 and s_dup["unique_apps_fetched"] == 3
    assert "duplicate" in (s_dup["coverage_note"] or "")

    # 纯函数 2：非空页 meta.count 漂移（4→5 与 4→3 两个方向都不误判 complete）
    p2_mc5 = {"data": [row("appC", "C"), row("appD", "D")], "meta": {"count": 5}, "limit": 2, "offset": 2}
    p3_e = {"data": [row("appE", "E")], "meta": {"count": 5}, "limit": 2, "offset": 4}
    s_mc5 = parsers.summarize_p0_pages([p1, p2_mc5, p3_e], limit=2, queried_publisher_id=PIDS["microfun"])
    assert s_mc5["coverage_status"] == "partial" and s_mc5["pagination_drift_flag"] == 1

    p2_mc3_nonfull = {"data": [row("appC", "C")], "meta": {"count": 3}, "limit": 2, "offset": 2}
    s_mc3 = parsers.summarize_p0_pages([p1, p2_mc3_nonfull], limit=2, queried_publisher_id=PIDS["microfun"])
    # 虽然 unique=3 恰等于后一页 count=3，但因非空页 meta.count 不恒定仍须 partial + drift=1
    assert s_mc3["coverage_status"] == "partial" and s_mc3["pagination_drift_flag"] == 1

    # 纯函数正向对照：正常翻完判 complete、drift=0（两页非空 meta.count 恒为 3）
    p1_ok = {"data": [row("appA", "A"), row("appB", "B")], "meta": {"count": 3}, "limit": 2, "offset": 0}
    p2_ok = {"data": [row("appC", "C")], "meta": {"count": 3}, "limit": 2, "offset": 2}
    s_ok = parsers.summarize_p0_pages([p1_ok, p2_ok], limit=2, queried_publisher_id=PIDS["microfun"])
    assert s_ok["coverage_status"] == "complete" and s_ok["pagination_drift_flag"] == 0

    # 端到端入库 #8：重复 ID 页入库不双算、主体 coverage 落 partial + pagination_drift_flag=1
    def page_bytes(rows, count):
        return json.dumps({"meta": {"count": count, "estimates_period": "P30D"}, "data": rows}, ensure_ascii=False).encode("utf-8")

    # 用 24 位 hex 形式的 id 更像真实 unified ID（本测试直接用 hex 字符串）
    rA = {"app_id": "a" * 24, "id": "a" * 24, "name": "AppA", "publisher_id": PIDS["microfun"], "active": True}
    rB = {"app_id": "b" * 24, "id": "b" * 24, "name": "AppB", "publisher_id": PIDS["microfun"], "active": True}
    rC = {"app_id": "c" * 24, "id": "c" * 24, "name": "AppC", "publisher_id": PIDS["microfun"], "active": True}
    pg1 = page_bytes([rA, rB], 3)
    pg2_dup = page_bytes([rB, rC], 3)  # 第 2 页重复 rB，共取 4 行但只有 3 唯一（且 meta.count=3 != unique 4 行）
    pg2_drift = page_bytes([rC], 4)  # 第 2 页 meta.count 变 4（非空页 count 漂移）

    for label, pages_payloads in (("dup", [(pg1, 0), (pg2_dup, 2)]), ("mc_drift", [(pg1, 0), (pg2_drift, 2)])):
        calls, tasks = [], []
        for i, (pb, off) in enumerate(pages_payloads):
            c, t = p0_call(pb, PIDS["microfun"], f"mf_{label}", task_key=f"t_{label}_{i}", limit=2, offset=off)
            calls.append(c)
            tasks.append(t)
        batch_id, run_id = f"b_f8_{label}", f"run_f8_{label}"
        zp = make_bundle(tmp_path / f"f8_{label}.zip", calls, batch_id=batch_id, run_id=run_id, stage="P0")
        wo = make_work_order(batch_id, run_id, tasks, stage="P0")
        db = tmp_path / f"f8_{label}.sqlite"
        res = ingest.verify_and_ingest(zp, db, work_order=wo, raw_archive_dir=tmp_path / f"arch_{label}", quarantine_dir=tmp_path / "q")
        assert res["ok"] is True
        conn = db_connect(db)
        cov = conn.execute("SELECT * FROM st_publisher_coverage WHERE batch_id=?", (batch_id,)).fetchone()
        assert cov["coverage_status"] == "partial", (label, cov["coverage_note"])
        assert cov["pagination_drift_flag"] == 1
        obs_cnt = conn.execute("SELECT COUNT(*) FROM st_publisher_app_observations WHERE batch_id=?", (batch_id,)).fetchone()[0]
        if label == "dup":
            assert cov["rows_fetched"] == 4
            assert cov["unique_apps_fetched"] == 3 and obs_cnt == 3  # 取 4 行含重复 rB，去重不双算只存 3 条
        else:
            assert cov["rows_fetched"] == 3  # 第 1 页 2 行 + 第 2 页 1 行
            assert obs_cnt == 3  # rA, rB, rC 三唯一
        conn.close()


# ---------------------------------------------------------------------------
# 入库幂等、run_id 冲突硬拦、rebuild-db CLI 与 source_call_id 反查、补记纯逻辑
# ---------------------------------------------------------------------------


def test_ingest_idempotent_skip_and_same_run_different_sha_hard_blocked(tmp_path: Path):
    db = tmp_path / "idem.sqlite"
    raw_b = probe_bytes("s3_16_greenpixel")
    run_id = "run_idem_fixed"
    batch_id = "b_idem"
    c1, t1 = p0_call(raw_b, PIDS["greenpixel"], "gp", ts="2026-12-28T10:00:00Z")
    zp1 = make_bundle(tmp_path / "z1.zip", [c1], batch_id=batch_id, run_id=run_id, stage="P0")
    wo = make_work_order(batch_id, run_id, [t1])

    r1 = ingest.verify_and_ingest(zp1, db, work_order=wo, raw_archive_dir=tmp_path / "arch", quarantine_dir=tmp_path / "q")
    assert r1["status"] == "ingested"
    dump_after_1 = ingest.dump_all_tables(db)

    # 同 run_id + 同整包 SHA（把 zip 字节原样复制到另一路径再投，排除路径因素）→ 幂等跳过零写入
    zp1_copy = tmp_path / "inbox_copy" / "z1_copy.zip"
    zp1_copy.parent.mkdir()
    zp1_copy.write_bytes(zp1.read_bytes())
    r2 = ingest.verify_and_ingest(zp1_copy, db, work_order=wo, raw_archive_dir=tmp_path / "arch", quarantine_dir=tmp_path / "q")
    assert r2["status"] == "skipped_duplicate_run" and r2["ok"] is True
    assert ingest.dump_all_tables(db) == dump_after_1

    # 同 run_id + 不同整包内容（改 payload 使 zip SHA 不同）→ 硬拦 RunConflictError 且全库逐字节不变
    payload2 = json.loads(raw_b.decode("utf-8"))
    payload2["data"] = payload2["data"][:5]
    payload2["meta"]["count"] = 5
    raw2 = json.dumps(payload2, ensure_ascii=False).encode("utf-8")
    zp2 = make_bundle(tmp_path / "z2_conflict.zip", [dict(c1, raw_bytes=raw2)], batch_id=batch_id, run_id=run_id, stage="P0")
    zp2_copy = tmp_path / "inbox_copy" / "z2_conflict_copy.zip"
    zp2_copy.write_bytes(zp2.read_bytes())

    with pytest.raises(RunConflictError):
        ingest.verify_and_ingest(zp2_copy, db, work_order=wo, raw_archive_dir=tmp_path / "arch", quarantine_dir=tmp_path / "q")
    assert ingest.dump_all_tables(db) == dump_after_1  # SQLite 零写入回滚
    meta_on_disk = json.loads((tmp_path / "arch" / batch_id / run_id / "archive_meta.json").read_text(encoding="utf-8"))
    assert meta_on_disk["bundle_sha256"] == r1["bundle_sha256"]  # 原归档未被覆盖


def test_rebuild_db_cli_and_ingest_order_independence_and_source_call_traceability(tmp_path: Path):
    batch_id = "b_e2e"
    env = dict(os.environ)
    env["PYTHONPATH"] = str(SRC_DIR) + (os.pathsep + env["PYTHONPATH"] if env.get("PYTHONPATH") else "")
    env["PYTHONDONTWRITEBYTECODE"] = "1"
    env["PYTHONIOENCODING"] = "utf-8"

    # 准备 6 张包覆盖 P0 三家重叠、P1 ok+失败、P2 指标+指标失败、枚举 404
    bundles_spec: list[tuple[Path, dict]] = []

    def add_p0(name, key, qpid, seed_key, ts):
        raw_b = probe_bytes(key)
        c, t = p0_call(raw_b, qpid, seed_key, task_key=f"t_{name}", ts=ts)
        run_id = f"run_e2e_{name}"
        zp = make_bundle(tmp_path / "zips" / f"{name}.zip", [c], batch_id=batch_id, run_id=run_id, stage="P0", packed_at_utc=ts)
        wo = make_work_order(batch_id, run_id, [t])
        bundles_spec.append((zp, wo))

    add_p0("cent", "s4_00b_century94", PIDS["century"], "century", "2026-12-28T08:00:00Z")
    add_p0("mc", "s5_call02_metacore", PIDS["metacore"], "metacore", "2026-12-28T08:10:00Z")
    add_p0("sc", "s5_call24_supercell", PIDS["supercell"], "supercell", "2026-12-28T08:20:00Z")

    # P1 包：1 个成功详情 + 1 个失败详情
    detail_raw = probe_bytes("s1_02_ios_gh")
    dc1, dt1 = detail_call(detail_raw, task_key="t_d1", unified_app_id=UIDS["gossip_harbor"], sub_canonical_country="US", ts="2026-12-28T09:00:00Z")
    p_fail = {"app_id": "com.mergegames.cookie", "country": "US"}
    dc2 = {"tool_name": "sensortower-get-sub-app-details", "params": p_fail, "outcome": "error", "raw_bytes": probe_bytes("s6_07_422_empty_id_txt"), "task_key": "t_d2", "started_at_utc": "2026-12-28T09:01:00Z", "finished_at_utc": "2026-12-28T09:01:05Z"}
    dt2 = {"task_key": "t_d2", "tool": "sensortower-get-sub-app-details", "mode": "single_call", "params": p_fail, "context": {"unified_app_id": "f" * 24}}
    zp_p1 = make_bundle(tmp_path / "zips" / "p1.zip", [dc1, dc2], batch_id=batch_id, run_id="run_e2e_p1", stage="P1", packed_at_utc="2026-12-28T09:05:00Z")
    bundles_spec.append((zp_p1, make_work_order(batch_id, "run_e2e_p1", [dt1, dt2], stage="P1")))

    # P2 包：revenue 正常 + downloads 失败（fetch_failed）
    req5 = [r["unified_app_id"] for r in REFS["s4_table_3_1_revenue_baseline"][:5]]
    mp_rev = {"metric": "revenue", "unified_app_ids": req5, "start_date": "2026-06-01", "end_date": "2026-11-30"}
    mp_dl = {"metric": "downloads", "unified_app_ids": req5, "start_date": "2010-01-01", "end_date": "2026-11-30"}
    mc1 = {"tool_name": "sensortower-get-app-performance-metrics", "params": mp_rev, "raw_bytes": probe_bytes("s4_a1_rev_unified"), "task_key": "t_mrev", "started_at_utc": "2026-12-28T10:00:00Z", "finished_at_utc": "2026-12-28T10:00:05Z"}
    # 注意 01_A1 含 10 行而请求 5 行会多插非请求 ID？parse_metrics_response 只遍历 requested_ids，故只写 5 行（正确）
    mc2 = {"tool_name": "sensortower-get-app-performance-metrics", "params": mp_dl, "outcome": "error", "raw_bytes": probe_bytes("s6_07_422_empty_id_txt"), "task_key": "t_mdl", "started_at_utc": "2026-12-28T10:01:00Z", "finished_at_utc": "2026-12-28T10:01:05Z"}
    zp_p2 = make_bundle(tmp_path / "zips" / "p2.zip", [mc1, mc2], batch_id=batch_id, run_id="run_e2e_p2", stage="P2", packed_at_utc="2026-12-28T10:05:00Z")
    mt1 = {"task_key": "t_mrev", "tool": "sensortower-get-app-performance-metrics", "mode": "single_call", "params": mp_rev, "context": {"window_type": "recent_6m", "requested_ids": req5}}
    mt2 = {"task_key": "t_mdl", "tool": "sensortower-get-app-performance-metrics", "mode": "single_call", "params": mp_dl, "context": {"window_type": "cumulative_2010", "requested_ids": req5}}
    bundles_spec.append((zp_p2, make_work_order(batch_id, "run_e2e_p2", [mt1, mt2], stage="P2")))

    shared_arch = tmp_path / "shared_raw_archive"
    qdir = tmp_path / "quarantine"
    db_fwd = tmp_path / "db_fwd.sqlite"
    db_rev = tmp_path / "db_rev.sqlite"

    for zp, wo in bundles_spec:
        r = ingest.verify_and_ingest(zp, db_fwd, work_order=wo, raw_archive_dir=shared_arch, quarantine_dir=qdir)
        assert r["ok"] is True
    for zp, wo in reversed(bundles_spec):
        r = ingest.verify_and_ingest(zp, db_rev, work_order=wo, raw_archive_dir=shared_arch, quarantine_dir=qdir)
        assert r["ok"] is True

    # 正序直接入库、逆序直接入库、rebuild-db 三者全 10 表逐位一致
    dump_fwd = ingest.dump_all_tables(db_fwd)
    assert dump_fwd == ingest.dump_all_tables(db_rev)

    db_rb = tmp_path / "db_rebuilt_func.sqlite"
    rb_res = ingest.rebuild_db(db_rb, shared_arch)
    assert rb_res["ok"] is True and rb_res["bundles_replayed"] == len(bundles_spec)
    assert canonical_dump_bytes(db_rb) == canonical_dump_bytes(db_fwd)

    # CLI rebuild-db 实跑（覆盖模块级命令入口与退出码）
    db_rb_cli = tmp_path / "db_rebuilt_cli.sqlite"
    proc = subprocess.run(
        [sys.executable, "-m", "st_rvd.ingest", "rebuild-db", "--db", str(db_rb_cli), "--raw-archive-dir", str(shared_arch)],
        cwd=str(tmp_path), env=env, capture_output=True, text=True, encoding="utf-8",
    )
    assert proc.returncode == 0, f"rebuild-db CLI failed: {proc.stdout} {proc.stderr}"
    assert canonical_dump_bytes(db_rb_cli) == canonical_dump_bytes(db_fwd)

    # 覆盖已有 DB 原子替换
    ingest.rebuild_db(db_rev, shared_arch)
    assert canonical_dump_bytes(db_rev) == canonical_dump_bytes(db_fwd)

    # 校验所有非空 source_call_id 100% 可反查到 st_call_audit 对应行
    conn = db_connect(db_rb_cli)
    tables_with_scid = [
        "st_publisher_coverage",
        "st_unified_apps",
        "st_publisher_app_observations",
        "st_sub_apps",
        "st_store_pages",
        "st_app_metrics",
    ]
    for t in tables_with_scid:
        bad = conn.execute(
            f"""
            SELECT COUNT(*) FROM {t} x
            WHERE x.batch_id = ? AND x.source_call_id IS NOT NULL AND NOT EXISTS (
                SELECT 1 FROM st_call_audit a
                WHERE a.batch_id = x.batch_id
                  AND a.run_id = substr(x.source_call_id, 1, instr(x.source_call_id, ':') - 1)
                  AND a.call_seq = CAST(substr(x.source_call_id, instr(x.source_call_id, ':') + 1) AS INTEGER)
            )
            """,
            (batch_id,),
        ).fetchone()[0]
        assert bad == 0, f"{t} has {bad} source_call_id values not traceable to st_call_audit"
    # fetch_failed 指标与页面仍在库
    assert conn.execute("SELECT COUNT(*) FROM st_app_metrics WHERE value_status='fetch_failed'").fetchone()[0] == len(req5)
    assert conn.execute("SELECT COUNT(*) FROM st_store_pages WHERE store_hit_status='fetch_failed'").fetchone()[0] == 1
    conn.close()


def test_supplement1_window_eligibility_and_activity_flag_decoupled():
    cutoff = "2026-11-30"
    # 只有截止日前更新日、无任何发行日 → release_date_unknown + pre_cutoff_activity_flag=1（不再并入 in_window）
    st, flag = parsers.compute_window_eligibility([], ["2026-08-01"], [None], cutoff)
    assert st == "release_date_unknown" and flag == 1

    # 发行日均在截止后 + 存在无发行日子包 + 有截止前活动 → release_date_unknown + flag=1
    st2, f2 = parsers.compute_window_eligibility(["2026-12-05"], ["2026-10-01"], ["2026-12-05", None], cutoff)
    assert st2 == "release_date_unknown" and f2 == 1

    # 发行日均在截止后 + 全部子包均有发行日（无 NULL 子包）→ post_cutoff_launch，活动 flag 独立记录
    st3, f3 = parsers.compute_window_eligibility(["2026-12-05"], ["2026-10-01"], ["2026-12-05", "2026-12-07"], cutoff)
    assert st3 == "post_cutoff_launch" and f3 == 1

    # 任一非空发行日 <= 截止 → in_window，活动 flag 独立
    st4, f4 = parsers.compute_window_eligibility(["2026-11-30", "2026-12-05"], ["2026-12-10"], ["2026-11-30"], cutoff)
    assert st4 == "in_window" and f4 == 0  # 活动日均 > cutoff 时 flag=0

    # 无任何日期 → release_date_unknown, 0
    st5, f5 = parsers.compute_window_eligibility([], [], [None], cutoff)
    assert st5 == "release_date_unknown" and f5 == 0


def test_supplement2_rep_selection_all_delisted_updated_first_and_active_rule():
    # 补记 2：候选没有任何 active=true 且 valid 非空子包 → 最后更新日优先压过国家覆盖/地区/iOS
    all_inactive_subs = [
        {"app_id": "com.android.old", "os": "android", "active": False, "valid_countries": ["US", "GB", "CA", "AU"], "canonical_country": "US", "updated_date": "2024-01-01T00:00:00Z"},
        {"app_id": "111", "os": "ios", "active": False, "valid_countries": [], "canonical_country": "US", "updated_date": "2025-06-01T00:00:00Z"},
        {"app_id": "222", "os": "ios", "active": False, "valid_countries": ["US"], "canonical_country": "US", "updated_date": None},
    ]
    chosen, reason = parsers.select_rep_sub_app(all_inactive_subs)
    assert str(chosen["app_id"]) == "111" and reason == "last_updated_desc_all_inactive"

    # 更新日相同再 prefer_ios
    tie_subs = [
        {"app_id": "com.a", "os": "android", "active": False, "valid_countries": [], "updated_date": "2025-06-01T00:00:00Z"},
        {"app_id": "999", "os": "ios", "active": False, "valid_countries": [], "updated_date": "2025-06-01T00:00:00Z"},
    ]
    ch2, _ = parsers.select_rep_sub_app(tie_subs)
    assert ch2["os"] == "ios"

    # 有现售有效子包时按 §6.7.4 原排序键：真 Microfun P0 的 Gossip Harbor 4 子包选 1623318294 + US
    mf = probe_json("s3_18_microfun")["data"]
    gh_row = next(r for r in mf if r["id"] == UIDS["gossip_harbor"])
    subs = (gh_row.get("ios_apps") or []) + (gh_row.get("android_apps") or [])
    assert len(subs) == 4
    chosen_gh, reason_gh = parsers.select_rep_sub_app(subs)
    assert str(chosen_gh["app_id"]) == "1623318294"
    c_gh = parsers.plan_initial_country(chosen_gh["canonical_country"], chosen_gh["valid_countries"])
    assert c_gh == "US"

    # CN 子包 6472696051 前置选 CN
    cn_sub = next(s for s in subs if str(s["app_id"]) == "6472696051")
    assert parsers.plan_initial_country(cn_sub["canonical_country"], cn_sub["valid_countries"]) == "CN"

    # preferred_sub_app_id 直接采用
    ch_pref, r_pref = parsers.select_rep_sub_app(subs, preferred_sub_app_id="6472696051")
    assert str(ch_pref["app_id"]) == "6472696051" and r_pref == "ads02_preferred_sub_app"


def test_pure_p1_country_selection_and_fallback_ru_package():
    g09 = json.loads((SYN / "p0_synthetic_g09_subs.json").read_text(encoding="utf-8"))

    # 肥鵝合成 P0：选 6756707358 + TW，一次命中（S2 08 真回包）
    feie_subs = g09["feie_food_street"]
    ch, _ = parsers.select_rep_sub_app(feie_subs)
    assert str(ch["app_id"]) == "6756707358"
    c_init = parsers.plan_initial_country(ch["canonical_country"], ch["valid_countries"])
    assert c_init == "TW"
    st_feie, conf_feie = parsers.classify_store_hit(probe_json("s2_08_6756707358_tw"), c_init, ch["canonical_country"])
    assert st_feie.startswith("hit_") and conf_feie == "TW"

    # .ru 包：首查 US（S2 09 available 含 US 但 valid=["RU"], country_release_date=null）→ 未命中；回退 RU（S2 10）→ hit_canonical_fallback
    ru_sub = g09["merge_restyle_ru"][0]
    c1 = parsers.plan_initial_country(ru_sub["canonical_country"], ru_sub["valid_countries"])
    # 无 preferred_country 时 US 不在 valid（["RU"]）→ canon RU 在 valid 会选 RU；G09 ③ 指定首查 US（模拟 US 优先/人工指定 US）
    c1_sim = "US"
    j1 = probe_json("s2_09_ru_pkg_us")
    assert "US" in (j1.get("available_countries") or []) and j1["valid_countries"] == ["RU"] and j1["country_release_date"] is None
    p1 = parsers.plan_p1_first_lookup(j1, c1_sim, ru_sub["canonical_country"])
    assert p1["store_hit_status"] == "miss_fallback_exhausted" and p1["confirmed_country"] is None
    assert p1["need_fallback"] is True and p1["next_country"] == "RU"

    j2 = probe_json("s2_10_ru_pkg_ru")
    fin = parsers.plan_p1_after_fallback(j2, p1["next_country"], ru_sub["canonical_country"])
    assert fin == {"store_hit_status": "hit_canonical_fallback", "confirmed_country": "RU"}
    row2 = parsers.parse_store_page(j2, requested_country="RU", unified_app_id="1" * 24, sub_canonical_country="RU")
    assert row2["store_hit_status"] == "hit_canonical_fallback" and row2["confirmed_country"] == "RU"
    assert row2["derived_store_url"] and row2["derived_url_note"] == C.DERIVED_URL_NOTE


def test_supplement3_b1_multi_row_coverage_rule_and_supplement4_sentinel_warning():
    cands = [
        {"unified_app_id": "u1", "selection_tier": "must_p1", "planned_rep_sub_app_id": "s1", "planned_country": "US"},
        {"unified_app_id": "u2", "selection_tier": "must_p1", "planned_rep_sub_app_id": "s2", "planned_country": "US"},
        {"unified_app_id": "u_skip", "selection_tier": "skip"},
    ]
    pages = [
        {"page_id": "s1:US", "unified_app_id": "u1", "sub_app_id": "s1", "is_primary_rep": 1, "store_hit_status": "miss_fallback_exhausted"},
        {"page_id": "s1:GB", "unified_app_id": "u1", "sub_app_id": "s1", "is_primary_rep": 0, "store_hit_status": "hit_other_valid_fallback"},
        {"page_id": "s2:US", "unified_app_id": "u2", "sub_app_id": "s2", "is_primary_rep": 1, "store_hit_status": "fetch_failed"},
    ]
    b1_recs = parsers.build_b1_page_records(cands, pages)
    assert len(b1_recs) == 3  # B1 允许一款多行，不拿行数等于候选数当判据
    chk = parsers.validate_b1_candidate_coverage(b1_recs, cands)
    assert chk["ok"] is True and chk["covered_count"] == 2 and chk["expected_count"] == 2

    # 若缺 is_primary_rep=1 则校验能发现
    bad_pages = [dict(p, is_primary_rep=0) for p in pages]
    chk_bad = parsers.validate_b1_candidate_coverage(parsers.build_b1_page_records(cands, bad_pages), cands)
    assert chk_bad["ok"] is False and chk_bad["bad_primary_counts"]

    # 补记 4：正式采集哨兵偏差 >0.01 只记 sentinel_drift_warning，不改原值、不阻断交付；离线 strict 仍严格
    base_val = float(Decimal("621898001.17"))
    drifted_rows = [{"unified_app_id": C.GOSSIP_HARBOR_UNIFIED_ID, "metric_name": "revenue", "value_status": "positive_value", "raw_value": round(base_val + 1.25, 2)}]
    orig_raw_value = drifted_rows[0]["raw_value"]
    out_formal = parsers.check_revenue_sentinel(drifted_rows, strict=False)
    assert out_formal["ok"] is True and out_formal["warning"] is not None
    assert out_formal["warning"]["warning_type"] == "sentinel_drift_warning"
    assert drifted_rows[0]["raw_value"] == orig_raw_value  # 未篡改原值
    out_strict = parsers.check_revenue_sentinel(drifted_rows, strict=True)
    assert out_strict["ok"] is False and out_strict["warning"] is None  # 离线金样严格口径不误报 warning、判 ok=False


def test_pure_soft_cap_500_result_size_ladder_and_error_matrix():
    # 500 行软护栏（#6 / G05 纯逻辑）：meta.count=2825、allow_large_full_enum=False → 存首包后停、partial + soft_page_cap_paused
    rows_100 = [{"app_id": f"{i:024x}", "id": f"{i:024x}", "name": f"App{i}", "publisher_id": "5614b2f53f07e2077c000059"} for i in range(100)]
    page0 = {"data": rows_100, "meta": {"count": 2825}, "limit": 100, "offset": 0}
    s_soft = parsers.summarize_p0_pages([page0], limit=100, soft_cap_rows=500, allow_large_full_enum=False)
    assert s_soft["coverage_status"] == "partial"
    assert s_soft["stopped_reason"] == "soft_page_cap_paused"
    assert s_soft["soft_page_cap_paused"] is True and s_soft["paused_pending_scope_decision"] is True

    # 100 行整除后空尾页 data=[], meta.count=0 → complete 不误报漂移（G05 纯逻辑）
    p_full = {"data": rows_100, "meta": {"count": 100}, "limit": 100, "offset": 0}
    p_empty_tail = {"data": [], "meta": {"count": 0}, "limit": 100, "offset": 100}
    s_empty_tail = parsers.summarize_p0_pages([p_full, p_empty_tail], limit=100)
    assert s_empty_tail["coverage_status"] == "complete" and s_empty_tail["pagination_drift_flag"] == 0
    assert s_empty_tail["unique_apps_fetched"] == 100 and s_empty_tail["rows_fetched"] == 100

    # Result size 超限降档（#5 纯逻辑）：100→50→25→10，10 仍超限返回 None → failed
    err_size = "Tool invocation failed: Result size 1494268 exceeds limit of 1000000 bytes"
    c_size = parsers.classify_error(err_size, tool_name="sensortower-get-publisher-apps")
    assert c_size["error_class"] == "result_size_exceeded" and c_size["action"] == "reduce_limit" and c_size["retryable"] is True
    assert parsers.next_limit_after_size_error(200) == 100
    cur = 100
    seen_limits = []
    while cur is not None:
        seen_limits.append(cur)
        cur = parsers.next_limit_after_size_error(cur, [100, 50, 25, 10])
    assert seen_limits == [100, 50, 25, 10]
    s_fail = parsers.summarize_p0_pages([], hard_failed=True)
    assert s_fail["coverage_status"] == "failed"

    # MCP 入参校验错 0 重试立即停单修 planner（区别于 Result size 降档）
    c_in = parsers.classify_error(probe_bytes("s6_09_limit201_input_error_txt"), tool_name="sensortower-get-publisher-apps")
    assert c_in["error_class"] == "input_validation_error" and c_in["max_retries"] == 0 and c_in["action"] == "stop_order_fix_planner"

    # 429 / 5xx / 超时 / 401 / 403 分类与熔断阈值纯状态机（#1/#4 纯逻辑部分；云端执行循环留 B3）
    for msg in ("Sensor Tower API returned HTTP 401: Unauthorized", "Sensor Tower API returned HTTP 403: Forbidden"):
        ci = parsers.classify_error(msg, tool_name="sensortower-get-sub-app-details")
        assert ci["action"] == "circuit_breaker" and ci["stop_scope"] == "global" and ci["max_retries"] == 0

    t429 = parsers.CircuitBreakerTracker()
    c429 = parsers.classify_error("Sensor Tower API returned HTTP 429: Too Many Requests", tool_name="sensortower-get-publisher-apps")
    assert c429["backoff_seconds"] == [15, 45]
    assert t429.record(c429)["tripped"] is False
    assert t429.backoff_delay(1) == 15 and t429.backoff_delay(2) == 45 and t429.backoff_delay(3) is None
    assert t429.record(c429)["tripped"] is True and t429.state()["stopped_reason"] == "circuit_breaker"

    t5xx = parsers.CircuitBreakerTracker()
    c503 = parsers.classify_error("Sensor Tower API returned HTTP 503: Service Unavailable", tool_name="sensortower-get-publisher-apps")
    cto = parsers.classify_error("Request timed out after 30s", tool_name="sensortower-get-publisher-apps")
    assert c503["error_class"] == "http_5xx" and cto["error_class"] == "timeout"
    assert t5xx.record(c503)["tripped"] is False
    assert t5xx.record(cto)["tripped"] is False
    assert t5xx.record(c503)["tripped"] is True  # 累计 3 次 5xx/超时触发熔断
