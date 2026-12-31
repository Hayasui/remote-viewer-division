"""B2 验收测试（二）：A/B/C CSV 导出文件级验收、哨兵补记 4、近期窗开关与离线端到端 CLI 全链。

覆盖派工单 B2 第三节验收点：
- #7 文件级 CSV：`fetch_failed` / `not_requested` 候选 100% 保留，UTF-8-SIG（BOM）、标准双引号转义往返一致；
  补记 3：`B1` 去重 `unified_app_id` 覆盖非 `skip` 候选 100% 且每候选恰一条 `is_primary_rep=1`（允许一款多行），
  `C1`/`C2`（开启时）一款一行、行数等于非 `skip` 候选数；
- 补记 4：离线 G01 严格 0.00 通过（`--strict-sentinel`）；正式模式偏差 >0.01 只记 `sentinel_drift_warning` 写入批次清单
  与覆盖报告（含 `C3` 与披露文），原值不篡改、不阻断交付；同一漂移数据开 strict 判不通过；
- `recent_enabled=false` 不输出 `C2`；`skip_p2_for_post_cutoff` 只跳 `post_cutoff_launch` 而 `release_date_unknown` 必送审；
  补记 1 `window_eligibility` 与 `pre_cutoff_activity_flag` 在 CSV 独立呈现；
- 离线 `plan → verify-bundle → ingest → export → rebuild-db` CLI 子进程全链 0 错；`source_call_id` 100% SQL 反查；
  `batch_manifest.json` 每文件字节/SHA-256/行数独立复算匹配（篡改可检出）；`rebuild-db` 后与直入库全 10 表逐位一致、CSV 逐字节一致。
"""

from __future__ import annotations

import csv
import hashlib
import io
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import zipfile
from collections import Counter
from decimal import Decimal
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
SRC_DIR = REPO_ROOT / "st_pipeline" / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from st_rvd import constants as C, exporter, ingest, parsers, planner, verifier  # noqa: E402

FIXTURES = Path(__file__).resolve().parent / "fixtures"
REFS = json.loads((FIXTURES / "golden_refs" / "probe_refs.json").read_text(encoding="utf-8"))
PROBE_ROOT = REPO_ROOT / REFS["probe_root_rel"]
PIDS = REFS["publisher_ids"]
UIDS = REFS["unified_ids"]


# ---------------------------------------------------------------------------
# 自包含辅助
# ---------------------------------------------------------------------------


def probe_bytes(key: str) -> bytes:
    return (PROBE_ROOT / REFS["files"][key]).read_bytes()


def probe_json(key: str) -> dict:
    return json.loads(probe_bytes(key).decode("utf-8"))


def _safe_entity(s: str) -> str:
    return "".join(ch if (ch.isalnum() or ch in "._-") else "_" for ch in str(s))[:56]


def make_bundle(
    zip_path: Path,
    calls: list[dict],
    *,
    batch_id: str,
    run_id: str,
    stage: str,
    stopped_reason: str = "completed",
    packed_at_utc: str = "2026-12-28T12:00:00Z",
) -> Path:
    zip_path.parent.mkdir(parents=True, exist_ok=True)
    entries: dict[str, bytes] = {}
    mfiles: list[dict] = []
    ledger_rows: list[dict] = []
    n_ok = n_err = 0

    for idx, call in enumerate(calls):
        cs = idx + 1
        canon_tool = C.canonical_tool_name(call["tool_name"])
        outcome = call.get("outcome", "ok")
        short_tool = C.TOOL_SHORT_NAMES.get(canon_tool, "tool")
        entity = _safe_entity(call.get("entity_key") or f"e{cs}")
        ts = call.get("finished_at_utc") or f"2026-12-28T12:{cs:02d}:00Z"

        if outcome == "ok":
            n_ok += 1
            ext = ".json"
            raw_b = call["raw_bytes"] if "raw_bytes" in call else json.dumps(call["payload"], ensure_ascii=False, separators=(",", ":")).encode("utf-8")
            capture_mode = call.get("capture_mode", "harness_spillover_copied")
            err_msg = None
            err_cls = None
        else:
            n_err += 1
            ext = ".txt"
            raw_b = call["raw_bytes"] if "raw_bytes" in call else str(call.get("error_message", "error")).encode("utf-8")
            capture_mode = call.get("capture_mode", "error_text")
            err_msg = call.get("error_message", raw_b.decode("utf-8", errors="replace"))
            err_cls = call.get("error_class")

        raw_rel = f"raw/{cs:04d}_{stage}_{short_tool}_{entity}{ext}"
        entries[raw_rel] = raw_b
        sha = verifier.sha256_bytes(raw_b)
        mfiles.append({"relpath": raw_rel, "bytes": len(raw_b), "sha256": sha, "call_seq": cs, "capture_mode": capture_mode})
        ledger_rows.append(
            {
                "call_seq": cs,
                "run_id": run_id,
                "task_key": call["task_key"],
                "attempt": int(call.get("attempt") or 1),
                "tool_name": canon_tool,
                "params_json": json.dumps(call.get("params") or {}, ensure_ascii=False, sort_keys=True),
                "started_at_utc": call.get("started_at_utc", ts),
                "finished_at_utc": ts,
                "elapsed_ms": call.get("elapsed_ms", 8000),
                "outcome": outcome,
                "error_class": err_cls,
                "error_message": err_msg,
                "raw_relpath": raw_rel,
                "raw_bytes": len(raw_b),
                "raw_sha256": sha,
                "capture_mode": capture_mode,
                "summary_counts": call.get("summary_counts") or {},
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
        "runner_version": "b2-offline-sim-1.0",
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


def run_cli(*cli_args: object, expect_rc: int | None = 0) -> subprocess.CompletedProcess:
    env = dict(os.environ)
    env["PYTHONPATH"] = str(SRC_DIR) + (os.pathsep + env["PYTHONPATH"] if env.get("PYTHONPATH") else "")
    env["PYTHONDONTWRITEBYTECODE"] = "1"
    env["PYTHONIOENCODING"] = "utf-8"
    proc = subprocess.run(
        [sys.executable, "-m", "st_rvd.cli", *[str(a) for a in cli_args]],
        cwd=str(REPO_ROOT),
        env=env,
        capture_output=True,
        text=True,
        encoding="utf-8",
    )
    if expect_rc is not None:
        assert proc.returncode == expect_rc, f"CLI {cli_args[:3]} rc={proc.returncode} expected {expect_rc}\nstdout={proc.stdout}\nstderr={proc.stderr}"
    return proc


def read_csv_sig(path: Path) -> tuple[list[dict[str, str]], str]:
    raw = path.read_bytes()
    assert raw.startswith(b"\xef\xbb\xbf"), f"missing UTF-8-SIG BOM: {path}"
    text = raw.decode("utf-8-sig")
    rows = list(csv.DictReader(io.StringIO(text, newline="")))
    return rows, text


def write_csv(path: Path, rows: list[dict[str, object]], header: list[str]) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", encoding="utf-8-sig", newline="") as f:
        w = csv.DictWriter(f, fieldnames=header, lineterminator="\r\n")
        w.writeheader()
        for r in rows:
            w.writerow({k: r.get(k, "") for k in header})
    return path


def make_wo(batch_id: str, run_id: str, stage: str, tasks: list[dict], policy_extra: dict | None = None) -> dict:
    pol = dict(C.DEFAULT_POLICY)
    pol["recent_enabled"] = True
    if policy_extra:
        pol.update(policy_extra)
    return {
        "schema_version": C.WORK_ORDER_SCHEMA_VERSION,
        "batch_id": batch_id,
        "run_id": run_id,
        "stage": stage,
        "created_at_utc": "2026-12-28T09:00:00Z",
        "pipeline_version": "st-rvd-b2-1.0.0",
        "authorization_ref": "OFFLINE-B2-EXPORT-TEST",
        "authorized_call_cap": 300,
        "budget_cap_calls": 30,
        "policy": pol,
        "tasks": tasks,
    }


# ---------------------------------------------------------------------------
# #7 CSV 文件级 + 补记 3 + UTF-8-SIG / 双引号转义
# ---------------------------------------------------------------------------


def test_failure_7_csv_file_left_join_addendum3_fetch_failed_not_requested_utf8_and_quotes(tmp_path: Path):
    bid = "b_f7_csv"
    db = tmp_path / "db" / "f7.sqlite"
    qdir = tmp_path / "q"
    arch = tmp_path / "arch"

    cand_a, cand_b, cand_c, cand_skip = "a1" + "0" * 22, "b2" + "0" * 22, "c3" + "0" * 22, "d4" + "0" * 22
    non_skip_ids = {cand_a, cand_b, cand_c}
    nasty_note = '备注 "含双引号", 逗号\n第二行与中文'

    # 1) P2 指标：对 cand_a / cand_b 请求但 S5 call10 全空 `{"data":[]}` → no_data_in_window（不补 0）；cand_c 不请求 → not_requested
    empty_b = probe_bytes("s5_call10_metrics_empty")
    m_tasks = []
    m_calls = []
    for mname in ("downloads", "revenue"):
        params = {"metric": mname, "unified_app_ids": [cand_a, cand_b], "os": "unified", "start_date": "2010-01-01", "end_date": "2026-11-30", "aggregate": True}
        tk = f"t_f7_m_{mname}"
        m_tasks.append({"task_key": tk, "tool": "sensortower-get-app-performance-metrics", "mode": "single_call", "params": params, "context": {"window_type": "cumulative_2010", "requested_ids": [cand_a, cand_b]}})
        m_calls.append({"tool_name": "sensortower-get-app-performance-metrics", "params": params, "raw_bytes": empty_b, "task_key": tk})
    wo_p2 = make_wo(bid, "run_f7_p2", "P2", m_tasks)
    zp_p2 = make_bundle(tmp_path / "f7_p2.zip", m_calls, batch_id=bid, run_id="run_f7_p2", stage="P2")
    assert ingest.verify_and_ingest(zp_p2, db, work_order=wo_p2, raw_archive_dir=arch, quarantine_dir=qdir)["ok"] is True

    # 2) P1 页面：cand_a 给 2 个不同 page_id（一款两行，验补记 3 不丢款也不误判）；cand_b 给 422 fetch_failed；cand_c 不给页面（not_requested）
    p1_calls, p1_tasks = [], []
    for key, tk in (("s1_02_ios_gh", "t_f7_a_ios"), ("s1_04_android_gh", "t_f7_a_and")):
        raw_b = probe_bytes(key)
        obj = json.loads(raw_b.decode("utf-8"))
        params = {"app_id": obj["app_id"], "country": obj["country"]}
        p1_calls.append({"tool_name": "sensortower-get-sub-app-details", "params": params, "raw_bytes": raw_b, "task_key": tk})
        p1_tasks.append({"task_key": tk, "tool": "sensortower-get-sub-app-details", "mode": "sub_app_with_fallback", "params": params, "context": {"unified_app_id": cand_a, "sub_canonical_country": "US", "is_primary_rep": 1}})
    b422 = probe_bytes("s6_07_422_empty_id_txt")
    pb_fail = {"app_id": "1528285614", "country": "US"}
    p1_calls.append({"tool_name": "sensortower-get-sub-app-details", "params": pb_fail, "outcome": "error", "raw_bytes": b422, "task_key": "t_f7_b_fail"})
    p1_tasks.append({"task_key": "t_f7_b_fail", "tool": "sensortower-get-sub-app-details", "mode": "sub_app_with_fallback", "params": pb_fail, "context": {"unified_app_id": cand_b, "is_primary_rep": 1}})
    wo_p1 = make_wo(bid, "run_f7_p1", "P1", p1_tasks)
    zp_p1 = make_bundle(tmp_path / "f7_p1.zip", p1_calls, batch_id=bid, run_id="run_f7_p1", stage="P1")
    assert ingest.verify_and_ingest(zp_p1, db, work_order=wo_p1, raw_archive_dir=arch, quarantine_dir=qdir)["ok"] is True

    # 3) 候选 CSV 入库（cand_c、cand_skip 不在 P0 目录内，走 --explicit-registered-id 显式登记入口）
    header = ["batch_id", "unified_app_id", "candidate_source", "selection_tier", "preferred_sub_app_id", "preferred_country", "ads02_note", "approved_at_utc"]
    crows = [
        {"batch_id": bid, "unified_app_id": cand_a, "candidate_source": "ads02_signed_csv", "selection_tier": "must_p1", "ads02_note": "主候选", "approved_at_utc": "2026-12-29T00:00:00Z"},
        {"batch_id": bid, "unified_app_id": cand_b, "candidate_source": "ads02_signed_csv", "selection_tier": "must_p1", "ads02_note": nasty_note, "approved_at_utc": "2026-12-29T00:00:00Z"},
        {"batch_id": bid, "unified_app_id": cand_c, "candidate_source": "ads02_signed_csv", "selection_tier": "must_p1", "ads02_note": "未请求候选", "approved_at_utc": "2026-12-29T00:00:00Z"},
        {"batch_id": bid, "unified_app_id": cand_skip, "candidate_source": "ads02_signed_csv", "selection_tier": "skip", "ads02_note": "Ads02 圈选排除", "approved_at_utc": "2026-12-29T00:00:00Z"},
    ]
    cpath = write_csv(tmp_path / "cands.csv", crows, header)
    run_cli("validate-candidates", "--db", db, "--batch-id", bid, "--candidates-csv", cpath, "--explicit-registered-id", cand_c, "--explicit-registered-id", cand_skip)
    run_cli("ingest-candidates", "--db", db, "--csv", cpath, "--batch-id", bid, "--explicit-registered-id", cand_c, "--explicit-registered-id", cand_skip)

    # 4) 通过 B2 CLI `export` 子进程导出
    out_dir = tmp_path / "out_f7"
    run_cli("export", "--db", db, "--out-dir", out_dir, "--batch-id", bid)

    # ---- B1 文件级断言（补记 3） ----
    b1_rows, b1_text = read_csv_sig(out_dir / exporter.B_DIR / exporter.B1_FILENAME)
    assert len(b1_rows) == 4 and len(b1_rows) != len(non_skip_ids)  # cand_a 2 行 + cand_b 1 + cand_c 1 = 4 != 3
    assert {r["unified_app_id"] for r in b1_rows} == non_skip_ids  # 去重覆盖非 skip 100%，且 cand_skip 不在其中
    prim_cnt = Counter(r["unified_app_id"] for r in b1_rows if int(r["is_primary_rep"]) == 1)
    assert prim_cnt == Counter({uid: 1 for uid in non_skip_ids})  # 每候选恰一条 is_primary_rep=1
    chk = parsers.validate_b1_candidate_coverage(b1_rows, b1_rows)
    assert chk["ok"] is True and chk["covered_count"] == 3 and chk["row_count"] == 4

    b1_by_uid: dict[str, list[dict]] = {}
    for r in b1_rows:
        b1_by_uid.setdefault(r["unified_app_id"], []).append(r)
    # fetch_failed 100% 保留且不改标 not_requested；not_requested 100% 保留
    assert len(b1_by_uid[cand_b]) == 1 and b1_by_uid[cand_b][0]["store_hit_status"] == "fetch_failed"
    assert b1_by_uid[cand_b][0]["game_intel_status"] == "fetch_failed"
    assert b1_by_uid[cand_b][0]["ads02_note"] == nasty_note  # 含双引号/逗号/换行往返一字不差
    assert '""含双引号""' in b1_text  # 原始文本确为标准双引号转义
    assert len(b1_by_uid[cand_c]) == 1 and b1_by_uid[cand_c][0]["store_hit_status"] == "not_requested"
    assert int(b1_by_uid[cand_c][0]["is_primary_rep"]) == 1

    # ---- C1 / C2 文件级断言 ----
    c1_rows, _ = read_csv_sig(out_dir / exporter.C_DIR / exporter.C1_FILENAME)
    assert len(c1_rows) == 3 and {r["unified_app_id"] for r in c1_rows} == non_skip_ids
    c1_by = {r["unified_app_id"]: r for r in c1_rows}
    for uid in (cand_a, cand_b):
        assert c1_by[uid]["downloads_status"] == "no_data_in_window" and c1_by[uid]["downloads_raw"] == ""
        assert c1_by[uid]["revenue_status"] == "no_data_in_window" and c1_by[uid]["revenue_usd_raw"] == ""
        assert c1_by[uid]["downloads_requested"] == "1"
    assert c1_by[cand_c]["downloads_status"] == "not_requested" and c1_by[cand_c]["downloads_requested"] == "0"
    assert c1_by[cand_c]["downloads_not_requested_reason"] == "budget_deferred"
    assert c1_by[cand_c]["revenue_not_requested_reason"] == "budget_deferred"

    c2_path = out_dir / exporter.C_DIR / exporter.C2_FILENAME
    assert c2_path.is_file()
    c2_rows, _ = read_csv_sig(c2_path)
    assert len(c2_rows) == 3 and {r["unified_app_id"] for r in c2_rows} == non_skip_ids

    # 其余 CSV 全部 UTF-8-SIG 且 manifest 文件级哈希/字节/行数独立复算匹配
    for csv_path in out_dir.rglob("*.csv"):
        read_csv_sig(csv_path)
    ver = exporter.verify_batch_manifest(out_dir / "batch_manifest.json")
    assert ver["ok"] is True and ver["checked_files"] == 13  # 11 业务 CSV + data_dictionary.csv + 披露 md（manifest 不列自身）
    mf = json.loads((out_dir / "batch_manifest.json").read_text(encoding="utf-8"))
    assert mf["counts"]["C2_rows"] == 3 and mf["counts"]["C1_rows"] == 3 and mf["counts"]["B1_rows"] == 4
    assert set(mf["run_ids"]) == {"run_f7_p2", "run_f7_p1"} and len(mf["associated_run_ids"]) == 2


# ---------------------------------------------------------------------------
# 补记 4：G01 严格 0.00 通过；正式漂移 >0.01 告警不阻断、原值不动；strict 拒
# ---------------------------------------------------------------------------


def _build_sentinel_db(tmp_path: Path, name: str, revenue_override: float | None) -> tuple[Path, str]:
    bid = f"b_{name}"
    db = tmp_path / f"{name}.sqlite"
    uid_gh = UIDS["gossip_harbor"]
    payload = probe_json("s4_a1_rev_unified")
    req_ids = [r["unified_app_id"] for r in payload["data"]]
    if revenue_override is not None:
        for r in payload["data"]:
            if r["unified_app_id"] == uid_gh:
                r["revenue"] = revenue_override
    params = {"metric": "revenue", "unified_app_ids": req_ids, "os": "unified", "start_date": "2026-06-01", "end_date": "2026-11-30", "aggregate": True}
    task = {"task_key": "t_sen_rev", "tool": "sensortower-get-app-performance-metrics", "mode": "single_call", "params": params, "context": {"window_type": "recent_6m", "requested_ids": req_ids}}
    wo = make_wo(bid, f"run_{name}", "P2", [task])
    zp = make_bundle(tmp_path / f"{name}.zip", [{"tool_name": "sensortower-get-app-performance-metrics", "params": params, "payload": payload, "task_key": "t_sen_rev"}], batch_id=bid, run_id=f"run_{name}", stage="P2")
    r = ingest.verify_and_ingest(zp, db, work_order=wo, raw_archive_dir=tmp_path / f"arch_{name}", quarantine_dir=tmp_path / f"q_{name}")
    assert r["ok"] is True, r

    # 登记候选
    header = ["batch_id", "unified_app_id", "candidate_source", "selection_tier", "approved_at_utc"]
    cpath = write_csv(tmp_path / f"{name}_cands.csv", [{"batch_id": bid, "unified_app_id": uid_gh, "candidate_source": "ads02_signed_csv", "selection_tier": "must_p1", "approved_at_utc": "2026-12-29T00:00:00Z"}], header)
    ingest.ingest_candidates_csv(db, cpath, batch_id=bid)
    return db, bid


def test_addendum4_sentinel_strict_zero_and_formal_drift_warning_no_block_and_strict_fail(tmp_path: Path):
    base_val = Decimal("621898001.17")

    # 1) 离线严格模式：G01 基准 0.00 精确通过
    db_ok, bid_ok = _build_sentinel_db(tmp_path, "sen_strict_ok", None)
    out_ok = tmp_path / "out_sen_ok"
    run_cli("export", "--db", db_ok, "--out-dir", out_ok, "--batch-id", bid_ok, "--strict-sentinel")
    c2_ok, _ = read_csv_sig(out_ok / exporter.C_DIR / exporter.C2_FILENAME)
    gh_c2 = [r for r in c2_ok if r["unified_app_id"] == UIDS["gossip_harbor"]][0]
    assert Decimal(gh_c2["revenue_usd_raw"]) == base_val
    mf_ok = json.loads((out_ok / "batch_manifest.json").read_text(encoding="utf-8"))
    assert mf_ok["revenue_sentinel"]["ok"] is True and mf_ok["revenue_sentinel"]["abs_diff"] == "0.00" and mf_ok["warnings"] == []

    # 2) 正式模式漂移 +1.25（>0.01）：不判失败、不阻断导出、原值原样保留，清单与覆盖报告均记 sentinel_drift_warning
    drift_val = float(base_val + Decimal("1.25"))  # 621898002.42
    db_d, bid_d = _build_sentinel_db(tmp_path, "sen_formal_drift", drift_val)
    out_d = tmp_path / "out_sen_drift"
    run_cli("export", "--db", db_d, "--out-dir", out_d, "--batch-id", bid_d)

    c2_d, _ = read_csv_sig(out_d / exporter.C_DIR / exporter.C2_FILENAME)
    gh_row = [r for r in c2_d if r["unified_app_id"] == UIDS["gossip_harbor"]][0]
    assert Decimal(gh_row["revenue_usd_raw"]) == Decimal(str(drift_val))  # 原值未篡改
    assert gh_row["revenue_status"] == "positive_value"

    # DB 原值同样未改
    conn = sqlite3.connect(str(db_d))
    db_raw = conn.execute("SELECT raw_value, value_status FROM st_app_metrics WHERE unified_app_id=? AND window_type='recent_6m' AND metric_name='revenue'", (UIDS["gossip_harbor"],)).fetchone()
    conn.close()
    assert Decimal(str(db_raw[0])) == Decimal(str(drift_val)) and db_raw[1] == "positive_value"

    # 批次清单告警
    mf_d = json.loads((out_d / "batch_manifest.json").read_text(encoding="utf-8"))
    assert any(w.get("warning_type") == "sentinel_drift_warning" for w in mf_d["warnings"])
    assert mf_d["revenue_sentinel"]["ok"] is True and mf_d["revenue_sentinel"]["warning"]["warning_type"] == "sentinel_drift_warning"
    assert Decimal(mf_d["revenue_sentinel"]["warning"]["abs_diff"]) == Decimal("1.25")

    # 覆盖报告 CSV（C3）与披露文同步记告警
    c3_rows, _ = read_csv_sig(out_d / exporter.C_DIR / exporter.C3_FILENAME)
    rec_rev_row = [r for r in c3_rows if r["window_type"] == "recent_6m" and r["metric_name"] == "revenue"][0]
    assert rec_rev_row["sentinel_warning_type"] == "sentinel_drift_warning"
    assert Decimal(rec_rev_row["sentinel_observed_raw_value"]) == Decimal(str(drift_val))
    disc_text = (out_d / exporter.A_DIR / exporter.A_DISCLOSURE_FILENAME).read_text(encoding="utf-8")
    assert "sentinel_drift_warning" in disc_text and "621898002.42" in disc_text

    # 3) 同一漂移数据开离线 strict → 判不通过（退出码非 0 且不写批次清单）
    out_strict_bad = tmp_path / "out_sen_strict_bad"
    proc = run_cli("export", "--db", db_d, "--out-dir", out_strict_bad, "--batch-id", bid_d, "--strict-sentinel", expect_rc=2)
    assert not (out_strict_bad / "batch_manifest.json").exists()


# ---------------------------------------------------------------------------
# recent_enabled=false 不产 C2；skip_p2_for_post_cutoff 只跳 post_cutoff_launch；补记 1
# ---------------------------------------------------------------------------


def test_recent_disabled_no_c2_and_post_cutoff_skip_unknown_sent_and_supplement1(tmp_path: Path):
    bid = "b_no_rec"
    db = tmp_path / "db_no_rec.sqlite"
    uid_post, uid_unk, uid_inw = "1" * 24, "2" * 24, "3" * 24

    def sub_row(aid: str, rel: str | None, upd: str | None) -> dict:
        return {
            "app_id": aid, "id": aid, "name": f"Sub {aid}", "os": "ios", "active": True,
            "canonical_country": "US", "valid_countries": ["US"], "release_date": rel, "updated_date": upd,
            "publisher_id": 123, "publisher_name": "P", "worldwide_last_30_days_downloads": 0, "worldwide_last_30_days_revenue": 0,
        }

    p0_rows = [
        {"app_id": uid_post, "id": uid_post, "name": "Post Cutoff App", "publisher_id": PIDS["microfun"], "publisher_name": "Microfun", "active": True, "os": "ios", "canonical_country": "US", "valid_countries": ["US"], "release_date": "2026-12-15T00:00:00Z", "updated_date": "2026-11-20T00:00:00Z", "worldwide_last_30_days_downloads": 0, "worldwide_last_30_days_revenue": 0, "ios_apps": [sub_row("11111", "2026-12-15T00:00:00Z", "2026-11-20T00:00:00Z")], "android_apps": []},
        {"app_id": uid_unk, "id": uid_unk, "name": "Unknown Rel App", "publisher_id": PIDS["microfun"], "publisher_name": "Microfun", "active": True, "os": "ios", "canonical_country": "US", "valid_countries": ["US"], "release_date": None, "updated_date": "2026-10-01T00:00:00Z", "worldwide_last_30_days_downloads": 0, "worldwide_last_30_days_revenue": 0, "ios_apps": [sub_row("22222", None, "2026-10-01T00:00:00Z")], "android_apps": []},
        {"app_id": uid_inw, "id": uid_inw, "name": "In Window App", "publisher_id": PIDS["microfun"], "publisher_name": "Microfun", "active": True, "os": "ios", "canonical_country": "US", "valid_countries": ["US"], "release_date": "2024-05-01T00:00:00Z", "updated_date": "2026-10-01T00:00:00Z", "worldwide_last_30_days_downloads": 5, "worldwide_last_30_days_revenue": 10, "ios_apps": [sub_row("33333", "2024-05-01T00:00:00Z", "2026-10-01T00:00:00Z")], "android_apps": []},
    ]
    p0_params = {"publisher_id": PIDS["microfun"], "sort_by": "downloads", "limit": 100, "offset": 0}
    p0_task = {"task_key": "t_p0_nr", "tool": "sensortower-get-publisher-apps", "mode": "paginate_publisher_apps", "params": p0_params, "context": {"seed_key": "mf", "scope_policy": "full_enum", "allow_large_full_enum": False}}
    wo_p0 = make_wo(bid, "run_nr_p0", "P0", [p0_task], policy_extra={"recent_enabled": False, "skip_p2_for_post_cutoff": True})
    zp_p0 = make_bundle(tmp_path / "nr_p0.zip", [{"tool_name": "sensortower-get-publisher-apps", "params": p0_params, "payload": {"meta": {"count": 3}, "data": p0_rows}, "task_key": "t_p0_nr"}], batch_id=bid, run_id="run_nr_p0", stage="P0")
    run_cli("verify-bundle", zp_p0, "--work-order", _write_json(tmp_path / "wo_nr_p0.json", wo_p0), "--quarantine-dir", tmp_path / "q")
    run_cli("ingest", zp_p0, "--db", db, "--work-order", tmp_path / "wo_nr_p0.json", "--raw-archive-dir", tmp_path / "arch_nr", "--quarantine-dir", tmp_path / "q")

    header = ["batch_id", "unified_app_id", "candidate_source", "selection_tier", "approved_at_utc"]
    cpath = write_csv(tmp_path / "cands_nr.csv", [{"batch_id": bid, "unified_app_id": u, "candidate_source": "ads02_signed_csv", "selection_tier": "must_p1", "approved_at_utc": "2026-12-29T00:00:00Z"} for u in (uid_post, uid_unk, uid_inw)], header)
    run_cli("ingest-candidates", "--db", db, "--csv", cpath, "--batch-id", bid)

    # CLI plan P2 自动继承批次 recent_enabled=false、skip_p2_for_post_cutoff=true
    wo_p2_path = tmp_path / "wo_nr_p2.json"
    run_cli("plan", "--stage", "P2", "--batch-id", bid, "--run-id", "run_nr_p2", "--db", db, "--run-date", "2026-12-28", "--cutoff-date", "2026-11-30", "--authorization-ref", "AUTH-NR", "--authorized-call-cap", "300", "--out", wo_p2_path)
    wo_p2 = json.loads(wo_p2_path.read_text(encoding="utf-8"))
    assert wo_p2["policy"]["recent_enabled"] is False and wo_p2["policy"]["skip_p2_for_post_cutoff"] is True
    assert len(wo_p2["tasks"]) == 2 and all(t["context"]["window_type"] == "cumulative_2010" for t in wo_p2["tasks"])
    sent_ids = {u for t in wo_p2["tasks"] for u in t["params"]["unified_app_ids"]}
    assert sent_ids == {uid_unk, uid_inw} and uid_post not in sent_ids  # 只跳 post_cutoff，release_date_unknown 必送审

    # 模拟执行 P2 并入库
    p2_calls = []
    for t in wo_p2["tasks"]:
        payload = {"data": [{"unified_app_id": uid_inw, "downloads": 123, "revenue": 456.5}]} if t["params"]["metric"] == "downloads" else {"data": []}
        p2_calls.append({"tool_name": t["tool"], "params": t["params"], "task_key": t["task_key"], "payload": payload})
    zp_p2 = make_bundle(tmp_path / "nr_p2.zip", p2_calls, batch_id=bid, run_id="run_nr_p2", stage="P2")
    run_cli("verify-bundle", zp_p2, "--work-order", wo_p2_path, "--quarantine-dir", tmp_path / "q")
    run_cli("ingest", zp_p2, "--db", db, "--work-order", wo_p2_path, "--raw-archive-dir", tmp_path / "arch_nr", "--quarantine-dir", tmp_path / "q")

    out_dir = tmp_path / "out_nr"
    run_cli("export", "--db", db, "--out-dir", out_dir, "--batch-id", bid)

    assert not (out_dir / exporter.C_DIR / exporter.C2_FILENAME).exists()  # C2 仅 recent_enabled=true 时输出
    c1_rows, _ = read_csv_sig(out_dir / exporter.C_DIR / exporter.C1_FILENAME)
    assert len(c1_rows) == 3
    by_uid = {r["unified_app_id"]: r for r in c1_rows}
    assert by_uid[uid_post]["window_eligibility"] == "post_cutoff_launch"
    assert by_uid[uid_post]["downloads_status"] == "not_requested" and by_uid[uid_post]["downloads_not_requested_reason"] == "post_cutoff_skipped"
    assert by_uid[uid_post]["revenue_not_requested_reason"] == "post_cutoff_skipped"
    assert by_uid[uid_unk]["window_eligibility"] == "release_date_unknown" and by_uid[uid_unk]["downloads_requested"] == "1"
    assert by_uid[uid_unk]["downloads_status"] == "no_data_in_window" and by_uid[uid_unk]["downloads_raw"] == ""

    # 补记 1：A2 中 window_eligibility 与 pre_cutoff_activity_flag 独立
    a2_rows, _ = read_csv_sig(out_dir / exporter.A_DIR / exporter.A2_FILENAME)
    a2_by = {r["unified_app_id"]: r for r in a2_rows}
    assert a2_by[uid_post]["window_eligibility"] == "post_cutoff_launch" and a2_by[uid_post]["pre_cutoff_activity_flag"] == "1"
    assert a2_by[uid_unk]["window_eligibility"] == "release_date_unknown" and a2_by[uid_unk]["pre_cutoff_activity_flag"] == "1"

    # C3：下载/收入分别披露，recent_6m 窗口禁用记 optional_window_disabled 且七态守恒
    c3_rows, _ = read_csv_sig(out_dir / exporter.C_DIR / exporter.C3_FILENAME)
    assert len(c3_rows) == 4
    for r in c3_rows:
        assert r["status_conservation_ok"] == "1" and int(r["seven_state_sum"]) == 3
        assert r["post_cutoff_launch_count"] == "1" and r["release_date_unknown_count"] == "1"
        if r["window_type"] == "recent_6m":
            assert r["window_enabled"] == "0" and r["not_requested_count"] == "3" and r["not_requested_optional_window_disabled_count"] == "3" and r["requested_count"] == "0"
        else:
            assert r["window_enabled"] == "1" and r["not_requested_post_cutoff_skipped_count"] == "1"
    mf = json.loads((out_dir / "batch_manifest.json").read_text(encoding="utf-8"))
    assert mf["counts"]["C2_rows"] is None and mf["policy"]["recent_enabled"] is False
    assert exporter.verify_batch_manifest(out_dir / "batch_manifest.json")["ok"] is True


def _write_json(path: Path, obj: object) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(obj, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    return path


# ---------------------------------------------------------------------------
# 离线端到端：`plan → verify-bundle → ingest → export → rebuild-db` 全 CLI 0 错
# ---------------------------------------------------------------------------


def _synth_p0_unified(uid: str, name: str, pub_id: str, canon: str, valid: list[str], rel: str, subs: list[dict]) -> dict:
    return {
        "app_id": uid, "id": uid, "name": name, "humanized_name": name,
        "publisher_id": pub_id, "publisher_name": "Synth Pub Two", "publisher_ids": [pub_id],
        "active": True, "os": subs[0]["os"] if subs else "ios", "canonical_country": canon, "valid_countries": valid,
        "release_date": rel, "updated_date": "2026-11-15T00:00:00Z",
        "icon_url": f"https://cdn.example.org/{hashlib.sha256(uid.encode()).hexdigest()}/{uid}.png",
        "worldwide_last_30_days_downloads": 100, "worldwide_last_30_days_revenue": 50.0,
        "entity_type": "unified_app", "is_unified": True,
        "ios_apps": [s for s in subs if s["os"] == "ios"],
        "android_apps": [s for s in subs if s["os"] == "android"],
    }


def _sub_dict(aid: str, os_name: str, canon: str, valid: list[str], rel: str) -> dict:
    return {
        "app_id": aid, "id": aid, "name": f"Sub {aid}", "os": os_name, "active": True,
        "canonical_country": canon, "valid_countries": valid, "release_date": rel, "updated_date": "2026-11-15T00:00:00Z",
        "publisher_id": 9988 if os_name == "ios" else "Pub+Str", "publisher_name": "Sub Pub",
        "worldwide_last_30_days_downloads": 10, "worldwide_last_30_days_revenue": 1.0,
    }


def test_full_offline_e2e_cli_chain_plan_verify_ingest_export_rebuild(tmp_path: Path):
    bid = "b2_e2e"
    db_dir = tmp_path / "db"
    db = db_dir / "st_rvd.sqlite"
    arch = tmp_path / "raw_archive"
    qdir = tmp_path / "quarantine"
    wo_dir = tmp_path / "work_orders"
    inbox = tmp_path / "inbox"
    deliv = tmp_path / "deliverables"
    db_dir.mkdir(parents=True, exist_ok=True)

    uid_gh = UIDS["gossip_harbor"]
    uid_feie = "f" * 24
    uid_ru = "e" * 24
    uid_misc = "c" * 24
    uid_unreq = "b" * 24
    uid_skip = "a" * 24
    non_skip_ids = {uid_gh, uid_feie, uid_ru, uid_misc, uid_unreq}  # 5 个非 skip 候选

    synth_pub_pid = "7" * 24

    # ========== 1) Stage P0：plan → verify-bundle → ingest ==========
    seeds_csv = write_csv(
        tmp_path / "seeds.csv",
        [
            {"seed_key": "microfun", "seed_name": "Microfun", "selection_basis": "core_seed", "anchor_app_name": "Gossip Harbor: Merge & Story", "anchor_unified_app_id": uid_gh, "queried_publisher_id": PIDS["microfun"], "queried_publisher_name": "Microfun", "scope_policy": "full_enum", "allow_large_full_enum": "false"},
            {"seed_key": "synth_b2", "seed_name": "Synth Pub Two", "selection_basis": "synthetic_wave", "anchor_app_name": "", "anchor_unified_app_id": "", "queried_publisher_id": synth_pub_pid, "queried_publisher_name": "Synth Pub Two", "scope_policy": "full_enum", "allow_large_full_enum": "false"},
        ],
        ["seed_key", "seed_name", "selection_basis", "anchor_app_name", "anchor_unified_app_id", "queried_publisher_id", "queried_publisher_name", "scope_policy", "allow_large_full_enum"],
    )
    wo_p0_path = wo_dir / bid / "run_e2e_p0_work_order.json"
    dry_p0 = run_cli("dry-plan", "--stage", "P0", "--batch-id", bid, "--seeds-csv", seeds_csv, "--run-date", "2026-12-28", "--authorization-ref", "OFFLINE-E2E-AUTH", "--authorized-call-cap", "300")
    j_dry = json.loads(dry_p0.stdout)
    assert j_dry["ok"] is True and j_dry["estimated_calls"] <= 300 and j_dry["authorization_ref"] == "OFFLINE-E2E-AUTH"

    run_cli(
        "plan", "--stage", "P0", "--batch-id", bid, "--run-id", "run_e2e_p0", "--seeds-csv", seeds_csv,
        "--run-date", "2026-12-28", "--cutoff-date", "2026-11-30", "--recent-enabled", "true",
        "--authorization-ref", "OFFLINE-E2E-AUTH", "--authorized-call-cap", "300", "--budget-cap-calls", "30",
        "--created-at-utc", "2026-12-28T09:00:00Z", "--out", wo_p0_path,
    )
    wo_p0 = json.loads(wo_p0_path.read_text(encoding="utf-8"))
    assert wo_p0["schema_version"] == "st-wo-1.0" and wo_p0["budget_cap_calls"] == 30 and len(wo_p0["tasks"]) == 2
    for t in wo_p0["tasks"]:
        assert t["mode"] == "paginate_publisher_apps" and isinstance(t["context"]["allow_large_full_enum"], bool) and t["context"]["seed_key"]

    # 离线模拟 P0 返回（Microfun 真 S3 18 原包；synth_b2 合成 5 款）
    mf_json = probe_json("s3_18_microfun")
    synth_rows = [
        _synth_p0_unified(uid_feie, "肥鵝美食街", synth_pub_pid, "TW", ["TW", "HK", "MO"], "2025-07-01T00:00:00Z", [_sub_dict("6756707358", "ios", "TW", ["TW", "HK", "MO"], "2025-07-01T00:00:00Z")]),
        _synth_p0_unified(uid_ru, "Merge Restyle RU", synth_pub_pid, "RU", ["RU"], "2025-06-21T00:00:00Z", [_sub_dict("com.play.merge.restyle.ru", "android", "RU", ["RU"], "2025-06-21T00:00:00Z")]),
        _synth_p0_unified(uid_misc, "Fail Target App", synth_pub_pid, "US", ["US"], "2024-01-10T00:00:00Z", [_sub_dict("999999999", "ios", "US", ["US"], "2024-01-10T00:00:00Z")]),
        _synth_p0_unified(uid_unreq, "Unrequested App", synth_pub_pid, "US", ["US"], "2024-02-10T00:00:00Z", [_sub_dict("888888888", "ios", "US", ["US"], "2024-02-10T00:00:00Z")]),
        _synth_p0_unified(uid_skip, "Skipped App", synth_pub_pid, "US", ["US"], "2024-03-10T00:00:00Z", [_sub_dict("777777777", "ios", "US", ["US"], "2024-03-10T00:00:00Z")]),
    ]

    p0_calls: list[dict] = []
    for t in wo_p0["tasks"]:
        qpid = t["params"]["publisher_id"]
        payload = mf_json if qpid == PIDS["microfun"] else {"meta": {"count": len(synth_rows), "estimates_period": "P30D"}, "data": synth_rows}
        sess_res = planner.run_p0_pagination(
            lambda params, _p=payload: _p,
            qpid,
            seed_key=t["context"]["seed_key"],
            task_key=t["task_key"],
            initial_limit=t["params"]["limit"],
            context=t["context"],
            allow_large_full_enum=t["context"]["allow_large_full_enum"],
        )
        assert sess_res["coverage_status"] == "complete"
        p0_calls.extend(sess_res["calls"])

    zp_p0 = make_bundle(inbox / "st_bundle_run_e2e_p0.zip", p0_calls, batch_id=bid, run_id="run_e2e_p0", stage="P0")
    run_cli("verify-bundle", zp_p0, "--work-order", wo_p0_path, "--quarantine-dir", qdir)
    assert zp_p0.exists()  # 独立 verify-bundle 通过后不移动 zip，也不写 SQLite
    run_cli("ingest", zp_p0, "--db", db, "--work-order", wo_p0_path, "--raw-archive-dir", arch, "--quarantine-dir", qdir)
    assert (arch / bid / "run_e2e_p0" / "work_order.json").is_file()  # 归档 work_order 供 rebuild 重放 context

    # P0 后立即导出交付件 A（§6.7.3 名单到手即可独立交付）；刻意放在最终交付目录的子目录，验证后续整批导出绝不误删子目录文件
    out_a = deliv / bid / "wave_a_after_p0"
    run_cli("export", "--db", db, "--out-dir", out_a, "--batch-id", bid)
    for fn in ("A0_interim_minimal_handoff.csv", "A1_publisher_coverage.csv", "A2_unified_catalog.csv", "A3_sub_apps_catalog.csv", "A4_publisher_hit_paths.csv"):
        read_csv_sig(out_a / "A_catalog_and_coverage" / fn)
    a1_rows, _ = read_csv_sig(out_a / "A_catalog_and_coverage" / exporter.A1_FILENAME)
    assert len(a1_rows) == 2 and all(r["coverage_status"] == "complete" for r in a1_rows)
    a2_rows, _ = read_csv_sig(out_a / "A_catalog_and_coverage" / exporter.A2_FILENAME)
    assert len(a2_rows) == 36 and len({r["unified_app_id"] for r in a2_rows}) == 36  # 真 Microfun P0 31 款 + 合成 5 款
    assert uid_gh in {r["unified_app_id"] for r in a2_rows}
    disc_a = (out_a / "A_catalog_and_coverage" / exporter.A_DISCLOSURE_FILENAME).read_text(encoding="utf-8")
    assert exporter.STANDARD_DISCLOSURE_STATEMENT in disc_a and "microfun" in disc_a and "synth_b2" in disc_a
    assert exporter.verify_batch_manifest(out_a / "batch_manifest.json")["ok"] is True

    # ========== 2) Gate-2 候选 validate-candidates → ingest-candidates ==========
    cand_header = ["batch_id", "unified_app_id", "candidate_source", "selection_tier", "preferred_sub_app_id", "preferred_country", "ads02_note", "approved_at_utc"]
    nasty_note_e2e = '圈选备注 "保留双引号", 含逗号\n换行说明'
    cand_rows = [
        {"batch_id": bid, "unified_app_id": uid_gh, "candidate_source": "ads02_signed_csv", "selection_tier": "must_p1", "ads02_note": nasty_note_e2e, "approved_at_utc": "2026-12-29T12:00:00Z"},
        {"batch_id": bid, "unified_app_id": uid_feie, "candidate_source": "ads02_signed_csv", "selection_tier": "must_p1", "approved_at_utc": "2026-12-29T12:00:00Z"},
        {"batch_id": bid, "unified_app_id": uid_ru, "candidate_source": "ads02_signed_csv", "selection_tier": "must_p1", "preferred_country": "US", "approved_at_utc": "2026-12-29T12:00:00Z"},
        {"batch_id": bid, "unified_app_id": uid_misc, "candidate_source": "ads02_signed_csv", "selection_tier": "must_p1", "approved_at_utc": "2026-12-29T12:00:00Z"},
        {"batch_id": bid, "unified_app_id": uid_unreq, "candidate_source": "ads02_signed_csv", "selection_tier": "must_p1", "approved_at_utc": "2026-12-29T12:00:00Z"},
        {"batch_id": bid, "unified_app_id": uid_skip, "candidate_source": "ads02_signed_csv", "selection_tier": "skip", "approved_at_utc": "2026-12-29T12:00:00Z"},
    ]
    cands_csv = write_csv(tmp_path / "candidates_for_p1.csv", cand_rows, cand_header)
    vc_ok = run_cli("validate-candidates", "--db", db, "--batch-id", bid, "--candidates-csv", cands_csv)
    j_vc = json.loads(vc_ok.stdout)
    assert j_vc["ok"] is True and j_vc["non_skip_count"] == 5 and j_vc["skip_count"] == 1

    # 负例 1：未在库且未显式登记的 ID 拒绝；加 --explicit-registered-id 后放行
    bad_unlisted = cand_rows[:1] + [{**cand_rows[1], "unified_app_id": "9" * 24}]
    bad_unlisted_csv = write_csv(tmp_path / "cands_unlisted.csv", bad_unlisted, cand_header)
    vc_bad = run_cli("validate-candidates", "--db", db, "--batch-id", bid, "--candidates-csv", bad_unlisted_csv, expect_rc=2)
    j_vb = json.loads(vc_bad.stdout)
    assert j_vb["ok"] is False and any(e["code"] == "candidate_id_not_in_catalog_or_registered" for e in j_vb["errors"])
    run_cli("validate-candidates", "--db", db, "--batch-id", bid, "--candidates-csv", bad_unlisted_csv, "--explicit-registered-id", "9" * 24)

    # 负例 2：未签字来源拒绝
    bad_src_csv = write_csv(tmp_path / "cands_badsrc.csv", [{**cand_rows[0], "candidate_source": "unsigned"}, cand_rows[1]], cand_header)
    run_cli("validate-candidates", "--db", db, "--batch-id", bid, "--candidates-csv", bad_src_csv, expect_rc=2)

    run_cli("ingest-candidates", "--db", db, "--csv", cands_csv, "--batch-id", bid)
    assert (db_dir / "candidate_imports" / "imports.jsonl").is_file()

    # ========== 3) Stage P1：plan → verify-bundle → ingest ==========
    wo_p1_path = wo_dir / bid / "run_e2e_p1_work_order.json"
    run_cli("plan", "--stage", "P1", "--batch-id", bid, "--run-id", "run_e2e_p1", "--db", db, "--run-date", "2026-12-28", "--cutoff-date", "2026-11-30", "--recent-enabled", "true", "--authorization-ref", "OFFLINE-E2E-AUTH", "--authorized-call-cap", "300", "--budget-cap-calls", "30", "--created-at-utc", "2026-12-28T13:00:00Z", "--out", wo_p1_path)
    wo_p1 = json.loads(wo_p1_path.read_text(encoding="utf-8"))
    assert len(wo_p1["tasks"]) == 5  # skip 候选不出 P1 任务
    assert {t["context"]["unified_app_id"] for t in wo_p1["tasks"]} == non_skip_ids

    p1_detail_raw = {
        ("1623318294", "US"): probe_bytes("s1_02_ios_gh"),
        ("6756707358", "TW"): probe_bytes("s2_08_6756707358_tw"),
        ("com.play.merge.restyle.ru", "US"): probe_bytes("s2_09_ru_pkg_us"),
        ("com.play.merge.restyle.ru", "RU"): probe_bytes("s2_10_ru_pkg_ru"),
    }
    b422 = probe_bytes("s6_07_422_empty_id_txt")

    def fetch_p1_e2e(params: dict) -> dict:
        aid = str(params["app_id"])
        if aid == "999999999":
            raise planner.ToolCallError(b422.decode("utf-8"), status_code=422, raw_bytes=b422)
        return json.loads(p1_detail_raw[(aid, str(params["country"]))].decode("utf-8"))

    p1_calls: list[dict] = []
    for t in wo_p1["tasks"]:
        if t["context"]["unified_app_id"] == uid_unreq:
            continue  # 模拟 P1 预算停止未轮到该款 → 库内无页，靠导出器 LEFT JOIN 保全 not_requested
        rr = planner.run_p1_lookup(fetch_p1_e2e, t)
        for c in rr["calls"]:
            k = (str(c["params"]["app_id"]), str(c["params"]["country"]))
            if c["outcome"] == "ok":
                c["raw_bytes"] = p1_detail_raw[k]  # 使用探针原始字节落包
            p1_calls.append(c)

    zp_p1 = make_bundle(inbox / "st_bundle_run_e2e_p1.zip", p1_calls, batch_id=bid, run_id="run_e2e_p1", stage="P1", stopped_reason="budget_cap")
    run_cli("verify-bundle", zp_p1, "--work-order", wo_p1_path, "--quarantine-dir", qdir)
    run_cli("ingest", zp_p1, "--db", db, "--work-order", wo_p1_path, "--raw-archive-dir", arch, "--quarantine-dir", qdir)

    # 追加一个 1 字节篡改包验证 CLI verify-bundle 硬拦隔离且不写 SQLite（DB SHA 零变化）
    db_sha_before = hashlib.sha256(db.read_bytes()).hexdigest()
    tampered_zip = tmp_path / "tampered_copy.zip"
    shutil.copy2(zp_p1, tampered_zip)
    with zipfile.ZipFile(tampered_zip, "a", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("raw/9999_untracked_extra.json", b"{}")  # manifest 未登记额外文件 → 拒收
    proc_tamper = run_cli("verify-bundle", tampered_zip, "--work-order", wo_p1_path, "--quarantine-dir", qdir, expect_rc=2)
    j_tamper = json.loads(proc_tamper.stdout)
    assert j_tamper["ok"] is False and j_tamper["quarantine_path"] and not tampered_zip.exists()
    assert hashlib.sha256(db.read_bytes()).hexdigest() == db_sha_before

    # ========== 4) Stage P2：plan → verify-bundle → ingest ==========
    wo_p2_path = wo_dir / bid / "run_e2e_p2_work_order.json"
    run_cli("plan", "--stage", "P2", "--batch-id", bid, "--run-id", "run_e2e_p2", "--db", db, "--run-date", "2026-12-28", "--cutoff-date", "2026-11-30", "--recent-enabled", "true", "--authorization-ref", "OFFLINE-E2E-AUTH", "--authorized-call-cap", "300", "--budget-cap-calls", "30", "--created-at-utc", "2026-12-28T14:00:00Z", "--out", wo_p2_path)
    wo_p2 = json.loads(wo_p2_path.read_text(encoding="utf-8"))
    assert wo_p2["policy"]["cutoff_date"] == "2026-11-30"
    assert len(wo_p2["tasks"]) == 4  # 5 款 1 批 × 2 指标 × 累计+近期 2 窗

    a1_rev = probe_json("s4_a1_rev_unified")["data"]
    a2_dl = probe_json("s4_a2_dl_unified")["data"]
    p2_calls = []
    for t in wo_p2["tasks"]:
        wtype = t["context"]["window_type"]
        metric = t["params"]["metric"]
        if wtype == "cumulative_2010" and metric == "downloads":
            continue  # 模拟累计下载批预算延后 → C1 下载 not_requested(budget_deferred)，与收入分开披露
        req_set = set(t["params"]["unified_app_ids"])
        if wtype == "recent_6m" and metric == "revenue":
            data = [r for r in a1_rev if r["unified_app_id"] in req_set]  # 含 GH 精确 621898001.17
        elif wtype == "recent_6m" and metric == "downloads":
            data = [r for r in a2_dl if r["unified_app_id"] in req_set]
        else:
            data = []  # 累计收入空返回 → no_data_in_window（不补 0）
        p2_calls.append({"tool_name": t["tool"], "params": t["params"], "task_key": t["task_key"], "payload": {"data": data}})

    zp_p2 = make_bundle(inbox / "st_bundle_run_e2e_p2.zip", p2_calls, batch_id=bid, run_id="run_e2e_p2", stage="P2", stopped_reason="budget_cap")
    run_cli("verify-bundle", zp_p2, "--work-order", wo_p2_path, "--quarantine-dir", qdir)
    run_cli("ingest", zp_p2, "--db", db, "--work-order", wo_p2_path, "--raw-archive-dir", arch, "--quarantine-dir", qdir)

    # ========== 5) export：文件级、补记 3、UTF-8-SIG、source_call_id、manifest 核验 ==========
    out_final = deliv / bid
    run_cli("export", "--db", db, "--out-dir", out_final, "--batch-id", bid)

    # 15 个预期文件齐备；且先前导出的子目录 `wave_a_after_p0/` 内容完好未被本次导出清理
    expected_files = {
        f"{exporter.A_DIR}/{fn}" for fn in (exporter.A0_FILENAME, exporter.A1_FILENAME, exporter.A2_FILENAME, exporter.A3_FILENAME, exporter.A4_FILENAME, exporter.A_DISCLOSURE_FILENAME)
    } | {f"{exporter.B_DIR}/{fn}" for fn in (exporter.B1_FILENAME, exporter.B2_FILENAME, exporter.B3_FILENAME)} | {f"{exporter.C_DIR}/{fn}" for fn in (exporter.C1_FILENAME, exporter.C2_FILENAME, exporter.C3_FILENAME)} | {exporter.DICT_FILENAME, exporter.MANIFEST_FILENAME}
    actual_files = {p.relative_to(out_final).as_posix() for p in out_final.rglob("*") if p.is_file() and not p.relative_to(out_final).as_posix().startswith("wave_a_after_p0/")}
    assert actual_files == expected_files
    assert (out_a / exporter.A_DIR / exporter.A1_FILENAME).is_file()
    assert exporter.verify_batch_manifest(out_a / "batch_manifest.json")["ok"] is True
    assert exporter.verify_batch_manifest(out_final / "batch_manifest.json")["ok"] is True

    b1_rows, _ = read_csv_sig(out_final / exporter.B_DIR / exporter.B1_FILENAME)
    c1_rows, _ = read_csv_sig(out_final / exporter.C_DIR / exporter.C1_FILENAME)
    c2_rows, _ = read_csv_sig(out_final / exporter.C_DIR / exporter.C2_FILENAME)

    # C1 一款一行行数=非 skip 候选数；C2 同（recent_enabled=true）
    assert len(c1_rows) == 5 and len({r["unified_app_id"] for r in c1_rows}) == 5 and {r["unified_app_id"] for r in c1_rows} == non_skip_ids
    assert len(c2_rows) == 5 and {r["unified_app_id"] for r in c2_rows} == non_skip_ids

    # B1（补记 3）：去重覆盖 100% + 每候选恰 1 条 is_primary_rep=1；本例因 `.ru` 保留首查与回退两页而总行数=6 != 5
    assert len(b1_rows) == 6 and len(b1_rows) != len(non_skip_ids)
    assert {r["unified_app_id"] for r in b1_rows} == non_skip_ids and uid_skip not in {r["unified_app_id"] for r in b1_rows}
    assert Counter(r["unified_app_id"] for r in b1_rows if r["is_primary_rep"] == "1") == Counter({u: 1 for u in non_skip_ids})

    b1_prim = {r["unified_app_id"]: r for r in b1_rows if r["is_primary_rep"] == "1"}
    assert b1_prim[uid_gh]["store_hit_status"] == "hit_us" and b1_prim[uid_gh]["confirmed_country"] == "US"
    assert b1_prim[uid_gh]["ads02_note"] == nasty_note_e2e
    assert b1_prim[uid_feie]["store_hit_status"].startswith("hit_") and b1_prim[uid_feie]["confirmed_country"] == "TW"
    assert b1_prim[uid_ru]["store_hit_status"] == "hit_canonical_fallback" and b1_prim[uid_ru]["confirmed_country"] == "RU"
    assert b1_prim[uid_ru]["derived_store_url"] and b1_prim[uid_ru]["derived_url_note"] == C.DERIVED_URL_NOTE
    assert b1_prim[uid_misc]["store_hit_status"] == "fetch_failed"  # fetch_failed 候选保留
    # uid_unreq 无页 → 左连接保留 not_requested（它不在 b1_prim 之外的额外行里，恰 1 条）
    unreq_b1 = [r for r in b1_rows if r["unified_app_id"] == uid_unreq]
    assert len(unreq_b1) == 1 and unreq_b1[0]["store_hit_status"] == "not_requested"

    # C1 累计下载延后未请求 vs 累计收入空返回 no_data_in_window（0 补零检查）
    c1_by = {r["unified_app_id"]: r for r in c1_rows}
    assert c1_by[uid_gh]["downloads_status"] == "not_requested" and c1_by[uid_gh]["downloads_raw"] == ""
    assert c1_by[uid_gh]["downloads_not_requested_reason"] == "budget_deferred"
    assert c1_by[uid_gh]["revenue_status"] == "no_data_in_window" and c1_by[uid_gh]["revenue_usd_raw"] == ""
    c2_by = {r["unified_app_id"]: r for r in c2_rows}
    assert Decimal(c2_by[uid_gh]["revenue_usd_raw"]) == Decimal("621898001.17")  # 近期哨兵原值精确

    # 所有 CSV 均 UTF-8-SIG；B2 / B3 / C3 / 字典/manifest 核验
    for p in out_final.rglob("*.csv"):
        read_csv_sig(p)
    b2_rows, _ = read_csv_sig(out_final / exporter.B_DIR / exporter.B2_FILENAME)
    assert len(b2_rows) > 0 and all(r["has_pcsb_signature"] in ("0", "1") for r in b2_rows)
    b3_rows, _ = read_csv_sig(out_final / exporter.B_DIR / exporter.B3_FILENAME)
    assert sum(int(r["primary_rep_candidate_count"]) for r in b3_rows) == 5
    assert sum(int(r["b1_all_rows_count"]) for r in b3_rows) == 6

    c3_rows, _ = read_csv_sig(out_final / exporter.C_DIR / exporter.C3_FILENAME)
    c3_map = {(r["window_type"], r["metric_name"]): r for r in c3_rows}
    assert c3_map[("cumulative_2010", "downloads")]["requested_count"] == "0"
    assert c3_map[("cumulative_2010", "downloads")]["not_requested_count"] == "5"
    assert c3_map[("cumulative_2010", "revenue")]["requested_count"] == "5"
    assert c3_map[("cumulative_2010", "revenue")]["no_data_in_window_count"] == "5"
    assert c3_map[("recent_6m", "revenue")]["positive_value_count"] == "1"
    assert all(r["status_conservation_ok"] == "1" and int(r["seven_state_sum"]) == 5 for r in c3_rows)

    dict_rows, _ = read_csv_sig(out_final / "data_dictionary.csv")
    dict_keys = {(r["file_name"], r["column_name"]) for r in dict_rows}
    assert {("B1_candidate_store_pages.csv", k) for k in b1_rows[0].keys()} <= dict_keys
    assert {("C1_candidate_cumulative_metrics.csv", k) for k in c1_rows[0].keys()} <= dict_keys

    # `source_call_id` 100% SQL 反查 `st_call_audit`（DB 六表 + 导出 CSV 列双口径）
    conn = sqlite3.connect(str(db))
    db_scid_checked = 0
    for t in ("st_publisher_coverage", "st_unified_apps", "st_publisher_app_observations", "st_sub_apps", "st_store_pages", "st_app_metrics"):
        non_null_cnt = conn.execute(f"SELECT COUNT(*) FROM {t} WHERE batch_id=? AND source_call_id IS NOT NULL AND source_call_id != ''", (bid,)).fetchone()[0]
        bad = conn.execute(
            f"""SELECT COUNT(*) FROM {t} x WHERE x.batch_id = ? AND x.source_call_id IS NOT NULL AND x.source_call_id != '' AND NOT EXISTS (
                SELECT 1 FROM st_call_audit a WHERE a.batch_id = x.batch_id
                AND a.run_id = substr(x.source_call_id, 1, instr(x.source_call_id, ':') - 1)
                AND a.call_seq = CAST(substr(x.source_call_id, instr(x.source_call_id, ':') + 1) AS INTEGER))""",
            (bid,),
        ).fetchone()[0]
        assert bad == 0 and non_null_cnt > 0
        db_scid_checked += non_null_cnt

    csv_scid_values: list[str] = []
    for rel, cols in (
        (f"{exporter.A_DIR}/{exporter.A1_FILENAME}", ["source_call_id"]),
        (f"{exporter.A_DIR}/{exporter.A2_FILENAME}", ["source_call_id"]),
        (f"{exporter.A_DIR}/{exporter.A3_FILENAME}", ["source_call_id"]),
        (f"{exporter.A_DIR}/{exporter.A4_FILENAME}", ["source_call_id"]),
        (f"{exporter.B_DIR}/{exporter.B1_FILENAME}", ["source_call_id"]),
        (f"{exporter.B_DIR}/{exporter.B2_FILENAME}", ["source_call_id"]),
        (f"{exporter.C_DIR}/{exporter.C1_FILENAME}", ["downloads_source_call_id", "revenue_source_call_id"]),
        (f"{exporter.C_DIR}/{exporter.C2_FILENAME}", ["downloads_source_call_id", "revenue_source_call_id"]),
    ):
        rr, _ = read_csv_sig(out_final / rel)
        for r in rr:
            for col in cols:
                if r.get(col):
                    csv_scid_values.append(r[col])
    assert len(csv_scid_values) > 0
    for scid in csv_scid_values:
        run_part, seq_part = scid.rsplit(":", 1)
        n = conn.execute("SELECT COUNT(*) FROM st_call_audit WHERE batch_id=? AND run_id=? AND call_seq=?", (bid, run_part, int(seq_part))).fetchone()[0]
        assert n == 1, f"CSV source_call_id not traceable 1:1: {scid} -> {n}"
    conn.close()

    # batch_manifest.json 独立复算字节/SHA-256/行数；篡改测试能检出
    mf_path = out_final / "batch_manifest.json"
    mf = json.loads(mf_path.read_text(encoding="utf-8"))
    assert mf["run_ids"] == ["run_e2e_p0", "run_e2e_p1", "run_e2e_p2"] and mf["pipeline_version"]
    for entry in mf["files"]:
        fp = out_final / Path(*entry["relpath"].split("/"))
        raw = fp.read_bytes()
        assert len(raw) == entry["bytes"]
        assert hashlib.sha256(raw).hexdigest() == entry["sha256"]
        if entry["relpath"].endswith(".csv"):
            parsed = list(csv.reader(io.StringIO(raw.decode("utf-8-sig"), newline="")))
            assert len(parsed) - 1 == entry["rows"], entry["relpath"]
    assert exporter.verify_batch_manifest(mf_path)["ok"] is True

    tamper_dir = tmp_path / "tamper_export"
    shutil.copytree(out_final, tamper_dir)
    target_csv = tamper_dir / exporter.C_DIR / exporter.C1_FILENAME
    raw_t = target_csv.read_bytes()
    target_csv.write_bytes(raw_t[:-4] + b"XXXX\n")  # 篡改 4 字节
    assert exporter.verify_batch_manifest(tamper_dir / "batch_manifest.json")["ok"] is False

    # ========== 6) rebuild-db：重建库与直入库全 10 表逐位一致 ==========
    rebuilt_db = db_dir / "rebuilt.sqlite"
    rb_proc = run_cli("rebuild-db", "--db", rebuilt_db, "--raw-archive-dir", arch)
    j_rb = json.loads(rb_proc.stdout)
    assert j_rb["bundles_replayed"] == 3 and j_rb["candidate_imports_replayed"] == 1

    dump_direct = ingest.dump_all_tables(db)
    dump_rebuilt = ingest.dump_all_tables(rebuilt_db)
    assert dump_rebuilt == dump_direct  # 含 st_p1_candidates、is_primary_rep、st_call_audit 在内的全 10 表逐位一致

    # 覆盖已有同名目标库的重建路径同样逐位一致
    overwrite_db = db_dir / "overwrite_target.sqlite"
    shutil.copy2(db, overwrite_db)
    run_cli("rebuild-db", "--db", overwrite_db, "--raw-archive-dir", arch)
    assert ingest.dump_all_tables(overwrite_db) == dump_direct

    # 用重建库重新导出：全部 CSV 与直入库导出逐字节一致
    out_rebuilt = tmp_path / "deliverables_rebuilt"
    run_cli("export", "--db", rebuilt_db, "--out-dir", out_rebuilt, "--batch-id", bid)
    for rel in expected_files:
        if rel.endswith(".csv"):
            assert (out_final / rel).read_bytes() == (out_rebuilt / rel).read_bytes(), rel
