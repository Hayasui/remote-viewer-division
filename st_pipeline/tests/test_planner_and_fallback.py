"""B2 验收测试（一）：工单规划器、预算硬闸、候选核验、P0 分页降档/软护栏、P1 回退与禁递归。

覆盖派工单 B2 验收点：
- G03 planner 模块级（及 CLI）残月拒单与 `"2026-11-30"` 放行；
- #2 planner 禁用工具硬拦出单（含塞进 allowed_tools 仍拦）；
- G05 完整金样（合成据 T1 回执 P3：`limit=200` 首包 1,494,268 B 超限 → 同 `offset=0` 降 `limit=100`，
  3 页 300 唯一 ID、`meta.count=2825`、未翻完判 `partial`；另测 100 行整除空尾页 `data=[], meta.count=0` 判 `complete`）；
- G09 完整金样（① 真 P0 Microfun Gossip Harbor 4 子包选 `1623318294`+`US` 得 `hit_us`、CN 子包 `6472696051` 前置选 `CN`；
  ② 肥鵝合成 P0 选 `6756707358`+`TW` 一次命中；③ `.ru` 首查 `US` 未命中回退 `RU` 得 `hit_canonical_fallback`）；
- G13 planner 绝不从行内 `61ba18d7…` 派生递归枚举任务；Stage 0 双锚点与 24 位 hex 守卫；
- #5 阶梯 100→50→25→10 耗尽标 failed；#6 500 行软护栏暂停；#8 planner 重复 ID / `meta.count` 漂移主动停 `partial`；
- P2 50 ID/批、`recent_enabled`、`skip_p2_for_post_cutoff`（`release_date_unknown` 永不跳）、四类 `not_requested` 原因；
- 两级预算硬闸、dry-plan、续跑排单、补记 2 全下架选包与无有效区一次即停。
"""

from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import subprocess
import sys
import zipfile
from decimal import Decimal
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
SRC_DIR = REPO_ROOT / "st_pipeline" / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from st_rvd import constants as C, ingest, parsers, planner, verifier  # noqa: E402

FIXTURES = Path(__file__).resolve().parent / "fixtures"
SYN = FIXTURES / "synthetic"
REFS = json.loads((FIXTURES / "golden_refs" / "probe_refs.json").read_text(encoding="utf-8"))
PROBE_ROOT = REPO_ROOT / REFS["probe_root_rel"]
PIDS = REFS["publisher_ids"]
UIDS = REFS["unified_ids"]


# ---------------------------------------------------------------------------
# 自包含测试辅助（不跨测试文件导入）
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
    packed_at_utc: str = "2026-12-28T10:00:00Z",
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
        ts = call.get("finished_at_utc") or f"2026-12-28T10:{cs:02d}:00Z"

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


def run_cli(tmp_path: Path, *cli_args: str) -> subprocess.CompletedProcess:
    env = dict(os.environ)
    env["PYTHONPATH"] = str(SRC_DIR) + (os.pathsep + env["PYTHONPATH"] if env.get("PYTHONPATH") else "")
    env["PYTHONDONTWRITEBYTECODE"] = "1"
    env["PYTHONIOENCODING"] = "utf-8"
    return subprocess.run(
        [sys.executable, "-m", "st_rvd.cli", *[str(a) for a in cli_args]],
        cwd=str(REPO_ROOT),
        env=env,
        capture_output=True,
        text=True,
        encoding="utf-8",
    )


def p0_row(aid: str, *, pub_id: str = PIDS["microfun"], name: str | None = None, active: bool = True, dl: int = 10) -> dict:
    # 带高熵 icon_url，避免纯重复合成字段压缩比 >50:1 触发 B1 防 zip 炸弹守卫
    ent = hashlib.sha256(aid.encode("utf-8")).hexdigest()
    return {
        "app_id": aid,
        "id": aid,
        "name": name or f"App {aid[:6]} {ent[:8]}",
        "humanized_name": name or f"App {aid[:6]}",
        "icon_url": f"https://is1-ssl.mzstatic.com/image/thumb/{ent}/{aid}/icon.png",
        "publisher_id": pub_id,
        "publisher_name": "Test Publisher",
        "publisher_ids": [pub_id],
        "active": active,
        "os": "ios",
        "canonical_country": "US",
        "valid_countries": ["US"],
        "release_date": "2023-01-01T00:00:00Z",
        "updated_date": "2026-10-01T00:00:00Z",
        "worldwide_last_30_days_downloads": dl,
        "worldwide_last_30_days_revenue": 0,
        "entity_type": "unified_app",
        "is_unified": True,
        "ios_apps": [],
        "android_apps": [],
    }


def p0_page(rows: list[dict], count: int) -> dict:
    return {"meta": {"count": count, "estimates_period": "P30D"}, "data": rows}


def make_wo_for_results(batch_id: str, run_id: str, stage: str, tasks: list[dict], *, auth: str = "OFFLINE-TEST-AUTH", cap: int = 30, budget_cap: int = 30) -> dict:
    return planner.build_work_order(
        batch_id=batch_id,
        run_id=run_id,
        stage=stage,
        tasks=tasks,
        run_date="2026-12-28",
        authorization_ref=auth,
        authorized_call_cap=cap,
        budget_cap_calls=budget_cap,
        created_at_utc="2026-12-28T09:00:00Z",
    )


# ---------------------------------------------------------------------------
# G03 planner 残月拒单 / 放行
# ---------------------------------------------------------------------------


def test_g03_planner_module_cutoff_reject_partial_month_and_accept_nov_end(tmp_path: Path):
    g03 = REFS["s4_g03_constants"]
    run_date = g03["run_date"]  # 2026-12-28
    bad_cd = g03["invalid_cutoff"]  # 2026-12-31（12 月残月且等于当月最后一天但 >= 运行月首日）
    good_cd = g03["valid_cutoff"]  # 2026-11-30
    assert (run_date, bad_cd, good_cd) == ("2026-12-28", "2026-12-31", "2026-11-30")

    # 原始 G03 真包读数一并佐证（残月 26 天和、10b 聚合值）
    assert parsers.sum_metric_series(probe_json("s4_c9_day_202612")) == Decimal(g03["day_sum_expected"])
    agg = probe_json("s4_c10b_agg_202611_202612")
    assert Decimal(str(agg["data"][0]["revenue"])) == Decimal(g03["agg_nov_dec_expected"])

    cands = [{"unified_app_id": "a" * 24, "selection_tier": "must_p1", "candidate_source": "ads02_signed_csv", "approved_at_utc": "2026-12-29T00:00:00Z"}]

    # 模块级四处入口均拒残月
    with pytest.raises(ValueError):
        planner.plan_p2_tasks(cands, cutoff_date=bad_cd, run_date=run_date)
    with pytest.raises(ValueError):
        planner.build_work_order(
            batch_id="b_g03",
            run_id="run_g03_bad",
            stage="P2",
            tasks=[],
            policy={"cutoff_date": bad_cd},
            run_date=run_date,
            authorization_ref="AUTH",
            authorized_call_cap=300,
        )
    with pytest.raises(ValueError):
        planner.generate_stage_tasks("P2", candidates=cands, cutoff_date=bad_cd, run_date=run_date)
    with pytest.raises(ValueError):
        planner.dry_plan(stage="P2", tasks=[], policy={"cutoff_date": bad_cd}, run_date=run_date, authorization_ref="AUTH", authorized_call_cap=300)

    # 非月末但早于运行月首日同样不符（双重约束）
    with pytest.raises(ValueError):
        planner.plan_p2_tasks(cands, cutoff_date="2026-11-29", run_date=run_date)

    # 合法 2026-11-30 放行
    tasks_ok = planner.plan_p2_tasks(cands, cutoff_date=good_cd, run_date=run_date)
    assert len(tasks_ok) == 4  # 1 款 × 2 指标 × 累计+近期 2 窗
    assert all(t["params"]["end_date"] == good_cd for t in tasks_ok)
    wo_ok = planner.build_work_order(
        batch_id="b_g03",
        run_id="run_g03_ok",
        stage="P2",
        tasks=tasks_ok,
        cutoff_date=good_cd,
        run_date=run_date,
        authorization_ref="AUTH-G03",
        authorized_call_cap=300,
    )
    assert wo_ok["policy"]["cutoff_date"] == good_cd and wo_ok["schema_version"] == "st-wo-1.0"

    # CLI 子进程级：残月退出码非 0 且不写工单文件；合法日期退出 0 写盘
    cand_csv = tmp_path / "cands_g03.csv"
    cand_csv.write_text("batch_id,unified_app_id,candidate_source,selection_tier,approved_at_utc\nb_g03," + "a" * 24 + ",ads02_signed_csv,must_p1,2026-12-29T00:00:00Z\n", encoding="utf-8-sig")
    wo_bad_path = tmp_path / "wo_bad.json"
    p_bad = run_cli(
        tmp_path, "plan", "--stage", "P2", "--batch-id", "b_g03", "--run-id", "run_bad",
        "--candidates-csv", cand_csv, "--cutoff-date", bad_cd, "--run-date", run_date,
        "--authorization-ref", "AUTH-G03", "--authorized-call-cap", "300", "--out", wo_bad_path,
    )
    assert p_bad.returncode != 0 and p_bad.returncode == 2, p_bad.stdout + p_bad.stderr
    assert not wo_bad_path.exists()

    wo_good_path = tmp_path / "wo_good.json"
    p_good = run_cli(
        tmp_path, "plan", "--stage", "P2", "--batch-id", "b_g03", "--run-id", "run_good",
        "--candidates-csv", cand_csv, "--cutoff-date", good_cd, "--run-date", run_date,
        "--authorization-ref", "AUTH-G03", "--authorized-call-cap", "300", "--out", wo_good_path,
        "--explicit-registered-id", "a" * 24,
    )
    assert p_good.returncode == 0, p_good.stdout + p_good.stderr
    wo_disk = json.loads(wo_good_path.read_text(encoding="utf-8"))
    assert wo_disk["policy"]["cutoff_date"] == good_cd


# ---------------------------------------------------------------------------
# #2 planner 禁用工具硬拦出单
# ---------------------------------------------------------------------------


def test_failure_2_planner_hard_blocks_forbidden_tools_everywhere(tmp_path: Path):
    bad_tools = sorted(C.FORBIDDEN_TOOLS) + [
        "mcp__connector__sensortower-get-unified-app-details",
        "sensortower-get-publisher-details",  # 非 §6.1.4 允许工具
        "sensortower-get-top-apps",  # 默认未显式授权白名单时禁
    ]
    # 即使塞进 policy.allowed_tools 也仍拦的集合（永久禁用工具 + 非 4+1 白名单工具；top-apps 显式列入则允许）
    block_even_in_allow = sorted(C.FORBIDDEN_TOOLS) + ["sensortower-get-publisher-details"]
    good_params = {"publisher_id": PIDS["microfun"], "sort_by": "downloads", "limit": 100, "offset": 0}

    for bt in bad_tools:
        with pytest.raises(ValueError):
            planner.make_task(task_key="t_bad", tool=bt, mode="single_call", params={})
        with pytest.raises(ValueError):
            planner.build_work_order(
                batch_id="b_f2p",
                run_id="run_f2p",
                stage="P0",
                tasks=[{"task_key": "t_bad", "tool": bt, "mode": "single_call", "params": {}, "context": {}}],
                run_date="2026-12-28",
                authorization_ref="AUTH",
                authorized_call_cap=300,
            )

    for bt in block_even_in_allow:
        # 即使把禁用/非白名单工具塞进 policy.allowed_tools 也仍硬拦
        with pytest.raises(ValueError):
            planner.build_work_order(
                batch_id="b_f2p",
                run_id="run_f2p",
                stage="P0",
                tasks=[{"task_key": "t_bad", "tool": bt, "mode": "paginate_publisher_apps", "params": good_params, "context": {}}],
                policy={"allowed_tools": list(C.CORE_ALLOWED_TOOLS) + [bt]},
                run_date="2026-12-28",
                authorization_ref="AUTH",
                authorized_call_cap=300,
            )
        with pytest.raises(ValueError):
            planner.build_policy({"allowed_tools": list(C.CORE_ALLOWED_TOOLS) + [bt]}, run_date="2026-12-28")

    # custom_fields 过滤参数同样禁
    with pytest.raises(ValueError):
        planner.make_task(
            task_key="t_cf",
            tool="sensortower-get-publisher-apps",
            mode="paginate_publisher_apps",
            params={**good_params, "custom_fields": [{"id": "x"}]},
        )

    # 显式把 get-top-apps 列入 policy.allowed_tools 时按基线放行
    assert C.TOP_APPS_TOOL in planner.build_policy({"allowed_tools": list(C.CORE_ALLOWED_TOOLS) + [C.TOP_APPS_TOOL]}, run_date="2026-12-28")["allowed_tools"]

    # CLI 级禁用工具拒单
    out_wo = tmp_path / "should_not_exist.json"
    seeds_json = tmp_path / "seeds.json"
    seeds_json.write_text(json.dumps([{"seed_key": "mf", "queried_publisher_id": PIDS["microfun"]}]), encoding="utf-8")
    proc = run_cli(
        tmp_path, "plan", "--stage", "P0", "--batch-id", "b_f2cli", "--seeds-json", seeds_json,
        "--allowed-tools", "sensortower-get-publisher-apps,sensortower-get-unified-app-details",
        "--run-date", "2026-12-28", "--authorization-ref", "AUTH", "--authorized-call-cap", "300",
        "--out", out_wo,
    )
    assert proc.returncode == 2 and not out_wo.exists()


# ---------------------------------------------------------------------------
# G05 完整金样 + #5 / #6
# ---------------------------------------------------------------------------


def test_g05_full_golden_limit200_oversize_drop_to_100_partial_300_and_empty_tail_complete(tmp_path: Path):
    """G05 合成夹具（据 `探针T1回执.md` P3 读数 1,494,268 B / meta.count=2825 / 3 页 300 行，原包未回本机）。"""
    tencent_pid = "5614b2f53f07e2077c000059"  # T1 P3 目标主体（探针回执表 5）
    size_err = "Tool invocation failed: Result size 1494268 exceeds limit of 1000000 bytes"

    # 生成 2825 概念全集的前 3 页（300 个唯一 24-hex ID），混入少量非主 publisher_id 行以贴合 T1 子公司混排形态
    all_rows = []
    for i in range(300):
        rp = tencent_pid if i % 5 else PIDS["metacore"]  # 1/5 为行内子公司 ID（绝不据此派生新枚举任务！）
        all_rows.append(p0_row(f"{0x100000000000000000000000 + i:024x}", pub_id=rp, name=f"SynthApp{i}", dl=100000 - i))

    def fetch_g05(params: dict) -> dict:
        assert params["publisher_id"] == tencent_pid
        assert params["limit"] != 200, "limit=200 必须已被降档，不应再次请求 200"
        off = params["offset"]
        return p0_page(all_rows[off : off + 100], 2825)

    def fetch_with_first_200(params: dict) -> dict:
        if params["limit"] == 200:
            raise planner.ToolCallError(size_err, raw_bytes=size_err.encode("utf-8"))
        return fetch_g05(params)

    # 1) 完整金样主路径：首包 limit=200 1,494,268 B 超限 → 同 offset=0 降 limit=100 → 3 页 300 唯一 ID → 未翻完停 partial
    # 注：G05 按 T1 P3 授权显式跑 3 页样本（2825 > 500 软护栏，故该样本任务传 allow_large_full_enum=True 走满 3 页）；
    # 未特批（allow_large_full_enum=False）时同包在第 0 页即被 500 行软护栏暂停（下方一并验证，与 #6 口径互洽）。
    res = planner.run_p0_pagination(
        fetch_with_first_200,
        tencent_pid,
        seed_key="t1_tencent_g05",
        task_key="t_p0_g05",
        initial_limit=200,
        limit_ladder=[100, 50, 25, 10],
        soft_cap_rows=500,
        allow_large_full_enum=True,
        max_pages=3,  # 按 T1 授权只翻 3 页（300 行），未翻完全量 2825
    )
    assert [(c["params"]["limit"], c["params"]["offset"], c["outcome"]) for c in res["calls"]] == [
        (200, 0, "error"),
        (100, 0, "ok"),
        (100, 100, "ok"),
        (100, 200, "ok"),
    ]
    assert res["rows_fetched"] == 300 and res["unique_apps_fetched"] == 300 and res["pages_fetched"] == 3
    assert res["meta_count"] == 2825
    assert res["coverage_status"] == "partial"
    assert len(res["dedup_rows"]) == 300
    assert res["bundle_stopped_reason"] == "manual_stop"
    assert res["soft_page_cap_paused"] is False

    # 对照：同一主体未显式特批 allow_large_full_enum 时，首包 meta.count=2825>500 在第 0 页即软护栏暂停
    res_soft = planner.run_p0_pagination(
        fetch_with_first_200, tencent_pid, seed_key="t1_tencent_soft", initial_limit=200, allow_large_full_enum=False
    )
    assert res_soft["pages_fetched"] == 1 and res_soft["coverage_status"] == "partial"
    assert res_soft["stopped_reason"] == "soft_page_cap_paused"

    # 打包 → verify-bundle → ingest：入库后 `st_publisher_coverage` 同样 300/2825/partial
    wo_g05 = make_wo_for_results("b_g05", "run_g05_main", "P0", res["tasks"])
    zp = make_bundle(
        tmp_path / "g05_main.zip", res["calls"], batch_id="b_g05", run_id="run_g05_main", stage="P0", stopped_reason=res["bundle_stopped_reason"]
    )
    db = tmp_path / "g05.sqlite"
    vr = verifier.verify_bundle(zp, work_order=wo_g05, move_to_quarantine=False)
    assert vr.ok is True, vr.reasons
    r_ing = ingest.verify_and_ingest(zp, db, work_order=wo_g05, raw_archive_dir=tmp_path / "arch_g05", quarantine_dir=tmp_path / "q_g05")
    assert r_ing["ok"] is True
    conn = sqlite3.connect(str(db))
    conn.row_factory = sqlite3.Row
    cov = dict(conn.execute("SELECT * FROM st_publisher_coverage WHERE batch_id='b_g05'").fetchone())
    assert cov["coverage_status"] == "partial" and cov["meta_count"] == 2825 and cov["unique_apps_fetched"] == 300 and cov["rows_fetched"] == 300
    # 行内出现了非主 publisher_id（如 Metacore），但绝不派生递归枚举任务
    row_pids = [r[0] for r in conn.execute("SELECT DISTINCT row_publisher_id FROM st_publisher_app_observations")]
    assert PIDS["metacore"] in row_pids
    assert planner.derive_followup_enum_publisher_ids([{"publisher_id": p} for p in row_pids], tencent_pid) == [tencent_pid]
    conn.close()

    # 2) 100 行整除空尾页 `data=[], meta.count=0` → `complete` 不误报漂移（模块级 + 入库级）
    tail_rows = [p0_row(f"{0x200000000000000000000000 + i:024x}") for i in range(100)]

    def fetch_tail(params: dict) -> dict:
        if params["offset"] == 0:
            return p0_page(tail_rows, 100)
        assert params["offset"] == 100
        return p0_page([], 0)  # 空尾页 meta.count=0

    res_tail = planner.run_p0_pagination(
        fetch_tail, tencent_pid, seed_key="t1_tail100", task_key="t_p0_tail", initial_limit=100
    )
    assert res_tail["pages_fetched"] == 2 and len(res_tail["calls"]) == 2
    assert res_tail["coverage_status"] == "complete" and res_tail["pagination_drift_flag"] == 0
    assert res_tail["unique_apps_fetched"] == 100 and res_tail["meta_count"] == 100 and res_tail["natural_end"] is True

    wo_tail = make_wo_for_results("b_g05_tail", "run_g05_tail", "P0", res_tail["tasks"])
    zp_tail = make_bundle(tmp_path / "g05_tail.zip", res_tail["calls"], batch_id="b_g05_tail", run_id="run_g05_tail", stage="P0")
    r_tail_ing = ingest.verify_and_ingest(zp_tail, db, work_order=wo_tail, raw_archive_dir=tmp_path / "arch_g05", quarantine_dir=tmp_path / "q_g05")
    assert r_tail_ing["ok"] is True
    conn = sqlite3.connect(str(db))
    cov_tail = conn.execute("SELECT coverage_status, pagination_drift_flag, unique_apps_fetched, meta_count FROM st_publisher_coverage WHERE batch_id='b_g05_tail'").fetchone()
    conn.close()
    assert tuple(cov_tail) == ("complete", 0, 100, 100)


def test_failure_5_ladder_exhausted_failed_and_failure_6_soft_cap_paused(tmp_path: Path):
    qpid = "5614b2f53f07e2077c000059"
    size_err = "Tool invocation failed: Result size 1494268 exceeds limit of 1000000 bytes"

    # #5：100→50→25→10 同 offset=0 降档，10 仍超限 → failed 安全退出（绝不继续请求）
    attempted: list[tuple[int, int]] = []

    def always_oversize(params: dict) -> dict:
        attempted.append((params["limit"], params["offset"]))
        raise planner.ToolCallError(size_err)

    res5 = planner.run_p0_pagination(always_oversize, qpid, seed_key="f5_subj", task_key="t_f5", initial_limit=100)
    assert attempted == [(100, 0), (50, 0), (25, 0), (10, 0)]
    assert res5["calls_made"] == 4 and res5["coverage_status"] == "failed" and res5["unique_apps_fetched"] == 0

    wo5 = make_wo_for_results("b_f5", "run_f5", "P0", res5["tasks"])
    zp5 = make_bundle(tmp_path / "f5.zip", res5["calls"], batch_id="b_f5", run_id="run_f5", stage="P0", stopped_reason="manual_stop")
    db = tmp_path / "f5_f6.sqlite"
    r5 = ingest.verify_and_ingest(zp5, db, work_order=wo5, raw_archive_dir=tmp_path / "arch", quarantine_dir=tmp_path / "q")
    assert r5["ok"] is True
    conn = sqlite3.connect(str(db))
    assert conn.execute("SELECT coverage_status FROM st_publisher_coverage WHERE batch_id='b_f5'").fetchone()[0] == "failed"
    assert conn.execute("SELECT COUNT(*) FROM st_call_audit WHERE batch_id='b_f5' AND error_class='result_size_exceeded'").fetchone()[0] == 4
    conn.close()

    # #6：首包 meta.count=2825 > 500 且 allow_large_full_enum=false → 存首包即停，partial + soft_page_cap_paused（不烧预算）
    rows100 = [p0_row(f"{0x300000000000000000000000 + i:024x}") for i in range(100)]
    soft_calls = []

    def first_big(params: dict) -> dict:
        soft_calls.append(dict(params))
        return p0_page(rows100, 2825)

    res6 = planner.run_p0_pagination(
        first_big, qpid, seed_key="f6_subj", task_key="t_f6", initial_limit=100, soft_cap_rows=500, allow_large_full_enum=False
    )
    assert len(soft_calls) == 1  # 只打了第 0 页就停
    assert res6["coverage_status"] == "partial"
    assert res6["stopped_reason"] == "soft_page_cap_paused"
    assert res6["soft_page_cap_paused"] is True and res6["paused_pending_scope_decision"] is True
    assert res6["bundle_stopped_reason"] == "soft_page_cap_paused"  # bundle manifest STOPPED_REASONS 合法枚举
    assert "soft_page_cap_paused" in (res6["coverage_note"] or "")

    # 模块级任务 `context.allow_large_full_enum` 透传到 ingest
    seed_p0_tasks = planner.plan_p0_tasks([{"seed_key": "f6_subj", "queried_publisher_id": qpid}], policy={"initial_enum_limit": 100})
    assert seed_p0_tasks[0]["context"]["allow_large_full_enum"] is False
    assert seed_p0_tasks[0]["context"]["seed_key"] == "f6_subj"

    wo6 = make_wo_for_results("b_f6", "run_f6", "P0", res6["tasks"])
    zp6 = make_bundle(
        tmp_path / "f6.zip", res6["calls"], batch_id="b_f6", run_id="run_f6", stage="P0", stopped_reason="soft_page_cap_paused"
    )
    r6 = ingest.verify_and_ingest(zp6, db, work_order=wo6, raw_archive_dir=tmp_path / "arch", quarantine_dir=tmp_path / "q")
    assert r6["ok"] is True
    conn = sqlite3.connect(str(db))
    cov6 = conn.execute("SELECT coverage_status, coverage_note, unique_apps_fetched FROM st_publisher_coverage WHERE batch_id='b_f6'").fetchone()
    assert cov6[0] == "partial" and "soft_page_cap_paused" in cov6[1] and cov6[2] == 100
    conn.close()


def test_failure_8_planner_stops_early_on_duplicate_id_and_meta_count_drift(tmp_path: Path):
    qpid = PIDS["microfun"]

    def run_case(label: str, page2: dict, extra_page3: dict) -> dict:
        queued = [p0_page([p0_row("a" * 24), p0_row("b" * 24)], 4), page2, extra_page3]
        requested_offsets: list[int] = []

        def fetch(params: dict) -> dict:
            idx = len(requested_offsets)
            requested_offsets.append(params["offset"])
            return queued[idx]

        res = planner.run_p0_pagination(
            fetch, qpid, seed_key=f"f8_{label}", task_key=f"t_f8_{label}", initial_limit=2, soft_cap_rows=500, limit_ladder=[100, 50, 25, 10]
        )
        # 第 2 页即触发漂移主动停：第 3 页虽然已备好但绝不被请求（主动停证明）
        assert requested_offsets == [0, 2], (label, requested_offsets)
        assert res["pages_fetched"] == 2
        assert res["coverage_status"] == "partial" and res["pagination_drift_flag"] == 1

        wo = make_wo_for_results(f"b_f8_{label}", f"run_f8_{label}", "P0", res["tasks"])
        # 本用例 initial_limit=2 但 ladder 不含 2 时 next_limit 不会用到（无 size error）；入库时按 ledger params limit=2 逐页解析
        zp = make_bundle(tmp_path / f"f8_{label}.zip", res["calls"], batch_id=f"b_f8_{label}", run_id=f"run_f8_{label}", stage="P0")
        r = ingest.verify_and_ingest(zp, tmp_path / f"f8_{label}.sqlite", work_order=wo, raw_archive_dir=tmp_path / f"arch_{label}", quarantine_dir=tmp_path / "q")
        assert r["ok"] is True
        conn = sqlite3.connect(str(tmp_path / f"f8_{label}.sqlite"))
        cov = conn.execute("SELECT coverage_status, pagination_drift_flag, rows_fetched, unique_apps_fetched FROM st_publisher_coverage").fetchone()
        obs_cnt = conn.execute("SELECT COUNT(*) FROM st_publisher_app_observations").fetchone()[0]
        conn.close()
        return {"session": res, "db_cov": cov, "db_obs_cnt": obs_cnt}

    # 1) 第 2 页重复 ID（B 重复）：去重不双算，4 行原始仅 3 唯一
    out_dup = run_case("dup", p0_page([p0_row("b" * 24), p0_row("c" * 24)], 4), p0_page([p0_row("d" * 24)], 4))
    assert out_dup["db_cov"][0] == "partial" and out_dup["db_cov"][1] == 1
    assert out_dup["db_cov"][2] == 4 and out_dup["db_cov"][3] == 3 and out_dup["db_obs_cnt"] == 3

    # 2) 第 2 页非空 meta.count 漂移（4→5，且第 2 页只有 1 行不满足 len==limit 时也不会把 unique==5 误判 complete）
    out_mc = run_case("mc", p0_page([p0_row("c" * 24)], 5), p0_page([p0_row("d" * 24), p0_row("e" * 24)], 5))
    assert out_mc["session"]["coverage_status"] == "partial"
    assert out_mc["db_cov"][0] == "partial" and out_mc["db_cov"][1] == 1


# ---------------------------------------------------------------------------
# G09 完整金样（① 真 P0 + S1 真详情；② 合成肥鵝 P0 + S2 真详情；③ `.ru` S2 回退）
# ---------------------------------------------------------------------------


def test_g09_full_golden_gh_feie_ru_planner_and_db_ingest(tmp_path: Path):
    # ---------- ① Gossip Harbor：S3 真 P0 4 子包 → 1623318294 + US → hit_us；CN 子包 6472696051 前置选 CN ----------
    microfun_p0 = probe_json("s3_18_microfun")
    gh_rows = [r for r in microfun_p0["data"] if str(r["app_id"]) == UIDS["gossip_harbor"]]
    assert len(gh_rows) == 1
    gh_subs = planner.extract_sub_apps_from_p0_rows(gh_rows)
    assert len(gh_subs) == 4

    gh_cand = {"unified_app_id": UIDS["gossip_harbor"], "selection_tier": "must_p1", "candidate_source": "ads02_signed_csv", "approved_at_utc": "2026-12-29T00:00:00Z"}
    gh_plan = planner.plan_p1_candidate(gh_cand, gh_subs)
    assert gh_plan["skipped"] is False
    assert gh_plan["rep_sub_app_id"] == "1623318294" and gh_plan["initial_country"] == "US"
    assert gh_plan["tasks"][0]["params"] == {"app_id": "1623318294", "country": "US"}
    assert gh_plan["tasks"][0]["mode"] == "sub_app_with_fallback"
    assert gh_plan["tasks"][0]["context"]["p0_valid_countries"] == gh_subs[0]["valid_countries"]

    cn_plan = planner.plan_p1_candidate({**gh_cand, "preferred_sub_app_id": "6472696051"}, gh_subs)
    assert cn_plan["rep_sub_app_id"] == "6472696051" and cn_plan["initial_country"] == "CN"
    assert parsers.plan_initial_country("CN", ["CN"]) == "CN"

    # ---------- ② 肥鵝美食街：合成 P0 → 6756707358 + TW → 一次命中 ----------
    g09_synth = json.loads((SYN / "p0_synthetic_g09_subs.json").read_text(encoding="utf-8"))
    feie_uid = "f" * 24
    feie_subs = [{**s, "unified_app_id": feie_uid} for s in g09_synth["feie_food_street"]]
    feie_cand = {"unified_app_id": feie_uid, "selection_tier": "must_p1", "candidate_source": "ads02_signed_csv", "approved_at_utc": "2026-12-29T00:00:00Z"}
    feie_plan = planner.plan_p1_candidate(feie_cand, feie_subs)
    assert feie_plan["rep_sub_app_id"] == "6756707358" and feie_plan["initial_country"] == "TW"

    # ---------- ③ `.ru` 包：首查 US 未命中 → 按 sub_canonical_country="RU" 回退 → hit_canonical_fallback ----------
    ru_uid = "e" * 24
    ru_subs = [{**s, "unified_app_id": ru_uid} for s in g09_synth["merge_restyle_ru"]]
    ru_cand = {**feie_cand, "unified_app_id": ru_uid, "preferred_country": "US", "preferred_sub_app_id": "com.play.merge.restyle.ru"}
    ru_plan = planner.plan_p1_candidate(ru_cand, ru_subs)
    assert ru_plan["rep_sub_app_id"] == "com.play.merge.restyle.ru" and ru_plan["initial_country"] == "US"
    assert ru_plan["sub_canonical_country"] == "RU"

    detail_map = {
        ("1623318294", "US"): probe_bytes("s1_02_ios_gh"),
        ("6756707358", "TW"): probe_bytes("s2_08_6756707358_tw"),
        ("com.play.merge.restyle.ru", "US"): probe_bytes("s2_09_ru_pkg_us"),
        ("com.play.merge.restyle.ru", "RU"): probe_bytes("s2_10_ru_pkg_ru"),
    }

    def fetch_detail(params: dict) -> dict:
        key = (str(params["app_id"]), str(params["country"]))
        raw = detail_map[key]
        return json.loads(raw.decode("utf-8")), raw  # type: ignore[return-value]

    # run_p1_lookup 的 fetch_fn 返回 dict；这里同时保存原包字节用于打包验真
    raw_capture: dict[tuple[str, str], bytes] = {}

    def fetch_p1(params: dict) -> dict:
        k = (str(params["app_id"]), str(params["country"]))
        raw_capture[k] = detail_map[k]
        return json.loads(detail_map[k].decode("utf-8"))

    r_gh = planner.run_p1_lookup(fetch_p1, gh_plan["tasks"][0])
    assert r_gh["store_hit_status"] == "hit_us" and r_gh["confirmed_country"] == "US"
    assert r_gh["fallback_used"] is False and len(r_gh["calls"]) == 1

    r_feie = planner.run_p1_lookup(fetch_p1, feie_plan["tasks"][0])
    assert r_feie["store_hit_status"].startswith("hit_") and r_feie["confirmed_country"] == "TW"
    assert r_feie["fallback_used"] is False and len(r_feie["calls"]) == 1

    r_ru = planner.run_p1_lookup(fetch_p1, ru_plan["tasks"][0])
    assert [(c["params"]["app_id"], c["params"]["country"]) for c in r_ru["calls"]] == [
        ("com.play.merge.restyle.ru", "US"),
        ("com.play.merge.restyle.ru", "RU"),
    ]
    assert r_ru["fallback_used"] is True and len(r_ru["calls"]) == 2  # 最多 1 次回退
    assert r_ru["store_hit_status"] == "hit_canonical_fallback" and r_ru["confirmed_country"] == "RU"

    # 用 planner 产出的任务与 run_p1_lookup 的调用记录打合规包并真实验真、入库
    batch_id = "b_g09_full"
    all_p1_calls = []
    for rr in (r_gh, r_feie, r_ru):
        for c in rr["calls"]:
            c2 = dict(c)
            k = (str(c2["params"]["app_id"]), str(c2["params"]["country"]))
            c2["raw_bytes"] = detail_map[k]
            all_p1_calls.append(c2)

    tasks_p1 = [gh_plan["tasks"][0], feie_plan["tasks"][0], ru_plan["tasks"][0]]
    # 唯一 task_key（本例三款各不相同）
    assert len({t["task_key"] for t in tasks_p1}) == 3
    wo_p1 = make_wo_for_results(batch_id, "run_g09_p1", "P1", tasks_p1)
    zp = make_bundle(tmp_path / "g09_p1.zip", all_p1_calls, batch_id=batch_id, run_id="run_g09_p1", stage="P1")
    db = tmp_path / "g09.sqlite"
    r_ing = ingest.verify_and_ingest(zp, db, work_order=wo_p1, raw_archive_dir=tmp_path / "arch", quarantine_dir=tmp_path / "q")
    assert r_ing["ok"] is True, r_ing

    conn = sqlite3.connect(str(db))
    conn.row_factory = sqlite3.Row
    p_gh = conn.execute("SELECT store_hit_status, confirmed_country FROM st_store_pages WHERE unified_app_id=? AND sub_app_id='1623318294'", (UIDS["gossip_harbor"],)).fetchone()
    assert tuple(p_gh) == ("hit_us", "US")
    p_feie = conn.execute("SELECT store_hit_status, confirmed_country FROM st_store_pages WHERE unified_app_id=? AND sub_app_id='6756707358'", (feie_uid,)).fetchone()
    assert p_feie["store_hit_status"].startswith("hit_") and p_feie["confirmed_country"] == "TW"
    ru_pages = [dict(r) for r in conn.execute("SELECT * FROM st_store_pages WHERE unified_app_id=? ORDER BY requested_country", (ru_uid,))]
    assert len(ru_pages) == 2
    assert sum(1 for p in ru_pages if p["is_primary_rep"] == 1) == 1
    ru_primary = [p for p in ru_pages if p["is_primary_rep"] == 1][0]
    assert ru_primary["store_hit_status"] == "hit_canonical_fallback" and ru_primary["confirmed_country"] == "RU"
    assert all(p["source_call_id"] and p["source_call_id"].startswith("run_g09_p1:") for p in ru_pages)
    conn.close()


def test_p1_fallback_priority_max_one_and_terminal_residual_no_fallback():
    # 回退优先级：① sub_canonical_country → ② top_countries → ③ 可读性 → ④ sorted(valid)
    j1 = {
        "active": True,
        "release_status": "REGIONAL_RELEASE",
        "valid_countries": ["GB", "TW", "JP", "FR"],
        "top_countries": ["JP", "GB"],
        "country_release_date": None,
        "store_removal_date": None,
    }
    d1 = parsers.plan_p1_first_lookup(j1, "US", "TW")
    assert d1["need_fallback"] is True and d1["next_country"] == "TW"  # sub_canonical_country 压过 top_countries 的 JP
    assert d1["fallback_queue"][0] == "TW" and d1["fallback_queue"][1] == "JP"

    # 若 sub_canonical_country 不在 j1.valid_countries 则跳过 canon，走 top_countries 的 JP
    d2 = parsers.plan_p1_first_lookup(j1, "US", "FRXX")
    assert d2["next_country"] == "JP"

    # 回退一次后仍不满足硬判据 → miss_fallback_exhausted 且绝不再有第 3 次请求
    task = {
        "task_key": "t_p1_exhaust",
        "tool": "sensortower-get-sub-app-details",
        "mode": "sub_app_with_fallback",
        "params": {"app_id": "com.test.app", "country": "US"},
        "context": {"unified_app_id": "1" * 24, "sub_canonical_country": "JP", "p0_valid_countries": ["GB", "JP", "TW"]},
    }
    calls_made: list[dict] = []

    def miss_fetch(params: dict) -> dict:
        calls_made.append(dict(params))
        cc = params["country"]
        return {
            **j1,
            "app_id": "com.test.app",
            "country": cc,
            "valid_countries": ["GB", "JP", "TW"],
            "top_countries": ["JP"],
            "country_release_date": None,
        }

    out = planner.run_p1_lookup(miss_fetch, task)
    assert [c["country"] for c in calls_made] == ["US", "JP"]  # 严格 1 + 最多 1 次回退，没有第 3 次
    assert out["store_hit_status"] == "miss_fallback_exhausted" and out["confirmed_country"] is None

    # 无有效区请求 US 一次即停：len(valid)==0 前置选 US；若回包 active 且 valid=[] 且无下架 → no_valid_country_unconfirmed 停
    sub_no_valid = {"app_id": "111", "os": "ios", "active": True, "canonical_country": "", "valid_countries": [], "updated_date": "2026-01-01"}
    p_nv = planner.plan_p1_candidate({"unified_app_id": "2" * 24, "selection_tier": "must_p1"}, [sub_no_valid])
    assert p_nv["initial_country"] == "US"

    j_empty_valid = {
        "app_id": "111", "country": "US", "active": True, "release_status": "PRE_REGISTRATION",
        "valid_countries": [], "country_release_date": None, "store_removal_date": None,
    }
    s_nv = planner.P1FallbackSession(p_nv["tasks"][0])
    s_nv.next_request()
    s_nv.feed_ok(j_empty_valid)
    assert s_nv.done is True and s_nv.final_hit_status == "no_valid_country_unconfirmed" and s_nv.confirmed_country is None
    assert s_nv.next_request() is None and len(s_nv.call_records) == 1

    # S1 05 下架残存（active=False、release_status=INACTIVE、valid=[] 但 country_release_date 非空）一次即停、confirmed_country=None
    s_del = planner.P1FallbackSession(task)
    s_del.next_request()
    s_del.feed_ok(probe_json("s1_05_cookie_delisted"), raw_bytes=probe_bytes("s1_05_cookie_delisted"))
    assert s_del.done is True and s_del.final_hit_status == "inactive_or_delisted_residual" and s_del.confirmed_country is None
    assert len(s_del.call_records) == 1


def test_p1_addendum2_all_inactive_last_updated_priority_and_p1b_default_off():
    # 补记 2：全下架子包按最后更新日降序优先（空串最小），再 prefer_ios、valid_country_count、app_id
    subs_inactive = [
        {"app_id": "and_old", "os": "android", "active": False, "canonical_country": "US", "valid_countries": [], "updated_date": "2026-05-01"},
        {"app_id": "ios_new", "os": "ios", "active": False, "canonical_country": "US", "valid_countries": [], "updated_date": "2026-11-10"},
        {"app_id": "and_blank", "os": "android", "active": False, "canonical_country": "US", "valid_countries": [], "updated_date": ""},
    ]
    plan = planner.plan_p1_candidate({"unified_app_id": "3" * 24, "selection_tier": "must_p1"}, subs_inactive)
    assert plan["rep_sub_app_id"] == "ios_new"  # 更新日最新压过其他因素
    assert plan["rep_selection_reason"] == "last_updated_desc_all_inactive"

    # 同为全下架相同更新日 → prefer_ios 优先
    subs_tie = [
        {"app_id": "and_x", "os": "android", "active": False, "canonical_country": "", "valid_countries": [], "updated_date": "2026-11-10"},
        {"app_id": "ios_x", "os": "ios", "active": False, "canonical_country": "", "valid_countries": [], "updated_date": "2026-11-10"},
    ]
    plan_tie = planner.plan_p1_candidate({"unified_app_id": "3" * 24, "selection_tier": "must_p1"}, subs_tie)
    assert plan_tie["rep_sub_app_id"] == "ios_x"

    # 有现售有效子包时仍按原排序键（不被全下架规则干扰）
    subs_mixed = subs_inactive + [
        {"app_id": "active_us_android", "os": "android", "active": True, "canonical_country": "US", "valid_countries": ["US"], "updated_date": "2026-01-01"}
    ]
    plan_mixed = planner.plan_p1_candidate({"unified_app_id": "3" * 24, "selection_tier": "must_p1"}, subs_mixed)
    assert plan_mixed["rep_sub_app_id"] == "active_us_android" and plan_mixed["rep_selection_reason"] == "active_valid_rank"

    # P1b 第二平台增补默认关闭；selection_tier='skip' 不产 P1 任务；secondary_platform 仍产主代表页（is_primary_rep=1）
    subs_two_os = [
        {"app_id": "ios1", "os": "ios", "active": True, "canonical_country": "US", "valid_countries": ["US"], "updated_date": "2026-11-01"},
        {"app_id": "and1", "os": "android", "active": True, "canonical_country": "US", "valid_countries": ["US"], "updated_date": "2026-11-01"},
    ]
    # skip 被排除；给 secondary_platform 候选提供两个平台子包后，默认仅产 1 条主代表任务（is_primary_rep=1）
    subs_4 = [{**s, "unified_app_id": "4" * 24} for s in subs_two_os]
    t_default = planner.plan_p1_tasks([{"unified_app_id": "4" * 24, "selection_tier": "secondary_platform"}, {"unified_app_id": "5" * 24, "selection_tier": "skip"}], subs_4)
    assert len(t_default) == 1 and t_default[0]["context"]["is_primary_rep"] == 1

    t_p1b_on = planner.plan_p1_tasks([{"unified_app_id": "4" * 24, "selection_tier": "secondary_platform"}], subs_4, enable_secondary_platform=True)
    assert len(t_p1b_on) == 2
    prim_flags = sorted(t["context"]["is_primary_rep"] for t in t_p1b_on)
    assert prim_flags == [0, 1]


# ---------------------------------------------------------------------------
# G13 planner 绝不从行内 61ba18d7… 派生递归任务 + Stage 0 双锚点
# ---------------------------------------------------------------------------


def test_g13_planner_no_recursive_enum_from_row_61ba_and_404_seed_handling(tmp_path: Path):
    moon_pid = PIDS["moon_active"]
    bad_label_pid = PIDS["magmatic_61ba_404"]  # 61ba18d7...
    assert bad_label_pid == "61ba18d718009737863aa7db"

    # 1) 真 S3 14 Moon Active 入库，行内 Travel Town 的 row_publisher_id 确实是 61ba18d7…
    params = {"publisher_id": moon_pid, "sort_by": "downloads", "limit": 100, "offset": 0}
    raw_moon = probe_bytes("s3_14_moon_active")
    pj_moon = json.loads(raw_moon.decode("utf-8"))
    assert pj_moon["meta"]["count"] == len(pj_moon["data"])  # 单页完整

    task = {
        "task_key": "t_g13_moon",
        "tool": "sensortower-get-publisher-apps",
        "mode": "paginate_publisher_apps",
        "params": params,
        "context": {"seed_key": "moon_active", "queried_publisher_id": moon_pid, "scope_policy": "full_enum", "allow_large_full_enum": False},
    }
    wo = make_wo_for_results("b_g13_b2", "run_g13_moon", "P0", [task])
    zp = make_bundle(
        tmp_path / "g13_moon.zip",
        [{"tool_name": "sensortower-get-publisher-apps", "params": params, "raw_bytes": raw_moon, "task_key": "t_g13_moon", "entity_key": "moon_active"}],
        batch_id="b_g13_b2",
        run_id="run_g13_moon",
        stage="P0",
    )
    db = tmp_path / "g13.sqlite"
    r = ingest.verify_and_ingest(zp, db, work_order=wo, raw_archive_dir=tmp_path / "arch", quarantine_dir=tmp_path / "q")
    assert r["ok"] is True

    conn = sqlite3.connect(str(db))
    conn.row_factory = sqlite3.Row
    rows_db = [dict(row) for row in conn.execute("SELECT unified_app_id, row_publisher_id FROM st_publisher_app_observations WHERE batch_id='b_g13_b2'")]
    conn.close()
    row_pids = {r["row_publisher_id"] for r in rows_db}
    assert bad_label_pid in row_pids  # 前提成立：库内行级确实出现了 61ba18d7…

    # planner 模块级：从行内 row_publisher_id 派生后续枚举目标时，只保留查询主体本身，绝不返回 61ba18d7…
    follow = planner.derive_followup_enum_publisher_ids(rows_db, moon_pid)
    assert follow == [moon_pid] and bad_label_pid not in follow

    # planner 出单侧：仅显式签字种子允许生成 P0 任务；对已知 404 归属标签即使作为 seed qpid 传入也不生成枚举任务
    p0_tasks_explicit = planner.plan_p0_tasks([{"seed_key": "moon_active", "queried_publisher_id": moon_pid}])
    assert len(p0_tasks_explicit) == 1 and p0_tasks_explicit[0]["params"]["publisher_id"] == moon_pid
    p0_tasks_with_label = planner.plan_p0_tasks(
        [{"seed_key": "moon_active", "queried_publisher_id": moon_pid}, {"seed_key": "mag_61ba", "queried_publisher_id": bad_label_pid}]
    )
    assert [t["params"]["publisher_id"] for t in p0_tasks_with_label] == [moon_pid]
    assert all(t["params"]["publisher_id"] != bad_label_pid for t in p0_tasks_with_label)

    # Stage 0 锚定若落到已知 404 标签 → 标 not_enumerable，关联母集团并写入说明，不进可枚举列表
    fake_app_search = {"searches": [{"term": "Travel Town", "results": [{"id": UIDS["travel_town"], "name": "Travel Town", "publisher_id": bad_label_pid, "publisher_name": "Magmatic Games"}]}]}
    anchor = planner.resolve_stage0_anchor(fake_app_search, None, anchor_app_name="Travel Town")
    assert anchor["not_enumerable"] is True and anchor["coverage_status"] == "not_enumerable"

    s0_plan = planner.plan_stage0_plan([{"seed_key": "mag_61ba", "seed_name": "Magmatic Games", "queried_publisher_id": bad_label_pid}])
    assert s0_plan["tasks"] == []
    assert len(s0_plan["not_enumerable_seeds"]) == 1 and s0_plan["not_enumerable_seeds"][0]["coverage_status"] == "not_enumerable"


def test_stage0_dual_anchor_reuse_real_probe_search_and_hex_guard():
    # 已确认 24 位 hex publisher_id → 复用零调用
    p_reuse = planner.plan_stage0_plan([{"seed_key": "mf", "seed_name": "Microfun", "queried_publisher_id": PIDS["microfun"]}])
    assert p_reuse["tasks"] == [] and p_reuse["reused_seeds"][0]["queried_publisher_id"] == PIDS["microfun"]

    # 未知主体 → 双锚点 search-entities 任务（app limit=5 + publisher 交叉核对）
    p_s0 = planner.plan_stage0_plan([{"seed_key": "hortor_feie", "seed_name": "Hortor", "anchor_app_name": "肥鵝美食街"}])
    assert len(p_s0["tasks"]) == 2
    assert p_s0["tasks"][0]["tool"] == "sensortower-search-entities"
    assert p_s0["tasks"][0]["params"] == {"terms": ["肥鵝美食街"], "entity_type": "app", "os": "unified", "limit": 5}
    assert p_s0["tasks"][1]["params"]["entity_type"] == "publisher"

    # 用 S3 真搜索原包 `03_R3_search_apps_absent_seeds.json` 与 `01_R3_search_publisher_seeds.json` 测双锚点解析
    s3_raw = PROBE_ROOT / "02_publisher_apps/S3_R3R4/raw"
    app_search = json.loads((s3_raw / "03_R3_search_apps_absent_seeds.json").read_text(encoding="utf-8"))
    pub_search = json.loads((s3_raw / "01_R3_search_publisher_seeds.json").read_text(encoding="utf-8"))
    res = planner.resolve_stage0_anchor(app_search, pub_search, anchor_app_name="肥鵝美食街", seed_name="Hortor")
    assert res["resolved"] is True and res["publisher_id"] == "63751701ad4adb323f9fbcfe"
    assert C.is_valid_unified_publisher_id(res["publisher_id"])
    # `01` 搜索批次未含 Hortor，故交叉核对如实报 False（不谎报交叉命中）
    assert res["cross_checked_with_publisher_search"] is False

    # 交叉核对正例：Microfun 锚定 ID 在真 `01` publisher 搜索结果中匹配命中
    mf_app_search = {"searches": [{"term": "Merge", "results": [{"id": UIDS["merge_mayor"], "name": "Merge X", "publisher_id": PIDS["microfun"], "publisher_name": "Microfun"}]}]}
    res_mf = planner.resolve_stage0_anchor(mf_app_search, pub_search, anchor_app_name="Merge", seed_name="Microfun")
    assert res_mf["publisher_id"] == PIDS["microfun"] and res_mf["cross_checked_with_publisher_search"] is True

    # 非 24 位 hex（iOS 数字 publisher_id 陷阱 S3 `04`）不可作为 unified 枚举 ID
    trap_search = json.loads((s3_raw / "04_R3_search_publisher_ios_trap.json").read_text(encoding="utf-8"))
    trap_app = {"searches": [{"term": "Microfun", "results": trap_search["searches"][0]["results"]}]}
    res_trap = planner.resolve_stage0_anchor(trap_app, None, anchor_app_name="Microfun")
    assert res_trap["resolved"] is False and res_trap["publisher_id"] is None

    with pytest.raises(ValueError):
        planner.plan_p0_tasks([{"seed_key": "bad_numeric", "queried_publisher_id": "1315938649"}])


# ---------------------------------------------------------------------------
# P2 批大小、窗开关、跳过规则与四类未请求原因；预算硬闸、dry-plan、续跑
# ---------------------------------------------------------------------------


def test_p2_batching_windows_skip_flags_and_not_requested_reasons():
    in_ids = [f"{i:024x}" for i in range(1, 54)]  # 53 个 in_window
    unk_ids = ["b" * 24, "c" * 24]  # 2 个 release_date_unknown
    post_ids = ["d" * 24, "e" * 24]  # 2 个 post_cutoff_launch
    skip_id = "f" * 24
    cands = (
        [{"unified_app_id": u, "selection_tier": "must_p1", "window_eligibility": "in_window"} for u in in_ids]
        + [{"unified_app_id": u, "selection_tier": "must_p1", "window_eligibility": "release_date_unknown"} for u in unk_ids]
        + [{"unified_app_id": u, "selection_tier": "must_p1", "window_eligibility": "post_cutoff_launch"} for u in post_ids]
        + [{"unified_app_id": skip_id, "selection_tier": "skip", "window_eligibility": "in_window"}]
    )

    # 默认 skip_p2_for_post_cutoff=False、recent_enabled=True：全部 57 个非 skip 全送审
    t_def = planner.plan_p2_tasks(cands, cutoff_date="2026-11-30", run_date="2026-12-28")
    assert len(t_def) == 8  # 57 → 50+7 两批 × 下载/收入分开 × 累计/近期 2 窗 = 8
    for t in t_def:
        assert t["tool"] == "sensortower-get-app-performance-metrics" and t["mode"] == "single_call"
        assert len(t["params"]["unified_app_ids"]) <= 50
        assert t["params"]["os"] == "unified" and t["params"]["aggregate"] is True and t["params"]["end_date"] == "2026-11-30"
        assert t["context"]["requested_ids"] == t["params"]["unified_app_ids"] and t["context"]["window_type"] in C.WINDOW_TYPES
    cum_dl_ids = {u for t in t_def if t["context"]["window_type"] == "cumulative_2010" and t["params"]["metric"] == "downloads" for u in t["params"]["unified_app_ids"]}
    cum_rev_ids = {u for t in t_def if t["context"]["window_type"] == "cumulative_2010" and t["params"]["metric"] == "revenue" for u in t["params"]["unified_app_ids"]}
    assert cum_dl_ids == cum_rev_ids and len(cum_dl_ids) == 57  # 下载与收入同批 ID 但分开请求
    assert skip_id not in cum_dl_ids and set(unk_ids) <= cum_dl_ids and set(post_ids) <= cum_dl_ids

    # skip_p2_for_post_cutoff=True：只跳严格 post_cutoff_launch，release_date_unknown 永不跳
    t_skip_post = planner.plan_p2_tasks(cands, cutoff_date="2026-11-30", run_date="2026-12-28", skip_p2_for_post_cutoff=True, recent_enabled=True)
    sent_ids = {u for t in t_skip_post for u in t["params"]["unified_app_ids"]}
    assert len(sent_ids) == 55 and set(post_ids).isdisjoint(sent_ids) and set(unk_ids) <= sent_ids
    nr = planner.compute_p2_not_requested(cands, t_skip_post, cutoff_date="2026-11-30", run_date="2026-12-28", skip_p2_for_post_cutoff=True, recent_enabled=True)
    assert nr["cumulative_2010"]["post_cutoff_skipped"]["unified_app_ids"] == sorted(post_ids)
    assert nr["cumulative_2010"]["candidate_marked_skip"]["unified_app_ids"] == [skip_id]
    assert set(unk_ids).isdisjoint(nr["cumulative_2010"]["post_cutoff_skipped"]["unified_app_ids"])

    # recent_enabled=False：无 recent_6m 任务，recent 窗未请求原因 optional_window_disabled
    t_no_recent = planner.plan_p2_tasks(cands, cutoff_date="2026-11-30", run_date="2026-12-28", recent_enabled=False)
    assert len(t_no_recent) == 4 and all(t["context"]["window_type"] == "cumulative_2010" for t in t_no_recent)
    nr2 = planner.compute_p2_not_requested(cands, t_no_recent, cutoff_date="2026-11-30", run_date="2026-12-28", recent_enabled=False)
    assert nr2["recent_6m"]["optional_window_disabled"]["count"] == 57

    # budget_deferred：任务被预算裁掉部分批次后，未进入任何任务 ID 集的候选记 budget_deferred
    partial_tasks = t_def[:2]  # t_def 按 metric 内层循环：前 2 个任务是 b001 的 downloads + revenue（共 50 款），b002 的 7 款未派
    nr3 = planner.compute_p2_not_requested(cands, partial_tasks, cutoff_date="2026-11-30", run_date="2026-12-28")
    assert nr3["cumulative_2010"]["budget_deferred"]["count"] == 7  # b002 批 7 款未派累计指标
    deferred_set = set(nr3["cumulative_2010"]["budget_deferred"]["unified_app_ids"])
    first50_ids = {u for t in partial_tasks for u in t["params"]["unified_app_ids"]}
    expected_deferred = (set(in_ids) | set(unk_ids) | set(post_ids)) - first50_ids
    assert deferred_set == expected_deferred and len(deferred_set) == 7
    assert nr3["recent_6m"]["budget_deferred"]["count"] == 57
    assert set(nr3["not_requested_reasons_enum"]) == set(C.NOT_REQUESTED_REASONS)

    # 超 50 ID/批硬约束拒绝
    with pytest.raises(ValueError):
        planner.plan_p2_tasks(cands, batch_size=51, cutoff_date="2026-11-30", run_date="2026-12-28")


def test_two_level_budget_gate_dry_plan_and_resume_filtering(tmp_path: Path):
    def mk_tasks(n: int) -> list[dict]:
        return [
            {"task_key": f"t_{i:03d}", "tool": "sensortower-get-app-performance-metrics", "mode": "single_call", "params": {"metric": "revenue", "unified_app_ids": [f"{i:024x}"]}, "context": {"window_type": "cumulative_2010"}}
            for i in range(n)
        ]

    base_kwargs = dict(batch_id="b_bud", run_id="run_bud", stage="P2", run_date="2026-12-28", tasks=mk_tasks(5))

    # 单单硬顶 <=30
    with pytest.raises(ValueError):
        planner.build_work_order(**base_kwargs, authorization_ref="A", authorized_call_cap=300, budget_cap_calls=31)
    # 无有效 authorization_ref / authorized_call_cap 拒绝出单
    with pytest.raises(ValueError):
        planner.build_work_order(**base_kwargs, authorization_ref="", authorized_call_cap=300)
    with pytest.raises(ValueError):
        planner.build_work_order(**base_kwargs, authorization_ref=None, authorized_call_cap=300)
    with pytest.raises(ValueError):
        planner.build_work_order(**base_kwargs, authorization_ref="A", authorized_call_cap=0)
    # 累计已耗 + 新工单上限 <= authorized_call_cap
    with pytest.raises(ValueError):
        planner.build_work_order(**base_kwargs, authorization_ref="A", authorized_call_cap=300, spent_calls=280, budget_cap_calls=30)
    wo_edge = planner.build_work_order(**base_kwargs, authorization_ref="A", authorized_call_cap=300, spent_calls=270, budget_cap_calls=30)
    assert wo_edge["budget_cap_calls"] == 30 and wo_edge["authorized_call_cap"] == 300

    # dry-plan：estimated_calls <= authorized_call_cap 且 authorization_ref 非空
    d_ok = planner.dry_plan(stage="P2", tasks=mk_tasks(10), run_date="2026-12-28", authorization_ref="AUTH", authorized_call_cap=50)
    assert d_ok["ok"] is True and d_ok["estimated_calls"] == 10 <= 50 and d_ok["authorization_ref"] == "AUTH"

    d_over = planner.dry_plan(stage="P2", tasks=mk_tasks(20), run_date="2026-12-28", authorization_ref="AUTH", authorized_call_cap=10, budget_cap_calls=30)
    assert d_over["ok"] is False and d_over["checks"]["estimated_calls_le_authorized_cap"] is False

    # 多工单切分 <=30 且累计授权顶逐单核验
    orders = planner.plan_work_orders(batch_id="b_bud", run_id_prefix="run_multi", stage="P2", tasks=mk_tasks(65), run_date="2026-12-28", authorization_ref="A", authorized_call_cap=200, budget_cap_calls=30)
    assert [len(o["tasks"]) for o in orders] == [30, 30, 5]
    assert len({o["run_id"] for o in orders}) == 3 and all(o["budget_cap_calls"] == 30 for o in orders)
    with pytest.raises(ValueError):
        planner.plan_work_orders(batch_id="b_bud", run_id_prefix="run_multi2", stage="P2", tasks=mk_tasks(65), run_date="2026-12-28", authorization_ref="A", authorized_call_cap=65, budget_cap_calls=30)

    # CLI dry-plan 子进程（Gate-1 输出契约）
    seeds_j = tmp_path / "seeds_dry.json"
    seeds_j.write_text(json.dumps([{"seed_key": "mf", "queried_publisher_id": PIDS["microfun"]}]), encoding="utf-8")
    p_ok = run_cli(tmp_path, "dry-plan", "--stage", "P0", "--batch-id", "b_dry", "--seeds-json", seeds_j, "--run-date", "2026-12-28", "--authorization-ref", "AUTH-Q2", "--authorized-call-cap", "300")
    assert p_ok.returncode == 0, p_ok.stdout + p_ok.stderr
    j_ok = json.loads(p_ok.stdout)
    assert j_ok["ok"] is True and j_ok["authorization_ref"] == "AUTH-Q2" and j_ok["estimated_calls"] <= 300

    p_no_auth = run_cli(tmp_path, "dry-plan", "--stage", "P0", "--batch-id", "b_dry", "--seeds-json", seeds_j, "--run-date", "2026-12-28", "--authorized-call-cap", "300")
    assert p_no_auth.returncode == 2
    j_no = json.loads(p_no_auth.stdout)
    assert j_no["ok"] is False and not j_no["authorization_ref"]

    # §6.8.2 续跑排单：仅排除 ok 与永久 404/422/output_validation_error，503 中断保留重跑
    resume_tasks = [{"task_key": k} for k in ("t_ok", "t_404", "t_422", "t_oval", "t_503")]
    ledger = [
        {"task_key": "t_ok", "outcome": "ok", "error_class": None},
        {"task_key": "t_404", "outcome": "error", "error_class": "http_404"},
        {"task_key": "t_422", "outcome": "error", "error_class": "http_422"},
        {"task_key": "t_oval", "outcome": "error", "error_class": "output_validation_error"},
        {"task_key": "t_503", "outcome": "error", "error_class": "http_5xx"},
    ]
    rem = planner.filter_resumable_tasks(resume_tasks, ledger)
    assert [t["task_key"] for t in rem] == ["t_503"]


def test_validate_candidates_rules_signed_registered_and_no_self_filter():
    known = {"a" * 24, "b" * 24}
    base_c = {"candidate_source": "ads02_signed_csv", "selection_tier": "must_p1", "approved_at_utc": "2026-12-29T00:00:00Z"}
    good = planner.validate_candidates(
        [{**base_c, "unified_app_id": "a" * 24}, {**base_c, "unified_app_id": "b" * 24, "selection_tier": "skip"}],
        known_unified_app_ids=known,
    )
    assert good["ok"] is True and good["non_skip_count"] == 1 and good["skip_count"] == 1

    # 1) 非签字来源拒绝
    r_src = planner.validate_candidates([{**base_c, "unified_app_id": "a" * 24, "candidate_source": "planner_self_pick"}], known_unified_app_ids=known)
    assert r_src["ok"] is False and any(e["code"] == "unsigned_candidate_source" for e in r_src["errors"])

    # 2) ID 不在库且未显式登记 → 拒绝；加入显式登记 → 通过
    unlisted = {**base_c, "unified_app_id": "9" * 24}
    r_un = planner.validate_candidates([unlisted], known_unified_app_ids=known)
    assert r_un["ok"] is False and any(e["code"] == "candidate_id_not_in_catalog_or_registered" for e in r_un["errors"])
    r_reg = planner.validate_candidates([unlisted], known_unified_app_ids=known, explicit_registered_ids={"9" * 24})
    assert r_reg["ok"] is True

    # 3) 未授权自筛（指标阈值或机械提示过滤）拒绝
    r_filter = planner.validate_candidates([{**base_c, "unified_app_id": "a" * 24}], known_unified_app_ids=known, filters={"min_downloads": 1000})
    assert r_filter["ok"] is False and any(e["code"] == "unauthorized_self_filter" for e in r_filter["errors"])

    # 4) 未批准时间 / 重复 ID 拒绝
    r_no_appr = planner.validate_candidates([{**base_c, "unified_app_id": "a" * 24, "approved_at_utc": None}], known_unified_app_ids=known)
    assert r_no_appr["ok"] is False and any(e["code"] == "missing_candidate_approval" for e in r_no_appr["errors"])
    r_dup = planner.validate_candidates([{**base_c, "unified_app_id": "a" * 24}, {**base_c, "unified_app_id": "a" * 24}], known_unified_app_ids=known)
    assert r_dup["ok"] is False and any(e["code"] == "duplicate_unified_app_id" for e in r_dup["errors"])
