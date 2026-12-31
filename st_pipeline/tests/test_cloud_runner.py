"""B3 云端纯标准库执行包与单文本自举器离线验收测试。

覆盖派工单 B3 第三节全部验收点（全程离线：不联网、不调 ST MCP、不装包、不真 sleep）：
1. 静态 AST/import 与零网络客户端/零 `st_rvd` 依赖证明；`VERSION.json` 与 `pipeline_version` 对齐。
2. 失败注入 #1（2×429 / 3×503 / 退避 15→45 后恢复与超时累计）、#4（401/403 0 重试全局熔断封包）、
   #5（枚举 100→50→25→10 与指标 50→25→10 降档）、#6（500 行软护栏 `partial`+`soft_page_cap_paused`）。
3. 错误矩阵补充：入参校验错立即停单；输出校验错/404/422 0 重试 `.txt` 标 `fetch_failed`/`not_enumerable`；#2 云端禁工具硬拦；#8 漂移/重复 ID 停翻。
4. #9 `schemas_minimal` 拒收脏载荷（与 B1 `validate_inline_payload` 逐字对齐）且 0 脏 JSON 写入，与本机 `verify-bundle` 构成双重拒收。
5. 捕获四模式（`harness_spillover_copied` 逐字节复制、`transcript_extracted` 按 `tool_use_id` 原样提取、transcript 不可读降级 `agent_inline_serialized`、`error_text` 原文 `.txt`）。
6. cloud `pack` → 本机 `verify-bundle` CLI（退出码 0）→ B1 `ingest` 入库联调；篡改包本机退出码 2 隔离且 SQLite 零写入；云端凭据特征拒打包。
7. 预算硬闸（含失败与重试每次调用前扣减，触顶 `budget_cap`，台账与 manifest 计数一致）。
8. `export-bootstrap` 实跑（`--work-order` 与 plan 两种模式）：单文本落盘脚本子进程实跑写出助手/schema/工单并独立 `next-task` 启动，
   `cloud_runner_v<ver>.zip` 可列出且单首层目录，不含凭据特征；B2 `planner`/`cli` 语义零回退由全量原 64 项回归保证。
"""

from __future__ import annotations

import ast
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import sqlite3
import subprocess
import sys
import zipfile

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
SRC_DIR = REPO_ROOT / "st_pipeline" / "src"
CLOUD_DIR = REPO_ROOT / "st_pipeline" / "cloud_runner"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from st_rvd import constants as C, ingest, parsers, planner, verifier  # noqa: E402
from st_pipeline.cloud_runner import schemas_minimal as SM, st_cloud_helper as H  # noqa: E402

FIXTURES = Path(__file__).resolve().parent / "fixtures"
SYN = FIXTURES / "synthetic"
REFS = json.loads((FIXTURES / "golden_refs" / "probe_refs.json").read_text(encoding="utf-8"))
PROBE_ROOT = REPO_ROOT / REFS["probe_root_rel"]
PIDS = REFS["publisher_ids"]
UIDS = REFS["unified_ids"]
RUN_DATE = "2026-12-30"
SIZE_ERR = "Tool invocation failed: Result size 1494268 exceeds limit of 1000000 bytes"


# ---------------------------------------------------------------------------
# 自包含测试辅助（不跨测试文件导入，不改夹具文件，只用 tmp_path 与只读探针引用）
# ---------------------------------------------------------------------------


def probe_bytes(key: str) -> bytes:
    return (PROBE_ROOT / REFS["files"][key]).read_bytes()


def probe_json(key: str) -> dict:
    return json.loads(probe_bytes(key).decode("utf-8"))


def sha256_b(b: bytes) -> str:
    return hashlib.sha256(b).hexdigest()


def make_wo(
    tasks: list[dict],
    *,
    batch_id: str = "b_b3_test",
    run_id: str = "run_b3_0001",
    stage: str = "P0",
    budget_cap_calls: int = 30,
    policy_extra: dict | None = None,
) -> dict:
    pol = dict(C.DEFAULT_POLICY)
    if policy_extra:
        pol.update(policy_extra)
    return planner.build_work_order(
        batch_id=batch_id,
        run_id=run_id,
        stage=stage,
        tasks=tasks,
        policy=pol,
        run_date=RUN_DATE,
        authorization_ref="OFFLINE-B3-TEST-NOT-AUTH-FOR-REAL-MCP",
        authorized_call_cap=300,
        budget_cap_calls=budget_cap_calls,
        created_at_utc="2026-12-30T08:00:00Z",
    )


def p0_task(tk: str, pid: str, *, limit: int = 100, allow_large: bool = False, seed_key: str | None = None, max_pages: int | None = None) -> dict:
    ctx = {"seed_key": seed_key or f"seed_{pid[:6]}", "allow_large_full_enum": allow_large}
    if max_pages is not None:
        ctx["max_pages"] = max_pages
    return {
        "task_key": tk,
        "tool": "sensortower-get-publisher-apps",
        "mode": "paginate_publisher_apps",
        "params": {"publisher_id": pid, "sort_by": "downloads", "limit": limit, "offset": 0},
        "context": ctx,
    }


def detail_task(tk: str, app_id: str, country: str = "US", *, canon: str | None = "US", uid: str | None = None) -> dict:
    return {
        "task_key": tk,
        "tool": "sensortower-get-sub-app-details",
        "mode": "sub_app_with_fallback",
        "params": {"app_id": str(app_id), "country": country},
        "context": {"unified_app_id": uid or UIDS["gossip_harbor"], "sub_canonical_country": canon, "max_fallbacks": 1},
    }


def metrics_task(tk: str, ids: list[str], *, metric: str = "downloads", wtype: str = "cumulative_2010") -> dict:
    sd = "2010-01-01" if wtype == "cumulative_2010" else "2026-06-01"
    return {
        "task_key": tk,
        "tool": "sensortower-get-app-performance-metrics",
        "mode": "single_call",
        "params": {
            "metric": metric,
            "unified_app_ids": list(ids),
            "os": "unified",
            "start_date": sd,
            "end_date": "2026-11-30",
            "aggregate": True,
        },
        "context": {"window_type": wtype, "requested_ids": list(ids)},
    }


def p0_page(rows: list[dict], meta_count: int) -> dict:
    return {"data": rows, "meta": {"count": meta_count, "estimates_period": "P30D"}}


def synth_p0_row(uid_hex: str, *, pub_id: str | None = None, name: str = "Synth") -> dict:
    base = dict(probe_json("s3_18_microfun")["data"][0])
    base["app_id"] = uid_hex
    base["id"] = uid_hex
    base["name"] = name
    if pub_id is not None:
        base["publisher_id"] = pub_id
    return base


def run_st_cli(*args: object, cwd: Path = REPO_ROOT, expect_rc: int | None = 0) -> subprocess.CompletedProcess:
    env = dict(os.environ)
    env["PYTHONPATH"] = str(SRC_DIR) + (os.pathsep + env["PYTHONPATH"] if env.get("PYTHONPATH") else "")
    env["PYTHONDONTWRITEBYTECODE"] = "1"
    env["PYTHONIOENCODING"] = "utf-8"
    proc = subprocess.run(
        [sys.executable, "-m", "st_rvd.cli", *[str(a) for a in args]],
        cwd=str(cwd),
        env=env,
        capture_output=True,
        text=True,
        encoding="utf-8",
    )
    if expect_rc is not None:
        assert proc.returncode == expect_rc, f"cli {args[:3]} rc={proc.returncode}\nstdout={proc.stdout}\nstderr={proc.stderr}"
    return proc


def run_verifier_cli(*args: object, cwd: Path = REPO_ROOT, expect_rc: int | None = 0) -> subprocess.CompletedProcess:
    env = dict(os.environ)
    env["PYTHONPATH"] = str(SRC_DIR) + (os.pathsep + env["PYTHONPATH"] if env.get("PYTHONPATH") else "")
    env["PYTHONDONTWRITEBYTECODE"] = "1"
    env["PYTHONIOENCODING"] = "utf-8"
    proc = subprocess.run(
        [sys.executable, "-m", "st_rvd.verifier", "verify-bundle", *[str(a) for a in args]],
        cwd=str(cwd),
        env=env,
        capture_output=True,
        text=True,
        encoding="utf-8",
    )
    if expect_rc is not None:
        assert proc.returncode == expect_rc, f"verify-bundle {args} rc={proc.returncode}\nstdout={proc.stdout}\nstderr={proc.stderr}"
    return proc


def run_helper_cli(*args: object, cwd: Path | None = None, expect_rc: int | None = 0) -> subprocess.CompletedProcess:
    """以隔离 PYTHONPATH 的子进程直接运行 `cloud_runner/st_cloud_helper.py`（证明云端脚本自足、不依赖 st_rvd）。"""
    env = dict(os.environ)
    env.pop("PYTHONPATH", None)
    env["PYTHONDONTWRITEBYTECODE"] = "1"
    env["PYTHONIOENCODING"] = "utf-8"
    proc = subprocess.run(
        [sys.executable, str(CLOUD_DIR / "st_cloud_helper.py"), *[str(a) for a in args]],
        cwd=str(cwd or tmp_default_cwd()),
        env=env,
        capture_output=True,
        text=True,
        encoding="utf-8",
    )
    if expect_rc is not None:
        assert proc.returncode == expect_rc, f"helper {args[:2]} rc={proc.returncode}\nstdout={proc.stdout}\nstderr={proc.stderr}"
    return proc


def tmp_default_cwd() -> Path:
    return REPO_ROOT


def write_wo(path: Path, wo: dict) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(wo, ensure_ascii=False, indent=2), encoding="utf-8")
    return path


def read_ledger(run_dir: Path) -> list[dict]:
    p = run_dir / "calls_ledger.jsonl"
    if not p.is_file():
        return []
    return [json.loads(line) for line in p.read_text(encoding="utf-8").splitlines() if line.strip()]


def assert_no_credential_patterns(data: bytes, label: str = "file") -> None:
    for name, pat in C.CREDENTIAL_PATTERN_SPECS:
        assert not re.search(pat, data), f"credential pattern {name} matched in {label}"


def assert_raw_matches_ledger_and_zip(zip_path: Path, ledger_rows: list[dict], manifest: dict) -> None:
    with zipfile.ZipFile(zip_path, "r") as zf:
        names = zf.namelist()
        assert C.MANIFEST_FILENAME in names and C.LEDGER_FILENAME in names
        non_manifest = {n for n in names if n != C.MANIFEST_FILENAME}
        assert non_manifest == {f["relpath"] for f in manifest["files"]}
        raw_in_zip = {n for n in names if n.startswith("raw/")}
        assert raw_in_zip == {r["raw_relpath"] for r in ledger_rows}
        assert len(raw_in_zip) == len(ledger_rows)  # 1:1
        for r in ledger_rows:
            b = zf.read(r["raw_relpath"])
            assert len(b) == r["raw_bytes"]
            assert sha256_b(b) == r["raw_sha256"]
            cs = r["call_seq"]
            assert re.fullmatch(rf"raw/{cs:04d}_[A-Za-z0-9_-]+_[A-Za-z0-9_-]+_[A-Za-z0-9_]+(_[A-Za-z0-9]+)?(_a\d+)?\.(json|txt)", r["raw_relpath"]), r["raw_relpath"]
            if r["outcome"] == "ok":
                assert r["raw_relpath"].endswith(".json")
                assert r["capture_mode"] in C.CAPTURE_MODES[:3]
            else:
                assert r["raw_relpath"].endswith(".txt")
        ledger_disk = (zip_path.parent / C.LEDGER_FILENAME).read_bytes() if (zip_path.parent / C.LEDGER_FILENAME).is_file() else zf.read(C.LEDGER_FILENAME)
        assert sha256_b(zf.read(C.LEDGER_FILENAME)) == manifest_sha_for(manifest, C.LEDGER_FILENAME)
        assert len(ledger_disk) > 0 or len(ledger_rows) == 0


def manifest_sha_for(manifest: dict, relpath: str) -> str:
    return next(f["sha256"] for f in manifest["files"] if f["relpath"] == relpath)


# ---------------------------------------------------------------------------
# 1. 静态依赖证明、schema 口径对齐与版本一致
# ---------------------------------------------------------------------------


def _collect_cloud_imports() -> dict[str, list[str]]:
    result: dict[str, list[str]] = {}
    for fp in sorted(CLOUD_DIR.glob("*.py")):
        tree = ast.parse(fp.read_text(encoding="utf-8"), filename=str(fp))
        mods: set[str] = set()
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for a in node.names:
                    mods.add(a.name)
            elif isinstance(node, ast.ImportFrom):
                if node.level and node.level > 0:
                    mods.add("." * node.level + (node.module or ""))
                elif node.module:
                    mods.add(node.module)
        result[fp.name] = sorted(mods)
    return result


def test_static_ast_cloud_runner_stdlib_only_no_st_rvd_no_network_clients():
    local_modules = {"st_cloud_helper", "schemas_minimal", "__init__"}
    imports_by_file = _collect_cloud_imports()
    flat_imports: set[str] = set()
    forbidden_network_modules = {
        "socket", "urllib", "urllib.request", "urllib.error", "http", "http.client", "requests",
        "httpx", "aiohttp", "ftplib", "smtplib", "telnetlib", "websocket", "websockets", "grpc",
    }

    for fname, mods in imports_by_file.items():
        for m in mods:
            flat_imports.add(m)
            if m.startswith("."):
                continue  # 同包相对导入（如 .schemas_minimal）
            root = m.split(".")[0]
            assert root in sys.stdlib_module_names or m in local_modules or root in local_modules, (
                f"non-stdlib/non-local import in cloud_runner/{fname}: {m}"
            )
            assert m not in forbidden_network_modules and root not in {x.split(".")[0] for x in forbidden_network_modules}, (
                f"network module import forbidden in cloud_runner/{fname}: {m}"
            )
            assert "st_rvd" not in m, f"cloud_runner must not import st_rvd: {fname} -> {m}"

    # 代码属性层面拦截网络客户端调用（urlopen/urlretrieve/create_connection 等）
    for fp in CLOUD_DIR.glob("*.py"):
        tree = ast.parse(fp.read_text(encoding="utf-8"), filename=str(fp))
        for node in ast.walk(tree):
            if isinstance(node, ast.Attribute):
                assert node.attr not in {"urlopen", "urlretrieve", "create_connection", "create_server"}, f"network attr call {node.attr} in {fp.name}"

    # 关闭 site-packages（-S，用户级第三方包全部不可见）后仍可独立运行 --help 与 import
    env = dict(os.environ)
    env.pop("PYTHONPATH", None)
    env["PYTHONDONTWRITEBYTECODE"] = "1"
    proc = subprocess.run(
        [sys.executable, "-S", "-B", str(CLOUD_DIR / "st_cloud_helper.py"), "--help"],
        env=env, capture_output=True, text=True, encoding="utf-8",
    )
    assert proc.returncode == 0, proc.stderr

    # 输出可读的 import 清单供回执引用（写入 stdout capture）
    print("CLOUD_RUNNER_IMPORTS=" + json.dumps(imports_by_file, ensure_ascii=False, sort_keys=True))


def test_schemas_minimal_parity_with_b1_across_real_probe_payloads():
    detail_keys = [
        "s1_02_ios_gh", "s1_03_ios_cn_gh", "s1_04_android_gh", "s1_05_cookie_delisted", "s1_07_ios", "s1_08_android",
        "s2_02_hortor_us", "s2_03_hortor_tw", "s2_05_6758614459_us", "s2_09_ru_pkg_us", "s2_10_ru_pkg_ru", "s2_11_us_pkg_us",
        "s5_call05_everdale_ios", "s5_call09_mergeacres_and", "s5_call19_modelgirl_ios", "s5_call21_guangming_ios",
    ]
    for key in detail_keys:
        p = probe_json(key)
        params = {"app_id": p["app_id"], "country": p["country"]}
        assert SM.validate_inline_payload(p, "sensortower-get-sub-app-details", params) == verifier.validate_inline_payload(p, "sensortower-get-sub-app-details", params)
        assert SM.validate_inline_payload(p, "sensortower-get-sub-app-details", params) == []

    p0_keys = ["s3_14_moon_active", "s3_15_magmatic_602663", "s3_16_greenpixel", "s3_18_microfun", "s4_00b_century94", "s5_call02_metacore", "s5_call14_century", "s5_call24_supercell"]
    for key in p0_keys:
        p = probe_json(key)
        params = {"publisher_id": PIDS["microfun"], "limit": 100, "offset": 0}
        assert SM.validate_inline_payload(p, "sensortower-get-publisher-apps", params) == verifier.validate_inline_payload(p, "sensortower-get-publisher-apps", params) == []

    for key in ("s4_a1_rev_unified", "s4_a2_dl_unified", "s4_d13_dl100", "s5_call10_metrics_empty"):
        p = probe_json(key)
        params = {"metric": "downloads"}
        assert SM.validate_inline_payload(p, "sensortower-get-app-performance-metrics", params) == verifier.validate_inline_payload(p, "sensortower-get-app-performance-metrics", params) == []

    for key in ("s1_01_error_txt", "s6_06_list_custom_fields_error_txt", "s6_07_422_empty_id_txt", "s6_09_limit201_input_error_txt", "s6_04_source_single_id_input_error_txt"):
        txt = probe_bytes(key)
        for tool in C.CORE_ALLOWED_TOOLS:
            a = H.classify_error(txt, tool_name=tool, params={})
            b = parsers.classify_error(txt, tool_name=tool, params={})
            for field in ("error_class", "retryable", "action", "terminal_for_resume", "failure_status"):
                assert a[field] == b[field], (key, tool, field, a[field], b[field])


def test_version_json_and_manifest_runner_version_align_with_pipeline_version():
    vinfo = json.loads((CLOUD_DIR / "VERSION.json").read_text(encoding="utf-8"))
    assert vinfo["pipeline_version"] == planner.B2_PIPELINE_VERSION
    assert vinfo["runner_version"] == vinfo["pipeline_version"]
    assert vinfo["dependencies"] == [] and vinfo["concurrency"] == 1
    wo = make_wo([p0_task("t_v", PIDS["microfun"])], run_id="run_ver_check")
    assert wo["pipeline_version"] == vinfo["pipeline_version"]


# ---------------------------------------------------------------------------
# 2. 失败注入 #1：429 / 5xx / 超时退避 15→45 与熔断打包已成功项
# ---------------------------------------------------------------------------


def test_failure_1_two_429_circuit_breaker_packs_successful_items(tmp_path: Path):
    wo = make_wo(
        [
            p0_task("t_ok", PIDS["microfun"], seed_key="microfun"),
            p0_task("t_429", PIDS["moon_active"], seed_key="moon"),
            p0_task("t_never", PIDS["greenpixel"], seed_key="gp"),
        ],
        run_id="run_f1_429",
        stage="P0",
    )
    calls: list[tuple[str, dict]] = []
    sleeps: list[float] = []

    def caller(tool: str, params: dict):
        calls.append((tool, dict(params)))
        if params["publisher_id"] == PIDS["microfun"]:
            return probe_json("s3_18_microfun")
        return {"kind": "error", "error_text": "Sensor Tower API returned HTTP 429: Too Many Requests", "status_code": 429}

    res = H.run_work_order(caller, wo, run_dir=tmp_path / "run1", sleep_fn=sleeps.append)
    assert len(calls) == 3, "第 3 个任务绝不应在熔断后调用"
    assert res["calls_made"] == 3 and res["calls_ok"] == 1 and res["calls_error"] == 2
    assert sleeps == [15], f"第 2 次 429 已触阈值立即熔断，不应再睡 45s，实际 {sleeps}"
    assert res["backoff_delays"] == [15]
    assert res["stopped_reason"] == "circuit_breaker"
    assert res["breaker"]["count_429"] == 2 and res["breaker"]["tripped"] is True
    assert res["manifest"]["stopped_reason"] == "circuit_breaker" and res["manifest"]["stopped_reason"] in C.STOPPED_REASONS

    run_dir = tmp_path / "run1"
    ledger = read_ledger(run_dir)
    assert [r["call_seq"] for r in ledger] == [1, 2, 3]
    assert [r["outcome"] for r in ledger] == ["ok", "error", "error"]
    assert [r["error_class"] for r in ledger] == [None, "http_429", "http_429"]
    assert [r["capture_mode"] for r in ledger] == ["agent_inline_serialized", "error_text", "error_text"]
    for r in ledger[1:]:
        assert (run_dir / r["raw_relpath"]).read_bytes() == b"Sensor Tower API returned HTTP 429: Too Many Requests"
    assert res["task_results"]["t_never"]["calls_made"] == 0

    zp = Path(res["bundle_path"])
    assert zp.name == f"st_bundle_{wo['run_id']}.zip"
    vr = verifier.verify_bundle(zp, work_order=wo, quarantine_dir=tmp_path / "q_vr")
    assert vr.ok, vr.reasons
    wo_file = write_wo(tmp_path / "wo.json", wo)
    proc = run_verifier_cli(zp, "--work-order", wo_file, "--quarantine-dir", tmp_path / "q_cli")
    assert json.loads(proc.stdout)["ok"] is True

    # 本机 ingest 完整保留成功项（Microfun 31 款完整入库）
    ing = ingest.verify_and_ingest(zp, tmp_path / "db" / "r.sqlite", work_order=wo, raw_archive_dir=tmp_path / "arch", quarantine_dir=tmp_path / "q_ing")
    assert ing["ok"] is True
    conn = sqlite3.connect(str(tmp_path / "db" / "r.sqlite"))
    cov = conn.execute("SELECT coverage_status, unique_apps_fetched FROM st_publisher_coverage WHERE seed_key='microfun'").fetchone()
    n_audit = conn.execute("SELECT COUNT(*) FROM st_call_audit WHERE run_id=?", (wo["run_id"],)).fetchone()[0]
    conn.close()
    assert cov == ("complete", 31) and n_audit == 3


def test_failure_1_three_503_backoff_15_45_then_circuit_breaker(tmp_path: Path):
    wo = make_wo(
        [
            detail_task("t_ok", "1623318294", "US", uid=UIDS["gossip_harbor"]),
            metrics_task("t_503", [UIDS["gossip_harbor"]], metric="downloads"),
            p0_task("t_after", PIDS["microfun"]),
        ],
        run_id="run_f1_503",
        stage="SMOKE",
    )
    sleeps: list[float] = []
    calls: list[str] = []

    def caller(tool: str, params: dict):
        calls.append(tool)
        if tool == "sensortower-get-sub-app-details":
            return probe_json("s1_02_ios_gh")
        return {"error_text": "Sensor Tower API returned HTTP 503: Service Unavailable", "status_code": 503, "is_error": True}

    res = H.run_work_order(caller, wo, run_dir=tmp_path / "run503", sleep_fn=sleeps.append)
    assert calls.count("sensortower-get-app-performance-metrics") == 3
    assert len(calls) == 4  # 1 成功详情 + 3 次 503；最后 P0 任务不执行
    assert sleeps == [15, 45]
    assert res["stopped_reason"] == "circuit_breaker" and res["manifest"]["stopped_reason"] == "circuit_breaker"
    assert res["breaker"]["count_5xx_timeout"] == 3

    ledger = read_ledger(tmp_path / "run503")
    assert [r["call_seq"] for r in ledger] == [1, 2, 3, 4]
    assert [r["attempt"] for r in ledger[1:]] == [1, 2, 3]
    assert all(r["outcome"] == "error" and r["error_class"] == "http_5xx" and r["capture_mode"] == "error_text" for r in ledger[1:])
    vr = verifier.verify_bundle(Path(res["bundle_path"]), work_order=wo, quarantine_dir=tmp_path / "q")
    assert vr.ok, vr.reasons


def test_failure_1_backoff_15_45_recovers_on_third_attempt_and_timeout_counter(tmp_path: Path):
    wo = make_wo([metrics_task("t_m", [UIDS["gossip_harbor"]], metric="downloads")], run_id="run_f1_recover", stage="P2")
    sleeps: list[float] = []
    seq: list[int] = []

    def caller(tool: str, params: dict):
        seq.append(len(seq) + 1)
        if len(seq) == 1:
            raise TimeoutError("Request timed out after 60 seconds")  # 超时无 status_code 文本识别
        if len(seq) == 2:
            return {"error_text": "Sensor Tower API returned HTTP 502: Bad Gateway", "status_code": 502}
        return {"data": [{"unified_app_id": UIDS["gossip_harbor"], "downloads": 12345}]}

    res = H.run_work_order(caller, wo, run_dir=tmp_path / "runrec", sleep_fn=sleeps.append)
    assert sleeps == [15, 45] and seq == [1, 2, 3]
    assert res["stopped_reason"] == "completed" and res["calls_ok"] == 1 and res["calls_error"] == 2
    ledger = read_ledger(tmp_path / "runrec")
    assert [r["error_class"] for r in ledger] == ["timeout", "http_5xx", None]
    assert [r["capture_mode"] for r in ledger] == ["error_text", "error_text", "agent_inline_serialized"]
    assert res["breaker"]["count_5xx_timeout"] == 2 and res["breaker"]["tripped"] is False
    assert verifier.verify_bundle(Path(res["bundle_path"]), work_order=wo, quarantine_dir=tmp_path / "q").ok


# ---------------------------------------------------------------------------
# 3. 失败注入 #4：401/403 0 重试全局熔断停单封包
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("status_code,text_tpl", [
    (403, "Sensor Tower API returned HTTP 403: Forbidden"),
    (401, "Sensor Tower API returned HTTP 401: Unauthorized"),
    (403, "Error: status code 403 permission denied by gateway"),
])
def test_failure_4_auth_401_403_zero_retry_global_circuit_breaker_and_pack(tmp_path: Path, status_code: int, text_tpl: str):
    wo = make_wo(
        [
            p0_task("t_first_ok", PIDS["metacore"], seed_key="metacore"),
            detail_task("t_auth", "1623318294", "US"),
            p0_task("t_should_not_run", PIDS["microfun"]),
        ],
        run_id=f"run_f4_{status_code}_{abs(hash(text_tpl)) % 1000}",
        stage="SMOKE",
    )
    calls: list[dict] = []
    sleeps: list[float] = []

    def caller(tool: str, params: dict):
        calls.append({"tool": tool, "params": dict(params)})
        if params.get("publisher_id") == PIDS["metacore"]:
            # 构造仅 1 行的小页便于快速成功返回
            one = probe_json("s3_18_microfun")
            one["data"] = one["data"][:2]
            one["meta"] = {"count": 2, "estimates_period": "P30D"}
            return one
        return text_tpl  # 纯字符串报错文本注入

    # 纯字符串返回会走 _normalize_caller_return 非 JSON 分支 → error_text
    res = H.run_work_order(caller, wo, run_dir=tmp_path / "run_auth", sleep_fn=sleeps.append)
    assert len(calls) == 2, "401/403 必须 0 重试且后续任务立即停单"
    assert sleeps == []
    assert res["stopped_reason"] == "circuit_breaker" and res["manifest"]["stopped_reason"] == "circuit_breaker"
    ledger = read_ledger(tmp_path / "run_auth")
    assert [r["outcome"] for r in ledger] == ["ok", "error"]
    expected_cls = "http_403" if status_code == 403 else "http_401"
    assert ledger[1]["error_class"] == expected_cls and ledger[1]["capture_mode"] == "error_text"
    assert (tmp_path / "run_auth" / ledger[1]["raw_relpath"]).read_bytes() == text_tpl.encode("utf-8")

    # 显式 status_code 注入（正文不含 HTTP 数字）同样 0 重试熔断
    wo2 = make_wo([detail_task("t_a1", "1623318294", "US"), detail_task("t_a2", "1623318294", "US")], run_id=f"run_f4_sc_{status_code}", stage="P1")
    n2 = []

    def caller2(tool: str, params: dict):
        n2.append(1)
        return {"kind": "error", "error_text": "permission denied without code in body", "status_code": status_code}

    res2 = H.run_work_order(caller2, wo2, run_dir=tmp_path / "run_auth_sc", sleep_fn=sleeps.append)
    assert len(n2) == 1 and sleeps == [] and res2["stopped_reason"] == "circuit_breaker"
    assert verifier.verify_bundle(Path(res2["bundle_path"]), work_order=wo2, quarantine_dir=tmp_path / "q2").ok
    assert verifier.verify_bundle(Path(res["bundle_path"]), work_order=wo, quarantine_dir=tmp_path / "q").ok


# ---------------------------------------------------------------------------
# 4. 失败注入 #5：Result size 阶梯降档（枚举同 offset 与指标批大小）
# ---------------------------------------------------------------------------


def test_failure_5_enum_limit_ladder_100_50_25_10_same_offset_exhausted_failed(tmp_path: Path):
    wo = make_wo([p0_task("t_f5", PIDS["microfun"], limit=100, seed_key="f5_subj")], run_id="run_f5_enum", stage="P0")
    seen: list[tuple[int, int]] = []

    def caller(tool: str, params: dict):
        seen.append((params["limit"], params["offset"]))
        raise RuntimeError(SIZE_ERR)

    res = H.run_work_order(caller, wo, run_dir=tmp_path / "run5", sleep_fn=lambda s: pytest.fail("size 降档不应走时间退避 sleep"))
    assert seen == [(100, 0), (50, 0), (25, 0), (10, 0)]
    assert res["calls_made"] == 4 and res["calls_ok"] == 0 and res["calls_error"] == 4
    tsum = res["task_results"]["t_f5"]
    assert tsum["coverage_status"] == "failed" and tsum["size_ladder_exhausted"] is True
    assert tsum["unique_apps_fetched"] == 0 and tsum["stopped_reason"] == "manual_stop"
    assert res["manifest"]["stopped_reason"] == "manual_stop" and res["manifest"]["stopped_reason"] in C.STOPPED_REASONS

    ledger = read_ledger(tmp_path / "run5")
    assert [r["call_seq"] for r in ledger] == [1, 2, 3, 4]
    assert all(r["error_class"] == "result_size_exceeded" and r["outcome"] == "error" and r["capture_mode"] == "error_text" for r in ledger)
    for r in ledger:
        assert (tmp_path / "run5" / r["raw_relpath"]).read_text(encoding="utf-8") == SIZE_ERR

    zp = Path(res["bundle_path"])
    with zipfile.ZipFile(zp) as zf:
        for name in zf.namelist():
            assert_no_credential_patterns(zf.read(name), f"bundle member {name}")
    run_verifier_cli(zp, "--work-order", write_wo(tmp_path / "wo5.json", wo), "--quarantine-dir", tmp_path / "qv")
    ing = ingest.verify_and_ingest(zp, tmp_path / "db5.sqlite", work_order=wo, raw_archive_dir=tmp_path / "arch", quarantine_dir=tmp_path / "qi")
    assert ing["ok"] is True
    conn = sqlite3.connect(str(tmp_path / "db5.sqlite"))
    assert conn.execute("SELECT coverage_status FROM st_publisher_coverage WHERE seed_key='f5_subj'").fetchone()[0] == "failed"
    assert conn.execute("SELECT COUNT(*) FROM st_call_audit WHERE error_class='result_size_exceeded'").fetchone()[0] == 4
    conn.close()


def test_failure_5_enum_ladder_recovers_at_50_and_advances_offset(tmp_path: Path):
    all_rows = [synth_p0_row(f"{0x200000000000000000000000 + i:024x}") for i in range(80)]
    wo = make_wo([p0_task("t_g05mini", PIDS["microfun"], limit=100, allow_large=True)], run_id="run_f5_rec", stage="P0")
    seq: list[tuple[int, int, str]] = []

    def caller(tool: str, params: dict):
        lim, off = params["limit"], params["offset"]
        if lim == 100:
            seq.append((lim, off, "error"))
            return {"kind": "error", "error_text": SIZE_ERR}
        page = all_rows[off : off + lim]
        seq.append((lim, off, "ok"))
        return p0_page(page, 80)

    res = H.run_work_order(caller, wo, run_dir=tmp_path / "run5r", sleep_fn=lambda s: None)
    assert seq == [(100, 0, "error"), (50, 0, "ok"), (50, 50, "ok")]
    ts = res["task_results"]["t_g05mini"]
    # 数据层 80/80 全集已拿齐且自然终止；因台账含首包超限 error 行，B1 ingest 的 summarize_p0_pages(hard_failed=bool(errors))
    # 对 coverage_status 判 partial——helper 与 DB 口径严格一致（不冒充零错误 complete）。
    assert ts["rows_fetched"] == 80 and ts["unique_apps_fetched"] == 80 and ts["meta_count"] == 80 and ts["natural_end"] is True
    assert res["stopped_reason"] == "completed" and verifier.verify_bundle(Path(res["bundle_path"]), work_order=wo, quarantine_dir=tmp_path / "q").ok
    zp_rec = Path(res["bundle_path"])
    ing_rec = ingest.verify_and_ingest(zp_rec, tmp_path / "db_rec.sqlite", work_order=wo, raw_archive_dir=tmp_path / "arch_rec", quarantine_dir=tmp_path / "qi_rec")
    assert ing_rec["ok"] is True
    conn = sqlite3.connect(str(tmp_path / "db_rec.sqlite"))
    db_cov = conn.execute("SELECT coverage_status, unique_apps_fetched FROM st_publisher_coverage").fetchone()
    db_apps = conn.execute("SELECT COUNT(*) FROM st_unified_apps").fetchone()[0]
    conn.close()
    assert db_cov == (ts["coverage_status"], 80) and db_apps == 80


def test_failure_5_metrics_batch_ladder_50_25_10_exhausted_and_recovery_full_coverage(tmp_path: Path):
    ids50 = [f"{i + 1:024x}" for i in range(50)]
    # A) 10 仍超限 → failed 安全退出，DB value_status=fetch_failed 且 raw_value 为 NULL（不补 0）
    wo_a = make_wo([metrics_task("t_m50", ids50, metric="downloads")], run_id="run_f5_m_a", stage="P2")
    sizes: list[int] = []

    def always_over(tool: str, params: dict):
        sizes.append(len(params["unified_app_ids"]))
        return {"kind": "error", "error_text": SIZE_ERR}

    res_a = H.run_work_order(always_over, wo_a, run_dir=tmp_path / "runm_a", sleep_fn=lambda s: pytest.fail("降档不 sleep"))
    assert sizes == [50, 25, 10]
    assert res_a["task_results"]["t_m50"]["status"] == "failed" and res_a["task_results"]["t_m50"]["size_ladder_exhausted"] is True
    assert res_a["stopped_reason"] == "manual_stop"
    zp_a = Path(res_a["bundle_path"])
    run_verifier_cli(zp_a, "--work-order", write_wo(tmp_path / "wo_ma.json", wo_a), "--quarantine-dir", tmp_path / "qm")
    ing_a = ingest.verify_and_ingest(zp_a, tmp_path / "dbm.sqlite", work_order=wo_a, raw_archive_dir=tmp_path / "archa", quarantine_dir=tmp_path / "qmi")
    assert ing_a["ok"] is True
    conn = sqlite3.connect(str(tmp_path / "dbm.sqlite"))
    rows_a = conn.execute("SELECT unified_app_id, value_status, raw_value FROM st_app_metrics").fetchall()
    conn.close()
    # 3 次失败调用（50、25、10 子批）在 B1 ingest 按调用批次 upsert 后覆盖全部原 50 个请求 ID，全标 fetch_failed 且原值 NULL
    assert len(rows_a) == 50 and {r[0] for r in rows_a} == set(ids50)
    assert all((r[1], r[2]) == ("fetch_failed", None) for r in rows_a)

    # B) 批大小 <=25 即成功 → 50→25→25 两批覆盖全部 50 ID，无丢批
    wo_b = make_wo([metrics_task("t_m50b", ids50, metric="downloads")], run_id="run_f5_m_b", stage="P2")
    seen_ids: list[list[str]] = []

    def over_25_only(tool: str, params: dict):
        uids = list(params["unified_app_ids"])
        seen_ids.append(uids)
        if len(uids) > 25:
            return {"kind": "error", "error_text": SIZE_ERR}
        return {"data": [{"unified_app_id": u, "downloads": 100} for u in uids]}

    res_b = H.run_work_order(over_25_only, wo_b, run_dir=tmp_path / "runm_b", sleep_fn=lambda s: None)
    assert [len(x) for x in seen_ids] == [50, 25, 25]
    assert seen_ids[1] + seen_ids[2] == ids50, "降档后的子批必须无遗漏覆盖原 50 个 ID"
    assert res_b["stopped_reason"] == "completed" and res_b["calls_ok"] == 2 and res_b["calls_error"] == 1
    assert verifier.verify_bundle(Path(res_b["bundle_path"]), work_order=wo_b, quarantine_dir=tmp_path / "qmb").ok


# ---------------------------------------------------------------------------
# 5. 失败注入 #6：500 行软护栏暂停
# ---------------------------------------------------------------------------


def test_failure_6_soft_page_cap_500_paused_partial_and_allow_large_bypass(tmp_path: Path):
    rows100 = [synth_p0_row(f"{0x300000000000000000000000 + i:024x}") for i in range(100)]
    wo = make_wo([p0_task("t_f6", PIDS["microfun"], limit=100, allow_large=False, seed_key="f6_subj")], run_id="run_f6_soft", stage="P0")
    calls: list[dict] = []

    def caller(tool: str, params: dict):
        calls.append(dict(params))
        return p0_page(rows100, 2825)

    res = H.run_work_order(caller, wo, run_dir=tmp_path / "run6", sleep_fn=lambda s: None)
    assert len(calls) == 1, "软护栏触发后绝不再翻第 2 页烧预算"
    assert res["stopped_reason"] == "soft_page_cap_paused" and res["manifest"]["stopped_reason"] == "soft_page_cap_paused"
    ts = res["task_results"]["t_f6"]
    assert ts["coverage_status"] == "partial" and ts["stopped_reason"] == "soft_page_cap_paused"
    assert ts["soft_page_cap_paused"] is True and ts["paused_pending_scope_decision"] is True
    assert ts["meta_count"] == 2825 and ts["rows_fetched"] == 100 and ts["unique_apps_fetched"] == 100
    assert "soft_page_cap_paused" in (ts["coverage_note"] or "")

    ledger = read_ledger(tmp_path / "run6")
    assert len(ledger) == 1 and ledger[0]["outcome"] == "ok"
    first_page_b = (tmp_path / "run6" / ledger[0]["raw_relpath"]).read_bytes()
    assert json.loads(first_page_b.decode("utf-8")) == p0_page(rows100, 2825), "首包必须已保存且内容完整"

    zp = Path(res["bundle_path"])
    run_verifier_cli(zp, "--work-order", write_wo(tmp_path / "wo6.json", wo), "--quarantine-dir", tmp_path / "q6")
    ing = ingest.verify_and_ingest(zp, tmp_path / "db6.sqlite", work_order=wo, raw_archive_dir=tmp_path / "arch6", quarantine_dir=tmp_path / "qi6")
    assert ing["ok"] is True
    conn = sqlite3.connect(str(tmp_path / "db6.sqlite"))
    row = conn.execute("SELECT coverage_status, meta_count, rows_fetched, coverage_note FROM st_publisher_coverage WHERE seed_key='f6_subj'").fetchone()
    conn.close()
    assert row[0] == "partial" and row[1] == 2825 and row[2] == 100 and "soft_page_cap_paused" in (row[3] or "")

    # 特批 allow_large_full_enum=True 时不被软护栏截停
    wo_big = make_wo([p0_task("t_big", PIDS["microfun"], limit=100, allow_large=True)], run_id="run_f6_big", stage="P0")

    def caller_big(tool: str, params: dict):
        off = params["offset"]
        return p0_page(rows100[off : off + 100] if off < 100 else [], 100)

    res_big = H.run_work_order(caller_big, wo_big, run_dir=tmp_path / "run6big", sleep_fn=lambda s: None)
    assert res_big["stopped_reason"] == "completed" and res_big["task_results"]["t_big"]["coverage_status"] == "complete"


# ---------------------------------------------------------------------------
# 6. 错误矩阵其余分支：入参立即停单；输出校验/404/422 0 重试 fetch_failed/not_enumerable；#2、#8
# ---------------------------------------------------------------------------


def test_error_matrix_input_validation_error_zero_retry_immediate_order_stop(tmp_path: Path):
    err_b = probe_bytes("s6_09_limit201_input_error_txt")
    wo = make_wo(
        [
            p0_task("t_in_bad", PIDS["microfun"], limit=100),
            p0_task("t_should_not_run", PIDS["moon_active"]),
        ],
        run_id="run_input_val",
        stage="P0",
    )
    calls = []

    def caller(tool: str, params: dict):
        calls.append(params)
        return {"kind": "error", "raw_bytes": err_b, "error_text": err_b.decode("utf-8"), "elapsed_ms": 12}

    res = H.run_work_order(caller, wo, run_dir=tmp_path / "run_iv", sleep_fn=lambda s: pytest.fail("入参错误绝不 sleep 重试"))
    assert len(calls) == 1, "MCP 入参校验错必须立即停整张工单"
    assert res["stopped_reason"] == "manual_stop" and res["manifest"]["stopped_reason"] == "manual_stop"
    assert "input validation" in (res["stop_detail"] or "").lower() or "planner" in (res["stop_detail"] or "").lower()
    ledger = read_ledger(tmp_path / "run_iv")
    assert len(ledger) == 1 and ledger[0]["error_class"] == "input_validation_error" and ledger[0]["outcome"] == "error"
    assert (tmp_path / "run_iv" / ledger[0]["raw_relpath"]).read_bytes() == err_b
    assert res["task_results"]["t_should_not_run"]["calls_made"] == 0
    assert verifier.verify_bundle(Path(res["bundle_path"]), work_order=wo, quarantine_dir=tmp_path / "q").ok

    # 第二种入参错误文本（takes a single value）也归 input_validation_error
    txt2 = probe_bytes("s6_04_source_single_id_input_error_txt")
    assert H.classify_error(txt2)["error_class"] == "input_validation_error"


def test_error_matrix_output_validation_404_422_zero_retry_txt_fetch_failed_and_not_enumerable(tmp_path: Path):
    p_a = {"app_id": "1623318294", "country": "US"}
    p_b = {"app_id": "6756707358", "country": "US"}
    p_c = {"app_id": "6749302379", "country": "US"}
    p_d = {"app_id": "512150532", "country": "US"}
    tasks = [
        detail_task("t_outval_gh", p_a["app_id"], "US", uid=UIDS["gossip_harbor"]),
        detail_task("t_outval_cf", p_b["app_id"], "US", uid="675670735800000000000000"),
        detail_task("t_422", p_c["app_id"], "US", uid="674930237900000000000000"),
        detail_task("t_404_detail", p_d["app_id"], "US", uid="512150532000000000000000"),
        p0_task("t_enum_404", PIDS["magmatic_61ba_404"], seed_key="magmatic_61ba"),
    ]
    wo = make_wo(tasks, run_id="run_det_matrix", stage="SMOKE")

    script = [
        probe_bytes("s1_01_error_txt"),                       # MCP 输出校验错（Invalid structured content）
        probe_bytes("s6_06_list_custom_fields_error_txt"),    # Output validation error
        probe_bytes("s6_07_422_empty_id_txt"),                # HTTP 422
        probe_bytes("s3_08_publisher_apps_404_txt"),          # HTTP 404 on detail → fetch_failed
        probe_bytes("s3_08_publisher_apps_404_txt"),          # HTTP 404 on enum → not_enumerable
    ]
    calls = []

    def caller(tool: str, params: dict):
        idx = len(calls)
        calls.append((tool, dict(params)))
        b = script[idx]
        return {"kind": "error", "raw_bytes": b, "error_text": b.decode("utf-8")}

    res = H.run_work_order(caller, wo, run_dir=tmp_path / "run_dm", sleep_fn=lambda s: pytest.fail("确定性错误绝不重试/退避"))
    assert len(calls) == 5, "5 个确定性错误各只调用 1 次（0 重试）且工单继续到下一任务直至终态"
    assert res["stopped_reason"] == "completed" and res["calls_total"] == 5 and res["calls_error"] == 5 and res["calls_ok"] == 0
    ledger = read_ledger(tmp_path / "run_dm")
    assert [r["error_class"] for r in ledger] == ["output_validation_error", "output_validation_error", "http_422", "http_404", "http_404"]
    assert all(r["outcome"] == "error" and r["capture_mode"] == "error_text" and r["raw_relpath"].endswith(".txt") for r in ledger)
    for r, b in zip(ledger, script):
        assert (tmp_path / "run_dm" / r["raw_relpath"]).read_bytes() == b
        assert r["summary_counts"]["failure_status"] == "fetch_failed" or r["error_class"] == "http_404"
    assert res["task_results"]["t_enum_404"]["coverage_status"] == "not_enumerable"

    zp = Path(res["bundle_path"])
    run_verifier_cli(zp, "--work-order", write_wo(tmp_path / "wo_dm.json", wo), "--quarantine-dir", tmp_path / "qdm")
    ing = ingest.verify_and_ingest(zp, tmp_path / "dm.sqlite", work_order=wo, raw_archive_dir=tmp_path / "archdm", quarantine_dir=tmp_path / "qidm")
    assert ing["ok"] is True
    conn = sqlite3.connect(str(tmp_path / "dm.sqlite"))
    pages = conn.execute("SELECT requested_country, store_hit_status, game_intel_status FROM st_store_pages ORDER BY page_id").fetchall()
    cov = conn.execute("SELECT coverage_status FROM st_publisher_coverage WHERE seed_key='magmatic_61ba'").fetchone()[0]
    audit_cls = [r[0] for r in conn.execute("SELECT error_class FROM st_call_audit ORDER BY call_seq").fetchall()]
    conn.close()
    assert len(pages) == 4 and all(r[1] == "fetch_failed" and r[2] == "fetch_failed" for r in pages)
    assert cov == "not_enumerable"
    assert audit_cls == ["output_validation_error", "output_validation_error", "http_422", "http_404", "http_404"]

    # §6.8.2 续跑终态排除：ok 与 404/422/output_validation_error 排除；本例 5 个任务全部终态不再重排
    assert planner.filter_resumable_tasks(tasks, ledger) == []


@pytest.mark.parametrize("bad_tool,extra_policy", [
    ("sensortower-get-unified-app-details", None),
    ("mcp__st__sensortower-get-app-details", None),
    ("sensortower-export-custom-csv", None),
    ("sensortower-list-custom-fields", None),
    ("sensortower-get-publisher-details", None),  # 非白名单
    ("sensortower-get-top-apps", None),           # 未在 allowed_tools 显式授权
])
def test_failure_2_cloud_hard_blocks_forbidden_and_non_whitelist_tools_zero_calls(tmp_path: Path, bad_tool: str, extra_policy: dict | None):
    raw_task = {"task_key": "t_bad", "tool": bad_tool, "mode": "single_call", "params": {"publisher_id": PIDS["microfun"]}, "context": {}}
    wo = {
        "schema_version": C.WORK_ORDER_SCHEMA_VERSION,
        "batch_id": "b_f2_cloud",
        "run_id": "run_f2_cloud_bad",
        "stage": "SMOKE",
        "created_at_utc": "2026-12-30T08:00:00Z",
        "pipeline_version": planner.B2_PIPELINE_VERSION,
        "authorization_ref": "OFFLINE-B3-TEST",
        "budget_cap_calls": 5,
        "policy": dict(C.DEFAULT_POLICY, **(extra_policy or {})),
        "tasks": [raw_task],
    }
    called = []
    with pytest.raises((H.ToolNotAllowedError, H.WorkOrderValidationError)):
        H.run_work_order(lambda t, p: called.append((t, p)) or {}, wo, run_dir=tmp_path / "run_f2")
    assert called == []

    # 禁用工具即使被塞进 policy.allowed_tools 也硬拦
    wo_pol = dict(wo, tasks=[p0_task("t_ok", PIDS["microfun"])])
    wo_pol["policy"] = dict(C.DEFAULT_POLICY, allowed_tools=[bad_tool])
    with pytest.raises((H.ToolNotAllowedError, H.WorkOrderValidationError)):
        H.CloudRunner(wo_pol, run_dir=tmp_path / "run_f2_pol")

    # custom_fields 过滤参数在云端硬拦
    wo_cf = dict(wo, tasks=[dict(p0_task("t_cf", PIDS["microfun"]), params={"publisher_id": PIDS["microfun"], "limit": 100, "offset": 0, "custom_fields": ["x"]})])
    with pytest.raises((H.ToolNotAllowedError, H.WorkOrderValidationError)):
        H.CloudRunner(wo_cf, run_dir=tmp_path / "run_f2_cf")


def test_failure_8_cloud_duplicate_ids_and_meta_count_drift_partial_no_overcount(tmp_path: Path):
    for label, page2 in (
        ("dup", p0_page([synth_p0_row("b" * 24), synth_p0_row("c" * 24)], 4)),
        ("mc", p0_page([synth_p0_row("c" * 24)], 5)),
    ):
        p1 = p0_page([synth_p0_row("a" * 24), synth_p0_row("b" * 24)], 4)
        p3 = p0_page([synth_p0_row("d" * 24), synth_p0_row("e" * 24)], 4)
        queue = [p1, page2, p3]
        offsets: list[int] = []

        def caller(tool: str, params: dict):
            offsets.append(params["offset"])
            return queue[len(offsets) - 1]

        wo = make_wo([p0_task("t_drift", PIDS["microfun"], limit=2, seed_key=f"d_{label}")], run_id=f"run_f8_{label}", stage="P0")
        res = H.run_work_order(caller, wo, run_dir=tmp_path / f"run8_{label}", sleep_fn=lambda s: None)
        assert offsets == [0, 2], f"{label}: 第 2 页漂移后第 3 页绝不被请求"
        ts = res["task_results"]["t_drift"]
        assert ts["coverage_status"] == "partial" and ts["pagination_drift_flag"] == 1

        zp = Path(res["bundle_path"])
        assert verifier.verify_bundle(zp, work_order=wo, quarantine_dir=tmp_path / f"q8_{label}").ok
        ing = ingest.verify_and_ingest(zp, tmp_path / f"db8_{label}.sqlite", work_order=wo, raw_archive_dir=tmp_path / "arch8", quarantine_dir=tmp_path / "qi8")
        assert ing["ok"] is True
        conn = sqlite3.connect(str(tmp_path / f"db8_{label}.sqlite"))
        cov = conn.execute("SELECT coverage_status, pagination_drift_flag, rows_fetched, unique_apps_fetched FROM st_publisher_coverage").fetchone()
        obs_n = conn.execute("SELECT COUNT(*) FROM st_publisher_app_observations").fetchone()[0]
        conn.close()
        assert cov[0] == "partial" and cov[1] == 1 and obs_n == cov[3]


def test_cloud_never_recurses_into_row_publisher_ids_and_p2_window_rules_respected(tmp_path: Path):
    # G13 禁递归：行内出现 61ba... 等其他 publisher_id，绝不派生新枚举调用
    moon_p = probe_json("s3_14_moon_active")
    assert any(str(r.get("publisher_id")) == PIDS["magmatic_61ba_404"] for r in moon_p["data"]), "S3 14 夹具应含 Magmatic 行内归属标签"
    wo_p0 = make_wo([p0_task("t_p0_moon", PIDS["moon_active"], limit=200)], run_id="run_norec", stage="P0")
    seen_pub_ids: list[str] = []

    def caller_p0(tool: str, params: dict):
        seen_pub_ids.append(params["publisher_id"])
        return moon_p  # meta.count 与 len(data) 由真包给出（不足 limit 自然终止）

    res_p0 = H.run_work_order(caller_p0, wo_p0, run_dir=tmp_path / "run_norec", sleep_fn=lambda s: None)
    assert seen_pub_ids and set(seen_pub_ids) == {PIDS["moon_active"]}
    assert verifier.verify_bundle(Path(res_p0["bundle_path"]), work_order=wo_p0, quarantine_dir=tmp_path / "qn").ok

    # P2：planner 已按 window_eligibility / skip_p2_for_post_cutoff 生成任务，云端忠实执行不自行按窗口/活动标志跳单
    cands = []
    for i in range(120):
        uid = f"{0x500000000000000000000000 + i:024x}"
        w_elig = "post_cutoff_launch" if i % 3 == 0 else ("release_date_unknown" if i % 3 == 1 else "in_window")
        cands.append({"unified_app_id": uid, "candidate_source": "ads02_signed_csv", "selection_tier": "must_p1", "approved_at_utc": "2026-12-29T00:00:00Z", "window_eligibility": w_elig})

    pol = dict(C.DEFAULT_POLICY, recent_enabled=True, skip_p2_for_post_cutoff=True)
    p2_tasks = planner.plan_p2_tasks(cands, policy=pol, cutoff_date="2026-11-30", run_date=RUN_DATE)
    # skip_p2_for_post_cutoff=True 仅跳 post_cutoff_launch，release_date_unknown 必须保留
    req_uids = {u for t in p2_tasks for u in t["params"]["unified_app_ids"]}
    expected_uids = {c["unified_app_id"] for c in cands if c["window_eligibility"] != "post_cutoff_launch"}
    assert req_uids == expected_uids

    wo_p2 = make_wo(p2_tasks, run_id="run_p2_respect", stage="P2", budget_cap_calls=30)
    batch_sizes: list[int] = []
    start_dates: set[str] = set()

    def caller_p2(tool: str, params: dict):
        batch_sizes.append(len(params["unified_app_ids"]))
        start_dates.add(params["start_date"])
        assert params["end_date"] == "2026-11-30" and params["aggregate"] is True and params["os"] == "unified"
        return {"data": [{"unified_app_id": u, params["metric"]: 10} for u in params["unified_app_ids"]]}

    # 注意 planner 给非 skip 且 skip_post=True 生成的 task 数可能 >30；本测试按 30 上限验证 planner 切单前的单张合法子集
    assert len(p2_tasks) <= 30
    res_p2 = H.run_work_order(caller_p2, wo_p2, run_dir=tmp_path / "run_p2_respect", sleep_fn=lambda s: None)
    assert res_p2["calls_made"] == len(p2_tasks)
    assert start_dates == {"2010-01-01", "2026-06-01"}  # 累计窗与近期窗均按原样执行，云端不改窗口
    assert max(batch_sizes) <= 50 and 50 in batch_sizes and 30 in batch_sizes  # 80 个非跳过的 ID 按 50→30 切批


# ---------------------------------------------------------------------------
# 7. 失败注入 #9：云端 schemas_minimal 拒收脏 JSON（0 脏 JSON 写入）+ 本机双重拒收
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("fixture_name,fragment", [
    ("dirty_prefix_string_null.json", "stringified null"),
    ("dirty_missing_top_key.json", "missing top-level keys"),
    ("dirty_echo_app_id_mismatch.json", "echo app_id mismatch"),
])
def test_failure_9_schemas_minimal_rejects_dirty_and_zero_dirty_json_written(tmp_path: Path, fixture_name: str, fragment: str, monkeypatch: pytest.MonkeyPatch):
    dirty_b = (SYN / fixture_name).read_bytes()
    dirty_obj = json.loads(dirty_b.decode("utf-8"))
    params = {"app_id": 1623318294, "country": "US"}  # 与 B1 #9 同样用 int app_id 测试字符串归一

    sm_errs = SM.validate_inline_payload(dirty_obj, "sensortower-get-sub-app-details", params)
    b1_errs = verifier.validate_inline_payload(dirty_obj, "sensortower-get-sub-app-details", params)
    assert sm_errs == b1_errs and any(fragment in e for e in sm_errs)
    assert SM.validate_inline_json(dirty_b, "sensortower-get-sub-app-details", params)[1] == b1_errs

    with pytest.raises(SM.InlineValidationError):
        SM.assert_valid_inline_payload(dirty_obj, "sensortower-get-sub-app-details", params)

    # 即便单文件兜底（_SM 不可用）口径也完全一致
    monkeypatch.setattr(H, "_SM", None)
    assert H.validate_inline_payload(dirty_obj, "sensortower-get-sub-app-details", params) == b1_errs
    monkeypatch.setattr(H, "_SM", SM)

    # country 回显不符与 value:"null" 变体同样拒收
    clean = probe_json("s1_02_ios_gh")
    c_bad = dict(clean, country="GB")
    assert SM.validate_inline_payload(c_bad, "sensortower-get-sub-app-details", params) == verifier.validate_inline_payload(c_bad, "sensortower-get-sub-app-details", params)
    assert any("echo country mismatch" in e for e in SM.validate_inline_payload(c_bad, "sensortower-get-sub-app-details", params))
    c_null = dict(clean)
    c_null["humanized_worldwide_last_month_downloads"] = dict(clean["humanized_worldwide_last_month_downloads"], value="null")
    assert SM.validate_inline_payload(c_null, "sensortower-get-sub-app-details", params) == verifier.validate_inline_payload(c_null, "sensortower-get-sub-app-details", params)
    assert SM.validate_inline_payload(c_null, "sensortower-get-sub-app-details", params)

    # 脏 JSON / 非 UTF-8 / 非对象根拒绝
    assert SM.validate_inline_json(b'{"app_id": "1623318294",', "sensortower-get-sub-app-details", params)[1]
    assert SM.validate_inline_json(b"\xff\xfe\xfa", "sensortower-get-sub-app-details", params)[1]
    assert SM.validate_inline_payload([1, 2, 3], "sensortower-get-sub-app-details", params)

    # 执行循环内喂入脏 inline 载荷：0 脏 JSON 落 raw/、记 output_validation_error `.txt`、0 重试，pack 后本机 verify-bundle 只收干净包
    wo = make_wo([{**detail_task("t_dirty", "1623318294", "US"), "params": {"app_id": "1623318294", "country": "US"}}], run_id=f"run_f9_{fixture_name[:8]}", stage="P1")
    calls = []

    def caller(tool: str, p):
        calls.append(1)
        return dirty_obj

    res = H.run_work_order(caller, wo, run_dir=tmp_path / f"run9_{fixture_name[:8]}", sleep_fn=lambda s: pytest.fail("脏载荷不 sleep 重试"))
    assert len(calls) == 1
    raw_files = list((tmp_path / f"run9_{fixture_name[:8]}" / "raw").glob("*"))
    assert len(raw_files) == 1 and all(p.suffix == ".txt" for p in raw_files), "脏 JSON 绝不能作为 raw/*.json 写入"
    ledger = read_ledger(tmp_path / f"run9_{fixture_name[:8]}")
    assert len(ledger) == 1 and ledger[0]["outcome"] == "error" and ledger[0]["error_class"] == "output_validation_error"
    assert ledger[0]["summary_counts"].get("inline_rejected") is True
    assert res["task_results"]["t_dirty"]["store_hit_status"] == "fetch_failed"
    # 云端未放行脏 JSON 进包 → 包本身通过 verify-bundle（本机验包器同时独立拒绝任何直接塞入脏 JSON 的包，见 B1 #9 已测）
    assert verifier.verify_bundle(Path(res["bundle_path"]), work_order=wo, quarantine_dir=tmp_path / f"q9_{fixture_name[:8]}").ok


# ---------------------------------------------------------------------------
# 8. 捕获四模式离线实测（spillover / transcript / inline 降级 / error_text）+ CLI 跨进程循环
# ---------------------------------------------------------------------------


def test_capture_spillover_copied_byte_identical_sha_and_tool_response_path_parse(tmp_path: Path):
    # 按 T1 真实目录层级构造 `.claude/projects/<slug>/<session>/tool-results/*.txt`，外层故意带空格目录名验证不截断
    tr_dir = tmp_path / "home dir with spaces" / ".claude" / "projects" / "-data-cfs-extra-project-data-ps" / "sess-001" / "tool-results"
    tr_dir.mkdir(parents=True)
    spill = tr_dir / "mcp-xiaoqi-workbench-sensortower-get-publisher-apps-1798448995027.txt"
    raw_src = probe_bytes("s3_18_microfun")
    spill.write_bytes(raw_src)

    wo = make_wo([p0_task("t_sp", PIDS["microfun"], limit=200)], run_id="run_cap_spill", stage="P0")

    def caller(tool: str, params: dict):
        # 模拟 harness 只返回落盘提示文本（大回包不进模型上下文）
        return {"tool_response_text": f"Result exceeds inline token budget. Full output saved to: {spill}\nPlease inspect the file."}

    res = H.run_work_order(caller, wo, run_dir=tmp_path / "run_sp", sleep_fn=lambda s: None)
    ledger = read_ledger(tmp_path / "run_sp")
    assert len(ledger) == 1 and ledger[0]["capture_mode"] == "harness_spillover_copied" and ledger[0]["outcome"] == "ok"
    copied_b = (tmp_path / "run_sp" / ledger[0]["raw_relpath"]).read_bytes()
    assert copied_b == raw_src and ledger[0]["raw_sha256"] == sha256_b(raw_src) and ledger[0]["raw_bytes"] == len(raw_src)
    assert res["task_results"]["t_sp"]["coverage_status"] == "complete" and res["task_results"]["t_sp"]["unique_apps_fetched"] == 31
    assert verifier.verify_bundle(Path(res["bundle_path"]), work_order=wo, quarantine_dir=tmp_path / "q_sp").ok


def test_capture_transcript_extracted_by_tool_use_id_latest_match_exact_bytes(tmp_path: Path):
    proj_dir = tmp_path / ".claude" / "projects" / "slug-a"
    proj_dir.mkdir(parents=True)
    tjsonl = proj_dir / "session-transcript.jsonl"
    expected_payload = probe_json("s1_02_ios_gh")
    # 故意用带缩进与换行的非紧凑序列化字符串，验证 transcript 原样字节提取（绝不重新 dumps 重排）
    expected_str = json.dumps(expected_payload, ensure_ascii=False, indent=2) + "\n"
    old_str = json.dumps({"stale": True})

    lines = [
        {"type": "user", "message": {"role": "user", "content": [{"type": "text", "text": "call tool"}]}},
        {"type": "assistant", "message": {"role": "assistant", "content": [{"type": "tool_use", "id": "toolu_other", "name": "x", "input": {}}]}},
        {"type": "user", "message": {"role": "user", "content": [{"type": "tool_result", "tool_use_id": "toolu_other", "content": "{\"other\":1}"}]}},
        {"type": "user", "message": {"role": "user", "content": [{"type": "tool_result", "tool_use_id": "toolu_target_1", "content": old_str}]}},
        {"type": "user", "message": {"role": "user", "content": [{"type": "tool_result", "tool_use_id": "toolu_target_1", "content": [{"type": "text", "text": expected_str}]}]}},
    ]
    tjsonl.write_text("\n".join(json.dumps(x, ensure_ascii=False) for x in lines) + "\n", encoding="utf-8")

    wo = make_wo([detail_task("t_tr", "1623318294", "US")], run_id="run_cap_tr", stage="P1")
    # 不传 transcript_path，传 transcript_dirs 自动发现 `.claude/projects` 目录
    res = H.run_work_order(
        lambda tool, params: {"tool_use_id": "toolu_target_1"},
        wo,
        run_dir=tmp_path / "run_tr",
        transcript_dirs=[tmp_path / ".claude" / "projects"],
        sleep_fn=lambda s: None,
    )
    ledger = read_ledger(tmp_path / "run_tr")
    assert len(ledger) == 1 and ledger[0]["capture_mode"] == "transcript_extracted" and ledger[0]["outcome"] == "ok"
    got_b = (tmp_path / "run_tr" / ledger[0]["raw_relpath"]).read_bytes()
    assert got_b == expected_str.encode("utf-8"), "transcript 提取必须原样字节一致（含原始换行/缩进）"
    assert ledger[0]["raw_sha256"] == sha256_b(expected_str.encode("utf-8"))
    assert res["task_results"]["t_tr"]["store_hit_status"] == "hit_us"
    assert verifier.verify_bundle(Path(res["bundle_path"]), work_order=wo, quarantine_dir=tmp_path / "q_tr").ok


def test_capture_transcript_unreadable_falls_back_to_inline_strong_validation(tmp_path: Path):
    clean = probe_json("s1_02_ios_gh")
    wo = make_wo([detail_task("t_fb", "1623318294", "US")], run_id="run_cap_inline_fb", stage="P1")
    # transcript 路径不可读（不存在），同时给了 inline 兜底载荷
    res = H.run_work_order(
        lambda tool, params: {"tool_use_id": "toolu_missing_in_file", "transcript_path": str(tmp_path / "no_such_transcript.jsonl"), "inline": clean},
        wo,
        run_dir=tmp_path / "run_fb",
        sleep_fn=lambda s: None,
    )
    ledger = read_ledger(tmp_path / "run_fb")
    assert len(ledger) == 1 and ledger[0]["capture_mode"] == "agent_inline_serialized" and ledger[0]["outcome"] == "ok"
    assert json.loads((tmp_path / "run_fb" / ledger[0]["raw_relpath"]).read_bytes().decode("utf-8")) == clean
    assert verifier.verify_bundle(Path(res["bundle_path"]), work_order=wo, quarantine_dir=tmp_path / "q_fb").ok


def test_four_capture_modes_in_ledger_and_cli_next_task_record_cross_process(tmp_path: Path):
    """跨进程实跑 `next-task` → `record` 循环，验证四档 capture_mode 在台账中正确标注且 `checkpoint.json` 逐调用更新。"""
    app_id = str(probe_json("s1_02_ios_gh")["app_id"])
    wo = make_wo(
        [
            detail_task("t_mode_spill", app_id, "US"),
            detail_task("t_mode_tr", app_id, "US"),
            detail_task("t_mode_inline", app_id, "US"),
            detail_task("t_mode_err", app_id, "US"),
        ],
        run_id="run_cli_4modes",
        stage="P1",
    )
    run_dir = tmp_path / "cli_run"
    wo_path = write_wo(tmp_path / "wo_cli.json", wo)

    # ① spillover 文件
    spill = tmp_path / "tool-results" / "spill_1.txt"
    spill.parent.mkdir(parents=True)
    spill_b = probe_bytes("s1_02_ios_gh")
    spill.write_bytes(spill_b)

    # ② transcript JSONL
    tdir = tmp_path / "home" / ".claude" / "projects" / "p"
    tdir.mkdir(parents=True)
    tfile = tdir / "sess.jsonl"
    us_b = probe_bytes("s1_02_ios_gh").decode("utf-8")
    tfile.write_text(json.dumps({"type": "user", "message": {"content": [{"type": "tool_result", "tool_use_id": "toolu_cli_2", "content": us_b}]}}, ensure_ascii=False) + "\n", encoding="utf-8")

    # ③ inline 文件（脏 JSON 单独在 #9 测；这里用合法 JSON 文件）
    inline_file = tmp_path / "inline_ok.json"
    detail_clean_b = probe_bytes("s1_02_ios_gh")
    detail_clean_obj = json.loads(detail_clean_b.decode("utf-8"))
    inline_file.write_text(json.dumps(detail_clean_obj, ensure_ascii=False, indent=1), encoding="utf-8")

    err_txt = "Sensor Tower API returned HTTP 422: App not found."
    expected_modes = ["harness_spillover_copied", "transcript_extracted", "agent_inline_serialized", "error_text"]
    expected_outcomes = ["ok", "ok", "ok", "error"]

    record_arg_sets = [
        ["--spillover-file", str(spill)],
        ["--tool-use-id", "toolu_cli_2", "--transcript-path", str(tfile)],
        ["--prefer", "inline", "--inline-file", str(inline_file)],
        ["--error-text", err_txt, "--status-code", "422"],
    ]

    for idx, rargs in enumerate(record_arg_sets, start=1):
        n1 = json.loads(run_helper_cli("next-task", "--run-dir", run_dir, "--work-order", wo_path, cwd=tmp_path).stdout)
        assert n1["action"] == "call_tool" and n1["call_seq"] == idx and n1["concurrency"] == 1
        assert n1["tool"] in wo["policy"]["allowed_tools"]

        # 未 record 前重复调用 next-task：返回 capture_pending，不重复发放新调用名额
        n_dup = json.loads(run_helper_cli("next-task", "--run-dir", run_dir, "--work-order", wo_path, cwd=tmp_path).stdout)
        assert n_dup["action"] == "capture_pending" and n_dup["pending_call"]["call_seq"] == idx

        rec = json.loads(run_helper_cli("record", "--run-dir", run_dir, "--work-order", wo_path, *rargs, cwd=tmp_path).stdout)
        row = rec["ledger_row"]
        assert row["call_seq"] == idx and row["capture_mode"] == expected_modes[idx - 1] and row["outcome"] == expected_outcomes[idx - 1]

        ck = json.loads((run_dir / "checkpoint.json").read_text(encoding="utf-8"))
        assert ck["calls_made"] == idx and ck["pending_call"] is None
        assert len(read_ledger(run_dir)) == idx

    # 第 5 次 next-task 应停（所有 4 任务完成）且 stopped_reason=completed
    n_stop = json.loads(run_helper_cli("next-task", "--run-dir", run_dir, "--work-order", wo_path, cwd=tmp_path).stdout)
    assert n_stop["action"] == "stop" and n_stop["stopped_reason"] == "completed"

    pack_out = json.loads(run_helper_cli("pack", "--run-dir", run_dir, "--work-order", wo_path, cwd=tmp_path).stdout)
    zp = Path(pack_out["zip_path"])
    assert zp.name == "st_bundle_run_cli_4modes.zip"
    final_ledger = read_ledger(run_dir)
    assert [r["capture_mode"] for r in final_ledger] == expected_modes
    assert set(r["capture_mode"] for r in final_ledger) == set(C.CAPTURE_MODES)
    assert pack_out["stopped_reason"] == "completed" and pack_out["calls_total"] == 4

    run_verifier_cli(zp, "--work-order", wo_path, "--quarantine-dir", tmp_path / "q_cli4")
    ing = ingest.verify_and_ingest(zp, tmp_path / "cli4.sqlite", work_order=wo, raw_archive_dir=tmp_path / "arch4", quarantine_dir=tmp_path / "qi4")
    assert ing["ok"] is True
    # 3 次成功同 page_id 覆盖 + 1 次 422 fetch_failed 同 page_id：st_call_audit 4 行齐全
    conn = sqlite3.connect(str(tmp_path / "cli4.sqlite"))
    assert conn.execute("SELECT COUNT(*) FROM st_call_audit").fetchone()[0] == 4
    assert conn.execute("SELECT COUNT(DISTINCT capture_mode) FROM st_call_audit").fetchone()[0] == 4
    conn.close()


def test_cloud_helper_cli_run_with_fake_external_bridge_loop(tmp_path: Path):
    """`st_cloud_helper.py run --bridge-command ...` 外部桥执行循环实跑（子进程桥离线模拟 MCP，不联网）。"""
    bridge_py = tmp_path / "fake_bridge.py"
    bridge_py.write_text(
        "import sys, json\n"
        "req = json.loads(sys.stdin.buffer.read().decode('utf-8'))\n"
        "p = req['params']\n"
        "if p.get('limit') == 100 and p.get('offset') == 0:\n"
        "    rows = [{'app_id': f'{i+1:024x}', 'id': f'{i+1:024x}', 'publisher_id': p['publisher_id'], 'name': f'App{i}'} for i in range(5)]\n"
        "    sys.stdout.write(json.dumps({'data': rows, 'meta': {'count': 5}}))\n"
        "else:\n"
        "    sys.stdout.write(json.dumps({'kind': 'error', 'error_text': 'unexpected', 'status_code': 500}))\n",
        encoding="utf-8",
    )
    wo = make_wo([p0_task("t_b", PIDS["microfun"], limit=100)], run_id="run_bridge_1", stage="P0")
    wo_path = write_wo(tmp_path / "wo_bridge.json", wo)
    run_dir = tmp_path / "bridge_run"
    proc = run_helper_cli("run", "--run-dir", run_dir, "--work-order", wo_path, "--bridge-command", sys.executable, str(bridge_py), "--no-sleep", cwd=tmp_path)
    out = json.loads(proc.stdout)
    assert out["ok"] is True and out["stopped_reason"] == "completed" and out["calls_total"] == 1 and out["calls_ok"] == 1
    run_verifier_cli(out["bundle_path"], "--work-order", wo_path, "--quarantine-dir", tmp_path / "qb")


# ---------------------------------------------------------------------------
# 9. pack → 本机 verify-bundle → ingest 联调与篡改拒收、凭据拒打包、哨兵补记 4
# ---------------------------------------------------------------------------


def test_pack_verify_bundle_and_ingest_end_to_end_and_tamper_rejected(tmp_path: Path):
    m_obj = probe_json("s4_a2_dl_unified")
    returned_ids = [str(r["unified_app_id"]) for r in m_obj["data"]]
    extra_missing_id = "f" * 24
    req_ids = returned_ids[:8] + [extra_missing_id]  # 9 个请求 ID：8 返回 + 1 差集 no_data_in_window

    # 准备 spillover P0（Microfun 31 行）与 transcript P1 详情
    spill = tmp_path / "tool-results" / "p0_micro.txt"
    spill.parent.mkdir(parents=True)
    spill.write_bytes(probe_bytes("s3_18_microfun"))
    tfile = tmp_path / ".claude" / "projects" / "slug" / "s.jsonl"
    tfile.parent.mkdir(parents=True)
    detail_b = probe_bytes("s1_02_ios_gh")
    tfile.write_text(json.dumps({"type": "user", "message": {"content": [{"type": "tool_result", "tool_use_id": "toolu_e2e_d", "content": detail_b.decode("utf-8")}]}}, ensure_ascii=False) + "\n", encoding="utf-8")

    tasks = [
        p0_task("t_e2e_p0", PIDS["microfun"], limit=100, seed_key="microfun"),
        detail_task("t_e2e_p1", "1623318294", "US", canon="US", uid=UIDS["gossip_harbor"]),
        metrics_task("t_e2e_p2", req_ids, metric="downloads"),
    ]
    wo = make_wo(tasks, run_id="run_e2e_b3_pack", stage="P0", policy_extra={"recent_enabled": True})

    def caller(tool: str, params: dict):
        if tool == "sensortower-get-publisher-apps":
            return {"spillover_file": str(spill)}
        if tool == "sensortower-get-sub-app-details":
            return {"tool_use_id": "toolu_e2e_d", "transcript_path": str(tfile)}
        return {"data": m_obj["data"][:8]}  # extra_missing_id 不在返回集 → no_data_in_window

    run_dir = tmp_path / "e2e_run"
    res = H.run_work_order(caller, wo, run_dir=run_dir, sleep_fn=lambda s: None)
    zp = Path(res["bundle_path"])
    assert zp.parent == run_dir and zp.name == f"st_bundle_{wo['run_id']}.zip"
    manifest = res["manifest"]
    ledger = read_ledger(run_dir)
    assert manifest["calls_total"] == len(ledger) == 3
    assert manifest["calls_ok"] == 3 and manifest["calls_error"] == 0
    assert manifest["stopped_reason"] == "completed"
    assert {r["capture_mode"] for r in ledger} == {"harness_spillover_copied", "transcript_extracted", "agent_inline_serialized"}
    assert manifest["files"] and all({"relpath", "bytes", "sha256", "call_seq", "capture_mode"} <= set(f.keys()) for f in manifest["files"])
    with zipfile.ZipFile(zp) as zf:
        assert {n for n in zf.namelist() if n != "bundle_manifest.json"} == {f["relpath"] for f in manifest["files"]}
    assert_raw_matches_ledger_and_zip(zp, ledger, manifest)
    for f in manifest["files"]:
        assert_no_credential_patterns(zipfile.ZipFile(zp).read(f["relpath"]), f["relpath"])

    # 本机 `python -m st_rvd.verifier verify-bundle` 退码 0
    wo_file = write_wo(tmp_path / "work_orders" / wo["batch_id"] / f"{wo['run_id']}_work_order.json", wo)
    vb = run_verifier_cli(zp, "--work-order", wo_file, "--quarantine-dir", tmp_path / "q_verify", "--extract-to", tmp_path / "extracted")
    vb_obj = json.loads(vb.stdout)
    assert vb_obj["ok"] is True and vb_obj["reasons"] == [] and vb_obj["bundle_sha256"] == res["bundle_sha256"]

    # B1 ingest 入库 + rebuild-db 一致 + source_call_id 反查
    db = tmp_path / "db" / "st_rvd.sqlite"
    ing = ingest.verify_and_ingest(zp, db, work_order=wo, raw_archive_dir=tmp_path / "raw_archive", quarantine_dir=tmp_path / "q_ing")
    assert ing["ok"] is True and ing["status"] == "ingested"

    conn = sqlite3.connect(str(db))
    audit = conn.execute("SELECT call_seq, capture_mode, raw_relpath, bundle_sha256 FROM st_call_audit WHERE run_id=? ORDER BY call_seq", (wo["run_id"],)).fetchall()
    assert len(audit) == 3 and all(a[3] == res["bundle_sha256"] for a in audit)
    assert [a[1] for a in audit] == ["harness_spillover_copied", "transcript_extracted", "agent_inline_serialized"]
    cov = conn.execute("SELECT coverage_status, unique_apps_fetched FROM st_publisher_coverage WHERE batch_id=? AND seed_key='microfun'", (wo["batch_id"],)).fetchone()
    assert cov == ("complete", 31)
    page = conn.execute("SELECT store_hit_status, confirmed_country FROM st_store_pages WHERE batch_id=? AND page_id='1623318294:US'", (wo["batch_id"],)).fetchone()
    assert page == ("hit_us", "US")
    metrics_rows = conn.execute("SELECT unified_app_id, value_status, raw_value FROM st_app_metrics WHERE batch_id=? AND window_type='cumulative_2010'", (wo["batch_id"],)).fetchall()
    conn.close()
    assert len(metrics_rows) == 9
    by_uid = {r[0]: (r[1], r[2]) for r in metrics_rows}
    assert by_uid[extra_missing_id] == ("no_data_in_window", None), "差集缺行必须 no_data_in_window 且 raw_value NULL 不补 0"
    for uid in returned_ids[:8]:
        assert by_uid[uid][0] in ("positive_value", "explicit_zero", "field_null") and by_uid[uid][1] is not None

    # 篡改 1 字节 → 本机 verify-bundle CLI 退码 2、整包移入 quarantine
    tampered = tmp_path / "tampered_1byte.zip"
    with zipfile.ZipFile(zp) as zin, zipfile.ZipFile(tampered, "w", compression=zipfile.ZIP_DEFLATED) as zout:
        for name in zin.namelist():
            b = zin.read(name)
            if name.startswith("raw/") and name.endswith(".json"):
                b = b[:-1] + bytes([b[-1] ^ 0x01])
            zout.writestr(name, b)
    before_db_sha = sha256_b(db.read_bytes())
    vb_bad = run_verifier_cli(tampered, "--work-order", wo_file, "--quarantine-dir", tmp_path / "q_tamper", expect_rc=2)
    bad_obj = json.loads(vb_bad.stdout)
    assert bad_obj["ok"] is False and bad_obj["quarantine_path"] and Path(bad_obj["quarantine_path"]).is_file()
    assert sha256_b(db.read_bytes()) == before_db_sha, "验包失败绝不能改动既有 SQLite 文件字节"

    # 夹带脏文件（未列入 manifest）→ 本机退码 2
    extra_zip = tmp_path / "extra_dirty.zip"
    with zipfile.ZipFile(zp) as zin, zipfile.ZipFile(extra_zip, "w", compression=zipfile.ZIP_DEFLATED) as zout:
        for name in zin.namelist():
            zout.writestr(name, zin.read(name))
        zout.writestr("raw/untracked_extra.txt", b"untracked")
    vb_extra = run_verifier_cli(extra_zip, "--work-order", wo_file, "--quarantine-dir", tmp_path / "q_tamper", expect_rc=2)
    assert json.loads(vb_extra.stdout)["ok"] is False


def test_cloud_pack_refuses_credential_leak_patterns_and_bootstrap_clean(tmp_path: Path):
    wo = make_wo([detail_task("t_leak", "1623318294", "US")], run_id="run_leak_guard", stage="P1")

    def caller(tool: str, params: dict):
        return {"kind": "error", "error_text": "upstream echoed api_key=SECRETVALUE123 in error body", "status_code": 500}

    runner = H.CloudRunner(wo, run_dir=tmp_path / "run_leak", sleep_fn=lambda s: None)
    runner.run_loop(caller, auto_pack=False, no_sleep=True)
    with pytest.raises(H.PackSecurityError):
        runner.pack()
    assert not (tmp_path / "run_leak" / f"st_bundle_{wo['run_id']}.zip").exists(), "含凭据特征时云端绝不产出 zip"


def test_sentinel_revenue_drift_warns_only_and_preserves_raw_value_addendum4(tmp_path: Path):
    gh_id = UIDS["gossip_harbor"]
    other_id = "5eeb9aa938d7e54b44b09d79"
    drift_val = 621898002.17  # 与基准 621898001.17 差 1.00 > 0.01

    wo = make_wo([metrics_task("t_rev_recent", [gh_id, other_id], metric="revenue", wtype="recent_6m")], run_id="run_sentinel_drift", stage="P2")
    payload = {"data": [{"unified_app_id": gh_id, "revenue": drift_val}, {"unified_app_id": other_id, "revenue": 100.0}]}
    res = H.run_work_order(lambda t, p: payload, wo, run_dir=tmp_path / "run_sen", sleep_fn=lambda s: None)
    assert res["stopped_reason"] == "completed" and res["calls_ok"] == 1
    ledger = read_ledger(tmp_path / "run_sen")
    sc = ledger[0]["summary_counts"]
    assert "sentinel_drift_warning" in sc and sc["sentinel_drift_warning"]["warning_type"] == "sentinel_drift_warning"
    # 原包 raw JSON 未篡改，值原样保留
    raw_b = (tmp_path / "run_sen" / ledger[0]["raw_relpath"]).read_bytes()
    assert json.loads(raw_b.decode("utf-8"))["data"][0]["revenue"] == drift_val

    zp = Path(res["bundle_path"])
    assert verifier.verify_bundle(zp, work_order=wo, quarantine_dir=tmp_path / "qsen").ok
    ing = ingest.verify_and_ingest(zp, tmp_path / "sen.sqlite", work_order=wo, raw_archive_dir=tmp_path / "archs", quarantine_dir=tmp_path / "qis")
    assert ing["ok"] is True
    conn = sqlite3.connect(str(tmp_path / "sen.sqlite"))
    val = conn.execute("SELECT raw_value FROM st_app_metrics WHERE unified_app_id=?", (gh_id,)).fetchone()[0]
    conn.close()
    assert abs(val - drift_val) < 1e-6


# ---------------------------------------------------------------------------
# 10. 预算硬闸（含失败与重试每次调用前扣减）
# ---------------------------------------------------------------------------


def test_budget_hard_gate_before_each_call_including_retries_and_manifest_consistency(tmp_path: Path):
    # A) 单单 budget_cap=2，持续 503：第 2 次 503 后还想 45s 退避重试 → 调用前预算硬闸先触发 budget_cap（不睡 45s、不打第 3 次）
    wo_a = make_wo([p0_task("t_bud_a", PIDS["microfun"])], run_id="run_bud_a", stage="P0", budget_cap_calls=2)
    calls_a = []
    sleeps_a: list[float] = []

    def always_503(tool: str, params: dict):
        calls_a.append(params)
        return {"kind": "error", "error_text": "Sensor Tower API returned HTTP 503: Service Unavailable", "status_code": 503}

    res_a = H.run_work_order(always_503, wo_a, run_dir=tmp_path / "run_ba", sleep_fn=sleeps_a.append)
    assert len(calls_a) == 2 and res_a["calls_made"] == 2
    assert sleeps_a == [15], f"第 3 次调用预算不足，45s 退避也不应执行：{sleeps_a}"
    assert res_a["stopped_reason"] == "budget_cap" and res_a["manifest"]["stopped_reason"] == "budget_cap"
    assert res_a["manifest"]["calls_total"] == len(read_ledger(tmp_path / "run_ba")) == 2
    assert res_a["manifest"]["calls_total"] == res_a["manifest"]["calls_ok"] + res_a["manifest"]["calls_error"]
    run_verifier_cli(res_a["bundle_path"], "--work-order", write_wo(tmp_path / "wo_ba.json", wo_a), "--quarantine-dir", tmp_path / "qba")

    # B) budget_cap=3，两个 P0 分页任务：分页满页推进至第 3 次调用后触顶，第 4 次调用前硬停；台账/manifest 计数一致
    rows_full = [synth_p0_row(f"{0x700000000000000000000000 + i:024x}") for i in range(100)]
    wo_b = make_wo(
        [p0_task("t_b1", PIDS["microfun"], seed_key="s1", allow_large=True), p0_task("t_b2", PIDS["moon_active"], seed_key="s2", allow_large=True)],
        run_id="run_bud_b",
        stage="P0",
        budget_cap_calls=3,
    )
    calls_b: list[tuple[str, int]] = []

    def page_full(tool: str, params: dict):
        calls_b.append((params["publisher_id"], params["offset"]))
        return p0_page(rows_full, 999)

    res_b = H.run_work_order(page_full, wo_b, run_dir=tmp_path / "run_bb", sleep_fn=lambda s: None)
    assert len(calls_b) == 3 and calls_b == [(PIDS["microfun"], 0), (PIDS["microfun"], 100), (PIDS["moon_active"], 0)]
    assert res_b["stopped_reason"] == "budget_cap" and res_b["calls_total"] == 3
    ledger_b = read_ledger(tmp_path / "run_bb")
    assert len(ledger_b) == 3 and [r["call_seq"] for r in ledger_b] == [1, 2, 3]
    assert res_b["manifest"]["calls_total"] == 3 and res_b["manifest"]["calls_ok"] == 3 and res_b["manifest"]["calls_error"] == 0
    # 下一未终态任务/分页可由本机续跑逻辑识别（t_b2 已有 ok 行但翻页未完；本机 ingest coverage 为 partial）
    assert verifier.verify_bundle(Path(res_b["bundle_path"]), work_order=wo_b, quarantine_dir=tmp_path / "qbb").ok
    ing_b = ingest.verify_and_ingest(Path(res_b["bundle_path"]), tmp_path / "bb.sqlite", work_order=wo_b, raw_archive_dir=tmp_path / "abb", quarantine_dir=tmp_path / "qibb")
    assert ing_b["ok"] is True

    # C) budget_cap_calls > 30 或非正整数 → 静态拒绝出执行器（0 调用）
    for bad_cap in (31, 0, -1, True):
        wo_bad = dict(wo_a, budget_cap_calls=bad_cap)
        with pytest.raises(H.BudgetCapError):
            H.CloudRunner(wo_bad, run_dir=tmp_path / f"bad_cap_{bad_cap}")


# ---------------------------------------------------------------------------
# 11. export-bootstrap 自举导出实跑与双投递 zip 验证
# ---------------------------------------------------------------------------


def extract_bootstrap_py_block(md_text: str) -> str:
    s_marker = "<!-- ST_BOOTSTRAP_PY_BEGIN -->"
    e_marker = "<!-- ST_BOOTSTRAP_PY_END -->"
    assert s_marker in md_text and e_marker in md_text
    seg = md_text[md_text.index(s_marker) : md_text.index(e_marker)]
    b0 = seg.index("```python") + len("```python")
    b1 = seg.rindex("```")
    return seg[b0:b1].strip("\n") + "\n"


def test_export_bootstrap_from_work_order_and_plan_mode_end_to_end(tmp_path: Path):
    # 先经 B2 CLI `plan` 生成标准工单（证明 export-bootstrap 复用 planner 产出的工单内容）
    seeds = tmp_path / "seeds.json"
    seeds.write_text(json.dumps([{"seed_key": "microfun", "seed_name": "Microfun", "queried_publisher_id": PIDS["microfun"]}]), encoding="utf-8")
    wo_plan_path = tmp_path / "wo_from_plan.json"
    run_st_cli(
        "plan", "--stage", "P0", "--batch-id", "b_bs_cli", "--run-id", "run_bs_cli_001",
        "--seeds-json", seeds, "--authorization-ref", "OFFLINE-B3-BOOTSTRAP-TEST",
        "--authorized-call-cap", 300, "--budget-cap-calls", 20, "--run-date", RUN_DATE,
        "--out", wo_plan_path,
    )
    wo_planned = json.loads(wo_plan_path.read_text(encoding="utf-8"))

    # A) `--work-order` 模式
    out_a = tmp_path / "export_a"
    proc_a = run_st_cli(
        "export-bootstrap", "--work-order", wo_plan_path, "--out-dir", out_a, "--project-id", "ps-2078-3895",
    )
    res_a = json.loads(proc_a.stdout)
    assert res_a["ok"] is True
    assert res_a["pipeline_version"] == planner.B2_PIPELINE_VERSION == res_a["version_file_pipeline_version"]
    assert res_a["runner_version"] == res_a["version_file_pipeline_version"]

    md_path = Path(res_a["bootstrap_path"])
    wo_out_path = Path(res_a["work_order_path"])
    assert md_path.name == "bootstrap_run_bs_cli_001.md" and md_path.is_file()
    assert wo_out_path.name == "work_order_run_bs_cli_001.json" and wo_out_path.is_file()
    wo_from_export = json.loads(wo_out_path.read_text(encoding="utf-8"))
    assert wo_from_export == wo_planned, "导出的 work_order 必须与 planner 生成内容完全一致"
    assert wo_from_export["budget_cap_calls"] == 20

    # B) `cloud_runner_v<ver>.zip` 形态：可列出、单首层目录 `cloud_runner/`、含必备文件、零 `.pyc`
    zip_info = res_a["runner_zip"]
    assert zip_info["zip_name"] == f"cloud_runner_v{res_a['cloud_runner_version']}.zip"
    zp = Path(zip_info["zip_path"])
    assert zp.is_file() and zp.name == zip_info["zip_name"]
    with zipfile.ZipFile(zp) as zf:
        names = zf.namelist()
        assert zip_info["members"] == names and zip_info["sha256"] == sha256_b(zp.read_bytes())
        assert {n.split("/")[0] for n in names} == {"cloud_runner"}
        assert all(n.count("/") == 1 for n in names)
        for req in ("SKILL.md", "st_cloud_helper.py", "schemas_minimal.py", "RUNBOOK_PROMPT.md", "VERSION.json"):
            assert f"cloud_runner/{req}" in names
        assert not any("__pycache__" in n or n.endswith(".pyc") for n in names)
        for n in names:
            data = zf.read(n)
            assert_no_credential_patterns(data, f"skill zip member {n}")
            if n.endswith(".py"):
                compile(data.decode("utf-8"), n, "exec")
        skill_md = zf.read("cloud_runner/SKILL.md").decode("utf-8")
        assert skill_md.startswith("---\n") and "name:" in skill_md.split("---", 2)[1]

    # C) 凭据检查：单文本与工单 JSON 均无任何凭据特征，也不含测试用临时绝对路径敏感内容
    md_text = md_path.read_text(encoding="utf-8")
    assert_no_credential_patterns(md_text.encode("utf-8"), "bootstrap md")
    assert_no_credential_patterns(wo_out_path.read_bytes(), "work_order json")

    # D) 子进程实跑单文本里的自举脚本：一步写出助手/schema/工单并自检，再在完全脱离本机 st_rvd 的环境下 next-task
    bs_py = tmp_path / "run_bootstrap.py"
    bs_py.write_text(extract_bootstrap_py_block(md_text), encoding="utf-8")
    target_run = tmp_path / "cloud_target_run"
    env_clean = dict(os.environ)
    env_clean.pop("PYTHONPATH", None)
    env_clean["PYTHONDONTWRITEBYTECODE"] = "1"
    env_clean["PYTHONIOENCODING"] = "utf-8"
    p_bs = subprocess.run([sys.executable, str(bs_py), "--dir", str(target_run)], cwd=str(tmp_path), env=env_clean, capture_output=True, text=True, encoding="utf-8")
    assert p_bs.returncode == 0, f"bootstrap 脚本失败:\n{p_bs.stdout}\n{p_bs.stderr}"
    bs_res = json.loads(p_bs.stdout)
    assert bs_res["ok"] is True and Path(bs_res["run_dir"]) == target_run.resolve()
    assert (target_run / "st_cloud_helper.py").read_bytes() == (CLOUD_DIR / "st_cloud_helper.py").read_bytes()
    assert (target_run / "schemas_minimal.py").read_bytes() == (CLOUD_DIR / "schemas_minimal.py").read_bytes()
    assert json.loads((target_run / "work_order_run_bs_cli_001.json").read_text(encoding="utf-8")) == wo_planned
    assert (target_run / "work_order_run_bs_cli_001.json").read_bytes() == wo_out_path.read_bytes()

    # 独立目录（无 PYTHONPATH、无 st_rvd）运行自举出的助手 `next-task` → 正常发第 1 条任务
    p_nt = subprocess.run(
        [sys.executable, str(target_run / "st_cloud_helper.py"), "next-task", "--run-dir", str(target_run), "--work-order", str(target_run / "work_order_run_bs_cli_001.json")],
        cwd=str(target_run), env=env_clean, capture_output=True, text=True, encoding="utf-8",
    )
    assert p_nt.returncode == 0, p_nt.stderr
    nt = json.loads(p_nt.stdout)
    assert nt["action"] == "call_tool" and nt["call_seq"] == 1 and nt["params"]["publisher_id"] == PIDS["microfun"]
    assert nt["tool"] == "sensortower-get-publisher-apps"

    # E) 不传 --dir 也不传环境变量时，在非 Linux 宿主退回到当前工作目录下 st_runs/<run_id>（测试可完全约束在 tmp_path）
    cwd_iso = tmp_path / "isolated_cwd"
    cwd_iso.mkdir()
    p_bs2 = subprocess.run([sys.executable, str(bs_py)], cwd=str(cwd_iso), env=env_clean, capture_output=True, text=True, encoding="utf-8")
    assert p_bs2.returncode == 0, p_bs2.stderr
    bs2 = json.loads(p_bs2.stdout)
    assert Path(bs2["run_dir"]).is_relative_to(cwd_iso)
    assert (Path(bs2["run_dir"]) / "st_cloud_helper.py").is_file()

    # F) 直接 plan 模式（不传 --work-order，传规划参数）也产出同样契约文件
    out_b = tmp_path / "export_plan_mode"
    proc_b = run_st_cli(
        "export-bootstrap", "--stage", "P0", "--batch-id", "b_bs_direct", "--run-id", "run_bs_direct_1",
        "--seeds-json", seeds, "--authorization-ref", "OFFLINE-B3-DIRECT-TEST", "--authorized-call-cap", 300,
        "--budget-cap-calls", 10, "--run-date", RUN_DATE, "--out-dir", out_b, "--no-runner-zip",
    )
    res_b = json.loads(proc_b.stdout)
    assert res_b["ok"] is True and Path(res_b["bootstrap_path"]).is_file() and Path(res_b["work_order_path"]).is_file()
    assert res_b["runner_zip"] is None
    assert json.loads(Path(res_b["work_order_path"]).read_text(encoding="utf-8"))["budget_cap_calls"] == 10


def test_export_bootstrap_rejects_budget_auth_and_forbidden_tool_violations(tmp_path: Path):
    # 残月 cutoff 与超 30 硬顶在 export-bootstrap（plan 模式）下同样拒单退出码 2
    seeds = tmp_path / "seeds.json"
    seeds.write_text(json.dumps([{"seed_key": "microfun", "seed_name": "Microfun", "queried_publisher_id": PIDS["microfun"]}]), encoding="utf-8")
    out1 = tmp_path / "bad1"
    run_st_cli(
        "export-bootstrap", "--stage", "P0", "--batch-id", "b_x", "--seeds-json", seeds,
        "--authorization-ref", "REF", "--authorized-call-cap", 100, "--budget-cap-calls", 31,
        "--run-date", RUN_DATE, "--out-dir", out1, expect_rc=2,
    )
    assert not list(out1.glob("bootstrap_*.md"))

    run_st_cli(
        "export-bootstrap", "--stage", "P0", "--batch-id", "b_x", "--seeds-json", seeds,
        "--authorized-call-cap", 100, "--budget-cap-calls", 10, "--run-date", RUN_DATE, "--out-dir", out1, expect_rc=2,
    )
    assert not list(out1.glob("bootstrap_*.md"))

    # 手造禁用工具工单经 --work-order 传入同样被拒（exit 2）
    bad_wo = {
        "schema_version": C.WORK_ORDER_SCHEMA_VERSION,
        "batch_id": "b_bad_tool", "run_id": "run_bad_tool", "stage": "P0",
        "created_at_utc": "2026-12-30T08:00:00Z", "pipeline_version": planner.B2_PIPELINE_VERSION,
        "authorization_ref": "REF", "budget_cap_calls": 5,
        "policy": dict(C.DEFAULT_POLICY), "tasks": [
            {"task_key": "t_bad", "tool": "sensortower-get-unified-app-details", "mode": "single_call", "params": {"app_id": "1"}, "context": {}}
        ],
    }
    bad_wo_p = write_wo(tmp_path / "bad_wo.json", bad_wo)
    out2 = tmp_path / "bad2"
    run_st_cli("export-bootstrap", "--work-order", bad_wo_p, "--out-dir", out2, expect_rc=2)
    assert not out2.exists() or not list(out2.glob("bootstrap_*.md"))


def test_skill_and_runbook_documents_cover_required_discipline():
    skill = (CLOUD_DIR / "SKILL.md").read_text(encoding="utf-8")
    runbook = (CLOUD_DIR / "RUNBOOK_PROMPT.md").read_text(encoding="utf-8")
    # frontmatter 合法且含 name/description
    parts = skill.split("---", 2)
    assert len(parts) == 3 and parts[0].strip() == ""
    fm = parts[1]
    assert "name:" in fm and "description:" in fm

    for needle in (
        "concurrency=1",
        "allowed_tools",
        "tool-results/",
        "next-task",
        "401",
        "403",
        "harness_spillover_copied",
        "transcript_extracted",
        "agent_inline_serialized",
        "error_text",
        "st_bundle_",
        "soft_page_cap_paused",
        "circuit_breaker",
        "budget_cap",
    ):
        assert needle in skill, f"SKILL.md missing {needle}"
        assert needle in runbook or needle in ("soft_page_cap_paused", "harness_spillover_copied", "transcript_extracted", "agent_inline_serialized"), f"RUNBOOK missing {needle}"

    assert "合成" in skill and "不手改业务数据" in skill and "不读" in skill and "逐字节" in skill


def test_interactive_p0_pagination_size_drop_and_backoff_via_cli_checkpoint(tmp_path: Path):
    """P0 跨进程 `next-task`/`record`：limit=200 超限降 100 → 满页推进 offset → 429 退避 15s 重试，全程 checkpoint 恢复状态。"""
    wo = make_wo([p0_task("t_p0_cli", PIDS["microfun"], limit=200, allow_large=True, seed_key="m")] , run_id="run_cli_p0_state", stage="P0")
    wo_path = write_wo(tmp_path / "wo_p0_cli.json", wo)
    run_dir = tmp_path / "run_p0_cli"

    # 1) limit=200 offset=0 → size error（.txt 通过 --error-text 记录）
    s1 = json.loads(run_helper_cli("next-task", "--run-dir", run_dir, "--work-order", wo_path, cwd=tmp_path).stdout)
    assert s1["action"] == "call_tool" and s1["params"]["limit"] == 200 and s1["params"]["offset"] == 0 and s1["sleep_before_call_seconds"] == 0
    r1 = json.loads(run_helper_cli("record", "--run-dir", run_dir, "--work-order", wo_path, "--error-text", SIZE_ERR, cwd=tmp_path).stdout)
    assert r1["ledger_row"]["error_class"] == "result_size_exceeded" and r1["ledger_row"]["outcome"] == "error"

    # 2) 同 offset=0 降 limit=100；首满页给 100 行，下一页 offset=100 给空尾页（data=[], meta.count=0 不误报漂移）
    rows_100 = [synth_p0_row(f"{0x200000000000000000000000 + i:024x}") for i in range(100)]
    (tmp_path / "full100.json").write_text(json.dumps(p0_page(rows_100, 100)), encoding="utf-8")

    s2 = json.loads(run_helper_cli("next-task", "--run-dir", run_dir, "--work-order", wo_path, cwd=tmp_path).stdout)
    assert s2["params"]["limit"] == 100 and s2["params"]["offset"] == 0, f"size 错误后须同 offset=0 降 limit=100，实际 {s2['params']}"

    # 先注入一次 429（同 limit=100, offset=0 退避 15s 重试）
    r429 = json.loads(run_helper_cli("record", "--run-dir", run_dir, "--work-order", wo_path, "--error-text", "Sensor Tower API returned HTTP 429: Too Many Requests", "--status-code", "429", cwd=tmp_path).stdout)
    assert r429["ledger_row"]["error_class"] == "http_429"

    s3 = json.loads(run_helper_cli("next-task", "--run-dir", run_dir, "--work-order", wo_path, cwd=tmp_path).stdout)
    assert s3["params"]["limit"] == 100 and s3["params"]["offset"] == 0 and s3["sleep_before_call_seconds"] == 15 and s3["attempt"] == 3

    r_ok1 = json.loads(run_helper_cli("record", "--run-dir", run_dir, "--work-order", wo_path, "--prefer", "inline", "--inline-file", tmp_path / "full100.json", cwd=tmp_path).stdout)
    assert r_ok1["ledger_row"]["outcome"] == "ok"

    s4 = json.loads(run_helper_cli("next-task", "--run-dir", run_dir, "--work-order", wo_path, cwd=tmp_path).stdout)
    assert s4["params"]["offset"] == 100 and s4["params"]["limit"] == 100 and s4["sleep_before_call_seconds"] == 0

    empty_tail = tmp_path / "empty_tail.json"
    empty_tail.write_text(json.dumps({"data": [], "meta": {"count": 0}}), encoding="utf-8")
    r_ok2 = json.loads(run_helper_cli("record", "--run-dir", run_dir, "--work-order", wo_path, "--inline-file", empty_tail, cwd=tmp_path).stdout)
    assert r_ok2["ledger_row"]["outcome"] == "ok"

    s5 = json.loads(run_helper_cli("next-task", "--run-dir", run_dir, "--work-order", wo_path, cwd=tmp_path).stdout)
    assert s5["action"] == "stop" and s5["stopped_reason"] == "completed"

    pack = json.loads(run_helper_cli("pack", "--run-dir", run_dir, "--work-order", wo_path, cwd=tmp_path).stdout)
    assert pack["calls_total"] == 4 and pack["calls_error"] == 2 and pack["calls_ok"] == 2
    ledger = read_ledger(run_dir)
    assert [r["call_seq"] for r in ledger] == [1, 2, 3, 4]
    assert [r["attempt"] for r in ledger] == [1, 2, 3, 1]  # 同 offset 三次尝试 1/2/3，推进新页 offset=100 重置为 1
    run_verifier_cli(pack["zip_path"], "--work-order", wo_path, "--quarantine-dir", tmp_path / "qp0")


def test_spillover_path_extraction_variants_and_missing_explicit_file_raises(tmp_path: Path):
    sp = tmp_path / "dir with spaces" / "tool-results" / "res 1.txt"
    sp.parent.mkdir(parents=True)
    sp.write_bytes(probe_bytes("s3_18_microfun"))
    variants = [
        f'Saved to "{sp}"',
        f"Saved tool output to {sp}",
        f"Full output saved to: {sp}\nPlease inspect the file.",
    ]
    for txt in variants:
        got = H.extract_spillover_path_from_text(txt)
        assert got and Path(got) == sp, (txt, got)

    wo = make_wo([p0_task("t_sp_missing", PIDS["microfun"])], run_id="run_sp_missing", stage="P0")
    # 显式给定不存在的 spillover 文件路径：抛 CaptureError 而不静默入账假成功或假来源
    runner = H.CloudRunner(wo, run_dir=tmp_path / "run_sp_missing")
    step = runner.next_step(reserve=True)
    with pytest.raises(H.CaptureError):
        runner.capture_and_record(step, {"spillover_file": str(tmp_path / "does_not_exist" / "tool-results" / "missing.txt")})
    assert read_ledger(tmp_path / "run_sp_missing") == []
