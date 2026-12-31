"""ST 首期统一命令行入口（离线）：plan / dry-plan / verify-bundle / ingest / rebuild-db / validate-candidates / export / export-bootstrap(B3)。

运行方式（仓库根目录）：
    $env:PYTHONPATH = "st_pipeline/src"
    python -m st_rvd.cli <subcommand> ...

约定：
- 成功退出码 0；验包失败、候选核验失败、预算/授权硬闸拒绝、残月 cutoff 拒单、禁用工具硬拦或 strict 哨兵失败退出码 2。
- 结构化结果 JSON 打印到 stdout（`verify-bundle` / `ingest` 失败时 stdout 给出完整原因）；未预期参数/策略异常在 stderr 输出 JSON 错误并退出 2。
- `export-bootstrap`（B3 自举导出衔接）生成 `work_order_<run_id>.json`、`bootstrap_<run_id>.md` 与 `cloud_runner_v<ver>.zip`，全程离线。
- 全程离线：不访问网络、不调用 ST MCP、不读取凭据；DB 只读导出由 `exporter` 负责。
"""

from __future__ import annotations

import argparse
import csv
import json
import sqlite3
import sys
import zipfile
from pathlib import Path
from typing import Any, Iterable

if __package__ in (None, ""):  # 允许直接 `python st_pipeline/src/st_rvd/cli.py ...`
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from st_rvd import constants as C  # noqa: E402
from st_rvd import ingest, planner, schema_sql, verifier  # noqa: E402
from st_rvd import exporter  # noqa: E402


# ---------------------------------------------------------------------------
# 参数解析辅助
# ---------------------------------------------------------------------------


def _bool_arg(v: Any) -> bool:
    if isinstance(v, bool):
        return v
    s = str(v).strip().lower()
    if s in ("1", "true", "yes", "y", "on"):
        return True
    if s in ("0", "false", "no", "n", "off"):
        return False
    raise argparse.ArgumentTypeError(f"expected boolean (true/false/1/0), got {v!r}")


def _load_json_file(path: str | Path) -> Any:
    return json.loads(Path(path).read_text(encoding="utf-8-sig"))


def _read_csv_dicts(path: str | Path) -> list[dict[str, Any]]:
    with open(path, "r", encoding="utf-8-sig", newline="") as f:
        rows = []
        for r in csv.DictReader(f):
            rows.append({k: (v if v != "" else None) for k, v in r.items() if k is not None})
        return rows


def _read_explicit_ids(args: argparse.Namespace) -> set[str]:
    ids: set[str] = {str(x).strip() for x in (getattr(args, "explicit_registered_id", None) or []) if str(x).strip()}
    fpath = getattr(args, "explicit_register_file", None)
    if fpath:
        p = Path(fpath)
        if p.suffix.lower() == ".csv":
            for r in _read_csv_dicts(p):
                val = r.get("unified_app_id") or next((v for v in r.values() if v), None)
                if val:
                    ids.add(str(val).strip())
        else:
            for line in p.read_text(encoding="utf-8-sig").splitlines():
                s = line.strip()
                if s and not s.startswith("#"):
                    ids.add(s.split(",")[0].strip())
    return ids


def _print_json(obj: Any, *, stream: Any = None) -> None:
    out = sys.stdout if stream is None else stream
    print(json.dumps(obj, ensure_ascii=False, indent=2, default=str), file=out)


def _load_allowed_tools(args: argparse.Namespace) -> list[str] | None:
    raw = getattr(args, "allowed_tools", None)
    if not raw:
        return None
    return [t.strip() for t in str(raw).split(",") if t.strip()]


def _collect_policy_from_args(args: argparse.Namespace, db_defaults: dict[str, Any] | None = None) -> dict[str, Any]:
    pol: dict[str, Any] = {}
    if getattr(args, "policy_json", None):
        pol.update(_load_json_file(args.policy_json))
    if db_defaults:
        for k, v in db_defaults.items():
            if v is not None and k not in pol:
                pol[k] = v

    for arg_name, pol_key in (
        ("cutoff_date", "cutoff_date"),
        ("recent_enabled", "recent_enabled"),
        ("skip_p2_for_post_cutoff", "skip_p2_for_post_cutoff"),
        ("enum_soft_cap_rows", "enum_auto_page_soft_cap_rows"),
        ("metrics_batch_size", "metrics_batch_size"),
    ):
        val = getattr(args, arg_name, None)
        if val is not None:
            pol[pol_key] = val

    init_lim = getattr(args, "initial_enum_limit", None)
    if init_lim is not None:
        pol["initial_enum_limit"] = init_lim

    at = _load_allowed_tools(args)
    if at is not None:
        pol["allowed_tools"] = at
    return pol


def _load_resume_ledger_rows(args: argparse.Namespace) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for lp in getattr(args, "resume_ledger", None) or []:
        for line in Path(lp).read_text(encoding="utf-8-sig").splitlines():
            if line.strip():
                rows.append(json.loads(line))
    if getattr(args, "resume_from_audit", False):
        db = getattr(args, "db", None)
        if not db:
            raise ValueError("--resume-from-audit requires --db")
        conn = sqlite3.connect(f"file:{Path(db).resolve()}?mode=ro", uri=True)
        conn.row_factory = sqlite3.Row
        try:
            q = "SELECT * FROM st_call_audit"
            params: tuple[Any, ...] = ()
            if args.batch_id:
                q += " WHERE batch_id = ?"
                params = (args.batch_id,)
            rows.extend([dict(r) for r in conn.execute(q, params)])
        finally:
            conn.close()
    return rows


def _generate_tasks_from_args(args: argparse.Namespace) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """返回 `(tasks, resolved_policy)`；对候选阶段执行签字/在库或显式登记校验。"""
    stage = args.stage
    run_date = args.run_date

    seeds: list[dict[str, Any]] = []
    if getattr(args, "seeds_csv", None):
        seeds.extend(_read_csv_dicts(args.seeds_csv))
    if getattr(args, "seeds_json", None):
        raw = _load_json_file(args.seeds_json)
        if isinstance(raw, list):
            seeds.extend(raw)
        elif isinstance(raw, dict):
            seeds.extend(raw.get("seeds") or raw.get("data") or [])
    if getattr(args, "allow_large_full_enum", False):
        for s in seeds:
            s["allow_large_full_enum"] = True

    explicit_ids = _read_explicit_ids(args)
    cands: list[dict[str, Any]] = []
    subs: list[dict[str, Any]] = []
    wmap: dict[str, str] = {}
    known_ids: set[str] = set(explicit_ids)
    db_defaults: dict[str, Any] | None = None
    from_db_candidates = False

    if stage in ("P1", "P2"):
        if getattr(args, "db", None):
            ctx = planner.load_db_planning_context(args.db, args.batch_id)
            db_defaults = None
            if ctx.get("batch_row"):
                br = ctx["batch_row"]
                db_defaults = {
                    "cutoff_date": br.get("cutoff_date"),
                    "cum_start_date": br.get("cum_start_date"),
                    "recent_start_date": br.get("recent_start_date"),
                    "recent_enabled": br.get("recent_enabled"),
                    "skip_p2_for_post_cutoff": br.get("skip_p2_for_post_cutoff"),
                }
            subs = list(ctx["sub_apps"])
            wmap = dict(ctx["window_eligibility_by_id"])
            # 在库 ID = st_unified_apps/st_sub_apps 目录 ID + DB 已显式登记的候选 ID + 用户显式登记 ID
            known_ids |= set(ctx["catalog_unified_app_ids"]) | set(ctx["registered_candidate_ids"])

            if getattr(args, "candidates_csv", None) or getattr(args, "candidates_json", None):
                cands = []
            else:
                cands = list(ctx["candidates"])
                from_db_candidates = True

        if getattr(args, "candidates_csv", None):
            cands.extend(_read_csv_dicts(args.candidates_csv))
        if getattr(args, "candidates_json", None):
            rawc = _load_json_file(args.candidates_json)
            if isinstance(rawc, list):
                cands.extend(rawc)
            elif isinstance(rawc, dict):
                cands.extend(rawc.get("candidates") or [])

        if getattr(args, "candidates_csv", None) or getattr(args, "candidates_json", None):
            for c in cands:
                if not c.get("candidate_source"):
                    c["candidate_source"] = args.candidate_source

        # 若显式给了 P0 行 JSON 也可提供子包（非必需；优先 DB st_sub_apps）
        if getattr(args, "sub_apps_json", None):
            raw_subs = _load_json_file(args.sub_apps_json)
            subs = raw_subs if isinstance(raw_subs, list) else (raw_subs.get("sub_apps") or [])
    else:
        # S0 / P0 / SMOKE 也可能用到种子库策略默认
        pol_defaults = None
        db_defaults = pol_defaults

    pol = planner.build_policy(
        _collect_policy_from_args(args, db_defaults),
        run_date=run_date,
        cutoff_date=getattr(args, "cutoff_date", None),
    )

    if stage in ("P1", "P2"):
        validate_flag = True
        if from_db_candidates and not args.candidates_csv and not args.candidates_json:
            # DB st_p1_candidates 已登记：仍跑严格核验（来源枚举、approval、ID 显式登记），require_approved_at 可按参放宽
            validate_flag = True
        tasks = planner.generate_stage_tasks(
            stage,
            candidates=cands,
            sub_apps=subs,
            window_eligibility_by_id=wmap,
            policy=pol,
            run_date=run_date,
            cutoff_date=pol["cutoff_date"],
            recent_enabled=pol["recent_enabled"],
            skip_p2_for_post_cutoff=pol["skip_p2_for_post_cutoff"],
            enable_secondary_platform=args.enable_secondary_platform,
            known_unified_app_ids=known_ids,
            explicit_registered_ids=explicit_ids,
            validate_candidates_flag=validate_flag,
            require_approved_at=not args.allow_missing_approved_at,
            authorization_ref=args.authorization_ref,
        )
    else:
        tasks = planner.generate_stage_tasks(
            stage,
            seeds=seeds,
            candidates=cands,
            sub_apps=subs,
            policy=pol,
            run_date=run_date,
            cutoff_date=pol["cutoff_date"],
            initial_enum_limit=getattr(args, "initial_enum_limit", None),
            allowed_tools=None,
        )

    # 断点续跑过滤（§6.8.2）
    ledger_rows = _load_resume_ledger_rows(args)
    if ledger_rows:
        tasks = planner.filter_resumable_tasks(tasks, ledger_rows)

    return tasks, pol


# ---------------------------------------------------------------------------
# 子命令实现
# ---------------------------------------------------------------------------


def cmd_plan(args: argparse.Namespace) -> int:
    tasks, pol = _generate_tasks_from_args(args)
    if not tasks:
        raise ValueError("no tasks generated for work order (all skipped or missing required inputs)")

    run_id_base = args.run_id or f"{args.batch_id}_{args.stage.lower()}_001"
    cap = args.budget_cap_calls
    cap_calls_for_split = int(cap)

    if len(tasks) <= cap_calls_for_split:
        wo = planner.build_work_order(
            batch_id=args.batch_id,
            run_id=run_id_base,
            stage=args.stage,
            tasks=tasks,
            policy=pol,
            run_date=args.run_date,
            cutoff_date=pol["cutoff_date"],
            authorization_ref=args.authorization_ref,
            authorized_call_cap=args.authorized_call_cap,
            spent_calls=args.spent_calls,
            budget_cap_calls=cap_calls_for_split,
            created_at_utc=args.created_at_utc,
        )
        orders = [wo]
    else:
        orders = planner.plan_work_orders(
            batch_id=args.batch_id,
            run_id_prefix=run_id_base,
            stage=args.stage,
            tasks=tasks,
            policy=pol,
            run_date=args.run_date,
            authorization_ref=args.authorization_ref,
            authorized_call_cap=args.authorized_call_cap,
            spent_calls=args.spent_calls,
            budget_cap_calls=cap_calls_for_split,
            created_at_utc=args.created_at_utc,
        )

    written: list[str] = []
    if args.out:
        if len(orders) != 1:
            raise ValueError(f"--out expects a single work order, got {len(orders)}; use --out-dir for multiple work orders")
        outp = Path(args.out)
        outp.parent.mkdir(parents=True, exist_ok=True)
        outp.write_text(json.dumps(orders[0], ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        written.append(str(outp.resolve()))

    if args.out_dir:
        odir = Path(args.out_dir)
        for wo in orders:
            dest = odir / wo["batch_id"] / f"{wo['run_id']}_work_order.json"
            dest.parent.mkdir(parents=True, exist_ok=True)
            dest.write_text(json.dumps(wo, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
            written.append(str(dest.resolve()))

    _print_json(
        {
            "ok": True,
            "batch_id": args.batch_id,
            "stage": args.stage,
            "work_order_count": len(orders),
            "work_order_paths": written,
            "run_ids": [w["run_id"] for w in orders],
            "task_count_total": sum(len(w["tasks"]) for w in orders),
            "tasks_per_order": [len(w["tasks"]) for w in orders],
            "policy_cutoff_date": pol["cutoff_date"],
            "budget_cap_calls": cap_calls_for_split,
            "work_orders": orders if not written else None,
        }
    )
    return 0


def cmd_dry_plan(args: argparse.Namespace) -> int:
    tasks, pol = _generate_tasks_from_args(args)
    res = planner.dry_plan(
        stage=args.stage,
        tasks=tasks,
        policy=pol,
        run_date=args.run_date,
        cutoff_date=pol["cutoff_date"],
        authorization_ref=args.authorization_ref,
        authorized_call_cap=args.authorized_call_cap,
        spent_calls=args.spent_calls,
        budget_cap_calls=args.budget_cap_calls,
    )
    _print_json(res)
    if getattr(args, "no_fail_on_budget", False):
        return 0
    return 0 if res["ok"] else 2


def _resolve_work_order_for_zip(
    zip_path: Path,
    *,
    explicit_wo: str | None = None,
    wo_dir: str | None = None,
) -> tuple[dict[str, Any] | None, str | None]:
    if explicit_wo:
        p = Path(explicit_wo)
        if p.is_file():
            return _load_json_file(p), str(p.resolve())
        if p.is_dir():
            wo_dir = str(p)
        else:
            raise FileNotFoundError(f"--work-order not found: {explicit_wo}")

    batch_id = run_id = None
    with zipfile.ZipFile(zip_path, "r") as zf:
        if C.MANIFEST_FILENAME in zf.namelist():
            mf = json.loads(zf.read(C.MANIFEST_FILENAME).decode("utf-8"))
            batch_id = mf.get("batch_id")
            run_id = mf.get("run_id")

    candidates: list[Path] = []
    zp_parent = zip_path.resolve().parent
    if wo_dir:
        wdir = Path(wo_dir)
        if batch_id and run_id:
            candidates.append(wdir / str(batch_id) / f"{run_id}_work_order.json")
        if run_id:
            candidates.append(wdir / f"{run_id}_work_order.json")
        candidates.append(wdir / "work_order.json")

    if batch_id and run_id:
        candidates.append(zp_parent / str(batch_id) / f"{run_id}_work_order.json")
        candidates.append(zp_parent / "work_orders" / str(batch_id) / f"{run_id}_work_order.json")
        candidates.append(zp_parent.parent / "work_orders" / str(batch_id) / f"{run_id}_work_order.json")
    if run_id:
        candidates.append(zp_parent / f"{run_id}_work_order.json")
        candidates.append(zp_parent / f"{zip_path.stem}_work_order.json")
    candidates.append(zp_parent / "work_order.json")

    for c in candidates:
        if c.is_file():
            return _load_json_file(c), str(c.resolve())
    return None, None


def cmd_verify_bundle(args: argparse.Namespace) -> int:
    zp_str = args.zip_path or args.zip_opt
    if not zp_str:
        raise ValueError("verify-bundle requires zip path (positional or --zip)")
    zp = Path(zp_str)
    wo = _load_json_file(args.work_order) if args.work_order else None
    batch_policy = _load_json_file(args.batch_policy) if args.batch_policy else None

    if args.db:
        res = ingest.verify_and_ingest(
            zp,
            args.db,
            work_order=wo,
            raw_archive_dir=args.raw_archive_dir,
            quarantine_dir=args.quarantine_dir,
            batch_policy=batch_policy,
        )
        _print_json(res)
        return 0 if res.get("ok") else 2

    vr = verifier.verify_bundle(
        zp,
        work_order=wo,
        quarantine_dir=args.quarantine_dir,
        move_to_quarantine=not args.no_move_on_fail,
        extract_to_dir=args.extract_to,
    )
    n_ok = sum(1 for r in vr.ledger if r.get("outcome") == "ok")
    n_err = sum(1 for r in vr.ledger if r.get("outcome") == "error")
    _print_json(
        {
            "ok": vr.ok,
            "bundle_sha256": vr.bundle_sha256,
            "reasons": vr.reasons,
            "quarantine_path": vr.quarantine_path,
            "extracted_dir": vr.extracted_dir,
            "calls_total": len(vr.ledger),
            "calls_ok": n_ok,
            "calls_error": n_err,
        }
    )
    return 0 if vr.ok else 2


def cmd_ingest(args: argparse.Namespace) -> int:
    zips: list[str] = list(args.zip_paths or []) + list(args.zip_flags or [])
    if not zips:
        raise ValueError("ingest requires at least one bundle zip (positional or --zip)")

    arch = args.raw_archive_dir or str(Path(args.db).resolve().parent / "raw_archive")
    qdir = args.quarantine_dir or str(Path(args.db).resolve().parent / "quarantine")
    batch_policy = _load_json_file(args.batch_policy) if args.batch_policy else None

    results: list[dict[str, Any]] = []
    for z in zips:
        zp = Path(z)
        wo, wo_used_path = _resolve_work_order_for_zip(zp, explicit_wo=args.work_order, wo_dir=args.work_order_dir)
        res = ingest.verify_and_ingest(
            zp,
            args.db,
            work_order=wo,
            work_order_path=None if wo is not None else wo_used_path,
            raw_archive_dir=arch,
            quarantine_dir=qdir,
            batch_policy=batch_policy,
        )
        results.append({"zip": str(zp), "work_order_used": wo_used_path, **res})
        if not res.get("ok"):
            _print_json({"ok": False, "results": results, "stopped_at_zip": str(zp)})
            return 2

    imported_cands = 0
    for cpath in args.candidates_csv or []:
        n = _ingest_and_journal_candidates(
            db=args.db,
            csv_path=cpath,
            batch_id=args.batch_id,
            candidate_source=args.candidate_source,
            validate=False,
            journal=True,
        )
        imported_cands += n

    _print_json({"ok": True, "ingested_bundles": len(results), "imported_candidate_rows": imported_cands, "results": results})
    return 0


def _db_known_candidate_ids(db_path: str | Path, batch_id: str | None) -> tuple[set[str], set[str]]:
    conn = sqlite3.connect(f"file:{Path(db_path).resolve()}?mode=ro", uri=True)
    try:
        cat: set[str] = set()
        reg: set[str] = set()
        if batch_id:
            cat |= {str(r[0]) for r in conn.execute("SELECT unified_app_id FROM st_unified_apps WHERE batch_id=?", (batch_id,))}
            cat |= {str(r[0]) for r in conn.execute("SELECT DISTINCT unified_app_id FROM st_sub_apps WHERE batch_id=?", (batch_id,))}
            reg |= {str(r[0]) for r in conn.execute("SELECT unified_app_id FROM st_p1_candidates WHERE batch_id=?", (batch_id,))}
        else:
            cat |= {str(r[0]) for r in conn.execute("SELECT unified_app_id FROM st_unified_apps")}
            cat |= {str(r[0]) for r in conn.execute("SELECT DISTINCT unified_app_id FROM st_sub_apps")}
            reg |= {str(r[0]) for r in conn.execute("SELECT unified_app_id FROM st_p1_candidates")}
        return cat, reg
    finally:
        conn.close()


def _recompute_candidates_batches(db_path: str | Path, batch_ids: Iterable[str | None]) -> None:
    bids = {str(b) for b in batch_ids if b}
    if not bids:
        conn0 = sqlite3.connect(f"file:{Path(db_path).resolve()}?mode=ro", uri=True)
        try:
            bids = {str(r[0]) for r in conn0.execute("SELECT DISTINCT batch_id FROM st_p1_candidates")}
        finally:
            conn0.close()
    if not bids:
        return
    conn = ingest.init_db(db_path)
    try:
        for bid in sorted(bids):
            ingest.recompute_batch_derived(conn, bid)
        conn.commit()
    finally:
        conn.close()


def _ingest_and_journal_candidates(
    *,
    db: str,
    csv_path: str,
    batch_id: str | None,
    candidate_source: str,
    validate: bool,
    journal: bool,
    explicit_ids: Iterable[str] | None = None,
    require_approved_at: bool = False,
    authorization_ref: str | None = None,
) -> int:
    rows = _read_csv_dicts(csv_path)
    for r in rows:
        if not r.get("candidate_source"):
            r["candidate_source"] = candidate_source

    target_bid = batch_id
    if not target_bid:
        bids = {r.get("batch_id") for r in rows if r.get("batch_id")}
        if len(bids) == 1:
            target_bid = next(iter(bids))

    if validate:
        cat_ids, reg_ids = _db_known_candidate_ids(db, target_bid)
        val = planner.validate_candidates(
            rows,
            known_unified_app_ids=cat_ids,
            explicit_registered_ids=reg_ids | set(explicit_ids or ()),
            require_approved_at=require_approved_at,
            authorization_ref=authorization_ref,
        )
        if not val["ok"]:
            raise ValueError(f"candidate CSV validation failed: {val['errors'][:5]}")

    n = ingest.ingest_candidates_csv(db, csv_path, batch_id=target_bid, candidate_source=candidate_source)
    _recompute_candidates_batches(db, [target_bid])

    if journal:
        db_dir = Path(db).resolve().parent
        jroot = db_dir / "candidate_imports"
        (jroot / "imports").mkdir(parents=True, exist_ok=True)
        raw_b = Path(csv_path).read_bytes()
        sha8 = verifier.sha256_bytes(raw_b)[:16]
        src_name = Path(csv_path).name
        rel_copy = f"imports/{sha8}_{src_name}"
        dest_copy = jroot / Path(*rel_copy.split("/"))
        if not dest_copy.exists():
            dest_copy.write_bytes(raw_b)
        entry = {
            "csv_relpath": rel_copy,
            "batch_id": target_bid,
            "candidate_source": candidate_source,
            "original_csv": str(Path(csv_path).resolve()),
            "csv_sha256": verifier.sha256_bytes(raw_b),
            "imported_rows": n,
            "imported_at_utc": planner.utc_now_iso(),
        }
        with open(jroot / "imports.jsonl", "a", encoding="utf-8", newline="\n") as f:
            f.write(json.dumps(entry, ensure_ascii=False) + "\n")
    return n


def cmd_ingest_candidates(args: argparse.Namespace) -> int:
    n = _ingest_and_journal_candidates(
        db=args.db,
        csv_path=args.csv_path,
        batch_id=args.batch_id,
        candidate_source=args.candidate_source,
        validate=not args.skip_validate,
        journal=not args.no_journal,
        explicit_ids=_read_explicit_ids(args),
        require_approved_at=not args.allow_missing_approved_at,
        authorization_ref=args.authorization_ref,
    )
    _print_json({"ok": True, "imported_rows": n, "db": args.db, "csv": str(Path(args.csv_path).resolve()), "batch_id": args.batch_id})
    return 0


def cmd_rebuild_db(args: argparse.Namespace) -> int:
    db_path = Path(args.db)
    arch = args.raw_archive_dir or str(db_path.resolve().parent / "raw_archive")
    batch_policy = _load_json_file(args.batch_policy) if args.batch_policy else None

    res = ingest.rebuild_db(db_path, arch, batch_policy=batch_policy)

    imports_to_run: list[tuple[str, str | None, str]] = []
    manifest_path = Path(args.candidate_imports_manifest) if args.candidate_imports_manifest else (db_path.resolve().parent / "candidate_imports" / "imports.jsonl")
    if manifest_path.is_file():
        base_dir = manifest_path.parent
        for line in manifest_path.read_text(encoding="utf-8-sig").splitlines():
            if not line.strip():
                continue
            e = json.loads(line)
            csv_p = base_dir / Path(*str(e["csv_relpath"]).split("/"))
            imports_to_run.append((str(csv_p), e.get("batch_id"), e.get("candidate_source") or "ads02_signed_csv"))

    for extra_csv in args.candidates_csv or []:
        imports_to_run.append((extra_csv, args.batch_id, args.candidate_source))

    touched_batches: set[str | None] = set()
    for csv_p, bid, src in imports_to_run:
        ingest.ingest_candidates_csv(db_path, csv_p, batch_id=bid, candidate_source=src)
        touched_batches.add(bid)

    # 重算派生列与主代表页标记，保证与直接入库（先候选后包或后候选再重算）结果逐位一致
    _recompute_candidates_batches(db_path, touched_batches if touched_batches else None)

    table_counts = {t: ingest.count_table_rows(db_path, t) for t in schema_sql.TABLE_NAMES}
    _print_json(
        {
            "ok": True,
            "status": "rebuilt",
            "db_path": str(db_path.resolve()),
            "raw_archive_dir": str(Path(arch).resolve()),
            "bundles_replayed": res["bundles_replayed"],
            "candidate_imports_replayed": len(imports_to_run),
            "table_counts": table_counts,
        }
    )
    return 0


def cmd_validate_candidates(args: argparse.Namespace) -> int:
    explicit_ids = _read_explicit_ids(args)
    known_ids = set(explicit_ids)

    rows: list[dict[str, Any]] = []
    if args.candidates_csv:
        rows = _read_csv_dicts(args.candidates_csv)
        for r in rows:
            if not r.get("candidate_source"):
                r["candidate_source"] = args.candidate_source

    if args.db:
        if args.batch_id:
            cat_ids, reg_ids = _db_known_candidate_ids(args.db, args.batch_id)
            known_ids |= cat_ids | reg_ids
            if not rows:
                ctx = planner.load_db_planning_context(args.db, args.batch_id)
                rows = ctx["candidates"]
        else:
            cat_ids, reg_ids = _db_known_candidate_ids(args.db, None)
            known_ids |= cat_ids | reg_ids
            if not rows:
                conn = sqlite3.connect(f"file:{Path(args.db).resolve()}?mode=ro", uri=True)
                conn.row_factory = sqlite3.Row
                try:
                    rows = [dict(r) for r in conn.execute("SELECT * FROM st_p1_candidates ORDER BY batch_id, unified_app_id")]
                finally:
                    conn.close()
    elif not args.candidates_csv:
        raise ValueError("validate-candidates requires --db and/or --candidates-csv")

    res = planner.validate_candidates(
        rows,
        known_unified_app_ids=known_ids,
        explicit_registered_ids=explicit_ids | (known_ids - set(explicit_ids)),
        require_approved_at=not args.allow_missing_approved_at,
        authorization_ref=args.authorization_ref,
        filters=None,
    )
    res["batch_id"] = args.batch_id
    _print_json(res)
    return 0 if res["ok"] else 2


def cmd_export(args: argparse.Namespace) -> int:
    res = exporter.export_deliverables(
        args.db,
        args.out_dir,
        batch_id=args.batch_id,
        recent_enabled=args.recent_enabled,
        skip_p2_for_post_cutoff=args.skip_p2_for_post_cutoff,
        strict_sentinel=args.strict_sentinel,
        generated_at_utc=args.generated_at_utc,
    )
    _print_json(res)
    return 0


# ---------------------------------------------------------------------------
# B3 自举导出衔接（不改动上方 B2 子命令实现）
# ---------------------------------------------------------------------------


def cmd_export_bootstrap(args: argparse.Namespace) -> int:
    """导出单文本自举 `bootstrap_<run_id>.md`、工单 JSON 与 `cloud_runner_v<ver>.zip`（离线，不联网）。"""
    if args.work_order:
        wo = _load_json_file(args.work_order)
        if not isinstance(wo, dict):
            raise ValueError("--work-order must point to a JSON object work order")
    else:
        if not args.stage or not args.batch_id:
            raise ValueError("plan-mode export-bootstrap requires --stage and --batch-id (or pass --work-order)")
        tasks, pol = _generate_tasks_from_args(args)
        if not tasks:
            raise ValueError("no tasks generated for work order (all skipped or missing required inputs)")
        run_id_base = args.run_id or f"{args.batch_id}_{args.stage.lower()}_001"
        wo = planner.build_work_order(
            batch_id=args.batch_id,
            run_id=run_id_base,
            stage=args.stage,
            tasks=tasks,
            policy=pol,
            run_date=args.run_date,
            cutoff_date=pol["cutoff_date"],
            authorization_ref=args.authorization_ref,
            authorized_call_cap=args.authorized_call_cap,
            spent_calls=args.spent_calls,
            budget_cap_calls=args.budget_cap_calls,
            created_at_utc=args.created_at_utc,
        )

    res = planner.export_bootstrap_package(
        wo,
        args.out_dir,
        project_id=args.project_id,
        cloud_runner_dir=args.cloud_runner_dir,
        include_runner_zip=not args.no_runner_zip,
        persistent_root=args.persistent_root,
    )
    _print_json(res)
    return 0


# ---------------------------------------------------------------------------
# 参数解析器
# ---------------------------------------------------------------------------


def _add_plan_common_args(p: argparse.ArgumentParser) -> None:
    p.add_argument("--stage", required=True, choices=list(planner.STAGES))
    p.add_argument("--batch-id", required=True)
    p.add_argument("--run-id", default=None)
    p.add_argument("--seeds-csv", default=None)
    p.add_argument("--seeds-json", default=None)
    p.add_argument("--candidates-csv", default=None)
    p.add_argument("--candidates-json", default=None)
    p.add_argument("--candidate-source", default="ads02_signed_csv", choices=list(C.CANDIDATE_SOURCES))
    p.add_argument("--sub-apps-json", default=None)
    p.add_argument("--db", default=None)

    p.add_argument("--policy-json", default=None)
    p.add_argument("--cutoff-date", default=None)
    p.add_argument("--run-date", default=None)
    p.add_argument("--recent-enabled", nargs="?", const=True, default=None, type=_bool_arg)
    p.add_argument("--skip-p2-for-post-cutoff", nargs="?", const=True, default=None, type=_bool_arg)
    p.add_argument("--initial-enum-limit", type=int, default=None)
    p.add_argument("--enum-soft-cap-rows", type=int, default=None)
    p.add_argument("--metrics-batch-size", type=int, default=None)
    p.add_argument("--allowed-tools", default=None, help="逗号分隔的工具白名单；含永久禁用工具或非白名单工具一律拒单")
    p.add_argument("--allow-large-full-enum", action="store_true", default=False)
    p.add_argument("--enable-secondary-platform", action="store_true", default=False)

    p.add_argument("--authorization-ref", default=None)
    p.add_argument("--authorized-call-cap", type=int, default=None)
    p.add_argument("--spent-calls", type=int, default=0)
    p.add_argument("--budget-cap-calls", type=int, default=30)

    p.add_argument("--explicit-register-file", default=None)
    p.add_argument("--explicit-registered-id", action="append", default=None)
    p.add_argument("--allow-missing-approved-at", action="store_true", default=False)

    p.add_argument("--resume-ledger", nargs="+", default=None)
    p.add_argument("--resume-from-audit", action="store_true", default=False)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="st_rvd.cli", description="ST offline planner/exporter pipeline CLI (B2)")
    sub = parser.add_subparsers(dest="command", required=True)

    p_plan = sub.add_parser("plan", help="生成确定性 work_order.json（支持多工单按 <=30 调用上限切分）")
    _add_plan_common_args(p_plan)
    p_plan.add_argument("--created-at-utc", default=None)
    p_plan.add_argument("--out", default=None, help="单张工单输出文件路径（多工单请用 --out-dir）")
    p_plan.add_argument("--out-dir", default=None, help="工单根目录，写入 <out_dir>/<batch_id>/<run_id>_work_order.json")
    p_plan.set_defaults(func=cmd_plan)

    p_dry = sub.add_parser("dry-plan", help="预估调用数并执行 Gate-1 / 两级预算检查，不写工单文件")
    _add_plan_common_args(p_dry)
    p_dry.add_argument("--no-fail-on-budget", action="store_true", default=False, help="预算不达标时仍退出 0（默认退出 2）")
    p_dry.set_defaults(func=cmd_dry_plan)

    p_vb = sub.add_parser("verify-bundle", help="验包（可带 --db 时验真通过即入库；失败退出码 2）")
    p_vb.add_argument("zip_path", nargs="?", default=None)
    p_vb.add_argument("--zip", dest="zip_opt", default=None)
    p_vb.add_argument("--work-order", default=None)
    p_vb.add_argument("--quarantine-dir", default=None)
    p_vb.add_argument("--raw-archive-dir", default=None)
    p_vb.add_argument("--db", default=None)
    p_vb.add_argument("--extract-to", default=None)
    p_vb.add_argument("--batch-policy", default=None)
    p_vb.add_argument("--no-move-on-fail", action="store_true", default=False)
    p_vb.set_defaults(func=cmd_verify_bundle)

    p_ing = sub.add_parser("ingest", help="验包并幂等入库（可多个 zip；任一验包失败即停并退出 2）")
    p_ing.add_argument("zip_paths", nargs="*")
    p_ing.add_argument("--zip", dest="zip_flags", action="append", default=None)
    p_ing.add_argument("--db", required=True)
    p_ing.add_argument("--work-order", default=None)
    p_ing.add_argument("--work-order-dir", default=None)
    p_ing.add_argument("--raw-archive-dir", default=None)
    p_ing.add_argument("--quarantine-dir", default=None)
    p_ing.add_argument("--batch-policy", default=None)
    p_ing.add_argument("--candidates-csv", action="append", default=None)
    p_ing.add_argument("--batch-id", default=None)
    p_ing.add_argument("--candidate-source", default="ads02_signed_csv", choices=list(C.CANDIDATE_SOURCES))
    p_ing.set_defaults(func=cmd_ingest)

    p_ic = sub.add_parser("ingest-candidates", help="核验并导入 Ads02 签字候选 CSV 到 st_p1_candidates（带 rebuild 重放日志）")
    p_ic.add_argument("--db", required=True)
    p_ic.add_argument("--csv", dest="csv_path", required=True)
    p_ic.add_argument("--batch-id", default=None)
    p_ic.add_argument("--candidate-source", default="ads02_signed_csv", choices=list(C.CANDIDATE_SOURCES))
    p_ic.add_argument("--explicit-register-file", default=None)
    p_ic.add_argument("--explicit-registered-id", action="append", default=None)
    p_ic.add_argument("--authorization-ref", default=None)
    p_ic.add_argument("--allow-missing-approved-at", action="store_true", default=False)
    p_ic.add_argument("--skip-validate", action="store_true", default=False)
    p_ic.add_argument("--no-journal", action="store_true", default=False)
    p_ic.set_defaults(func=cmd_ingest_candidates)

    p_rb = sub.add_parser("rebuild-db", help="从 raw_archive/ 全量重放重建 SQLite（自动重放 candidate_imports 日志以保持全 10 表一致）")
    p_rb.add_argument("--db", required=True)
    p_rb.add_argument("--raw-archive-dir", default=None)
    p_rb.add_argument("--batch-policy", default=None)
    p_rb.add_argument("--candidate-imports-manifest", default=None)
    p_rb.add_argument("--candidates-csv", action="append", default=None)
    p_rb.add_argument("--batch-id", default=None)
    p_rb.add_argument("--candidate-source", default="ads02_signed_csv", choices=list(C.CANDIDATE_SOURCES))
    p_rb.set_defaults(func=cmd_rebuild_db)

    p_vc = sub.add_parser("validate-candidates", help="核验签字候选来源、ID 在库或显式登记、无未授权自筛")
    p_vc.add_argument("--db", default=None)
    p_vc.add_argument("--candidates-csv", default=None)
    p_vc.add_argument("--batch-id", default=None)
    p_vc.add_argument("--candidate-source", default="ads02_signed_csv", choices=list(C.CANDIDATE_SOURCES))
    p_vc.add_argument("--explicit-register-file", default=None)
    p_vc.add_argument("--explicit-registered-id", action="append", default=None)
    p_vc.add_argument("--authorization-ref", default=None)
    p_vc.add_argument("--allow-missing-approved-at", action="store_true", default=False)
    p_vc.set_defaults(func=cmd_validate_candidates)

    p_ex = sub.add_parser("export", help="导出 A0–A4、B1–B3、C1–C3、披露声明、data_dictionary.csv 与 batch_manifest.json")
    p_ex.add_argument("--db", required=True)
    p_ex.add_argument("--out-dir", "--output-dir", dest="out_dir", required=True)
    p_ex.add_argument("--batch-id", default=None)
    p_ex.add_argument("--recent-enabled", nargs="?", const=True, default=None, type=_bool_arg)
    p_ex.add_argument("--skip-p2-for-post-cutoff", nargs="?", const=True, default=None, type=_bool_arg)
    p_ex.add_argument("--strict-sentinel", action="store_true", default=False, help="离线严格哨兵模式：与基准绝对差非 0.00 或缺失即退出 2")
    p_ex.add_argument("--generated-at-utc", default=None)
    p_ex.set_defaults(func=cmd_export)

    p_eb = sub.add_parser("export-bootstrap", help="B3 自举导出：生成 bootstrap_<run_id>.md、work_order_<run_id>.json 与 cloud_runner_v<ver>.zip")
    p_eb.add_argument("--work-order", default=None, help="已用 plan 生成的工单 JSON（给出后优先于 plan 参数）")
    p_eb.add_argument("--out-dir", "--output-dir", dest="out_dir", required=True)
    p_eb.add_argument("--project-id", default=None, help="云端项目 ID（写入默认持久目录路径说明）")
    p_eb.add_argument("--cloud-runner-dir", default=None, help="覆盖 cloud_runner 源目录（默认 st_pipeline/cloud_runner）")
    p_eb.add_argument("--persistent-root", default=planner.B3_BOOTSTRAP_PERSISTENT_ROOT)
    p_eb.add_argument("--no-runner-zip", action="store_true", default=False)
    p_eb.add_argument("--created-at-utc", default=None)
    _add_plan_common_args(p_eb)
    for _act in p_eb._actions:
        if _act.dest in ("stage", "batch_id"):
            _act.required = False
    p_eb.set_defaults(func=cmd_export_bootstrap)

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        return int(args.func(args))
    except Exception as exc:  # noqa: BLE001 - CLI 统一转成退出码 2 并输出机器可读错误
        _print_json({"ok": False, "error_type": type(exc).__name__, "error": str(exc)}, stream=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
