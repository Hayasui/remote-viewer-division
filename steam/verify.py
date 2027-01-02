"""Explicitly offline commands for the signed local benchmark and its sample."""
from __future__ import annotations

import argparse
import json
import os
import re
import sqlite3
import statistics
import subprocess
import sys
import time
import zipfile
from pathlib import Path
from types import SimpleNamespace

if __name__ == "__main__" and __package__ is None:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from steam import collect as C
from steam import export as E
from steam import ledger as L
from steam import model as M
from steam import package as B
from steam import plan as PLAN
from steam import protocol as P
from steam import report as R

MODULES = ("__init__", "protocol", "ledger", "collect", "package", "model", "export",
           "report", "verify")
LEGACY_COMMANDS = ("seal", "metrics", "build", "audit", "rebuild", "find")
SERIES_COMMANDS = ("seal-shard", "plan", "metrics-shard", "build-series", "audit-series",
                   "rebuild-series", "close-abandoned")


def revision():
    """Only the local committed source may be used to label a finished build."""
    def git(*args):
        return subprocess.run(["git", *args], cwd=L.BASE, check=True, capture_output=True,
                              text=True, encoding="utf-8").stdout.strip()
    paths = ["steam/" + name + ".py" for name in MODULES]
    git("ls-files", "--error-unmatch", "--", *paths)
    git("diff", "--quiet", "HEAD", "--", *paths)
    git("diff", "--quiet", B.SOURCE_COMMIT, "--", *paths[:4])
    version = git("rev-parse", "HEAD")
    P.require(re.fullmatch("[a-f0-9]{40}", version), "BLOCKED_VERSION")
    return version


def worktree_head():
    """New v2/series commands require a clean worktree and record the real HEAD commit."""
    def git(*args):
        return subprocess.run(["git", *args], cwd=L.BASE, check=True, capture_output=True,
                              text=True, encoding="utf-8").stdout.strip()
    P.require(git("status", "--porcelain") == "", "DIRTY_WORKTREE")
    version = git("rev-parse", "HEAD")
    P.require(re.fullmatch("[a-f0-9]{40}", version), "BLOCKED_VERSION")
    return version


def open_v2_archive(path, expected=None):
    """Stream-verify one v2 shard against a pinned digest or its ``.sha256`` sidecar.

    F10.4: a missing sidecar without an explicit digest is rejected (``ARCHIVE_DIGEST``)
    instead of silently hashing the archive against itself.
    S5-06: the sidecar is parsed with the sealing-side convention
    ``package.parse_sidecar``: ``<64 lowercase hex>`` + two spaces + the complete file
    name, internal spaces preserved. Non-UTF-8 bytes or any other layout raise
    ``DETACHED_HASH`` like a name mismatch.
    """
    path = Path(path)
    P.require(path.is_file(), "ARCHIVE_MISSING")
    if expected is None:
        side = path.with_name(path.name + ".sha256")
        P.require(side.is_file(), "ARCHIVE_DIGEST")
        try:
            data = side.read_bytes()
        except OSError:
            raise P.Invalid("ARCHIVE_DIGEST") from None
        side_sha, side_name = B.parse_sidecar(data)
        P.require(side_name == path.name, "DETACHED_HASH")
        expected = side_sha
    P.require(isinstance(expected, str) and bool(re.fullmatch("[0-9a-f]{64}", expected)),
              "ARCHIVE_HASH")
    return B.verify_bundle(path, expected)


def read_archive_list(path):
    """Read an ordered archive manifest: one path per line, blank lines and # comments skip.

    Relative paths resolve against the list file's own folder.
    """
    file = Path(path)
    P.require(file.is_file(), "ARCHIVE_LIST")
    try:
        text = file.read_text(encoding="utf-8-sig")
    except (OSError, UnicodeError):
        raise P.Invalid("ARCHIVE_LIST") from None
    entries = []
    for raw in text.splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        candidate = Path(line)
        if not candidate.is_absolute():
            candidate = file.parent / candidate
        entries.append(str(candidate))
    return entries


def _parse_catalog(path):
    P.require(isinstance(path, str) and bool(path), "CATALOG_REQUIRED")
    file = Path(path)
    P.require(file.is_file(), "CATALOG_MISSING")
    try:
        value = json.loads(file.read_bytes().decode("utf-8-sig"))
    except (UnicodeError, ValueError, TypeError, RecursionError):
        raise P.Invalid("CATALOG_JSON") from None
    if isinstance(value, dict):
        value = value.get("appids")
    P.require(isinstance(value, list) and bool(value), "CATALOG_JSON")
    return value


def _plan_meta(plan):
    doc = plan.document
    return dict(batch_id=doc["batch_id"], kind=doc["kind"], mode=doc["mode"],
                plan_sha256=plan.sha256, count=len(doc.get("items", [])))


def _incremental_shard_meta(plan):
    item = _plan_meta(plan)
    doc = plan.document
    item.update(cohort=doc["shard_cohort"], shard_index=doc["shard_index"],
                shard_total=doc["shard_total"])
    return item


def _plan_targets(plans, out_dir):
    """S5-05/N5: resolve and preflight every target path before the first write.

    Target names are folded with ``os.path.normcase`` before the duplicate check, so on
    a case-insensitive file system (Windows) two batch ids that differ only in letter
    case and would land on the same file (e.g. ``inc-update-001`` and
    ``INC-UPDATE-001``) are refused with ``BATCH_CONFLICT`` before anything is written.
    """
    folder = Path(out_dir)
    paths = [folder / f"{plan.batch_id}.json" for plan in plans]
    names = [os.path.normcase(path.name) for path in paths]
    P.require(len(names) == len(set(names)), "BATCH_CONFLICT")
    for path in paths:
        P.require(not path.exists(), "PLAN_EXISTS")
    return paths


def _write_plan(plan, out_dir):
    path = _plan_targets([plan], out_dir)[0]
    plan.write(path)
    return str(path)


def _write_plans(plans, out_dir):
    """Preflight all targets, then write each plan once; nothing is written on conflict."""
    plans = list(plans)
    paths = _plan_targets(plans, out_dir)
    for plan, path in zip(plans, paths):
        plan.write(path)
    return [str(path) for path in paths]


def _inspect_plan(path):
    """F8: full structural validation of an existing plan.json, mirroring collect.load_plan."""
    file = Path(path)
    P.require(file.is_file(), "PLAN_MISSING")
    data = file.read_bytes()
    try:
        doc = P.parse_json(data)
    except P.Invalid as exc:
        # parse_json rejects a valid JSON array/scalar as BAD_STRUCTURE; for a plan file
        # any non-object document is a schema failure.
        if exc.args == ("BAD_STRUCTURE",):
            raise P.Invalid("PLAN_SCHEMA") from None
        raise
    P.require(isinstance(doc, dict) and doc.get("schema") == PLAN.PLAN_SCHEMA, "PLAN_SCHEMA")
    P.require(P.packed(doc) == data, "PLAN_MISMATCH")
    mode = doc.get("mode")
    P.require(isinstance(mode, str) and mode in B.PLAN_MODES and doc.get("kind") == mode,
              "PLAN_MODE")
    P.require(isinstance(doc.get("batch_id"), str) and bool(doc["batch_id"]), "PLAN_BATCH_ID")
    identity = SimpleNamespace(mode=mode, batch_id=doc["batch_id"],
                               protocol=doc.get("protocol", C.PROTOCOL))
    items = C.validate_plan(doc, identity)
    return dict(plan=str(file), schema=doc["schema"], kind=doc.get("kind"),
                batch_id=doc.get("batch_id"), mode=mode,
                plan_sha256=P.digest(data), count=len(items),
                counts=doc.get("counts") if isinstance(doc.get("counts"), dict) else None)


def _close_abandoned(folder, commit):
    """F4b: strictly offline settlement of a lingering open batch ledger.

    No network, no credentials, no authorization-window requirement: restores the ledger
    (unsaved in-flight attempts become clamped ``INTERRUPTED`` retryable records) and
    closes it through a worker row that owns no attempt, so the ledger can be sealed and
    verified. The terminal outcome keeps any already-landed block or fatal streak:
    ``halt_reason(db) or "TIME"`` (a persisted 401/403/429/CHALLENGE gives BLOCKED, a
    three-error streak or failed second catalog attempt gives CHECK). The settlement
    instant is clamped into the ledger's own window rather than the wall clock of this
    command, so a late offline closure cannot overlap a later shard or inflate batch
    duration: ``settled = max(min(now, deadline), last_wall, max(ended))`` with
    ``last_wall`` taken from the ledger after ``restore`` has committed any landed
    orphan events (D3 micro-fix: a wall-clock rollback after the last event cannot make
    ``control.stopped`` earlier than that attempt's ``finished``) and ``max(ended)``
    from the workers table before restore (falling back to ``started`` when no worker
    ever ended). An already closed ledger is reported unchanged.
    """
    folder = Path(folder)
    P.require(folder.is_dir() and (folder / "ledger.sqlite").is_file(), "LEDGER_MISSING")
    with L.exclusive(folder):
        db = L.connect(folder)
        try:
            P.require(L.is_v2(db), "LEDGER_VERSION")
            before = L.head(db)
            if before["status"] in L.CLOSED:
                return dict(ledger=str(folder), batch_id=before["run"],
                            status=before["status"], changed=False,
                            attempts=L.used(db), script_commit=commit)
            now = time.time()
            max_ended = db.execute(
                "SELECT max(ended) FROM workers WHERE ended IS NOT NULL").fetchone()[0]
            if max_ended is None:
                max_ended = before["started"]
            L.restore(db, folder, now)
            # D3 micro-fix: restore may commit orphan events and advance last_wall.
            latest = L.head(db)
            settled = max(min(now, latest["deadline"]), latest["last_wall"], max_ended)
            outcome = L.halt_reason(db) or "TIME"
            worker = L.worker_start(db, settled)
            L.worker_stop(db, worker, outcome, settled)
            after = L.head(db)
            return dict(ledger=str(folder), batch_id=after["run"], status=after["status"],
                        changed=True, attempts=L.used(db), stopped=P.iso(after["stopped"]),
                        settled=settled, script_commit=commit)
        finally:
            db.close()


def _codes_option(values, default):
    if values is None:
        return list(default)
    out = []
    for item in values:
        out.extend(part.strip() for part in item.split(",") if part.strip())
    return out


def _plan_command(args, commit):
    raw_policy = getattr(args, "update_html_policy", None)
    excl_html_path = getattr(args, "exclude_html_appids", None)
    refresh_auth_ok = bool(getattr(args, "refresh_auth_ok", False))
    if args.plan:
        P.require(not getattr(args, "retry_gap", False) and raw_policy is None and
                  excl_html_path is None and not refresh_auth_ok, "ARGS_CONFLICT")
        result = _inspect_plan(args.plan)
        result["script_commit"] = commit
        return result
    if getattr(args, "retry_gap", False):
        # Reusable offline retry_gap planner (spec v2 5.3): reads only --db gaps
        # (no --catalog), shards into canonical rv-s1-b0.2 retry_gap plans.
        P.require(bool(args.db) and not args.catalog and not args.cohort and
                  not args.ladder and not args.seeds and not args.gap_filter and
                  not args.retry_batch_id and not args.batch_id and
                  raw_policy is None and excl_html_path is None, "ARGS_CONFLICT")
        P.require(getattr(args, "date", None) is not None, "PLAN_DATE_REQUIRED")
        exclude_arg = PLAN.load_appid_file(args.exclude_appids) \
            if getattr(args, "exclude_appids", None) else ()
        appids_arg = None
        if getattr(args, "appids", None):
            parts = [p.strip() for p in args.appids.split(",") if p.strip()]
            try:
                appids_arg = [int(p) for p in parts]
            except ValueError:
                raise P.Invalid("EXCLUDE_IDS") from None
            P.require(appids_arg and all(i > 0 for i in appids_arg), "EXCLUDE_IDS")
        plans = PLAN.plan_retry_gap(
            args.db, stage="html",
            admitted_only=not getattr(args, "include_unadmitted", False),
            failures=_codes_option(getattr(args, "failure", None), ["HTTP_302"]),
            exclude_failures=_codes_option(
                getattr(args, "exclude_failures", None),
                list(PLAN.DEFAULT_AUTH_EXCLUDE_FAILURES)),
            exclude_appids=exclude_arg, appids=appids_arg,
            limit=args.limit,
            shard_size=args.shard_size,
            wave=getattr(args, "wave", None) or "w1",
            date_str=getattr(args, "date", None),
            shard_offset=getattr(args, "shard_offset", None) or 0,
            include_not_started=not getattr(args, "no_not_started", False),
            refresh_auth_ok=refresh_auth_ok)
        written = _write_plans(plans, args.out_dir) if args.out_dir else [None] * len(plans)
        entries = []
        selected_ids = []
        for plan, path in zip(plans, written):
            doc = plan.document
            item = _plan_meta(plan)
            item.update(shard_index=doc["shard_index"], shard_total=doc["shard_total"],
                        first_appid=plan.appids[0], last_appid=plan.appids[-1])
            if path is not None:
                item["path"] = path
            entries.append(item)
            selected_ids.extend(plan.appids)
        return dict(kind="retry-gap", db=str(Path(args.db)), selected=len(selected_ids),
                    shard_total=len(plans), appids=selected_ids, plans=entries,
                    script_commit=commit)
    P.require(not refresh_auth_ok, "ARGS_CONFLICT")
    cohort = getattr(args, "cohort", None)
    if cohort is not None:
        P.require(bool(args.db), "ARGS_REQUIRED")
    if raw_policy is not None or excl_html_path is not None:
        P.require(bool(args.db) and not getattr(args, "ladder", None), "ARGS_CONFLICT")
    ids = _parse_catalog(args.catalog)
    ladder = getattr(args, "ladder", None)
    if ladder is not None:
        P.require(not getattr(args, "db", None) and not getattr(args, "seeds", None) and
                  getattr(args, "shard_size", None) is None, "LADDER_CONFLICT")
        specs = PLAN.parse_ladder(ladder)
        plans = PLAN.plan_ladder_shards(ids, specs,
                                        batch_prefix=getattr(args, "prefix", None) or "ladder")
        entries = []
        # S5-05: preflight every target path before the first plan file is written.
        written = _write_plans(plans, args.out_dir) if args.out_dir else [None] * len(plans)
        for plan, path in zip(plans, written):
            item = _plan_meta(plan)
            doc = plan.document
            item.update(first_appid=doc["first_appid"], last_appid=doc["last_appid"],
                        shard_index=doc["shard_index"], shard_total=doc["shard_total"],
                        shard_size=doc["shard_size"], ladder_index=doc["ladder_index"],
                        ladder_upper_fraction=doc["ladder_upper_fraction"])
            if path is not None:
                item["path"] = path
            entries.append(item)
        return dict(kind="ladder-shards", shard_total=len(plans), catalog_total=len(ids),
                    plans=entries, script_commit=commit)
    if args.db:
        gap_filter = None
        if args.gap_filter:
            try:
                gap_filter = json.loads(args.gap_filter)
            except ValueError:
                raise P.Invalid("GAP_FILTER") from None
        policy = "all" if raw_policy is None else raw_policy.replace("-", "_")
        excl_html_arg = PLAN.load_appid_file(excl_html_path) if excl_html_path else ()
        result = PLAN.plan_incremental(
            args.db, ids, batch_id=args.batch_id or "incremental",
            retry_batch_id=args.retry_batch_id, gap_filter=gap_filter,
            cohort=cohort, shard_size=args.shard_size,
            update_html_policy=policy, exclude_html_appids=excl_html_arg)
        # S5-05: collect every plan of this pass (sub-plans, combined plan, retry_gap)
        # and preflight all target paths before writing the first file.
        to_write = list(result.shards)
        if result.incremental is not None:
            to_write.append(result.incremental)
        if result.retry_gap is not None:
            to_write.append(result.retry_gap)
        written = {}
        if args.out_dir:
            P.require(bool(to_write), "NO_PLANS")
            for plan, path in zip(to_write, _write_plans(to_write, args.out_dir)):
                written[plan.batch_id] = path
        payload = dict(kind="incremental", counts=dict(result.counts), source=dict(result.source),
                       excluded=len(result.excluded), unclassified=len(result.unclassified),
                       absent_from_catalog=len(result.absent_from_catalog),
                       incremental=None, retry_gap=None, script_commit=commit)
        if policy != "all" or excl_html_arg:
            payload["update_html_policy"] = policy
            payload["update_html_skipped"] = sum(
                1 for item in result.update if item["target_stages"] is not None)
        if result.shards:
            payload["shards"] = [dict(_incremental_shard_meta(plan),
                                      **({"path": written[plan.batch_id]}
                                         if args.out_dir else {}))
                                 for plan in result.shards]
        if args.out_dir:
            if result.incremental is not None:
                payload["incremental"] = dict(
                    _plan_meta(result.incremental),
                    path=written[result.incremental.batch_id])
            if result.retry_gap is not None:
                payload["retry_gap"] = dict(
                    _plan_meta(result.retry_gap),
                    path=written[result.retry_gap.batch_id])
        return payload
    if args.seeds:
        P.require(args.size is not None, "SIZE_REQUIRED")
        try:
            seeds = [int(part) for part in args.seeds.split(",")]
        except ValueError:
            raise P.Invalid("SEEDS") from None
        plans = PLAN.plan_benchmark_cohorts(
            ids, seeds, args.size, exclude_s1=bool(args.exclude_s1),
            batch_prefix=args.prefix or "bench")
        written = _write_plans(plans, args.out_dir) if args.out_dir else [None] * len(plans)
        entries = []
        for plan, path in zip(plans, written):
            item = _plan_meta(plan)
            if path is not None:
                item["path"] = path
            entries.append(item)
        return dict(kind="bench", plans=entries, script_commit=commit)
    P.require(args.shard_size is not None, "SHARD_SIZE_REQUIRED")
    plans = PLAN.plan_full_shards(ids, args.shard_size, batch_prefix=args.prefix or "full")
    written = _write_plans(plans, args.out_dir) if args.out_dir else [None] * len(plans)
    entries = []
    for plan, path in zip(plans, written):
        item = _plan_meta(plan)
        doc = plan.document
        item.update(first_appid=doc["first_appid"], last_appid=doc["last_appid"])
        if path is not None:
            item["path"] = path
        entries.append(item)
    return dict(kind="full-shards", shard_total=len(plans), catalog_total=len(ids),
                plans=entries, script_commit=commit)


def series_check(args):
    """Offline v2 shard and multi-batch series commands. Never opens a credential."""
    command = args.command
    commit = worktree_head()
    if command == "close-abandoned":
        P.require(args.ledger, "ARGS_REQUIRED")
        return _close_abandoned(args.ledger, commit)
    if command == "plan":
        return _plan_command(args, commit)
    paths = list(args.archives or [])
    archive_list = getattr(args, "archive_list", None)
    if archive_list is not None:
        P.require(not paths, "ARCHIVE_ARGS")
        paths = read_archive_list(archive_list)
    if command == "seal-shard":
        P.require(args.ledger and args.target, "ARGS_REQUIRED")
        options = dict(script_commit=commit)
        if args.shard_id is not None:
            options["shard_id"] = args.shard_id
        if args.shard_index is not None:
            options["shard_index"] = args.shard_index
        if args.shard_total is not None:
            options["shard_total"] = args.shard_total
        if args.index is not None:
            options["index_path"] = args.index
        if args.shard_limit is not None:
            options["shard_limit"] = args.shard_limit
        reader = B.seal_shard(args.ledger, args.target, **options)
        try:
            manifest = reader.manifest
            return dict(archive=str(Path(args.target)), sha256=reader.sha256,
                        batch_id=reader.batch_id, shard_id=manifest["shard_id"],
                        shard_index=manifest["shard_index"], shard_total=manifest["shard_total"],
                        mode=manifest["mode"], script_commit=commit,
                        archive_script_commit=manifest["script_commit"],
                        plan_sha256=manifest["plan_sha256"], attempts=len(reader.attempts),
                        samples=len(reader.samples),
                        uncompressed_bytes=manifest["uncompressed_bytes"],
                        period=manifest["period"])
        finally:
            reader.close()
    if command == "metrics-shard":
        P.require(len(paths) == 1, "ARGS_REQUIRED")
        reader = open_v2_archive(paths[0], args.archive_sha)
        try:
            payload = dict(archive=str(Path(paths[0])), archive_sha256=reader.sha256,
                           batch_id=reader.batch_id, shard_id=reader.shard_id,
                           shard_index=reader.shard_index, shard_total=reader.shard_total,
                           mode=reader.mode, script_commit=commit,
                           archive_script_commit=reader.script_commit,
                           plan_sha256=reader.plan_sha256, period=reader.manifest["period"],
                           concurrency=R.concurrency_metrics(reader))
            if reader.manifest.get("protocol") == "rv-s1-b0.2":
                payload["auth_retry"] = R.auth_retry_metrics(reader)
            return payload
        finally:
            reader.close()
    P.require(command in ("build-series", "audit-series", "rebuild-series"), "UNKNOWN_COMMAND")
    P.require(bool(paths), "ARCHIVE_REQUIRED")
    if args.archive_sha is not None:
        P.require(len(paths) == 1, "ARCHIVE_ARGS")
    readers = []
    try:
        if args.s1_baseline:
            readers.append(E.open_s1_baseline())
        for path in paths:
            readers.append(open_v2_archive(
                path, args.archive_sha if len(paths) == 1 else None))
        identity = E.series_id(readers)
        target = Path(args.target) if args.target else E.series_target(identity)
        if command == "build-series":
            checksum = E.build_series(readers, target, commit)
            return dict(target=str(target), manifest_sha256=checksum, series_id=identity,
                        schema=E.SERIES_SCHEMA, build_commit=commit, script_commit=commit,
                        included_batches=[dict(batch_id=reader.batch_id,
                                               archive_sha256=reader.sha256)
                                          for reader in readers])
        if command == "audit-series":
            manifest = E.audit_series(target, readers, args.manifest_sha)
            return dict(target=str(target), manifest_sha256=B.file_sha(target / E.MANIFEST),
                        series_id=manifest["series_id"], schema=manifest["schema"],
                        build_commit=manifest["build_commit"], script_commit=commit,
                        included_batches=manifest["included_batches"],
                        records=manifest["records"], logical_sha256=manifest["logical_sha256"],
                        sqlite_sha256=B.file_sha(target / E.DB))
        manifest = E.audit_series(target, readers, args.manifest_sha)
        timed = time.perf_counter()
        rebuilt = E.rebuild_series(target, readers, manifest)
        return dict(target=str(target), manifest_sha256=B.file_sha(target / E.MANIFEST),
                    series_id=manifest["series_id"], build_commit=manifest["build_commit"],
                    script_commit=commit, records=manifest["records"], rebuilt=rebuilt,
                    rebuild_seconds=time.perf_counter() - timed)
    finally:
        for reader in readers:
            reader.close()


def fts_check(db, bundle, repeat=50):
    """A technical check with neutral English words, not a downstream research query."""
    words = ("farm", "game", "world", "build", "play")
    timings, hits = [], []
    for i in range(repeat):
        word = words[i % len(words)]
        start = time.perf_counter()
        records = M.locate(db, word, limit=5)
        timings.append((time.perf_counter()-start)*1000)
        if i < len(words):
            for h in records:
                r = bundle.attempts[h["seq"]-1]
                text = P.details(bundle.body(r), h["appid"])[h["field"]]
                P.require(M.plain(text)[h["start"]:h["end"]] == h["matched"] and
                          h["matched"].lower() == word, "LOCATOR")
                hits.append(h)
    return dict(lookups=repeat, p50_ms=statistics.median(timings),
                p95_ms=R.pct(timings, .95), verified_positions=len(hits),
                example=next((h for h in hits if h["appid"] == 413150), hits[0] if hits else None))


def check(args):
    if args.command == "seal":
        revision()
        with L.exclusive(L.AREA):
            bundle = B.seal()
        return dict(archive=str(B.BUNDLE), sha256=bundle.sha256,
                    inventory=len(bundle.manifest["files"]),
                    ledger_sha256=bundle.manifest["ledger_sha256"],
                    attempts=len(bundle.attempts), samples=len(bundle.samples))
    bundle = B.load_pinned(args.archive_sha)
    if args.command == "metrics":
        return R.metrics(bundle)
    if args.command == "build":
        commit = revision()
        numbers = R.metrics(bundle)
        checksum = E.make_sample(bundle, commit, numbers)
        return dict(sample=str(E.OUTPUT), sha256=checksum, archive_sha256=bundle.sha256,
                    commit=commit)
    manifest = E.audit(E.OUTPUT, bundle, args.manifest_sha, metrics=R.metrics(bundle))
    db = E.open_ro(E.OUTPUT / E.DB)
    try:
        if args.command == "find":
            return M.locate(db, args.term,
                            args.limit if getattr(args, "limit", None) is not None else 5)
        search = fts_check(db, bundle)
    finally:
        db.close()
    result = dict(archive_sha256=bundle.sha256, manifest_sha256=B.file_sha(E.OUTPUT / E.MANIFEST),
                  code=manifest["build_commit"], records=manifest["records"],
                  fts=search, sqlite_sha256=B.file_sha(E.OUTPUT / E.DB))
    if args.command == "rebuild":
        timed = time.perf_counter()
        result["rebuilt"] = E.rebuild(E.OUTPUT, bundle, manifest)
        result["rebuild_seconds"] = time.perf_counter() - timed
    return result


def main():
    ap = argparse.ArgumentParser(description="Steam S1 offline evidence and sample checks")
    ap.add_argument("command", choices=LEGACY_COMMANDS + SERIES_COMMANDS)
    ap.add_argument("--archive-sha", help="Pinned SHA-256 of the evidence ZIP from the receipt")
    ap.add_argument("--manifest-sha", help="Pinned SHA-256 of the sample manifest")
    ap.add_argument("--term", default="farm", help="A literal English word or phrase")
    ap.add_argument("--limit", type=int, default=None,
                    help="Result cap (default 5 for find; unlimited unless given for plan --retry-gap)")
    # v2 shard / multi-batch series options (ignored by the legacy commands above).
    ap.add_argument("--archive", action="append", dest="archives",
                    help="v2 shard ZIP; repeat in series order for series commands")
    ap.add_argument("--archive-list",
                    help="Text file with one v2 shard ZIP path per line in series order; "
                         "blank lines and lines starting with # are ignored")
    ap.add_argument("--s1-baseline", action="store_true",
                    help="Prepend the pinned local S1 archive to one or more v2 series inputs")
    ap.add_argument("--ledger", help="v2 ledger folder to seal (seal-shard)")
    ap.add_argument("--target", help="Shard ZIP target (seal-shard) or release directory")
    ap.add_argument("--index", help="Append-only shard index path (seal-shard)")
    ap.add_argument("--shard-id", help="Shard id recorded in the v2 manifest")
    ap.add_argument("--shard-index", type=int, help="1-based shard position")
    ap.add_argument("--shard-total", type=int, help="Total shards in the batch")
    ap.add_argument("--shard-limit", type=int, help="Uncompressed shard ceiling in bytes")
    ap.add_argument("--plan", help="Inspect one existing canonical plan.json offline")
    ap.add_argument("--catalog", help="JSON file with the AppID list for plan")
    ap.add_argument("--shard-size", type=int,
                    help="AppIDs per shard for full-shard plans, or items per sub-plan for "
                         "incremental plans (--db)")
    ap.add_argument("--ladder",
                    help="Static ladder for plan: comma-separated upper_fraction:appids_per_shard "
                         "pairs ending at 1.0, e.g. 0.05:1200,0.25:2000,0.65:3000,1.0:4500")
    ap.add_argument("--cohort", help="Incremental plan cohort filter: update, rescan or new")
    ap.add_argument("--prefix",
                    help="Batch id prefix for full-shard, ladder or bench plans")
    ap.add_argument("--db", help="Previous SQLite file for incremental planning (read-only)")
    ap.add_argument("--batch-id", help="Batch id for the incremental plan")
    ap.add_argument("--retry-batch-id", help="Batch id for the gap-retry plan")
    ap.add_argument("--gap-filter", help="JSON gap filter object for the retry_gap plan")
    ap.add_argument("--update-html-policy", choices=("all", "skip-auth", "missing-only"),
                    default=None,
                    help="HTML skip policy for incremental update cohort: all (default), "
                         "skip-auth or missing-only")
    ap.add_argument("--exclude-html-appids",
                    help="Controlled AppID file to skip anonymous HTML in incremental update")
    ap.add_argument("--seeds", help="Three comma-separated seeds for bench plans")
    ap.add_argument("--size", type=int, help="Items per bench tier")
    ap.add_argument("--exclude-s1", action="store_true",
                    help="Exclude the signed S1-local random draw from bench plans")
    ap.add_argument("--out-dir", help="Directory to write new plan files (never overwrites)")
    # Reusable offline retry_gap planner options (plan --retry-gap; no --catalog).
    ap.add_argument("--retry-gap", action="store_true",
                    help="plan mode: cut rv-s1-b0.2 retry_gap shards from --db gaps without --catalog")
    ap.add_argument("--failure", action="append", default=None,
                    help="Allowed gap failure code(s) for plan --retry-gap (repeatable or comma-separated)")
    ap.add_argument("--exclude-failures", action="append", default=None,
                    help="Excluded permanent failure codes for plan --retry-gap")
    ap.add_argument("--exclude-appids", help="File of AppIDs to exclude in plan --retry-gap")
    ap.add_argument("--appids", help="Comma-separated AppIDs smoke subset for plan --retry-gap")
    ap.add_argument("--wave", default="w1",
                    help="Wave token in steam-<wave>-auth-<YYYYMMDD>-p-<NNN> (default w1)")
    ap.add_argument("--date", help="Plan date YYYYMMDD or YYYY-MM-DD (required for plan --retry-gap)")
    ap.add_argument("--shard-offset", type=int, default=0,
                    help="Offset for -p-<NNN> shard numbering in plan --retry-gap (default 0)")
    ap.add_argument("--include-unadmitted", action="store_true",
                    help="Do not restrict retry-gap planning to admissions")
    ap.add_argument("--no-not-started", action="store_true",
                    help="Do not auto-include NOT_STARTED html gaps in retry-gap planning")
    ap.add_argument("--refresh-auth-ok", action="store_true",
                    help="Opt-in for plan --retry-gap: also include admitted html/english OK "
                         "titles whose last_good_batch came from rv-s1-b0.2")
    args = ap.parse_args()
    try:
        if args.s1_baseline:
            P.require(args.command in ("build-series", "audit-series", "rebuild-series")
                      and args.archive_sha is None, "S1_SERIES_ONLY")
        result = series_check(args) if args.command in SERIES_COMMANDS else check(args)
        print(P.packed(result).decode())
    except (P.Invalid, KeyError, sqlite3.Error, ValueError, TypeError, OSError,
            zipfile.BadZipFile, subprocess.SubprocessError) as exc:
        reason = exc.args[0] if isinstance(exc, P.Invalid) else type(exc).__name__
        print("STOP", reason)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
