"""Write-once local evidence archive. Never contacts a service or opens a credential."""
from __future__ import annotations

import hashlib
import json
import os
import random
import time
import re
import stat
import zipfile
from collections import Counter, defaultdict
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

from . import PROTOCOL, PROTOCOL_AUTH, ALLOWED_PROTOCOLS, RUN, SCHEMA
from . import batch as BATCH
from . import ledger as L
from . import plan as PLAN
from . import protocol as P

ARCHIVE = L.BASE / "归档" / RUN
BUNDLE = ARCHIVE / f"{RUN}.zip"
DIGEST = ARCHIVE / "SHA256.txt"
# Legacy S1-local archives only. Batch shards record the caller's real Git HEAD instead.
SOURCE_COMMIT = "601740405244bdfc9ab1a91a18e3e0de84b5f8e0"
FORMAT_V1 = "steam-local-evidence-1"
FORMAT = FORMAT_V1
FORMAT_V2 = "steam-batch-evidence-2"
INDEX = ("control", "workers", "sample", "jobs", "attempts")
AUTH_DIAG_MEMBER = "index/auth_diag.jsonl"


def _raw_kind(protocol, stage):
    """Archive member kind: b0.2 html stores html_tags_only, b0.1 unchanged."""
    if stage == "review":
        return "review_counts_only"
    if protocol == PROTOCOL_AUTH and stage == "html":
        return "html_tags_only"
    return stage
ORDER = ("singleton", "id", "cohort,ordinal", "id", "seq")
CATALOG_FIELDS = ("appid", "name", "last_modified", "price_change_number")
CONTROL_FIELDS = frozenset(("singleton", "run", "protocol", "started", "mono", "deadline",
                            "last_wall", "status", "interrupted", "stopped", "reason"))


def file_sha(path):
    import hashlib
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def manifest_record(name, data, rows, kind):
    return dict(file=name, bytes=len(data), sha256=P.digest(data), rows=rows, kind=kind)


def get_inventory(db):
    tables = {}
    for name, order in zip(INDEX, ORDER):
        table = "trace" if name == "attempts" else name
        tables[name] = [dict(row) for row in db.execute(f"SELECT * FROM {table} ORDER BY {order}")]
    return tables


def source_spec(r):
    host, path, params = P.request_spec(r["stage"], r["appid"], r["arg"])
    return dict(method="GET", host=host, path=path, query=params)


def _jsonl(items):
    return b"".join(P.packed(row) + b"\n" for row in items)


def snapshot(folder):
    """Freeze a finished ledger without copying response headers or live database files."""
    db = L.connect(folder, readonly=True)
    try:
        db.execute("BEGIN")
        P.require(db.execute("PRAGMA integrity_check").fetchone()[0] == "ok", "LEDGER_INTEGRITY")
        P.require(not db.execute("PRAGMA foreign_key_check").fetchall(), "LEDGER_FK")
        c = L.head(db)
        P.require(c["status"] in L.CLOSED and c["stopped"] is not None, "RUN_OPEN")
        loaded = get_inventory(db)
        P.require(L.used(db) == len(loaded["attempts"]), "ATTEMPT_JOINS")
    finally:
        db.close()
    files, listing, expected_events = {}, [], set()
    for row in loaded["attempts"]:
        P.require(row["finished"] is not None, "INCOMPLETE_ATTEMPT")
        seq = row["seq"]
        event_path = folder / f"events/{seq:04}.json"
        expected_events.add(event_path.name)
        ev = json.loads(event_path.read_bytes())
        P.require(all(row[key] == value for key, value in ev.items() if key != "result"),
                  "LEDGER_EVENT")
        if row["error"] is None:
            job = loaded["jobs"][row["job"] - 1]
            P.require(job["id"] == row["job"] and json.loads(job["result"]) == ev["result"],
                      "LEDGER_JOB")
            data = L.read_body(folder, row)
            filename = row["artifact"]
            files[filename] = data
            count = ev["result"]["n"] if row["stage"] == "catalog" else 1
            kind = "review_counts_only" if row["stage"] == "review" else row["stage"]
            listing.append(manifest_record(filename, data, count, kind))
        row["request"] = source_spec(row)
    P.require({p.name for p in (folder / "events").iterdir()} == expected_events, "EXTRA_EVENT")
    P.require({f"raw/{p.name}" for p in (folder / "raw").iterdir()} == set(files), "EXTRA_RAW")
    for table, rows in loaded.items():
        name = f"index/{table}.jsonl"
        files[name] = _jsonl(rows)
        listing.append(manifest_record(name, files[name], len(rows), "index"))
    metadata = dict(format=FORMAT, source="Steam", task="local-B0", batch=RUN, protocol=PROTOCOL,
                    sample_schema=SCHEMA, script_commit=SOURCE_COMMIT, seed=L.SEED,
                    planned_random=L.SAMPLE, generated_at=P.iso(time.time()),
                    ledger_sha256=file_sha(folder / "ledger.sqlite"),
                    period=[P.iso(c["started"]), P.iso(c["stopped"])],
                    parameters="index/attempts.jsonl", files=listing)
    files["manifest.json"] = P.packed(metadata)
    return files


@dataclass
class Evidence:
    sha256: str
    manifest: dict
    control: dict
    workers: list
    samples: list
    jobs: list
    attempts: list
    catalog: dict
    bodies: dict

    def body(self, attempt):
        return self.bodies[attempt["artifact"]]


def validate_attempts(tables, files, records):
    """Independently reparse evidence and compare it to the stage ledger."""
    attempts = tables["attempts"]
    c, = tables["control"]
    P.require(set(c) == CONTROL_FIELDS and c["run"] == RUN and c["protocol"] == PROTOCOL and
              c["status"] in L.CLOSED and c["stopped"] is not None and
              c["deadline"] == c["started"] + L.WINDOW, "CONTROL")
    P.require(0 < len(attempts) <= L.MAX_CALLS, "BUDGET")
    jobs = {j["id"]: j for j in tables["jobs"]}
    job_keys = [(j["cohort"], j["appid"], j["stage"], j["arg"]) for j in tables["jobs"]]
    P.require(len(jobs) == len(tables["jobs"]) == len(set(job_keys)), "DUPLICATE_JOB")
    groups = defaultdict(list)
    found = set()
    catalog = {}
    cursor, expect, last_time = 0, "page", c["started"]
    lanes = {}
    for seq, row in enumerate(attempts, 1):
        P.require(row["seq"] == seq and row["job"] in jobs, "ATTEMPT_SEQUENCE")
        P.require(last_time <= row["started"] <= row["finished"] <= c["deadline"],
                  "TIME_BUDGET")
        last_time = row["finished"]
        stage, appid, arg = row["stage"], row["appid"], row["arg"]
        lane = L.lane(stage)
        count, previous = lanes.get(lane, (0, 0))
        gap = L.gap_for(stage, count)
        P.require(row["gap"] == gap and row["started"] - previous + .001 >= gap, "PACING")
        lanes[lane] = count + 1, row["started"]
        job = jobs[row["job"]]
        P.require(all(job[k] == row[k] for k in ("cohort", "appid", "stage", "arg")),
                  "JOB_REFERENCE")
        P.require(row["request"] == source_spec(job), "PARAMETERS")
        group = groups[row["job"]]
        P.require(row["try_no"] == len(group) + 1 <= 2, "RETRY_COUNT")
        if group:
            delay = max(30, group[0]["retry_after"] or 0)
            P.require(group[0]["error"] and row["started"] >= group[0]["finished"] + delay,
                      "RETRY_DELAY")
        group.append(row)
        if row["error"]:
            P.require(not any(row[k] is not None for k in ("artifact", "bytes", "sha256")),
                      "ERROR_HAS_DATA")
            if row["http"] in (429, 401, 403) or row["error"] == "CHALLENGE":
                P.require(seq == len(attempts), "REQUEST_AFTER_BLOCK")
            continue
        name = row["artifact"]
        P.require(row["http"] == 200 and name == f"raw/{seq:04}.body" and name in files,
                  "EVIDENCE_PATH")
        found.add(name)
        data = files[name]
        P.require(row["bytes"] == len(data) and row["sha256"] == P.digest(data),
                  "EVIDENCE_HASH")
        P.require(isinstance(row["wire_bytes"], int) and row["wire_bytes"] > 0 and
                  re.fullmatch("[0-9a-f]{64}", row["wire_sha"]), "WIRE_METADATA")
        if stage != "review":
            P.require(row["wire_sha"] == row["sha256"] and row["wire_bytes"] == len(data),
                      "RAW_WIRE")
        result, normalized = P.decode(stage, appid, arg, data, row["finished"])
        P.require(data == normalized and P.packed(result).decode() == job["result"], "REPARSE")
        expected_kind = "review_counts_only" if stage == "review" else stage
        P.require(records[name]["kind"] == expected_kind and
                  records[name]["rows"] == (result["n"] if stage == "catalog" else 1),
                  "RAW_ROWS")
        if stage == "catalog":
            P.require(row["cohort"] == "catalog" and appid == cursor and arg == expect,
                      "CATALOG_LINK")
            if arg == "tail":
                expect = "closed"
            else:
                items, more = P.catalog_page(data, cursor, arg)
                for ordinal, item in enumerate(items, 1):
                    catalog[item["appid"]] = dict(
                        **{key: item.get(key) for key in CATALOG_FIELDS},
                        seq=seq, position=ordinal)
                cursor = items[-1]["appid"]
                expect = "page" if more else "tail"
    P.require(found == {name for name in files if name.startswith("raw/")}, "RAW_SET")
    for key, job in jobs.items():
        history = groups[key]
        state = ("queued" if not history else "ok" if not history[-1]["error"] else
                 "failed" if len(history) == 2 else "wait")
        P.require(job["state"] == state, "JOB_STATE")
        if state != "ok":
            P.require(job["result"] is None, "FAILED_AS_GOOD")
    if c["status"] == "DONE":
        P.require(expect == "closed" and all(j["state"] in ("ok", "failed") for j in jobs.values()),
                  "EARLY_DONE")
    samples = tables["sample"]
    for cohort in ("anchor_start", "random", "anchor_end"):
        rows = [s for s in samples if s["cohort"] == cohort]
        expected = list(L.ANCHORS) if cohort == "anchor_start" else (
            random.Random(L.SEED).sample(list(catalog), L.SAMPLE) if cohort == "random"
            and expect == "closed" else [413150] if cohort == "anchor_end" else [])
        if expect != "closed" or (cohort == "anchor_end" and not rows and c["status"] != "DONE"):
            expected = []
        P.require([(r["ordinal"], r["appid"]) for r in rows] ==
                  list(enumerate(expected, 1)), "SAMPLE_DRAW")
    P.require(all(s["cohort"] in ("anchor_start", "random", "anchor_end") for s in samples),
              "COHORT")
    validate_jobs(samples, jobs, tables["workers"], attempts, c)
    return catalog


def validate_jobs(samples, jobs, workers, attempts, control):
    by_id = defaultdict(dict)
    for job in jobs.values():
        if job["stage"] != "catalog":
            by_id[job["cohort"], job["appid"]][job["stage"], job["arg"]] = job
    P.require(set(by_id) == {(s["cohort"], s["appid"]) for s in samples}, "SAMPLE_JOBS")
    for tasks in by_id.values():
        def read(stage, arg):
            job = tasks.get((stage, arg))
            return json.loads(job["result"]) if job and job["result"] else {}
        counts = [read("review", lang).get("total_reviews") for lang in P.LANGS]
        expected = {("review", "all")}
        if counts[0] is not None and counts[0] >= 100:
            expected.update({("review", lang) for lang in P.LANGS[1:]})
        if P.admission(*counts) in P.LANGS:
            expected.add(("detail", "english"))
        if read("detail", "english").get("gate") == "eligible":
            expected.add(("html", "english"))
        P.require(set(tasks) == expected, "MISSING_OR_EXTRA_JOB")
    prev = 0
    for index, w in enumerate(workers, 1):
        P.require(w["id"] == index and w["outcome"], "WORKER_ID")
        owned = [r for r in attempts if r["worker"] == index]
        end = prev + len(owned)
        P.require(w["start_used"] == prev and all(r["seq"] == prev + i
                  for i, r in enumerate(owned, 1)), "WORKER_BOUNDARY")
        if w["outcome"] != "ABNORMAL":
            P.require(w["end_used"] == end and w["ended"] >= w["started"] and
                      all(w["started"] <= r["started"] <= r["finished"] <= w["ended"]
                          for r in owned), "WORKER_END")
        prev = end
    P.require(prev == len(attempts) and workers[-1]["outcome"] == control["status"],
              "WORKER_TOTAL")


def read_bundle(path, expected_digest):
    """Validate the detached digest, archive allowlist, schema, lineage and schedule."""
    actual = file_sha(path)
    P.require(actual == expected_digest, "ARCHIVE_HASH")
    with zipfile.ZipFile(path, "r") as z:
        names = z.namelist()
        P.require(len(names) == len(set(names)) and len(names) <= L.MAX_CALLS + len(INDEX) + 1,
                  "DUPLICATE_MEMBER")
        P.require(all(info.file_size <= 32 * 1024**2 for info in z.infolist()) and
                  sum(info.file_size for info in z.infolist()) <= 1024**3, "SIZE_BOUND")
        m = P.parse_json(z.read("manifest.json"))
        P.require(m["format"] == FORMAT and m["source"] == "Steam" and m["task"] == "local-B0"
                  and m["batch"] == RUN and m["protocol"] == PROTOCOL
                  and m["sample_schema"] == SCHEMA and m["script_commit"] == SOURCE_COMMIT
                  and m["seed"] == L.SEED and m["planned_random"] == L.SAMPLE, "VERSION")
        records = {item["file"]: item for item in m["files"]}
        P.require(len(records) == len(m["files"]) and
                  set(names) == set(records) | {"manifest.json"} and
                  "manifest.json" not in records, "ARCHIVE_LIST")
        files, tables = {}, {}
        for name, item in records.items():
            P.require(re.fullmatch(r"raw/\d{4}\.body", name) or
                      name in {f"index/{k}.jsonl" for k in INDEX}, "ARCHIVE_PATH")
            data = z.read(name)
            P.require(item["bytes"] == len(data) and item["sha256"] == P.digest(data),
                      "MEMBER_HASH")
            if name.startswith("index/"):
                key = Path(name).stem
                rows = [P.parse_json(line) for line in data.splitlines()]
                P.require(item["kind"] == "index" and item["rows"] == len(rows), "INDEX_ROWS")
                tables[key] = rows
            else:
                files[name] = data
    P.require(set(tables) == set(INDEX) and len(tables["control"]) == 1, "MISSING_INDEX")
    catalog = validate_attempts(tables, files, records)
    c, = tables["control"]
    P.require(m["period"] == [P.iso(c["started"]), P.iso(c["stopped"])] and
              datetime.fromisoformat(m["generated_at"]) >= datetime.fromisoformat(m["period"][1])
              and re.fullmatch("[0-9a-f]{64}", m["ledger_sha256"]), "TIME_RANGE")
    return Evidence(actual, m, c, tables["workers"], tables["sample"], tables["jobs"],
                    tables["attempts"], catalog, files)


def seal(folder=L.AREA, target=BUNDLE):
    """Only create a new archive. A repeat must use read_bundle, never replace it."""
    files = snapshot(folder)
    target.parent.mkdir(parents=True, exist_ok=True)
    detached = target.parent / "SHA256.txt"
    P.require(not target.exists() and not detached.exists(), "ALREADY_SEALED")
    staging = target.with_suffix(".zip.part")
    with zipfile.ZipFile(staging, "x", zipfile.ZIP_DEFLATED, compresslevel=6) as z:
        for name, data in files.items():
            info = zipfile.ZipInfo(name, time.localtime()[:6])
            info.compress_type = zipfile.ZIP_DEFLATED
            z.writestr(info, data)
    sha = file_sha(staging)
    bundle = read_bundle(staging, sha)
    staging.rename(target)
    L.persist(detached, f"{sha}  {target.name}\n".encode("utf-8"))
    for path in (target, detached):
        path.chmod(stat.S_IREAD)
    return bundle


def load_pinned(expected_digest=None):
    parts = DIGEST.read_text(encoding="utf-8").split()
    P.require(len(parts) == 2 and parts[1] == BUNDLE.name and
              (expected_digest is None or expected_digest == parts[0]), "DETACHED_HASH")
    return read_bundle(BUNDLE, parts[0])


# ---------------------------------------------------------------------------
# Production batch shards: format v2, streaming seal and streaming verification
#
# v1 (``steam-local-evidence-1``) above stays untouched and byte-compatible. Everything
# below is opt-in for v2 ledgers created with a ``BatchConfig`` (``ledger.is_v2``).
# Raw bodies are streamed one member at a time in both directions: sealing reads chunks
# straight from ``raw/*.body`` into the zip, verification reads one member, checks its
# digest, reparses it and drops it before touching the next one.
# ---------------------------------------------------------------------------

SHARD_LIMIT = 512 * 1024 ** 2          # default per-shard uncompressed ceiling
HARD_SHARD_LIMIT = 1024 ** 3           # absolute per-shard ceiling (1 GiB)
MAX_MEMBER_BYTES = 32 * 1024 ** 2      # same per-member cap as v1
STREAM_CHUNK = 1024 * 1024
V2_TASK = "production-batch"
SHARD_ID_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}")
RAW_V2_RE = re.compile(r"raw/\d{4,8}\.body")
INDEX_V2_NAMES = frozenset(f"index/{k}.jsonl" for k in INDEX)
V2_CONTROL_FIELDS = frozenset((
    "singleton", "run", "protocol", "started", "mono", "deadline", "last_wall", "status",
    "interrupted", "stopped", "reason", "config_json", "config_sha256", "mode", "max_calls",
    "window_s", "reserve_s", "concurrency", "review_min_gap_s", "store_min_gap_s",
    "seq_width", "fetch_catalog", "include_anchors", "pending"))
V2_MANIFEST_FIELDS = frozenset((
    "format", "source", "task", "batch_id", "shard_id", "shard_index", "shard_total", "mode",
    "protocol", "config_sha256", "concurrency", "script_commit", "plan_sha256", "seed",
    "planned_random", "uncompressed_bytes", "generated_at", "ledger_sha256", "period",
    "parameters", "files"))
INDEX_ENTRY_FIELDS = frozenset((
    "file", "sha256", "bytes", "batch_id", "shard_id", "shard_index", "shard_total", "mode",
    "config_sha256", "concurrency", "script_commit", "plan_sha256", "uncompressed_bytes",
    "sealed_at"))
# F8: same four planned modes as collect.PLAN_MODES. A plan file is mandatory for the
# shard/incremental collection modes; retry_gap/bench ledgers may be plan-less only when
# built directly in synthetic fixtures, but whenever a plan.json is present it is checked.
PLAN_MODES = ("shard", "incremental", "retry_gap", "bench")
PLAN_REQUIRED_MODES = ("shard", "incremental")


def _record(name, size, sha256, rows, kind):
    return dict(file=name, bytes=size, sha256=sha256, rows=rows, kind=kind)


def _v2_config(c):
    """Validate a frozen v2 control row and return its parsed authorization config."""
    P.require(set(c) == V2_CONTROL_FIELDS and c["singleton"] == 1 and
              c["protocol"] in ALLOWED_PROTOCOLS and c["status"] in L.CLOSED and
              c["stopped"] is not None and isinstance(c["config_json"], str) and
              isinstance(c["config_sha256"], str), "CONTROL")
    P.require(P.digest(c["config_json"].encode("utf-8")) == c["config_sha256"], "CONFIG_TAMPER")
    try:
        cfg = BATCH.BatchConfig.from_dict(json.loads(c["config_json"]))
    except (ValueError, TypeError):
        raise P.Invalid("CONFIG_TAMPER") from None
    P.require(cfg.config_json == c["config_json"] and cfg.config_sha256 == c["config_sha256"]
              and cfg.protocol == c["protocol"]
              and cfg.batch_id == c["run"] and cfg.mode == c["mode"] and
              cfg.max_calls == c["max_calls"] and cfg.concurrency == c["concurrency"] and
              cfg.reserve_seconds == c["reserve_s"] and
              cfg.review_min_gap_s == c["review_min_gap_s"] and
              cfg.store_min_gap_s == c["store_min_gap_s"] and
              int(cfg.fetch_catalog) == c["fetch_catalog"] and
              int(cfg.include_anchors) == c["include_anchors"] and
              type(c["seq_width"]) is int and 4 <= c["seq_width"] <= 8, "CONFIG_TAMPER")
    P.require(type(c["window_s"]) in (int, float) and 0 < c["window_s"] <= cfg.window_seconds
              and c["window_s"] > cfg.reserve_seconds and
              c["deadline"] == c["started"] + c["window_s"], "CONFIG_TAMPER")
    if cfg.mode in PLAN_REQUIRED_MODES:
        P.require(cfg.plan_sha256 is not None, "PLAN_REQUIRED")
    if cfg.mode in ("sample", "catalog"):
        P.require(cfg.plan_sha256 is None, "PLAN_MISMATCH")
    return cfg


def scan_overlap(rows):
    """Exact sweep over attempt intervals ``[started, finished]``.

    An interval ends before another starts at the same instant. ``peak`` is the maximum
    number of simultaneous attempts, ``overlap_count`` the number of attempts that
    started while at least one other attempt was already in flight, ``overlap_seconds``
    the wall time with two or more attempts in flight and ``active_seconds`` the wall
    time with at least one attempt in flight.
    """
    moments = defaultdict(lambda: [0, 0])
    for row in rows:
        started, finished = row["started"], row["finished"]
        if finished <= started:
            continue  # a zero-length attempt never overlaps another one
        moments[started][0] += 1
        moments[finished][1] += 1
    active = peak = overlap_count = 0
    overlap_seconds = active_seconds = 0.0
    peak_at = None
    previous = None
    for moment in sorted(moments):
        starts, ends = moments[moment]
        if previous is not None and moment > previous:
            if active >= 1:
                active_seconds += moment - previous
            if active >= 2:
                overlap_seconds += moment - previous
        active -= ends
        before_starts = active
        active += starts
        if starts:
            if before_starts >= 1:
                overlap_count += starts
            elif starts >= 2:
                overlap_count += starts - 1
        if active > peak:
            peak = active
            peak_at = moment
        previous = moment
    return dict(peak=peak, overlap_count=overlap_count, overlap_seconds=overlap_seconds,
                active_seconds=active_seconds, peak_at=peak_at)


def _catalog_serial(rows):
    """True when catalog attempts never overlap each other or any other attempt."""
    moments = defaultdict(lambda: [0, 0, 0, 0])  # cat starts/ends, other starts/ends
    for row in rows:
        started, finished = row["started"], row["finished"]
        if finished <= started:
            continue
        base = 0 if row["stage"] == "catalog" else 2
        moments[started][base] += 1
        moments[finished][base + 1] += 1
    catalog = other = 0
    for moment in sorted(moments):
        cs, ce, os_, oe = moments[moment]
        catalog = catalog - ce + cs
        other = other - oe + os_
        if catalog > 1 or (catalog >= 1 and other >= 1):
            return False
    return True


def _check_v2_manifest(m, c, cfg):
    P.require(isinstance(m, dict) and set(m) == V2_MANIFEST_FIELDS, "VERSION")
    P.require(m["format"] == FORMAT_V2 and m["source"] == "Steam" and m["task"] == V2_TASK and
              m["protocol"] in ALLOWED_PROTOCOLS and m["protocol"] == c["protocol"] and
              m["batch_id"] == c["run"] and
              m["mode"] == c["mode"] and m["config_sha256"] == c["config_sha256"] and
              m["concurrency"] == c["concurrency"], "VERSION")
    P.require(type(m["shard_total"]) is int and m["shard_total"] >= 1 and
              type(m["shard_index"]) is int and 1 <= m["shard_index"] <= m["shard_total"] and
              isinstance(m["shard_id"], str) and SHARD_ID_RE.fullmatch(m["shard_id"]),
              "SHARD_INDEX")
    P.require(type(m["seed"]) is int and m["seed"] == L.SEED and
              type(m["planned_random"]) is int and m["planned_random"] == L.SAMPLE, "VERSION")
    P.require(isinstance(m["script_commit"], str) and
              re.fullmatch("[0-9a-f]{40}", m["script_commit"]), "SCRIPT_COMMIT")
    P.require(m["plan_sha256"] == cfg.plan_sha256 and
              (m["plan_sha256"] is None or
               (isinstance(m["plan_sha256"], str) and
                re.fullmatch("[0-9a-f]{64}", m["plan_sha256"]))), "PLAN_MISMATCH")
    P.require(type(m["uncompressed_bytes"]) is int and m["uncompressed_bytes"] >= 0,
              "SIZE_BOUND")


def _read_member(z, name, expected_bytes, expected_sha, cap=MAX_MEMBER_BYTES):
    """Read at most ``expected_bytes + 1`` decompressed bytes; never trust central sizes."""
    P.require(expected_bytes <= cap, "SIZE_BOUND")
    try:
        with z.open(name, "r") as stream:
            data = stream.read(expected_bytes + 1)
    except (zipfile.BadZipFile, RuntimeError, OSError, EOFError, ValueError):
        raise P.Invalid("MEMBER_HASH") from None
    P.require(len(data) == expected_bytes, "MEMBER_HASH")
    P.require(P.digest(data) == expected_sha, "MEMBER_HASH")
    return data


class BundleReader:
    """Verified v2 shard reader. Raw bodies are read from the zip on demand, one at a time."""

    def __init__(self, path, sha256, manifest, tables, catalog, records, auth_diag=None):
        self.path = Path(path)
        self.sha256 = sha256
        self.manifest = manifest
        self.protocol = manifest.get("protocol", PROTOCOL)
        self.auth_diag = auth_diag
        self.control = tables["control"][0]
        self.workers = tables["workers"]
        self.samples = tables["sample"]
        self.jobs = tables["jobs"]
        self.attempts = tables["attempts"]
        self.catalog = catalog
        self.records = records
        self.files = records
        self.batch_id = manifest["batch_id"]
        self.shard_id = manifest["shard_id"]
        self.shard_index = manifest["shard_index"]
        self.shard_total = manifest["shard_total"]
        self.mode = manifest["mode"]
        self.concurrency = manifest["concurrency"]
        self.script_commit = manifest["script_commit"]
        self.plan_sha256 = manifest["plan_sha256"]
        self._raw = {name: item for name, item in records.items()
                     if RAW_V2_RE.fullmatch(name)}
        self._zip = None  # F7a: one lazily opened read-only handle, reused for every read

    def _handle(self):
        if self._zip is None:
            try:
                self._zip = zipfile.ZipFile(self.path, "r")
            except (zipfile.BadZipFile, OSError):
                raise P.Invalid("ARCHIVE_FORMAT") from None
        return self._zip

    def close(self):
        """Release the shared read-only ZIP handle (if it was ever opened)."""
        handle, self._zip = self._zip, None
        if handle is not None:
            handle.close()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()
        return False

    def read_member(self, member):
        P.require(member in self.records, "ARCHIVE_PATH")
        item = self.records[member]
        return _read_member(self._handle(), member, item["bytes"], item["sha256"])

    @contextmanager
    def open_body(self, member):
        """Stream one raw member without holding it or any sibling in memory."""
        P.require(member in self._raw, "EVIDENCE_PATH")
        z = self._handle()
        try:
            stream = z.open(member, "r")
        except (zipfile.BadZipFile, RuntimeError, OSError, ValueError):
            raise P.Invalid("MEMBER_HASH") from None
        try:
            with stream:
                yield stream
        except (zipfile.BadZipFile, RuntimeError, OSError, EOFError):
            raise P.Invalid("MEMBER_HASH") from None

    def body(self, attempt):
        name = attempt["artifact"]
        P.require(isinstance(name, str) and name in self._raw, "EVIDENCE_PATH")
        data = self.read_member(name)
        P.require(len(data) == attempt["bytes"] and P.digest(data) == attempt["sha256"],
                  "EVIDENCE_HASH")
        return data

    def iter_bodies(self):
        for name in self._raw:
            yield name, self.read_member(name)


def _expected_tasks(tasks, force_full, target_stages=None):
    """Task set the ledger expansion rules require for one sampled AppID."""
    def read(stage, arg):
        job = tasks.get((stage, arg))
        if job is None or not job["result"]:
            return {}
        return json.loads(job["result"])
    expected = {("review", "all")}
    if force_full:
        if tasks.get(("review", "all"), {}).get("result") is not None:
            expected.update((("review", lang) for lang in P.LANGS[1:]))
            expected.add(("detail", "english"))
    else:
        counts = [read("review", lang).get("total_reviews") for lang in P.LANGS]
        if counts[0] is not None and counts[0] >= 100:
            expected.update((("review", lang) for lang in P.LANGS[1:]))
        if P.admission(*counts) in P.LANGS:
            expected.add(("detail", "english"))
    if read("detail", "english").get("gate") == "eligible" and L.allows_html(target_stages):
        expected.add(("html", "english"))
    return expected


def _validate_v2_workers(workers, attempts, control):
    P.require(bool(workers), "WORKER_TOTAL")
    prev = 0
    for index, w in enumerate(workers, 1):
        P.require(w["id"] == index and w["outcome"], "WORKER_ID")
        owned = [r for r in attempts if r["worker"] == index]
        end = prev + len(owned)
        P.require(w["start_used"] == prev and
                  [r["seq"] for r in owned] == list(range(prev + 1, end + 1)),
                  "WORKER_BOUNDARY")
        if w["outcome"] != "ABNORMAL":
            P.require(w["end_used"] == end and w["started"] <= w["ended"] and
                      all(w["started"] <= r["started"] <= r["finished"] <= w["ended"]
                          for r in owned), "WORKER_END")
        prev = end
    P.require(prev == len(attempts) and workers[-1]["outcome"] == control["status"],
              "WORKER_TOTAL")


def _check_plan_against_sample(plan_bytes, cfg, samples):
    """F8: a ``rv-steam-plan-1`` plan must be structurally valid for this batch and its
    items must be row-for-row equivalent to ``index/sample.jsonl`` on
    ``(cohort, ordinal, appid, force_full, target_stages)``. Legacy plan stubs that do
    not declare the plan schema keep their digest-only check."""
    try:
        document = P.parse_json(plan_bytes)
    except P.Invalid:
        raise P.Invalid("PLAN_MISMATCH") from None
    if not isinstance(document, dict) or document.get("schema") != PLAN.PLAN_SCHEMA:
        return
    from . import collect as C
    items = C.validate_plan(document, cfg)
    P.require(len(items) == len(samples), "PLAN_MISMATCH")

    def stages(value):
        if value is None:
            return None
        if not isinstance(value, list) or not all(type(t) is str for t in value):
            return False
        return tuple(value)

    expected = Counter()
    for item in items:
        planned = stages(item["target_stages"])
        if planned is False:
            raise P.Invalid("PLAN_MISMATCH")
        expected[(item["cohort"], item["ordinal"], item["appid"], item["force_full"],
                  planned)] += 1
    actual = Counter()
    for row in samples:
        stored = row["target_stages"]
        if stored is None:
            planned = None
        else:
            try:
                planned = stages(json.loads(stored))
            except (TypeError, ValueError):
                planned = False
        if planned is False:
            raise P.Invalid("PLAN_MISMATCH")
        actual[(row["cohort"], row["ordinal"], row["appid"], row["force_full"],
                planned)] += 1
    P.require(expected == actual, "PLAN_MISMATCH")


def _validate_v2_jobs(cfg, tables, attempts, c, catalog, state, plan_bytes, manifest):
    samples = tables["sample"]
    jobs = tables["jobs"]
    by_id = defaultdict(dict)
    for job in jobs:
        if job["stage"] == "catalog":
            P.require(job["cohort"] == "catalog", "JOB_REFERENCE")
        else:
            P.require(job["cohort"] != "catalog", "JOB_REFERENCE")
            by_id[job["cohort"], job["appid"]][job["stage"], job["arg"]] = job
    _validate_v2_workers(tables["workers"], attempts, c)
    mode = cfg.mode
    if cfg.plan_sha256 is not None:
        P.require(plan_bytes is not None and P.digest(plan_bytes) == cfg.plan_sha256,
                  "PLAN_MISMATCH")
        _check_plan_against_sample(plan_bytes, cfg, samples)
    else:
        P.require(plan_bytes is None, "PLAN_MISMATCH")
    orders = defaultdict(list)
    for row in samples:
        orders[row["cohort"]].append((row["ordinal"], row["appid"]))
    for cohort, pairs in orders.items():
        P.require([o for o, _ in pairs] == list(range(1, len(pairs) + 1)), "SAMPLE_DRAW")
    if mode == "sample":
        for row in samples:
            P.require(row["cohort"] in ("anchor_start", "random", "anchor_end") and
                      row["force_full"] == 0 and row["target_stages"] is None, "COHORT")
        closed = state == "closed"
        for cohort in ("anchor_start", "random", "anchor_end"):
            rows = [s for s in samples if s["cohort"] == cohort]
            if cohort == "anchor_start":
                expected = (list(L.ANCHORS) if closed and cfg.include_anchors and
                            cfg.fetch_catalog else [])
            elif cohort == "random":
                try:
                    expected = (random.Random(L.SEED).sample(list(catalog), L.SAMPLE)
                                if closed and cfg.fetch_catalog else [])
                except ValueError:
                    raise P.Invalid("SAMPLE_DRAW") from None
            else:
                expected = ([413150] if closed and cfg.include_anchors and cfg.fetch_catalog
                            else [])
            if not closed or (cohort == "anchor_end" and not rows and
                              c["status"] != "DONE"):
                expected = []
            P.require([(s["ordinal"], s["appid"]) for s in rows] ==
                      list(enumerate(expected, 1)), "SAMPLE_DRAW")
        P.require(set(by_id) == {(s["cohort"], s["appid"]) for s in samples}, "SAMPLE_JOBS")
        for row in samples:
            tasks = by_id[row["cohort"], row["appid"]]
            P.require(set(tasks) == _expected_tasks(tasks, force_full=False),
                      "MISSING_OR_EXTRA_JOB")
        return
    if mode == "catalog":
        # Plan-less 0-sample directory snapshot batch: catalog pages and tail only.
        P.require(not samples, "COHORT")
        P.require(not by_id and all(job["stage"] == "catalog" for job in jobs),
                  "MISSING_OR_EXTRA_JOB")
        return
    # shard / incremental / bench / retry_gap plans.
    P.require(mode not in PLAN_REQUIRED_MODES or cfg.plan_sha256 is not None, "PLAN_REQUIRED")
    P.require(all(row["cohort"] not in ("random", "anchor_start", "anchor_end")
                  and not row["cohort"].startswith("anchor_") for row in samples), "COHORT")
    if mode == "retry_gap":
        P.require(all(row["cohort"] == "retry_gap" for row in samples), "COHORT")
    tokens_by_row = {}
    for row in samples:
        cohort = row["cohort"]
        if cohort == "retry_gap":
            P.require(row["force_full"] == 0 and isinstance(row["target_stages"], str),
                      "TARGET_STAGES")
            try:
                tokens = json.loads(row["target_stages"])
            except ValueError:
                raise P.Invalid("TARGET_STAGES") from None
            P.require(isinstance(tokens, list) and bool(tokens) and
                      all(type(t) is str and t in L.TARGET_TOKENS for t in tokens) and
                      len(set(tokens)) == len(tokens), "TARGET_STAGES")
            if cfg.protocol == PROTOCOL_AUTH:
                P.require(tokens == ["html"], "TARGET_STAGES")
            tokens_by_row[row["cohort"], row["appid"]] = tokens
        elif cohort == "update":
            P.require(row["force_full"] == 1, "COHORT")
            if row["target_stages"] is not None:
                P.require(isinstance(row["target_stages"], str), "COHORT")
                try:
                    tokens = json.loads(row["target_stages"])
                except ValueError:
                    raise P.Invalid("COHORT") from None
                P.require(
                    isinstance(tokens, list) and
                    tuple(tokens) == L.UPDATE_SKIP_HTML_TARGETS and
                    row["target_stages"] == P.packed(tokens).decode("utf-8"),
                    "COHORT")
        else:
            P.require(row["force_full"] == 0 and row["target_stages"] is None, "COHORT")
    P.require(set(by_id) == {(s["cohort"], s["appid"]) for s in samples}, "SAMPLE_JOBS")
    for row in samples:
        key = (row["cohort"], row["appid"])
        tasks = by_id[key]
        if row["cohort"] == "retry_gap":
            expected = {L.TARGET_TOKENS[token] for token in tokens_by_row[key]}
            P.require(set(tasks) == expected, "TARGET_STAGES")
        else:
            P.require(set(tasks) == _expected_tasks(tasks, bool(row["force_full"]),
                                                    row["target_stages"]),
                      "MISSING_OR_EXTRA_JOB")


def validate_v2_attempts(tables, load, records, manifest, config, plan_bytes=None,
                         raw_names=None, auth_diag=None):
    """Verify v2 concurrency, block-drain, pacing and per-mode job invariants.

    ``load(name)`` must return one raw member's bytes (with its record digest already
    checked) so the caller can stream members one at a time. ``tables`` are the parsed
    index rows; nothing is retained between members except the small catalog map.
    """
    attempts = tables["attempts"]
    c, = tables["control"]
    cfg = config
    P.require(0 < len(attempts) <= c["max_calls"], "BUDGET")
    width = c["seq_width"]
    try:
        grant_from = datetime.fromisoformat(
            cfg.valid_from_utc.replace("Z", "+00:00")).timestamp()
        grant_until = datetime.fromisoformat(
            cfg.valid_until_utc.replace("Z", "+00:00")).timestamp()
    except (AttributeError, ValueError):
        raise P.Invalid("CONFIG_TAMPER") from None
    jobs = {j["id"]: j for j in tables["jobs"]}
    P.require(len(jobs) == len(tables["jobs"]), "DUPLICATE_JOB")
    job_keys = [(j["cohort"], j["appid"], j["stage"], j["arg"]) for j in tables["jobs"]]
    P.require(len(jobs) == len(set(job_keys)), "DUPLICATE_JOB")
    for seq, row in enumerate(attempts, 1):
        P.require(row["seq"] == seq and row["job"] in jobs, "ATTEMPT_SEQUENCE")
        started, finished = row["started"], row["finished"]
        P.require(type(started) in (int, float) and type(finished) in (int, float) and
                  started <= finished, "TIME_BUDGET")
        P.require(c["started"] <= started and finished <= c["deadline"], "TIME_BUDGET")
        P.require(grant_from <= started and finished <= grant_until, "GRANT_WINDOW")
    P.require(_catalog_serial(attempts), "CATALOG_PARALLEL")
    P.require(scan_overlap(attempts)["peak"] <= min(c["concurrency"], BATCH.HARD_CONCURRENCY),
              "CONCURRENCY_EXCEEDED")
    blocks = [row for row in attempts if L.is_block(cfg.protocol, row["http"], row["error"])]
    if blocks:
        block_finished = min(row["finished"] for row in blocks)
        P.require(all(row["started"] <= block_finished for row in attempts),
                  "REQUEST_AFTER_BLOCK")
    lanes = defaultdict(list)
    for row in attempts:
        if row["stage"] == "catalog":
            gap, lane = L.CATALOG_GAP, "catalog"
        elif row["stage"] == "review":
            gap, lane = float(c["review_min_gap_s"]), "review"
        else:
            gap, lane = float(c["store_min_gap_s"]), "store"
        P.require(row["gap"] == gap, "PACING")
        lanes[lane].append(row)
    lane_gaps = {"catalog": L.CATALOG_GAP, "review": float(c["review_min_gap_s"]),
                 "store": float(c["store_min_gap_s"])}
    for lane, rows in lanes.items():
        ordered = sorted(rows, key=lambda r: (r["started"], r["seq"]))
        for before, after in zip(ordered, ordered[1:]):
            P.require(after["started"] - before["started"] + .001 >= lane_gaps[lane],
                      "PACING")
    if raw_names is None:
        raw_names = {name for name in records if RAW_V2_RE.fullmatch(name)}
    groups = defaultdict(list)
    found = set()
    catalog = {}
    cursor = 0
    state = "page" if cfg.fetch_catalog else "closed"
    for seq, row in enumerate(attempts, 1):
        stage, appid, arg = row["stage"], row["appid"], row["arg"]
        job = jobs[row["job"]]
        P.require(all(job[k] == row[k] for k in ("cohort", "appid", "stage", "arg")),
                  "JOB_REFERENCE")
        if cfg.protocol == PROTOCOL_AUTH:
            P.require(stage == "html" and arg == "english", "TARGET_STAGES")
        P.require(row["request"] == source_spec(job), "PARAMETERS")
        group = groups[row["job"]]
        P.require(row["try_no"] == len(group) + 1 <= 2, "RETRY_COUNT")
        if group:
            delay = max(30, group[0]["retry_after"] or 0)
            P.require(group[0]["error"] and row["started"] >= group[0]["finished"] + delay,
                      "RETRY_DELAY")
        group.append(row)
        if row["error"]:
            P.require(not any(row[k] is not None for k in ("artifact", "bytes", "sha256")),
                      "ERROR_HAS_DATA")
            continue
        name = row["artifact"]
        P.require(row["http"] == 200 and isinstance(name, str) and name in records and
                  isinstance(name, str) and RAW_V2_RE.fullmatch(name), "EVIDENCE_PATH")
        P.require(name == f"raw/{seq:0{width}d}.body", "EVIDENCE_PATH")
        found.add(name)
        data = load(name)
        item = records[name]
        P.require(row["bytes"] == len(data) and row["sha256"] == P.digest(data) and
                  item["bytes"] == len(data) and item["sha256"] == P.digest(data),
                  "EVIDENCE_HASH")
        P.require(isinstance(row["wire_bytes"], int) and row["wire_bytes"] > 0 and
                  isinstance(row["wire_sha"], str) and
                  re.fullmatch("[0-9a-f]{64}", row["wire_sha"]), "WIRE_METADATA")
        if stage != "review" and not (cfg.protocol == PROTOCOL_AUTH and stage == "html"):
            # b0.2 html stores html_tags_only projection bytes rather than raw
            # HTML; wire_bytes/wire_sha above still pin the source response.
            P.require(row["wire_sha"] == row["sha256"] and row["wire_bytes"] == len(data),
                      "RAW_WIRE")
        result, normalized = P.decode(stage, appid, arg, data, row["finished"],
                                      protocol=cfg.protocol)
        P.require(data == normalized and P.packed(result).decode() == job["result"],
                  "REPARSE")
        expected_kind = _raw_kind(cfg.protocol, stage)
        P.require(item["kind"] == expected_kind and
                  item["rows"] == (result["n"] if stage == "catalog" else 1), "RAW_ROWS")
        if stage == "catalog":
            P.require(row["cohort"] == "catalog" and state != "closed" and
                      appid == cursor and arg == state, "CATALOG_LINK")
            if arg == "tail":
                state = "closed"
            else:
                items, more = P.catalog_page(data, cursor, arg)
                for ordinal, entry in enumerate(items, 1):
                    catalog[entry["appid"]] = dict(
                        **{key: entry.get(key) for key in CATALOG_FIELDS},
                        seq=seq, position=ordinal)
                cursor = items[-1]["appid"]
                state = "page" if more else "tail"
        data = None
    P.require(found == raw_names, "RAW_SET")
    for key, job in jobs.items():
        history = groups.get(key, [])
        if not history:
            status = "queued"
        elif not history[-1]["error"]:
            status = "ok"
        elif len(history) == 2:
            status = "failed"
        elif job["stage"] != "catalog" and history[-1]["error"] in L.item_errors_for(cfg.protocol):
            # F6b: new ledgers make a single-item anomaly terminal on its first attempt
            # ("failed"). Older steam-batch-evidence-2 archives (format unchanged: B5
            # c2/c4, B6-C) kept the same try_no=1 record in "wait"; accept both here.
            # The DONE-no-wait check and the exact pending count below are unchanged.
            status = job["state"] if job["state"] in ("failed", "wait") else "failed"
        else:
            status = "wait"
        P.require(job["state"] == status, "JOB_STATE")
        if status != "ok":
            P.require(job["result"] is None, "FAILED_AS_GOOD")
    if c["status"] == "DONE":
        P.require(state == "closed" and all(j["state"] in ("ok", "failed")
                                            for j in jobs.values()), "EARLY_DONE")
    P.require(c["pending"] == sum(1 for j in jobs.values()
                                  if j["state"] in ("queued", "wait")), "PENDING_COUNT")
    if cfg.protocol == PROTOCOL_AUTH:
        P.require(isinstance(auth_diag, list), "AUTH_DIAG")
        by_seq = {}
        for d in auth_diag:
            L.validate_auth_diag(d)
            P.require(d["seq"] not in by_seq, "AUTH_DIAG")
            by_seq[d["seq"]] = d
        P.require(len(by_seq) == len(attempts), "AUTH_DIAG")
        for row in attempts:
            d = by_seq.get(row["seq"])
            P.require(d is not None and d["appid"] == row["appid"] and
                      d["http"] == row["http"] and d["error"] == row["error"] and
                      d["wire_bytes"] == row["wire_bytes"] and
                      d["wire_sha"] == row["wire_sha"], "AUTH_DIAG")
            if d["tag_count"] is not None:
                P.require(row["stage"] == "html" and not row["error"] and
                          json.loads(jobs[row["job"]]["result"]).get("tags") ==
                          d["tag_count"], "AUTH_DIAG")
    else:
        P.require(auth_diag is None, "AUTH_DIAG")
    _validate_v2_jobs(cfg, tables, attempts, c, catalog, state, plan_bytes, manifest)
    return catalog


def verify_bundle(path, expected_digest=None, *, limit=None):
    """Stream-verify one format-v2 shard and return a lazy ``BundleReader``.

    Members are read one at a time; raw bodies are never accumulated in a dictionary.
    ``limit`` optionally lowers the per-shard uncompressed ceiling for this check.
    """
    if limit is not None:
        P.require(type(limit) is int and 0 < limit <= HARD_SHARD_LIMIT, "SHARD_LIMIT")
    effective_limit = HARD_SHARD_LIMIT if limit is None else limit
    path = Path(path)
    actual = file_sha(path)
    if expected_digest is not None:
        P.require(actual == expected_digest, "ARCHIVE_HASH")
    try:
        z = zipfile.ZipFile(path, "r")
    except (zipfile.BadZipFile, OSError):
        raise P.Invalid("ARCHIVE_FORMAT") from None
    with z:
        infos = z.infolist()
        names = [info.filename for info in infos]
        P.require(len(names) == len(set(names)), "DUPLICATE_MEMBER")
        P.require(len(names) <= BATCH.HARD_MAX_CALLS + len(INDEX) +
                  (3 if AUTH_DIAG_MEMBER in names else 2), "DUPLICATE_MEMBER")
        P.require("manifest.json" in names, "ARCHIVE_LIST")
        P.require(all(info.file_size <= MAX_MEMBER_BYTES for info in infos), "SIZE_BOUND")
        try:
            manifest_raw = z.read("manifest.json")
        except (zipfile.BadZipFile, OSError, RuntimeError, ValueError):
            raise P.Invalid("ARCHIVE_FORMAT") from None
        m = P.parse_json(manifest_raw)
        P.require(isinstance(m, dict) and set(m) == V2_MANIFEST_FIELDS and
                  m.get("format") == FORMAT_V2 and
                  m.get("protocol") in ALLOWED_PROTOCOLS, "VERSION")
        listing = m["files"]
        P.require(isinstance(listing, list), "ARCHIVE_LIST")
        records = {}
        for item in listing:
            P.require(isinstance(item, dict) and
                      set(item) == {"file", "bytes", "sha256", "rows", "kind"} and
                      isinstance(item["file"], str) and item["file"] not in records and
                      type(item["bytes"]) is int and 0 <= item["bytes"] <= MAX_MEMBER_BYTES
                      and isinstance(item["sha256"], str) and
                      re.fullmatch("[0-9a-f]{64}", item["sha256"]) and
                      type(item["rows"]) is int and item["rows"] >= 0 and
                      isinstance(item["kind"], str), "ARCHIVE_LIST")
            records[item["file"]] = item
        P.require("manifest.json" not in records and
                  set(names) == set(records) | {"manifest.json"}, "ARCHIVE_LIST")
        total = sum(item["bytes"] for item in records.values())
        P.require(total <= HARD_SHARD_LIMIT, "SIZE_BOUND")
        P.require(total <= effective_limit, "SHARD_OVERFLOW")
        P.require(type(m["uncompressed_bytes"]) is int and
                  m["uncompressed_bytes"] == total, "UNCOMPRESSED_MISMATCH")
        for name, item in records.items():
            if name == "plan.json":
                P.require(item["kind"] == "plan" and item["rows"] == 1, "PLAN_MISMATCH")
            elif name in INDEX_V2_NAMES:
                P.require(item["kind"] == "index", "ARCHIVE_LIST")
            elif name == AUTH_DIAG_MEMBER:
                P.require(item["kind"] == "auth_diag" and
                          m.get("protocol") == PROTOCOL_AUTH, "ARCHIVE_PATH")
            else:
                P.require(RAW_V2_RE.fullmatch(name) and
                          item["kind"] in ("catalog", "review_counts_only", "detail",
                                           "html", "html_tags_only") and
                          (item["kind"] != "html_tags_only" or
                           m.get("protocol") == PROTOCOL_AUTH), "ARCHIVE_PATH")
        P.require({name for name in records if name in INDEX_V2_NAMES} == INDEX_V2_NAMES,
                  "MISSING_INDEX")
        P.require((AUTH_DIAG_MEMBER in records) ==
                  (m.get("protocol") == PROTOCOL_AUTH), "AUTH_DIAG")
        P.require(("plan.json" in records) == (m["plan_sha256"] is not None),
                  "PLAN_MISMATCH")
        if "plan.json" in records:
            P.require(records["plan.json"]["sha256"] == m["plan_sha256"], "PLAN_MISMATCH")
        tables = {}
        plan_bytes = None
        auth_diag_rows = None
        for name, item in records.items():
            if name in INDEX_V2_NAMES:
                data = _read_member(z, name, item["bytes"], item["sha256"])
                try:
                    rows = [P.parse_json(line) for line in data.splitlines()]
                except P.Invalid:
                    raise
                P.require(item["rows"] == len(rows), "INDEX_ROWS")
                tables[Path(name).stem] = rows
            elif name == AUTH_DIAG_MEMBER:
                data = _read_member(z, name, item["bytes"], item["sha256"])
                rows = [P.parse_json(line) for line in data.splitlines()]
                P.require(item["rows"] == len(rows), "INDEX_ROWS")
                auth_diag_rows = rows
            elif name == "plan.json":
                data = _read_member(z, name, item["bytes"], item["sha256"])
                try:
                    parsed = P.parse_json(data)
                except P.Invalid:
                    raise P.Invalid("PLAN_MISMATCH") from None
                P.require(P.packed(parsed) == data, "PLAN_MISMATCH")
                plan_bytes = data
        P.require(set(tables) == set(INDEX) and len(tables["control"]) == 1,
                  "MISSING_INDEX")
        c, = tables["control"]
        cfg = _v2_config(c)
        _check_v2_manifest(m, c, cfg)
        P.require(m["period"] == [P.iso(c["started"]), P.iso(c["stopped"])], "TIME_RANGE")
        try:
            generated = datetime.fromisoformat(m["generated_at"])
        except (TypeError, ValueError):
            raise P.Invalid("TIME_RANGE") from None
        P.require(generated >= datetime.fromisoformat(m["period"][1]) and
                  isinstance(m["ledger_sha256"], str) and
                  re.fullmatch("[0-9a-f]{64}", m["ledger_sha256"]) and
                  m["parameters"] == "index/attempts.jsonl", "TIME_RANGE")
        raw_names = {name for name in records if RAW_V2_RE.fullmatch(name)}

        def load(name):
            item = records[name]
            return _read_member(z, name, item["bytes"], item["sha256"])

        catalog = validate_v2_attempts(tables, load, records, m, cfg, plan_bytes, raw_names,
                                       auth_diag=auth_diag_rows)
        return BundleReader(path, actual, m, tables, catalog, records,
                            auth_diag=auth_diag_rows)


def _index_file_name(target, index_path):
    target = Path(target).resolve()
    try:
        return target.relative_to(Path(index_path).resolve().parent).as_posix()
    except ValueError:
        return target.as_posix()


def _read_index(index_path):
    path = Path(index_path)
    P.require(path.is_file(), "SHARD_INDEX")
    data = path.read_bytes()
    P.require(not data or data.endswith(b"\n"), "SHARD_INDEX")
    entries = []
    for line in data.splitlines():
        P.require(bool(line), "SHARD_INDEX")
        try:
            entry = P.parse_json(line)
        except P.Invalid:
            raise P.Invalid("SHARD_INDEX") from None
        P.require(isinstance(entry, dict) and set(entry) == INDEX_ENTRY_FIELDS,
                  "SHARD_INDEX")
        P.require(type(entry["shard_index"]) is int and type(entry["shard_total"]) is int and
                  entry["shard_total"] >= 1 and 1 <= entry["shard_index"] <= entry["shard_total"]
                  and isinstance(entry["shard_id"], str) and
                  SHARD_ID_RE.fullmatch(entry["shard_id"]) and
                  isinstance(entry["batch_id"], str) and bool(entry["batch_id"]) and
                  isinstance(entry["sha256"], str) and
                  re.fullmatch("[0-9a-f]{64}", entry["sha256"]) and
                  type(entry["bytes"]) is int and entry["bytes"] >= 0 and
                  type(entry["uncompressed_bytes"]) is int and
                  entry["uncompressed_bytes"] >= 0 and
                  entry["mode"] in BATCH.MODES and
                  entry["concurrency"] in BATCH.CONCURRENCIES and
                  isinstance(entry["config_sha256"], str) and
                  re.fullmatch("[0-9a-f]{64}", entry["config_sha256"]) and
                  isinstance(entry["script_commit"], str) and
                  re.fullmatch("[0-9a-f]{40}", entry["script_commit"]) and
                  (entry["plan_sha256"] is None or
                   (isinstance(entry["plan_sha256"], str) and
                    re.fullmatch("[0-9a-f]{64}", entry["plan_sha256"]))) and
                  isinstance(entry["file"], str) and bool(entry["file"]) and
                  isinstance(entry["sealed_at"], str), "SHARD_INDEX")
        entries.append(entry)
    return entries


def _index_meta(entries):
    """Cross-shard consistency: one batch, consistent metadata, unique shard identity."""
    P.require(bool(entries), "SHARD_INDEX")
    meta = None
    seen_ids, seen_indices = set(), set()
    for entry in entries:
        current = (entry["batch_id"], entry["mode"], entry["config_sha256"],
                   entry["concurrency"], entry["script_commit"], entry["plan_sha256"],
                   entry["shard_total"])
        if meta is None:
            meta = current
        else:
            P.require(current == meta, "BATCH_CONFLICT")
        if entry["shard_id"] in seen_ids:
            raise P.Invalid("SHARD_CONFLICT")
        if entry["shard_index"] in seen_indices:
            # Same batch/shard position with a second listing (different content or digest).
            raise P.Invalid("BATCH_CONFLICT")
        seen_ids.add(entry["shard_id"])
        seen_indices.add(entry["shard_index"])
    return dict(batch_id=meta[0], mode=meta[1], config_sha256=meta[2], concurrency=meta[3],
                script_commit=meta[4], plan_sha256=meta[5], shard_total=meta[6])


class ShardSet:
    """Verified multi-shard batch: one validated ``BundleReader`` per shard, in order."""

    def __init__(self, batch_id, index_path, index_sha256, shards):
        self.batch_id = batch_id
        self.index_path = Path(index_path)
        self.index_sha256 = index_sha256
        self.shards = shards

    def __len__(self):
        return len(self.shards)

    def close(self):
        for reader in self.shards:
            reader.close()


def verify_shards(index_path, *, base_dir=None, limit=None):
    """Verify an append-only shard index and every shard it lists, in index order."""
    index_path = Path(index_path)
    entries = _read_index(index_path)
    meta = _index_meta(entries)
    P.require(len(entries) == meta["shard_total"], "SHARD_MISSING")
    P.require(sorted(e["shard_index"] for e in entries) ==
              list(range(1, meta["shard_total"] + 1)), "SHARD_MISSING")
    base = index_path.parent if base_dir is None else Path(base_dir)
    shards = []
    for entry in sorted(entries, key=lambda item: item["shard_index"]):
        path = Path(entry["file"])
        if not path.is_absolute():
            path = base / path
        P.require(path.is_file(), "SHARD_MISSING")
        actual = file_sha(path)
        P.require(actual == entry["sha256"], "ARCHIVE_HASH")
        reader = verify_bundle(path, actual, limit=limit)
        m = reader.manifest
        P.require(m["batch_id"] == entry["batch_id"] and m["shard_id"] == entry["shard_id"] and
                  m["shard_index"] == entry["shard_index"] and
                  m["shard_total"] == entry["shard_total"], "SHARD_INDEX")
        P.require(m["mode"] == entry["mode"] and
                  m["config_sha256"] == entry["config_sha256"] and
                  m["concurrency"] == entry["concurrency"] and
                  m["script_commit"] == entry["script_commit"] and
                  m["plan_sha256"] == entry["plan_sha256"] and
                  m["uncompressed_bytes"] == entry["uncompressed_bytes"], "BATCH_CONFLICT")
        reader.entry = entry
        shards.append(reader)
    return ShardSet(meta["batch_id"], index_path, file_sha(index_path), shards)


SIDECAR_RE = re.compile(r"([0-9a-f]{64})  ([^\r\n\x00]+)")


def sidecar_bytes(sha256, name):
    """Detached digest sidecar written next to a sealed shard (S5-06 convention).

    Exactly ``<64 lowercase hex sha256>`` + two spaces + the complete archive file
    name + ``\\n``. Spaces inside the file name are kept verbatim; the reader resolves
    the sidecar against ``Path.name`` of the archive it sits beside.
    """
    return f"{sha256}  {name}\n".encode("utf-8")


def parse_sidecar(data):
    """Parse a detached digest sidecar written by :func:`sidecar_bytes`.

    Returns ``(sha256, file_name)``. One optional trailing LF is accepted; the digest
    must be 64 lowercase hex digits followed by exactly two spaces and a non-empty
    file name that may contain internal spaces. Non-UTF-8 bytes, CR/LF/NUL inside the
    name or any other layout raises ``DETACHED_HASH``.
    """
    P.require(isinstance(data, (bytes, bytearray)), "DETACHED_HASH")
    try:
        text = bytes(data).decode("utf-8")
    except UnicodeDecodeError:
        raise P.Invalid("DETACHED_HASH") from None
    if text.endswith("\n"):
        text = text[:-1]
    match = SIDECAR_RE.fullmatch(text)
    P.require(match is not None, "DETACHED_HASH")
    return match.group(1), match.group(2)


def _append_index(index_path, entry):
    path = Path(index_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("ab") as stream:
        stream.write(P.packed(entry) + b"\n")
        stream.flush()
        os.fsync(stream.fileno())


def seal_shard(folder, target, *, script_commit, shard_id=None, shard_index=1,
               shard_total=1, shard_limit=SHARD_LIMIT, index_path=None):
    """Stream one v2 ledger into a write-once shard archive and append its index entry.

    Raw bodies are read chunk by chunk from disk into a temporary ``.zip.part``; member
    SHA-256 and uncompressed bytes are accumulated as they stream. Exceeding
    ``shard_limit`` (default 512 MiB, hard ceiling 1 GiB) raises ``SHARD_OVERFLOW`` and
    removes the partial file. Existing targets, digests or index entries are never
    replaced. ``script_commit`` is the caller's real Git HEAD for this batch.
    """
    folder, target = Path(folder), Path(target)
    P.require(isinstance(script_commit, str) and re.fullmatch("[0-9a-f]{40}", script_commit),
              "SCRIPT_COMMIT")
    P.require(type(shard_limit) is int and 0 < shard_limit <= HARD_SHARD_LIMIT, "SHARD_LIMIT")
    P.require(type(shard_index) is int and type(shard_total) is int and shard_total >= 1 and
              1 <= shard_index <= shard_total, "SHARD_INDEX")
    db = L.connect(folder, readonly=True)
    try:
        db.execute("BEGIN")
        P.require(db.execute("PRAGMA integrity_check").fetchone()[0] == "ok",
                  "LEDGER_INTEGRITY")
        P.require(not db.execute("PRAGMA foreign_key_check").fetchall(), "LEDGER_FK")
        P.require(L.is_v2(db), "LEDGER_VERSION")
        c = dict(L.head(db))
        cfg = _v2_config(c)
        P.require(c["status"] in L.CLOSED and c["stopped"] is not None, "RUN_OPEN")
        tables = get_inventory(db)
        P.require(L.used(db) == len(tables["attempts"]), "ATTEMPT_JOINS")
        P.require(len(tables["control"]) == 1, "CONTROL")
    finally:
        db.close()
    width = c["seq_width"]
    batch_id = c["run"]
    if shard_id is None:
        shard_id = batch_id if shard_total == 1 else f"{batch_id}-{shard_index:04d}"
    P.require(isinstance(shard_id, str) and SHARD_ID_RE.fullmatch(shard_id), "SHARD_ID")
    plan_bytes = None
    if cfg.plan_sha256 is not None:
        # F8: the write-once copy inside the ledger folder is authoritative; the external
        # cfg.plan_path is only a legacy fallback for ledgers created before plan.json.
        embedded = folder / L.PLAN_FILE
        if embedded.is_file():
            plan_path = embedded
        else:
            plan_path = Path(cfg.plan_path)
            if not plan_path.is_absolute():
                candidates = [L.BASE / plan_path, folder.parent / plan_path]
                plan_path = next((p for p in candidates if p.is_file()), candidates[0])
        P.require(plan_path.is_file(), "PLAN_MISMATCH")
        plan_bytes = plan_path.read_bytes()
        P.require(P.digest(plan_bytes) == cfg.plan_sha256, "PLAN_MISMATCH")
        try:
            parsed_plan = P.parse_json(plan_bytes)
        except P.Invalid:
            raise P.Invalid("PLAN_MISMATCH") from None
        P.require(P.packed(parsed_plan) == plan_bytes, "PLAN_MISMATCH")
    jobs_by_id = {j["id"]: j for j in tables["jobs"]}
    attempts_rows = tables["attempts"]
    events_dir, raw_dir = folder / "events", folder / "raw"
    expected_events, success_rows = set(), []
    for row in attempts_rows:
        P.require(row["finished"] is not None, "INCOMPLETE_ATTEMPT")
        seq = row["seq"]
        event_path = events_dir / f"{seq:0{width}d}.json"
        expected_events.add(event_path.name)
        try:
            ev = json.loads(event_path.read_bytes())
        except (OSError, ValueError):
            raise P.Invalid("LEDGER_EVENT") from None
        P.require(all(row[key] == value for key, value in ev.items() if key != "result"),
                  "LEDGER_EVENT")
        if row["error"] is None:
            job = jobs_by_id.get(row["job"])
            P.require(job is not None and row["job"] in jobs_by_id and
                      json.loads(job["result"]) == ev["result"], "LEDGER_JOB")
            P.require(row["artifact"] == f"raw/{seq:0{width}d}.body", "BODY_PATH")
            success_rows.append(row)
        row["request"] = source_spec(row)
    P.require({p.name for p in events_dir.iterdir()} == expected_events, "EXTRA_EVENT")
    P.require({f"raw/{p.name}" for p in raw_dir.iterdir()} ==
              {row["artifact"] for row in success_rows}, "EXTRA_RAW")
    target.parent.mkdir(parents=True, exist_ok=True)
    detached = target.with_name(target.name + ".sha256")
    index_path = Path(index_path) if index_path is not None else (
        target.parent / f"{batch_id}.shards.jsonl")
    staging = target.with_suffix(".zip.part")
    P.require(not target.exists() and not detached.exists() and not staging.exists(),
              "ALREADY_SEALED")
    existing = _read_index(index_path) if index_path.exists() else []
    if existing:
        meta = _index_meta(existing)
        P.require((meta["batch_id"], meta["mode"], meta["config_sha256"],
                   meta["concurrency"], meta["script_commit"], meta["plan_sha256"],
                   meta["shard_total"]) ==
                  (batch_id, c["mode"], c["config_sha256"], c["concurrency"], script_commit,
                   cfg.plan_sha256, shard_total), "BATCH_CONFLICT")
        P.require(shard_id not in {e["shard_id"] for e in existing}, "SHARD_CONFLICT")
        P.require(shard_index not in {e["shard_index"] for e in existing}, "BATCH_CONFLICT")
        P.require(len(existing) < shard_total, "SHARD_CONFLICT")
    stamp = time.localtime()[:6]
    records, uncompressed = [], 0
    try:
        with zipfile.ZipFile(staging, "x", zipfile.ZIP_DEFLATED, compresslevel=6) as z:
            for row in success_rows:
                name, expected_bytes = row["artifact"], row["bytes"]
                P.require(type(expected_bytes) is int and 0 <= expected_bytes <=
                          MAX_MEMBER_BYTES, "SIZE_BOUND")
                P.require(uncompressed + expected_bytes <= shard_limit, "SHARD_OVERFLOW")
                info = zipfile.ZipInfo(name, stamp)
                info.compress_type = zipfile.ZIP_DEFLATED
                info.external_attr = 0o600 << 16
                hasher, count = hashlib.sha256(), 0
                with (folder / name).open("rb") as src, z.open(info, "w") as dst:
                    while True:
                        chunk = src.read(STREAM_CHUNK)
                        if not chunk:
                            break
                        count += len(chunk)
                        P.require(count <= expected_bytes, "EVIDENCE_HASH")
                        P.require(uncompressed + count <= shard_limit, "SHARD_OVERFLOW")
                        hasher.update(chunk)
                        dst.write(chunk)
                sha = hasher.hexdigest()
                P.require(count == expected_bytes and sha == row["sha256"], "EVIDENCE_HASH")
                uncompressed += count
                result = json.loads(jobs_by_id[row["job"]]["result"])
                records.append(_record(name, count, sha,
                                       result["n"] if row["stage"] == "catalog" else 1,
                                       _raw_kind(c["protocol"], row["stage"])))
            for table in INDEX:
                name = f"index/{table}.jsonl"
                data = _jsonl(tables[table])
                P.require(uncompressed + len(data) <= shard_limit, "SHARD_OVERFLOW")
                uncompressed += len(data)
                info = zipfile.ZipInfo(name, stamp)
                info.compress_type = zipfile.ZIP_DEFLATED
                info.external_attr = 0o600 << 16
                z.writestr(info, data)
                records.append(_record(name, len(data), P.digest(data), len(tables[table]),
                                       "index"))
            if plan_bytes is not None:
                P.require(uncompressed + len(plan_bytes) <= shard_limit, "SHARD_OVERFLOW")
                uncompressed += len(plan_bytes)
                info = zipfile.ZipInfo("plan.json", stamp)
                info.compress_type = zipfile.ZIP_DEFLATED
                info.external_attr = 0o600 << 16
                z.writestr(info, plan_bytes)
                records.append(_record("plan.json", len(plan_bytes), P.digest(plan_bytes), 1,
                                       "plan"))
            if c["protocol"] == PROTOCOL_AUTH:
                diag_dir = folder / "diag"
                P.require(diag_dir.is_dir() and not diag_dir.is_symlink(), "AUTH_DIAG")
                expected_diag_names = {f"{r['seq']:0{width}d}.json" for r in attempts_rows}
                P.require({p.name for p in diag_dir.iterdir()} == expected_diag_names,
                          "AUTH_DIAG")
                diag_rows = []
                for row in attempts_rows:
                    dpath = diag_dir / f"{row['seq']:0{width}d}.json"
                    try:
                        d = json.loads(dpath.read_bytes())
                    except (OSError, ValueError):
                        raise P.Invalid("AUTH_DIAG") from None
                    L.validate_auth_diag(d)
                    P.require(d["appid"] == row["appid"] and
                              d["http"] == row["http"] and
                              d["error"] == row["error"] and
                              d["wire_bytes"] == row["wire_bytes"] and
                              d["wire_sha"] == row["wire_sha"], "AUTH_DIAG")
                    diag_rows.append(d)
                diag_data = _jsonl(diag_rows)
                P.require(uncompressed + len(diag_data) <= shard_limit, "SHARD_OVERFLOW")
                uncompressed += len(diag_data)
                info = zipfile.ZipInfo(AUTH_DIAG_MEMBER, stamp)
                info.compress_type = zipfile.ZIP_DEFLATED
                info.external_attr = 0o600 << 16
                z.writestr(info, diag_data)
                records.append(_record(AUTH_DIAG_MEMBER, len(diag_data),
                                       P.digest(diag_data), len(diag_rows), "auth_diag"))
            metadata = dict(
                format=FORMAT_V2, source="Steam", task=V2_TASK, batch_id=batch_id,
                shard_id=shard_id, shard_index=shard_index, shard_total=shard_total,
                mode=c["mode"], protocol=c["protocol"], config_sha256=c["config_sha256"],
                concurrency=c["concurrency"], script_commit=script_commit,
                plan_sha256=cfg.plan_sha256, seed=L.SEED, planned_random=L.SAMPLE,
                uncompressed_bytes=uncompressed,
                generated_at=P.iso(max(time.time(), c["stopped"])),
                ledger_sha256=file_sha(folder / "ledger.sqlite"),
                period=[P.iso(c["started"]), P.iso(c["stopped"])],
                parameters="index/attempts.jsonl", files=records)
            info = zipfile.ZipInfo("manifest.json", stamp)
            info.compress_type = zipfile.ZIP_DEFLATED
            info.external_attr = 0o600 << 16
            z.writestr(info, P.packed(metadata))
        sha = file_sha(staging)
        reader = verify_bundle(staging, sha, limit=shard_limit)
        staging.rename(target)
        reader.path = target
        L.persist(detached, sidecar_bytes(sha, target.name))
        for path in (target, detached):
            path.chmod(stat.S_IREAD)
        _append_index(index_path, dict(
            file=_index_file_name(target, index_path), sha256=sha,
            bytes=target.stat().st_size, batch_id=batch_id, shard_id=shard_id,
            shard_index=shard_index, shard_total=shard_total, mode=c["mode"],
            config_sha256=c["config_sha256"], concurrency=c["concurrency"],
            script_commit=script_commit, plan_sha256=cfg.plan_sha256,
            uncompressed_bytes=uncompressed,
            sealed_at=P.iso(max(time.time(), c["stopped"]))))
        return reader
    except BaseException:
        try:
            if staging.exists():
                staging.unlink()
        except OSError:
            pass
        raise
