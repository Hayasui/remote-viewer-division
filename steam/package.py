"""Write-once local evidence archive. Never contacts a service or opens a credential."""
from __future__ import annotations

import json
import random
import time
import re
import stat
import zipfile
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

from . import PROTOCOL, RUN, SCHEMA
from . import ledger as L
from . import protocol as P

ARCHIVE = L.BASE / "归档" / RUN
BUNDLE = ARCHIVE / f"{RUN}.zip"
DIGEST = ARCHIVE / "SHA256.txt"
SOURCE_COMMIT = "601740405244bdfc9ab1a91a18e3e0de84b5f8e0"
FORMAT = "steam-local-evidence-1"
INDEX = ("control", "workers", "sample", "jobs", "attempts")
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
