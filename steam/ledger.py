"""One fixed, durable request budget and a stage queue shared across processes.

Two on-disk layouts are supported:

* legacy S1-local ledger (no ``config_json`` column, 4-digit artifact names, hard
  ``CHECK(seq BETWEEN 1 AND 2000)``): kept byte-for-byte compatible for the existing
  local sample, ``package.py``/``report.py``/``export.py``/``verify.py`` and old tests;
* production batch ledger (``config_json`` column): configuration frozen in ``control``,
  ``CHECK(seq >= 1)`` with the ceiling enforced by the config, indexed point-query
  scheduler (``pending_bucket`` + ``lane_state``), 6-digit sequence file names and up to
  ``control.concurrency`` (1/2/4) unfinished attempts during crash recovery.
"""
from __future__ import annotations

import json
import math
import os
import random
import shutil
import sqlite3
import time
from contextlib import contextmanager
from pathlib import Path

from . import PROTOCOL, PROTOCOL_AUTH, ALLOWED_PROTOCOLS, RUN
from .batch import SEQ_WIDTH
from .protocol import Invalid, LANGS, admission, catalog_page, digest, packed, require

BASE = Path(__file__).resolve().parents[1]
AREA = BASE / "_scratch" / RUN
SAMPLE = 1000
SEED = 20261222
ANCHORS = (413150, 463220, 2174510)
MAX_CALLS = 2000
WINDOW = 3600
RESERVE = 40
INTERRUPT_AT = 100
# F10.4: production (v2) ledgers tolerate small NTP wall-clock step-backs of up to this
# many seconds; S5-01: the effective remaining time is always
# min(deadline - wall, window_s - (mono - mono0)) so the absolute authorization deadline
# still caps the monotonic window. Only a significant rollback (wall earlier than
# last_wall by more than this tolerance) closes the batch as CLOCK.
# Legacy S1-local ledgers keep their original 1 ms tolerance unchanged.
CLOCK_TOLERANCE = 5.0
# S5-04: an in-flight v2 attempt whose completion wall clock reads earlier than its own
# reserved start is never stored as normal success evidence; it is settled as a
# zero-length abnormal error record and the batch halts as CLOCK.
CLOCK_INVERSION = "CLOCK_INVERSION"
CLOSED = ("DONE", "TIME", "COUNT", "BLOCKED", "CHECK", "CLOCK")
CATALOG_GAP = 4.0
BLOCK_ERRORS = ("CHALLENGE", "SECRET_GUARD", "TLS", "CREDENTIAL", "INTERNAL")
# F6b (B7 default, adjustable in the B7 authorization): single-item anomalies below are
# terminal on try_no=1 (no 30 s retry), never count toward the 3-error system CHECK and
# never trigger BLOCKED. Only consecutive item anomalies trip the item breaker.
ITEM_ERRORS = ("HTTP_302", "HTTP_404", "DETAIL_UNAVAILABLE")
ITEM_BREAKER_CONSECUTIVE = 8
# rv-s1-b0.2 (spec v2 section 6): frozen three-tier error classification.
# Tier 1: batch stop (BLOCKED, 0 retries); also http in (401, 403, 429).
AUTH_BLOCK_ERRORS = ("CHALLENGE", "SECRET_GUARD", "TLS", "CREDENTIAL", "INTERNAL",
                     "LOGIN_REDIRECT", "AGECHECK_302")
AUTH_STOP_ERROR_CODES = ("HTTP_401", "HTTP_403", "HTTP_429") + AUTH_BLOCK_ERRORS
# Tier 2: per-item terminal gap (failed on try_no=1, 0 retries, excluded from the
# 3-error system streak, covered by the item breaker, permanently excluded from
# later retry plans by default).
AUTH_ITEM_ERRORS = ("SITE_ERROR", "REDIRECT_OTHER", "HTTP_404")
# Tier 3: retryable once per batch, 3 consecutive system errors stop as CHECK.
AUTH_RETRY_ERRORS = ("TIMEOUT", "TRANSPORT", "HTML_INCOMPLETE", "HTML_LANGUAGE",
                     "HTML_ID", "TAGS_UNKNOWN", "BAD_HTML", "EMPTY", "BODY_LENGTH",
                     "ENCODING")
AUTH_REDIRECT_CLASSES = frozenset(
    ("login", "agecheck", "store_home", "same_app_slug", "other"))
AUTH_DIAG_FIELDS = frozenset((
    "seq", "appid", "http", "error", "wire_bytes", "wire_sha", "redirect_class",
    "html_lang", "has_canonical_app", "has_site_error_marker",
    "has_challenge_marker", "tag_count"))
PLAN_FILE = "plan.json"
UPDATE_SKIP_HTML_TARGETS = ("review:all", "review:english", "review:schinese", "detail")
TARGET_TOKENS = {
    "review:all": ("review", "all"),
    "review:english": ("review", "english"),
    "review:schinese": ("review", "schinese"),
    "detail": ("detail", "english"),
    "detail:english": ("detail", "english"),
    "html": ("html", "english"),
    "html:english": ("html", "english"),
}
BUCKETS = (
    ("catalog", "page", 0), ("catalog", "tail", 0),
    ("html", "english", 1), ("detail", "english", 2),
    ("review", "english", 3), ("review", "schinese", 3), ("review", "all", 4),
)
SCHEMA_SQL = """
CREATE TABLE control(
    singleton INTEGER PRIMARY KEY CHECK(singleton=1), run TEXT, protocol TEXT,
    started REAL, mono REAL, deadline REAL, last_wall REAL, status TEXT,
    interrupted INTEGER DEFAULT 0, stopped REAL, reason TEXT
);
CREATE TABLE workers(
    id INTEGER PRIMARY KEY, pid INTEGER, started REAL, start_used INTEGER,
    ended REAL, end_used INTEGER, outcome TEXT
);
CREATE TABLE sample(
    cohort TEXT, ordinal INTEGER, appid INTEGER,
    PRIMARY KEY(cohort,appid), UNIQUE(cohort,ordinal)
);
CREATE TABLE jobs(
    id INTEGER PRIMARY KEY, cohort TEXT, appid INTEGER, stage TEXT, arg TEXT,
    state TEXT DEFAULT 'queued', due REAL DEFAULT 0, result TEXT,
    UNIQUE(cohort,appid,stage,arg)
);
CREATE INDEX pending ON jobs(state,due,stage,id);
CREATE TABLE attempts(
    seq INTEGER PRIMARY KEY CHECK(seq BETWEEN 1 AND 2000), job INTEGER REFERENCES jobs,
    worker INTEGER REFERENCES workers, try_no INTEGER CHECK(try_no IN (1,2)),
    started REAL, gap REAL, pending INTEGER, finished REAL, http INTEGER, error TEXT,
    retry_after INTEGER, wire_bytes INTEGER, wire_sha TEXT, artifact TEXT, bytes INTEGER,
    sha256 TEXT, UNIQUE(job,try_no)
);
CREATE VIEW trace AS
 SELECT a.*,j.cohort,j.appid,j.stage,j.arg FROM attempts a JOIN jobs j ON a.job=j.id;
"""
SCHEMA_V2_SQL = """
CREATE TABLE control(
    singleton INTEGER PRIMARY KEY CHECK(singleton=1), run TEXT, protocol TEXT,
    started REAL, mono REAL, deadline REAL, last_wall REAL, status TEXT,
    interrupted INTEGER DEFAULT 0, stopped REAL, reason TEXT,
    config_json TEXT, config_sha256 TEXT, mode TEXT, max_calls INTEGER,
    window_s REAL, reserve_s INTEGER, concurrency INTEGER,
    review_min_gap_s REAL, store_min_gap_s REAL, seq_width INTEGER,
    fetch_catalog INTEGER, include_anchors INTEGER, pending INTEGER DEFAULT 0
);
CREATE TABLE workers(
    id INTEGER PRIMARY KEY, pid INTEGER, started REAL, start_used INTEGER,
    ended REAL, end_used INTEGER, outcome TEXT
);
CREATE TABLE sample(
    cohort TEXT, ordinal INTEGER, appid INTEGER,
    force_full INTEGER NOT NULL DEFAULT 0, target_stages TEXT,
    PRIMARY KEY(cohort,appid), UNIQUE(cohort,ordinal)
);
CREATE TABLE jobs(
    id INTEGER PRIMARY KEY, cohort TEXT, appid INTEGER, stage TEXT, arg TEXT,
    state TEXT DEFAULT 'queued', due REAL DEFAULT 0, result TEXT,
    UNIQUE(cohort,appid,stage,arg)
);
CREATE INDEX pending ON jobs(state,due,stage,id);
CREATE INDEX pending_stage ON jobs(state,stage,arg,due,id);
CREATE INDEX pending_bucket ON jobs(stage,arg,due,id)
    WHERE state IN ('queued','wait');
CREATE INDEX flying_stage ON jobs(stage) WHERE state='flying';
CREATE TABLE lane_state(
    lane TEXT PRIMARY KEY, count INTEGER NOT NULL DEFAULT 0,
    last_started REAL NOT NULL DEFAULT 0
);
CREATE TABLE attempts(
    seq INTEGER PRIMARY KEY CHECK(seq >= 1), job INTEGER REFERENCES jobs,
    worker INTEGER REFERENCES workers, try_no INTEGER CHECK(try_no IN (1,2)),
    started REAL, gap REAL, pending INTEGER, finished REAL, http INTEGER, error TEXT,
    retry_after INTEGER, wire_bytes INTEGER, wire_sha TEXT, artifact TEXT, bytes INTEGER,
    sha256 TEXT, UNIQUE(job,try_no)
);
CREATE VIEW trace AS
 SELECT a.*,j.cohort,j.appid,j.stage,j.arg FROM attempts a JOIN jobs j ON a.job=j.id;
"""


class Ledger(sqlite3.Connection):
    """Connection subtype that remembers which ledger layout it opened."""

    ledger_v2 = False


def _is_int(value):
    return type(value) is int


def is_v2(db):
    flag = getattr(db, "ledger_v2", None)
    if flag is None:
        try:
            cols = db.execute("PRAGMA table_info(control)").fetchall()
            flag = any(row[1] == "config_json" for row in cols)
        except sqlite3.Error:
            flag = False
        try:
            db.ledger_v2 = flag
        except AttributeError:
            pass
    return bool(flag)


def item_errors_for(protocol):
    """Item-anomaly error tuple for a ledger protocol (b0.1 unchanged)."""
    require(protocol in ALLOWED_PROTOCOLS, "PROTOCOL")
    return ITEM_ERRORS if protocol == PROTOCOL else AUTH_ITEM_ERRORS


def is_block(protocol, http, error):
    """True when (http, error) is a tier-1 BLOCKED signal for ``protocol``."""
    require(protocol in ALLOWED_PROTOCOLS, "PROTOCOL")
    if http in (401, 403, 429):
        return True
    if protocol == PROTOCOL:
        return error in BLOCK_ERRORS
    return error in AUTH_STOP_ERROR_CODES


def validate_auth_diag(diag):
    """Enforce the closed diagnostic whitelist (no HTML, headers, URLs or cookies)."""
    require(isinstance(diag, dict) and set(diag) == AUTH_DIAG_FIELDS, "AUTH_DIAG")
    require(type(diag["seq"]) is int and diag["seq"] >= 1, "AUTH_DIAG")
    require(type(diag["appid"]) is int and diag["appid"] > 0, "AUTH_DIAG")
    require(diag["http"] is None or (type(diag["http"]) is int and
                                     100 <= diag["http"] <= 599), "AUTH_DIAG")
    require(diag["error"] is None or (type(diag["error"]) is str and
            len(diag["error"]) <= 40), "AUTH_DIAG")
    require(diag["wire_bytes"] is None or (type(diag["wire_bytes"]) is int and
            diag["wire_bytes"] >= 0), "AUTH_DIAG")
    wb, ws = diag["wire_bytes"], diag["wire_sha"]
    require((wb is None and ws is None) or
            (wb is not None and isinstance(ws, str) and len(ws) == 64 and
             all(ch in "0123456789abcdef" for ch in ws)), "AUTH_DIAG")
    rc = diag["redirect_class"]
    require(rc is None or (type(rc) is str and rc in AUTH_REDIRECT_CLASSES),
            "AUTH_DIAG")
    lang = diag["html_lang"]
    require(lang is None or (type(lang) is str and 0 < len(lang) <= 64 and
            all(ch.isascii() and (ch.isalnum() or ch in "-_") for ch in lang)),
            "AUTH_DIAG")
    for key in ("has_canonical_app", "has_site_error_marker", "has_challenge_marker"):
        require(type(diag[key]) is bool, "AUTH_DIAG")
    tc = diag["tag_count"]
    require(tc is None or (type(tc) is int and 1 <= tc <= 20), "AUTH_DIAG")
    # Failures and unknowns never record tag_count as zero; only clean 200
    # successes carry a positive tag_count.
    require((diag["error"] is None) == (diag["http"] == 200 and tc is not None),
            "AUTH_DIAG")
    require(rc is None or (diag["http"] is not None and
                           300 <= diag["http"] < 400), "AUTH_DIAG")
    return True


def default_auth_diag(row, seq=None, appid=None):
    """Whitelist-only fallback diagnostic row built from an attempt/trace row."""
    return dict(
        seq=row["seq"] if seq is None else seq,
        appid=row["appid"] if appid is None else appid,
        http=row["http"], error=row["error"], wire_bytes=row["wire_bytes"],
        wire_sha=row["wire_sha"], redirect_class=None, html_lang=None,
        has_canonical_app=False, has_site_error_marker=False,
        has_challenge_marker=False, tag_count=None)


def connect(folder=AREA, *, readonly=False):
    folder = Path(folder)
    uri = (folder / "ledger.sqlite").resolve().as_uri()
    db = sqlite3.connect(uri + ("?mode=ro" if readonly else "?mode=rw"), uri=True,
                         timeout=3, factory=Ledger)
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA foreign_keys=ON")
    if not readonly:
        db.execute("PRAGMA synchronous=FULL")
    try:
        cols = {row[1] for row in db.execute("PRAGMA table_info(control)")}
        db.ledger_v2 = "config_json" in cols
    except sqlite3.Error:
        db.ledger_v2 = False
    return db


def create(folder, now, mono, config=None, *, window_s=None, plan_items=None,
           plan_bytes=None):
    """Create a new ledger. Without ``config`` this is the unchanged S1-local layout.

    With ``config`` the ledger is the production v2 layout. For an authorized plan the
    caller passes the validated ``plan_items`` (written to ``sample`` and the initial
    ``jobs``) together with the exact canonical ``plan_bytes`` (kept write-once as
    ``plan.json`` inside the batch folder). If creation fails at any point the folder
    this call created is removed again, so the same batch id can be started later.
    """
    folder = Path(folder)
    folder.mkdir(exist_ok=False)
    try:
        _populate(folder, now, mono, config, window_s, plan_items, plan_bytes)
    except BaseException:
        shutil.rmtree(folder, ignore_errors=True)
        raise


def _populate(folder, now, mono, config, window_s, plan_items, plan_bytes):
    require(config is not None or (plan_items is None and plan_bytes is None),
            "PLAN_MISMATCH")
    (folder / "raw").mkdir()
    (folder / "events").mkdir()
    if config is not None and config.protocol == PROTOCOL_AUTH:
        (folder / "diag").mkdir()
    (folder / "lock").write_bytes(b"0")
    db = sqlite3.connect(folder / "ledger.sqlite", factory=Ledger)
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA foreign_keys=ON")
    try:
        if config is None:
            db.ledger_v2 = False
            with db:
                db.executescript(SCHEMA_SQL)
                db.execute("""INSERT INTO control(singleton,run,protocol,started,mono,deadline,
                             last_wall,status) VALUES(1,?,?,?,?,?,?,'NEW')""",
                           (RUN, PROTOCOL, now, mono, now + WINDOW, now))
                enqueue(db, "catalog", 0, "catalog", "page")
        else:
            db.ledger_v2 = True
            effective = float(config.window_seconds if window_s is None else window_s)
            require(0 < effective <= config.window_seconds and
                    effective > config.reserve_seconds, "CONFIG_WINDOW_SECONDS")
            if plan_bytes is not None:
                require(isinstance(plan_bytes, bytes) and isinstance(plan_items, (list, tuple)),
                        "PLAN_MISMATCH")
                with (folder / PLAN_FILE).open("xb") as stream:
                    stream.write(plan_bytes)
                    stream.flush()
                    os.fsync(stream.fileno())
            with db:
                db.executescript(SCHEMA_V2_SQL)
                db.execute("""INSERT INTO control(singleton,run,protocol,started,mono,deadline,
                             last_wall,status,config_json,config_sha256,mode,max_calls,window_s,
                             reserve_s,concurrency,review_min_gap_s,store_min_gap_s,seq_width,
                             fetch_catalog,include_anchors,pending)
                             VALUES(1,?,?,?,?,?,?,'NEW',?,?,?,?,?,?,?,?,?,?,?,?,0)""",
                            (config.batch_id, config.protocol, now, mono, now + effective, now,
                             config.config_json, config.config_sha256, config.mode,
                            config.max_calls, effective, config.reserve_seconds,
                            config.concurrency, config.review_min_gap_s,
                            config.store_min_gap_s, SEQ_WIDTH, int(config.fetch_catalog),
                            int(config.include_anchors)))
                for name in ("catalog", "review", "store"):
                    db.execute("""INSERT INTO lane_state(lane,count,last_started)
                                  VALUES(?,0,0)""", (name,))
                if config.fetch_catalog:
                    enqueue(db, "catalog", 0, "catalog", "page")
                if plan_items is not None:
                    require(plan_bytes is not None, "PLAN_MISMATCH")
                    if config.protocol == PROTOCOL_AUTH:
                        for item in plan_items:
                            require(isinstance(item, dict) and
                                    item.get("target_stages") == ["html"],
                                    "TARGET_STAGES")
                    ingest_plan(db, plan_items)
    finally:
        db.close()


def create_batch(folder, now, mono, config, window_s=None):
    """Explicit alias for creating a production (v2) batch ledger."""
    return create(folder, now, mono, config=config, window_s=window_s)


@contextmanager
def exclusive(folder):
    """OS releases the lock even after abnormal exit. Never rely on PID alone."""
    with (Path(folder) / "lock").open("r+b") as locked:
        if os.name == "nt":
            import msvcrt
            msvcrt.locking(locked.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl
            fcntl.flock(locked, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield


def head(db):
    row = db.execute("SELECT * FROM control WHERE singleton=1").fetchone()
    if is_v2(db):
        require(row is not None and row["protocol"] in ALLOWED_PROTOCOLS and
                row["window_s"] is not None and row["window_s"] > 0 and
                row["deadline"] == row["started"] + row["window_s"], "LEDGER_VERSION")
        text = row["config_json"]
        require(isinstance(text, str) and
                digest(text.encode("utf-8")) == row["config_sha256"], "CONFIG_TAMPER")
        try:
            body = json.loads(text)
        except (ValueError, TypeError):
            raise Invalid("CONFIG_TAMPER") from None
        require(isinstance(body, dict) and body.get("batch_id") == row["run"] and
                body.get("protocol", PROTOCOL) == row["protocol"] and
                body.get("mode") == row["mode"] and
                body.get("max_calls") == row["max_calls"] and
                body.get("concurrency") == row["concurrency"] and
                body.get("reserve_seconds") == row["reserve_s"] and
                isinstance(body.get("review_min_gap_s"), (int, float)) and
                float(body["review_min_gap_s"]) == row["review_min_gap_s"] and
                isinstance(body.get("store_min_gap_s"), (int, float)) and
                float(body["store_min_gap_s"]) == row["store_min_gap_s"] and
                body.get("seq_width", SEQ_WIDTH) == row["seq_width"], "CONFIG_TAMPER")
        return row
    require(row and row["run"] == RUN and row["protocol"] == PROTOCOL and
            row["deadline"] == row["started"] + WINDOW, "LEDGER_VERSION")
    return row


def used(db):
    n, last = db.execute("SELECT count(*),coalesce(max(seq),0) FROM attempts").fetchone()
    require(n == last, "LEDGER_GAP")
    return n


def _field(row, key, default=None):
    keys = row.keys()
    return row[key] if key in keys else default


def left(control, wall, mono):
    window = _field(control, "window_s", None)
    if window is None:
        # Legacy S1-local ledger: original strict wall/monotonic behaviour.
        if wall < control["last_wall"] - .001 or mono < control["mono"]:
            return -1
        return min(control["deadline"] - wall, WINDOW - (mono - control["mono"]))
    # F10.4/S5-01 production ledger: tolerate small wall step-backs, but the effective
    # remaining time is the smaller of the absolute wall deadline remainder (which
    # carries any valid_until truncation of the window) and the monotonic remainder.
    # Scheduler, reserve, the send-time pre-check and the hard timer all use this value.
    if wall < control["last_wall"] - CLOCK_TOLERANCE or mono < control["mono"]:
        return -1
    return min(control["deadline"] - wall, window - (mono - control["mono"]))


def check_limits(db, now, mono):
    c = head(db)
    if c["status"] in CLOSED:
        return c["status"]
    if is_v2(db):
        max_calls, reserve_s, window_s = c["max_calls"], c["reserve_s"], c["window_s"]
    else:
        max_calls, reserve_s, window_s = MAX_CALLS, RESERVE, WINDOW
    if used(db) >= max_calls:
        return "COUNT"
    if is_v2(db):
        # F10.4/S5-01: only a significant wall rollback (> CLOCK_TOLERANCE) or a backward
        # monotonic clock triggers CLOCK. Remaining time is the smaller of the absolute
        # deadline remainder and the monotonic window remainder.
        if now < c["last_wall"] - CLOCK_TOLERANCE or mono < c["mono"]:
            return "CLOCK"
        remaining = min(c["deadline"] - now, window_s - (mono - c["mono"]))
    else:
        if now < c["last_wall"] - .001 or mono < c["mono"]:
            return "CLOCK"
        remaining = min(c["deadline"] - now, window_s - (mono - c["mono"]))
    return "TIME" if remaining <= reserve_s else None


def enqueue(db, cohort, appid, stage, arg):
    cur = db.execute("""INSERT INTO jobs(cohort,appid,stage,arg) VALUES(?,?,?,?)
                        ON CONFLICT(cohort,appid,stage,arg) DO NOTHING""",
                     (cohort, appid, stage, arg))
    if cur.rowcount == 1 and is_v2(db):
        db.execute("UPDATE control SET pending=pending+1 WHERE singleton=1")
    return cur.rowcount


def enqueue_many(db, rows):
    """Bulk enqueue helper for plans and offline tests; keeps the pending counter exact."""
    rows = list(rows)
    if not rows:
        return 0
    before = db.total_changes
    db.executemany("""INSERT INTO jobs(cohort,appid,stage,arg) VALUES(?,?,?,?)
                      ON CONFLICT(cohort,appid,stage,arg) DO NOTHING""", rows)
    inserted = db.total_changes - before
    if inserted and is_v2(db):
        db.execute("UPDATE control SET pending=pending+? WHERE singleton=1", (inserted,))
    return inserted


def allows_html(target_stages):
    """True when ``target_stages`` (None, JSON string or token list) allows html/english."""
    if target_stages is None:
        return True
    if isinstance(target_stages, str):
        tokens = json.loads(target_stages)
    else:
        tokens = target_stages
    if not tokens:
        return True
    return "html" in tokens or "html:english" in tokens


def add_sample(db, cohort, ids, *, force_full=False, target_stages=None):
    """Queue one cohort.

    v2 cohorts: ``update`` (force_full: refresh three languages + detail + html even when
    ``all`` falls below 100, or the canonical 4-stage list when HTML is skipped),
    ``retry_gap`` (only the listed target stages, never spreads) and ordinary cohorts
    (legacy expansion rules). Legacy ledgers keep the old SQL.
    """
    if not is_v2(db):
        require(target_stages is None and not force_full, "BAD_STRUCTURE")
        for n, appid in enumerate(ids, 1):
            db.execute("INSERT INTO sample VALUES(?,?,?)", (cohort, n, appid))
            enqueue(db, cohort, appid, "review", "all")
        return
    ids = list(ids)
    require(type(cohort) is str and bool(cohort), "BAD_STRUCTURE")
    if cohort == "retry_gap":
        require(isinstance(target_stages, (list, tuple)) and bool(target_stages),
                "TARGET_STAGES")
        require(all(type(token) is str and token in TARGET_TOKENS
                    for token in target_stages), "TARGET_STAGES")
        tokens = list(dict.fromkeys(target_stages))
        stored = packed(tokens).decode("utf-8")
    elif cohort == "update" and target_stages is not None:
        require(isinstance(target_stages, (list, tuple)) and
                tuple(target_stages) == UPDATE_SKIP_HTML_TARGETS, "TARGET_STAGES")
        tokens = None
        stored = packed(list(UPDATE_SKIP_HTML_TARGETS)).decode("utf-8")
    else:
        require(target_stages is None, "TARGET_STAGES")
        tokens, stored = None, None
    start = db.execute("SELECT coalesce(max(ordinal),0) FROM sample WHERE cohort=?",
                       (cohort,)).fetchone()[0]
    flag = 1 if (force_full or cohort == "update") else 0
    for n, appid in enumerate(ids, start + 1):
        db.execute("""INSERT INTO sample(cohort,ordinal,appid,force_full,target_stages)
                      VALUES(?,?,?,?,?)""", (cohort, n, appid, flag, stored))
        if cohort == "retry_gap":
            for token in tokens:
                stage, arg = TARGET_TOKENS[token]
                enqueue(db, cohort, appid, stage, arg)
        else:
            enqueue(db, cohort, appid, "review", "all")


def ingest_plan(db, items):
    """Queue validated plan items on a fresh v2 ledger, keeping their plan ordinals.

    Mirrors :func:`add_sample` exactly: ``update`` rows carry ``force_full=1`` and start
    with one ``review/all`` job (storing the canonical 4-stage JSON list in
    ``target_stages`` when HTML is skipped), ordinary cohorts carry ``force_full=0`` and
    start with ``review/all``, and ``retry_gap`` rows store the canonical JSON token list
    and enqueue only the ``(stage, arg)`` pairs of their target tokens.
    """
    require(is_v2(db), "LEDGER_VERSION")
    items = list(items)
    require(bool(items), "PLAN_ITEMS")
    sample_rows, job_rows = [], []
    for item in items:
        cohort, ordinal, appid = item["cohort"], item["ordinal"], item["appid"]
        require(type(cohort) is str and bool(cohort) and type(appid) is int and appid > 0
                and type(ordinal) is int and ordinal >= 1, "BAD_STRUCTURE")
        if cohort == "retry_gap":
            require(item["force_full"] == 0, "TARGET_STAGES")
            tokens = list(item["target_stages"])
            stored = packed(tokens).decode("utf-8")
            flag = 0
            for token in tokens:
                stage, arg = TARGET_TOKENS[token]
                job_rows.append((cohort, appid, stage, arg))
        elif cohort == "update":
            targets = item.get("target_stages")
            if targets is None:
                stored = None
            else:
                require(isinstance(targets, (list, tuple)) and
                        tuple(targets) == UPDATE_SKIP_HTML_TARGETS, "TARGET_STAGES")
                stored = packed(list(UPDATE_SKIP_HTML_TARGETS)).decode("utf-8")
            flag = 1
            job_rows.append((cohort, appid, "review", "all"))
        else:
            require(item.get("target_stages") is None, "TARGET_STAGES")
            stored = None
            flag = 1 if item["force_full"] else 0
            job_rows.append((cohort, appid, "review", "all"))
        sample_rows.append((cohort, ordinal, appid, flag, stored))
    db.executemany("""INSERT INTO sample(cohort,ordinal,appid,force_full,target_stages)
                      VALUES(?,?,?,?,?)""", sample_rows)
    enqueue_many(db, job_rows)


def _artifact_ok(seq, artifact, width):
    require(isinstance(artifact, str) and artifact.startswith("raw/") and
            artifact.endswith(".body"), "BODY_PATH")
    digits = artifact[4:-5]
    require(digits.isdigit(), "BODY_PATH")
    if width is None:
        require(len(digits) in (4, 6), "BODY_PATH")
    else:
        require(len(digits) == width, "BODY_PATH")
    require(int(digits) == seq and artifact == f"raw/{seq:0{len(digits)}d}.body",
            "BODY_PATH")


def read_body(folder, row, width=None):
    _artifact_ok(row["seq"], row["artifact"], width)
    body = (Path(folder) / row["artifact"]).read_bytes()
    require(len(body) == row["bytes"] and digest(body) == row["sha256"], "BODY_HASH")
    return body


def catalog_ids(db, folder, minimum=None):
    minimum = SAMPLE if minimum is None else minimum
    cursor, all_ids, more = 0, [], True
    for row in db.execute("""SELECT * FROM trace WHERE stage='catalog' AND arg='page'
                             AND finished IS NOT NULL AND error IS NULL ORDER BY seq"""):
        require(more and cursor == row["appid"], "CATALOG_CHAIN")
        rows, more = catalog_page(read_body(folder, row), cursor, "page")
        all_ids.extend(r["appid"] for r in rows)
        cursor = all_ids[-1]
    require(not more and len(all_ids) == len(set(all_ids)) >= minimum, "CATALOG_INCOMPLETE")
    return all_ids


def _force_full(db, cohort, appid):
    if cohort == "update":
        return True
    row = db.execute("SELECT force_full FROM sample WHERE cohort=? AND appid=?",
                     (cohort, appid)).fetchone()
    return bool(row and row["force_full"])


def advance(db, folder, job, result):
    stage, cohort, appid = job["stage"], job["cohort"], job["appid"]
    if not is_v2(db):
        if stage == "catalog":
            if job["arg"] == "tail":
                catalog = catalog_ids(db, folder)
                require(catalog[-1] == appid, "TAIL_ID")
                add_sample(db, "anchor_start", ANCHORS)
                add_sample(db, "random", random.Random(SEED).sample(catalog, SAMPLE))
            else:
                enqueue(db, "catalog", result["last"], "catalog",
                        "page" if result["more"] else "tail")
        if stage == "review":
            counts = {r[0]: json.loads(r[1])["total_reviews"] for r in db.execute(
                """SELECT arg,result FROM jobs WHERE cohort=? AND appid=? AND stage='review'
                   AND state='ok'""", (cohort, appid))}
            if counts.get("all", -1) >= 100:
                for lang in LANGS[1:]:
                    enqueue(db, cohort, appid, "review", lang)
            if admission(*(counts.get(k) for k in LANGS)) in LANGS:
                enqueue(db, cohort, appid, "detail", "english")
        if stage == "detail" and result["gate"] == "eligible":
            enqueue(db, cohort, appid, "html", "english")
        return
    c = head(db)
    if stage == "catalog":
        if job["arg"] == "tail":
            sample_mode = c["mode"] == "sample"
            catalog = catalog_ids(db, folder, minimum=SAMPLE if sample_mode else 1)
            require(catalog[-1] == appid, "TAIL_ID")
            if sample_mode:
                if c["include_anchors"]:
                    add_sample(db, "anchor_start", ANCHORS)
                require(len(catalog) >= SAMPLE, "CATALOG_INCOMPLETE")
                add_sample(db, "random", random.Random(SEED).sample(catalog, SAMPLE))
        else:
            enqueue(db, "catalog", result["last"], "catalog",
                    "page" if result["more"] else "tail")
        return
    if stage == "review":
        if cohort == "retry_gap":
            return
        if _force_full(db, cohort, appid):
            # Existing title: refresh all three languages, detail and HTML even when
            # total_reviews fell below 100 (or is zero); no admission re-evaluation here.
            if job["arg"] == "all":
                for lang in LANGS[1:]:
                    enqueue(db, cohort, appid, "review", lang)
                enqueue(db, cohort, appid, "detail", "english")
            return
        counts = {r[0]: json.loads(r[1])["total_reviews"] for r in db.execute(
            """SELECT arg,result FROM jobs WHERE cohort=? AND appid=? AND stage='review'
               AND state='ok'""", (cohort, appid))}
        if counts.get("all", -1) >= 100:
            for lang in LANGS[1:]:
                enqueue(db, cohort, appid, "review", lang)
        if admission(*(counts.get(k) for k in LANGS)) in LANGS:
            enqueue(db, cohort, appid, "detail", "english")
        return
    if stage == "detail":
        if cohort == "retry_gap":
            return
        if result["gate"] == "eligible":
            row = db.execute("SELECT target_stages FROM sample WHERE cohort=? AND appid=?",
                             (cohort, appid)).fetchone()
            if row and not allows_html(row["target_stages"]):
                return
            enqueue(db, cohort, appid, "html", "english")


def lane(stage):
    return "store" if stage in ("detail", "html") else stage


def gap_for(stage, n):
    if stage == "catalog":
        return 4.
    if stage == "review":
        return 3. if n < 60 else 2.5 if n < 300 else 2.25
    return 5. if n < 20 else 4. if n < 60 else 3.5


def gap_v2(stage, control):
    """Batch ledgers use the configured per-lane minimum start interval (flat)."""
    if stage == "catalog":
        return CATALOG_GAP
    if stage == "review":
        return float(control["review_min_gap_s"])
    require(stage in ("detail", "html"), "BAD_STAGE")
    return float(control["store_min_gap_s"])


def _candidate_sql(buckets):
    parts = []
    for stage, arg, _priority in buckets:
        parts.append(
            f"SELECT * FROM (SELECT {BUCKETS.index((stage, arg, _priority))} AS bucket, "
            f"* FROM jobs WHERE stage='{stage}' AND arg='{arg}' "
            f"AND state IN ('queued','wait') ORDER BY due,id LIMIT 1)")
    return " UNION ALL ".join(parts)


_CANDIDATE_SQL = _candidate_sql(BUCKETS)
_CANDIDATE_SQL_NO_CATALOG = _candidate_sql(
    tuple(b for b in BUCKETS if b[0] != "catalog"))


def _lanes(db):
    return {r["lane"]: r["last_started"]
            for r in db.execute("SELECT lane,last_started FROM lane_state")}


def _best_from_rows(control, now, lanes, rows):
    """Pick the best bucket candidate; each bucket contributes one indexed point row."""
    best = None
    for row in rows:
        stage, _arg, priority = BUCKETS[row["bucket"]]
        lane_name = lane(stage)
        gap = gap_v2(stage, control)
        ready_lane = lanes.get(lane_name, 0.0) + gap
        due = row["due"] or 0.0
        ready = ready_lane if ready_lane > due else due
        delay = ready - now
        if delay < 0:
            delay = 0.0
        key = (delay, priority, row["id"])
        if best is None or key < best[0]:
            best = (key, row, delay, gap, lane_name)
    return best


def pick(db, now, slots=1):
    """Indexed point-query scheduler.

    All pending buckets are read in one compound statement served by the partial
    ``pending_bucket`` index, so a pick is a bounded number of index lookups regardless
    of queue length. ``slots=1`` keeps the legacy return shape
    ``(row, delay, gap, pending)`` or ``None`` (``delay`` may be > 0 for the earliest
    future start). ``slots>1`` returns the list of choices dispatchable at ``now``
    (``delay == 0``), paced against a virtual per-lane last-start time; catalog pages
    never appear beside another choice. Legacy ledgers keep the original scan.
    """
    if not is_v2(db):
        require(slots == 1, "SLOTS")
        recent = {}
        for r in db.execute("""SELECT stage,count(*) AS n,max(started) AS prev
                               FROM trace GROUP BY stage"""):
            k = lane(r["stage"])
            count, last = recent.get(k, (0, 0))
            recent[k] = count + r["n"], max(last, r["prev"])
        choices = []
        for row in db.execute("""SELECT * FROM jobs WHERE state IN ('queued','wait')
                                 ORDER BY id"""):
            stage = row["stage"]
            n, prev = recent.get(lane(stage), (0, 0))
            gap = gap_for(stage, n)
            ready = max(prev + gap, row["due"])
            priority = (0 if stage == "catalog" else 1 if stage == "html" else
                        2 if stage == "detail" else 3 if row["arg"] != "all" else 4)
            choices.append((max(ready - now, 0), priority, row["id"], gap, row))
        if not choices:
            return None
        delay, _, _, gap, row = min(choices)
        return row, delay, gap, len(choices)
    require(_is_int(slots) and slots >= 1, "SLOTS")
    c = head(db)
    rows = db.execute(_CANDIDATE_SQL).fetchall()
    lanes = _lanes(db)
    if slots == 1:
        best = _best_from_rows(c, now, lanes, rows)
        if best is None:
            return None
        _, row, delay, gap, _lane_name = best
        return row, delay, gap, c["pending"]
    choices = []
    for _ in range(slots):
        best = _best_from_rows(c, now, lanes, rows)
        if best is None:
            break
        _, row, delay, gap, lane_name = best
        if delay > 0:
            break
        choices.append((row, 0.0, gap, c["pending"]))
        lanes[lane_name] = now
        if row["stage"] == "catalog":
            break
    return choices


def pick_many(db, now, slots):
    """Concurrent dispatcher query.

    Returns ``(ready, wait, pending)``: ``ready`` lists ``(row, gap)`` pairs that may be
    reserved at ``now`` (at most ``slots`` and never beyond the configured concurrency);
    ``wait`` is the seconds until the next job could start (``None`` if nothing to wait
    for); ``pending`` is the queued+waiting backlog. Catalog jobs are a serial barrier:
    a flying catalog blocks everything, and a catalog never starts beside other flights.
    """
    require(is_v2(db), "LEDGER_VERSION")
    require(_is_int(slots) and slots >= 1, "SLOTS")
    c = head(db)
    pending = c["pending"]
    flying = [r["stage"] for r in db.execute(
        "SELECT stage FROM jobs WHERE state='flying'")]
    if any(stage == "catalog" for stage in flying):
        return [], None, pending
    free = min(slots, c["concurrency"] - len(flying))
    if free <= 0:
        return [], None, pending
    allow_catalog = len(flying) == 0
    rows = db.execute(_CANDIDATE_SQL if allow_catalog
                      else _CANDIDATE_SQL_NO_CATALOG).fetchall()
    lanes = _lanes(db)
    ready, wait = [], None
    for _ in range(free):
        best = _best_from_rows(c, now, lanes, rows)
        if best is None:
            break
        _, row, delay, gap, lane_name = best
        if delay > 0:
            wait = delay
            break
        ready.append((row, gap))
        lanes[lane_name] = now
        if row["stage"] == "catalog":
            break
    return ready, wait, pending


CATALOG_ARGS = ("page", "tail")


def valid_catalog_job(cohort, appid, stage, arg):
    """S5-03: the only task shape a catalog snapshot ledger may hold."""
    return (cohort == "catalog" and stage == "catalog" and
            isinstance(arg, str) and arg in CATALOG_ARGS and
            _is_int(appid) and appid >= 0)


def require_catalog_only(db):
    """S5-03: refuse a catalog snapshot ledger polluted with business work.

    A catalog batch is plan-less with zero samples and only catalog jobs. Checked by
    ``collect.run_batch`` under the exclusive lock after the configuration check and
    before the first dispatch: any sample row refuses with ``COHORT``; any job that is
    not a legal catalog task (stage ``catalog``, cohort ``catalog``, arg ``page`` or
    ``tail``, non-negative integer AppID) refuses with ``MISSING_OR_EXTRA_JOB``.
    """
    require(is_v2(db), "LEDGER_VERSION")
    require(db.execute("SELECT 1 FROM sample LIMIT 1").fetchone() is None, "COHORT")
    for row in db.execute("SELECT cohort,appid,stage,arg FROM jobs"):
        require(valid_catalog_job(row["cohort"], row["appid"], row["stage"], row["arg"]),
                "MISSING_OR_EXTRA_JOB")
    return True


def dispatch_floor(control, worker_started):
    """S5-04: earliest wall instant an attempt may record as ``started``.

    ``last_wall`` is kept as a high-water mark of every recorded start/finish. Dispatch
    waits until the wall clock is at or after the batch start, the current worker start
    and that high-water mark, so wall intervals stay ordered and never overlap beyond
    the configured concurrency after a tolerated step-back.
    """
    floor = control["started"]
    if control["last_wall"] > floor:
        floor = control["last_wall"]
    if worker_started is not None and worker_started > floor:
        floor = worker_started
    return floor


def reserve(db, job, worker, now, mono, gap, pending):
    with db:
        db.execute("BEGIN IMMEDIATE")
        reason = check_limits(db, now, mono)
        if reason:
            raise Invalid(reason)
        require(head(db)["status"] == "RUNNING", "NOT_RUNNING")
        if not is_v2(db):
            seq = used(db) + 1
            cur = db.execute("""UPDATE jobs SET state='flying' WHERE id=? AND
                                state IN ('queued','wait') AND due <= ?""", (job["id"], now))
            require(cur.rowcount == 1, "ALREADY_CLAIMED")
            db.execute("""INSERT INTO attempts(seq,job,worker,try_no,started,gap,pending)
                         VALUES(?,?,?,?,?,?,?)""",
                       (seq, job["id"], worker, 2 if job["state"] == "wait" else 1,
                        now, gap, pending))
            db.execute("UPDATE control SET last_wall=?", (now,))
            return seq
        c = head(db)
        # S5-03/S5-04: act on the authoritative jobs row, never on a caller view alone.
        current = db.execute("SELECT * FROM jobs WHERE id=?", (job["id"],)).fetchone()
        require(current is not None, "ALREADY_CLAIMED")
        stage = current["stage"]
        if c["mode"] == "catalog":
            require(valid_catalog_job(current["cohort"], current["appid"], stage,
                                      current["arg"]), "MISSING_OR_EXTRA_JOB")
        if c["protocol"] == PROTOCOL_AUTH:
            # Hard lock: an rv-s1-b0.2 ledger may only ever dispatch html/english.
            require(stage == "html" and current["arg"] == "english" and
                    current["cohort"] == "retry_gap", "TARGET_STAGES")
        worker_row = db.execute("SELECT started FROM workers WHERE id=?",
                                (worker,)).fetchone()
        require(worker_row is not None, "WORKER_ID")
        require(now >= dispatch_floor(c, worker_row["started"]), "CLOCK")
        expected_gap = gap_v2(stage, c)
        require(isinstance(gap, (int, float)) and
                abs(float(gap) - expected_gap) <= 1e-9, "GAP_MISMATCH")
        flying = db.execute("SELECT stage FROM jobs WHERE state='flying'").fetchall()
        require(len(flying) < c["concurrency"], "CONCURRENCY")
        if stage == "catalog":
            require(not flying, "CATALOG_SERIAL")
        else:
            require(all(row["stage"] != "catalog" for row in flying), "CATALOG_SERIAL")
        lane_name = lane(stage)
        state_row = db.execute("SELECT count,last_started FROM lane_state WHERE lane=?",
                               (lane_name,)).fetchone()
        require(state_row is not None, "LANE_STATE")
        require(now + 1e-6 >= state_row["last_started"] + expected_gap, "PACING")
        seq = used(db) + 1
        require(seq <= c["max_calls"], "COUNT")
        cur = db.execute("""UPDATE jobs SET state='flying' WHERE id=? AND
                            state IN ('queued','wait') AND due <= ?""", (current["id"], now))
        require(cur.rowcount == 1, "ALREADY_CLAIMED")
        db.execute("""INSERT INTO attempts(seq,job,worker,try_no,started,gap,pending)
                     VALUES(?,?,?,?,?,?,?)""",
                   (seq, current["id"], worker, 2 if current["state"] == "wait" else 1,
                    now, expected_gap, pending))
        db.execute("""UPDATE lane_state SET count=count+1,last_started=? WHERE lane=?""",
                   (now, lane_name))
        # S5-04: last_wall is a high-water mark and is never lowered by a dispatch.
        db.execute("""UPDATE control SET last_wall=max(last_wall,?),
                      pending=pending-1 WHERE singleton=1""", (now,))
        return seq


def persist(path, data):
    """Write once, flush, then atomically expose the file without replacing evidence."""
    temp = path.with_suffix(path.suffix + ".part")
    with temp.open("xb") as stream:
        stream.write(data)
        stream.flush()
        os.fsync(stream.fileno())
    if os.name == "nt":
        temp.rename(path)
    else:
        os.link(temp, path)
        temp.unlink()


def event(seq, finished, http=None, error=None, retry_after=None, wire=None, result=None):
    return dict(seq=seq, finished=finished, http=http, error=error, retry_after=retry_after,
                wire_bytes=None if wire is None else len(wire),
                wire_sha=None if wire is None else digest(wire), artifact=None,
                bytes=None, sha256=None, result=result)


def save(folder, ev, body=None, width=4):
    require(_is_int(width) and 4 <= width <= 8, "BAD_WIDTH")
    seq = ev["seq"]
    if body is not None:
        artifact = f"raw/{seq:0{width}d}.body"
        persist(Path(folder) / artifact, body)
        ev.update(artifact=artifact, bytes=len(body), sha256=digest(body))
    persist(Path(folder) / f"events/{seq:0{width}d}.json", packed(ev))


def save_auth_diag(folder, seq, diag, width=4, exist_ok=False):
    """Write-once per-attempt b0.2 diagnostic JSON under ``diag/`` (whitelist only)."""
    validate_auth_diag(diag)
    require(diag["seq"] == seq, "AUTH_DIAG")
    target = Path(folder) / "diag" / f"{seq:0{width}d}.json"
    if exist_ok and target.exists():
        existing = json.loads(target.read_bytes())
        require(existing == diag, "AUTH_DIAG")
        return
    require(target.parent.is_dir() and not target.parent.is_symlink(), "AUTH_DIAG")
    persist(target, packed(diag))


def finish(db, folder, ev):
    """Commit attempt, state and new downstream jobs as one transaction."""
    with db:
        seq = ev["seq"]
        row = db.execute("SELECT * FROM trace WHERE seq=?", (seq,)).fetchone()
        require(row is not None and row["finished"] is None, "DUPLICATE_FINISH")
        job = db.execute("SELECT * FROM jobs WHERE id=?", (row["job"],)).fetchone()
        require(job["state"] == "flying", "BAD_JOB_STATE")
        if is_v2(db):
            # S5-04: never commit an evidence record whose completion precedes its own
            # reserved start or the batch start. collect.attempt() already settles such
            # an in-flight inversion as a zero-length CLOCK_INVERSION error record; any
            # other inverted event is refused here before anything is written.
            control = head(db)
            item_errs = item_errors_for(control["protocol"])
            require(type(ev["finished"]) in (int, float) and
                    ev["finished"] >= row["started"] and
                    ev["finished"] >= control["started"], "TIME_ORDER")
        db.execute("""UPDATE attempts SET finished=:finished,http=:http,error=:error,
                     retry_after=:retry_after,wire_bytes=:wire_bytes,wire_sha=:wire_sha,
                     artifact=:artifact,bytes=:bytes,sha256=:sha256 WHERE seq=:seq""", ev)
        db.execute("UPDATE control SET last_wall=max(last_wall,?)", (ev["finished"],))
        if ev["error"] is None:
            require(ev["http"] == 200 and ev["result"] is not None and ev["artifact"],
                    "BAD_SUCCESS")
            db.execute("UPDATE jobs SET state='ok',result=? WHERE id=?",
                       (packed(ev["result"]).decode(), job["id"]))
            advance(db, folder, job, ev["result"])
        else:
            v2 = is_v2(db)
            if v2 and job["stage"] != "catalog" and ev["error"] in item_errs:
                # F6b: a single-item anomaly is final on its first attempt. No second
                # automatic retry, no wait/due and no pending increment.
                db.execute("UPDATE jobs SET state='failed',due=? WHERE id=?",
                           (ev["finished"], job["id"]))
            else:
                state = "wait" if row["try_no"] == 1 else "failed"
                due = ev["finished"] + max(30, ev["retry_after"] or 0)
                db.execute("UPDATE jobs SET state=?,due=? WHERE id=?", (state, due, job["id"]))
                if state == "wait" and v2:
                    db.execute("UPDATE control SET pending=pending+1 WHERE singleton=1")


def halt_reason(db):
    if not is_v2(db):
        recent = db.execute("SELECT * FROM trace ORDER BY seq DESC LIMIT 3").fetchall()
        if not recent:
            return None
        last = recent[0]
        if last["http"] in (401, 403, 429) or last["error"] in BLOCK_ERRORS:
            return "BLOCKED"
        if last["stage"] == "catalog" and last["error"] and last["try_no"] == 2:
            return "CHECK"
        if len(recent) == 3 and all(row["error"] for row in recent):
            return "CHECK"
        return None
    protocol = head(db)["protocol"]
    item_errs = item_errors_for(protocol)
    block_codes = (BLOCK_ERRORS if protocol == PROTOCOL else AUTH_STOP_ERROR_CODES)
    blocked = db.execute(f"""SELECT 1 FROM trace WHERE finished IS NOT NULL AND
        (http IN (401,403,429) OR error IN ({','.join('?' * len(block_codes))}))
        LIMIT 1""", block_codes).fetchone()
    if blocked:
        return "BLOCKED"
    # S5-04: an in-flight completion stamped earlier than its own start is an abnormal
    # evidence-ordering record, never a normal success; the batch halts as CLOCK.
    inverted = db.execute("SELECT 1 FROM trace WHERE error=? LIMIT 1",
                          (CLOCK_INVERSION,)).fetchone()
    if inverted is not None:
        return "CLOCK"
    # Catalog faults keep their own rule: a failed second catalog attempt is fatal.
    cat = db.execute("""SELECT error,try_no FROM trace WHERE finished IS NOT NULL
                        AND stage='catalog' ORDER BY finished DESC, seq DESC LIMIT 1""").fetchone()
    if cat is not None and cat["error"] and cat["try_no"] == 2:
        return "CHECK"
    # F1 + F6b: the 3-error system streak ignores local INTERRUPTED settlements (F1) and
    # single-item anomalies (F6b). A success still breaks the streak.
    marks = ",".join("?" * len(item_errs))
    recent = db.execute(f"""SELECT error FROM trace WHERE finished IS NOT NULL
        AND coalesce(error,'') != 'INTERRUPTED'
        AND NOT (stage != 'catalog' AND coalesce(error,'') IN ({marks}))
        ORDER BY finished DESC, seq DESC LIMIT 3""", item_errs).fetchall()
    if len(recent) == 3 and all(row["error"] for row in recent):
        return "CHECK"
    # F6b item breaker: consecutive single-item anomalies in completion order. Any
    # success or non-item completion breaks the run; INTERRUPTED does not participate.
    tail = db.execute("""SELECT stage,error FROM trace WHERE finished IS NOT NULL
        AND coalesce(error,'') != 'INTERRUPTED'
        ORDER BY finished DESC, seq DESC LIMIT ?""", (ITEM_BREAKER_CONSECUTIVE,)).fetchall()
    if len(tail) == ITEM_BREAKER_CONSECUTIVE and all(
            row["stage"] != "catalog" and row["error"] in item_errs for row in tail):
        return "CHECK"
    return None


def _restore_v2(db, folder, now):
    from .protocol import decode
    c = head(db)
    width = c["seq_width"]
    require(_is_int(width) and 4 <= width <= 8, "LEDGER_VERSION")
    rows = db.execute("SELECT * FROM trace ORDER BY seq").fetchall()
    require(len(rows) == used(db), "MISSING_JOB")
    unfinished = [r for r in rows if r["finished"] is None]
    require(len(unfinished) <= c["concurrency"], "IN_FLIGHT_LIMIT")
    for r in rows:
        path = Path(folder) / f"events/{r['seq']:0{width}d}.json"
        if r["finished"] is not None:
            ev = json.loads(path.read_bytes())
            require(all(r[k] == v for k, v in ev.items() if k != "result"),
                    "EVENT_CONFLICT")
            if not r["error"]:
                read_body(folder, r, width)
            continue
        if path.exists():
            ev = json.loads(path.read_bytes())
            require(ev["seq"] == r["seq"], "EVENT_ORDER")
            if not ev.get("error"):
                body = read_body(folder, ev, width)
                result, _ = decode(r["stage"], r["appid"], r["arg"], body, ev["finished"],
                                   protocol=c["protocol"])
                require(result == ev["result"], "ORPHAN_CONFLICT")
        else:
            # F4: local settlement of an unsaved in-flight attempt is clamped into the
            # authorized window: never after the deadline, never before its own start.
            settled = min(now, c["deadline"])
            if settled < r["started"]:
                settled = r["started"]
            ev = event(r["seq"], settled, error="INTERRUPTED")
            save(folder, ev, width=width)
        finish(db, folder, ev)
    if c["protocol"] == PROTOCOL_AUTH:
        for r in db.execute("SELECT * FROM trace ORDER BY seq").fetchall():
            dpath = Path(folder) / "diag" / f"{r['seq']:0{width}d}.json"
            if not dpath.is_file():
                diag = default_auth_diag(r)
                if r["error"] is None and r["http"] == 200:
                    # Crash window after L.save(body) but before L.save_auth_diag:
                    # rebuild a whitelist diag whose tag_count matches jobs.result
                    # (tags) so validate_auth_diag and package checks both pass.
                    jrow = db.execute("SELECT result FROM jobs WHERE id=?",
                                      (r["job"],)).fetchone()
                    res = json.loads(jrow["result"]) if jrow and jrow["result"] else None
                    tc = res.get("tags") if isinstance(res, dict) else None
                    diag.update(html_lang="en", has_canonical_app=True, tag_count=tc)
                save_auth_diag(folder, r["seq"], diag, width=width, exist_ok=True)


def restore(db, folder, now):
    """Verify committed evidence and settle all legitimate in-flight reservations.

    Legacy ledgers keep the single trailing in-flight rule. Batch ledgers accept up to
    ``control.concurrency`` unfinished attempts anywhere in the tail, settle every one
    that already has an event file, and mark the rest ``INTERRUPTED`` (retryable).
    """
    require(db.execute("PRAGMA integrity_check").fetchone()[0] == "ok", "INTEGRITY")
    if is_v2(db):
        return _restore_v2(db, folder, now)
    from .protocol import decode
    rows = db.execute("SELECT * FROM trace ORDER BY seq").fetchall()
    require(len(rows) == used(db), "MISSING_JOB")
    for r in rows:
        path = Path(folder) / f"events/{r['seq']:04}.json"
        if r["finished"] is not None:
            ev = json.loads(path.read_bytes())
            require(all(r[k] == v for k, v in ev.items() if k != "result"), "EVENT_CONFLICT")
            if not r["error"]:
                read_body(folder, r)
            continue
        require(r["seq"] == len(rows), "IN_FLIGHT_ORDER")
        if path.exists():
            ev = json.loads(path.read_bytes())
            require(ev["seq"] == r["seq"], "EVENT_ORDER")
            if not ev["error"]:
                body = read_body(folder, ev)
                result, _ = decode(r["stage"], r["appid"], r["arg"], body, ev["finished"])
                require(result == ev["result"], "ORPHAN_CONFLICT")
        else:
            ev = event(r["seq"], now, error="INTERRUPTED")
            save(folder, ev)
        finish(db, folder, ev)


def worker_start(db, now):
    with db:
        c = head(db)
        require(c["status"] not in CLOSED, "CLOSED")
        if is_v2(db):
            # S5-04: a worker never records a start earlier than the batch start.
            # N2: nor earlier than ``last_wall``, the high-water mark of every recorded
            # start and finish, so a resume after a tolerated wall step-back cannot
            # record a worker start before the previous evidence timestamp (which made
            # the reported resume pause negative).
            low = c["started"] if c["started"] > c["last_wall"] else c["last_wall"]
            if now < low:
                now = low
        db.execute("UPDATE workers SET outcome='ABNORMAL' WHERE outcome IS NULL")
        worker = db.execute("INSERT INTO workers(pid,started,start_used) VALUES(?,?,?)",
                            (os.getpid(), now, used(db))).lastrowid
        db.execute("UPDATE control SET status='RUNNING', stopped=NULL, reason=NULL")
    return worker


def worker_stop(db, worker, outcome, now, reason=None):
    with db:
        if is_v2(db):
            # S5-04: the end of a worker and the batch stop instant may not precede the
            # worker start or any evidence timestamp (last_wall is the high-water mark of
            # every recorded start and finish). A wall clock that stepped back while the
            # worker was running is clamped up to that mark so the ledger stays verifiable.
            c = head(db)
            row = db.execute("SELECT started FROM workers WHERE id=?", (worker,)).fetchone()
            require(row is not None, "WORKER_ID")
            low = max(row["started"], c["started"], c["last_wall"])
            if now < low:
                now = low
        db.execute("UPDATE workers SET ended=?,end_used=?,outcome=? WHERE id=?",
                   (now, used(db), outcome, worker))
        db.execute("""UPDATE control SET status=?,stopped=?,reason=?,
                      interrupted=max(interrupted,?)""",
                   (outcome, now, reason, int(outcome == "PAUSE_TEST")))


def status(db):
    c = dict(head(db))
    n = used(db)
    if is_v2(db):
        wall, mono = time.time(), time.monotonic()
        summary = dict(run=c["run"], state=c["status"], reason=c["reason"], used=n,
                       max_calls=c["max_calls"], remaining=c["max_calls"] - n,
                       start=c["started"], deadline=c["deadline"],
                       remaining_s=max(0, round(left(c, wall, mono), 1)),
                       stopped=c["stopped"], interrupted=c["interrupted"],
                       mode=c["mode"], concurrency=c["concurrency"],
                       window_s=c["window_s"], reserve_s=c["reserve_s"],
                       config_sha256=c["config_sha256"], pending=c["pending"],
                       seq_width=c["seq_width"],
                       workers=[dict(w) for w in db.execute("SELECT * FROM workers")],
                       lanes={r["lane"]: dict(count=r["count"],
                                              last_started=r["last_started"])
                              for r in db.execute("SELECT * FROM lane_state")})
    else:
        summary = dict(run=RUN, state=c["status"], reason=c["reason"], used=n,
                       remaining=MAX_CALLS - n, start=c["started"], deadline=c["deadline"],
                       remaining_s=max(0, round(left(c, time.time(), time.monotonic()), 1)),
                       stopped=c["stopped"], interrupted=c["interrupted"],
                       workers=[dict(w) for w in db.execute("SELECT * FROM workers")])
    summary["queue"] = dict(db.execute("SELECT state,count(*) FROM jobs GROUP BY state"))
    summary["attempts"] = [dict(r) for r in db.execute("""SELECT stage,count(*) AS n,
        sum(finished IS NOT NULL AND error IS NULL) AS valid, sum(error IS NOT NULL) AS bad,
        sum(try_no=2) AS retry FROM trace GROUP BY stage""")]
    summary["last"] = [dict(r) for r in db.execute("""SELECT seq,stage,appid,arg,http,error,
        retry_after,finished FROM trace ORDER BY seq DESC LIMIT 2""")]
    summary["failures"] = [dict(r) for r in db.execute("""SELECT stage,error,count(*) AS n
        FROM trace WHERE error IS NOT NULL GROUP BY stage,error""")]
    return summary
