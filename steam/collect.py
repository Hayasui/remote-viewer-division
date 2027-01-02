"""The sole online entry point. Fixed grant, fixed workspace, never follows redirects."""
from __future__ import annotations

import http.client
import json
import math
import os
import random
import re
import socket
import ssl
import subprocess
import sys
import threading
import time
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor
from concurrent.futures import wait as futures_wait
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from html.parser import HTMLParser
from pathlib import Path
from urllib.parse import quote, unquote, urljoin, urlsplit

if __name__ == "__main__" and __package__ is None:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from steam import ALLOWED_PROTOCOLS, PROTOCOL, PROTOCOL_AUTH, RUN
from steam import batch as B
from steam import ledger as L
from steam import plan as PLAN
from steam import protocol as P
from steam.protocol import (API, CATALOG, Invalid, decode, digest, endpoint, packed,
                            parse_json, require)

MARKER = L.AREA.with_suffix(".once")
MAX_BODY = 16 * 1024 * 1024


def retry_seconds(value, now):
    if not value:
        return None
    if value.isdecimal() and len(value) <= 9:
        return int(value)
    try:
        return max(0, math.ceil(parsedate_to_datetime(value).timestamp() - now))
    except (ValueError, TypeError, OverflowError, OSError):
        return None


def _parse_credentials(data):
    """Legacy bare key or ordered Key1: / Key2: lines. Never rotate on errors."""
    data = data.removeprefix(b"\xef\xbb\xbf").strip()
    if re.fullmatch(rb"[a-fA-F0-9]{32}", data):
        return (data,)
    match = re.fullmatch(
        rb"Key1:[ \t]*([a-f0-9]{32})[ \t]*\r?\n"
        rb"[ \t]*Key2:[ \t]*([a-f0-9]{32})", data, re.I)
    require(match and match[1].lower() != match[2].lower(), "CREDENTIAL")
    return match.groups()


def _credentials():
    path = L.BASE / "Steam API Key.txt"
    try:
        require(path.is_file() and not path.is_symlink() and path.resolve() == path,
                "CREDENTIAL")
        with path.open("rb") as stream:
            data = stream.read(257)
    except OSError:
        raise Invalid("CREDENTIAL") from None
    require(len(data) <= 256, "CREDENTIAL")
    return _parse_credentials(data)


def context():
    tls = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    tls.load_default_certs()
    return tls


def get_once(job, tls, control):
    """No redirects, proxies, cookies, URL auth, retry library or request dumps."""
    stage = job["stage"]
    host, path = endpoint(stage, job["appid"], job["arg"])
    headers = {"User-Agent": "RV-Steam-local-sample/1.0", "Accept-Encoding": "identity",
               "Connection": "close"}
    keys = ()
    if stage == "catalog":
        require(host == API and path.startswith(CATALOG + "?"), "SECRET_GUARD")
        keys = _credentials()
        headers["x-webapi-key"] = keys[0]
    timeout = 22 if stage == "catalog" else 12
    connection = http.client.HTTPSConnection(host, port=443, context=tls, timeout=timeout)
    connection.set_debuglevel(0)
    try:
        require(L.left(control, time.time(), time.monotonic()) > timeout + 3, "TIME")
        connection.request("GET", path, headers=headers)
        with connection.getresponse() as response:
            code = response.status
            retry = retry_seconds(response.getheader("Retry-After"), time.time())
            if code != 200:
                return code, retry, None
            require(response.getheader("Content-Encoding", "identity") == "identity",
                    "ENCODING")
            expected = response.length
            body = response.read(MAX_BODY + 1)
            require(len(body) <= MAX_BODY and (expected is None or expected == len(body)),
                    "BODY_LENGTH")
            if keys:
                lowered = body.lower()
                require(all(key.lower() not in lowered for key in keys), "SECRET_GUARD")
            return code, retry, body
    finally:
        connection.close()
        headers.clear()
        keys = ()


BLOCK_HTTP = (401, 403, 429)


def _reserved_start(control):
    """S5-04: the reserved wall start of this attempt for a v2 control snapshot.

    ``ledger.reserve`` stores ``last_wall = max(last_wall, started)`` and dispatch never
    starts before the high-water mark, so the snapshot taken right after ``reserve``
    carries the attempt's own ``started`` in ``last_wall``. Legacy controls (no
    ``window_s``) and empty test controls return ``None`` and keep their old behaviour.
    """
    if control is None:
        return None
    try:
        if L._field(control, "window_s", None) is None:
            return None
        return control["last_wall"]
    except (KeyError, IndexError, TypeError):
        return None


class _DispatchGuard:
    """N1: shared block/start bookkeeping between the scheduler and its worker threads.

    ``lock`` serialises the scheduler's "check stop, take started, update max_reserved"
    step with a worker's "set stop, take completion" step. ``max_reserved`` is the
    high-water mark of every reservation start published by the scheduler; it is never
    held while a transport call runs, so requests still overlap freely.
    """

    __slots__ = ("lock", "stop", "max_reserved")

    def __init__(self):
        self.lock = threading.Lock()
        self.stop = threading.Event()
        self.max_reserved = None

    def mark_block(self, reserved):
        """F3 + N1: set the stop flag first, then stamp a real block completion.

        Under the guard lock the flag is set *before* the completion instant is taken
        (F3). The instant is clamped up to ``max_reserved`` (and the attempt's own
        reserved start) so that, with several requests in flight and a tolerated wall
        step-back, every reservation made before the block was observed still satisfies
        ``started <= block finished``. Every published start passed the window check
        just before it was taken, so the clamped completion still fits the deadline.
        """
        with self.lock:
            self.stop.set()
            completed = time.time()
            high = self.max_reserved
        if high is not None and completed < high:
            completed = high
        if reserved is not None and completed < reserved:
            completed = reserved
        return completed


def _block_completion(stop, guard, reserved):
    """Completion instant for a real block signal (N1); never downgraded to CLOCK_INVERSION."""
    if guard is not None:
        return guard.mark_block(reserved)
    if stop is not None:
        stop.set()
    completed = time.time()
    if reserved is not None and completed < reserved:
        completed = reserved
    return completed


def attempt(job, seq, tls, control, transport=get_once, stop=None, guard=None):
    """Only safe status codes escape the transport boundary.

    F3: ``stop`` is an optional shared ``threading.Event``. It is set *before* the
    completion timestamp of any 401/403/429 or ``BLOCK_ERRORS`` result is taken, so the
    main thread can refuse to reserve any request that could start after the block.
    A worker that reaches this function after the event is already set skips the
    transport entirely and records a local ``INTERRUPTED`` settlement (the journal
    keeps the earlier reservation; the job becomes retryable ``wait`` on try 1 or
    ``failed`` on try 2, and the block still closes the batch).

    S5-04: for a v2 ledger the wall clock may step back while a request is in flight.
    If the completion instant reads earlier than the attempt's own reserved start, the
    result is never stored as normal success evidence: no body, no result and no wire
    digest are kept; the attempt is settled as a zero-length abnormal error record
    ``ledger.CLOCK_INVERSION`` stamped at the reserved start (so ``started <= finished``
    still holds), and ``halt_reason`` closes the batch as ``CLOCK``. A local
    ``INTERRUPTED`` settlement taken after the stop event is clamped up to the reserved
    start for the same ordering reason.

    N1: a real block signal (401/403/429 or a ``BLOCK_ERRORS`` code/reason) is never
    rewritten as ``CLOCK_INVERSION``. Its completion is taken through
    ``_block_completion``: when ``guard`` (the scheduler's ``_DispatchGuard``) is given
    the stop flag is set and the completion instant is taken under the same lock the
    scheduler uses, clamped up to the shared reservation high-water mark. A non-block
    completion that reads earlier than its own reserved start still becomes
    ``CLOCK_INVERSION`` as above.
    """
    code = retry = wire = None
    reserved = _reserved_start(control)
    if stop is not None and stop.is_set():
        # F3: the block was already observed before this worker thread reached the
        # transport (it was reserved earlier, while the blocker was still in flight).
        # Do not issue the external request; settle locally as the retryable
        # INTERRUPTED record used by crash recovery. No response, no Location.
        finished = time.time()
        if reserved is not None and finished < reserved:
            finished = reserved
        return L.event(seq, finished, None, "INTERRUPTED"), None
    try:
        code, retry, wire = transport(job, tls, control)
        if code in BLOCK_HTTP:
            # N1: a real block response keeps its status and error code even when the
            # wall clock stepped back while it was in flight.
            completed = _block_completion(stop, guard, reserved)
            return L.event(seq, completed, code, f"HTTP_{code}", retry), None
        completed = time.time()
        if reserved is not None and completed < reserved:
            return L.event(seq, reserved, None, L.CLOCK_INVERSION), None
        if code != 200:
            return L.event(seq, completed, code, f"HTTP_{code}", retry), None
        result, body = decode(job["stage"], job["appid"], job["arg"], wire, completed)
        return L.event(seq, completed, code, wire=wire, result=result), body
    except Invalid as exc:
        reason = exc.args[0]
    except ssl.SSLCertVerificationError:
        reason = "TLS"
    except TimeoutError:
        reason = "TIMEOUT"
    except (http.client.HTTPException, OSError):
        reason = "TRANSPORT"
    except Exception:
        reason = "INTERNAL"
    if reason in L.BLOCK_ERRORS or code in BLOCK_HTTP:
        # N1: block-class failures (e.g. CHALLENGE, TLS, CREDENTIAL, INTERNAL) keep their
        # real error code and are likewise never downgraded to CLOCK_INVERSION.
        completed = _block_completion(stop, guard, reserved)
        return L.event(seq, completed, code, reason, retry, wire=wire), None
    completed = time.time()
    if reserved is not None and completed < reserved:
        return L.event(seq, reserved, None, L.CLOCK_INVERSION), None
    return L.event(seq, completed, code, reason, retry, wire=wire), None


def print_status(db):
    print(packed(L.status(db)).decode(), flush=True)


def work(db, folder, worker, tls):
    while True:
        now = time.time()
        stop = L.check_limits(db, now, time.monotonic()) or L.halt_reason(db)
        if stop:
            return stop
        if L.used(db) >= L.INTERRUPT_AT and not L.head(db)["interrupted"]:
            return "PAUSE_TEST"
        choice = L.pick(db, now)
        if choice is None:
            if db.execute("SELECT 1 FROM jobs WHERE state='flying'").fetchone():
                return "CHECK"
            if not db.execute("SELECT 1 FROM sample WHERE cohort='random'").fetchone():
                return "CHECK"
            if not db.execute("SELECT 1 FROM sample WHERE cohort='anchor_end'").fetchone():
                with db:
                    L.add_sample(db, "anchor_end", [413150])
                continue
            return "DONE"
        job, delay, gap, pending = choice
        if delay > 0:
            time.sleep(min(delay, 1.0))
            continue
        seq = L.reserve(db, job, worker, time.time(), time.monotonic(), gap, pending)
        ev, body = attempt(job, seq, tls, L.head(db))
        L.save(folder, ev, body)
        L.finish(db, folder, ev)
        if seq % 100 == 0 or ev["error"] or job["stage"] == "catalog":
            print(packed(dict(seq=seq, stage=job["stage"], http=ev["http"],
                              error=ev["error"], backlog=pending)).decode(), flush=True)


def run(action):
    if action == "status":
        if not L.AREA.exists():
            print("NOT_STARTED" if not MARKER.exists() else "MISSING_LEDGER")
            return 0
        db = L.connect(readonly=True)
        try:
            print_status(db)
        finally:
            db.close()
        return 0
    require(action in ("start", "resume"), "COMMAND")
    require(sys.flags.isolated and sys.flags.dont_write_bytecode, "ISOLATION")
    require(L.AREA.parent.resolve() == L.AREA.parent and L.AREA.resolve() == L.AREA,
            "WORKSPACE")
    if action == "start":
        require(not MARKER.exists() and not L.AREA.exists(), "ALREADY_STARTED")
        require(datetime.now(timezone.utc).date().isoformat() == "2026-12-22", "GRANT_DATE")
        now, mono = time.time(), time.monotonic()
        L.persist(MARKER, packed(dict(run=RUN, start=now, mono=mono)))
        L.create(L.AREA, now, mono)
    with L.exclusive(L.AREA):
        db = L.connect()
        timer = None
        try:
            c = L.head(db)
            require(MARKER.read_bytes() == packed(dict(run=RUN, start=c["started"],
                                                       mono=c["mono"])), "MARKER")
            require(c["status"] not in L.CLOSED, "CLOSED")
            remaining = L.left(c, time.time(), time.monotonic())
            if remaining > 2:
                timer = threading.Timer(remaining - 1, os._exit, args=(124,))
                timer.daemon = True
                timer.start()
            L.restore(db, L.AREA, time.time())
            worker = L.worker_start(db, time.time())
            try:
                outcome = work(db, L.AREA, worker, context())
            except KeyboardInterrupt:
                outcome = "PAUSED"
            except Invalid as exc:
                outcome = exc.args[0] if exc.args[0] in L.CLOSED else "CHECK"
            L.worker_stop(db, worker, outcome, time.time())
            print_status(db)
            return 75 if outcome in ("PAUSE_TEST", "PAUSED") else (
                0 if outcome in ("DONE", "COUNT", "TIME") else 2)
        finally:
            if timer:
                timer.cancel()
            db.close()


# ---------------------------------------------------------------------------
# Production batch mode: --config <json> start / resume / status
# ---------------------------------------------------------------------------

def batch_paths(cfg):
    """Each batch owns ``_scratch/<batch_id>/`` and ``_scratch/<batch_id>.once``."""
    scratch = L.AREA.parent.resolve()
    folder = scratch / cfg.batch_id
    marker = scratch / (cfg.batch_id + ".once")
    require(folder.parent == scratch and marker.parent == scratch and
            folder.name == cfg.batch_id and marker.name == cfg.batch_id + ".once",
            "WORKSPACE")
    return folder, marker


def _marker_payload(batch_id, config_sha256, start, mono):
    return packed(dict(batch_id=batch_id, config_sha256=config_sha256,
                       start=start, mono=mono))


PLAN_MODES = ("shard", "incremental", "retry_gap", "bench")
PLAN_ITEM_FIELDS = ("ordinal", "appid", "cohort", "force_full", "target_stages")


def resolve_plan_path(cfg, folder):
    """Locate the authorized plan exactly as ``package.seal_shard`` will look for it."""
    listed = Path(cfg.plan_path)
    if listed.is_absolute():
        return listed
    candidates = [L.BASE / listed, Path(folder).parent / listed]
    return next((path for path in candidates if path.is_file()), candidates[0])


def _plan_cohorts(document, mode):
    """Allowed item cohorts for one plan kind; rejects mismatched kind metadata."""
    if mode == "shard":
        if "cohort" in document:
            require(document["cohort"] == "shard", "PLAN_COHORT")
        return ("shard",)
    if mode == "incremental":
        require("cohort" not in document, "PLAN_COHORT")
        return ("update", "rescan", "new")
    if mode == "retry_gap":
        if "cohort" in document:
            require(document["cohort"] == "retry_gap", "PLAN_COHORT")
        return ("retry_gap",)
    tier = document.get("tier")
    require(type(tier) is int and tier in PLAN.TIERS, "PLAN_COHORT")
    cohort = f"bench_c{tier}"
    require(document.get("cohort") == cohort, "PLAN_COHORT")
    return (cohort,)


def _validate_plan_summary(document, mode, items, counts):
    """Cross-check optional plan.py summary fields against the parsed items."""
    if mode == "shard":
        if "count" in document:
            require(type(document["count"]) is int and document["count"] == len(items),
                    "PLAN_DOCUMENT")
        if "first_appid" in document:
            require(type(document["first_appid"]) is int and
                    document["first_appid"] == items[0]["appid"], "PLAN_DOCUMENT")
        if "last_appid" in document:
            require(type(document["last_appid"]) is int and
                    document["last_appid"] == items[-1]["appid"], "PLAN_DOCUMENT")
    elif mode == "incremental":
        if "counts" in document:
            declared = document["counts"]
            require(isinstance(declared, dict) and set(declared) <= {"update", "rescan", "new"}
                    and all(type(declared.get(name)) is int and declared[name] == counts[name]
                            for name in ("update", "rescan", "new")), "PLAN_DOCUMENT")
    elif mode == "retry_gap":
        if "counts" in document:
            declared = document["counts"]
            require(isinstance(declared, dict) and set(declared) == {"retry_gap"} and
                    type(declared["retry_gap"]) is int and
                    declared["retry_gap"] == len(items), "PLAN_DOCUMENT")
        if "overlaps" in document:
            overlaps = document["overlaps"]
            require(isinstance(overlaps, list) and len(overlaps) == len(items) and all(
                isinstance(row, dict) and row.get("appid") == item["appid"] and
                isinstance(row.get("also_in"), list) and
                all(type(name) is str and name in PLAN.BASE_COHORTS
                    for name in row["also_in"])
                for row, item in zip(overlaps, items)), "PLAN_DOCUMENT")
    else:
        if "size" in document:
            require(type(document["size"]) is int and document["size"] == len(items),
                    "PLAN_DOCUMENT")


def validate_plan(document, cfg):
    """Structural check of one ``rv-steam-plan-1`` document against its batch config.

    Every item must carry the five ledger-mirroring fields. Ordinals restart at 1 per
    cohort and rise by one in plan order; AppIDs are unique inside a cohort. Cohort
    names follow the planner: ``shard``; ``update``/``rescan``/``new``;
    ``retry_gap`` with its target token list; ``bench_c<1|2|4>`` matching ``tier``.
    Returns the validated item list.
    """
    require(isinstance(document, dict) and document.get("schema") == PLAN.PLAN_SCHEMA,
            "PLAN_SCHEMA")
    if "protocol" in document:
        require(document["protocol"] == getattr(cfg, "protocol", PROTOCOL), "PROTOCOL")
    require(document.get("kind") == cfg.mode, "PLAN_KIND")
    require(document.get("batch_id") == cfg.batch_id, "PLAN_BATCH_ID")
    require(document.get("mode") == cfg.mode, "PLAN_MODE")
    items = document.get("items")
    require(isinstance(items, list) and bool(items), "PLAN_ITEMS")
    cohorts = _plan_cohorts(document, cfg.mode)
    ordinals = {cohort: 0 for cohort in cohorts}
    appids = {cohort: set() for cohort in cohorts}
    for item in items:
        require(isinstance(item, dict) and
                all(field in item for field in PLAN_ITEM_FIELDS), "PLAN_ITEM")
        extra = set(item) - set(PLAN_ITEM_FIELDS)
        if cfg.mode == "retry_gap":
            require(extra <= {"overlaps"}, "PLAN_ITEM")
            if "overlaps" in item:
                require(isinstance(item["overlaps"], list) and all(
                    type(name) is str and name in PLAN.BASE_COHORTS
                    for name in item["overlaps"]), "PLAN_ITEM")
        else:
            require(not extra, "PLAN_ITEM")
        ordinal, appid, cohort = item["ordinal"], item["appid"], item["cohort"]
        force_full, targets = item["force_full"], item["target_stages"]
        require(type(ordinal) is int and ordinal >= 1, "PLAN_ORDINAL")
        require(type(appid) is int and appid > 0, "PLAN_APPID")
        require(type(cohort) is str and cohort in cohorts, "PLAN_COHORT")
        require(type(force_full) is int and force_full in (0, 1), "PLAN_FORCE_FULL")
        if cohort == "retry_gap":
            require(force_full == 0, "PLAN_FORCE_FULL")
            require(isinstance(targets, list) and bool(targets) and all(
                type(token) is str and token in L.TARGET_TOKENS for token in targets) and
                len(set(targets)) == len(targets), "PLAN_TARGET_STAGES")
            if getattr(cfg, "protocol", PROTOCOL) == PROTOCOL_AUTH:
                require(targets == ["html"], "TARGET_STAGES")
        elif cohort == "update":
            require(force_full == 1, "PLAN_FORCE_FULL")
            require(targets is None or (isinstance(targets, list) and
                    targets == list(L.UPDATE_SKIP_HTML_TARGETS)), "PLAN_TARGET_STAGES")
        else:
            require(targets is None, "PLAN_TARGET_STAGES")
            require(force_full == 0, "PLAN_FORCE_FULL")
        require(ordinal == ordinals[cohort] + 1, "PLAN_ORDINAL")
        require(appid not in appids[cohort], "PLAN_APPID")
        ordinals[cohort] = ordinal
        appids[cohort].add(appid)
    _validate_plan_summary(document, cfg.mode, items, ordinals)
    return items


def load_plan(cfg, folder, *, required):
    """Read and validate the authorized plan for a non-sample batch.

    Returns ``(items, bytes)`` or ``(None, None)`` for the unchanged ``mode=sample``
    path, for the plan-less 0-sample ``mode=catalog`` directory snapshot batch and for a
    direct plan-less ``begin_batch`` call that does not require a plan.
    The digest is checked before parsing, then canonical JSON and structure.
    """
    if cfg.mode in ("sample", "catalog"):
        require(cfg.plan_sha256 is None, "PLAN_MISMATCH")
        return None, None
    if cfg.plan_sha256 is None:
        require(not required, "PLAN_REQUIRED")
        return None, None
    path = resolve_plan_path(cfg, folder)
    require(path.is_file(), "PLAN_MISSING")
    try:
        data = path.read_bytes()
    except OSError:
        raise Invalid("PLAN_MISSING") from None
    require(digest(data) == cfg.plan_sha256, "PLAN_MISMATCH")
    try:
        document = parse_json(data)
    except Invalid:
        raise Invalid("PLAN_JSON") from None
    require(packed(document) == data, "PLAN_MISMATCH")
    return validate_plan(document, cfg), data


def begin_batch(cfg, *, now=None, mono=None, require_plan=False, check_credentials=False):
    """Create the write-once marker and the batch ledger. Never overwrites a batch.

    For ``shard``/``incremental``/``retry_gap``/``bench`` with an authorized plan, the
    plan is located like ``package.seal_shard`` does, digest-checked and validated
    before anything is written; its items become the ``sample`` rows and initial
    ``jobs`` and its exact bytes are kept write-once as ``plan.json`` in the batch
    folder. ``sample`` and the plan-less ``catalog`` snapshot mode write no plan and
    no sample rows; ``catalog`` only queues the catalog page task. ``require_plan`` is set by the ``collect.py --config ... start`` path so a
    plan-less non-sample authorization stops with ``PLAN_REQUIRED``; direct callers that
    omit it keep the legacy plan-less v2 ledger used by the B1 scheduler tests.
    """
    require(isinstance(cfg, B.BatchConfig), "CONFIG_TYPE")
    folder, marker = batch_paths(cfg)
    now = time.time() if now is None else now
    mono = time.monotonic() if mono is None else mono
    cfg.check_window(now)
    require(not marker.exists() and not folder.exists(), "ALREADY_STARTED")
    # Never let the hard deadline outlive the authorization window.
    effective = min(float(cfg.window_seconds), cfg.valid_until_epoch - now)
    require(effective > cfg.reserve_seconds, "GRANT_WINDOW")
    items, plan_bytes = load_plan(cfg, folder, required=require_plan)
    if check_credentials and cfg.fetch_catalog:
        # Validate before consuming a one-shot marker. Offline transports never read keys.
        _credentials()
    L.persist(marker, _marker_payload(cfg.batch_id, cfg.config_sha256, now, mono))
    try:
        # L.create removes its own half-created folder when anything inside fails.
        L.create(folder, now, mono, config=cfg, window_s=effective,
                 plan_items=items, plan_bytes=plan_bytes)
    except BaseException:
        try:
            marker.unlink()
        except OSError:
            pass
        raise
    return folder, marker


def _perform(job, seq, tls, control, folder, width, transport, stop=None, guard=None,
             auth_creds=None):
    """Worker-thread part: network transport or fake, then write-once evidence files."""
    proto = control.get("protocol", PROTOCOL) if isinstance(control, dict) \
        else control["protocol"]
    if proto == PROTOCOL_AUTH:
        ev, body, diag = attempt_auth(job, seq, tls, control, transport,
                                      creds=auth_creds,
                                      stop=stop, guard=guard)
        L.save(folder, ev, body, width=width)
        L.save_auth_diag(folder, seq, diag, width=width)
        return ev
    ev, body = attempt(job, seq, tls, control, get_once if transport is None else transport,
                       stop=stop, guard=guard)
    L.save(folder, ev, body, width=width)
    return ev


def work_batch(db, folder, cfg, worker, tls=None, transport=None, verbose=True,
               auth_creds=None):
    """Scheduler loop for a v2 ledger with up to ``cfg.concurrency`` (1/2/4) flights.

    SQLite is touched only by this main thread (serialised single connection); worker
    threads run the injectable transport plus write-once file persistence for their own
    sequence number. Catalog pages are a strict serial barrier. On BLOCKED / CHECK /
    TIME / COUNT / PAUSE_TEST / KeyboardInterrupt no new job is reserved; in-flight
    requests are drained, settled and only then is the worker closed.

    S5-04: reservations are made only when the wall clock is at or after
    ``ledger.dispatch_floor`` (batch start, current worker start and the ``last_wall``
    evidence high-water mark). While a tolerated step-back leaves the wall clock below
    that floor the loop waits briefly instead of reserving; the monotonic/absolute
    remaining time still bounds the wait. An in-flight completion stamped earlier than
    its own reserved start is settled by ``attempt`` as ``CLOCK_INVERSION`` and closes
    the batch as ``CLOCK`` after draining.

    N3: that wait only guards dispatching. When nothing is in flight and nothing is
    pending the loop finishes (including the sample anchor top-up branch or ``DONE``)
    before consulting the floor, so a step-back after the last completion can neither
    idle the loop nor let the wait cross the reserve line and turn a finished batch
    into ``TIME``.

    N1: ``_DispatchGuard`` pairs the stop event with a ``max_reserved`` high-water mark
    under one lock. The scheduler holds the lock while it re-checks the stop flag, takes
    the start instant, enforces the dispatch floor and publishes the new high-water
    mark; a worker that receives a block sets the flag and takes its completion instant
    under the same lock, clamped up to the high-water mark. The lock is never held
    across a transport call, so requests still run concurrently.
    """
    c0 = L.head(db)
    require(L.is_v2(db), "LEDGER_VERSION")
    proto = c0["protocol"]
    width = c0["seq_width"]
    concurrency = c0["concurrency"]
    auth_creds_local = None
    if proto == PROTOCOL_AUTH:
        require(cfg.protocol == PROTOCOL_AUTH and concurrency == 1 and
                c0["fetch_catalog"] == 0 and cfg.mode == "retry_gap",
                "CONFIG_PROTOCOL")
        if auth_creds is not None:
            auth_creds_local = dict(auth_creds)
        elif transport is None:
            auth_creds_local = cred_load()
        send = transport if transport is not None else (
            lambda job, tls_, ctrl_: get_once_auth(job, tls_, ctrl_,
                                                   creds=auth_creds_local))
    else:
        send = get_once if transport is None else transport
    worker_row = db.execute("SELECT started FROM workers WHERE id=?", (worker,)).fetchone()
    require(worker_row is not None, "WORKER_ID")
    worker_started = worker_row["started"]
    executor = ThreadPoolExecutor(max_workers=concurrency)
    inflight = {}
    outcome = None
    # F3 + N1: workers set the stop flag before stamping a block result; the main thread
    # never reserves a request after it could have started later than the block
    # completion. The guard lock orders both sides and carries max_reserved.
    guard = _DispatchGuard()
    stop_dispatch = guard.stop

    def submit(row, seq, control_snapshot):
        job = {key: row[key] for key in ("id", "cohort", "appid", "stage", "arg")}
        future = executor.submit(_perform, job, seq, tls, control_snapshot,
                                 folder, width, send, stop_dispatch, guard,
                                 auth_creds_local)
        inflight[future] = (job, seq)

    def harvest(futures):
        nonlocal outcome
        for future in futures:
            job, seq = inflight.pop(future, (None, None))
            if job is None:
                continue
            try:
                ev = future.result()
            except Invalid as exc:
                code = exc.args[0] if exc.args else "CHECK"
                if outcome is None:
                    outcome = code if code in L.CLOSED else "CHECK"
                continue
            except Exception:
                if outcome is None:
                    outcome = "CHECK"
                continue
            try:
                L.finish(db, folder, ev)
            except Invalid as exc:
                code = exc.args[0] if exc.args else "CHECK"
                if outcome is None:
                    outcome = code if code in L.CLOSED else "CHECK"
                continue
            if verbose and (seq % 100 == 0 or ev["error"] or job["stage"] == "catalog"):
                print(packed(dict(seq=seq, stage=job["stage"], http=ev["http"],
                                  error=ev["error"])).decode(), flush=True)

    def drain():
        while inflight:
            done, _ = futures_wait(list(inflight), timeout=0.2,
                                   return_when=FIRST_COMPLETED)
            if done:
                harvest(done)

    try:
        while True:
            now, mono = time.time(), time.monotonic()
            stop = L.check_limits(db, now, mono) or L.halt_reason(db)
            if stop is None and outcome is not None:
                stop = outcome
            head = L.head(db)
            if stop is None and cfg.interrupt_at is not None and \
                    L.used(db) >= cfg.interrupt_at and not head["interrupted"]:
                stop = "PAUSE_TEST"
            if stop:
                outcome = stop
                break
            done = [future for future in inflight if future.done()]
            if done:
                harvest(done)
                continue
            head = L.head(db)
            pending = head["pending"]
            # N3: the dispatch floor only guards work that still needs a reservation.
            # With nothing in flight and nothing pending the loop goes straight to the
            # finish check below (DONE or the sample anchor top-up); waiting here for a
            # stepped-back wall clock would idle until it catches up and could let the
            # monotonic window cross the reserve line, turning DONE into TIME.
            if inflight or pending:
                floor = L.dispatch_floor(head, worker_started)
                if now < floor:
                    # S5-04: the wall clock stepped back below the batch start, the
                    # current worker start or the last recorded evidence timestamp. Do
                    # not reserve now; wait for the wall clock to catch up. The monotonic
                    # window keeps running, so check_limits still bounds this wait.
                    time.sleep(min(floor - now, 0.05))
                    continue
            free = concurrency - len(inflight)
            ready, wait = [], None
            if free > 0:
                ready, wait, pending = L.pick_many(db, now, free)
            if stop_dispatch.is_set():
                ready = []  # F3: a block was observed; only drain remains
            if ready:
                try:
                    for row, gap in ready:
                        with guard.lock:
                            # N1: the same critical section as _DispatchGuard.mark_block().
                            # Re-check the stop flag, take the start instant, enforce the
                            # S5-04 dispatch floor and publish the reservation high-water
                            # mark before any worker can stamp a block completion. The
                            # lock is released before reserve()/submit() so network calls
                            # are never serialised.
                            if guard.stop.is_set():
                                break
                            started, started_mono = time.time(), time.monotonic()
                            if started < L.dispatch_floor(L.head(db), worker_started):
                                break  # S5-04: wall stepped behind the floor mid-wave
                            if guard.max_reserved is None or started > guard.max_reserved:
                                guard.max_reserved = started
                        seq = L.reserve(db, row, worker, started, started_mono, gap, pending)
                        submit(row, seq, dict(L.head(db)))
                except Invalid as exc:
                    code = exc.args[0] if exc.args else "CHECK"
                    outcome = code if code in L.CLOSED else "CHECK"
                    break
                continue
            if not inflight:
                # Nothing ready and nothing flying: finish only when truly empty.
                if pending == 0 and wait is None:
                    if cfg.mode == "sample" and cfg.fetch_catalog:
                        if not db.execute(
                                "SELECT 1 FROM sample WHERE cohort='random'").fetchone():
                            outcome = "CHECK"
                            break
                        if cfg.include_anchors and not db.execute(
                                "SELECT 1 FROM sample WHERE cohort='anchor_end'").fetchone():
                            with db:
                                L.add_sample(db, "anchor_end", [413150])
                            continue
                    outcome = "DONE"
                    break
                if wait is None:
                    outcome = "CHECK"
                    break
            timeout = 0.5 if wait is None else min(max(wait, 0.0), 0.5)
            if inflight:
                done, _ = futures_wait(list(inflight), timeout=timeout,
                                       return_when=FIRST_COMPLETED)
                if done:
                    harvest(done)
            else:
                time.sleep(timeout)
    except KeyboardInterrupt:
        outcome = "PAUSED"
    drain()
    if outcome is None:
        outcome = "CHECK"
    executor.shutdown(wait=True)
    if auth_creds_local is not None:
        for key in list(auth_creds_local):
            auth_creds_local[key] = ""
        auth_creds_local.clear()
    return outcome


def run_batch(folder, cfg, *, tls=None, transport=None, hard_timer=True, verbose=True,
              auth_creds=None):
    """Resume or continue an existing batch under the exclusive workspace lock."""
    folder = Path(folder)
    expected_folder, marker = batch_paths(cfg)
    require(folder.resolve() == expected_folder, "WORKSPACE")
    if transport is None and tls is None:
        tls = context()
    with L.exclusive(folder):
        db = L.connect(folder)
        timer = None
        try:
            require(L.is_v2(db), "LEDGER_VERSION")
            c = L.head(db)
            require(c["run"] == cfg.batch_id and
                    c["config_sha256"] == cfg.config_sha256 and
                    c["config_json"] == cfg.config_json, "CONFIG_MISMATCH")
            expected = _marker_payload(cfg.batch_id, cfg.config_sha256,
                                       c["started"], c["mono"])
            require(marker.exists() and marker.read_bytes() == expected, "MARKER")
            require(c["status"] not in L.CLOSED, "CLOSED")
            if cfg.mode == "catalog":
                # S5-03: under the exclusive lock, after the configuration check and
                # before restore/worker_start or any dispatch, a catalog snapshot ledger
                # must still have zero samples and only legal catalog jobs.
                L.require_catalog_only(db)
            wall, mono = time.time(), time.monotonic()
            cfg.check_window(wall)
            remaining = L.left(c, wall, mono)
            if hard_timer and remaining > 2:
                timer = threading.Timer(remaining - 1, os._exit, args=(124,))
                timer.daemon = True
                timer.start()
            L.restore(db, folder, time.time())
            worker = L.worker_start(db, time.time())
            try:
                outcome = work_batch(db, folder, cfg, worker, tls, transport,
                                     verbose=verbose, auth_creds=auth_creds)
            except KeyboardInterrupt:
                outcome = "PAUSED"
            except Invalid as exc:
                outcome = exc.args[0] if exc.args[0] in L.CLOSED else "CHECK"
            L.worker_stop(db, worker, outcome, time.time())
            if verbose:
                print_status(db)
            return 75 if outcome in ("PAUSE_TEST", "PAUSED") else (
                0 if outcome in ("DONE", "COUNT", "TIME") else 2)
        finally:
            if timer:
                timer.cancel()
            db.close()


def run_config(action, config_path, *, tls=None, transport=None, verbose=True):
    require(type(action) is str and action in ("start", "resume", "status"), "COMMAND")
    cfg = B.BatchConfig.from_file(config_path)
    folder, marker = batch_paths(cfg)
    if action == "status":
        if not folder.exists():
            print("NOT_STARTED" if not marker.exists() else "MISSING_LEDGER")
            return 0
        db = L.connect(folder, readonly=True)
        try:
            require(L.is_v2(db), "LEDGER_VERSION")
            c = L.head(db)
            require(c["config_sha256"] == cfg.config_sha256 and
                    c["config_json"] == cfg.config_json, "CONFIG_MISMATCH")
            print_status(db)
        finally:
            db.close()
        return 0
    if action == "start":
        cfg.check_window(time.time())
    require(sys.flags.isolated and sys.flags.dont_write_bytecode, "ISOLATION")
    auth_creds = None
    if action == "start":
        if cfg.protocol == PROTOCOL_AUTH and transport is None:
            # Preflight DPAPI credential decryption before consuming .once.
            auth_creds = cred_load()
        begin_batch(cfg, require_plan=True, check_credentials=transport is None)
    else:
        require(folder.exists(), "NOT_STARTED")
        require(marker.exists(), "MARKER")
    return run_batch(folder, cfg, tls=tls, transport=transport, hard_timer=True,
                     verbose=verbose, auth_creds=auth_creds)


# ---------------------------------------------------------------------------
# rv-s1-b0.2 authenticated local gap-retry channel (spec v2 sections 4, 5.1, 6).
# Constants below are transcribed verbatim from stage-0 probe_py.py and frozen.
# Raw Location, HTML, headers and Cookie values are memory-only and never stored.
# ---------------------------------------------------------------------------

AUTH_UA = "RV-Steam-local-sample/1.0"
AUTH_ACCEPT_LANGUAGE = "en-US,en;q=0.9"
AUTH_ACCEPT_ENCODING = "identity"
AUTH_TIMEOUT_S = 12
AUTH_MIN_GAP_S = 2.6
AUTH_JITTER_MAX_S = 0.6
AUTH_FIXED_AGE_PARAMS = (
    ("wants_mature_content", "1"),
    ("birthtime", "536457600"),
    ("lastagecheckage", "1-January-1987"),
    ("Steam_Language", "english"),
)
AUTH_COOKIE_ORDER = ("steamLoginSecure", "sessionid")
AUTH_LOGIN_HOSTS = {"store.steampowered.com", "steamcommunity.com",
                    "help.steampowered.com", "login.steampowered.com"}
AUTH_STORE_HOST = "store.steampowered.com"
AUTH_ENUM_ERRORS = (frozenset(L.AUTH_STOP_ERROR_CODES)
                    | frozenset(L.AUTH_ITEM_ERRORS)
                    | frozenset(L.AUTH_RETRY_ERRORS))


def validate_auth_cookie_values(values):
    """Validate stored/sent cookie dict: whitelist keys only, safe value charset."""
    require(isinstance(values, dict), "CREDENTIAL")
    require(set(values) <= set(AUTH_COOKIE_ORDER), "CREDENTIAL")
    require("steamLoginSecure" in values, "CREDENTIAL")
    for name in AUTH_COOKIE_ORDER:
        if name not in values:
            continue
        value = values[name]
        require(isinstance(value, str) and 8 <= len(value) <= 4096, "CREDENTIAL")
        if name == "steamLoginSecure":
            require(len(value) >= 16, "CREDENTIAL")
        require(all(0x21 <= ord(ch) <= 0x7E and ch not in ";,\"'\\"
                    for ch in value), "CREDENTIAL")
    return values


def build_auth_cookie_header(auth_values):
    """Probe cookie header: fixed age/language params + whitelisted auth cookies."""
    validate_auth_cookie_values(auth_values)
    pairs = [f"{name}={value}" for name, value in AUTH_FIXED_AGE_PARAMS]
    for name in AUTH_COOKIE_ORDER:
        if name in auth_values:
            pairs.append(f"{name}={auth_values[name]}")
    return "; ".join(pairs)


def auth_request_headers(auth_values):
    """Fixed b0.2 request headers (User-Agent, Accept-Language, identity, Cookie)."""
    return {
        "User-Agent": AUTH_UA,
        "Accept-Language": AUTH_ACCEPT_LANGUAGE,
        "Accept-Encoding": AUTH_ACCEPT_ENCODING,
        "Connection": "close",
        "Cookie": build_auth_cookie_header(auth_values),
    }


def classify_location(base_url, location, appid):
    """Verbatim closed-set in-memory Location classification from probe_py.py.

    Returns one of ``login``/``agecheck``/``same_app_slug``/``store_home``/``other``.
    The raw ``location`` is never returned, logged or stored.
    """
    if not isinstance(location, str):
        return "other"
    loc = location.strip()
    if not loc or any(ord(ch) < 0x20 or ord(ch) > 0x7E for ch in loc):
        return "other"
    try:
        absolute = urljoin(base_url, loc)
        parts = urlsplit(absolute)
        hostname = (parts.hostname or "").lower()
    except ValueError:
        return "other"
    path_l = unquote(parts.path or "/").lower()
    if hostname in AUTH_LOGIN_HOSTS and (path_l == "/login" or path_l.startswith("/login/")):
        return "login"
    if hostname != AUTH_STORE_HOST:
        return "other"
    if path_l == "/agecheck" or path_l.startswith("/agecheck/"):
        return "agecheck"
    segs = [s for s in path_l.split("/") if s]
    if len(segs) >= 2 and segs[0] == "app" and segs[1] == str(appid):
        return "same_app_slug"
    if path_l in ("", "/", "/index.htm", "/index.html"):
        return "store_home"
    return "other"


classify_auth_location = classify_location


def value_forms(value):
    """Raw, decoded and URL-encoded variants of a secret value (>= 8 chars)."""
    if not isinstance(value, str) or not value:
        return []
    forms = set()
    candidates = [value]
    try:
        decoded = unquote(value)
    except Exception:
        decoded = None
    if decoded and decoded != value:
        candidates.append(decoded)
    for item in list(candidates):
        forms.add(item)
        try:
            forms.add(quote(item, safe=""))
        except Exception:
            pass
    return sorted((f for f in forms if len(f) >= 8), key=len, reverse=True)


def steam_secret_bytes(auth_values):
    """Runtime body-guard needles: ONLY steamLoginSecure value forms (bytes)."""
    if not isinstance(auth_values, dict):
        return []
    return [f.encode("utf-8") for f in value_forms(auth_values.get("steamLoginSecure", ""))]


class AuthPageSignals(HTMLParser):
    """Memory-only page marker scanner (ported from stage-0 PageSignals)."""

    LOGIN_IDS = {"login_form", "login_form_area", "login_form_box", "loginbox"}
    LOGIN_CLASSES = {"loginbox", "login_form"}
    AGECHECK_IDS = {"agecheck_form", "age_gate", "app_agegate", "agegate_form",
                    "agecheck_form_area", "agegate"}
    AGECHECK_CLASSES = {"agegate_bottom", "agegate_content", "age_gate", "agegate"}
    AGECHECK_INPUT_NAMES = {"ageday", "agemonth", "ageyear"}

    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.lang = None
        self.title_parts = []
        self.canonicals = []
        self.challenge = False
        self.login_marker = False
        self.agecheck_marker = False
        self._in_title = False

    def handle_starttag(self, tag, attrs):
        tag = tag.lower()
        ad = {}
        for k, v in attrs:
            kl = (k or "").lower()
            if kl not in ad:
                ad[kl] = v or ""
        aid = ad.get("id", "").strip().lower()
        classes = set(ad.get("class", "").lower().split())
        if tag == "html":
            self.lang = ad.get("lang")
        if tag == "title":
            self._in_title = True
        if tag == "link" and "canonical" in ad.get("rel", "").lower().split():
            self.canonicals.append(ad.get("href", ""))
        if aid in ("captcha", "captcha_entry", "challenge-form"):
            self.challenge = True
        if aid in self.LOGIN_IDS or (classes & self.LOGIN_CLASSES):
            self.login_marker = True
        if aid in self.AGECHECK_IDS or (classes & self.AGECHECK_CLASSES):
            self.agecheck_marker = True
        if tag == "form" and "/login" in ad.get("action", "").lower():
            self.login_marker = True
        if tag in ("select", "input") and ad.get("name", "").strip().lower() in self.AGECHECK_INPUT_NAMES:
            self.agecheck_marker = True

    def handle_data(self, data):
        if self._in_title:
            self.title_parts.append(data)

    def handle_endtag(self, tag):
        if tag.lower() == "title":
            self._in_title = False


def _safe_lang_token(raw_lang):
    if not isinstance(raw_lang, str):
        return None
    token = raw_lang[:64]
    if 0 < len(token) and all(ch.isascii() and (ch.isalnum() or ch in "-_")
                              for ch in token):
        return token
    return None


def analyze_auth_200(plain, appid):
    """Classify a 200 b0.2 store page in memory.

    Returns ``(error_code_or_None, tags_or_None, markers)``. Success requires
    non-challenge, non-site_error, non-login/agecheck page, canonical to this
    store app, ``<html lang>`` starting with ``en`` and non-empty unique
    ``store_tags``. Only whitelisted markers are returned in ``markers``.
    """
    text = plain.decode("utf-8-sig", errors="replace")
    scan = AuthPageSignals()
    try:
        scan.feed(text)
        scan.close()
    except (ValueError, AssertionError):
        pass
    finally:
        text = None
    title = " ".join("".join(scan.title_parts).split()).lower()
    canonical_normal = False
    canonical_login = False
    canonical_agecheck = False
    for href in scan.canonicals:
        try:
            u = urlsplit(href)
            ch = (u.hostname or "").lower()
            cpath = u.path or "/"
        except ValueError:
            continue
        if ch == AUTH_STORE_HOST and cpath.rstrip("/").split("/")[:3] == ["", "app", str(appid)]:
            canonical_normal = True
        cpl = unquote(cpath).lower()
        if cpl == "/login" or cpl.startswith("/login/"):
            canonical_login = True
        if cpl == "/agecheck" or cpl.startswith("/agecheck/"):
            canonical_agecheck = True
    title_hit = any(w in title for w in P.CHALLENGE_TITLE_WORDS)
    challenge = bool(scan.challenge or (title_hit and not canonical_normal))
    site_error_title = "site error" in title
    lowered_plain = plain.lower()
    region_text = (b"unavailable in your region" in lowered_plain
                   or b"not available in your region" in lowered_plain)
    site_error = bool(site_error_title or (region_text and not canonical_normal))
    login_page = bool(scan.login_marker or canonical_login or "sign in" in title
                      or title in ("login", "steam login"))
    agecheck_page = bool(scan.agecheck_marker or canonical_agecheck
                         or any(w in title for w in ("age verification", "age check", "age gate")))
    markers = {
        "html_lang": _safe_lang_token(scan.lang),
        "has_canonical_app": bool(canonical_normal),
        "has_site_error_marker": bool(site_error),
        "has_challenge_marker": bool(challenge),
        # page_kind is the effective classification (memory-only return field,
        # never part of AUTH_DIAG_FIELDS and never persisted).
        "page_kind": None,
    }
    # Tier-1 CHALLENGE takes precedence over SITE_ERROR; normal pages (normal
    # canonical + extractable store_tags) are protected from login/agecheck markers.
    if challenge:
        markers["page_kind"] = "challenge"
        return "CHALLENGE", None, markers
    if site_error:
        markers["page_kind"] = "site_error"
        return "SITE_ERROR", None, markers
    tags = None
    tags_error = None
    try:
        tags = P.store_tags(plain, appid)
    except Invalid as exc:
        tags_error = exc.args[0] if exc.args else "BAD_HTML"
    except Exception:
        tags_error = "BAD_HTML"
    normal_page_ok = bool(canonical_normal and tags_error is None and tags)
    if login_page and not normal_page_ok:
        markers["page_kind"] = "login"
        return "LOGIN_REDIRECT", None, markers
    if agecheck_page and not normal_page_ok:
        markers["page_kind"] = "agecheck"
        return "AGECHECK_302", None, markers
    if tags_error is not None:
        code = tags_error
        if code == "CHALLENGE":
            markers["has_challenge_marker"] = True
            markers["page_kind"] = "challenge"
            return "CHALLENGE", None, markers
        if code not in L.AUTH_RETRY_ERRORS:
            code = "BAD_HTML"
        markers["page_kind"] = "normal_app" if canonical_normal else "other"
        return code, None, markers
    if not scan.lang or not isinstance(scan.lang, str) or \
            scan.lang.lower().split("-")[0] != "en":
        markers["page_kind"] = "normal_app" if canonical_normal else "other"
        return "HTML_LANGUAGE", None, markers
    markers["page_kind"] = "normal_app" if canonical_normal else "other"
    return None, tags, markers


def classify_auth_response(appid, status, headers=None, body=None, creds=None,
                           expected_length=None, truncated=False, transport_error=None):
    """Pure in-memory classification of one b0.2 response (or transport failure).

    Returns fixed-enum fields only; raw Location/HTML/Set-Cookie values are
    never included in the return value. ``body_out`` is the canonical
    ``html_tags_only`` projection on success and ``None`` otherwise.
    """
    safe_headers = {}
    for key in ("location", "content-encoding", "content-length", "retry-after"):
        if isinstance(headers, dict):
            for hk, hv in headers.items():
                if str(hk).lower() == key:
                    safe_headers[key] = hv
                    break
    base = dict(http=status, error=None, result=None, body_out=None,
                wire_bytes=None, wire_sha=None, redirect_class=None,
                html_lang=None, has_canonical_app=False, has_site_error_marker=False,
                has_challenge_marker=False, tag_count=None, page_kind=None)
    if status is None:
        code = str(transport_error or "TRANSPORT").upper()
        if code in ("TLS_ERROR", "SSL", "SSL_ERROR"):
            code = "TLS"
        # Preserve explicit closed-enum codes raised by our own transport/guards
        # (e.g. CREDENTIAL, SECRET_GUARD, CHALLENGE must stay tier-1 BLOCKED, never
        # be downgraded to retryable TRANSPORT). Unknown strings become TRANSPORT.
        if code not in AUTH_ENUM_ERRORS:
            code = "TRANSPORT"
        base.update(http=None, error=code)
        base["page_kind"] = "transport_error"
        return base
    status = int(status)
    base["http"] = status
    if status in (401, 403, 429):
        base["error"] = f"HTTP_{status}"
        return base
    if 300 <= status < 400:
        loc = safe_headers.get("location")
        rclass = classify_location(f"https://{AUTH_STORE_HOST}/app/{appid}/?l=english",
                                   loc if isinstance(loc, str) else "", appid)
        loc = None
        safe_headers.clear()
        base["redirect_class"] = rclass
        if rclass == "login":
            base["error"] = "LOGIN_REDIRECT"
        elif rclass == "agecheck":
            base["error"] = "AGECHECK_302"
        else:
            base["error"] = "REDIRECT_OTHER"
        base["page_kind"] = f"redirect_{rclass}"
        return base
    if status == 404:
        base["error"] = "HTTP_404"
        return base
    if status != 200:
        # Non-listed non-200 statuses (e.g. 5xx) map to transient TRANSPORT inside
        # the closed enum, never to a permanent item exclusion.
        base["error"] = "TRANSPORT"
        return base
    wire = bytes(body) if isinstance(body, (bytes, bytearray)) else b""
    wb = len(wire)
    base["wire_bytes"] = wb
    base["wire_sha"] = P.digest(wire)
    enc = str(safe_headers.get("content-encoding") or "identity").strip().lower()
    safe_headers.clear()
    if truncated or wb > MAX_BODY or (expected_length is not None and expected_length != wb):
        base["error"] = "BODY_LENGTH"
        return base
    if enc not in ("", "identity"):
        base["error"] = "ENCODING"
        return base
    # Runtime secret guard: ONLY steamLoginSecure value (zero tolerance). Normal
    # g_sessionID / sessionid strings in page markup are NOT blocked here.
    # Case-insensitive on both sides so lowercase %7c%7c echoes also trip the guard.
    s_forms = [f.lower() for f in steam_secret_bytes(creds or {})]
    if s_forms and any(form in wire.lower() for form in s_forms):
        base["error"] = "SECRET_GUARD"
        return base
    if wb == 0:
        base["error"] = "EMPTY"
        return base
    error_code, tags, markers = analyze_auth_200(wire, appid)
    base.update(markers)
    if error_code is not None:
        base["error"] = error_code if error_code in AUTH_ENUM_ERRORS else "BAD_HTML"
        return base
    base["result"] = {"tags": len(tags)}
    base["body_out"] = P.html_tags_only_bytes(appid, tags)
    base["tag_count"] = len(tags)
    return base


def get_once_auth(job, tls, control, creds=None):
    """One stateless GET for b0.2 via http.client; never follows redirects.

    Only ``store.steampowered.com/app/<appid>/?l=english`` may receive the
    Cookie header. All ``Set-Cookie`` headers are ignored (never read, stored or
    replayed). Positive 0-0.6 s send jitter is applied before connecting.
    Offline tests inject a fake transport or patch ``http.client.HTTPSConnection``.
    """
    require(os.name == "nt" and sys.platform == "win32", "INTERNAL")
    require(job["stage"] == "html" and job["arg"] == "english", "TARGET_STAGES")
    require(type(job["appid"]) is int and job["appid"] > 0, "PLAN_APPID")
    host, path = endpoint("html", job["appid"], job["arg"])
    require(host == AUTH_STORE_HOST and path == f"/app/{job['appid']}/?l=english",
            "CREDENTIAL")
    if creds is None:
        creds = cred_load()
    cookie_header = build_auth_cookie_header(creds)
    headers = auth_request_headers(creds)
    jitter_s = random.uniform(0.0, AUTH_JITTER_MAX_S)
    if jitter_s > 0:
        time.sleep(jitter_s)
    connection = None
    try:
        connection = http.client.HTTPSConnection(host, port=443, context=tls,
                                                 timeout=AUTH_TIMEOUT_S)
        connection.set_debuglevel(0)
        connection.request("GET", path, headers=headers)
        response = connection.getresponse()
        status = response.status
        safe_headers = {}
        for key in ("location", "content-encoding", "content-length"):
            val = response.getheader(key)
            if val is not None:
                safe_headers[key] = val
        retry_after = retry_seconds(response.getheader("Retry-After"), time.time())
        body = None
        truncated = False
        expected_length = response.length
        if status == 200:
            body = response.read(MAX_BODY + 1)
            if len(body) > MAX_BODY:
                truncated = True
                body = body[:MAX_BODY]
        return {"status": status, "headers": safe_headers, "body": body,
                "retry_after": retry_after, "error": None, "truncated": truncated,
                "expected_length": expected_length if not truncated else None}
    finally:
        if connection is not None:
            try:
                connection.close()
            except Exception:
                pass
        headers.clear()
        cookie_header = None


def attempt_auth(job, seq, tls, control, transport, creds=None, stop=None, guard=None):
    """Settle one b0.2 attempt into (ev, projection_body_or_None, diag).

    Never stores raw HTML, headers, Location or cookies. Block-class outcomes
    set ``stop`` before stamping completion (F3/N1 semantics reused).
    On success ``ev.wire_bytes``/``ev.wire_sha`` describe the source response while
    the saved artifact is the ``html_tags_only`` projection.
    """
    appid = job["appid"]
    reserved = _reserved_start(control)
    if stop is not None and stop.is_set():
        finished = time.time()
        if reserved is not None and finished < reserved:
            finished = reserved
        diag = L.default_auth_diag({"seq": seq, "appid": appid, "http": None,
                                    "error": "INTERRUPTED", "wire_bytes": None,
                                    "wire_sha": None}, seq=seq, appid=appid)
        return L.event(seq, finished, None, "INTERRUPTED"), None, diag
    try:
        resp = transport(job, tls, control) if transport is not None else \
            get_once_auth(job, tls, control, creds=creds)
        if isinstance(resp, dict):
            status = resp.get("status")
            out = classify_auth_response(
                appid, status, resp.get("headers"), resp.get("body"), creds=creds,
                expected_length=resp.get("expected_length"),
                truncated=bool(resp.get("truncated")),
                transport_error=resp.get("error"))
            retry_after = resp.get("retry_after")
            if isinstance(retry_after, str):
                retry_after = retry_seconds(retry_after, time.time())
            elif retry_after is not None:
                retry_after = int(retry_after) if type(retry_after) is int else None
        elif isinstance(resp, (tuple, list)) and len(resp) in (3, 4):
            if len(resp) == 3:
                status, retry_after, body = resp
                headers = {}
            else:
                status, headers, retry_after, body = resp
            out = classify_auth_response(appid, status, headers, body, creds=creds)
            retry_after = retry_after if type(retry_after) is int else (
                retry_seconds(retry_after, time.time()) if isinstance(retry_after, str) else None)
        else:
            raise Invalid("INTERNAL")
    except Invalid as exc:
        reason = exc.args[0] if exc.args and exc.args[0] in AUTH_ENUM_ERRORS else "INTERNAL"
        out = classify_auth_response(appid, None, transport_error=reason)
        retry_after = None
    except (ssl.SSLCertVerificationError, ssl.SSLError):
        out = classify_auth_response(appid, None, transport_error="TLS")
        retry_after = None
    except (socket.timeout, TimeoutError):
        out = classify_auth_response(appid, None, transport_error="TIMEOUT")
        retry_after = None
    except (http.client.HTTPException, OSError):
        out = classify_auth_response(appid, None, transport_error="TRANSPORT")
        retry_after = None
    except Exception:
        out = classify_auth_response(appid, None, transport_error="INTERNAL")
        retry_after = None

    is_block = out["error"] is not None and L.is_block(PROTOCOL_AUTH, out["http"], out["error"])
    clock_inv = False
    if is_block:
        completed = _block_completion(stop, guard, reserved)
    else:
        completed = time.time()
        if reserved is not None and completed < reserved:
            completed = reserved
            clock_inv = True
    if clock_inv:
        ev = L.event(seq, completed, None, L.CLOCK_INVERSION)
    elif out["error"] is None:
        ev = L.event(seq, completed, 200, wire=out["body_out"], result=out["result"])
        # wire_bytes/wire_sha on success describe the source response, while
        # L.save writes the projection (body_out) and sets sha256/bytes.
        ev["wire_bytes"] = out["wire_bytes"]
        ev["wire_sha"] = out["wire_sha"]
    else:
        ev = L.event(seq, completed, out["http"], out["error"], retry_after)
        ev["wire_bytes"] = out["wire_bytes"]
        ev["wire_sha"] = out["wire_sha"]
    diag = dict(
        seq=seq, appid=appid, http=ev["http"], error=ev["error"],
        wire_bytes=ev["wire_bytes"], wire_sha=ev["wire_sha"],
        redirect_class=None if clock_inv else out["redirect_class"],
        html_lang=None if clock_inv else out["html_lang"],
        has_canonical_app=False if clock_inv else out["has_canonical_app"],
        has_site_error_marker=False if clock_inv else out["has_site_error_marker"],
        has_challenge_marker=False if clock_inv else out["has_challenge_marker"],
        tag_count=None if (clock_inv or ev["error"] is not None) else out["tag_count"])
    L.validate_auth_diag(diag)
    return ev, (None if clock_inv else out["body_out"]), diag


# --------------------------------------------------------------------------- #
# DPAPI CurrentUser credential store outside the repository (spec v2 4.3).
# Default path: %LOCALAPPDATA%\\RemoteViewersDivision\\steam_auth\\cred.dpapi
# Never writes plaintext cookie bytes to disk (ciphertext only on disk).
# --------------------------------------------------------------------------- #

CRED_SUBDIR = ("RemoteViewersDivision", "steam_auth")
CRED_FILENAME = "cred.dpapi"
CRED_AUDIT_FILENAME = "cred_checks.jsonl"
CRED_MAX_FILE_BYTES = 65536
DPAPI_ENTROPY = b"rv-steam-b0.2-cred-v1"
DPAPI_UI_FORBIDDEN = 0x1  # CurrentUser scope; never CRYPTPROTECT_LOCAL_MACHINE.
CREATE_NO_WINDOW_FLAG = getattr(subprocess, "CREATE_NO_WINDOW", 0)


def default_cred_dir():
    local = os.environ.get("LOCALAPPDATA")
    require(isinstance(local, str) and bool(local.strip()), "CREDENTIAL")
    return Path(local) / CRED_SUBDIR[0] / CRED_SUBDIR[1]


def default_cred_path():
    return default_cred_dir() / CRED_FILENAME


def _require_outside_repo(path):
    resolved = Path(path).resolve(strict=False)
    base = L.BASE.resolve()
    require(resolved != base and base not in resolved.parents, "CRED_PATH")
    return resolved


def _check_cred_path(path, *, must_exist=False, check_acl=False):
    p = Path(path)
    _require_outside_repo(p)
    require(not p.is_symlink(), "CRED_PATH")
    parent = p.parent
    if parent.exists():
        require(parent.is_dir() and not parent.is_symlink(), "CRED_PATH")
        require(p.parent.resolve() / p.name == p.resolve(strict=False), "CRED_PATH")
    if must_exist:
        require(p.is_file(), "CRED_MISSING")
        size = p.stat().st_size
        require(0 < size <= CRED_MAX_FILE_BYTES, "CRED_SIZE")
        if check_acl:
            verify_cred_acl(p)
    return p


def _run_icacls(args):
    proc = subprocess.run(["icacls", *args], capture_output=True, timeout=20,
                          creationflags=CREATE_NO_WINDOW_FLAG)
    require(proc.returncode == 0, "CRED_ACL")
    return proc.stdout


def restrict_cred_acl(path):
    require(os.name == "nt", "CRED_PLATFORM")
    who = subprocess.run(["whoami"], capture_output=True, timeout=10,
                         creationflags=CREATE_NO_WINDOW_FLAG, check=True,
                         text=True).stdout.strip()
    require(bool(who) and " " not in who, "CRED_ACL")
    _run_icacls([str(path), "/inheritance:r", "/grant:r", f"{who}:(F)"])


def verify_cred_acl(path):
    require(os.name == "nt", "CRED_PLATFORM")
    who = subprocess.run(["whoami"], capture_output=True, timeout=10,
                         creationflags=CREATE_NO_WINDOW_FLAG, check=True,
                         text=True).stdout.strip().lower()
    raw = _run_icacls([str(path)])
    text = raw.decode("mbcs", errors="replace")
    principals = []
    path_text = str(path)
    for line in text.splitlines():
        s = line.strip()
        if s.lower().startswith(path_text.lower()):
            s = s[len(path_text):].strip()
        m = re.match(r"^(.+?):\(([A-Z,]+)\)", s)
        if m:
            principals.append(m.group(1).strip().lower())
    # Only the current user and standard local OS principals may hold ACEs;
    # Everyone / BUILTIN\\Users / Authenticated Users / any other account fails.
    allowed = {who, "nt authority\\system", "builtin\\administrators", "owner rights",
               "s-1-5-18", "s-1-5-32-544", "s-1-3-4"}
    require(principals and who in principals and
            all(pr in allowed for pr in principals), "CRED_ACL")
    return True


def _dpapi_blob_cls():
    import ctypes
    import ctypes.wintypes as w

    class DataBlob(ctypes.Structure):
        _fields_ = [("cbData", w.DWORD), ("pbData", ctypes.c_void_p)]

    return DataBlob


def _dpapi_call(func_name, data):
    require(os.name == "nt", "CRED_PLATFORM")
    import ctypes
    import ctypes.wintypes as w
    crypt32 = ctypes.windll.crypt32
    kernel32 = ctypes.windll.kernel32
    DataBlob = _dpapi_blob_cls()
    in_buf = ctypes.create_string_buffer(bytes(data))
    in_blob = DataBlob(len(data), ctypes.cast(in_buf, ctypes.c_void_p))
    entropy_buf = ctypes.create_string_buffer(DPAPI_ENTROPY)
    entropy_blob = DataBlob(len(DPAPI_ENTROPY), ctypes.cast(entropy_buf, ctypes.c_void_p))
    kernel32.LocalFree.argtypes = [ctypes.c_void_p]
    kernel32.LocalFree.restype = ctypes.c_void_p
    desc_ptr = ctypes.c_void_p(None)
    out_blob = DataBlob()
    try:
        if func_name == "CryptUnprotectData":
            func = crypt32.CryptUnprotectData
            func.argtypes = [ctypes.POINTER(DataBlob), ctypes.POINTER(ctypes.c_void_p),
                             ctypes.POINTER(DataBlob), ctypes.c_void_p, ctypes.c_void_p,
                             w.DWORD, ctypes.POINTER(DataBlob)]
            func.restype = w.BOOL
            ok = func(ctypes.byref(in_blob), ctypes.byref(desc_ptr),
                      ctypes.byref(entropy_blob), None, None, DPAPI_UI_FORBIDDEN,
                      ctypes.byref(out_blob))
        else:
            func = crypt32.CryptProtectData
            func.argtypes = [ctypes.POINTER(DataBlob), ctypes.c_void_p,
                             ctypes.POINTER(DataBlob), ctypes.c_void_p, ctypes.c_void_p,
                             w.DWORD, ctypes.POINTER(DataBlob)]
            func.restype = w.BOOL
            ok = func(ctypes.byref(in_blob), None, ctypes.byref(entropy_blob),
                      None, None, DPAPI_UI_FORBIDDEN, ctypes.byref(out_blob))
        require(bool(ok) and out_blob.cbData > 0, "CRED_DPAPI")
        return ctypes.string_at(out_blob.pbData, out_blob.cbData)
    finally:
        ctypes.memset(in_buf, 0, len(in_buf))
        if out_blob.pbData:
            if out_blob.cbData:
                ctypes.memset(out_blob.pbData, 0, out_blob.cbData)
            kernel32.LocalFree(out_blob.pbData)
        if desc_ptr.value:
            kernel32.LocalFree(desc_ptr)


def dpapi_protect(data):
    return _dpapi_call("CryptProtectData", data)


def dpapi_unprotect(data):
    return _dpapi_call("CryptUnprotectData", data)


def _assert_text_free_of_secrets(text, cookies):
    if not isinstance(cookies, dict):
        return
    lowered = text.lower()
    for value in cookies.values():
        if not isinstance(value, str):
            continue
        for form in value_forms(value):
            if form.lower() in lowered:
                raise Invalid("SECRET_GUARD")


def _extract_cookie_dict(source):
    """Accept {name: val}, {'cookies': {name: val}} or {'cookies': [{name,value}]}."""
    src_path = None
    if isinstance(source, Path) or (isinstance(source, str) and source.lstrip()[:1] not in ("{", "[")):
        candidate = Path(source)
        is_file = False
        try:
            is_file = candidate.is_file()
        except OSError:
            is_file = False
        require(is_file, "CRED_SOURCE")
        src_path = candidate
        require(not src_path.is_symlink(), "CRED_SOURCE")
        raw = src_path.read_bytes()
        require(len(raw) <= CRED_MAX_FILE_BYTES, "CRED_SOURCE")
        try:
            obj = json.loads(raw.decode("utf-8-sig"))
        except (UnicodeError, ValueError):
            raise Invalid("CRED_SOURCE") from None
    elif isinstance(source, str):
        try:
            obj = json.loads(source)
        except ValueError:
            raise Invalid("CRED_SOURCE") from None
    else:
        obj = source
    raw_cookies = obj.get("cookies", obj) if isinstance(obj, dict) else obj
    pairs = {}
    if isinstance(raw_cookies, dict):
        for k, v in raw_cookies.items():
            if k in AUTH_COOKIE_ORDER:
                require(k not in pairs, "CRED_COOKIE")
                pairs[k] = v
    elif isinstance(raw_cookies, list):
        for item in raw_cookies:
            require(isinstance(item, dict) and "name" in item and "value" in item,
                    "CRED_COOKIE")
            name = item["name"]
            if name in AUTH_COOKIE_ORDER:
                require(name not in pairs, "CRED_COOKIE")
                pairs[name] = item["value"]
    else:
        raise Invalid("CRED_SOURCE")
    return pairs, src_path


def _wipe_dict(d):
    if isinstance(d, dict):
        for key in list(d):
            d[key] = ""
        d.clear()


def _inner_cred_bytes(cookies, updated_at):
    return packed({"version": 1, "updated_at": updated_at, "cookies": cookies})


def _parse_inner_cred(plain):
    try:
        obj = json.loads(plain.decode("utf-8"))
    except (UnicodeError, ValueError):
        raise Invalid("CRED_DPAPI") from None
    require(isinstance(obj, dict) and obj.get("version") == 1 and
            isinstance(obj.get("updated_at"), str) and
            isinstance(obj.get("cookies"), dict), "CRED_DPAPI")
    cookies = obj["cookies"]
    validate_auth_cookie_values(cookies)
    return cookies, obj["updated_at"]


def cred_import(source, path=None, *, replace=False, delete_source=False,
                now=None, protect_fn=None, unprotect_fn=None, check_acl=True):
    """Encrypt whitelisted cookies with DPAPI CurrentUser outside the repo.

    Returns only non-sensitive status fields plus a hygiene reminder; never
    prints or returns cookie values. Plaintext cookies are never written to disk.
    """
    require(os.name == "nt" and sys.platform == "win32", "CRED_PLATFORM")
    cookies, src_path = _extract_cookie_dict(source)
    try:
        validate_auth_cookie_values(cookies)
        stamp = P.iso(time.time() if now is None else now)
        inner = _inner_cred_bytes(cookies, stamp)
        pfunc = protect_fn or dpapi_protect
        ufunc = unprotect_fn or dpapi_unprotect
        blob = pfunc(inner)
        require(isinstance(blob, bytes) and 0 < len(blob) <= CRED_MAX_FILE_BYTES, "CRED_DPAPI")
        back = ufunc(blob)
        parsed_back, _ = _parse_inner_cred(back)
        require(parsed_back == cookies, "CRED_DPAPI")
        _wipe_dict(parsed_back)
        target = _check_cred_path(path or default_cred_path(), must_exist=False)
        target.parent.mkdir(parents=True, exist_ok=True)
        require(not target.exists() or replace, "CRED_EXISTS")
        staging = target.with_name(target.name + ".part")
        require(not staging.exists(), "CRED_EXISTS")
        try:
            with staging.open("xb") as stream:
                stream.write(blob)
                stream.flush()
                os.fsync(stream.fileno())
            if check_acl:
                restrict_cred_acl(staging)
            if replace:
                os.replace(staging, target)
            else:
                staging.rename(target)
        finally:
            if staging.exists():
                try:
                    staging.unlink()
                except OSError:
                    pass
        deleted_source = False
        if delete_source and src_path is not None:
            sp = Path(src_path).resolve(strict=False)
            _require_outside_repo(sp)
            require(sp.is_file() and not sp.is_symlink() and sp != target.resolve(),
                    "CRED_SOURCE")
            size = sp.stat().st_size
            with sp.open("r+b") as stream:
                stream.write(os.urandom(size))
                stream.flush()
                os.fsync(stream.fileno())
            sp.unlink()
            deleted_source = True
        out = cred_status(target, unprotect_fn=ufunc, check_acl=check_acl)
        out["source_deleted"] = deleted_source
        out["reminder"] = ("Close the dedicated InPrivate window and delete any temporary "
                           "cookie export file/folder you created; values were never written by import.")
        _assert_text_free_of_secrets(json.dumps(out, ensure_ascii=False), cookies)
        return out
    finally:
        _wipe_dict(cookies)


def _read_cred_blob(path, check_acl=True):
    p = _check_cred_path(path, must_exist=True, check_acl=check_acl)
    return p, p.read_bytes()


def cred_load(path=None, *, unprotect_fn=None, check_acl=True):
    """Decrypt cookie dict in memory (internal runtime use only; never logged)."""
    require(os.name == "nt", "CRED_PLATFORM")
    p = path or default_cred_path()
    _, blob = _read_cred_blob(p, check_acl=check_acl)
    plain = (unprotect_fn or dpapi_unprotect)(blob)
    cookies, _ = _parse_inner_cred(plain)
    return cookies


def cred_status(path=None, *, unprotect_fn=None, check_acl=True):
    """Read-only status: updated_at, cookie key names and file size, NEVER values."""
    p = _check_cred_path(path or default_cred_path(), must_exist=False)
    if not p.exists():
        return {"present": False, "path": str(p)}
    p, blob = _read_cred_blob(p, check_acl=check_acl)
    size = len(blob)
    out = {"present": True, "path": str(p), "size_bytes": size,
           "updated_at": None, "cookie_names": [],
           "steamLoginSecure_present": False, "sessionid_present": False,
           "decryptable": False}
    cookies = None
    try:
        plain = (unprotect_fn or dpapi_unprotect)(blob)
        cookies, stamp = _parse_inner_cred(plain)
        out.update(updated_at=stamp, cookie_names=sorted(cookies.keys()),
                   steamLoginSecure_present="steamLoginSecure" in cookies,
                   sessionid_present="sessionid" in cookies, decryptable=True)
    except Invalid:
        out["decryptable"] = False
    finally:
        if cookies is not None:
            _assert_text_free_of_secrets(json.dumps(out, ensure_ascii=False), cookies)
            _wipe_dict(cookies)
    return out


def cred_clear(path=None, *, overwrite=True):
    """Securely overwrite (best effort) then unlink the credential file."""
    p = _check_cred_path(path or default_cred_path(), must_exist=False)
    if not p.exists():
        return {"present": False, "cleared": False}
    require(p.is_file() and not p.is_symlink(), "CRED_PATH")
    size = p.stat().st_size
    require(0 < size <= CRED_MAX_FILE_BYTES, "CRED_SIZE")
    if overwrite:
        with p.open("r+b") as stream:
            stream.write(os.urandom(size))
            stream.flush()
            os.fsync(stream.fileno())
    p.unlink()
    return {"present": False, "cleared": True, "size_bytes": size}


def cred_check(path=None, *, check_appid, allow_network=False, auth_ticket=None,
               transport=None, unprotect_fn=None, check_acl=True, now=None):
    """D4 single read-only self-check GET; gated, at most once per import.

    ``allow_network=True`` and a non-empty ``auth_ticket`` are mandatory, and a
    non-sensitive audit log beside the credential file blocks a second check
    for the same imported blob. Stage 2 exercises this path ONLY with an
    injected offline ``transport``; no real network is used here.
    """
    require(allow_network is True and isinstance(auth_ticket, str) and
            bool(auth_ticket.strip()), "AUTH_CHECK_FORBIDDEN")
    require(type(check_appid) is int and check_appid > 0, "PLAN_APPID")
    require(os.name == "nt", "CRED_PLATFORM")
    p = _check_cred_path(path or default_cred_path(), must_exist=True, check_acl=check_acl)
    blob = p.read_bytes()
    import_id = P.digest(blob)[:32]
    audit_path = p.parent / CRED_AUDIT_FILENAME
    require(not audit_path.is_symlink(), "CRED_PATH")
    if audit_path.exists():
        require(audit_path.stat().st_size <= 1024 * 1024, "CRED_AUDIT")
        for ln in audit_path.read_bytes().splitlines():
            if not ln.strip():
                continue
            try:
                rec = json.loads(ln.decode("utf-8"))
            except (UnicodeError, ValueError):
                raise Invalid("CRED_AUDIT") from None
            require(rec.get("import_id") != import_id, "AUTH_CHECK_ALREADY_USED")
    cookies = cred_load(p, unprotect_fn=unprotect_fn, check_acl=check_acl)
    stamp = P.iso(time.time() if now is None else now)
    try:
        host, req_path = endpoint("html", check_appid, "english")
        require(host == AUTH_STORE_HOST and req_path == f"/app/{check_appid}/?l=english",
                "CREDENTIAL")
        try:
            if transport is not None:
                req_headers = auth_request_headers(cookies)
                try:
                    resp = transport({"stage": "html", "appid": check_appid, "arg": "english"},
                                     req_headers)
                finally:
                    req_headers.clear()
                status = resp.get("status") if isinstance(resp, dict) else None
                rheaders = resp.get("headers") if isinstance(resp, dict) else None
                rbody = resp.get("body") if isinstance(resp, dict) else None
                t_error = resp.get("error") if isinstance(resp, dict) else "TRANSPORT"
                out = classify_auth_response(check_appid, status, rheaders, rbody,
                                             creds=cookies, transport_error=t_error)
            else:
                # Real one-shot GET (stage 4 only; offline tests patch HTTPSConnection).
                r = get_once_auth({"stage": "html", "appid": check_appid, "arg": "english"},
                                  context(), None, creds=cookies)
                out = classify_auth_response(check_appid, r["status"], r["headers"],
                                             r["body"], creds=cookies,
                                             expected_length=r["expected_length"],
                                             truncated=r["truncated"],
                                             transport_error=r["error"])
        except Invalid as exc:
            reason = exc.args[0] if exc.args and exc.args[0] in AUTH_ENUM_ERRORS else "INTERNAL"
            out = classify_auth_response(check_appid, None, transport_error=reason)
        except (ssl.SSLCertVerificationError, ssl.SSLError):
            out = classify_auth_response(check_appid, None, transport_error="TLS")
        except (socket.timeout, TimeoutError):
            out = classify_auth_response(check_appid, None, transport_error="TIMEOUT")
        except (http.client.HTTPException, OSError):
            out = classify_auth_response(check_appid, None, transport_error="TRANSPORT")
        except Exception:
            out = classify_auth_response(check_appid, None, transport_error="INTERNAL")
        ok = out["error"] is None
        result = dict(checked_at=stamp, import_id=import_id, auth_ticket=auth_ticket.strip(),
                      http=out["http"], ok=ok, error=out["error"],
                      outcome="valid" if ok else out["error"], requests_sent=1)
        serialized = json.dumps(result, ensure_ascii=False)
        _assert_text_free_of_secrets(serialized, cookies)
        with audit_path.open("ab") as stream:
            stream.write(packed(result) + b"\n")
            stream.flush()
            os.fsync(stream.fileno())
        return result
    finally:
        _wipe_dict(cookies)


def scan_secret_leaks(paths, cookies=None, *, key_names=("steamLoginSecure", "sessionid",
                                                        "g_sessionID")):
    """Static scan of files/dirs/zips for secret values and cookie key fragments.

    Returns a sorted list of offending file/member identifiers only (never the
    matched secret bytes). Empty list means clean.
    """
    import zipfile
    value_needles = []
    for value in (cookies or {}).values():
        if isinstance(value, str) and value:
            for form in value_forms(value):
                value_needles.append(form.lower().encode("utf-8"))
    value_needles = sorted(set(value_needles), key=len, reverse=True)
    key_needles = [k.lower().encode("ascii") for k in (key_names or ()) if k]
    needles = value_needles + key_needles
    max_len = max([len(n) for n in needles] or [1])
    chunk_size = 1024 * 1024
    hits = set()

    def scan_stream(stream, label):
        tail = b""
        while True:
            chunk = stream.read(chunk_size)
            if not chunk:
                break
            data = (tail + chunk).lower()
            for needle in needles:
                if needle in data:
                    hits.add(label)
                    return
            tail = data[-(max_len - 1):] if max_len > 1 else b""

    files = []
    for item in paths:
        p = Path(item)
        if p.is_dir():
            files.extend(sorted(x for x in p.rglob("*") if x.is_file()))
        elif p.is_file():
            files.append(p)
    for f in files:
        if f.suffix.lower() == ".zip":
            with zipfile.ZipFile(f, "r") as z:
                for name in z.namelist():
                    if any(n.decode("latin1") in name.lower() for n in needles):
                        hits.add(f"{f}!{name}")
                    with z.open(name, "r") as stream:
                        scan_stream(stream, f"{f}!{name}")
        else:
            with f.open("rb") as stream:
                scan_stream(stream, str(f))
    return sorted(hits)


def credential_cli(argv):
    """CLI for the off-repo DPAPI credential store: import/status/clear/check.

    ``import`` takes ``--input <file.json>`` or ``--stdin`` (no plaintext temp
    file), ``--path``, ``--replace``, ``--delete-source``.
    ``check`` requires explicit ``--allow-network`` and ``--auth-ticket``.
    Unknown flags or flags belonging to another subcommand fail with ``COMMAND``
    (exit code 2) before touching any credential file.
    """
    args = list(argv)
    require(bool(args) and args[0] in ("import", "status", "clear", "check"), "COMMAND")
    cmd = args[0]
    allowed_value_flags = {
        "import": ("--input", "--path"),
        "status": ("--path",),
        "clear": ("--path",),
        "check": ("--appid", "--auth-ticket", "--path"),
    }[cmd]
    bool_opt_names = {
        "--replace": "replace",
        "--delete-source": "delete_source",
        "--stdin": "stdin",
        "--allow-network": "allow_network",
    }
    allowed_bool_flags = {
        "import": ("--replace", "--delete-source", "--stdin"),
        "status": (),
        "clear": (),
        "check": ("--allow-network",),
    }[cmd]
    opts = {"path": None, "replace": False, "delete_source": False, "check_acl": True}
    i = 1
    while i < len(args):
        tok = args[i]
        if tok in allowed_bool_flags:
            opts[bool_opt_names[tok]] = True
            i += 1
            continue
        require(tok in allowed_value_flags and i + 1 < len(args) and
                not args[i + 1].startswith("--"), "COMMAND")
        key = tok[2:].replace("-", "_")
        opts[key] = args[i + 1]
        i += 2
    path = Path(opts["path"]) if opts.get("path") else None
    if cmd == "status":
        out = cred_status(path)
        print(packed(out).decode("utf-8"), flush=True)
        return 0
    if cmd == "clear":
        out = cred_clear(path)
        print(packed(out).decode("utf-8"), flush=True)
        return 0
    if cmd == "import":
        if opts.get("stdin"):
            raw = sys.stdin.buffer.read(CRED_MAX_FILE_BYTES + 1)
            require(len(raw) <= CRED_MAX_FILE_BYTES, "CRED_SOURCE")
            source = raw.decode("utf-8-sig")
        else:
            require(opts.get("input"), "COMMAND")
            source = Path(opts["input"])
        out = cred_import(source, path, replace=bool(opts["replace"]),
                          delete_source=bool(opts["delete_source"]))
        print(packed(out).decode("utf-8"), flush=True)
        return 0
    # check
    require(opts.get("appid"), "COMMAND")
    try:
        check_appid = int(opts["appid"])
    except (TypeError, ValueError):
        raise Invalid("COMMAND") from None
    out = cred_check(path, check_appid=check_appid,
                     allow_network=bool(opts.get("allow_network")),
                     auth_ticket=opts.get("auth_ticket"))
    print(packed(out).decode("utf-8"), flush=True)
    return 0


def parse_cli(argv):
    args = list(argv)
    config, rest = None, []
    index = 0
    while index < len(args):
        token = args[index]
        if token == "--config":
            require(config is None and index + 1 < len(args), "COMMAND")
            config = args[index + 1]
            index += 2
        elif token.startswith("--config="):
            require(config is None and len(token) > len("--config="), "COMMAND")
            config = token.split("=", 1)[1]
            index += 1
        else:
            rest.append(token)
            index += 1
    require(len(rest) == 1, "COMMAND")
    return rest[0], config


if __name__ == "__main__":
    try:
        if len(sys.argv) > 1 and sys.argv[1] == "cred":
            sys.exit(credential_cli(sys.argv[2:]))
        action, config = parse_cli(sys.argv[1:])
        sys.exit(run_config(action, config) if config is not None else run(action))
    except Invalid as err:
        print("STOP", err.args[0], flush=True)
        sys.exit(2)
    except Exception as err:
        print("STOP", type(err).__name__, flush=True)
        sys.exit(2)
