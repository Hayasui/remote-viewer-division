"""The sole online entry point. Fixed grant, fixed workspace, never follows redirects."""
from __future__ import annotations

import http.client
import math
import os
import re
import ssl
import sys
import threading
import time
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor
from concurrent.futures import wait as futures_wait
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path

if __name__ == "__main__" and __package__ is None:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from steam import RUN
from steam import batch as B
from steam import ledger as L
from steam import plan as PLAN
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
        else:
            require(targets is None, "PLAN_TARGET_STAGES")
            require(force_full == (1 if cohort == "update" else 0), "PLAN_FORCE_FULL")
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


def _perform(job, seq, tls, control, folder, width, transport, stop=None, guard=None):
    """Worker-thread part: network transport or fake, then write-once evidence files."""
    ev, body = attempt(job, seq, tls, control, get_once if transport is None else transport,
                       stop=stop, guard=guard)
    L.save(folder, ev, body, width=width)
    return ev


def work_batch(db, folder, cfg, worker, tls=None, transport=None, verbose=True):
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
    width = c0["seq_width"]
    concurrency = c0["concurrency"]
    worker_row = db.execute("SELECT started FROM workers WHERE id=?", (worker,)).fetchone()
    require(worker_row is not None, "WORKER_ID")
    worker_started = worker_row["started"]
    executor = ThreadPoolExecutor(max_workers=concurrency)
    inflight = {}
    outcome = None
    send = get_once if transport is None else transport
    # F3 + N1: workers set the stop flag before stamping a block result; the main thread
    # never reserves a request after it could have started later than the block
    # completion. The guard lock orders both sides and carries max_reserved.
    guard = _DispatchGuard()
    stop_dispatch = guard.stop

    def submit(row, seq, control_snapshot):
        job = {key: row[key] for key in ("id", "cohort", "appid", "stage", "arg")}
        future = executor.submit(_perform, job, seq, tls, control_snapshot,
                                 folder, width, send, stop_dispatch, guard)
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
    return outcome


def run_batch(folder, cfg, *, tls=None, transport=None, hard_timer=True, verbose=True):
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
                                     verbose=verbose)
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
    if action == "start":
        begin_batch(cfg, require_plan=True, check_credentials=transport is None)
    else:
        require(folder.exists(), "NOT_STARTED")
        require(marker.exists(), "MARKER")
    return run_batch(folder, cfg, tls=tls, transport=transport, hard_timer=True,
                     verbose=verbose)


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
        action, config = parse_cli(sys.argv[1:])
        sys.exit(run_config(action, config) if config is not None else run(action))
    except Invalid as err:
        print("STOP", err.args[0], flush=True)
        sys.exit(2)
    except Exception as err:
        print("STOP", type(err).__name__, flush=True)
        sys.exit(2)
