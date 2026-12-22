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
from steam.protocol import API, CATALOG, Invalid, decode, endpoint, packed, require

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


def credential():
    path = L.BASE / "Steam API Key.txt"
    require(path.is_file() and not path.is_symlink() and path.resolve() == path and
            path.stat().st_size <= 64, "CREDENTIAL")
    data = path.read_bytes().strip()
    require(re.fullmatch(rb"[a-fA-F0-9]{32}", data), "CREDENTIAL")
    return data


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
    secret = None
    if stage == "catalog":
        require(host == API and path.startswith(CATALOG + "?"), "SECRET_GUARD")
        secret = credential()
        headers["x-webapi-key"] = secret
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
            if secret is not None:
                require(secret.lower() not in body.lower(), "SECRET_GUARD")
            return code, retry, body
    finally:
        connection.close()
        headers.clear()
        secret = None


def attempt(job, seq, tls, control, transport=get_once):
    """Only safe status codes escape the transport boundary."""
    code = retry = wire = None
    try:
        code, retry, wire = transport(job, tls, control)
        completed = time.time()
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
    return L.event(seq, time.time(), code, reason, retry, wire=wire), None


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


def begin_batch(cfg, *, now=None, mono=None):
    """Create the write-once marker and the batch ledger. Never overwrites a batch."""
    require(isinstance(cfg, B.BatchConfig), "CONFIG_TYPE")
    folder, marker = batch_paths(cfg)
    now = time.time() if now is None else now
    mono = time.monotonic() if mono is None else mono
    cfg.check_window(now)
    require(not marker.exists() and not folder.exists(), "ALREADY_STARTED")
    # Never let the hard deadline outlive the authorization window.
    effective = min(float(cfg.window_seconds), cfg.valid_until_epoch - now)
    require(effective > cfg.reserve_seconds, "GRANT_WINDOW")
    L.persist(marker, _marker_payload(cfg.batch_id, cfg.config_sha256, now, mono))
    try:
        L.create(folder, now, mono, config=cfg, window_s=effective)
    except Exception:
        try:
            marker.unlink()
        except OSError:
            pass
        raise
    return folder, marker


def _perform(job, seq, tls, control, folder, width, transport):
    """Worker-thread part: network transport or fake, then write-once evidence files."""
    ev, body = attempt(job, seq, tls, control, get_once if transport is None else transport)
    L.save(folder, ev, body, width=width)
    return ev


def work_batch(db, folder, cfg, worker, tls=None, transport=None, verbose=True):
    """Scheduler loop for a v2 ledger with up to ``cfg.concurrency`` (1/2/4) flights.

    SQLite is touched only by this main thread (serialised single connection); worker
    threads run the injectable transport plus write-once file persistence for their own
    sequence number. Catalog pages are a strict serial barrier. On BLOCKED / CHECK /
    TIME / COUNT / PAUSE_TEST / KeyboardInterrupt no new job is reserved; in-flight
    requests are drained, settled and only then is the worker closed.
    """
    c0 = L.head(db)
    require(L.is_v2(db), "LEDGER_VERSION")
    width = c0["seq_width"]
    concurrency = c0["concurrency"]
    executor = ThreadPoolExecutor(max_workers=concurrency)
    inflight = {}
    outcome = None
    send = get_once if transport is None else transport

    def submit(row, seq, control_snapshot):
        job = {key: row[key] for key in ("id", "cohort", "appid", "stage", "arg")}
        future = executor.submit(_perform, job, seq, tls, control_snapshot,
                                 folder, width, send)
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
            free = concurrency - len(inflight)
            ready, wait = [], None
            if free > 0:
                ready, wait, pending = L.pick_many(db, now, free)
            if ready:
                try:
                    for row, gap in ready:
                        seq = L.reserve(db, row, worker, time.time(), time.monotonic(),
                                        gap, pending)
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
        begin_batch(cfg)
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
