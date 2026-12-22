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
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path

if __name__ == "__main__" and __package__ is None:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from steam import RUN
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


if __name__ == "__main__":
    try:
        sys.exit(run(sys.argv[1] if len(sys.argv) == 2 else ""))
    except Invalid as err:
        print("STOP", err.args[0], flush=True)
        sys.exit(2)
    except Exception as err:
        print("STOP", type(err).__name__, flush=True)
        sys.exit(2)
