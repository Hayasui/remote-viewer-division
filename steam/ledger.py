"""One fixed, durable request budget and a stage queue shared across processes."""
from __future__ import annotations

import json
import os
import random
import sqlite3
import time
from contextlib import contextmanager
from pathlib import Path

from . import PROTOCOL, RUN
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
CLOSED = ("DONE", "TIME", "COUNT", "BLOCKED", "CHECK", "CLOCK")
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


def connect(folder=AREA, *, readonly=False):
    uri = (folder / "ledger.sqlite").resolve().as_uri()
    db = sqlite3.connect(uri + ("?mode=ro" if readonly else "?mode=rw"), uri=True,
                         timeout=3)
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA foreign_keys=ON")
    if not readonly:
        db.execute("PRAGMA synchronous=FULL")
    return db


def create(folder, now, mono):
    folder.mkdir(exist_ok=False)
    (folder / "raw").mkdir()
    (folder / "events").mkdir()
    (folder / "lock").write_bytes(b"0")
    db = sqlite3.connect(folder / "ledger.sqlite")
    with db:
        db.executescript(SCHEMA_SQL)
        db.execute("""INSERT INTO control(singleton,run,protocol,started,mono,deadline,
                     last_wall,status) VALUES(1,?,?,?,?,?,?,'NEW')""",
                   (RUN, PROTOCOL, now, mono, now + WINDOW, now))
        enqueue(db, "catalog", 0, "catalog", "page")
    db.close()


@contextmanager
def exclusive(folder):
    """OS releases the lock even after abnormal exit. Never rely on PID alone."""
    with (folder / "lock").open("r+b") as locked:
        if os.name == "nt":
            import msvcrt
            msvcrt.locking(locked.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl
            fcntl.flock(locked, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield


def head(db):
    row = db.execute("SELECT * FROM control WHERE singleton=1").fetchone()
    require(row and row["run"] == RUN and row["protocol"] == PROTOCOL and
            row["deadline"] == row["started"] + WINDOW, "LEDGER_VERSION")
    return row


def used(db):
    n, last = db.execute("SELECT count(*),coalesce(max(seq),0) FROM attempts").fetchone()
    require(n == last, "LEDGER_GAP")
    return n


def left(control, wall, mono):
    if wall < control["last_wall"] - .001 or mono < control["mono"]:
        return -1
    return min(control["deadline"] - wall, WINDOW - (mono - control["mono"]))


def check_limits(db, now, mono):
    c = head(db)
    if c["status"] in CLOSED:
        return c["status"]
    if used(db) >= MAX_CALLS:
        return "COUNT"
    if now < c["last_wall"] - .001 or mono < c["mono"]:
        return "CLOCK"
    return "TIME" if left(c, now, mono) <= RESERVE else None


def enqueue(db, cohort, appid, stage, arg):
    db.execute("""INSERT INTO jobs(cohort,appid,stage,arg) VALUES(?,?,?,?)
                  ON CONFLICT(cohort,appid,stage,arg) DO NOTHING""",
               (cohort, appid, stage, arg))


def add_sample(db, cohort, ids):
    for n, appid in enumerate(ids, 1):
        db.execute("INSERT INTO sample VALUES(?,?,?)", (cohort, n, appid))
        enqueue(db, cohort, appid, "review", "all")


def read_body(folder, row):
    require(row["artifact"] == f"raw/{row['seq']:04}.body", "BODY_PATH")
    body = (folder / row["artifact"]).read_bytes()
    require(len(body) == row["bytes"] and digest(body) == row["sha256"], "BODY_HASH")
    return body


def catalog_ids(db, folder):
    cursor, all_ids, more = 0, [], True
    for row in db.execute("""SELECT * FROM trace WHERE stage='catalog' AND arg='page'
                             AND finished IS NOT NULL AND error IS NULL ORDER BY seq"""):
        require(more and cursor == row["appid"], "CATALOG_CHAIN")
        rows, more = catalog_page(read_body(folder, row), cursor, "page")
        all_ids.extend(r["appid"] for r in rows)
        cursor = all_ids[-1]
    require(not more and len(all_ids) == len(set(all_ids)) >= SAMPLE, "CATALOG_INCOMPLETE")
    return all_ids


def advance(db, folder, job, result):
    stage, cohort, appid = job["stage"], job["cohort"], job["appid"]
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


def lane(stage):
    return "store" if stage in ("detail", "html") else stage


def gap_for(stage, n):
    if stage == "catalog":
        return 4.
    if stage == "review":
        return 3. if n < 60 else 2.5 if n < 300 else 2.25
    return 5. if n < 20 else 4. if n < 60 else 3.5


def pick(db, now):
    """Single flight. Interleave two independently paced lanes, prioritize follow-ups."""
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


def reserve(db, job, worker, now, mono, gap, pending):
    with db:
        db.execute("BEGIN IMMEDIATE")
        reason = check_limits(db, now, mono)
        if reason:
            raise Invalid(reason)
        require(head(db)["status"] == "RUNNING", "NOT_RUNNING")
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


def save(folder, ev, body=None):
    seq = ev["seq"]
    if body is not None:
        artifact = f"raw/{seq:04}.body"
        persist(folder / artifact, body)
        ev.update(artifact=artifact, bytes=len(body), sha256=digest(body))
    persist(folder / f"events/{seq:04}.json", packed(ev))


def finish(db, folder, ev):
    """Commit attempt, state and new downstream jobs as one transaction."""
    with db:
        seq = ev["seq"]
        row = db.execute("SELECT * FROM trace WHERE seq=?", (seq,)).fetchone()
        require(row is not None and row["finished"] is None, "DUPLICATE_FINISH")
        job = db.execute("SELECT * FROM jobs WHERE id=?", (row["job"],)).fetchone()
        require(job["state"] == "flying", "BAD_JOB_STATE")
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
            state = "wait" if row["try_no"] == 1 else "failed"
            due = ev["finished"] + max(30, ev["retry_after"] or 0)
            db.execute("UPDATE jobs SET state=?,due=? WHERE id=?", (state, due, job["id"]))


def halt_reason(db):
    recent = db.execute("SELECT * FROM trace ORDER BY seq DESC LIMIT 3").fetchall()
    if not recent:
        return None
    last = recent[0]
    if last["http"] in (401, 403, 429) or last["error"] in (
            "CHALLENGE", "SECRET_GUARD", "TLS", "CREDENTIAL", "INTERNAL"):
        return "BLOCKED"
    if last["stage"] == "catalog" and last["error"] and last["try_no"] == 2:
        return "CHECK"
    if len(recent) == 3 and all(row["error"] for row in recent):
        return "CHECK"
    return None


def restore(db, folder, now):
    """Verify all committed evidence and settle at most one interrupted reservation."""
    from .protocol import decode
    require(db.execute("PRAGMA integrity_check").fetchone()[0] == "ok", "INTEGRITY")
    rows = db.execute("SELECT * FROM trace ORDER BY seq").fetchall()
    require(len(rows) == used(db), "MISSING_JOB")
    for r in rows:
        path = folder / f"events/{r['seq']:04}.json"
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
        require(head(db)["status"] not in CLOSED, "CLOSED")
        db.execute("UPDATE workers SET outcome='ABNORMAL' WHERE outcome IS NULL")
        worker = db.execute("INSERT INTO workers(pid,started,start_used) VALUES(?,?,?)",
                            (os.getpid(), now, used(db))).lastrowid
        db.execute("UPDATE control SET status='RUNNING', stopped=NULL, reason=NULL")
    return worker


def worker_stop(db, worker, outcome, now, reason=None):
    with db:
        db.execute("UPDATE workers SET ended=?,end_used=?,outcome=? WHERE id=?",
                   (now, used(db), outcome, worker))
        db.execute("""UPDATE control SET status=?,stopped=?,reason=?,
                      interrupted=max(interrupted,?)""",
                   (outcome, now, reason, int(outcome == "PAUSE_TEST")))


def status(db):
    c = dict(head(db))
    n = used(db)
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
