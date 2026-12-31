"""B1 offline tests: batch config, indexed scheduler, 1/2/4-way concurrency, recovery.

Everything runs against synthetic ledgers in temporary directories under ``_scratch``;
the real S1-local ledger, archives, delivery folders and credentials are never touched.
No network: concurrency tests inject a fake transport into the thread pool.
"""
import json
import math
import sqlite3
import statistics
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from steam import batch as B
from steam import collect as C
from steam import ledger as L
from steam import package as PACK
from steam import plan as PLAN
from steam import protocol as P
from steam import report as R

VALID_FROM = "2020-01-01T00:00:00Z"
VALID_UNTIL = "2035-01-01T00:00:00Z"
COMMIT = "0123456789abcdef0123456789abcdef01234567"


def config_dict(**overrides):
    base = dict(
        batch_id="b1-unit", mode="shard",
        valid_from_utc=VALID_FROM, valid_until_utc=VALID_UNTIL,
        max_calls=20, window_seconds=600, reserve_seconds=45,
        concurrency=1, review_min_gap_s=0.03, store_min_gap_s=0.04,
        interrupt_at=None, plan_path=None, plan_sha256=None,
        fetch_catalog=False, include_anchors=False)
    base.update(overrides)
    return base


def make_config(**overrides):
    return B.BatchConfig.from_dict(config_dict(**overrides))


def review_wire(total, positive=None):
    positive = total if positive is None else positive
    return P.packed({"response": {"query_summary": {
        "total_reviews": total, "total_positive": positive,
        "total_negative": total - positive}}})


def detail_wire(appid, kind="game", released="12 Jan 2020", soon=False):
    data = dict(steam_appid=appid, type=kind,
                release_date=dict(date=released, coming_soon=soon),
                name="Synthetic Title", short_description="A short synthetic game.",
                about_the_game="<p>Synthetic about.</p>",
                detailed_description="Synthetic details.",
                developers=["Team A"], publishers=["Team B"],
                genres=[dict(id="1", description="Action")],
                categories=[dict(id=2, description="Single-player")])
    return P.packed({str(appid): {"success": True, "data": data}})


def html_wire(appid, tags=3):
    body = "".join(f'<a class="app_tag"> Tag {k} </a>' for k in range(tags))
    return (f'<html lang="en"><title>Synthetic</title><link rel="canonical" '
            f'href="https://{P.STORE}/app/{appid}/Synthetic/">'
            f'<div class="popular_tags">{body}</div></html>').encode("utf-8")


def catalog_wire(appids):
    return P.packed({"response": {"apps": [
        dict(appid=i, name="Synthetic") for i in appids]}})


def encode(job, wire):
    result, body = P.decode(job["stage"], job["appid"], job["arg"], wire, time.time())
    return result, body


class FakeTransport:
    """Injectable offline transport: sleeps, tracks overlap and returns canned payloads."""

    def __init__(self, respond):
        self.respond = respond
        self.lock = threading.Lock()
        self.calls = []
        self.active = 0
        self.peak = 0

    def __call__(self, job, tls, control):
        record = dict(stage=job["stage"], appid=job["appid"], arg=job["arg"],
                      started=time.time(), finished=None)
        with self.lock:
            self.active += 1
            self.peak = max(self.peak, self.active)
            self.calls.append(record)
        try:
            plan = self.respond(job)
            latency = plan.get("latency", 0.0) or 0.0
            if latency > 0:
                time.sleep(latency)
            status = plan.get("status", 200)
            if status != 200:
                return status, plan.get("retry"), None
            return status, None, plan["wire"]
        finally:
            with self.lock:
                self.active -= 1
                record["finished"] = time.time()


def simple_responder(latency=0.0, review_total=50, special=None):
    def respond(job):
        if special is not None:
            override = special(job)
            if override is not None:
                return override
        stage = job["stage"]
        if stage == "review":
            return dict(latency=latency, status=200, wire=review_wire(review_total))
        if stage == "detail":
            return dict(latency=latency, status=200, wire=detail_wire(job["appid"]))
        if stage == "html":
            return dict(latency=latency, status=200, wire=html_wire(job["appid"]))
        raise AssertionError(f"unexpected stage {stage}")
    return respond


def sweep_peak(rows):
    """Maximum simultaneous attempts from ledger [started, finished] intervals."""
    events = []
    for row in rows:
        events.append((row["started"], 1))
        events.append((row["finished"], -1))
    events.sort(key=lambda item: (item[0], item[1]))
    active = peak = overlapped_starts = 0
    for _, delta in events:
        active += delta
        if delta == 1 and active >= 2:
            overlapped_starts += 1
        peak = max(peak, active)
    return peak, overlapped_starts


class BatchCase(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(dir=L.BASE / "_scratch")
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        # Redirect new batch folders into this test's temporary directory only.
        self.area_patch = patch.object(L, "AREA", self.root / "steam-synthetic-base")
        self.area_patch.start()
        self.addCleanup(self.area_patch.stop)

    def assertInvalid(self, code, func, *args, **kwargs):
        with self.assertRaises(P.Invalid) as caught:
            func(*args, **kwargs)
        self.assertEqual(caught.exception.args[0], code)

    def open_batch(self, cfg, start_worker=True):
        folder, marker = C.begin_batch(cfg)
        db = L.connect(folder)
        self.addCleanup(db.close)
        worker = L.worker_start(db, time.time()) if start_worker else None
        return folder, marker, db, worker

    def attempts(self, db):
        return [dict(r) for r in db.execute("SELECT * FROM trace ORDER BY seq")]

    def control(self, db):
        return dict(db.execute("SELECT * FROM control WHERE singleton=1").fetchone())

    def status(self, folder):
        db = L.connect(folder, readonly=True)
        try:
            return L.status(db)
        finally:
            db.close()

    def drive_synthetic(self, db, folder, cfg, worker, wire_for, limit=200):
        """Single-thread deterministic scheduler using synthetic wall/mono timestamps."""
        width = L.head(db)["seq_width"]
        now, mono = time.time(), time.monotonic()
        for _ in range(limit):
            stop = L.check_limits(db, now, mono) or L.halt_reason(db)
            if stop:
                return stop
            ready, wait, pending = L.pick_many(db, now, 1)
            if ready:
                row, gap = ready[0]
                seq = L.reserve(db, row, worker, now, mono, gap, pending)
                wire = wire_for(row)
                result, body = P.decode(row["stage"], row["appid"], row["arg"], wire, now)
                ev = L.event(seq, now + 0.01, 200, result=result, wire=wire)
                L.save(folder, ev, body, width=width)
                L.finish(db, folder, ev)
                now += 0.02
                mono += 0.02
            elif wait is not None:
                now += wait + 0.001
                mono += wait + 0.001
            elif pending == 0:
                return "DONE"
            else:
                return "STUCK"
        return "LIMIT"


class BatchConfigTests(BatchCase):
    def write_config(self, **overrides):
        data = config_dict(**overrides)
        path = self.root / "config.json"
        path.write_text(json.dumps(data), encoding="utf-8")
        return path, data

    def test_valid_configs_frozen_and_hashable(self):
        for concurrency in (1, 2, 4):
            with self.subTest(concurrency=concurrency):
                cfg = make_config(concurrency=concurrency)
                self.assertEqual(cfg.concurrency, concurrency)
                self.assertEqual(cfg.max_calls, 20)
                self.assertEqual(cfg.reserve_seconds, 45)
                self.assertIsNone(cfg.interrupt_at)
                self.assertRegex(cfg.config_sha256, r"^[0-9a-f]{64}$")
                self.assertEqual(len(cfg.config_json), len(P.packed(cfg.to_dict())))
                # Canonical JSON round-trips to the same digest.
                self.assertEqual(B.BatchConfig.from_json(cfg.config_json).config_sha256,
                                 cfg.config_sha256)
                with self.assertRaises(AttributeError):
                    cfg.max_calls = 99
        # Timestamp spelling and int/float gap spelling normalize to one digest.
        a = B.BatchConfig.from_dict(config_dict(
            valid_from_utc="2020-01-01T00:00:00+00:00", review_min_gap_s=2))
        b = B.BatchConfig.from_dict(config_dict(
            valid_from_utc="2020-01-01T00:00:00Z", review_min_gap_s=2.0))
        self.assertEqual(a.config_sha256, b.config_sha256)
        self.assertEqual(a.valid_from_utc, "2020-01-01T00:00:00Z")
        # interrupt_at is the only optional key.
        raw = config_dict()
        raw.pop("interrupt_at")
        self.assertIsNone(B.BatchConfig.from_dict(raw).interrupt_at)
        # Plan fields must be either both absent or both valid.
        sha = "a" * 64
        cfg = make_config(plan_path="plans/shard-01.json", plan_sha256=sha)
        self.assertEqual((cfg.plan_path, cfg.plan_sha256), ("plans/shard-01.json", sha))

    def test_concurrency_whitelist(self):
        for bad in (0, 3, 5, 8, -1, 16):
            with self.subTest(bad=bad):
                self.assertInvalid("CONFIG_CONCURRENCY", make_config, concurrency=bad)
        for bad in ("2", True, 2.0, None):
            with self.subTest(bad=bad):
                self.assertInvalid("CONFIG_TYPE", make_config, concurrency=bad)

    def test_missing_type_window_and_hard_caps_have_codes(self):
        raw = config_dict()
        for key in B.REQUIRED_FIELDS:
            with self.subTest(missing=key):
                copy = dict(raw)
                copy.pop(key)
                self.assertInvalid("CONFIG_MISSING", B.BatchConfig.from_dict, copy)
        extra = dict(raw)
        extra["unknown_field"] = 1
        self.assertInvalid("CONFIG_UNKNOWN", B.BatchConfig.from_dict, extra)
        self.assertInvalid("CONFIG_TYPE", B.BatchConfig.from_dict, ["not", "object"])
        # Type errors are not defaulted.
        for key, value in [("max_calls", "100"), ("max_calls", True),
                           ("window_seconds", 600.0), ("reserve_seconds", "45"),
                           ("review_min_gap_s", "0.1"), ("store_min_gap_s", False),
                           ("fetch_catalog", 1), ("include_anchors", 0),
                           ("interrupt_at", "5"), ("plan_path", 7)]:
            with self.subTest(key=key, value=value):
                self.assertInvalid("CONFIG_TYPE", make_config, **{key: value})
        # Authorization window validity and format.
        for overrides in (
                dict(valid_from_utc="2035-01-01T00:00:00Z", valid_until_utc="2020-01-01T00:00:00Z"),
                dict(valid_from_utc="2035-01-01T00:00:00Z", valid_until_utc="2035-01-01T00:00:00Z"),
                dict(valid_from_utc="not-a-date"),
                dict(valid_until_utc="2035-01-01T00:00:00+08:00"),
                dict(valid_from_utc="2020-01-01 00:00:00")):
            with self.subTest(overrides=overrides):
                self.assertInvalid("CONFIG_WINDOW", make_config, **overrides)
        # Hard caps.
        for bad in (0, -5, 20001):
            with self.subTest(max_calls=bad):
                self.assertInvalid("CONFIG_MAX_CALLS", make_config, max_calls=bad)
        self.assertInvalid("CONFIG_RESERVE", make_config, reserve_seconds=39)
        for bad in (40, 0, -1, 86401):
            with self.subTest(window_seconds=bad):
                self.assertInvalid("CONFIG_WINDOW_SECONDS", make_config,
                                   window_seconds=bad)
        for bad in (0, -0.5, 3601):
            with self.subTest(gap=bad):
                self.assertInvalid("CONFIG_GAP", make_config, review_min_gap_s=bad)
        self.assertInvalid("CONFIG_GAP", make_config, store_min_gap_s=float("nan"))
        self.assertInvalid("CONFIG_INTERRUPT", make_config, interrupt_at=0)
        self.assertInvalid("CONFIG_INTERRUPT", make_config, interrupt_at=21)
        for bad in ("../evil", "a/b", "a\\b", ".hidden", "", "x" * 65, "name.once"):
            with self.subTest(batch_id=bad):
                self.assertInvalid("CONFIG_BATCH_ID", make_config, batch_id=bad)
        self.assertInvalid("CONFIG_MODE", make_config, mode="full")
        self.assertInvalid("CONFIG_PLAN", make_config, plan_path="plans/a.json")
        self.assertInvalid("CONFIG_PLAN", make_config, plan_sha256="b" * 64)
        self.assertInvalid("CONFIG_PLAN", make_config, plan_path="plans/a.json",
                           plan_sha256="not-a-sha")

    def test_file_loading_and_parse_errors(self):
        path, data = self.write_config(concurrency=2)
        cfg = B.BatchConfig.from_file(path)
        self.assertEqual(cfg.config_sha256, B.load(path).config_sha256)
        path.write_text("{", encoding="utf-8")
        self.assertInvalid("CONFIG_JSON", B.BatchConfig.from_file, path)
        path.write_text('{"batch_id":"a","batch_id":"b"}', encoding="utf-8")
        self.assertInvalid("CONFIG_JSON", B.BatchConfig.from_file, path)
        self.assertInvalid("CONFIG_FILE", B.BatchConfig.from_file, self.root / "absent.json")

    def test_grant_window_blocks_start_outside_and_tamper_is_detected(self):
        # Past window and future window both refuse start before any directory/marker.
        for index, overrides in enumerate((
                dict(valid_from_utc="2019-01-01T00:00:00Z", valid_until_utc="2020-01-01T00:00:00Z"),
                dict(valid_from_utc="2034-01-01T00:00:00Z", valid_until_utc="2035-01-01T00:00:00Z"))):
            with self.subTest(overrides=overrides):
                cfg = make_config(batch_id=f"b1-window-{index}", **overrides)
                folder, marker = C.batch_paths(cfg)
                self.assertInvalid("GRANT_WINDOW", cfg.check_window, time.time())
                path = self.root / f"window-{index}.json"
                path.write_text(json.dumps(config_dict(batch_id=cfg.batch_id, **overrides)),
                                encoding="utf-8")
                self.assertInvalid("GRANT_WINDOW", C.run_config, "start", path)
                self.assertFalse(folder.exists())
                self.assertFalse(marker.exists())
        # A valid config starts once; a second start never overwrites it.
        cfg = make_config(batch_id="b1-start")
        path = self.root / "start.json"
        path.write_text(json.dumps(config_dict(batch_id="b1-start")), encoding="utf-8")
        folder, marker = C.begin_batch(cfg)
        self.assertTrue(folder.is_dir() and marker.is_file())
        payload = json.loads(marker.read_bytes())
        self.assertEqual(payload["batch_id"], "b1-start")
        self.assertEqual(payload["config_sha256"], cfg.config_sha256)
        self.assertIn("start", payload)
        self.assertIn("mono", payload)
        self.assertInvalid("ALREADY_STARTED", C.begin_batch, cfg)
        self.assertInvalid("ALREADY_STARTED", C.run_config, "start", path)
        self.assertEqual(json.loads(marker.read_bytes()), payload)
        # Resume with a different (tampered) authorization is refused by digest.
        changed = make_config(batch_id="b1-start", max_calls=99)
        self.assertNotEqual(changed.config_sha256, cfg.config_sha256)
        fake = FakeTransport(simple_responder())
        self.assertInvalid("CONFIG_MISMATCH", C.run_batch, folder, changed,
                           transport=fake, verbose=False)
        # Control row tampering is caught on every head() read.
        db = L.connect(folder)
        self.addCleanup(db.close)
        original = self.control(db)
        with db:
            db.execute("UPDATE control SET max_calls=999 WHERE singleton=1")
        self.assertInvalid("CONFIG_TAMPER", L.head, db)
        with db:
            db.execute("UPDATE control SET max_calls=?, config_json=? WHERE singleton=1",
                       (original["max_calls"],
                        original["config_json"].replace('"max_calls":20', '"max_calls":21')))
        self.assertInvalid("CONFIG_TAMPER", L.head, db)
        # Restore the row, then tamper the write-once marker.
        with db:
            db.execute("UPDATE control SET config_json=? WHERE singleton=1",
                       (original["config_json"],))
        self.assertEqual(L.head(db)["config_sha256"], cfg.config_sha256)
        marker.write_bytes(marker.read_bytes().replace(b"b1-start", b"b1-st4rt"))
        self.assertInvalid("MARKER", C.run_batch, folder, cfg, transport=fake, verbose=False)

    def test_status_and_cli_parsing(self):
        self.assertEqual(C.parse_cli(["status"]), ("status", None))
        self.assertEqual(C.parse_cli(["--config", "c.json", "start"]), ("start", "c.json"))
        self.assertEqual(C.parse_cli(["resume", "--config=c.json"]), ("resume", "c.json"))
        self.assertInvalid("COMMAND", C.parse_cli, ["--config"])
        self.assertInvalid("COMMAND", C.parse_cli, ["start", "extra"])
        # status without a config still uses the legacy read-only path; a new batch
        # status without its config file is refused explicitly rather than defaulted.
        self.assertInvalid("CONFIG_FILE", C.run_config, "status", self.root / "missing.json")
        cfg = make_config(batch_id="b1-status")
        folder, _ = C.begin_batch(cfg)
        db = L.connect(folder)
        self.addCleanup(db.close)
        original = self.control(db)
        summary = self.status(folder)
        self.assertEqual(summary["run"], "b1-status")
        self.assertEqual(summary["max_calls"], 20)
        self.assertEqual(summary["concurrency"], 1)
        self.assertEqual(summary["config_sha256"], cfg.config_sha256)
        self.assertEqual(summary["pending"], 0)
        self.assertEqual(summary["mode"], "shard")
        self.assertEqual(summary["used"], 0)
        changed = self.root / "status-changed.json"
        changed.write_text(json.dumps(config_dict(batch_id="b1-status", max_calls=21)),
                           encoding="utf-8")
        self.assertInvalid("CONFIG_MISMATCH", C.run_config, "status", changed)


class SchedulerTests(BatchCase):
    def test_pick_indexed_210k_performance(self):
        cfg = make_config(batch_id="b1-perf", mode="shard", concurrency=4,
                          max_calls=20000, review_min_gap_s=0.03, store_min_gap_s=0.04)
        folder, _, db, _ = self.open_batch(cfg, start_worker=False)
        rows, appid = [], 1
        for count, stage, arg in ((120000, "review", "all"), (40000, "detail", "english"),
                                  (30000, "html", "english"), (20000, "review", "english")):
            rows.extend(("bulk", appid + i, stage, arg) for i in range(count))
            appid += count
        with db:
            inserted = L.enqueue_many(db, rows)
        self.assertEqual(inserted, 210000)
        self.assertEqual(self.control(db)["pending"], 210000)
        self.assertEqual(db.execute("SELECT count(*) FROM jobs").fetchone()[0], 210000)
        # The per-bucket point query must be served by the new index, not a table scan.
        plan = " ".join(str(r[-1]) for r in db.execute(
            "EXPLAIN QUERY PLAN SELECT * FROM jobs WHERE stage=? AND arg=? AND state=? "
            "ORDER BY due,id LIMIT 1", ("review", "all", "queued")))
        self.assertIn("USING INDEX pending_", plan)
        self.assertNotIn("SCAN jobs", plan)
        cand_plan = " ".join(str(r[-1]) for r in db.execute(
            "EXPLAIN QUERY PLAN " + L._CANDIDATE_SQL))
        self.assertIn("pending_bucket", cand_plan)
        self.assertNotIn("SCAN jobs", cand_plan)
        now = time.time()
        timings, stages = [], []
        for i in range(1000):
            begin = time.perf_counter()
            choice = L.pick(db, now + i * 0.001)
            timings.append((time.perf_counter() - begin) * 1000.0)
            self.assertIsNotNone(choice)
            row, delay, gap, pending = choice
            stages.append(row["stage"])
            self.assertEqual(pending, 210000)
            self.assertEqual(delay, 0.0)
        ordered = sorted(timings)
        total_ms = sum(timings)
        p50 = statistics.median(timings)
        p95 = ordered[max(0, math.ceil(0.95 * len(ordered)) - 1)]
        self.assertEqual(stages[0], "html")  # highest priority bucket wins ties
        # Reproducible offline regression thresholds.
        self.assertLess(total_ms, 5000.0,
                        msg=f"1000 pick calls took {total_ms:.1f} ms; p95={p95:.3f} ms")
        self.assertLess(p95, 5.0, msg=f"pick p95={p95:.3f} ms; total={total_ms:.1f} ms")
        self.perf = dict(total_ms=total_ms, p50_ms=p50, p95_ms=p95,
                         max_ms=max(timings), calls=1000, pending=210000)
        # Multi-slot variant: one ready review + one ready store, remainder paced.
        ready, wait, pending = L.pick_many(db, now, 4)
        self.assertEqual(pending, 210000)
        self.assertEqual([row["stage"] for row, _ in ready], ["html", "review"])
        self.assertIsNotNone(wait)
        self.assertGreater(wait, 0.0)

    def test_new_six_digit_names_cross_10000_and_legacy_four_digit(self):
        # Legacy S1-local ledger keeps 4-digit file names and restore().
        legacy_folder = self.root / "legacy"
        L.create(legacy_folder, 100.0, 50.0)
        legacy = L.connect(legacy_folder)
        self.addCleanup(legacy.close)
        worker = L.worker_start(legacy, 100.0)
        job, delay, gap, pending = L.pick(legacy, 100.0)
        self.assertEqual(job["stage"], "catalog")
        seq = L.reserve(legacy, job, worker, 100.0, 50.0, gap, pending)
        wire = catalog_wire([1, 2, 3])
        result, body = P.decode("catalog", 0, "page", wire, 100.1)
        ev = L.event(seq, 100.1, 200, result=result, wire=wire)
        L.save(legacy_folder, ev, body)
        self.assertTrue((legacy_folder / "raw" / "0001.body").is_file())
        self.assertTrue((legacy_folder / "events" / "0001.json").is_file())
        self.assertEqual(ev["artifact"], "raw/0001.body")
        L.finish(legacy, legacy_folder, ev)
        L.restore(legacy, legacy_folder, 101.0)

        # New batch ledger: small sequence numbers already use 6 digits.
        small_cfg = make_config(batch_id="b1-small", max_calls=10)
        small_folder, _, small_db, small_worker = self.open_batch(small_cfg)
        with small_db:
            L.add_sample(small_db, "retry_gap", [123], target_stages=["html"])
        now = time.time()
        ready, wait, pending = L.pick_many(small_db, now, 1)
        self.assertEqual(len(ready), 1)
        row, gap = ready[0]
        seq = L.reserve(small_db, row, small_worker, time.time(), time.monotonic(),
                        gap, pending)
        self.assertEqual(seq, 1)
        wire = html_wire(123)
        result, body = P.decode("html", 123, "english", wire, time.time())
        ev = L.event(seq, time.time(), 200, result=result, wire=wire)
        L.save(small_folder, ev, body, width=L.head(small_db)["seq_width"])
        self.assertEqual(ev["artifact"], "raw/000001.body")
        self.assertTrue((small_folder / "raw" / "000001.body").is_file())
        self.assertTrue((small_folder / "events" / "000001.json").is_file())
        L.finish(small_db, small_folder, ev)
        L.restore(small_db, small_folder, time.time())
        self.assertInvalid("BODY_PATH", L.read_body, small_folder, ev, 4)

        # max_calls=12000 crosses seq 10,000: fast-forward 9,999 finished filler attempts
        # with matching event files, then use the normal reserve/save/finish/restore path.
        cfg = make_config(batch_id="b1-cross", mode="shard", max_calls=12000,
                          window_seconds=3600, reserve_seconds=45)
        folder, _, db, worker = self.open_batch(cfg)
        base = time.time() - 1000.0
        filler = 9999
        events_dir = folder / "events"
        jobs_rows, attempt_rows = [], []
        with db:
            for i in range(1, filler + 1):
                jobs_rows.append((1_000_000 + i, "bulk", i, "review", "all",
                                  "failed", 0.0, None))
            db.executemany("""INSERT INTO jobs(id,cohort,appid,stage,arg,state,due,result)
                              VALUES(?,?,?,?,?,?,?,?)""", jobs_rows)
            for i in range(1, filler + 1):
                moment = base + i * 0.001
                ev = L.event(i, moment, error="TIMEOUT")
                (events_dir / f"{i:06d}.json").write_bytes(P.packed(ev))
                attempt_rows.append((i, 1_000_000 + i, None, 2, moment - 0.0005, 0.0, 0,
                                     moment, None, "TIMEOUT", None, None, None, None,
                                     None, None))
            db.executemany("""INSERT INTO attempts(seq,job,worker,try_no,started,gap,pending,
                              finished,http,error,retry_after,wire_bytes,wire_sha,artifact,
                              bytes,sha256) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                           attempt_rows)
            L.add_sample(db, "update", [5001, 5002])
        self.assertEqual(L.used(db), 9999)
        # seq 10,000 through the real path.
        ready, wait, pending = L.pick_many(db, time.time(), 1)
        self.assertEqual(len(ready), 1)
        row, gap = ready[0]
        seq = L.reserve(db, row, worker, time.time(), time.monotonic(), gap, pending)
        self.assertEqual(seq, 10000)
        wire = review_wire(50)
        result, body = P.decode(row["stage"], row["appid"], row["arg"], wire, time.time())
        ev = L.event(seq, time.time(), 200, result=result, wire=wire)
        L.save(folder, ev, body, width=L.head(db)["seq_width"])
        L.finish(db, folder, ev)
        self.assertTrue((folder / "raw" / "010000.body").is_file())
        self.assertTrue((folder / "events" / "010000.json").is_file())
        self.assertFalse((folder / "raw" / "10000.body").exists())
        self.assertEqual(self.control(db)["pending"],
                         db.execute("SELECT count(*) FROM jobs WHERE state IN "
                                    "('queued','wait')").fetchone()[0])
        # seq 10,001 reserved then "crash" before any evidence is written.
        ready, wait, pending = L.pick_many(db, time.time(), 1)
        if not ready:
            now = time.time() + (wait or 0.0) + 0.001
            ready, wait, pending = L.pick_many(db, now, 1)
        row, gap = ready[0]
        seq = L.reserve(db, row, worker, time.time() + 1.0, time.monotonic(),
                        gap, pending)
        self.assertEqual(seq, 10001)
        db.close()
        db = L.connect(folder)
        self.addCleanup(db.close)
        now2 = time.time() + 2.0
        L.restore(db, folder, now2)
        rows = {r["seq"]: r for r in db.execute("SELECT * FROM trace ORDER BY seq")}
        self.assertEqual(len(rows), 10001)
        self.assertEqual(rows[10000]["error"], None)
        self.assertEqual(rows[10000]["artifact"], "raw/010000.body")
        self.assertEqual(rows[10001]["error"], "INTERRUPTED")
        self.assertTrue((folder / "events" / "010001.json").is_file())
        self.assertFalse((folder / "raw" / "010001.body").exists())
        summary = L.status(db)
        self.assertEqual(summary["used"], 10001)
        self.assertEqual(summary["remaining"], 1999)
        self.assertEqual(summary["seq_width"], 6)


class QueueSemanticsTests(BatchCase):
    def test_update_refreshes_all_even_below_100_and_sample_rule_unchanged(self):
        cfg = make_config(batch_id="b1-update", mode="shard", concurrency=1,
                          max_calls=30, review_min_gap_s=0.01, store_min_gap_s=0.01)
        folder, _, db, worker = self.open_batch(cfg)
        with db:
            L.add_sample(db, "update", [900005])
        outcome = self.drive_synthetic(
            db, folder, cfg, worker,
            lambda job: (review_wire(80) if job["stage"] == "review" else
                         detail_wire(job["appid"]) if job["stage"] == "detail" else
                         html_wire(job["appid"])))
        self.assertEqual(outcome, "DONE")
        rows = self.attempts(db)
        seen = sorted((r["stage"], r["arg"], r["error"]) for r in rows)
        self.assertEqual(seen, [
            ("detail", "english", None), ("html", "english", None),
            ("review", "all", None), ("review", "english", None),
            ("review", "schinese", None)])
        self.assertEqual(self.control(db)["pending"], 0)
        self.assertEqual(db.execute("SELECT force_full FROM sample WHERE cohort='update'"
                                    ).fetchone()[0], 1)

        # Ordinary cohorts keep the signed rule: all < 100 stops after review:all.
        cfg2 = make_config(batch_id="b1-sample-rule", mode="shard", concurrency=1,
                           max_calls=30, review_min_gap_s=0.01, store_min_gap_s=0.01)
        folder2, _, db2, worker2 = self.open_batch(cfg2)
        with db2:
            L.add_sample(db2, "random", [900010])
        outcome2 = self.drive_synthetic(db2, folder2, cfg2, worker2,
                                        lambda job: review_wire(80))
        self.assertEqual(outcome2, "DONE")
        self.assertEqual([(r["stage"], r["arg"]) for r in self.attempts(db2)],
                         [("review", "all")])
        self.assertEqual(db2.execute("SELECT count(*) FROM jobs").fetchone()[0], 1)

    def test_retry_gap_runs_only_target_stages_without_spreading(self):
        cfg = make_config(batch_id="b1-retry", mode="retry_gap", concurrency=1,
                          max_calls=20, review_min_gap_s=0.01, store_min_gap_s=0.01)
        folder, _, db, worker = self.open_batch(cfg)
        with db:
            L.add_sample(db, "retry_gap", [900020], target_stages=["html"])
            L.add_sample(db, "retry_gap", [900021], target_stages=["detail"])
            L.add_sample(db, "retry_gap", [900022], target_stages=["review:english"])
        stored = dict((r["appid"], json.loads(r["target_stages"])) for r in db.execute(
            "SELECT appid,target_stages FROM sample WHERE cohort='retry_gap'"))
        self.assertEqual(stored, {900020: ["html"], 900021: ["detail"],
                                  900022: ["review:english"]})
        outcome = self.drive_synthetic(
            db, folder, cfg, worker,
            lambda job: (review_wire(300) if job["stage"] == "review" else
                         detail_wire(job["appid"]) if job["stage"] == "detail" else
                         html_wire(job["appid"])))
        self.assertEqual(outcome, "DONE")
        rows = self.attempts(db)
        seen = sorted((r["appid"], r["stage"], r["arg"], r["error"]) for r in rows)
        self.assertEqual(seen, [
            (900020, "html", "english", None),
            (900021, "detail", "english", None),
            (900022, "review", "english", None)])
        # No review/detail/html expansion was queued by a successful retry_gap stage.
        self.assertEqual(db.execute("SELECT count(*) FROM jobs").fetchone()[0], 3)
        self.assertEqual(db.execute("SELECT count(*) FROM sample WHERE cohort!='retry_gap'"
                                    ).fetchone()[0], 0)
        self.assertEqual(self.control(db)["pending"], 0)


class ConcurrencyTests(BatchCase):
    def seed_two_lanes(self, db, updates=(1001, 1002, 1003, 1004), html_ids=(2001, 2002, 2003, 2004)):
        with db:
            L.add_sample(db, "update", list(updates))
            L.add_sample(db, "retry_gap", list(html_ids), target_stages=["html"])

    def test_two_and_four_way_concurrency_peaks_pacing_and_cap(self):
        for concurrency, max_calls, latency in ((2, 8, 0.20), (4, 12, 0.30)):
            with self.subTest(concurrency=concurrency):
                cfg = make_config(batch_id=f"b1-c{concurrency}", mode="shard",
                                  concurrency=concurrency, max_calls=max_calls,
                                  review_min_gap_s=0.05, store_min_gap_s=0.06)
                folder, _, db, _ = self.open_batch(cfg, start_worker=False)
                self.seed_two_lanes(db)
                transport = FakeTransport(simple_responder(latency=latency))
                code = C.run_batch(folder, cfg, transport=transport, hard_timer=False,
                                   verbose=False)
                self.assertEqual(code, 0)
                rows = self.attempts(db)
                self.assertEqual(len(rows), max_calls)
                self.assertEqual(len(transport.calls), max_calls)
                self.assertEqual([r["seq"] for r in rows], list(range(1, max_calls + 1)))
                self.assertEqual(max(r["seq"] for r in rows), max_calls)
                self.assertEqual(transport.peak, concurrency)
                ledger_peak, overlaps = sweep_peak(rows)
                self.assertEqual(ledger_peak, concurrency)
                self.assertGreater(overlaps, 0)
                # Per-channel start spacing and recorded gap are exactly the config floor.
                for lane_name, stage_gap in (("review", cfg.review_min_gap_s),
                                             ("store", cfg.store_min_gap_s)):
                    lane_rows = sorted((r for r in rows if L.lane(r["stage"]) == lane_name),
                                       key=lambda r: r["started"])
                    self.assertGreaterEqual(len(lane_rows), 2)
                    for row in lane_rows:
                        self.assertEqual(row["gap"], stage_gap)
                    for before, after in zip(lane_rows, lane_rows[1:]):
                        self.assertGreaterEqual(after["started"] - before["started"],
                                                stage_gap - 0.001)
                self.assertTrue(all(r["finished"] is not None for r in rows))
                summary = L.status(db)
                self.assertEqual(summary["state"], "COUNT")
                self.assertEqual(summary["used"], max_calls)
                self.assertEqual(summary["remaining"], 0)
                self.assertEqual(summary["pending"],
                                 db.execute("SELECT count(*) FROM jobs WHERE state IN "
                                            "('queued','wait')").fetchone()[0])
                self.assertEqual(db.execute("SELECT count(*) FROM jobs WHERE state='flying'"
                                            ).fetchone()[0], 0)

    def test_max_calls_hard_cap_never_sends_one_more(self):
        cfg = make_config(batch_id="b1-cap", mode="shard", concurrency=4, max_calls=1,
                          review_min_gap_s=0.05, store_min_gap_s=0.06)
        folder, _, db, _ = self.open_batch(cfg, start_worker=False)
        self.seed_two_lanes(db, updates=(1001,), html_ids=(2001,))
        transport = FakeTransport(simple_responder(latency=0.02))
        code = C.run_batch(folder, cfg, transport=transport, hard_timer=False,
                           verbose=False)
        self.assertEqual(code, 0)
        rows = self.attempts(db)
        self.assertEqual(len(rows), 1)
        self.assertEqual(len(transport.calls), 1)
        self.assertEqual(rows[0]["seq"], 1)
        self.assertEqual(rows[0]["error"], None)
        self.assertEqual(self.control(db)["status"], "COUNT")
        self.assertEqual(L.used(db), 1)
        self.assertEqual(L.status(db)["remaining"], 0)
        # Direct reserve beyond the configured ceiling is refused with COUNT.
        with db:
            db.execute("UPDATE control SET status='RUNNING' WHERE singleton=1")
        with self.assertRaises(P.Invalid) as caught:
            ready, wait, pending = L.pick_many(db, time.time(), 1)
            self.assertTrue(ready)
            L.reserve(db, ready[0][0], 1, time.time(), time.monotonic(), ready[0][1], pending)
        self.assertEqual(caught.exception.args[0], "COUNT")
        self.assertEqual(L.used(db), 1)

    def test_429_stops_new_dispatch_drains_inflight_and_blocks(self):
        cfg = make_config(batch_id="b1-429", mode="shard", concurrency=4, max_calls=20,
                          review_min_gap_s=0.15, store_min_gap_s=0.18)
        folder, _, db, _ = self.open_batch(cfg, start_worker=False)
        self.seed_two_lanes(db)

        def special(job):
            if job["stage"] == "html" and job["appid"] == 2001:
                return dict(latency=0.05, status=429, retry=5)
            return None

        transport = FakeTransport(simple_responder(latency=0.40, special=special))
        code = C.run_batch(folder, cfg, transport=transport, hard_timer=False,
                           verbose=False)
        self.assertEqual(code, 2)
        rows = self.attempts(db)
        self.assertEqual(len(rows), 2)
        self.assertEqual(len(transport.calls), 2)
        self.assertEqual(rows[0]["http"], 429)
        self.assertEqual(rows[0]["error"], "HTTP_429")
        self.assertEqual(rows[0]["appid"], 2001)
        self.assertEqual(rows[1]["error"], None)
        self.assertEqual(rows[1]["http"], 200)
        # The companion request was already in flight before the 429 and drained cleanly.
        self.assertLessEqual(rows[1]["started"], rows[0]["finished"])
        self.assertTrue(all(r["finished"] is not None for r in rows))
        blocked_record = next(c for c in transport.calls
                              if c["stage"] == "html" and c["appid"] == 2001)
        # The companion transport call was already active before the 429 returned.
        self.assertTrue(all(c["started"] <= blocked_record["finished"] + 0.001
                            for c in transport.calls))
        summary = L.status(db)
        self.assertEqual(summary["state"], "BLOCKED")
        self.assertEqual(summary["used"], 2)
        self.assertEqual(summary["queue"].get("flying", 0), 0)
        self.assertEqual(transport.peak, 2)  # only the two launched before the block
        # A BLOCKED ledger refuses to resume.
        self.assertInvalid("CLOSED", C.run_batch, folder, cfg, transport=transport,
                           hard_timer=False, verbose=False)

    def test_four_way_crash_recovery_settles_all_in_flight(self):
        cfg = make_config(batch_id="b1-crash", mode="shard", concurrency=4, max_calls=20,
                          review_min_gap_s=0.02, store_min_gap_s=0.03)
        folder, _, db, worker = self.open_batch(cfg)
        self.seed_two_lanes(db)
        width = L.head(db)["seq_width"]
        inflight = []
        deadline = time.time() + 5.0
        while len(inflight) < 4 and time.time() < deadline:
            now = time.time()
            ready, wait, pending = L.pick_many(db, now, 4 - len(inflight))
            for row, gap in ready:
                seq = L.reserve(db, row, worker, time.time(), time.monotonic(), gap, pending)
                inflight.append((dict(row), seq))
                if len(inflight) == 4:
                    break
            if len(inflight) < 4 and not ready:
                time.sleep(max(wait or 0.002, 0.002))
        self.assertEqual([seq for _, seq in inflight], [1, 2, 3, 4])
        self.assertEqual(db.execute("SELECT count(*) FROM jobs WHERE state='flying'"
                                    ).fetchone()[0], 4)
        # Only the first of the four wrote event+body before the crash.
        first_row, first_seq = inflight[0]
        if first_row["stage"] == "review":
            wire = review_wire(50)
        elif first_row["stage"] == "detail":
            wire = detail_wire(first_row["appid"])
        else:
            wire = html_wire(first_row["appid"])
        result, body = P.decode(first_row["stage"], first_row["appid"], first_row["arg"],
                                wire, time.time())
        ev = L.event(first_seq, time.time(), 200, result=result, wire=wire)
        L.save(folder, ev, body, width=width)
        self.assertTrue((folder / "raw" / f"{first_seq:06d}.body").is_file())
        # Crash: close without finishing; reopen and restore.
        db.close()
        db = L.connect(folder)
        self.addCleanup(db.close)
        now2 = time.time()
        L.restore(db, folder, now2)
        rows = {r["seq"]: r for r in self.attempts(db)}
        self.assertEqual(sorted(rows), [1, 2, 3, 4])
        self.assertEqual(rows[first_seq]["error"], None)
        self.assertEqual(rows[first_seq]["artifact"], f"raw/{first_seq:06d}.body")
        self.assertEqual(rows[first_seq]["http"], 200)
        for seq in (1, 2, 3, 4):
            if seq == first_seq:
                continue
            self.assertEqual(rows[seq]["error"], "INTERRUPTED")
            self.assertIsNone(rows[seq]["artifact"])
            self.assertAlmostEqual(rows[seq]["finished"], now2, places=3)
        self.assertTrue(all(r["finished"] is not None for r in rows.values()))
        self.assertEqual(L.used(db), 4)
        self.assertEqual(db.execute("SELECT count(*) FROM jobs WHERE state='flying'"
                                    ).fetchone()[0], 0)
        states = dict(db.execute("SELECT id,state FROM jobs WHERE id IN (%s)" %
                                 ",".join(str(job_id) for job_id in
                                          [r["job"] for r in rows.values()])))
        self.assertEqual(states[rows[first_seq]["job"]], "ok")
        for seq in (1, 2, 3, 4):
            if seq != first_seq:
                self.assertEqual(states[rows[seq]["job"]], "wait")
                self.assertAlmostEqual(
                    db.execute("SELECT due FROM jobs WHERE id=?",
                               (rows[seq]["job"],)).fetchone()[0], now2 + 30.0, places=3)
        self.assertEqual(self.control(db)["pending"],
                         db.execute("SELECT count(*) FROM jobs WHERE state IN "
                                    "('queued','wait')").fetchone()[0])
        # Restore is idempotent and does not treat legitimate parallel flights as damage.
        L.restore(db, folder, now2 + 1.0)
        self.assertEqual(L.used(db), 4)
        self.assertEqual({r["error"] for r in self.attempts(db)} - {None, "INTERRUPTED"},
                         set())
        # A new worker may start on the restored ledger; the crashed one is ABNORMAL.
        worker2 = L.worker_start(db, now2 + 1.0)
        self.assertEqual(worker2, 2)
        workers = [dict(r) for r in db.execute("SELECT * FROM workers ORDER BY id")]
        self.assertEqual(workers[0]["outcome"], "ABNORMAL")
        self.assertEqual(workers[1]["start_used"], 4)
        # F1 regression: three local INTERRUPTED settlements must not count as a 3-error
        # system streak. Resume the crashed batch and finish the retries as try_no=2.
        with db:
            db.execute("UPDATE jobs SET due=0 WHERE state='wait'")  # the 30 s delay elapsed
        db.close()
        transport = FakeTransport(simple_responder(latency=0.01))
        code = C.run_batch(folder, cfg, transport=transport, hard_timer=False, verbose=False)
        self.assertEqual(code, 0)
        db = L.connect(folder)
        self.addCleanup(db.close)
        self.assertIn(L.status(db)["state"], ("DONE", "COUNT"))
        rows = self.attempts(db)
        crashed = [r for r in rows if r["error"] == "INTERRUPTED"]
        self.assertEqual(len(crashed), 3)
        for row in crashed:
            self.assertEqual(row["try_no"], 1)
            retried = [r for r in rows if r["job"] == row["job"] and r["try_no"] == 2]
            self.assertEqual(len(retried), 1)
            self.assertIsNone(retried[0]["error"])
            self.assertEqual(retried[0]["http"], 200)
        # No duplicate writes: one row per (job, try_no) and a gapless seq sequence.
        self.assertEqual(len({(r["job"], r["try_no"]) for r in rows}), len(rows))
        self.assertEqual([r["seq"] for r in rows], list(range(1, len(rows) + 1)))
        self.assertEqual(db.execute("SELECT count(*) FROM attempts").fetchone()[0], len(rows))
        self.assertGreater(len(rows), 4)

    def test_interrupt_drains_inflight_then_resumes(self):
        cfg = make_config(batch_id="b1-pause", mode="shard", concurrency=2, max_calls=6,
                          review_min_gap_s=0.02, store_min_gap_s=0.03, interrupt_at=1)
        folder, _, db, _ = self.open_batch(cfg, start_worker=False)
        self.seed_two_lanes(db)
        transport = FakeTransport(simple_responder(latency=0.06))
        code = C.run_batch(folder, cfg, transport=transport, hard_timer=False,
                           verbose=False)
        self.assertEqual(code, 75)
        rows = self.attempts(db)
        self.assertEqual(len(rows), 2)  # both launched at t0, then PAUSE_TEST
        self.assertTrue(all(r["finished"] is not None and r["error"] is None for r in rows))
        summary = L.status(db)
        self.assertEqual(summary["state"], "PAUSE_TEST")
        self.assertEqual(summary["interrupted"], 1)
        # Resume: the pause flag is recorded, no more requests are emitted after BLOCK, and
        # the remaining budget runs down to the exact max_calls ceiling.
        code2 = C.run_batch(folder, cfg, transport=transport, hard_timer=False,
                            verbose=False)
        self.assertEqual(code2, 0)
        rows = self.attempts(db)
        self.assertEqual(len(rows), 6)
        self.assertEqual(len(transport.calls), 6)
        self.assertEqual(L.status(db)["state"], "COUNT")
        self.assertTrue(all(r["finished"] is not None and r["error"] is None for r in rows))
        self.assertEqual([r["seq"] for r in rows], [1, 2, 3, 4, 5, 6])


class OfflinePatchTests(BatchCase):
    """Stage-2 regressions: F6a challenge detection and F6b single-item anomalies."""

    def seed_retry(self, db, cohorts):
        with db:
            for appid, tokens in cohorts:
                L.add_sample(db, "retry_gap", [appid], target_stages=tokens)

    def drive(self, cfg, cohorts, respond):
        folder, _, db, _ = self.open_batch(cfg, start_worker=False)
        self.seed_retry(db, cohorts)
        transport = FakeTransport(respond)
        code = C.run_batch(folder, cfg, transport=transport, hard_timer=False, verbose=False)
        return code, folder, db, transport

    # ---------------- F6a ----------------
    def test_f6a_normal_page_with_scary_title_extracts_tags(self):
        page = (b'<html lang="en"><title>Access Denied on Steam</title>'
                b'<link rel="canonical" href="https://store.steampowered.com/app/555/'
                b'Just-A-Moment/">'
                b'<div class="popular_tags"><a class="app_tag"> Cozy </a>'
                b'<a class="app_tag"> Town </a></div></html>')
        self.assertEqual(P.store_tags(page, 555), ["Cozy", "Town"])
        for title in ("Just a moment...", "Too Many Requests", "Please solve CAPTCHA"):
            bare = f'<html lang="en"><head><title>{title}</title></head><body>x</body></html>'.encode()
            with self.assertRaises(P.Invalid) as caught:
                P.store_tags(bare, 555)
            self.assertEqual(caught.exception.args[0], "CHALLENGE")
        # A challenge form is refused even when a canonical link is present.
        forged = page.replace(b"</html>", b'<div id="challenge-form"></div></html>')
        with self.assertRaises(P.Invalid) as caught:
            P.store_tags(forged, 555)
        self.assertEqual(caught.exception.args[0], "CHALLENGE")
        # A real-looking normal page with a challenge-looking title now succeeds end to end.
        cfg = make_config(batch_id="b1-f6a-ok", mode="retry_gap", concurrency=1,
                          max_calls=5, review_min_gap_s=0.03, store_min_gap_s=0.04)
        code, folder, db, _ = self.drive(
            cfg, [(555, ["html"])], lambda job: dict(latency=0.0, status=200, wire=page))
        self.assertEqual(code, 0)
        rows = self.attempts(db)
        self.assertEqual(len(rows), 1)
        self.assertIsNone(rows[0]["error"])
        self.assertEqual(rows[0]["http"], 200)
        self.assertEqual(L.status(db)["state"], "DONE")
        # A challenge interstitial without normal canonical still blocks the batch.
        cfg2 = make_config(batch_id="b1-f6a-block", mode="retry_gap", concurrency=1,
                           max_calls=5, review_min_gap_s=0.03, store_min_gap_s=0.04)
        bare = b'<html lang="en"><head><title>Just a moment...</title></head><body>x</body></html>'
        code2, _, db2, _ = self.drive(
            cfg2, [(556, ["html"])], lambda job: dict(latency=0.0, status=200, wire=bare))
        self.assertEqual(code2, 2)
        self.assertEqual(L.status(db2)["state"], "BLOCKED")
        self.assertEqual(self.attempts(db2)[0]["error"], "CHALLENGE")

    # ---------------- F6b: single-item anomalies ----------------
    def anomaly_responder(self, outcomes, latency=0.0):
        def respond(job):
            kind = outcomes[job["appid"]]
            if kind == "DETAIL_UNAVAILABLE":
                wire = P.packed({str(job["appid"]): {"success": False}})
                return dict(latency=latency, status=200, wire=wire)
            if kind == "OK":
                return dict(latency=latency, status=200, wire=html_wire(job["appid"]))
            return dict(latency=latency, status=int(kind), retry=None)
        return respond

    def test_f6b_item_anomalies_are_terminal_and_never_trip_three_error_check(self):
        outcomes = {2001: "302", 2002: "404", 2003: "DETAIL_UNAVAILABLE"}
        cfg = make_config(batch_id="b1-f6b-item", mode="retry_gap", concurrency=1,
                          max_calls=10, review_min_gap_s=0.03, store_min_gap_s=0.04)
        code, folder, db, _ = self.drive(
            cfg, [(2001, ["html"]), (2002, ["html"]), (2003, ["detail"])],
            self.anomaly_responder(outcomes))
        self.assertEqual(code, 0)
        self.assertEqual(L.status(db)["state"], "DONE")
        rows = self.attempts(db)
        self.assertEqual(len(rows), 3)
        self.assertEqual(sorted(r["appid"] for r in rows), [2001, 2002, 2003])
        expected = {2001: ("HTTP_302", 302), 2002: ("HTTP_404", 404),
                    2003: ("DETAIL_UNAVAILABLE", 200)}
        for row in rows:
            self.assertEqual((row["error"], row["http"]), expected[row["appid"]])
            self.assertEqual(row["try_no"], 1)
            self.assertIsNone(row["artifact"])
            self.assertIsNone(row["bytes"])
        jobs = [dict(r) for r in db.execute("SELECT * FROM jobs ORDER BY id")]
        self.assertTrue(all(j["state"] == "failed" for j in jobs), jobs)
        self.assertTrue(all(j["result"] is None for j in jobs))
        # No 30 s waiting state and no pending count for terminal item anomalies.
        self.assertEqual(self.control(db)["pending"], 0)
        self.assertEqual(db.execute("SELECT count(*) FROM jobs WHERE state IN ('wait','queued')"
                                    ).fetchone()[0], 0)
        # Still no redirect following and no Location field of any kind is recorded.
        for path in (folder / "events").iterdir():
            text = path.read_text(encoding="utf-8").lower()
            self.assertNotIn("location", text)
            self.assertEqual(set(json.loads(path.read_text(encoding="utf-8"))),
                             {"seq", "finished", "http", "error", "retry_after", "wire_bytes",
                              "wire_sha", "artifact", "bytes", "sha256", "result"})

    def test_f6b_eight_consecutive_item_anomalies_trip_check_and_success_breaks_run(self):
        outcomes = {2100 + n: "302" for n in range(1, 9)}
        cfg = make_config(batch_id="b1-f6b-eight", mode="retry_gap", concurrency=1,
                          max_calls=20, review_min_gap_s=0.03, store_min_gap_s=0.01)
        code, _, db, _ = self.drive(
            cfg, [(2100 + n, ["html"]) for n in range(1, 9)],
            self.anomaly_responder(outcomes, latency=0.005))
        self.assertEqual(code, 2)
        self.assertEqual(L.status(db)["state"], "CHECK")
        rows = self.attempts(db)
        self.assertEqual(len(rows), 8)
        self.assertTrue(all(r["error"] == "HTTP_302" and r["try_no"] == 1 for r in rows))
        self.assertEqual(self.control(db)["pending"], 0)
        # 4 anomalies, one success, 4 anomalies: the success breaks the run, DONE.
        outcomes2 = {2200 + n: ("OK" if n == 5 else "302") for n in range(1, 10)}
        cfg2 = make_config(batch_id="b1-f6b-break", mode="retry_gap", concurrency=1,
                           max_calls=20, review_min_gap_s=0.03, store_min_gap_s=0.01)
        code2, _, db2, _ = self.drive(
            cfg2, [(2200 + n, ["html"]) for n in range(1, 10)],
            self.anomaly_responder(outcomes2, latency=0.005))
        self.assertEqual(code2, 0)
        self.assertEqual(L.status(db2)["state"], "DONE")
        rows2 = self.attempts(db2)
        self.assertEqual(len(rows2), 9)
        self.assertEqual(sum(1 for r in rows2 if r["error"] is None), 1)

    def test_f6b_block_responses_still_block_and_system_errors_still_check(self):
        for status in (401, 403, 429):
            with self.subTest(status=status):
                cfg = make_config(batch_id=f"b1-f6b-{status}", mode="retry_gap", concurrency=1,
                                  max_calls=5, review_min_gap_s=0.03, store_min_gap_s=0.04)
                code, _, db, _ = self.drive(
                    cfg, [(2301, ["html"])],
                    lambda job, s=status: dict(latency=0.0, status=s, retry=5))
                self.assertEqual(code, 2)
                self.assertEqual(L.status(db)["state"], "BLOCKED")
                self.assertEqual(self.attempts(db)[0]["http"], status)
        # Transport / 5xx: three consecutive system errors still CHECK.
        cfg = make_config(batch_id="b1-f6b-503", mode="retry_gap", concurrency=1,
                          max_calls=10, review_min_gap_s=0.03, store_min_gap_s=0.04)
        code, _, db, _ = self.drive(
            cfg, [(2401, ["html"]), (2402, ["html"]), (2403, ["html"]), (2404, ["html"])],
            lambda job: dict(latency=0.0, status=503, retry=None))
        self.assertEqual(code, 2)
        self.assertEqual(L.status(db)["state"], "CHECK")
        rows = self.attempts(db)
        self.assertEqual(len(rows), 3)
        self.assertTrue(all(r["error"] == "HTTP_503" and r["try_no"] == 1 for r in rows))

    def test_f6b_catalog_302_keeps_original_retry_and_check_rule(self):
        cfg = make_config(batch_id="b1-f6b-cat", mode="sample", concurrency=1, max_calls=5,
                          fetch_catalog=True, include_anchors=False,
                          review_min_gap_s=0.03, store_min_gap_s=0.04)
        folder, _, db, _ = self.open_batch(cfg, start_worker=False)
        worker = L.worker_start(db, time.time())
        now = time.time()
        ready, _, pending = L.pick_many(db, now, 1)
        row, gap = ready[0]
        self.assertEqual((row["stage"], row["arg"]), ("catalog", "page"))
        seq = L.reserve(db, row, worker, now, time.monotonic(), gap, pending)
        L.finish(db, folder, L.event(seq, now + 0.1, 302, "HTTP_302", 0))
        job = dict(db.execute("SELECT * FROM jobs WHERE id=?", (row["id"],)).fetchone())
        # Catalog 302 still waits for its one retry and does not CHECK on the first try.
        self.assertEqual((job["state"], job["due"]), ("wait", now + 0.1 + 30))
        self.assertIsNone(L.halt_reason(db))
        with db:
            db.execute("UPDATE jobs SET due=0 WHERE id=?", (row["id"],))
            db.execute("UPDATE lane_state SET last_started=0 WHERE lane='catalog'")
        later = time.time() + 1.0
        ready, _, pending = L.pick_many(db, later, 1)
        row2, gap = ready[0]
        self.assertEqual(row2["state"], "wait")
        seq2 = L.reserve(db, row2, worker, later, time.monotonic() + 5.0, gap, pending)
        L.finish(db, folder, L.event(seq2, later + 0.1, 302, "HTTP_302", 0))
        rows = self.attempts(db)
        self.assertEqual([(r["try_no"], r["error"]) for r in rows],
                         [(1, "HTTP_302"), (2, "HTTP_302")])
        self.assertEqual(L.halt_reason(db), "CHECK")

    def test_f6b_interrupted_does_not_participate_in_item_or_system_streaks(self):
        cfg = make_config(batch_id="b1-f6b-sql", mode="retry_gap", concurrency=1,
                          max_calls=30, review_min_gap_s=0.03, store_min_gap_s=0.04)
        folder, _, db, _ = self.open_batch(cfg, start_worker=False)
        with db:
            L.add_sample(db, "retry_gap", [2500 + n for n in range(1, 12)],
                         target_stages=["html"])
        worker = L.worker_start(db, time.time())
        jobs = [r["id"] for r in db.execute("SELECT id FROM jobs ORDER BY id")]

        def put(seq, error, http, finished, stage="html", try_no=1):
            db.execute("""INSERT INTO attempts(seq,job,worker,try_no,started,gap,pending,finished,
                          http,error) VALUES(?,?,?,?,?,?,?,?,?,?)""",
                       (seq, jobs[(seq - 1) % len(jobs)], worker, try_no, finished - 0.1, 0.04,
                        0, finished, http, error))
        # INTERRUPTED does not participate: 3 item anomalies, one INTERRUPTED settlement
        # and 4 more anomalies are 7 in the run, not 8; the 8th real anomaly trips CHECK.
        with db:
            for n in range(1, 4):
                put(n, "HTTP_302", 302, 100.0 + n)
            put(4, "INTERRUPTED", None, 104.5, try_no=2)
            for n in range(5, 9):
                put(n, "HTTP_302", 302, 100.0 + n)
            self.assertIsNone(L.halt_reason(db))
            put(9, "HTTP_302", 302, 110.0)
            self.assertEqual(L.halt_reason(db), "CHECK")
        # System streak: INTERRUPTED is skipped; three real system errors still CHECK.
        with db:
            db.execute("DELETE FROM attempts")
            put(1, "HTTP_502", 502, 100.0)
            put(2, "HTTP_502", 502, 100.1)
            put(3, "INTERRUPTED", None, 100.2)
            self.assertIsNone(L.halt_reason(db))
            put(4, "HTTP_502", 502, 100.3)
            self.assertEqual(L.halt_reason(db), "CHECK")
            db.execute("DELETE FROM attempts")
            for seq, error in enumerate(("HTTP_302", "HTTP_404", "DETAIL_UNAVAILABLE"), 1):
                put(seq, error, 200, 100.0 + seq)
            for seq in range(4, 6):
                put(seq, "HTTP_502", 502, 100.0 + seq)
            # Item anomalies are not system errors: only two system errors so far.
            self.assertIsNone(L.halt_reason(db))
            put(7, "HTTP_502", 502, 100.9)
            self.assertEqual(L.halt_reason(db), "CHECK")


class Stage5ClockToleranceTests(BatchCase):
    """F10.4: v2 ledgers tolerate <=5 s wall rollback and govern windows monotonically."""

    def test_f10_4_v2_clock_tolerance_and_monotonic_window(self):
        cfg = make_config(batch_id="b5-clock-tol", window_seconds=600,
                          reserve_seconds=45, max_calls=20)
        folder = self.root / "clock-tolerance-ledger"
        L.create(folder, 1000.0, 500.0, config=cfg)
        db = L.connect(folder)
        self.addCleanup(db.close)
        control = L.head(db)
        self.assertEqual((control["window_s"], control["last_wall"], control["deadline"]),
                         (600.0, 1000.0, 1600.0))
        # Wall rollback up to and including the 5 s tolerance does not close as CLOCK.
        self.assertIsNone(L.check_limits(db, 995.0, 510.0))
        self.assertIsNone(L.check_limits(db, 996.0, 510.0))
        self.assertAlmostEqual(L.left(control, 995.0, 510.0), 590.0, places=6)
        # A significant rollback (> 5 s) triggers CLOCK and makes left() negative.
        self.assertEqual(L.check_limits(db, 994.999, 510.0), "CLOCK")
        self.assertEqual(L.left(control, 994.999, 510.0), -1)
        self.assertAlmostEqual(L.left(control, 1000.0 - 5.0, 510.0), 590.0, places=6)
        self.assertEqual(L.left(control, 1000.0 - 5.001, 510.0), -1)
        # A backward monotonic clock still closes immediately.
        self.assertEqual(L.check_limits(db, 1005.0, 499.9), "CLOCK")
        self.assertEqual(L.left(control, 1005.0, 499.9), -1)
        # S5-01: the effective remaining time is min(deadline - wall, window_s - elapsed).
        # A forward wall jump that leaves only 27 s (monotonic elapsed 553 s would leave
        # 47 s) is inside the 45 s reserve, so scheduling stops as TIME and left()
        # reports the smaller wall-deadline value.
        self.assertEqual(L.check_limits(db, 1573.0, 1053.0), "TIME")
        self.assertAlmostEqual(L.left(control, 1573.0, 1053.0), 27.0, places=6)
        # Near the end the monotonic window still stops at TIME (remaining <= reserve).
        self.assertEqual(L.check_limits(db, 1550.0, 1055.0), "TIME")
        self.assertEqual(L.check_limits(db, 1556.0, 1060.0), "TIME")
        # Legacy S1-local ledgers keep the original 1 ms wall tolerance (covered by
        # test_collection.Ledger.test_limit_after_restart); only v2 changes here.
        self.assertAlmostEqual(L.left(control, 995.0, 1060.0), 40.0, places=6)
        self.assertEqual(L.check_limits(db, 995.0, 1060.0), "TIME")

    def test_s5_01_valid_until_truncates_window_and_send_precheck_refuses(self):
        """S5-01: an authorization deadline shorter than window_s caps the run."""
        start = 1_700_000_000.0
        cfg = make_config(batch_id="b5c-s501-trunc", window_seconds=600, reserve_seconds=45,
                          max_calls=20, valid_from_utc=VALID_FROM,
                          valid_until_utc=P.iso(start + 100.0))
        folder, _marker = C.begin_batch(cfg, now=start, mono=500.0)
        db = L.connect(folder)
        self.addCleanup(db.close)
        control = L.head(db)
        # valid_until truncates the effective window: 100 s instead of the configured 600 s.
        self.assertEqual((control["window_s"], control["deadline"]), (100.0, start + 100.0))
        self.assertIsNone(L.check_limits(db, start + 10.0, 510.0))
        self.assertAlmostEqual(L.left(control, start + 10.0, 510.0), 90.0, places=6)
        # Forward wall jump: the absolute deadline leaves 40 s (monotonic elapsed would
        # leave 85 s). min() gives 40 s, not above the 45 s reserve, so TIME.
        self.assertAlmostEqual(L.left(control, start + 60.0, 515.0), 40.0, places=6)
        self.assertEqual(L.check_limits(db, start + 60.0, 515.0), "TIME")
        # Wall clock beyond the absolute deadline: the wall remainder is negative even
        # though the monotonic window alone would still report 80 s.
        self.assertAlmostEqual(L.left(control, start + 100.5, 520.0), -0.5, places=6)
        self.assertEqual(L.check_limits(db, start + 100.5, 520.0), "TIME")
        # The send-time pre-check in get_once refuses the request before it is sent.
        sent = []

        class ProbeConnection:
            def __init__(self, *args, **kwargs):
                pass

            def set_debuglevel(self, level):
                pass

            def request(self, *args, **kwargs):
                sent.append((args, kwargs))
                raise AssertionError("request left the time-guard boundary")

            def close(self):
                pass

        job = dict(stage="review", appid=1, arg="all", cohort="shard")
        snapshot = dict(L.head(db))
        with patch.object(C.http.client, "HTTPSConnection", ProbeConnection), \
                patch.object(C.time, "time", return_value=start + 100.5), \
                patch.object(C.time, "monotonic", return_value=520.0):
            with self.assertRaises(P.Invalid) as caught:
                C.get_once(job, None, snapshot)
        self.assertEqual(caught.exception.args[0], "TIME")
        self.assertEqual(sent, [])
        # At start+10 the same pre-check passes the time guard and reaches request();
        # this proves the refusal above came from the absolute deadline.
        with patch.object(C.http.client, "HTTPSConnection", ProbeConnection), \
                patch.object(C.time, "time", return_value=start + 10.0), \
                patch.object(C.time, "monotonic", return_value=510.0):
            with self.assertRaises(AssertionError) as probe:
                C.get_once(job, None, snapshot)
        self.assertEqual(str(probe.exception), "request left the time-guard boundary")
        self.assertEqual(len(sent), 1)

    def test_s5_01_forward_wall_jump_crossing_reserve_and_deadline_blocks_reserve(self):
        """S5-01: reserve also uses min(deadline - wall, window_s - elapsed)."""
        cfg = make_config(batch_id="b5c-s501-jump", mode="retry_gap", window_seconds=600,
                          reserve_seconds=45, max_calls=20, review_min_gap_s=0.02,
                          store_min_gap_s=0.04)
        folder = self.root / "s501-jump"
        L.create(folder, 1000.0, 500.0, config=cfg)
        db = L.connect(folder)
        self.addCleanup(db.close)
        with db:
            L.add_sample(db, "retry_gap", [901, 902], target_stages=["html"])
        worker = L.worker_start(db, 1000.0)
        control = L.head(db)
        self.assertEqual((control["window_s"], control["deadline"]), (600.0, 1600.0))
        # Forward jump crosses the reserve boundary: wall deadline leaves 27 s while the
        # monotonic window alone would leave 47 s. min() leaves 27 s <= 45 s reserve.
        self.assertAlmostEqual(L.left(control, 1573.0, 1053.0), 27.0, places=6)
        self.assertEqual(L.check_limits(db, 1573.0, 1053.0), "TIME")
        ready, _wait, pending = L.pick_many(db, 1573.0, 1)
        self.assertEqual((ready[0][0]["stage"], ready[0][0]["arg"], ready[0][0]["appid"]),
                         ("html", "english", 901))
        with self.assertRaises(P.Invalid) as caught:
            L.reserve(db, ready[0][0], worker, 1573.0, 1053.0, ready[0][1], pending)
        self.assertEqual(caught.exception.args[0], "TIME")
        self.assertEqual(L.used(db), 0)
        self.assertEqual(self.control(db)["last_wall"], 1000.0)
        # Forward jump past the absolute deadline: the wall remainder is negative,
        # though the monotonic window alone would still leave 47 s.
        self.assertAlmostEqual(L.left(control, 1600.5, 1053.0), -0.5, places=6)
        self.assertEqual(L.check_limits(db, 1600.5, 1053.0), "TIME")
        with self.assertRaises(P.Invalid) as caught:
            L.reserve(db, ready[0][0], worker, 1600.5, 1053.0, ready[0][1], pending)
        self.assertEqual(caught.exception.args[0], "TIME")
        self.assertEqual(L.used(db), 0)


class Stage5CClockOrderingTests(BatchCase):
    """S5-04: rollback tolerance never overrides evidence time ordering."""

    def test_s5_04_rollback_full_chain_reserve_finish_worker_stop_close_seal(self):
        start, mono0 = 1_700_000_000.0, 500.0
        cfg = make_config(batch_id="b5c-s504-chain", mode="retry_gap", concurrency=1,
                          max_calls=10, window_seconds=600, reserve_seconds=45,
                          review_min_gap_s=0.03, store_min_gap_s=0.04)
        folder = self.root / "s504-chain"
        L.create(folder, start, mono0, config=cfg)
        db = L.connect(folder)
        self.addCleanup(db.close)
        with db:
            L.add_sample(db, "retry_gap", [601, 602], target_stages=["html"])
        worker = L.worker_start(db, start)
        # Wall clock steps back 1 s: inside the 5 s tolerance, but earlier than both the
        # batch start and the current worker start. No dispatch may record started < floor.
        ready, _wait, pending = L.pick_many(db, start - 1.0, 1)
        self.assertEqual((ready[0][0]["stage"], ready[0][0]["appid"]), ("html", 601))
        with self.assertRaises(P.Invalid) as caught:
            L.reserve(db, ready[0][0], worker, start - 1.0, mono0 + 3.0, ready[0][1], pending)
        self.assertEqual(caught.exception.args[0], "CLOCK")
        self.assertEqual((L.used(db), self.control(db)["last_wall"]), (0, start))
        self.assertEqual(db.execute("SELECT state FROM jobs WHERE appid=601").fetchone()[0],
                         "queued")
        # Wall clock catches up to the batch/worker start: dispatch is allowed again.
        seq1 = L.reserve(db, ready[0][0], worker, start, mono0 + 5.0, ready[0][1], pending)
        self.assertEqual(seq1, 1)
        self.assertEqual(self.control(db)["last_wall"], start)
        wire1 = html_wire(601)
        result1, body1 = P.decode("html", 601, "english", wire1, start + 3.0)
        ev1 = L.event(seq1, start + 3.0, 200, result=result1, wire=wire1)
        width = L.head(db)["seq_width"]
        L.save(folder, ev1, body1, width=width)
        L.finish(db, folder, ev1)
        self.assertEqual(self.control(db)["last_wall"], start + 3.0)
        # A second 2 s rollback (inside tolerance of last_wall = start + 3) leaves wall at
        # start + 1: not before the worker start, but before last_wall and the previous
        # attempt's finish. Dispatching now would overlap wall intervals in a
        # concurrency-1 ledger, so the high-water mark refuses it.
        ready2, _wait2, pending2 = L.pick_many(db, start + 1.0, 1)
        self.assertEqual((ready2[0][0]["stage"], ready2[0][0]["appid"]), ("html", 602))
        with self.assertRaises(P.Invalid) as caught:
            L.reserve(db, ready2[0][0], worker, start + 1.0, mono0 + 10.0, ready2[0][1],
                      pending2)
        self.assertEqual(caught.exception.args[0], "CLOCK")
        self.assertEqual((L.used(db), self.control(db)["last_wall"]), (1, start + 3.0))
        # Wall recovers to the high-water mark: reserve succeeds and never lowers last_wall.
        self.assertIsNone(L.check_limits(db, start + 3.0, mono0 + 12.0))
        seq2 = L.reserve(db, ready2[0][0], worker, start + 3.0, mono0 + 12.0, ready2[0][1],
                         pending2)
        self.assertEqual(seq2, 2)
        self.assertEqual(self.control(db)["last_wall"], start + 3.0)
        wire2 = html_wire(602)
        result2, body2 = P.decode("html", 602, "english", wire2, start + 3.5)
        ev2 = L.event(seq2, start + 3.5, 200, result=result2, wire=wire2)
        L.save(folder, ev2, body2, width=width)
        L.finish(db, folder, ev2)
        self.assertEqual(self.control(db)["last_wall"], start + 3.5)
        # Worker stops while wall reads earlier than the last finish: ended and stopped are
        # clamped to the evidence high-water mark and never go backwards.
        L.worker_stop(db, worker, "DONE", start + 1.0)
        control = self.control(db)
        self.assertEqual((control["status"], control["stopped"]), ("DONE", start + 3.5))
        worker_row = dict(db.execute(
            "SELECT started,ended,end_used,outcome FROM workers WHERE id=1").fetchone())
        self.assertEqual(worker_row, dict(started=start, ended=start + 3.5, end_used=2,
                                          outcome="DONE"))
        attempts = self.attempts(db)
        self.assertEqual([(a["seq"], a["started"], a["finished"], a["error"])
                          for a in attempts],
                         [(1, start, start + 3.0, None), (2, start + 3.0, start + 3.5, None)])
        # close-abandoned on the already closed ledger is a reported no-op.
        from steam import verify as V
        closed = V._close_abandoned(folder, COMMIT)
        self.assertEqual((closed["changed"], closed["status"]), (False, "DONE"))
        # The sealed shard verifies: wall intervals do not overlap, worker and batch
        # start/end bounds hold for both attempts.
        target = self.root / "s504-chain.zip"
        reader = PACK.seal_shard(folder, target, script_commit=COMMIT)
        self.addCleanup(reader.close)
        verified = PACK.verify_bundle(target, reader.sha256)
        self.addCleanup(verified.close)
        self.assertEqual((verified.control["status"], verified.control["stopped"]),
                         ("DONE", start + 3.5))
        self.assertEqual([(a["started"], a["finished"]) for a in verified.attempts],
                         [(start, start + 3.0), (start + 3.0, start + 3.5)])

    def test_s5_04_inflight_completion_earlier_than_start_is_abnormal_clock_stop(self):
        start, mono0 = 1_700_000_000.0, 500.0
        cfg = make_config(batch_id="b5c-s504-invert", mode="retry_gap", concurrency=1,
                          max_calls=10, window_seconds=600, reserve_seconds=45,
                          review_min_gap_s=0.03, store_min_gap_s=0.04)
        folder = self.root / "s504-invert"
        L.create(folder, start, mono0, config=cfg)
        db = L.connect(folder)
        self.addCleanup(db.close)
        with db:
            L.add_sample(db, "retry_gap", [701, 702], target_stages=["html"])
        worker = L.worker_start(db, start)
        ready, _wait, pending = L.pick_many(db, start + 10.0, 1)
        row, gap = ready[0]
        seq = L.reserve(db, row, worker, start + 10.0, mono0 + 10.0, gap, pending)
        self.assertEqual(seq, 1)
        control = dict(L.head(db))  # snapshot handed to attempt(): last_wall == start
        self.assertEqual(control["last_wall"], start + 10.0)
        wire = html_wire(701)
        calls = []

        def transport(job, tls, ctl):
            calls.append(job["appid"])
            return 200, None, wire

        # The request was reserved at start+10; the wall clock then steps back 2 s and the
        # response returns at start+8.5. attempt() must not stamp a normal success record
        # whose finished time is earlier than its own started time.
        with patch.object(C.time, "time", return_value=start + 8.5):
            ev, body = C.attempt(dict(row), seq, None, control, transport)
        self.assertEqual(calls, [701])
        self.assertEqual((ev["error"], ev["http"], ev["result"], ev["wire_bytes"],
                          ev["wire_sha"]),
                         ("CLOCK_INVERSION", None, None, None, None))
        self.assertEqual(ev["finished"], start + 10.0)
        self.assertIsNone(body)
        width = L.head(db)["seq_width"]
        L.save(folder, ev, body, width=width)
        self.assertFalse((folder / "raw" / "000001.body").exists())
        self.assertTrue((folder / "events" / "000001.json").is_file())
        L.finish(db, folder, ev)
        attempt_row = self.attempts(db)[0]
        self.assertEqual((attempt_row["error"], attempt_row["http"], attempt_row["artifact"],
                          attempt_row["started"], attempt_row["finished"]),
                         ("CLOCK_INVERSION", None, None, start + 10.0, start + 10.0))
        job_row = dict(db.execute("SELECT state,result FROM jobs WHERE appid=701").fetchone())
        self.assertEqual((job_row["state"], job_row["result"]), ("wait", None))
        self.assertEqual(L.halt_reason(db), "CLOCK")
        self.assertEqual(self.control(db)["last_wall"], start + 10.0)
        # Stop while wall still reads behind: worker end and control.stopped are clamped.
        L.worker_stop(db, worker, "CLOCK", start + 9.0)
        stopped = self.control(db)
        self.assertEqual((stopped["status"], stopped["stopped"]), ("CLOCK", start + 10.0))
        worker_row = dict(db.execute(
            "SELECT started,ended,outcome FROM workers WHERE id=1").fetchone())
        self.assertEqual(worker_row, dict(started=start, ended=start + 10.0, outcome="CLOCK"))
        target = self.root / "s504-invert.zip"
        reader = PACK.seal_shard(folder, target, script_commit=COMMIT)
        self.addCleanup(reader.close)
        verified = PACK.verify_bundle(target, reader.sha256)
        self.addCleanup(verified.close)
        self.assertEqual((verified.control["status"], verified.attempts[0]["error"],
                          verified.attempts[0]["finished"]),
                         ("CLOCK", "CLOCK_INVERSION", start + 10.0))
        self.assertNotIn("raw/000001.body", verified.records)

    def test_s5_04_close_abandoned_settles_after_rollback_and_seals(self):
        start, mono0 = 1_700_000_000.0, 500.0
        cfg = make_config(batch_id="b5c-s504-abandoned", mode="retry_gap", concurrency=1,
                          max_calls=10, window_seconds=600, reserve_seconds=45,
                          review_min_gap_s=0.03, store_min_gap_s=0.04)
        folder = self.root / "s504-abandoned"
        L.create(folder, start, mono0, config=cfg)
        db = L.connect(folder)
        try:
            with db:
                L.add_sample(db, "retry_gap", [801, 802], target_stages=["html"])
            worker = L.worker_start(db, start)
            ready, _wait, pending = L.pick_many(db, start + 5.0, 1)
            seq = L.reserve(db, ready[0][0], worker, start + 5.0, mono0 + 5.0,
                            ready[0][1], pending)
            self.assertEqual(seq, 1)
            # Process dies before any evidence. Meanwhile the wall clock steps back 2 s.
        finally:
            db.close()
        from steam import verify as V
        fake_now = start + 3.0
        with patch.object(V.time, "time", return_value=fake_now):
            result = V._close_abandoned(folder, COMMIT)
        # The unsettled in-flight attempt is clamped to its own start; settled/stopped
        # never precede it, so the closed ledger still verifies after the rollback.
        self.assertEqual((result["status"], result["changed"], result["attempts"]),
                         ("TIME", True, 1))
        self.assertEqual(result["settled"], start + 5.0)
        self.assertEqual(result["stopped"], P.iso(start + 5.0))
        target = self.root / "s504-abandoned.zip"
        reader = PACK.seal_shard(folder, target, script_commit=COMMIT)
        self.addCleanup(reader.close)
        verified = PACK.verify_bundle(target, reader.sha256)
        self.addCleanup(verified.close)
        first = verified.attempts[0]
        self.assertEqual((first["error"], first["started"], first["finished"]),
                         ("INTERRUPTED", start + 5.0, start + 5.0))
        self.assertGreaterEqual(verified.control["stopped"], first["finished"])


class _ShiftedWall:
    """Wall-clock shim for ``collect.time``: real wall time plus a controlled offset.

    Only ``collect.time`` is replaced (``patch.object(C, "time", shim)``); the real time
    module used by the test itself, by ``threading`` and by ``concurrent.futures`` stays
    untouched, so thread timeouts keep running on the real monotonic clock.
    """

    def __init__(self):
        self._lock = threading.Lock()
        self._offset = 0.0

    def shift(self, delta):
        with self._lock:
            self._offset += delta

    def set_wall(self, value):
        """Shift the wall clock so that the next ``time()`` reads ``value``."""
        with self._lock:
            self._offset = value - time.time()

    def offset(self):
        with self._lock:
            return self._offset

    def time(self):
        with self._lock:
            offset = self._offset
        return time.time() + offset

    def monotonic(self):
        return time.monotonic()

    def sleep(self, seconds):
        time.sleep(seconds)


class Stage5DRegressionTests(BatchCase):
    """Stage 5D regressions for the Neon high re-review findings N1-N4 (offline)."""

    def _gap_cfg(self, batch_id, **overrides):
        base = dict(mode="retry_gap", max_calls=10, window_seconds=600, reserve_seconds=45,
                    review_min_gap_s=0.03, store_min_gap_s=0.04)
        base.update(overrides)
        return make_config(batch_id=batch_id, **base)

    def _publish(self, folder, name):
        target = self.root / name
        reader = PACK.seal_shard(folder, target, script_commit=COMMIT)
        self.addCleanup(reader.close)
        try:
            verified = PACK.verify_bundle(target, reader.sha256)
        except P.Invalid as exc:
            self.fail(f"verify_bundle rejected the sealed ledger: {exc.args!r}")
        self.addCleanup(verified.close)
        return verified

    # ------------------------------------------------------------------
    # N1: concurrency >= 2 with a tolerated wall step-back and a block response.
    # ------------------------------------------------------------------
    def test_5d_n1_rollback_with_concurrent_block_still_seals_and_verifies(self):
        """N1 (1): a 429 whose rolled-back completion precedes a later reserved start."""
        cfg = self._gap_cfg("b5d-n1-a", concurrency=2, store_min_gap_s=0.5)
        folder, _, db, _ = self.open_batch(cfg, start_worker=False)
        with db:
            L.add_sample(db, "retry_gap", [2001, 2002], target_stages=["html"])
        clock = _ShiftedWall()
        entered = threading.Event()
        calls = []

        def transport(job, tls, control):
            calls.append((job["appid"], clock.time()))
            if job["appid"] == 2001:
                # The 429 only lands once the companion, reserved 0.5 s later, is in flight.
                entered.wait(timeout=15.0)
                # Wall steps back 0.4 s. The completion then reads 0.1 s after attempt #1's
                # own reserved start, but 0.4 s before the companion's later reserved start.
                clock.set_wall(calls[0][1] + 0.1)
                return 429, 5, None
            entered.set()
            time.sleep(0.6)
            return 200, None, html_wire(job["appid"])

        with patch.object(C, "time", clock):
            code = C.run_batch(folder, cfg, transport=transport, hard_timer=False,
                               verbose=False)
        self.assertEqual(code, 2)
        self.assertEqual([appid for appid, _ in calls], [2001, 2002])
        rows = self.attempts(db)
        self.assertEqual([(r["seq"], r["appid"]) for r in rows], [(1, 2001), (2, 2002)])
        self.assertEqual(self.control(db)["status"], "BLOCKED")
        self.assertEqual(L.halt_reason(db), "BLOCKED")
        # Before the fix the block completion read 0.1 s after its own start and seal ->
        # verify_bundle rejected the shard with REQUEST_AFTER_BLOCK.
        verified = self._publish(folder, "b5d-n1-a.zip")
        attempts = sorted(verified.attempts, key=lambda r: r["seq"])
        block, companion = attempts
        self.assertEqual((block["appid"], block["http"], block["error"]),
                         (2001, 429, "HTTP_429"))
        self.assertEqual((companion["appid"], companion["http"], companion["error"]),
                         (2002, 200, None))
        self.assertGreater(companion["started"], block["started"])
        # The block completion is clamped up to the reservation high-water mark, so no
        # request appears to start after the block.
        self.assertEqual(block["finished"], companion["started"])
        self.assertIsNone(block["artifact"])
        self.assertEqual(verified.control["status"], "BLOCKED")
        metrics = R.concurrency_metrics(verified)
        self.assertEqual((metrics["rate_limited"], metrics["starts_after_block"]), (1, 0))
        self.assertEqual(metrics["first_block_at"], P.iso(block["finished"]))
        self.assertEqual(metrics["error_counts"], {"HTTP_429": 1})
        self.assertLessEqual(PACK.scan_overlap(attempts)["peak"], cfg.concurrency)

    def test_5d_n1_rollback_past_block_start_keeps_real_block_signal(self):
        """N1 (2): the rollback makes the block completion earlier than its own start."""
        cfg = self._gap_cfg("b5d-n1-b", concurrency=2, store_min_gap_s=0.5)
        folder, _, db, _ = self.open_batch(cfg, start_worker=False)
        with db:
            L.add_sample(db, "retry_gap", [2001, 2002], target_stages=["html"])
        clock = _ShiftedWall()
        entered = threading.Event()
        calls = []

        def transport(job, tls, control):
            calls.append(job["appid"])
            if job["appid"] == 2001:
                own_entry = clock.time()
                entered.wait(timeout=15.0)
                # Wall steps back so far that the 429 completion reads 0.15 s before this
                # attempt's own reserved start (still inside the 5 s clock tolerance).
                clock.set_wall(own_entry - 0.15)
                return 429, 5, None
            entered.set()
            time.sleep(0.8)
            return 200, None, html_wire(job["appid"])

        with patch.object(C, "time", clock):
            code = C.run_batch(folder, cfg, transport=transport, hard_timer=False,
                               verbose=False)
        self.assertEqual(code, 2)
        self.assertEqual(calls, [2001, 2002])
        # Before the fix the 429 was rewritten as a zero-length CLOCK_INVERSION record:
        # halt_reason closed the batch as CLOCK and metrics lost rate_limited/first_block_at.
        self.assertEqual(self.control(db)["status"], "BLOCKED")
        self.assertEqual(L.halt_reason(db), "BLOCKED")
        rows = self.attempts(db)
        self.assertEqual([(r["appid"], r["http"], r["error"]) for r in rows],
                         [(2001, 429, "HTTP_429"), (2002, 200, None)])
        self.assertNotIn("CLOCK_INVERSION", [r["error"] for r in rows])
        verified = self._publish(folder, "b5d-n1-b.zip")
        attempts = sorted(verified.attempts, key=lambda r: r["seq"])
        block, companion = attempts
        self.assertEqual((block["http"], block["error"], block["artifact"],
                          block["bytes"], block["sha256"]),
                         (429, "HTTP_429", None, None, None))
        self.assertEqual(block["finished"], companion["started"])
        self.assertGreater(block["finished"], block["started"])
        self.assertNotIn("raw/000001.body", verified.records)
        self.assertIn("raw/000002.body", verified.records)
        self.assertEqual((companion["http"], companion["error"]), (200, None))
        self.assertEqual(verified.control["status"], "BLOCKED")
        metrics = R.concurrency_metrics(verified)
        self.assertEqual((metrics["rate_limited"], metrics["failed"],
                          metrics["starts_after_block"]), (1, 1, 0))
        self.assertEqual(metrics["first_block_at"], P.iso(block["finished"]))
        self.assertEqual(metrics["error_counts"], {"HTTP_429": 1})
        self.assertEqual((metrics["system_failed"], metrics["item_failed"]), (1, 0))

    def test_5d_n1_normal_concurrent_path_unchanged(self):
        """The lock only guards the critical section; normal concurrency is not serialised."""
        cfg = self._gap_cfg("b5d-n1-ok", concurrency=2, max_calls=10)
        folder, _, db, _ = self.open_batch(cfg, start_worker=False)
        with db:
            L.add_sample(db, "retry_gap", [3001, 3002],
                         target_stages=["html", "review:english"])
        transport = FakeTransport(simple_responder(latency=0.15))
        code = C.run_batch(folder, cfg, transport=transport, hard_timer=False, verbose=False)
        self.assertEqual(code, 0)
        rows = self.attempts(db)
        self.assertEqual(len(rows), 4)
        self.assertEqual(len(transport.calls), 4)
        self.assertEqual([r["seq"] for r in rows], [1, 2, 3, 4])
        self.assertTrue(all(r["error"] is None and r["http"] == 200 for r in rows))
        self.assertEqual(transport.peak, 2)
        self.assertEqual(sweep_peak(rows)[0], 2)
        self.assertLessEqual(sweep_peak(rows)[0], cfg.concurrency)
        self.assertTrue(all(r["started"] <= r["finished"] for r in rows))
        self.assertEqual([r["started"] for r in rows], sorted(r["started"] for r in rows))
        self.assertEqual(self.control(db)["status"], "DONE")
        verified = self._publish(folder, "b5d-n1-ok.zip")
        metrics = R.concurrency_metrics(verified)
        self.assertEqual((metrics["peak_concurrency"], metrics["starts_after_block"],
                          metrics["rate_limited"]), (2, 0, 0))

    # ------------------------------------------------------------------
    # N2: worker_start clamps a resume after wall rollback to last_wall.
    # ------------------------------------------------------------------
    def test_5d_n2_worker_start_clamps_resume_to_last_wall(self):
        start, mono0 = 1_700_000_000.0, 500.0
        cfg = self._gap_cfg("b5d-n2-resume", concurrency=1)
        folder = self.root / "b5d-n2-resume"
        L.create(folder, start, mono0, config=cfg)
        db = L.connect(folder)
        self.addCleanup(db.close)
        with db:
            L.add_sample(db, "retry_gap", [901, 902], target_stages=["html"])
        worker1 = L.worker_start(db, start)
        ready, _wait, pending = L.pick_many(db, start, 1)
        seq1 = L.reserve(db, ready[0][0], worker1, start, mono0 + 1.0, ready[0][1], pending)
        wire1 = html_wire(901)
        result1, body1 = P.decode("html", 901, "english", wire1, start + 50.0)
        ev1 = L.event(seq1, start + 50.0, 200, result=result1, wire=wire1)
        width = L.head(db)["seq_width"]
        L.save(folder, ev1, body1, width=width)
        L.finish(db, folder, ev1)
        # Worker 1 pauses at start+50: ended = stopped = last_wall = start+50.
        L.worker_stop(db, worker1, "PAUSE_TEST", start + 50.0)
        control = self.control(db)
        self.assertEqual((control["last_wall"], control["stopped"], control["status"]),
                         (start + 50.0, start + 50.0, "PAUSE_TEST"))
        # Wall steps back 2 s: resume at start+48 must not record a worker start before
        # last_wall (and hence before worker 1's ended).
        worker2 = L.worker_start(db, start + 48.0)
        workers = [dict(r) for r in db.execute("SELECT * FROM workers ORDER BY id")]
        self.assertEqual((workers[0]["started"], workers[0]["ended"], workers[0]["outcome"]),
                         (start, start + 50.0, "PAUSE_TEST"))
        self.assertEqual(workers[1]["id"], worker2)
        self.assertEqual(workers[1]["started"], start + 50.0)
        self.assertGreaterEqual(workers[1]["started"], control["last_wall"])
        # The resumed worker settles the remaining job normally and closes as DONE.
        ready2, _wait2, pending2 = L.pick_many(db, start + 50.0, 1)
        self.assertEqual((ready2[0][0]["stage"], ready2[0][0]["appid"]), ("html", 902))
        seq2 = L.reserve(db, ready2[0][0], worker2, start + 50.0, mono0 + 52.0,
                         ready2[0][1], pending2)
        self.assertEqual(seq2, 2)
        wire2 = html_wire(902)
        result2, body2 = P.decode("html", 902, "english", wire2, start + 51.0)
        ev2 = L.event(seq2, start + 51.0, 200, result=result2, wire=wire2)
        L.save(folder, ev2, body2, width=width)
        L.finish(db, folder, ev2)
        L.worker_stop(db, worker2, "DONE", start + 52.0)
        self.assertEqual(self.control(db)["status"], "DONE")
        verified = self._publish(folder, "b5d-n2-resume.zip")
        metrics = R.metrics(verified)
        self.assertEqual(len(metrics["resume"]), 1)
        resume = metrics["resume"][0]
        self.assertEqual((resume["from_worker"], resume["to_worker"],
                          resume["previous_outcome"]), (1, 2, "PAUSE_TEST"))
        # Before the fix worker 2 started at start+48 and pause_seconds was -2.0.
        self.assertEqual(resume["pause_seconds"], 0.0)
        self.assertGreaterEqual(resume["pause_seconds"], 0.0)
        # Normal resume (no rollback) still records the actual resume instant.
        folder2 = self.root / "b5d-n2-normal"
        L.create(folder2, start, mono0, config=cfg)
        db2 = L.connect(folder2)
        self.addCleanup(db2.close)
        w1 = L.worker_start(db2, start)
        L.worker_stop(db2, w1, "PAUSE_TEST", start + 10.0)
        w2 = L.worker_start(db2, start + 15.0)
        row = db2.execute("SELECT started FROM workers WHERE id=?", (w2,)).fetchone()
        self.assertEqual(row["started"], start + 15.0)

    # ------------------------------------------------------------------
    # N3: finish before waiting for the dispatch floor; still wait when work remains.
    # ------------------------------------------------------------------
    def test_5d_n3_rollback_after_last_job_still_finishes_done(self):
        # window 48 s / reserve 45 s: a 3 s wall catch-up wait would cross the reserve
        # line as TIME; the batch has nothing left to do and must close as DONE at once.
        cfg = self._gap_cfg("b5d-n3-done", concurrency=1, window_seconds=48,
                            reserve_seconds=45)
        folder, _, db, _ = self.open_batch(cfg, start_worker=False)
        with db:
            L.add_sample(db, "retry_gap", [2101], target_stages=["html"])
        clock = _ShiftedWall()
        real_finish = L.finish

        def finish_then_rollback(db_, folder_, ev):
            real_finish(db_, folder_, ev)
            clock.shift(-3.0)  # wall steps back 3 s right after the last completion

        with patch.object(C, "time", clock), \
                patch.object(L, "finish", side_effect=finish_then_rollback):
            began = time.monotonic()
            code = C.run_batch(folder, cfg,
                               transport=FakeTransport(simple_responder(latency=0.3)),
                               hard_timer=False, verbose=False)
            elapsed = time.monotonic() - began
        self.assertEqual(code, 0)
        # Before the fix the loop slept for the wall clock to catch up, hit the reserve
        # line after ~3 s and closed the finished batch as TIME.
        self.assertEqual(self.control(db)["status"], "DONE")
        self.assertEqual(L.status(db)["state"], "DONE")
        rows = self.attempts(db)
        self.assertEqual([(r["appid"], r["error"], r["http"]) for r in rows],
                         [(2101, None, 200)])
        self.assertLess(elapsed, 1.5)
        control = self.control(db)
        self.assertEqual((control["stopped"], control["last_wall"]),
                         (rows[0]["finished"], rows[0]["finished"]))
        verified = self._publish(folder, "b5d-n3-done.zip")
        self.assertEqual((verified.control["status"], verified.attempts[0]["error"]),
                         ("DONE", None))

    def test_5d_n3_pending_and_inflight_still_wait_for_dispatch_floor(self):
        # (a) rollback while one job is still queued: the loop waits for the floor before
        # dispatching the remaining job (reserve would refuse CLOCK otherwise).
        cfg = self._gap_cfg("b5d-n3-floor-a", concurrency=1)
        folder, _, db, _ = self.open_batch(cfg, start_worker=False)
        with db:
            L.add_sample(db, "retry_gap", [2201, 2202], target_stages=["html"])
        clock = _ShiftedWall()
        real_finish = L.finish
        finished = []

        def finish_then_rollback_once(db_, folder_, ev):
            real_finish(db_, folder_, ev)
            finished.append(ev["seq"])
            if len(finished) == 1:
                clock.shift(-0.5)

        transport = FakeTransport(simple_responder(latency=0.05))
        with patch.object(C, "time", clock), \
                patch.object(L, "finish", side_effect=finish_then_rollback_once):
            code = C.run_batch(folder, cfg, transport=transport, hard_timer=False,
                               verbose=False)
        self.assertEqual(code, 0)
        self.assertEqual(self.control(db)["status"], "DONE")
        rows = self.attempts(db)
        self.assertEqual([(r["appid"], r["error"]) for r in rows],
                         [(2201, None), (2202, None)])
        self.assertGreaterEqual(rows[1]["started"], rows[0]["finished"])
        # The second transport call started only after the wall clock caught up (~0.5 s).
        self.assertGreaterEqual(transport.calls[1]["started"] - transport.calls[0]["started"],
                                0.4)
        # (b) rollback while a request is in flight: nothing new is reserved behind the
        # floor; once the flight lands, the next attempt starts at or after its finish.
        cfg2 = self._gap_cfg("b5d-n3-floor-b", concurrency=1)
        folder2, _, db2, _ = self.open_batch(cfg2, start_worker=False)
        with db2:
            L.add_sample(db2, "retry_gap", [2301, 2302], target_stages=["html"])
        clock2 = _ShiftedWall()
        seen = []

        def transport2(job, tls, control):
            seen.append(job["appid"])
            if len(seen) == 1:
                clock2.shift(-0.25)  # wall steps back while the first request is in flight
                time.sleep(0.4)
                return 200, None, html_wire(job["appid"])
            time.sleep(0.05)
            return 200, None, html_wire(job["appid"])

        with patch.object(C, "time", clock2):
            code2 = C.run_batch(folder2, cfg2, transport=transport2, hard_timer=False,
                                verbose=False)
        self.assertEqual(code2, 0)
        self.assertEqual(seen, [2301, 2302])
        self.assertEqual(self.control(db2)["status"], "DONE")
        rows2 = self.attempts(db2)
        self.assertEqual([(r["appid"], r["error"], r["http"]) for r in rows2],
                         [(2301, None, 200), (2302, None, 200)])
        self.assertGreaterEqual(rows2[1]["started"], rows2[0]["finished"])

    # ------------------------------------------------------------------
    # N4: branches of the 5C S5-04 fixes that were not driven through work_batch.
    # ------------------------------------------------------------------
    def test_5d_n4_work_batch_midwave_floor_break_then_dispatch_after_catchup(self):
        cfg = self._gap_cfg("b5d-n4-wave", concurrency=2)
        folder, _, db, _ = self.open_batch(cfg, start_worker=False)
        with db:
            L.add_sample(db, "retry_gap", [3001], target_stages=["html", "review:english"])
        clock = _ShiftedWall()
        real_reserve = L.reserve
        reserved = []

        def reserve_then_rollback(db_, job_, worker_, now_, mono_, gap_, pending_):
            seq = real_reserve(db_, job_, worker_, now_, mono_, gap_, pending_)
            reserved.append((job_["stage"], now_, time.monotonic()))
            if len(reserved) == 1:
                clock.shift(-1.0)  # wall steps back right after the first reservation
            return seq

        calls = []

        def transport(job, tls, control):
            calls.append(job["stage"])
            if job["stage"] == "html":
                time.sleep(1.2)
                return 200, None, html_wire(job["appid"])
            time.sleep(0.02)
            return 200, None, review_wire(50)

        with patch.object(C, "time", clock), \
                patch.object(L, "reserve", side_effect=reserve_then_rollback):
            code = C.run_batch(folder, cfg, transport=transport, hard_timer=False,
                               verbose=False)
        self.assertEqual(code, 0)
        # Both rows of the first wave were ready (one per lane), but after the rollback the
        # second row saw started < dispatch_floor mid-wave and broke out instead of letting
        # reserve() refuse with CLOCK. It was dispatched only once the wall caught up.
        self.assertEqual([stage for stage, _, _ in reserved], ["html", "review"])
        self.assertEqual(calls, ["html", "review"])
        self.assertGreaterEqual(reserved[1][2] - reserved[0][2], 0.9)
        self.assertGreaterEqual(reserved[1][1], reserved[0][1])
        self.assertEqual(self.control(db)["status"], "DONE")
        rows = self.attempts(db)
        self.assertEqual([(r["stage"], r["error"], r["http"]) for r in rows],
                         [("html", None, 200), ("review", None, 200)])
        self.assertGreaterEqual(rows[1]["started"], rows[0]["started"])
        self.assertLessEqual(PACK.scan_overlap(rows)["peak"], cfg.concurrency)
        verified = self._publish(folder, "b5d-n4-wave.zip")
        self.assertEqual([(a["stage"], a["error"]) for a in verified.attempts],
                         [("html", None), ("review", None)])

    def test_5d_n4_finish_rejects_time_order_events_without_writing(self):
        start, mono0 = 1_700_000_000.0, 500.0
        cfg = self._gap_cfg("b5d-n4-order", concurrency=1)
        folder = self.root / "b5d-n4-order"
        L.create(folder, start, mono0, config=cfg)
        db = L.connect(folder)
        self.addCleanup(db.close)
        with db:
            L.add_sample(db, "retry_gap", [2401], target_stages=["html"])
        worker = L.worker_start(db, start)
        ready, _wait, pending = L.pick_many(db, start, 1)
        seq = L.reserve(db, ready[0][0], worker, start, mono0 + 1.0, ready[0][1], pending)
        self.assertEqual(seq, 1)
        job_id = self.attempts(db)[0]["job"]
        # (1) finished earlier than the attempt's own started: refused, nothing written.
        early = L.event(seq, start - 0.25, 429, "HTTP_429", 5)
        with self.assertRaises(P.Invalid) as caught:
            L.finish(db, folder, early)
        self.assertEqual(caught.exception.args[0], "TIME_ORDER")
        self.assertFalse(db.in_transaction)
        row = self.attempts(db)[0]
        self.assertEqual((row["finished"], row["http"], row["error"], row["artifact"],
                          row["bytes"], row["sha256"]), (None, None, None, None, None, None))
        self.assertEqual(self.control(db)["last_wall"], start)
        self.assertEqual(db.execute("SELECT state FROM jobs WHERE id=?",
                                    (job_id,)).fetchone()[0], "flying")
        self.assertEqual(self.control(db)["pending"], 0)
        # (2) finished not earlier than the (white-box damaged) attempt row but earlier
        # than the batch started: the batch-start bound refuses with the same code.
        with db:
            db.execute("UPDATE attempts SET started=? WHERE seq=?", (start - 10.0, seq))
        early_batch = L.event(seq, start - 5.0, 429, "HTTP_429", 5)
        with self.assertRaises(P.Invalid) as caught:
            L.finish(db, folder, early_batch)
        self.assertEqual(caught.exception.args[0], "TIME_ORDER")
        self.assertFalse(db.in_transaction)
        self.assertIsNone(self.attempts(db)[0]["finished"])
        self.assertIsNone(self.attempts(db)[0]["error"])
        self.assertEqual(self.control(db)["last_wall"], start)
        self.assertEqual(db.execute("SELECT state FROM jobs WHERE id=?",
                                    (job_id,)).fetchone()[0], "flying")
        # A valid settlement of the still-pending attempt is accepted afterwards.
        with db:
            db.execute("UPDATE attempts SET started=? WHERE seq=?", (start, seq))
        wire = html_wire(2401)
        result, body = P.decode("html", 2401, "english", wire, start + 1.0)
        ev = L.event(seq, start + 1.0, 200, result=result, wire=wire)
        L.save(folder, ev, body, width=L.head(db)["seq_width"])
        L.finish(db, folder, ev)
        done = self.attempts(db)[0]
        self.assertEqual((done["finished"], done["error"], done["http"]),
                         (start + 1.0, None, 200))

    def test_5d_n4_attempt_interrupted_clamp_and_exception_branch_inversion(self):
        start = 1_700_000_000.0
        job = dict(id=1, cohort="retry_gap", appid=2402, stage="html", arg="english")
        control = dict(started=start, mono=500.0, deadline=start + 600.0,
                       last_wall=start + 10.0, window_s=600.0, reserve_s=45, status="RUNNING")

        def forbidden(*_args):
            raise AssertionError("transport must not be called after stop is set")

        # (a) F3 local INTERRUPTED after the stop event: a completion earlier than the
        # reserved start is clamped up to it and the transport is never called.
        stop = threading.Event()
        stop.set()
        with patch.object(C.time, "time", return_value=start + 8.5):
            ev, body = C.attempt(job, 3, None, control, forbidden, stop=stop)
        self.assertIsNone(body)
        self.assertEqual((ev["error"], ev["http"], ev["finished"], ev["result"],
                          ev["artifact"], ev["wire_bytes"], ev["wire_sha"]),
                         ("INTERRUPTED", None, start + 10.0, None, None, None, None))
        # (b) exception-branch inversion: an in-flight non-block failure whose completion
        # reads earlier than its reserved start is a zero-length CLOCK_INVERSION record.
        stop2 = threading.Event()

        def timing_out(*_args):
            raise TimeoutError("synthetic")

        with patch.object(C.time, "time", return_value=start + 8.5):
            ev2, body2 = C.attempt(job, 4, None, control, timing_out, stop=stop2)
        self.assertIsNone(body2)
        self.assertFalse(stop2.is_set())
        self.assertEqual((ev2["error"], ev2["http"], ev2["finished"], ev2["result"],
                          ev2["wire_bytes"], ev2["wire_sha"], ev2["artifact"]),
                         ("CLOCK_INVERSION", None, start + 10.0, None, None, None, None))
        # (c) a block-class exception is a real block signal: stop is set before the
        # completion is taken and the completion is clamped to the reserved start instead
        # of being downgraded to CLOCK_INVERSION.
        stop3 = threading.Event()
        calls = []

        def challenge(*_args):
            calls.append(time.time())
            raise P.Invalid("CHALLENGE")

        with patch.object(C.time, "time", return_value=start + 8.5):
            ev3, body3 = C.attempt(job, 5, None, control, challenge, stop=stop3)
        self.assertIsNone(body3)
        self.assertTrue(stop3.is_set())
        self.assertEqual(calls, [start + 8.5])
        self.assertEqual((ev3["error"], ev3["http"], ev3["finished"], ev3["result"],
                          ev3["artifact"]), ("CHALLENGE", None, start + 10.0, None, None))


SYNTH_STEAM_COOKIE = "SYNTHETIC_STEAMLOGINSECURE_0123456789abcdef"
SYNTH_SESSION_COOKIE = "SYNTHETIC_SESSIONID_9876543210abcdef"
SYNTH_G_SESSION = "SYNTHETIC_G_SESSIONID_VALUE_55667788"


def auth_cfg_dict(**overrides):
    base = dict(
        batch_id="auth-unit-1", mode="retry_gap",
        valid_from_utc=VALID_FROM, valid_until_utc=VALID_UNTIL,
        max_calls=50, window_seconds=3600, reserve_seconds=45,
        concurrency=1, review_min_gap_s=2.6, store_min_gap_s=2.6,
        interrupt_at=None, plan_path=None, plan_sha256=None,
        fetch_catalog=False, include_anchors=False,
        protocol="rv-s1-b0.2")
    base.update(overrides)
    return base


def auth_html_wire(appid, tags=None, lang="en", canonical=None, title="Synthetic Title",
                   extra=""):
    if tags is None:
        tags = [f"SynthTag{k}" for k in range(1, 13)]
    if canonical is None:
        canonical = f"https://{P.STORE}/app/{appid}/Synthetic-Slug/"
    body = "".join(f'<a class="app_tag">{t}</a>' for t in tags)
    return (
        f'<html lang="{lang}"><head><title>{title}</title>'
        f'<link rel="canonical" href="{canonical}"></head><body>'
        f'{extra}<div class="popular_tags">{body}</div></body></html>'
    ).encode("utf-8")


class AuthBatchConfigTests(BatchCase):
    def test_b0_1_canonical_fields_and_hash_zero_drift(self):
        raw = config_dict(batch_id="b0-drift", mode="shard", store_min_gap_s=0.1)
        cfg_implicit = B.BatchConfig.from_dict(raw)
        raw_explicit = dict(raw, protocol="rv-s1-b0.1")
        cfg_explicit = B.BatchConfig.from_dict(raw_explicit)
        self.assertEqual(cfg_implicit.config_sha256, cfg_explicit.config_sha256)
        self.assertEqual(cfg_implicit.config_json, cfg_explicit.config_json)
        body = json.loads(cfg_implicit.config_json)
        self.assertNotIn("protocol", body)
        self.assertEqual(len(body), 15)
        self.assertEqual(set(body), set(B.ALL_FIELDS))
        self.assertEqual(cfg_implicit.protocol, "rv-s1-b0.1")
        # Legacy fixture hash pinned to pre-change bytes.
        legacy_expected = P.digest(P.packed(raw))
        self.assertEqual(cfg_implicit.config_sha256, legacy_expected)
        self.assertEqual(cfg_implicit.config_json.encode("utf-8"), P.packed(raw))

    def test_b0_2_protocol_in_hash_and_hard_constraints(self):
        cfg = B.BatchConfig.from_dict(auth_cfg_dict())
        body = json.loads(cfg.config_json)
        self.assertEqual(body["protocol"], "rv-s1-b0.2")
        self.assertEqual(cfg.body()["protocol"], "rv-s1-b0.2")
        self.assertEqual(cfg.to_dict()["protocol"], "rv-s1-b0.2")
        self.assertEqual(B.BatchConfig.from_json(cfg.config_json).config_sha256,
                         cfg.config_sha256)
        self.assertEqual(B.BatchConfig(**cfg.to_dict()).config_sha256, cfg.config_sha256)
        self.assertNotEqual(cfg.config_sha256,
                            B.BatchConfig.from_dict(dict(auth_cfg_dict(),
                                                        protocol="rv-s1-b0.1")).config_sha256)
        bad = (
            dict(mode="shard"),
            dict(mode="incremental"),
            dict(concurrency=2),
            dict(fetch_catalog=True),
            dict(include_anchors=True),
            dict(store_min_gap_s=2.59),
            dict(store_min_gap_s=1.0),
        )
        for overrides in bad:
            with self.subTest(overrides=overrides):
                self.assertInvalid("CONFIG_PROTOCOL", B.BatchConfig.from_dict,
                                   auth_cfg_dict(**overrides))
        for bad_proto in ("rv-s1-b0.3", "RV-S1-B0.2", "", 123, None):
            self.assertInvalid("CONFIG_PROTOCOL", B.BatchConfig.from_dict,
                               auth_cfg_dict(protocol=bad_proto))
        with patch.object(B.sys, "platform", "linux"):
            self.assertInvalid("CONFIG_PROTOCOL", B.BatchConfig.from_dict, auth_cfg_dict())
        # Minimum pacing boundary 2.6 accepted.
        self.assertEqual(B.BatchConfig.from_dict(auth_cfg_dict(store_min_gap_s=2.6)).protocol,
                         "rv-s1-b0.2")

    def test_b0_2_plan_target_stages_locked_to_html(self):
        plan = {
            "schema": PLAN.PLAN_SCHEMA, "kind": "retry_gap", "mode": "retry_gap",
            "batch_id": "auth-unit-1", "protocol": "rv-s1-b0.2",
            "items": [dict(ordinal=1, appid=900101, cohort="retry_gap",
                           force_full=0, target_stages=["html"])],
        }
        cfg = B.BatchConfig.from_dict(auth_cfg_dict())
        self.assertEqual(len(C.validate_plan(plan, cfg)), 1)
        bad_plan = dict(plan, items=[dict(plan["items"][0], target_stages=["html", "detail"])])
        self.assertInvalid("TARGET_STAGES", C.validate_plan, bad_plan, cfg)
        wrong_proto_plan = dict(plan, protocol="rv-s1-b0.1")
        self.assertInvalid("PROTOCOL", C.validate_plan, wrong_proto_plan, cfg)


class AuthProtocolTests(BatchCase):
    def test_frozen_constants_and_cookie_header_whitelist(self):
        self.assertEqual(C.AUTH_UA, "RV-Steam-local-sample/1.0")
        self.assertEqual(C.AUTH_ACCEPT_LANGUAGE, "en-US,en;q=0.9")
        self.assertEqual(C.AUTH_ACCEPT_ENCODING, "identity")
        self.assertEqual(C.AUTH_TIMEOUT_S, 12)
        self.assertEqual(C.MAX_BODY, 16 * 1024 * 1024)
        self.assertEqual(C.AUTH_FIXED_AGE_PARAMS, (
            ("wants_mature_content", "1"),
            ("birthtime", "536457600"),
            ("lastagecheckage", "1-January-1987"),
            ("Steam_Language", "english"),
        ))
        self.assertEqual(C.AUTH_COOKIE_ORDER, ("steamLoginSecure", "sessionid"))
        creds = {"steamLoginSecure": SYNTH_STEAM_COOKIE,
                 "sessionid": SYNTH_SESSION_COOKIE}
        headers = C.auth_request_headers(creds)
        self.assertEqual(headers["User-Agent"], "RV-Steam-local-sample/1.0")
        self.assertEqual(headers["Accept-Language"], "en-US,en;q=0.9")
        self.assertEqual(headers["Accept-Encoding"], "identity")
        cookie = headers["Cookie"]
        for name, value in C.AUTH_FIXED_AGE_PARAMS:
            self.assertIn(f"{name}={value}", cookie)
        self.assertIn(f"steamLoginSecure={SYNTH_STEAM_COOKIE}", cookie)
        self.assertIn(f"sessionid={SYNTH_SESSION_COOKIE}", cookie)
        self.assertNotIn("g_sessionID", cookie)
        self.assertEqual(P.request_spec("html", 900001, "english"),
                         ("store.steampowered.com", "/app/900001/", {"l": "english"}))

    def test_classify_location_closed_set(self):
        base = "https://store.steampowered.com/app/900001/?l=english"
        cases = [
            ("https://store.steampowered.com/login/?redir=/app/900001", "login"),
            ("/login/home", "login"),
            ("https://steamcommunity.com/login/home", "login"),
            ("https://store.steampowered.com/agecheck/app/900001/", "agecheck"),
            ("https://evil.example.com/login", "other"),
            ("https://store.steampowered.com/app/900001/Some-Game/?snr=1", "same_app_slug"),
            ("/app/900001", "same_app_slug"),
            ("https://store.steampowered.com/", "store_home"),
            ("https://store.steampowered.com/index.htm", "store_home"),
            ("/", "store_home"),
            ("/app/900002/Other/", "other"),
            ("/wishlist/", "other"),
            ("", "other"),
            (None, "other"),
            ("/\r\nSet-Cookie: x", "other"),
        ]
        for loc, expected in cases:
            with self.subTest(loc=loc):
                self.assertEqual(C.classify_location(base, loc, 900001), expected)

    def test_get_once_auth_headers_scope_and_set_cookie_ignored(self):
        captured = {}

        class FakeResponse:
            status = 200
            length = None

            def getheader(self, name):
                table = {
                    "Content-Encoding": "identity",
                    "Set-Cookie": f"steamLoginSecure={SYNTH_STEAM_COOKIE}; Path=/",
                    "Retry-After": None,
                }
                return table.get(name)

            def read(self, n):
                return auth_html_wire(900011)

            def __enter__(self):
                return self

            def __exit__(self, *exc):
                return False

        class FakeConn:
            def __init__(self, host, port=None, context=None, timeout=None):
                captured["init"] = (host, port, context, timeout)

            def set_debuglevel(self, level):
                captured["debuglevel"] = level

            def request(self, method, path, headers=None):
                captured["request"] = (method, path, dict(headers))

            def getresponse(self):
                return FakeResponse()

            def close(self):
                captured["closed"] = True

        tls = C.context()
        creds = {"steamLoginSecure": SYNTH_STEAM_COOKIE,
                 "sessionid": SYNTH_SESSION_COOKIE}
        with patch.object(C.http.client, "HTTPSConnection", FakeConn), \
                patch.object(C.time, "sleep") as sleep_mock:
            out = C.get_once_auth(dict(stage="html", appid=900011, arg="english"),
                                  tls, None, creds=creds)
        self.assertEqual(captured["init"], ("store.steampowered.com", 443, tls, 12))
        self.assertTrue(tls.verify_mode == C.ssl.CERT_REQUIRED and tls.check_hostname)
        method, path, sent_headers = captured["request"]
        self.assertEqual((method, path), ("GET", "/app/900011/?l=english"))
        self.assertEqual(sent_headers["User-Agent"], "RV-Steam-local-sample/1.0")
        self.assertEqual(sent_headers["Accept-Language"], "en-US,en;q=0.9")
        self.assertEqual(sent_headers["Accept-Encoding"], "identity")
        self.assertTrue(sleep_mock.called and 0 <= sleep_mock.call_args[0][0] <= 0.6)
        self.assertTrue(captured["closed"])
        self.assertEqual(out["status"], 200)
        self.assertNotIn("set-cookie", {k.lower() for k in out["headers"]})
        self.assertNotIn("set-cookie", json.dumps(out["headers"]).lower())
        self.assertNotIn(SYNTH_STEAM_COOKIE, str(out))
        # Non-html or wrong arg refused before any connection.
        with patch.object(C.http.client, "HTTPSConnection") as ctor:
            with self.assertRaises(P.Invalid):
                C.get_once_auth(dict(stage="detail", appid=900011, arg="english"),
                                tls, None, creds=creds)
            self.assertFalse(ctor.called)

    def test_three_tier_error_codes_and_location_never_leaks(self):
        creds = {"steamLoginSecure": SYNTH_STEAM_COOKIE,
                 "sessionid": SYNTH_SESSION_COOKIE}
        appid = 900021
        # S1 normal page with 15 tags and g_sessionID-like content present in HTML.
        tags15 = [f"TagName{k}" for k in range(15)]
        html = auth_html_wire(appid, tags15, extra=f'<script>var g_sessionID="{SYNTH_G_SESSION}";</script>')
        out = C.classify_auth_response(appid, 200, {"Set-Cookie": "sessionid=whatever"},
                                       html, creds=creds)
        self.assertIsNone(out["error"])
        self.assertEqual(P.parse_html_tags_only(out["body_out"], appid=appid), tags15)
        self.assertEqual(out["wire_sha"], P.digest(html))
        self.assertEqual(out["wire_bytes"], len(html))
        self.assertNotIn(b"<html", out["body_out"])
        # Projection schema strictness and decode idempotence.
        res, norm = P.decode("html", appid, "english", out["body_out"], time.time(),
                             protocol="rv-s1-b0.2")
        self.assertEqual(res, {"tags": 15})
        self.assertEqual(norm, out["body_out"])
        for bad_obj in (
                dict(appid=appid, format="html_tags_only", lang="en", tags=tags15, ts="x"),
                dict(appid=appid + 1, format="html_tags_only", lang="en", tags=tags15),
                dict(appid=appid, format="html_tags_only", lang="zh", tags=tags15),
                dict(appid=appid, format="html_tags_only", lang="en", tags=["A", "A"]),
                dict(appid=appid, format="html_tags_only", lang="en", tags=[])):
            self.assertRaises(P.Invalid, P.parse_html_tags_only, P.packed(bad_obj),
                              appid=appid)
        self.assertRaises(P.Invalid, P.parse_html_tags_only,
                          b'{"appid":1,"format":"html_tags_only","lang":"en", "tags":["A"]}')
        self.assertRaises(P.Invalid, P.decode, "review", appid, "all",
                          out["body_out"], time.time(), "rv-s1-b0.2")

        # Tier 1 stop codes.
        for status in (401, 403, 429):
            r = C.classify_auth_response(appid, status, {}, b"", creds=creds)
            self.assertEqual(r["error"], f"HTTP_{status}")
            self.assertTrue(L.is_block("rv-s1-b0.2", r["http"], r["error"]))
            self.assertIn(r["error"], L.AUTH_STOP_ERROR_CODES)
        for challenge_body in (b'<html><div id="captcha"></div></html>',
                               b'<html><title>Access Denied</title></html>'):
            r = C.classify_auth_response(appid, 200, {}, challenge_body, creds=creds)
            self.assertEqual(r["error"], "CHALLENGE")
            self.assertTrue(L.is_block("rv-s1-b0.2", r["http"], r["error"]))
        for r in (C.classify_auth_response(appid, None, transport_error="TLS"),
                  C.classify_auth_response(appid, None, transport_error="INTERNAL")):
            self.assertIn(r["error"], ("TLS", "INTERNAL"))
            self.assertTrue(L.is_block("rv-s1-b0.2", r["http"], r["error"]))

        # Redirects: login/agecheck stop, others are item REDIRECT_OTHER with subtype.
        marker_url = "https://store.steampowered.com/login/?redir=UNIQUE_RAW_LOC_SECRET_MARK"
        r_login = C.classify_auth_response(appid, 302, {"Location": marker_url}, None, creds)
        self.assertEqual((r_login["error"], r_login["redirect_class"]),
                         ("LOGIN_REDIRECT", "login"))
        self.assertTrue(L.is_block("rv-s1-b0.2", r_login["http"], r_login["error"]))
        self.assertNotIn("UNIQUE_RAW_LOC_SECRET_MARK", str(r_login))
        r_age = C.classify_auth_response(appid, 302, {"Location": "/agecheck/app/900021/"},
                                         None, creds)
        self.assertEqual((r_age["error"], r_age["redirect_class"]),
                         ("AGECHECK_302", "agecheck"))
        for loc, sub in (("/", "store_home"),
                         (f"/app/{appid}/Same-Slug/", "same_app_slug"),
                         ("/wishlist/uniqueslug/", "other")):
            r = C.classify_auth_response(appid, 302, {"Location": loc}, None, creds)
            self.assertEqual(r["error"], "REDIRECT_OTHER")
            self.assertEqual(r["redirect_class"], sub)
            self.assertFalse(L.is_block("rv-s1-b0.2", r["http"], r["error"]))

        # Tier 2 item terminal: SITE_ERROR (two forms), HTTP_404; never block.
        s1 = C.classify_auth_response(appid, 200, {}, b"<html><title>Site Error</title></html>", creds)
        s2 = C.classify_auth_response(
            appid, 200, {},
            b'<html lang="en"><body>This item is unavailable in your region right now.</body></html>',
            creds)
        for s in (s1, s2):
            self.assertEqual(s["error"], "SITE_ERROR")
            self.assertIn(s["error"], L.AUTH_ITEM_ERRORS)
            self.assertTrue(s["has_site_error_marker"])
            self.assertIsNone(s["tag_count"])
            self.assertIsNone(s["body_out"])
        s404 = C.classify_auth_response(appid, 404, {}, b"not found", creds)
        self.assertEqual(s404["error"], "HTTP_404")
        self.assertIn("HTTP_404", L.AUTH_ITEM_ERRORS)

        # Tier 3 retryable once codes.
        r_to = C.classify_auth_response(appid, None, transport_error="TIMEOUT")
        r_tr = C.classify_auth_response(appid, None, transport_error="TRANSPORT")
        r_enc = C.classify_auth_response(appid, 200, {"Content-Encoding": "gzip"}, b"\x1f\x8b", creds)
        r500 = C.classify_auth_response(appid, 500, {}, b"err", creds)
        for r in (r_to, r_tr, r_enc, r500):
            self.assertIn(r["error"], L.AUTH_RETRY_ERRORS)
            self.assertFalse(L.is_block("rv-s1-b0.2", r["http"], r["error"]))
            self.assertIsNone(r["body_out"])

    def test_attempt_auth_source_digest_and_secret_guard(self):
        creds = {"steamLoginSecure": SYNTH_STEAM_COOKIE,
                 "sessionid": SYNTH_SESSION_COOKIE}
        appid = 900031
        raw_html = auth_html_wire(appid, [f"T{k}" for k in range(12)])
        ev, body, diag = C.attempt_auth(
            dict(stage="html", appid=appid, arg="english", job=1), 1, None,
            {"protocol": "rv-s1-b0.2"},
            lambda j, t, c: dict(status=200, headers={}, body=raw_html), creds=creds)
        self.assertIsNone(ev["error"])
        self.assertEqual(ev["wire_sha"], P.digest(raw_html))
        self.assertEqual(ev["wire_bytes"], len(raw_html))
        self.assertEqual(P.parse_html_tags_only(body, appid=appid), [f"T{k}" for k in range(12)])
        self.assertNotEqual(body, raw_html)
        self.assertNotEqual(P.digest(body), ev["wire_sha"])
        self.assertEqual(diag["tag_count"], 12)

        # Runtime guard: steamLoginSecure value echoed -> SECRET_GUARD, stop set, zero body.
        import threading
        stop = threading.Event()
        leaked_html = auth_html_wire(appid, extra=f"<!-- {SYNTH_STEAM_COOKIE} -->")
        ev2, body2, diag2 = C.attempt_auth(
            dict(stage="html", appid=appid, arg="english"), 2, None,
            {"protocol": "rv-s1-b0.2"},
            lambda j, t, c: dict(status=200, headers={}, body=leaked_html),
            creds=creds, stop=stop)
        self.assertEqual(ev2["error"], "SECRET_GUARD")
        self.assertIsNone(body2)
        self.assertTrue(stop.is_set())
        self.assertIsNone(diag2["tag_count"])
        self.assertNotIn(SYNTH_STEAM_COOKIE, P.packed(ev2).decode() + P.packed(diag2).decode())

        # Sessionid / g_sessionID values in body do NOT trip runtime SECRET_GUARD.
        sess_html = auth_html_wire(appid, extra=f"sessionid={SYNTH_SESSION_COOKIE} g_sessionID={SYNTH_G_SESSION}")
        ev3, body3, _ = C.attempt_auth(
            dict(stage="html", appid=appid, arg="english"), 3, None,
            {"protocol": "rv-s1-b0.2"},
            lambda j, t, c: dict(status=200, headers={}, body=sess_html), creds=creds)
        self.assertIsNone(ev3["error"])
        self.assertIsNotNone(body3)


    def test_attempt_auth_invalid_credential_exception_never_downgraded_to_transport(self):
        import threading
        creds = {"steamLoginSecure": SYNTH_STEAM_COOKIE}
        # Direct pre-response classification preserves closed enum codes.
        r = C.classify_auth_response(900041, None, transport_error="CREDENTIAL")
        self.assertEqual(r["error"], "CREDENTIAL")
        self.assertTrue(L.is_block("rv-s1-b0.2", None, "CREDENTIAL"))
        # Exception raised by transport or guard.
        for raised, expected in ((P.Invalid("CREDENTIAL"), "CREDENTIAL"),
                                 (P.Invalid("SECRET_GUARD"), "SECRET_GUARD"),
                                 (P.Invalid("SOME_UNKNOWN_CODE"), "INTERNAL")):
            stop = threading.Event()

            def boom(*args, _e=raised):
                raise _e

            ev, body, diag = C.attempt_auth(
                dict(stage="html", appid=900041, arg="english"), 1, None,
                {"protocol": "rv-s1-b0.2"}, boom, creds=creds, stop=stop)
            self.assertEqual(ev["error"], expected)
            self.assertIsNone(body)
            self.assertTrue(stop.is_set())
            self.assertIsNone(diag["tag_count"])

    def test_secret_guard_matches_case_and_percent_encoded_echoes(self):
        # M5: steamLoginSecure containing %7C%7C must trip SECRET_GUARD on raw,
        # unquoted '||' and lowercase '%7c%7c' echoes (case-insensitive runtime guard).
        secret_value = "SYNTHETIC_STEAMLOGINSECURE_PIPE%7C%7CAbCdEf123456"
        creds = {"steamLoginSecure": secret_value}
        forms = C.value_forms(secret_value)
        unquoted = "SYNTHETIC_STEAMLOGINSECURE_PIPE||AbCdEf123456"
        lower_pct = "SYNTHETIC_STEAMLOGINSECURE_PIPE%7c%7cAbCdEf123456"
        self.assertIn(unquoted, forms)
        self.assertIn(secret_value, forms)
        self.assertNotEqual(unquoted, secret_value)
        for label, echoed in (("raw", secret_value), ("unquoted", unquoted),
                              ("lower_pct", lower_pct), ("mixed_case", lower_pct.upper())):
            with self.subTest(form=label):
                body = auth_html_wire(900042, extra=f"<!-- {echoed} -->")
                r = C.classify_auth_response(900042, 200, {}, body, creds=creds)
                self.assertEqual(r["error"], "SECRET_GUARD")
                self.assertIsNone(r["body_out"])
                self.assertTrue(L.is_block("rv-s1-b0.2", r["http"], r["error"]))
                self.assertNotIn(echoed, P.packed(r).decode("utf-8"))
        # Negative control: sessionid / g_sessionID strings do not trip runtime guard.
        ok_body = auth_html_wire(900042, extra=f"<!-- {SYNTH_SESSION_COOKIE} {SYNTH_G_SESSION} -->")
        r_ok = C.classify_auth_response(900042, 200, {}, ok_body, creds=creds)
        self.assertIsNone(r_ok["error"])
        self.assertIsNotNone(r_ok["body_out"])


class AuthCredentialStoreTests(unittest.TestCase):
    """Offline DPAPI CurrentUser + ACL tests using SYNTHETIC cookies in system temp.

    Never touches %LOCALAPPDATA% default store or any real browser cookie.
    """

    def setUp(self):
        import tempfile
        self.tmp = tempfile.TemporaryDirectory()  # system temp, outside repo
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.cred_path = self.root / "store" / "cred.dpapi"
        self.cookies = {"steamLoginSecure": SYNTH_STEAM_COOKIE,
                        "sessionid": SYNTH_SESSION_COOKIE}

    def assertInvalid(self, code, func, *args, **kwargs):
        with self.assertRaises(P.Invalid) as caught:
            func(*args, **kwargs)
        self.assertEqual(caught.exception.args[0], code)

    def test_import_status_clear_roundtrip_and_acl_outside_repo(self):
        exported = {"cookies": [
            {"name": "steamLoginSecure", "value": SYNTH_STEAM_COOKIE},
            {"name": "sessionid", "value": SYNTH_SESSION_COOKIE},
            {"name": "g_sessionID", "value": SYNTH_G_SESSION},
            {"name": "Steam_Language", "value": "english"},
        ]}
        st = C.cred_import(exported, self.cred_path)
        self.assertTrue(st["present"] and st["decryptable"])
        self.assertEqual(st["cookie_names"], ["sessionid", "steamLoginSecure"])
        self.assertTrue(st["steamLoginSecure_present"] and st["sessionid_present"])
        self.assertTrue(st["size_bytes"] > 0)
        st_text = json.dumps(st)
        self.assertNotIn(SYNTH_STEAM_COOKIE, st_text)
        self.assertNotIn(SYNTH_SESSION_COOKIE, st_text)
        raw_disk = self.cred_path.read_bytes()
        self.assertNotIn(SYNTH_STEAM_COOKIE.encode(), raw_disk)
        self.assertNotIn(SYNTH_SESSION_COOKIE.encode(), raw_disk)
        self.assertTrue(C.verify_cred_acl(self.cred_path))
        loaded = C.cred_load(self.cred_path)
        self.assertEqual(loaded, self.cookies)
        # Without replace refused; with replace succeeds.
        self.assertInvalid("CRED_EXISTS", C.cred_import, exported, self.cred_path)
        C.cred_import(exported, self.cred_path, replace=True)
        # Inside-repo destination is refused and never created.
        inside = L.BASE / "_scratch" / "should_not_exist_cred_test" / "cred.dpapi"
        self.assertInvalid("CRED_PATH", C.cred_import, exported, inside)
        self.assertFalse(inside.parent.exists())
        # Bad values rejected.
        self.assertInvalid("CREDENTIAL", C.cred_import,
                           {"steamLoginSecure": "short"}, self.cred_path)
        self.assertInvalid("CREDENTIAL", C.cred_import,
                           {"steamLoginSecure": "SYNTHETIC_bad;value_1234567890"}, self.cred_path)
        # Clear wipes and removes; second clear idempotent.
        res = C.cred_clear(self.cred_path)
        self.assertTrue(res["cleared"])
        self.assertFalse(self.cred_path.exists())
        self.assertFalse(C.cred_clear(self.cred_path)["cleared"])
        self.assertFalse(C.cred_status(self.cred_path)["present"])

    def test_import_from_file_delete_source_and_symlink_guard(self):
        src = self.root / "export_plaintext.json"
        src.write_text(json.dumps({"steamLoginSecure": SYNTH_STEAM_COOKIE}), encoding="utf-8")
        out = C.cred_import(src, self.cred_path, delete_source=True)
        self.assertTrue(out["source_deleted"])
        self.assertFalse(src.exists())
        # Symlink target rejected (skip when OS privileges disallow symlinks).
        link = self.root / "link_cred.dpapi"
        real = self.root / "real_target.bin"
        real.write_bytes(b"0123456789")
        try:
            link.symlink_to(real)
        except OSError:
            return
        self.assertInvalid("CRED_PATH", C.cred_status, link)
        self.assertInvalid("CRED_PATH", C.cred_clear, link)
        self.assertTrue(real.is_file())

    def test_cred_check_gates_once_per_import_audit_and_offline_transport(self):
        C.cred_import(self.cookies, self.cred_path)
        calls = []

        def fake_get(job, headers):
            calls.append((job["appid"], dict(headers)))
            return dict(status=200, headers={},
                        body=auth_html_wire(job["appid"], [f"Tag{i}" for i in range(8)]))

        # Default refuses without allow_network and sends zero requests.
        self.assertInvalid("AUTH_CHECK_FORBIDDEN", C.cred_check, self.cred_path,
                           check_appid=900101, transport=fake_get)
        self.assertInvalid("AUTH_CHECK_FORBIDDEN", C.cred_check, self.cred_path,
                           check_appid=900101, allow_network=True, auth_ticket="  ",
                           transport=fake_get)
        self.assertEqual(calls, [])
        res = C.cred_check(self.cred_path, check_appid=900101, allow_network=True,
                           auth_ticket="RV-AUTHZ-STAGE4-FIXTURE", transport=fake_get)
        self.assertTrue(res["ok"] and res["http"] == 200 and res["requests_sent"] == 1)
        self.assertEqual(len(calls), 1)
        self.assertIn(SYNTH_STEAM_COOKIE, calls[0][1]["Cookie"])
        # Audit row exists, contains request count and zero cookie values.
        audit_file = self.cred_path.parent / C.CRED_AUDIT_FILENAME
        audit_raw = audit_file.read_bytes().decode("utf-8")
        self.assertNotIn(SYNTH_STEAM_COOKIE, audit_raw)
        self.assertNotIn(SYNTH_SESSION_COOKIE, audit_raw)
        self.assertEqual(len(audit_raw.strip().splitlines()), 1)
        # Second check for same import refused, no second request.
        self.assertInvalid("AUTH_CHECK_ALREADY_USED", C.cred_check, self.cred_path,
                           check_appid=900101, allow_network=True,
                           auth_ticket="RV-AUTHZ-STAGE4-FIXTURE", transport=fake_get)
        self.assertEqual(len(calls), 1)
        # Re-import produces a new blob (new import_id) so one new check is allowed.
        C.cred_import(self.cookies, self.cred_path, replace=True)
        res2 = C.cred_check(self.cred_path, check_appid=900101, allow_network=True,
                            auth_ticket="RV-AUTHZ-STAGE4-FIXTURE-2", transport=fake_get)
        self.assertTrue(res2["ok"])
        self.assertEqual(len(calls), 2)
        # Login redirect result is reported without following redirect.
        def login_redirect(job, headers):
            calls.append(("redirect", job["appid"]))
            return dict(status=302, headers={"Location": "https://store.steampowered.com/login/?goto=/"},
                        body=None)
        C.cred_import(self.cookies, self.cred_path, replace=True)
        res3 = C.cred_check(self.cred_path, check_appid=900102, allow_network=True,
                            auth_ticket="RV-AUTHZ-STAGE4-FIXTURE-3", transport=login_redirect)
        self.assertFalse(res3["ok"])
        self.assertEqual((res3["error"], res3["http"], res3["requests_sent"]),
                         ("LOGIN_REDIRECT", 302, 1))
        self.assertEqual(calls[-1], ("redirect", 900102))

    def test_scan_secret_leaks_detects_both_values_and_key_fragments(self):
        d = self.root / "scan_target"
        d.mkdir()
        clean = d / "clean.json"
        clean.write_bytes(P.packed({"tags": ["Action", "Indie"]}))
        self.assertEqual(C.scan_secret_leaks([d], self.cookies), [])
        (d / "leak1.json").write_bytes(f"cookie: {SYNTH_STEAM_COOKIE}".encode())
        (d / "leak2.txt").write_text(f"g_sessionID={SYNTH_G_SESSION}", encoding="utf-8")
        (d / "keyfrag.txt").write_text("contains SteamLoginSecure name", encoding="utf-8")
        leaks = C.scan_secret_leaks([d], self.cookies)
        self.assertEqual({Path(x).name for x in leaks},
                         {"leak1.json", "leak2.txt", "keyfrag.txt"})

    def test_dpapi_long_payload_stress_gc_and_buffer_zeroization(self):
        # B1: 4 KiB-class payloads, heap churn on create_string_buffer allocations
        # and gc.collect() must never corrupt round-trips (no dangling ctypes ptr).
        import ctypes
        import gc
        seed = b"SYNTHETIC_STEAMLOGINSECURE_STRESS_0123456789abcdef%7C%7C"
        for size in (4096, 4104, 16384):
            payload = (seed * (size // len(seed) + 1))[:size]
            for rnd in range(20):
                churn_before = [ctypes.create_string_buffer(b"\x11" * 4096)
                                for _ in range(64)]
                gc.collect()
                ct = C.dpapi_protect(payload)
                self.assertIsInstance(ct, bytes)
                self.assertNotIn(payload[:64], ct)
                churn_mid = [ctypes.create_string_buffer(b"\x22" * 8192)
                             for _ in range(64)]
                del churn_before
                gc.collect()
                back = C.dpapi_unprotect(ct)
                del churn_mid
                gc.collect()
                self.assertEqual(back, payload, f"roundtrip drift size={size} rnd={rnd}")
                self.assertEqual(len(back), size)
                ct2 = C.dpapi_protect(back)
                back2 = C.dpapi_unprotect(ct2)
                self.assertEqual(back2, payload)

        # Verify both input buffer and native output buffer are memset before LocalFree.
        payload4k = (seed * 200)[:4096]
        ct_probe = C.dpapi_protect(payload4k)
        real_memset = ctypes.memset
        wiped_sizes = []

        def spy_memset(addr, value, count):
            wiped_sizes.append(count)
            return real_memset(addr, value, count)

        with patch.object(ctypes, "memset", spy_memset):
            ct_p = C.dpapi_protect(payload4k)
        self.assertEqual(wiped_sizes, [len(payload4k) + 1, len(ct_p)])

        wiped_sizes.clear()
        with patch.object(ctypes, "memset", spy_memset):
            pt_u = C.dpapi_unprotect(ct_p)
        self.assertEqual(pt_u, payload4k)
        self.assertEqual(wiped_sizes, [len(ct_p) + 1, len(payload4k)])

    def test_cred_check_transport_errors_still_write_audit_once_per_import(self):
        # B3: transport=None (patched HTTPSConnection, zero real sockets) and
        # injected transport raising errors must still append exactly 1 audit row
        # and consume the once-per-import quota (second call AUTH_CHECK_ALREADY_USED).
        import http.client as hc
        import socket

        def make_conn_cls(exc, where, calls):
            class FakeConn:
                def __init__(self, host, port=None, context=None, timeout=None):
                    calls.append("init")

                def set_debuglevel(self, level):
                    pass

                def request(self, method, path, headers=None):
                    calls.append("request")
                    if where == "request":
                        raise exc

                def getresponse(self):
                    calls.append("getresponse")
                    if where == "getresponse":
                        raise exc

                def close(self):
                    calls.append("close")
            return FakeConn

        cases = [
            ("timeout_req", TimeoutError("simulated timeout"), "request", "TIMEOUT"),
            ("timeout_resp", socket.timeout("simulated socket timeout"), "getresponse", "TIMEOUT"),
            ("tls_err", C.ssl.SSLError("simulated tls failure"), "getresponse", "TLS"),
            ("tls_cert", C.ssl.SSLCertVerificationError("simulated cert failure"), "request", "TLS"),
            ("http_exc", hc.RemoteDisconnected("simulated remote disconnect"), "getresponse", "TRANSPORT"),
            ("os_reset", ConnectionResetError("simulated reset"), "request", "TRANSPORT"),
            ("invalid_cred", P.Invalid("CREDENTIAL"), "request", "CREDENTIAL"),
            ("invalid_unknown", P.Invalid("NOT_A_KNOWN_AUTH_CODE"), "request", "INTERNAL"),
        ]
        for idx, (name, exc, where, expected_err) in enumerate(cases):
            with self.subTest(case=name):
                sub = self.root / f"b3_{name}"
                c_path = sub / "cred.dpapi"
                C.cred_import(self.cookies, c_path, now=1700000000.0 + idx)
                audit_file = sub / C.CRED_AUDIT_FILENAME
                self.assertFalse(audit_file.exists())
                conn_calls = []
                conn_cls = make_conn_cls(exc, where, conn_calls)
                with patch.object(C.http.client, "HTTPSConnection", conn_cls), \
                        patch.object(C.time, "sleep", return_value=None):
                    res = C.cred_check(c_path, check_appid=900101 + idx,
                                       allow_network=True, auth_ticket="SYNTHETIC_TICKET_B3",
                                       transport=None)
                    self.assertFalse(res["ok"])
                    self.assertEqual(res["error"], expected_err)
                    self.assertEqual(res["requests_sent"], 1)
                    self.assertIsNone(res["http"])
                    lines = audit_file.read_bytes().splitlines()
                    self.assertEqual(len(lines), 1)  # audit ledger grew by exactly 1
                    rec = json.loads(lines[0].decode("utf-8"))
                    self.assertEqual(lines[0], P.packed(rec))
                    self.assertEqual(rec["import_id"], res["import_id"])
                    self.assertEqual((rec["ok"], rec["error"], rec["requests_sent"]),
                                     (False, expected_err, 1))
                    init_count = conn_calls.count("init")
                    self.assertEqual(init_count, 1)
                    # Same import_id second check blocked BEFORE any transport call.
                    self.assertInvalid(
                        "AUTH_CHECK_ALREADY_USED", C.cred_check, c_path,
                        check_appid=900101 + idx, allow_network=True,
                        auth_ticket="SYNTHETIC_TICKET_B3_RETRY", transport=None)
                    self.assertEqual(conn_calls.count("init"), init_count)
                    self.assertEqual(len(audit_file.read_bytes().splitlines()), 1)
                self.assertEqual(C.scan_secret_leaks([audit_file], self.cookies), [])

        # Injected transport callables raising exceptions also record exactly once.
        for idx2, (name, exc, expected_err) in enumerate((
                ("inj_timeout", TimeoutError("injected timeout"), "TIMEOUT"),
                ("inj_tls", C.ssl.SSLError("injected tls"), "TLS"))):
            with self.subTest(case=name):
                sub = self.root / f"b3_{name}"
                c_path = sub / "cred.dpapi"
                C.cred_import(self.cookies, c_path, now=1700001000.0 + idx2)
                t_calls = []

                def raising_transport(job, headers, _e=exc):
                    t_calls.append(job["appid"])
                    raise _e

                res = C.cred_check(c_path, check_appid=900201 + idx2,
                                   allow_network=True, auth_ticket="SYNTHETIC_TICKET_B3T",
                                   transport=raising_transport)
                self.assertEqual((res["ok"], res["error"], res["requests_sent"]),
                                 (False, expected_err, 1))
                self.assertEqual(t_calls, [900201 + idx2])
                self.assertEqual(len((sub / C.CRED_AUDIT_FILENAME).read_bytes().splitlines()), 1)
                self.assertInvalid(
                    "AUTH_CHECK_ALREADY_USED", C.cred_check, c_path,
                    check_appid=900201 + idx2, allow_network=True,
                    auth_ticket="SYNTHETIC_TICKET_B3T", transport=raising_transport)
                self.assertEqual(t_calls, [900201 + idx2])

    def test_credential_cli_strict_subcommand_flag_allowlists(self):
        # M3: unknown flags, cross-subcommand flags or typo'd flags must raise
        # Invalid("COMMAND") / CLI exit 2 without touching target/default files.
        import io
        import subprocess
        from contextlib import redirect_stdout
        from types import SimpleNamespace

        victim = self.root / "victim_cred.dpapi"
        victim_bytes = b"SYNTHETIC_SENTINEL_BYTES_NOT_A_REAL_CREDENTIAL"
        victim.write_bytes(victim_bytes)
        other = self.root / "other_cred.dpapi"
        other.write_bytes(b"SYNTHETIC_OTHER_SENTINEL_BYTES")

        bad_argv = [
            ["clear", "--ptha", str(victim)],
            ["clear", "--path", str(victim), "--ptha", str(other)],
            ["clear", "--allow-network", "--path", str(victim)],
            ["clear", "--overwrite", "--path", str(victim)],
            ["status", "--replace"],
            ["status", "--input", str(other)],
            ["status", "--allow-network"],
            ["import", "--relpace"],
            ["import", "--appid", "900301"],
            ["import", "--allow-network", "--stdin"],
            ["import", "--input"],
            ["check", "--ptha", str(victim)],
            ["check", "--input", str(other)],
            ["check", "--path", str(victim)],  # missing --appid
            ["check", "--appid", "not_an_int"],
            ["check", "--appid", "--allow-network"],
            ["clear", "extra_positional"],
            ["clear", "--path"],
            ["unknown_subcmd", "--path", str(victim)],
        ]
        with patch.object(C, "cred_clear") as clear_mock, \
                patch.object(C, "cred_import") as import_mock, \
                patch.object(C, "cred_status") as status_mock, \
                patch.object(C, "cred_check") as check_mock, \
                patch.object(C, "default_cred_path", return_value=victim):
            for argv in bad_argv:
                with self.subTest(argv=argv):
                    self.assertInvalid("COMMAND", C.credential_cli, argv)
            clear_mock.assert_not_called()
            import_mock.assert_not_called()
            status_mock.assert_not_called()
            check_mock.assert_not_called()

        # Default path (no --path at all) is never touched when a typo flag is given.
        self.assertEqual(victim.read_bytes(), victim_bytes)
        self.assertEqual(other.read_bytes(), b"SYNTHETIC_OTHER_SENTINEL_BYTES")

        # Valid per-subcommand flags still route to their handlers with right kwargs.
        with patch.object(C, "cred_status", return_value={"present": False}) as status_mock:
            buf = io.StringIO()
            with redirect_stdout(buf):
                rc = C.credential_cli(["status", "--path", str(victim)])
            self.assertEqual(rc, 0)
            status_mock.assert_called_once_with(Path(victim))
        with patch.object(C, "cred_clear", return_value={"cleared": False}) as clear_mock:
            with redirect_stdout(io.StringIO()):
                rc = C.credential_cli(["clear", "--path", str(victim)])
            self.assertEqual(rc, 0)
            clear_mock.assert_called_once_with(Path(victim))
        fake_stdin = SimpleNamespace(buffer=io.BytesIO(b"{}"))
        with patch.object(C, "cred_import", return_value={"present": True}) as import_mock, \
                patch.object(sys, "stdin", fake_stdin):
            with redirect_stdout(io.StringIO()):
                rc = C.credential_cli(["import", "--stdin", "--path", str(victim),
                                      "--replace", "--delete-source"])
            self.assertEqual(rc, 0)
            self.assertEqual(import_mock.call_args.kwargs,
                             {"replace": True, "delete_source": True})
        with patch.object(C, "cred_check", return_value={"ok": True}) as check_mock:
            with redirect_stdout(io.StringIO()):
                rc = C.credential_cli(["check", "--path", str(victim), "--appid", "900302",
                                      "--allow-network", "--auth-ticket", "T1"])
            self.assertEqual(rc, 0)
            check_mock.assert_called_once_with(
                Path(victim), check_appid=900302, allow_network=True, auth_ticket="T1")

        # Real subprocess CLI: exit code 2, STOP COMMAND, target file untouched.
        collect_py = Path(C.__file__).resolve()
        sub_cases = [
            ["clear", "--ptha", str(victim)],
            ["clear", "--path", str(victim), "--ptha", str(other)],
            ["import", "--relpace", "--input", str(other)],
        ]
        for sub_args in sub_cases:
            proc = subprocess.run(
                [sys.executable, "-I", "-B", "-X", "utf8", str(collect_py), "cred", *sub_args],
                capture_output=True, text=True, encoding="utf-8", timeout=30)
            self.assertEqual(proc.returncode, 2, (proc.stdout, proc.stderr))
            self.assertEqual(proc.stdout.strip(), "STOP COMMAND")
            self.assertNotIn(SYNTH_STEAM_COOKIE, proc.stdout + proc.stderr)
        self.assertEqual(victim.read_bytes(), victim_bytes)
        self.assertEqual(other.read_bytes(), b"SYNTHETIC_OTHER_SENTINEL_BYTES")


if __name__ == "__main__":
    unittest.main()
