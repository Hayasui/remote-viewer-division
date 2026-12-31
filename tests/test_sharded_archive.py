"""B2 offline tests: v2 sharded archives, streaming seal/verify, concurrency and report.

Everything uses synthetic ledgers in temporary directories under ``_scratch``. No
network, no credentials, no writes to the real S1-local ledger, ``归档/`` or ``交付/``.
The only access to real artifacts is the read-only legacy ``metrics`` parity check.
"""
import hashlib
import json
import os
from collections import Counter
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import tracemalloc
import unittest
import zipfile
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from steam import batch as BATCH
from steam import collect as C
from steam import export as E
from steam import ledger as L
from steam import package as B
from steam import plan as PLAN
from steam import protocol as P
from steam import report as R
from steam import verify as V

ROOT = Path(__file__).resolve().parents[1]
VALID_FROM = "2020-01-01T00:00:00Z"
VALID_UNTIL = "2035-01-01T00:00:00Z"
COMMIT = "0123456789abcdef0123456789abcdef01234567"
OLD_ARCHIVE_SHA = "6c3cc965154d74237fc7c3414df05dc10249241ff4e73fce22b4862eae8eca0d"
# sha256 of P.packed(report.metrics(old bundle)); identical to the delivered benchmark.json.
OLD_METRICS_SHA = "1df075227e6b06cf37a3bd03837e84e470d033354469b08c20b47c45bb0d07a5"
OLD_ARCHIVE = ROOT / "归档" / "steam-local-20261222" / "steam-local-20261222.zip"
OLD_BENCHMARK = ROOT / "交付" / "Steam_本机小样_20261222" / "benchmark.json"


def config_dict(**overrides):
    base = dict(
        batch_id="b2-unit", mode="shard",
        valid_from_utc=VALID_FROM, valid_until_utc=VALID_UNTIL,
        max_calls=20, window_seconds=3600, reserve_seconds=45, concurrency=1,
        review_min_gap_s=0.1, store_min_gap_s=0.1, interrupt_at=None,
        plan_path=None, plan_sha256=None, fetch_catalog=False, include_anchors=False)
    base.update(overrides)
    return base


def review_wire(total, positive=None):
    positive = total if positive is None else positive
    return P.packed({"response": {"query_summary": {
        "total_reviews": total, "total_positive": positive,
        "total_negative": total - positive}}})


def detail_wire(appid, kind="game", released="12 Jan 2020", soon=False, pad=""):
    data = dict(steam_appid=appid, type=kind,
                release_date=dict(date=released, coming_soon=soon),
                name="Synthetic Title", short_description="A short synthetic game.",
                about_the_game="<p>Synthetic about.</p>",
                detailed_description="Synthetic details." + pad,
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


def plain_responder(latency=0.0, review_total=50, special=None):
    def respond(job):
        if special is not None:
            override = special(job)
            if override is not None:
                return override
        stage = job["stage"]
        if stage == "catalog":
            wire = (catalog_wire([41, 42, 43, 44, 45, 46]) if job["arg"] == "page"
                    else b'{"response":{}}')
            return dict(latency=latency, wire=wire)
        if stage == "review":
            return dict(latency=latency, wire=review_wire(review_total))
        if stage == "detail":
            return dict(latency=latency, wire=detail_wire(job["appid"]))
        if stage == "html":
            return dict(latency=latency, wire=html_wire(job["appid"]))
        raise AssertionError(stage)
    return respond


def simulate(folder, cfg, respond, limit=10000):
    """Deterministic single-thread emulation of ``collect.work_batch``.

    Uses the real ledger APIs with a synthetic clock: attempts are reserved at the
    simulated start time, evidence is saved immediately with its planned finish time,
    and ``finish`` is committed only once the simulated clock reaches that finish time.
    Stops on the same halt conditions as production and drains in-flight attempts.
    """
    db = L.connect(folder)
    try:
        c = L.head(db)
        width, start, mono0 = c["seq_width"], c["started"], c["mono"]
        t = start
        worker = L.worker_start(db, t)
        pending_events = []
        outcome = None
        for _ in range(limit):
            due = sorted((item for item in pending_events if item[0] <= t + 1e-12),
                         key=lambda item: (item[0], item[1]))
            for item in due:
                L.finish(db, folder, item[2])
                pending_events.remove(item)
            stop = L.check_limits(db, t, mono0 + (t - start)) or L.halt_reason(db)
            if stop:
                outcome = stop
                break
            head = L.head(db)
            pending = head["pending"]
            if not pending_events and pending == 0:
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
            free = cfg.concurrency - len(pending_events)
            ready, wait = [], None
            if free > 0:
                ready, wait, pending = L.pick_many(db, t, free)
            if ready:
                for row, gap in ready:
                    seq = L.reserve(db, row, worker, t, mono0 + (t - start), gap, pending)
                    plan = respond(dict(row))
                    latency = float(plan.get("latency", 0.0))
                    finish = t + latency
                    status = plan.get("status", 200)
                    if status != 200:
                        ev = L.event(seq, finish, status, f"HTTP_{status}",
                                     plan.get("retry"))
                        L.save(folder, ev, None, width=width)
                    else:
                        wire = plan["wire"]
                        result, body = P.decode(row["stage"], row["appid"], row["arg"],
                                                wire, finish)
                        ev = L.event(seq, finish, 200, result=result, wire=wire)
                        L.save(folder, ev, body, width=width)
                    pending_events.append((finish, seq, ev))
                continue
            if not pending_events:
                if wait is None:
                    outcome = "CHECK"
                    break
                t += max(wait, 1e-6)
                continue
            candidates = [item[0] for item in pending_events]
            if wait is not None:
                candidates.append(t + wait)
            nxt = min(candidates)
            if nxt <= t:
                nxt = t + 1e-6
            t = nxt
        end_time = t
        if pending_events:
            end_time = max(end_time, max(item[0] for item in pending_events))
        for _, _, ev in sorted(pending_events, key=lambda item: (item[0], item[1])):
            L.finish(db, folder, ev)
        if outcome is None:
            outcome = "CHECK"
        L.worker_stop(db, worker, outcome, end_time)
        return outcome
    finally:
        db.close()


class ShardedArchiveTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(dir=L.BASE / "_scratch")
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)

    def assertInvalid(self, code, func, *args, **kwargs):
        with self.assertRaises(P.Invalid) as caught:
            func(*args, **kwargs)
        self.assertEqual(caught.exception.args[0], code)

    def make_plan(self, batch_id, appids, mode="shard"):
        path = self.root / f"plan-{batch_id}.json"
        data = P.packed(dict(batch_id=batch_id, mode=mode,
                             items=[dict(appid=appid) for appid in appids]))
        path.write_bytes(data)
        return str(path), P.digest(data)

    def shard_config(self, batch_id, appids=(), **overrides):
        overrides.setdefault("mode", "shard")
        plan_path, plan_sha = self.make_plan(batch_id, appids, overrides["mode"])
        base = config_dict(batch_id=batch_id, plan_path=plan_path, plan_sha256=plan_sha,
                           **overrides)
        return BATCH.BatchConfig.from_dict(base)

    def make_ledger(self, cfg, name=None, start=None):
        folder = self.root / (name or cfg.batch_id)
        start = time.time() - 1200.0 if start is None else start
        L.create(folder, start, 0.0, config=cfg)
        return folder, start

    def seed_lanes(self, folder, updates, html_ids):
        db = L.connect(folder)
        try:
            with db:
                L.add_sample(db, "update", list(updates))
                L.add_sample(db, "retry_gap", list(html_ids), target_stages=["html"])
        finally:
            db.close()

    def copy_file(self, src, dst):
        dst.parent.mkdir(parents=True, exist_ok=True)
        dst.write_bytes(Path(src).read_bytes())
        return dst

    def rewrite_zip(self, src, dst, transform):
        """Copy a zip with member bytes transformed by ``transform(name, data) -> data|None``."""
        dst.parent.mkdir(parents=True, exist_ok=True)
        with zipfile.ZipFile(src, "r") as zin, zipfile.ZipFile(dst, "x") as zout:
            for name in zin.namelist():
                data = transform(name, zin.read(name))
                if data is not None:
                    zout.writestr(name, data)
        return dst

    # ------------------------------------------------------------------
    # 1/5. v2 streaming shard: 2-way and 4-way overlap + report metrics
    # ------------------------------------------------------------------
    def test_two_and_four_way_streaming_shards_and_concurrency_metrics(self):
        expected = {
            1: dict(max_calls=2, gap=0.2, latency=0.05, overlap_count=0,
                    overlap_seconds=0.0, review_valid=1, store_valid=1),
            2: dict(max_calls=4, gap=0.4, latency=0.30, overlap_count=2,
                    overlap_seconds=0.60, review_valid=2, store_valid=2),
            4: dict(max_calls=4, gap=0.1, latency=1.00, overlap_count=3,
                    overlap_seconds=1.10, review_valid=2, store_valid=2),
        }
        for concurrency, spec in expected.items():
            with self.subTest(concurrency=concurrency):
                cfg = self.shard_config(
                    f"b2-way{concurrency}", appids=[1001, 1002, 2001, 2002],
                    concurrency=concurrency, max_calls=spec["max_calls"],
                    review_min_gap_s=spec["gap"], store_min_gap_s=spec["gap"])
                folder, _ = self.make_ledger(cfg)
                self.seed_lanes(folder, [1001, 1002], [2001, 2002])
                respond = plain_responder(latency=spec["latency"])
                self.assertEqual(simulate(folder, cfg, respond), "COUNT")
                target = self.root / f"way{concurrency}.zip"
                reader = B.seal_shard(folder, target, script_commit=COMMIT)
                self.addCleanup(reader.close)
                m = reader.manifest
                self.assertEqual(m["format"], B.FORMAT_V2)
                self.assertEqual(m["batch_id"], cfg.batch_id)
                # Single shard of a single batch is recorded 1/1.
                self.assertEqual((m["shard_index"], m["shard_total"]), (1, 1))
                self.assertEqual(m["shard_id"], cfg.batch_id)
                self.assertEqual(m["mode"], "shard")
                self.assertEqual(m["config_sha256"], cfg.config_sha256)
                self.assertEqual(m["concurrency"], concurrency)
                self.assertEqual(m["script_commit"], COMMIT)
                self.assertNotEqual(m["script_commit"], B.SOURCE_COMMIT)
                self.assertEqual(m["plan_sha256"], cfg.plan_sha256)
                self.assertIn("plan.json", reader.records)
                self.assertEqual(reader.records["plan.json"]["sha256"], cfg.plan_sha256)
                self.assertEqual(m["uncompressed_bytes"],
                                 sum(item["bytes"] for item in m["files"]))
                raw_names = [name for name in reader.records if name.startswith("raw/")]
                self.assertTrue(raw_names)
                self.assertTrue(all(B.RAW_V2_RE.fullmatch(name) for name in raw_names))
                self.assertEqual(raw_names[0], "raw/000001.body")
                self.assertEqual(len(reader.attempts), spec["max_calls"])
                self.assertEqual(reader.control["status"], "COUNT")
                # v1 reader refuses the new format with its old version check.
                self.assertInvalid("VERSION", B.read_bundle, target, reader.sha256)
                # Streaming verify reopens the shard without materialising all bodies.
                verified = B.verify_bundle(target, reader.sha256)
                self.addCleanup(verified.close)
                self.assertFalse(hasattr(verified, "bodies"))
                self.assertEqual(verified.sha256, reader.sha256)
                self.assertInvalid("ARCHIVE_HASH", B.verify_bundle, target, "0" * 64)
                attempt = next(a for a in verified.attempts if not a["error"])
                body = verified.body(attempt)
                self.assertEqual(len(body), attempt["bytes"])
                self.assertEqual(P.digest(body), attempt["sha256"])
                with verified.open_body(attempt["artifact"]) as stream:
                    streamed = b"".join(iter(lambda: stream.read(4096), b""))
                self.assertEqual(P.digest(streamed), attempt["sha256"])
                # Concurrency / throughput metrics from exact attempt intervals.
                metrics = R.concurrency_metrics(verified)
                self.assertEqual(metrics["configured_concurrency"], concurrency)
                self.assertEqual(metrics["peak_concurrency"], concurrency)
                self.assertEqual(metrics["overlap_count"], spec["overlap_count"])
                self.assertAlmostEqual(metrics["overlap_seconds"], spec["overlap_seconds"],
                                       places=6)
                self.assertEqual(metrics["attempts"], spec["max_calls"])
                self.assertEqual(metrics["valid"], spec["max_calls"])
                self.assertEqual(metrics["failed"], 0)
                self.assertEqual(metrics["rate_limited"], 0)
                self.assertIsNone(metrics["first_429_at"])
                self.assertIsNone(metrics["first_block_at"])
                self.assertEqual(metrics["starts_after_block"], 0)
                self.assertEqual(metrics["error_counts"], {})
                self.assertEqual(metrics["failed_ratio"], 0.0)
                self.assertAlmostEqual(metrics["valid_per_min"],
                                       spec["max_calls"] * 60 / metrics["span_seconds"])
                self.assertAlmostEqual(
                    metrics["batch_valid_per_min"],
                    spec["max_calls"] * 60 / metrics["batch_seconds"])
                self.assertEqual(metrics["lanes"]["review"]["valid"],
                                 spec["review_valid"])
                self.assertEqual(metrics["lanes"]["store"]["valid"], spec["store_valid"])
                self.assertEqual(metrics["lanes"]["catalog"]["attempts"], 0)
                # metrics() keeps its legacy keys on v2 and now carries the block.
                full = R.metrics(verified)
                self.assertEqual(full["concurrency"], metrics)
                self.assertEqual(full["used"], spec["max_calls"])
                self.assertEqual(full["remaining"], 0)
                self.assertEqual(full["batch"], cfg.batch_id)
                self.assertEqual(full["status"], "COUNT")

    # ------------------------------------------------------------------
    # 1/2. Rejection codes: overlap, catalog parallel, block drain and plan.
    # ------------------------------------------------------------------
    def test_five_way_overlap_rejected(self):
        cfg = self.shard_config("b2-over5", appids=[1001, 1002, 2001, 2002],
                                concurrency=4, max_calls=6,
                                review_min_gap_s=0.1, store_min_gap_s=0.1)
        folder, _ = self.make_ledger(cfg)
        self.seed_lanes(folder, [1001, 1002], [2001, 2002])
        self.assertEqual(simulate(folder, cfg, plain_responder(latency=1.0)), "COUNT")
        db = L.connect(folder)
        try:
            rows = [dict(r) for r in db.execute("SELECT * FROM trace ORDER BY seq")]
        finally:
            db.close()
        self.assertEqual(len(rows), 6)
        self.assertEqual(B.scan_overlap(rows)["peak"], 4)
        # Pull the fifth attempt back into the first wave: five intervals now overlap.
        db = L.connect(folder)
        try:
            with db:
                db.execute("UPDATE attempts SET started=? WHERE seq=5",
                           (rows[1]["started"] + 0.1,))
        finally:
            db.close()
        out = self.root / "bad-overlap"
        target = out / "bad.zip"
        self.assertInvalid("CONCURRENCY_EXCEEDED", B.seal_shard, folder, target,
                           script_commit=COMMIT)
        self.assertFalse(target.exists())
        self.assertFalse((out / "bad.zip.part").exists())
        self.assertFalse((out / "bad.zip.sha256").exists())
        self.assertFalse((out / f"{cfg.batch_id}.shards.jsonl").exists())

    def test_catalog_parallel_rejected_but_serial_catalog_round_trip(self):
        cfg = BATCH.BatchConfig.from_dict(config_dict(
            batch_id="b2-cat", mode="sample", concurrency=1, max_calls=20,
            review_min_gap_s=0.01, store_min_gap_s=0.02,
            fetch_catalog=True, include_anchors=True))
        folder, _ = self.make_ledger(cfg)
        with patch.object(L, "SAMPLE", 2):
            self.assertEqual(simulate(folder, cfg, plain_responder(latency=0.05)), "DONE")
            target = self.root / "cat.zip"
            reader = B.seal_shard(folder, target, script_commit=COMMIT)
            self.addCleanup(reader.close)
            self.assertEqual(reader.manifest["mode"], "sample")
            self.assertEqual([a["stage"] for a in reader.attempts].count("catalog"), 2)
            self.assertEqual(B.verify_bundle(target, reader.sha256).attempts[-1]["stage"],
                             "review")
            self.assertEqual(len(reader.samples), 6)  # 3 anchors + 2 random + end anchor
            # Catalog tail pulled back on top of the page: catalog overlap is refused.
            db = L.connect(folder)
            try:
                page_start = db.execute(
                    "SELECT started FROM attempts WHERE seq=1").fetchone()[0]
                with db:
                    db.execute("UPDATE attempts SET started=? WHERE seq=2", (page_start,))
            finally:
                db.close()
            bad = self.root / "bad-catalog" / "bad.zip"
            self.assertInvalid("CATALOG_PARALLEL", B.seal_shard, folder, bad,
                               script_commit=COMMIT)
            self.assertFalse(bad.exists())
            self.assertFalse(bad.with_suffix(".zip.part").exists())
            # A catalog attempt overlapping a non-catalog attempt is refused as well.
            copy = self.root / "cat-nonparallel"
            shutil.copytree(folder, copy)
            db = L.connect(copy)
            try:
                page_start = db.execute(
                    "SELECT started FROM attempts WHERE seq=1").fetchone()[0]
                with db:
                    db.execute("UPDATE attempts SET started=? WHERE seq=3",
                               (page_start + 0.01,))
            finally:
                db.close()
            bad2 = self.root / "bad-catalog2" / "bad.zip"
            self.assertInvalid("CATALOG_PARALLEL", B.seal_shard, copy, bad2,
                               script_commit=COMMIT)

    def test_429_drains_inflight_and_rejects_new_start_after_block(self):
        cfg = self.shard_config("b2-block", appids=[1001, 2001], concurrency=4,
                                max_calls=10, review_min_gap_s=0.1, store_min_gap_s=0.1)
        folder, _ = self.make_ledger(cfg)
        self.seed_lanes(folder, [1001], [2001])

        def special(job):
            if job["stage"] == "html" and job["appid"] == 2001:
                return dict(latency=0.05, status=429, retry=5)
            return None

        respond = plain_responder(latency=0.5, special=special)
        self.assertEqual(simulate(folder, cfg, respond), "BLOCKED")
        db = L.connect(folder)
        try:
            rows = [dict(r) for r in db.execute("SELECT * FROM trace ORDER BY seq")]
        finally:
            db.close()
        self.assertEqual(len(rows), 2)
        self.assertEqual(rows[0]["http"], 429)
        self.assertEqual(rows[0]["error"], "HTTP_429")
        self.assertEqual(rows[1]["error"], None)
        block_finished = rows[0]["finished"]
        # The companion request was in flight before the block and drained after it.
        self.assertLessEqual(rows[1]["started"], block_finished)
        self.assertGreater(rows[1]["finished"], block_finished)
        target = self.root / "block.zip"
        reader = B.seal_shard(folder, target, script_commit=COMMIT)
        self.addCleanup(reader.close)
        self.assertEqual(reader.control["status"], "BLOCKED")
        metrics = R.concurrency_metrics(reader)
        self.assertEqual(metrics["peak_concurrency"], 2)
        self.assertEqual(metrics["overlap_count"], 1)
        self.assertEqual(metrics["rate_limited"], 1)
        self.assertEqual(metrics["first_429_at"], P.iso(block_finished))
        self.assertEqual(metrics["first_429_seq"], 1)
        self.assertEqual(metrics["first_block_at"], P.iso(block_finished))
        self.assertEqual(metrics["starts_after_block"], 0)
        self.assertEqual(metrics["error_counts"], {"HTTP_429": 1})
        self.assertEqual(metrics["error_ratios"], {"HTTP_429": 0.5})
        self.assertEqual(metrics["failed_ratio"], 0.5)
        self.assertEqual(metrics["rate_limited_ratio"], 0.5)
        # A new request that starts after block_finished must be rejected.
        db = L.connect(folder)
        try:
            with db:
                db.execute("UPDATE attempts SET started=? WHERE seq=2",
                           (block_finished + 0.01,))
        finally:
            db.close()
        bad = self.root / "bad-block" / "bad.zip"
        self.assertInvalid("REQUEST_AFTER_BLOCK", B.seal_shard, folder, bad,
                           script_commit=COMMIT)
        self.assertFalse(bad.exists())
        self.assertFalse(bad.with_suffix(".zip.part").exists())

    def test_plan_and_retry_gap_rules(self):
        # shard mode without a plan is refused before anything is written.
        raw_cfg = config_dict(batch_id="b2-noplan", mode="shard", max_calls=20,
                              concurrency=1, review_min_gap_s=0.01, store_min_gap_s=0.01)
        cfg = BATCH.BatchConfig.from_dict(raw_cfg)
        folder, _ = self.make_ledger(cfg)
        self.seed_lanes(folder, [1001], [])
        self.assertEqual(simulate(folder, cfg, plain_responder(latency=0.01)), "DONE")
        target = self.root / "noplan.zip"
        self.assertInvalid("PLAN_REQUIRED", B.seal_shard, folder, target,
                           script_commit=COMMIT)
        self.assertFalse(target.exists())
        # A plan file whose bytes no longer match plan_sha256 is refused.
        cfg2 = self.shard_config("b2-plan-tamper", appids=[2001], concurrency=1,
                                 max_calls=5, review_min_gap_s=0.01, store_min_gap_s=0.01)
        folder2, _ = self.make_ledger(cfg2)
        self.seed_lanes(folder2, [], [2001])
        self.assertEqual(simulate(folder2, cfg2, plain_responder(latency=0.01)), "DONE")
        plan_path = Path(cfg2.plan_path)
        original = plan_path.read_bytes()
        plan_path.write_bytes(original + b" ")
        self.assertInvalid("PLAN_MISMATCH", B.seal_shard, folder2,
                           self.root / "plan-bad.zip", script_commit=COMMIT)
        plan_path.write_bytes(original)
        self.assertInvalid("SCRIPT_COMMIT", B.seal_shard, folder2,
                           self.root / "commit-bad.zip", script_commit="not-a-commit")
        reader = B.seal_shard(folder2, self.root / "plan-ok.zip", script_commit=COMMIT)
        self.addCleanup(reader.close)
        self.assertEqual(reader.manifest["plan_sha256"], cfg2.plan_sha256)
        # retry_gap target-stage whitelist: a tampered stage list is refused.
        db = L.connect(folder2)
        try:
            with db:
                db.execute("UPDATE sample SET target_stages=? WHERE cohort='retry_gap'",
                           ('["detail"]',))
        finally:
            db.close()
        self.assertInvalid("TARGET_STAGES", B.seal_shard, folder2,
                           self.root / "retry-bad.zip", script_commit=COMMIT,
                           index_path=self.root / "retry-bad.shards.jsonl")

    # ------------------------------------------------------------------
    # 3. High-volume multi-shard streaming with bounded Python memory.
    # ------------------------------------------------------------------
    def test_multi_shard_over_one_gib_streaming_and_bounded_memory(self):
        body_size = 8 * 1024 * 1024
        pad = ("Synthetic details. " * (body_size // 19 + 1))[:body_size]
        per_shard = 50
        cfg = BATCH.BatchConfig.from_dict(config_dict(
            batch_id="b2-big", mode="retry_gap", concurrency=1, max_calls=60,
            window_seconds=7200, reserve_seconds=45,
            review_min_gap_s=0.01, store_min_gap_s=0.01))
        base = time.time() - 600.0
        index_path = self.root / f"{cfg.batch_id}.shards.jsonl"
        seal_peaks, shard_bytes = [], []
        for shard in (1, 2, 3):
            folder = self.root / f"big-src-{shard}"
            L.create(folder, base + shard, 0.0, config=cfg)
            appids = [900000 + shard * 100 + k for k in range(per_shard)]
            db = L.connect(folder)
            try:
                with db:
                    L.add_sample(db, "retry_gap", appids, target_stages=["detail"])
            finally:
                db.close()

            def respond(job, pad=pad):
                assert job["stage"] == "detail"
                return dict(latency=0.0, wire=detail_wire(job["appid"], pad=pad))

            self.assertEqual(simulate(folder, cfg, respond), "DONE")
            target = self.root / f"big-{shard:03d}.zip"
            tracemalloc.start()
            try:
                reader = B.seal_shard(folder, target, script_commit=COMMIT,
                                      shard_id=f"b2-big-s{shard:03d}", shard_index=shard,
                                      shard_total=3)
                _, peak = tracemalloc.get_traced_memory()
            finally:
                tracemalloc.stop()
            self.addCleanup(reader.close)
            seal_peaks.append(peak)
            m = reader.manifest
            self.assertEqual((m["shard_index"], m["shard_total"]), (shard, 3))
            self.assertEqual(len(reader.attempts), per_shard)
            self.assertLessEqual(m["uncompressed_bytes"], B.SHARD_LIMIT)
            self.assertGreater(m["uncompressed_bytes"], 380 * 1024 ** 2)
            shard_bytes.append(m["uncompressed_bytes"])
            # Free the synthetic source ledger as soon as the shard is durable.
            resolved = folder.resolve()
            self.assertTrue(resolved.is_relative_to(self.root.resolve()))
            shutil.rmtree(resolved)
        total = sum(shard_bytes)
        self.assertGreater(total, int(1.1 * 1024 ** 3))  # beyond the old 1 GiB cap
        # Verify every shard through the appended index, measuring Python heap peak.
        tracemalloc.start()
        try:
            shards = B.verify_shards(index_path)
            _, verify_peak = tracemalloc.get_traced_memory()
        finally:
            tracemalloc.stop()
        self.addCleanup(shards.close)
        self.assertEqual(len(shards), 3)
        self.assertEqual([r.shard_index for r in shards.shards], [1, 2, 3])
        self.assertEqual([r.shard_total for r in shards.shards], [3, 3, 3])
        self.assertTrue(all(r.batch_id == cfg.batch_id for r in shards.shards))
        self.assertEqual(sum(r.manifest["uncompressed_bytes"] for r in shards.shards),
                         total)
        for reader in shards.shards:
            attempt = next(a for a in reader.attempts if not a["error"])
            body = reader.body(attempt)
            self.assertEqual(len(body), attempt["bytes"])
            self.assertEqual(P.digest(body), attempt["sha256"])
            self.assertGreater(len(body), body_size)
        limit = 200 * 1024 ** 2
        self.assertLess(max(seal_peaks), limit,
                        msg=f"seal peaks MiB={[round(p / 1024**2, 1) for p in seal_peaks]}")
        self.assertLess(verify_peak, limit,
                        msg=f"verify peak MiB={round(verify_peak / 1024**2, 1)}")
        self.assertGreater(total, verify_peak * 6)
        ShardedArchiveTests.last_readings = dict(
            shards=3, bodies_per_shard=per_shard, body_bytes=body_size,
            total_uncompressed_bytes=total,
            seal_peak_mib=[round(peak / 1024 ** 2, 2) for peak in seal_peaks],
            verify_peak_mib=round(verify_peak / 1024 ** 2, 2))
        # Old reader still refuses v2 formats; the index was appended once per shard.
        entries = [json.loads(line) for line in index_path.read_bytes().splitlines()]
        self.assertEqual([e["shard_index"] for e in entries], [1, 2, 3])
        self.assertEqual([e["uncompressed_bytes"] for e in entries], shard_bytes)
        self.assertInvalid("VERSION", B.read_bundle,
                           self.root / "big-001.zip", entries[0]["sha256"])

    # ------------------------------------------------------------------
    # 3/4. Overflow, write-once, multi-shard tamper codes and legacy v1 rules.
    # ------------------------------------------------------------------
    def test_shard_overflow_limit_and_write_once(self):
        cfg = BATCH.BatchConfig.from_dict(config_dict(
            batch_id="b2-large", mode="retry_gap", concurrency=1, max_calls=10,
            review_min_gap_s=0.01, store_min_gap_s=0.01))
        folder, _ = self.make_ledger(cfg)
        db = L.connect(folder)
        try:
            with db:
                L.add_sample(db, "retry_gap", [7001, 7002, 7003], target_stages=["detail"])
        finally:
            db.close()
        pad = "x" * 300000

        def respond(job):
            return dict(latency=0.01, wire=detail_wire(job["appid"], pad=pad))

        self.assertEqual(simulate(folder, cfg, respond), "DONE")
        # Invalid configured limits are refused; exceeding the limit aborts cleanly.
        for bad in (0, -1, B.HARD_SHARD_LIMIT + 1, "512"):
            with self.subTest(limit=bad):
                self.assertInvalid("SHARD_LIMIT", B.seal_shard, folder,
                                   self.root / f"lim-{bad}.zip", script_commit=COMMIT,
                                   shard_limit=bad)
        tiny = self.root / "tiny"
        self.assertInvalid("SHARD_OVERFLOW", B.seal_shard, folder, tiny / "tiny.zip",
                           script_commit=COMMIT, shard_limit=500 * 1024)
        self.assertFalse((tiny / "tiny.zip").exists())
        self.assertFalse((tiny / "tiny.zip.part").exists())
        self.assertFalse((tiny / "tiny.zip.sha256").exists())
        self.assertFalse((tiny / f"{cfg.batch_id}.shards.jsonl").exists())
        target = self.root / "large.zip"
        reader = B.seal_shard(folder, target, script_commit=COMMIT,
                              shard_limit=2 * 1024 ** 2)
        self.addCleanup(reader.close)
        self.assertGreater(reader.manifest["uncompressed_bytes"], 850 * 1024)
        self.assertLessEqual(reader.manifest["uncompressed_bytes"], 2 * 1024 ** 2)
        self.assertEqual(reader.manifest["shard_id"], cfg.batch_id)
        digest_path = target.with_name(target.name + ".sha256")
        self.assertEqual(digest_path.read_text(encoding="utf-8").split(),
                         [reader.sha256, target.name])
        self.assertTrue(target.exists())
        self.assertInvalid("ALREADY_SEALED", B.seal_shard, folder, target,
                           script_commit=COMMIT)
        self.assertEqual(B.file_sha(target), reader.sha256)
        # A lower configured ceiling rejects on verification too.
        self.assertInvalid("SHARD_OVERFLOW", B.verify_bundle, target, reader.sha256,
                           limit=500 * 1024)
        # Build a three-shard index for tamper checks, then exercise append conflicts.
        cfg3 = BATCH.BatchConfig.from_dict(config_dict(
            batch_id="b2-set", mode="retry_gap", concurrency=1, max_calls=10,
            review_min_gap_s=0.01, store_min_gap_s=0.01))
        set_dir = self.root / "set"
        index_path = set_dir / f"{cfg3.batch_id}.shards.jsonl"
        folders = []
        for shard in (1, 2, 3):
            f, _ = self.make_ledger(cfg3, name=f"set-{shard}", start=time.time() - 300 - shard)
            db = L.connect(f)
            try:
                with db:
                    L.add_sample(db, "retry_gap", [3000 + shard * 10 + k for k in (1, 2)],
                                 target_stages=["html"])
            finally:
                db.close()
            self.assertEqual(simulate(f, cfg3, plain_responder(latency=0.0)), "DONE")
            folders.append(f)
            r = B.seal_shard(f, set_dir / f"set-{shard}.zip", script_commit=COMMIT,
                             shard_id=f"set-s{shard:03d}", shard_index=shard, shard_total=3)
            self.addCleanup(r.close)
        entries = [json.loads(line) for line in index_path.read_bytes().splitlines()]
        self.assertEqual([e["shard_index"] for e in entries], [1, 2, 3])
        # Duplicate shard position / duplicate shard id on append are refused.
        self.assertInvalid("BATCH_CONFLICT", B.seal_shard, folders[0],
                           set_dir / "again.zip", script_commit=COMMIT,
                           shard_id="other-id", shard_index=2, shard_total=3)
        self.assertInvalid("SHARD_CONFLICT", B.seal_shard, folders[0],
                           set_dir / "again.zip", script_commit=COMMIT,
                           shard_id="set-s001", shard_index=3, shard_total=3)
        verified = B.verify_shards(index_path)
        self.addCleanup(verified.close)
        self.assertEqual([r.shard_index for r in verified.shards], [1, 2, 3])
        self.assertEqual(verified.batch_id, cfg3.batch_id)
        self.assertEqual(len(verified.shards), 3)

        # -- tamper cases -----------------------------------------------------
        def set_copy(label):
            dest = self.root / f"copy-{label}"
            dest.mkdir()
            self.copy_file(index_path, dest / index_path.name)
            for path in sorted(set_dir.glob("set-*.zip")):
                self.copy_file(path, dest / path.name)
            return dest

        # Missing shard file.
        case = set_copy("missing-shard")
        (case / "set-2.zip").unlink()
        self.assertInvalid("SHARD_MISSING", B.verify_shards, case / index_path.name)
        # Index missing a shard line.
        case = set_copy("short-index")
        lines = (case / index_path.name).read_bytes().splitlines(keepends=True)
        (case / index_path.name).write_bytes(b"".join(lines[:2]))
        self.assertInvalid("SHARD_MISSING", B.verify_shards, case / index_path.name)
        # Cross-shard duplicate batch_id/shard position with differing content and digest.
        case = set_copy("dup-batch")
        tampered = [dict(e) for e in entries]
        dup = dict(entries[1])
        dup.update(shard_id="set-s099", file=entries[0]["file"], sha256=entries[0]["sha256"],
                   bytes=entries[0]["bytes"])
        tampered.append(dup)
        (case / index_path.name).write_bytes(
            b"".join(P.packed(e) + b"\n" for e in tampered))
        self.assertInvalid("BATCH_CONFLICT", B.verify_shards, case / index_path.name)
        # Entry metadata mismatch with the actual shard manifest.
        shard_one = set_dir / "set-1.zip"
        original = entries[0]
        # One content byte changed inside a member; outer digest no longer matches.
        changed = self.rewrite_zip(shard_one, self.root / "byte-member.zip",
                                   lambda name, data: (data[:-1] + bytes([data[-1] ^ 1]))
                                   if name.startswith("raw/") and data else data)
        self.assertInvalid("ARCHIVE_HASH", B.verify_bundle, changed, original["sha256"])
        # Even with the recomputed outer digest, the member hash mismatch is caught.
        self.assertInvalid("MEMBER_HASH", B.verify_bundle, changed, B.file_sha(changed))
        # A single flipped byte in the zip container fails the detached digest.
        blob = bytearray(shard_one.read_bytes())
        blob[len(blob) // 2] ^= 1
        flipped = self.root / "flipped.zip"
        flipped.write_bytes(bytes(blob))
        self.assertInvalid("ARCHIVE_HASH", B.verify_bundle, flipped, original["sha256"])
        # Missing raw member inside the zip.
        removed = self.rewrite_zip(
            shard_one, self.root / "missing-member.zip",
            lambda name, data: None if name == "raw/000001.body" else data)
        self.assertInvalid("ARCHIVE_LIST", B.verify_bundle, removed, B.file_sha(removed))
        # Manifest count tampered without touching members.
        def bump(name, data):
            if name != "manifest.json":
                return data
            manifest = json.loads(data)
            manifest["uncompressed_bytes"] += 1
            return P.packed(manifest)
        count_bad = self.rewrite_zip(shard_one, self.root / "count-bad.zip", bump)
        self.assertInvalid("UNCOMPRESSED_MISMATCH", B.verify_bundle, count_bad,
                           B.file_sha(count_bad))

    def test_legacy_v1_archive_still_uses_four_digit_rules(self):
        folder = self.root / "legacy-v1"
        now = 1796000000.0
        L.create(folder, now, 60.0)
        with patch.object(L, "SAMPLE", 2):
            db = L.connect(folder)
            try:
                worker = L.worker_start(db, now)
                for _ in range(80):
                    choice = L.pick(db, now)
                    if choice is None:
                        if not db.execute(
                                "SELECT 1 FROM sample WHERE cohort='anchor_end'").fetchone():
                            with db:
                                L.add_sample(db, "anchor_end", [413150])
                            continue
                        break
                    job, delay, gap, pending = choice
                    now += delay + 0.05
                    seq = L.reserve(db, job, worker, now, now - 1796000000.0 + 600, gap,
                                    pending)
                    if job["stage"] == "catalog":
                        wire = (catalog_wire([41, 42, 43, 44, 45, 46])
                                if job["arg"] == "page" else b'{"response":{}}')
                    else:
                        self.assertEqual(job["stage"], "review")
                        wire = review_wire(50)
                    result, body = P.decode(job["stage"], job["appid"], job["arg"], wire,
                                            now + 0.02)
                    ev = L.event(seq, now + 0.02, 200, result=result, wire=wire)
                    L.save(folder, ev, body)
                    L.finish(db, folder, ev)
                    now += 0.05
                L.worker_stop(db, worker, "DONE", now)
            finally:
                db.close()
            target = self.root / "legacy.zip"
            bundle = B.seal(folder, target)
            self.assertEqual(bundle.manifest["format"], B.FORMAT_V1)
            self.assertEqual(B.FORMAT, "steam-local-evidence-1")
            self.assertEqual(bundle.manifest["script_commit"], B.SOURCE_COMMIT)
            reread = B.read_bundle(target, bundle.sha256)
            self.assertEqual(len(reread.attempts), 8)
            self.assertEqual(R.metrics(bundle), R.metrics(reread))
            # v1 rejects a five-digit raw member name even though v2 allows 4..8 digits.
            def rename(name, data):
                if name == "raw/0001.body":
                    return data
                if name == "manifest.json":
                    manifest = json.loads(data)
                    for item in manifest["files"]:
                        if item["file"] == "raw/0001.body":
                            item["file"] = "raw/00001.body"
                    return P.packed(manifest)
                return data
            with zipfile.ZipFile(target) as zin:
                members = {name: zin.read(name) for name in zin.namelist()}
            members["manifest.json"] = rename("manifest.json", members["manifest.json"])
            bad = self.root / "legacy-five-digit.zip"
            with zipfile.ZipFile(bad, "x") as zout:
                for name, data in members.items():
                    zout.writestr("raw/00001.body" if name == "raw/0001.body" else name, data)
            self.assertInvalid("ARCHIVE_PATH", B.read_bundle, bad, B.file_sha(bad))
        # v2 accepts 4..8 digit raw names; the concrete member must still match seq width.
        self.assertTrue(B.RAW_V2_RE.fullmatch("raw/0001.body"))
        self.assertTrue(B.RAW_V2_RE.fullmatch("raw/00999999.body"))
        self.assertFalse(B.RAW_V2_RE.fullmatch("raw/001.body"))
        self.assertFalse(B.RAW_V2_RE.fullmatch("raw/000000001.body"))

    # ------------------------------------------------------------------
    # 5. Legacy metrics byte parity and report budget/seed wiring.
    # ------------------------------------------------------------------
    def test_legacy_metrics_unchanged_and_concurrency_block(self):
        self.assertTrue(OLD_ARCHIVE.is_file(), "signed legacy archive is required")
        bundle = B.load_pinned(OLD_ARCHIVE_SHA)
        metrics = R.metrics(bundle)
        packed = P.packed(metrics)
        self.assertEqual(hashlib.sha256(packed).hexdigest(), OLD_METRICS_SHA)
        if OLD_BENCHMARK.is_file():
            self.assertEqual(packed, OLD_BENCHMARK.read_bytes())
        self.assertEqual(metrics["batch"], "steam-local-20261222")
        self.assertEqual(metrics["used"], 1632)
        self.assertEqual(metrics["remaining"], 368)
        self.assertEqual(metrics["remaining"], 2000 - metrics["used"])
        self.assertNotIn("concurrency", metrics)
        self.assertEqual(R.budget(bundle), (2000, 3600))
        # The new block is available for legacy bundles and reports a serial schedule.
        block = R.concurrency_metrics(bundle)
        self.assertEqual(block["configured_concurrency"], 1)
        self.assertEqual(block["peak_concurrency"], 1)
        self.assertEqual(block["overlap_count"], 0)
        self.assertEqual(block["attempts"], len(bundle.attempts))
        self.assertEqual(block["valid"], metrics["aggregate"]["valid"])
        self.assertEqual(block["rate_limited"],
                         metrics["aggregate"]["rate_limited"])
        self.assertEqual(set(block["lanes"]), {"catalog", "review", "store"})
        self.assertEqual(block["lanes"]["catalog"]["attempts"],
                         metrics["stages"]["catalog"]["attempts"])
        self.assertEqual(block["lanes"]["review"]["valid"],
                         metrics["stages"]["review"]["valid"])
        self.assertEqual(block["error_counts"],
                         {str(k): v for k, v in
                          metrics["aggregate"]["errors"].items()})
        self.assertEqual(block["starts_after_block"], 0)
        # v2 budget and bootstrap seed come from control / manifest, not module globals.
        self.assertIn("seed", bundle.manifest)
        self.assertEqual(metrics["projection"]["bootstrap"]["seed"],
                         bundle.manifest["seed"])


class Stage2OfflinePatchTests(unittest.TestCase):
    """Stage-2 regressions: F3 block event, F4 settlement, F7a handle reuse, F8 plan, F10.3."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(dir=L.BASE / "_scratch")
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)

    def assertInvalid(self, code, func, *args, **kwargs):
        with self.assertRaises(P.Invalid) as caught:
            func(*args, **kwargs)
        self.assertEqual(caught.exception.args[0], code)

    def make_past_ledger(self, base, cfg, start, mono0, window_s, ids):
        """A crashed RUNNING ledger: retry_gap html jobs reserved but never saved."""
        folder, marker = C.batch_paths(cfg)
        self.assertEqual(folder.parent, base.parent.resolve())
        L.create(folder, start, mono0, config=cfg, window_s=window_s)
        L.persist(marker, C._marker_payload(cfg.batch_id, cfg.config_sha256, start, mono0))
        db = L.connect(folder)
        try:
            with db:
                L.add_sample(db, "retry_gap", list(ids), target_stages=["html"])
            worker = L.worker_start(db, start + 1.0)
            for offset, _appid in enumerate(ids):
                now = start + 1.0 + offset * 0.5
                ready, _, pending = L.pick_many(db, now, 1)
                row, gap = ready[0]
                L.reserve(db, row, worker, now, mono0 + 1.0 + offset * 0.5, gap, pending)
        finally:
            db.close()
        return folder, marker, start + window_s  # deadline

    # ------------------------------------------------------------------
    # F3: the shared stop_dispatch event closes the 429/os.fsync race.
    # ------------------------------------------------------------------
    def test_f3_block_event_closes_fsync_dispatch_race(self):
        base = self.root / "steam-synthetic-base"
        with patch.object(L, "AREA", base):
            cfg = BATCH.BatchConfig.from_dict(config_dict(
                batch_id="b2-fsync-race", mode="bench", concurrency=4, max_calls=20,
                review_min_gap_s=0.02, store_min_gap_s=0.02))
            folder, _marker = C.begin_batch(cfg)
            db = L.connect(folder)
            try:
                with db:
                    L.add_sample(db, "update", [1001, 1002])
                    L.add_sample(db, "retry_gap", [2001, 2002, 2003, 2004],
                                 target_stages=["html"])
            finally:
                db.close()

            def respond(job):
                if job["stage"] == "html" and job["appid"] == 2001:
                    return dict(latency=0.0, status=429, retry=5)
                if job["stage"] == "review":
                    return dict(latency=0.4, status=200, wire=review_wire(150))
                if job["stage"] == "detail":
                    return dict(latency=0.4, status=200, wire=detail_wire(job["appid"]))
                return dict(latency=0.4, status=200, wire=html_wire(job["appid"]))

            lock = threading.Lock()
            transport_calls = []  # (stage, arg, appid) recorded at fake-transport entry
            second_entered = threading.Event()

            def transport(job, tls, control):
                with lock:
                    transport_calls.append((job["stage"], job["arg"], job["appid"]))
                if job["stage"] == "html" and job["appid"] == 2001:
                    # The 429 is only stamped once a companion request is already in
                    # flight, like a real overlap; this keeps the overlap deterministic.
                    second_entered.wait(timeout=5.0)
                else:
                    second_entered.set()
                plan = respond(job)
                time.sleep(plan["latency"])
                if plan["status"] != 200:
                    return plan["status"], plan.get("retry"), None
                return 200, None, plan["wire"]

            real_save = L.save

            def slow_save(folder_, ev, body=None, width=4):
                time.sleep(0.08)  # emulates the NTFS fsync window after the 429 is stamped
                return real_save(folder_, ev, body, width=width)

            # The contract is about reservations (``started`` instants), not about when
            # the OS happens to schedule a worker thread. Record every reserve() call.
            real_reserve = L.reserve
            reserved_now = []

            def spy_reserve(db_, job_, worker_, now_, mono_, gap_, pending_):
                reserved_now.append(now_)
                return real_reserve(db_, job_, worker_, now_, mono_, gap_, pending_)

            with patch.object(L, "save", side_effect=slow_save), \
                    patch.object(L, "reserve", side_effect=spy_reserve):
                code = C.run_batch(folder, cfg, transport=transport, hard_timer=False,
                                   verbose=False)
            self.assertEqual(code, 2)
            db = L.connect(folder, readonly=True)
            try:
                self.assertEqual(L.status(db)["state"], "BLOCKED")
                rows = [dict(r) for r in db.execute(
                    """SELECT t.*, j.state AS job_state, j.result AS job_result
                       FROM trace t JOIN jobs j ON j.id=t.job ORDER BY t.seq""")]
            finally:
                db.close()
            blocked = [r for r in rows if r["http"] == 429]
            self.assertEqual(len(blocked), 1)
            block_finished = blocked[0]["finished"]
            # Deterministic F3 contract: no reservation (and hence no ledger row) was made
            # after the block completed, including during the slowed-down fsync window.
            self.assertEqual(len(reserved_now), len(rows))
            self.assertEqual([r["started"] for r in rows], reserved_now)
            self.assertTrue(all(r["started"] <= block_finished for r in rows), rows)
            self.assertTrue(all(t <= block_finished for t in reserved_now), reserved_now)
            self.assertGreaterEqual(len(rows), 2)
            # A worker that reached the transport only after the event was set must skip
            # the external call and settle locally as retryable INTERRUPTED. Threads that
            # entered the transport before the block (normal case) finish normally.
            interrupted = [r for r in rows if r["error"] == "INTERRUPTED"]
            delivered = [r for r in rows if r["error"] != "INTERRUPTED"]
            for row in interrupted:
                self.assertEqual(row["try_no"], 1)
                self.assertIsNone(row["http"])
                self.assertIsNone(row["artifact"])
                self.assertIsNone(row["bytes"])
                self.assertIsNone(row["sha256"])
                self.assertIsNone(row["job_result"])
                self.assertEqual(row["job_state"], "wait")  # try 1: retryable locally
                self.assertGreaterEqual(row["finished"], row["started"])
            key = lambda r: (r["stage"], r["arg"], r["appid"])  # noqa: E731
            self.assertEqual(Counter(map(key, delivered)), Counter(transport_calls))
            self.assertEqual(len(transport_calls) + len(interrupted), len(rows))
            target = self.root / "fsync-race.zip"
            reader = B.seal_shard(folder, target, script_commit=COMMIT)
            self.addCleanup(reader.close)
            self.assertEqual(reader.control["status"], "BLOCKED")
            verified = B.verify_bundle(target, reader.sha256)
            self.addCleanup(verified.close)
            self.assertEqual(verified.sha256, reader.sha256)
            self.assertEqual(R.concurrency_metrics(verified)["starts_after_block"], 0)
            # No local settlement pretends to have a response or a redirect target.
            for path in (folder / "events").iterdir():
                self.assertNotIn("location", path.read_text(encoding="utf-8").lower())

    def test_f3_pre_settled_interrupted_skips_transport_and_seals(self):
        # Part A: a worker reaching attempt() after stop is set never calls the transport.
        job = dict(id=1, cohort="bench_c1", appid=4242, stage="html", arg="english")
        stop = threading.Event()
        stop.set()
        calls = []

        def forbidden(*_args):
            calls.append(1)
            raise AssertionError("transport must not be called after stop is set")

        ev, body = C.attempt(job, 7, None, None, forbidden, stop=stop)
        self.assertEqual(calls, [])
        self.assertIsNone(body)
        self.assertEqual(set(ev), {"seq", "finished", "http", "error", "retry_after",
                                   "wire_bytes", "wire_sha", "artifact", "bytes", "sha256",
                                   "result"})
        self.assertEqual((ev["seq"], ev["error"], ev["http"], ev["result"], ev["artifact"]),
                         (7, "INTERRUPTED", None, None, None))
        self.assertNotIn("location", P.packed(ev).decode().lower())
        # A clear event reaches the transport; a block response sets the event.
        open_stop = threading.Event()
        ev_ok, body_ok = C.attempt(job, 8, None, None,
                                   lambda *_: (200, None, html_wire(4242)), stop=open_stop)
        self.assertEqual((calls, ev_ok["error"], open_stop.is_set()), ([], None, False))
        self.assertTrue(body_ok)
        blocking = threading.Event()
        ev_429, _ = C.attempt(job, 9, None, None, lambda *_: (429, 5, None), stop=blocking)
        self.assertTrue(blocking.is_set())
        self.assertEqual((ev_429["http"], ev_429["error"]), (429, "HTTP_429"))

        # Part B: such a local INTERRUPTED settlement is a valid retryable record that
        # seals and verifies like the crash-recovery settlement.
        cfg = BATCH.BatchConfig.from_dict(config_dict(
            batch_id="b2-local-interrupted", mode="bench", concurrency=1, max_calls=5,
            review_min_gap_s=0.02, store_min_gap_s=0.02))
        folder = self.root / "local-interrupted-ledger"
        start = time.time() - 1000.0
        L.create(folder, start, time.monotonic() - 1000.0, config=cfg)
        db = L.connect(folder)
        try:
            with db:
                L.add_sample(db, "retry_gap", [2401], target_stages=["html"])
            worker = L.worker_start(db, start + 1.0)
            now = time.time()
            ready, _, pending = L.pick_many(db, now, 1)
            row, gap = ready[0]
            self.assertEqual((row["stage"], row["appid"]), ("html", 2401))
            seq = L.reserve(db, row, worker, now, time.monotonic(), gap, pending)
            stop2 = threading.Event()
            stop2.set()
            ev2, body2 = C.attempt(dict(row), seq, None, L.head(db), forbidden, stop=stop2)
            self.assertEqual((ev2["seq"], ev2["error"], ev2["http"], ev2["result"]),
                             (seq, "INTERRUPTED", None, None))
            self.assertIsNone(body2)
            self.assertEqual(calls, [])
            self.assertGreaterEqual(ev2["finished"], now)
            L.save(folder, ev2, body2, width=L.head(db)["seq_width"])
            L.finish(db, folder, ev2)
            probe = [dict(r) for r in db.execute("SELECT * FROM trace")]
            self.assertEqual((probe[0]["try_no"], probe[0]["error"], probe[0]["http"],
                              probe[0]["artifact"]), (1, "INTERRUPTED", None, None))
            job_row = dict(db.execute("SELECT state,due FROM jobs").fetchone())
            self.assertEqual(job_row["state"], "wait")
            self.assertAlmostEqual(job_row["due"], ev2["finished"] + 30.0, places=6)
            self.assertEqual(L.status(db)["pending"], 1)
            L.worker_stop(db, worker, "TIME", time.time())
        finally:
            db.close()
        target = self.root / "local-interrupted.zip"
        reader = B.seal_shard(folder, target, script_commit=COMMIT)
        self.addCleanup(reader.close)
        self.assertEqual(reader.control["status"], "TIME")
        self.assertEqual((reader.attempts[0]["error"], reader.attempts[0]["try_no"],
                          reader.attempts[0]["http"]), ("INTERRUPTED", 1, None))
        verified = B.verify_bundle(target, reader.sha256)
        self.addCleanup(verified.close)
        self.assertEqual(verified.sha256, reader.sha256)

    # ------------------------------------------------------------------
    # F4: clamped INTERRUPTED settlement and strictly offline close-abandoned.
    # ------------------------------------------------------------------
    def test_f4_resume_past_deadline_clamps_interrupted_and_seals(self):
        base = self.root / "steam-synthetic-base"
        with patch.object(L, "AREA", base):
            cfg = BATCH.BatchConfig.from_dict(config_dict(
                batch_id="b4-resume-clamp", mode="retry_gap", concurrency=1, max_calls=5,
                window_seconds=300, reserve_seconds=45,
                review_min_gap_s=0.02, store_min_gap_s=0.02))
            now = time.time()
            start = now - 400.0
            mono0 = time.monotonic() - 400.0
            folder, _marker, deadline = self.make_past_ledger(base, cfg, start, mono0, 300,
                                                               [501])
            self.assertLess(deadline, now)  # deadline already passed, grant window still open
            code = C.run_batch(folder, cfg, transport=lambda *a: (_ for _ in ()).throw(
                AssertionError("no network while resuming a closed window")),
                hard_timer=False, verbose=False)
            self.assertEqual(code, 0)
            db = L.connect(folder, readonly=True)
            try:
                summary = L.status(db)
                rows = [dict(r) for r in db.execute("SELECT * FROM trace")]
                self.assertEqual(summary["state"], "TIME")
                self.assertEqual(len(rows), 1)
                self.assertEqual(rows[0]["error"], "INTERRUPTED")
                self.assertLessEqual(rows[0]["finished"], deadline)
                self.assertGreaterEqual(rows[0]["finished"], rows[0]["started"])
                self.assertAlmostEqual(rows[0]["finished"], deadline, places=6)
                self.assertEqual(db.execute("SELECT state FROM jobs").fetchone()[0], "wait")
            finally:
                db.close()
            target = self.root / "resume-clamp.zip"
            reader = B.seal_shard(folder, target, script_commit=COMMIT)
            self.addCleanup(reader.close)
            self.assertEqual(reader.control["status"], "TIME")
            verified = B.verify_bundle(target, reader.sha256)
            self.addCleanup(verified.close)
            self.assertEqual(verified.attempts[0]["error"], "INTERRUPTED")

    def test_f4_close_abandoned_settles_after_deadline_and_grant_window(self):
        base = self.root / "steam-synthetic-base"
        now = time.time()
        with patch.object(L, "AREA", base):
            cfg = BATCH.BatchConfig.from_dict(config_dict(
                batch_id="b4-abandoned", mode="retry_gap", concurrency=2, max_calls=10,
                window_seconds=300, reserve_seconds=45,
                valid_from_utc=P.iso(now - 1000.0), valid_until_utc=P.iso(now - 400.0),
                review_min_gap_s=0.02, store_min_gap_s=0.02))
            start = now - 1000.0
            folder, _marker, deadline = self.make_past_ledger(base, cfg, start, 0.0, 300,
                                                               [601, 602])
            self.assertLess(deadline, now)
            self.assertLess(cfg.valid_until_epoch, now)
            # No grant window remains: the ordinary resume path would refuse GRANT_WINDOW.
            self.assertInvalid("GRANT_WINDOW", cfg.check_window, now)
            db = L.connect(folder, readonly=True)
            try:
                self.assertEqual(L.head(db)["status"], "RUNNING")
                self.assertEqual(db.execute("SELECT count(*) FROM attempts WHERE finished IS NULL"
                                            ).fetchone()[0], 2)
            finally:
                db.close()
            proc = subprocess.run(
                [sys.executable, "-I", "-B", "-X", "utf8", str(ROOT / "steam" / "verify.py"),
                 "close-abandoned", "--ledger", str(folder)],
                cwd=ROOT, capture_output=True, text=True, encoding="utf-8")
            self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
            result = json.loads(proc.stdout)
            self.assertEqual((result["status"], result["changed"], result["attempts"]),
                             ("TIME", True, 2))
            self.assertEqual(result["script_commit"], V.worktree_head())
            again = subprocess.run(
                [sys.executable, "-I", "-B", "-X", "utf8", str(ROOT / "steam" / "verify.py"),
                 "close-abandoned", "--ledger", str(folder)],
                cwd=ROOT, capture_output=True, text=True, encoding="utf-8")
            self.assertEqual(again.returncode, 0, again.stdout + again.stderr)
            self.assertEqual(json.loads(again.stdout)["changed"], False)
            target = self.root / "abandoned.zip"
            reader = B.seal_shard(folder, target, script_commit=COMMIT)
            self.addCleanup(reader.close)
            self.assertEqual(reader.control["status"], "TIME")
            verified = B.verify_bundle(target, reader.sha256)
            self.addCleanup(verified.close)
            self.assertEqual(len(verified.attempts), 2)
            for row in verified.attempts:
                self.assertEqual(row["error"], "INTERRUPTED")
                self.assertLessEqual(row["finished"], deadline)
                self.assertGreaterEqual(row["finished"], row["started"])

    # ------------------------------------------------------------------
    # D2: backward-compatible verification of legacy v2 wait item anomalies.
    # ------------------------------------------------------------------
    def test_d2_legacy_wait_item_anomaly_archive_still_verifies(self):
        cfg = BATCH.BatchConfig.from_dict(config_dict(
            batch_id="b5-legacy-wait", mode="bench", concurrency=1, max_calls=3,
            review_min_gap_s=0.02, store_min_gap_s=0.02))
        folder = self.root / "legacy-wait-ledger"
        L.create(folder, time.time() - 1000.0, 0.0, config=cfg)
        db = L.connect(folder)
        try:
            with db:
                L.add_sample(db, "retry_gap", [7001, 7002, 7003], target_stages=["html"])
        finally:
            db.close()
        self.assertEqual(simulate(folder, cfg, lambda job: dict(latency=0.0, status=302)),
                         "COUNT")
        # Rewrite the ledger into the historical steam-batch-evidence-2 shape that B6-C
        # and B5 c2/c4 sealed: try_no=1 HTTP_302 jobs parked in wait with pending count.
        db = L.connect(folder)
        try:
            with db:
                db.execute("""UPDATE jobs SET state='wait',
                              due=(SELECT finished+30 FROM attempts WHERE attempts.job=jobs.id)
                              WHERE stage='html'""")
                db.execute("""UPDATE control SET pending=(SELECT count(*) FROM jobs
                              WHERE state IN ('queued','wait')) WHERE singleton=1""")
            self.assertEqual([r[0] for r in db.execute("SELECT state FROM jobs")], ["wait"] * 3)
            self.assertEqual(L.status(db)["pending"], 3)
            self.assertEqual(L.halt_reason(db), None)
        finally:
            db.close()
        target = self.root / "legacy-wait.zip"
        reader = B.seal_shard(folder, target, script_commit=COMMIT)
        self.addCleanup(reader.close)
        self.assertEqual(reader.control["status"], "COUNT")
        self.assertEqual([(a["try_no"], a["http"], a["error"]) for a in reader.attempts],
                         [(1, 302, "HTTP_302")] * 3)
        self.assertEqual([j["state"] for j in reader.jobs], ["wait"] * 3)
        verified = B.verify_bundle(target, reader.sha256)
        self.addCleanup(verified.close)
        m = R.concurrency_metrics(verified)
        self.assertEqual((m["executed_jobs"], m["residual_system_jobs"]), (3, 0))
        self.assertEqual((m["html_attempts"], m["html_302"]), (3, 3))
        self.assertAlmostEqual(m["html_302_ratio"], 1.0, places=6)
        self.assertAlmostEqual(m["store_item_failure_ratio"], 1.0, places=6)
        # Consistency checks are kept: a DONE ledger may not keep wait jobs, and pending
        # must still match queued+wait exactly.
        done_copy = self.root / "legacy-wait-done"
        shutil.copytree(folder, done_copy)
        db = L.connect(done_copy)
        try:
            with db:
                db.execute("UPDATE control SET status='DONE' WHERE singleton=1")
        finally:
            db.close()
        self.assertInvalid("EARLY_DONE", B.seal_shard, done_copy,
                           self.root / "legacy-wait-done.zip", script_commit=COMMIT,
                           index_path=self.root / "legacy-wait-done.jsonl")
        pending_copy = self.root / "legacy-wait-pending"
        shutil.copytree(folder, pending_copy)
        db = L.connect(pending_copy)
        try:
            with db:
                db.execute("UPDATE control SET pending=pending+1 WHERE singleton=1")
        finally:
            db.close()
        self.assertInvalid("PENDING_COUNT", B.seal_shard, pending_copy,
                           self.root / "legacy-wait-pending.zip", script_commit=COMMIT,
                           index_path=self.root / "legacy-wait-pending.jsonl")

    # ------------------------------------------------------------------
    # D3: close-abandoned keeps a landed block and settles inside the window.
    # ------------------------------------------------------------------
    def test_d3_close_abandoned_keeps_persisted_429_block(self):
        cfg = BATCH.BatchConfig.from_dict(config_dict(
            batch_id="b4-blocked-abandon", mode="bench", concurrency=2, max_calls=10,
            review_min_gap_s=0.02, store_min_gap_s=0.02))
        folder = self.root / "b4-blocked-ledger"
        start = time.time() - 50.0
        mono0 = time.monotonic() - 50.0
        L.create(folder, start, mono0, config=cfg)
        db = L.connect(folder)
        try:
            with db:
                L.add_sample(db, "retry_gap", [5901, 5902], target_stages=["html"])
            worker = L.worker_start(db, start + 1.0)
            ready, _, pending = L.pick_many(db, start + 1.0, 1)
            row, gap = ready[0]
            seq1 = L.reserve(db, row, worker, start + 1.0, mono0 + 1.0, gap, pending)
            ready, _, pending = L.pick_many(db, start + 1.02, 1)
            row2, gap = ready[0]
            seq2 = L.reserve(db, row2, worker, start + 1.02, mono0 + 1.02, gap, pending)
            self.assertEqual((seq1, seq2), (1, 2))
            # The 429 event landed on disk, then the process died before finish()/fsync
            # of the ledger; the second attempt never wrote its event file.
            L.save(folder, L.event(seq1, start + 1.05, 429, "HTTP_429", 5), None,
                   width=L.head(db)["seq_width"])
        finally:
            db.close()
        deadline = start + cfg.window_seconds
        proc = subprocess.run(
            [sys.executable, "-I", "-B", "-X", "utf8", str(ROOT / "steam" / "verify.py"),
             "close-abandoned", "--ledger", str(folder)],
            cwd=ROOT, capture_output=True, text=True, encoding="utf-8")
        self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
        result = json.loads(proc.stdout)
        self.assertEqual((result["status"], result["changed"], result["attempts"]),
                         ("BLOCKED", True, 2))
        self.assertLessEqual(result["settled"], deadline + 1e-6)
        self.assertGreaterEqual(result["settled"], start + 1.05)
        target = self.root / "b4-blocked-abandon.zip"
        reader = B.seal_shard(folder, target, script_commit=COMMIT)
        self.addCleanup(reader.close)
        self.assertEqual(reader.control["status"], "BLOCKED")
        self.assertEqual([(a["try_no"], a["http"], a["error"]) for a in reader.attempts],
                         [(1, 429, "HTTP_429"), (1, None, "INTERRUPTED")])
        self.assertTrue(all(a["started"] <= reader.attempts[0]["finished"]
                            for a in reader.attempts))
        self.assertEqual(reader.control["pending"],
                         sum(1 for j in reader.jobs if j["state"] in ("queued", "wait")))
        verified = B.verify_bundle(target, reader.sha256)
        self.addCleanup(verified.close)
        self.assertEqual(R.concurrency_metrics(verified)["starts_after_block"], 0)
        # A ledger without any landed block still closes as TIME.
        clean_cfg = BATCH.BatchConfig.from_dict(config_dict(
            batch_id="b4-clean-abandon", mode="bench", concurrency=1, max_calls=5,
            review_min_gap_s=0.02, store_min_gap_s=0.02))
        clean = self.root / "b4-clean-ledger"
        L.create(clean, start, mono0, config=clean_cfg)
        db = L.connect(clean)
        try:
            with db:
                L.add_sample(db, "retry_gap", [5903], target_stages=["html"])
            L.worker_start(db, start + 1.0)
            ready, _, pending = L.pick_many(db, start + 1.0, 1)
            L.reserve(db, ready[0][0], 1, start + 1.0, mono0 + 1.0, ready[0][1], pending)
        finally:
            db.close()
        again = V._close_abandoned(clean, COMMIT)
        self.assertEqual(again["status"], "TIME")

    def test_d3_late_close_abandoned_stays_before_next_shard(self):
        base = self.root / "steam-synthetic-base"
        with patch.object(L, "AREA", base):
            cfg = BATCH.BatchConfig.from_dict(config_dict(
                batch_id="b4-late-abandoned", mode="retry_gap", concurrency=2, max_calls=10,
                window_seconds=300, reserve_seconds=45,
                review_min_gap_s=0.02, store_min_gap_s=0.02))
            now = time.time()
            start = now - 1000.0
            mono0 = time.monotonic() - 1000.0
            folder, _marker, deadline = self.make_past_ledger(base, cfg, start, mono0, 300,
                                                               [601])
            self.assertLess(deadline, now)
        # A later shard was already sealed and started at deadline + 10 s, still before the
        # real wall clock at which the abandoned ledger is settled offline.
        b2_start = deadline + 10.0
        b2_cfg = BATCH.BatchConfig.from_dict(config_dict(
            batch_id="b4-late-next", mode="bench", concurrency=1, max_calls=5,
            window_seconds=300, reserve_seconds=45, review_min_gap_s=0.02,
            store_min_gap_s=0.02))
        b2_folder = self.root / "b4-late-next-ledger"
        L.create(b2_folder, b2_start, 0.0, config=b2_cfg)
        db = L.connect(b2_folder)
        try:
            with db:
                L.add_sample(db, "bench_c1", [7101])
        finally:
            db.close()
        self.assertEqual(simulate(b2_folder, b2_cfg,
                                  lambda job: dict(latency=0.0, wire=review_wire(50))), "DONE")
        b2_target = self.root / "b4-late-next.zip"
        b2_reader = B.seal_shard(b2_folder, b2_target, script_commit=COMMIT)
        self.addCleanup(b2_reader.close)
        self.assertGreater(b2_reader.control["started"], deadline)
        self.assertLess(b2_reader.control["started"], time.time())
        proc = subprocess.run(
            [sys.executable, "-I", "-B", "-X", "utf8", str(ROOT / "steam" / "verify.py"),
             "close-abandoned", "--ledger", str(folder)],
            cwd=ROOT, capture_output=True, text=True, encoding="utf-8")
        self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
        result = json.loads(proc.stdout)
        self.assertEqual(result["status"], "TIME")
        self.assertAlmostEqual(result["settled"], deadline, places=6)
        self.assertEqual(result["stopped"], P.iso(deadline))
        target = self.root / "b4-late-abandoned.zip"
        reader = B.seal_shard(folder, target, script_commit=COMMIT)
        self.addCleanup(reader.close)
        self.assertEqual(reader.control["status"], "TIME")
        self.assertAlmostEqual(reader.control["stopped"], deadline, places=6)
        self.assertGreaterEqual(reader.control["stopped"], reader.attempts[0]["finished"])
        self.assertLessEqual(reader.control["stopped"], b2_reader.control["started"])
        # The late offline closure no longer blocks the ordered series build/audit.
        series_target = self.root / "b4-late-series"
        checksum = E.build_series([reader, b2_reader], series_target, COMMIT)
        manifest = E.audit_series(series_target, [reader, b2_reader], checksum)
        self.assertEqual(manifest["schema"], "rv-steam-local-3")
        periods = [b["period"] for b in manifest["included_batches"]]
        self.assertEqual(periods[0][1], P.iso(deadline))
        self.assertLessEqual(periods[0][1], periods[1][0])
        # Time accounting uses the ledger window, not the hours-late wall clock.
        m = R.concurrency_metrics(reader)
        self.assertAlmostEqual(m["batch_seconds"], 300.0, places=6)
        self.assertLess(m["active_seconds"], 300.0)

    # ------------------------------------------------------------------
    # F7a: BundleReader lazily opens and reuses one read-only ZipFile.
    # ------------------------------------------------------------------
    def test_f7a_bundle_reader_reuses_one_zip_handle(self):
        cfg = BATCH.BatchConfig.from_dict(config_dict(
            batch_id="b2-reuse", mode="bench", concurrency=1, max_calls=10,
            review_min_gap_s=0.02, store_min_gap_s=0.02))
        folder = self.root / "reuse-ledger"
        L.create(folder, time.time() - 1000.0, 0.0, config=cfg)
        db = L.connect(folder)
        try:
            with db:
                L.add_sample(db, "update", [1001])
        finally:
            db.close()
        self.assertEqual(simulate(folder, cfg, plain_responder(latency=0.005)), "DONE")
        target = self.root / "reuse.zip"
        sealed = B.seal_shard(folder, target, script_commit=COMMIT)
        sealed_sha = sealed.sha256
        sealed.close()
        reader = B.verify_bundle(target, sealed_sha)
        self.addCleanup(reader.close)
        self.assertIsNone(reader._zip)  # lazy: nothing open until the first member read
        with patch.object(B.zipfile, "ZipFile", wraps=zipfile.ZipFile) as factory:
            good = [a for a in reader.attempts if not a["error"]]
            self.assertGreaterEqual(len(good), 3)
            for attempt in good:
                reader.body(attempt)
            for name, data in reader.iter_bodies():
                self.assertEqual(P.digest(data), reader.records[name]["sha256"])
            with reader.open_body(good[0]["artifact"]) as stream:
                self.assertEqual(len(stream.read()), good[0]["bytes"])
            self.assertEqual(factory.call_count, 1)  # one handle for every read above
            reader.close()
            self.assertIsNone(reader._zip)
            self.assertEqual(len(reader.body(good[0])), good[0]["bytes"])
            self.assertEqual(factory.call_count, 2)  # released, then lazily reopened

    # ------------------------------------------------------------------
    # F8: plan.json <-> sample equivalence and the embedded plan copy.
    # ------------------------------------------------------------------
    def retamper(self, src, dst, edits):
        with zipfile.ZipFile(src, "r") as zin:
            members = {name: zin.read(name) for name in zin.namelist()}
        for name, editor in edits.items():
            members[name] = editor(members[name])
        doc = json.loads(members["manifest.json"])
        for item in doc["files"]:
            if item["file"] in edits:
                data = members[item["file"]]
                item["bytes"] = len(data)
                item["sha256"] = P.digest(data)
        doc["uncompressed_bytes"] = sum(item["bytes"] for item in doc["files"])
        members["manifest.json"] = P.packed(doc)
        with zipfile.ZipFile(dst, "x") as zout:
            for name, data in members.items():
                zout.writestr(name, data)
        return dst

    def edit_jsonl(self, data, change):
        rows = [P.parse_json(line) for line in data.splitlines()]
        change(rows)
        return b"\n".join(P.packed(row) for row in rows) + b"\n"

    def test_f8_plan_equivalence_and_embedded_plan_copy(self):
        base = self.root / "steam-synthetic-base"
        with patch.object(L, "AREA", base):
            # (a) seal uses the embedded ledger plan.json even after cfg.plan_path is gone.
            plan = PLAN.plan_full_shards([1001, 1002], 2, batch_prefix="f8s")[0]
            plan_path = plan.write(self.root / "f8s-plan.json")
            cfg = BATCH.BatchConfig.from_dict(config_dict(
                batch_id=plan.batch_id, mode="shard", concurrency=1, max_calls=10,
                review_min_gap_s=0.02, store_min_gap_s=0.02,
                plan_path=str(plan_path), plan_sha256=plan.sha256))
            folder, _marker = C.begin_batch(cfg, require_plan=True)
            self.assertTrue((folder / "plan.json").is_file())
            transport = lambda job, tls, control: (
                200, None, review_wire(50))  # noqa: E731
            code = C.run_batch(folder, cfg, transport=transport, hard_timer=False,
                               verbose=False)
            self.assertEqual(code, 0)
            plan_path.unlink()
            self.assertFalse(plan_path.exists())
            reader = B.seal_shard(folder, self.root / "f8-embedded.zip",
                                  script_commit=COMMIT)
            self.addCleanup(reader.close)
            self.assertEqual(reader.manifest["plan_sha256"], plan.sha256)
            self.assertEqual(reader.records["plan.json"]["sha256"], plan.sha256)
            verified = B.verify_bundle(self.root / "f8-embedded.zip", reader.sha256)
            self.addCleanup(verified.close)

            # (b) a plan-1 retry_gap ledger with one unstarted job for tamper fixtures.
            item = dict(cohort="retry_gap", force_full=0, target_stages=["html"])
            document = dict(
                schema=PLAN.PLAN_SCHEMA, kind="retry_gap", batch_id="f8gap",
                mode="retry_gap", counts={"retry_gap": 2},
                overlaps=[dict(appid=8101, also_in=[]), dict(appid=8102, also_in=[])],
                items=[dict(ordinal=1, appid=8101, **item),
                       dict(ordinal=2, appid=8102, **item)])
            data = P.packed(document)
            gap_path = self.root / "f8gap.json"
            gap_path.write_bytes(data)
            cfg2 = BATCH.BatchConfig.from_dict(config_dict(
                batch_id="f8gap", mode="retry_gap", concurrency=1, max_calls=1,
                review_min_gap_s=0.02, store_min_gap_s=0.02,
                plan_path=str(gap_path), plan_sha256=P.digest(data)))
            folder2, _ = C.begin_batch(cfg2, require_plan=True)
            gap_transport = lambda job, tls, control: (  # noqa: E731
                200, None, html_wire(job["appid"]))
            code2 = C.run_batch(folder2, cfg2, transport=gap_transport, hard_timer=False,
                                verbose=False)
            self.assertEqual(code2, 0)
            probe = L.connect(folder2, readonly=True)
            try:
                self.assertEqual(L.status(probe)["state"], "COUNT")
            finally:
                probe.close()
            good_zip = self.root / "f8gap.zip"
            sealed = B.seal_shard(folder2, good_zip, script_commit=COMMIT)
            good_sha = sealed.sha256
            sealed.close()
            checked = B.verify_bundle(good_zip, good_sha)
            self.addCleanup(checked.close)
            self.assertEqual([a["appid"] for a in checked.attempts], [8101])
            self.assertEqual(checked.jobs[1]["state"], "queued")

            def swap_appid(rows):
                for row in rows:
                    if row["appid"] == 8102:
                        row["appid"] = 8199

            def swap_tokens(rows):
                for row in rows:
                    if row["appid"] == 8102 and "target_stages" in row:
                        row["target_stages"] = '["detail"]'

            def swap_stage(rows):
                for row in rows:
                    if row["appid"] == 8102:
                        row["stage"] = "detail"

            bad_appid = self.retamper(good_zip, self.root / "f8-bad-appid.zip", {
                "index/sample.jsonl": lambda d: self.edit_jsonl(d, swap_appid),
                "index/jobs.jsonl": lambda d: self.edit_jsonl(d, swap_appid)})
            self.assertInvalid("PLAN_MISMATCH", B.verify_bundle, bad_appid)
            bad_stages = self.retamper(good_zip, self.root / "f8-bad-stages.zip", {
                "index/sample.jsonl": lambda d: self.edit_jsonl(d, swap_tokens),
                "index/jobs.jsonl": lambda d: self.edit_jsonl(d, swap_stage)})
            self.assertInvalid("PLAN_MISMATCH", B.verify_bundle, bad_stages)
            # verify.py plan --plan now runs the full structural validator.
            self.assertInvalid("PLAN_ITEM", V._inspect_plan,
                               self._broken_plan(document))
            array_path = self.root / "array-plan.json"
            array_path.write_bytes(b"[1,2,3]")
            self.assertInvalid("PLAN_SCHEMA", V._inspect_plan, array_path)
            self.assertEqual(V._inspect_plan(gap_path)["count"], 2)

    def _broken_plan(self, document):
        broken = json.loads(json.dumps(document))
        del broken["items"][1]["appid"]
        path = self.root / "broken-plan.json"
        path.write_bytes(P.packed(broken))
        return path

    # ------------------------------------------------------------------
    # F10.3: paused multi-worker intervals are excluded from batch/span rates.
    # ------------------------------------------------------------------
    def test_f10_3_concurrency_metrics_exclude_worker_pauses_and_split_items(self):
        def row(seq, stage, started, finished, error=None, http=200, gap=0.1):
            return dict(seq=seq, job=seq, stage=stage, arg="english", appid=9000 + seq,
                        started=started, finished=finished, error=error, http=http, gap=gap,
                        bytes=None)
        workers = [dict(id=1, started=0.0, ended=10.0, outcome="PAUSE_TEST"),
                   dict(id=2, started=15.0, ended=25.0, outcome="DONE")]
        rows = [row(1, "review", 1.0, 4.0), row(2, "html", 2.0, 5.0),
                row(3, "review", 16.0, 20.0), row(4, "html", 21.0, 21.5, "HTTP_302", 302),
                row(5, "review", 22.0, 22.5, "HTTP_503", 503)]
        jobs = [dict(id=n, state=("failed" if n in (4, 5) else "ok")) for n in range(1, 6)]
        bundle = SimpleNamespace(control=dict(started=0.0, stopped=25.0, concurrency=2),
                                 attempts=rows, workers=workers, jobs=jobs)
        m = R.concurrency_metrics(bundle)
        self.assertAlmostEqual(m["pause_seconds"], 5.0, places=6)
        # batch window 25 s minus the 5 s gap between worker 1 and worker 2.
        self.assertAlmostEqual(m["batch_seconds"], 20.0, places=6)
        # span 1.0 .. 22.5 = 21.5 s minus the same 5.0 s pause inside it.
        self.assertAlmostEqual(m["span_seconds"], 16.5, places=6)
        self.assertAlmostEqual(m["active_seconds"], 9.0, places=6)  # [1,5]+[16,20]+.5+.5
        self.assertAlmostEqual(m["overlap_seconds"], 2.0, places=6)
        self.assertEqual(m["overlap_count"], 1)
        self.assertAlmostEqual(m["valid_per_min"], 3 * 60 / 16.5, places=6)
        self.assertAlmostEqual(m["batch_valid_per_min"], 3 * 60 / 20.0, places=6)
        self.assertAlmostEqual(m["lanes"]["review"]["span_seconds"], 16.5, places=6)
        self.assertAlmostEqual(m["lanes"]["store"]["span_seconds"], 14.5, places=6)
        self.assertAlmostEqual(m["lanes"]["review"]["batch_valid_per_min"], 2 * 60 / 20.0,
                               places=6)
        # F6 split: the 302 is an item anomaly, the 503 a system failure.
        self.assertEqual((m["valid"], m["failed"], m["item_failed"], m["system_failed"]),
                         (3, 2, 1, 1))
        self.assertEqual(m["item_error_counts"], {"HTTP_302": 1})
        self.assertAlmostEqual(m["item_failure_ratio"], 0.2, places=6)
        self.assertEqual(m["error_counts"], {"HTTP_302": 1, "HTTP_503": 1})
        # D4 read-only gate keys on the same fixture: 5 executed jobs, one residual system
        # failure (HTTP_503), one of two html attempts is HTTP_302, one item failure in 2
        # store-lane attempts.
        self.assertEqual((m["executed_jobs"], m["residual_system_jobs"],
                          m["html_attempts"], m["html_302"]), (5, 1, 2, 1))
        self.assertAlmostEqual(m["residual_system_ratio"], 1 / 5, places=6)
        self.assertAlmostEqual(m["html_302_ratio"], 0.5, places=6)
        self.assertAlmostEqual(m["store_item_failure_ratio"], 0.5, places=6)

    def test_d4_gate_metrics_job_level_residual_and_html_ratio(self):
        def row(seq, job, stage, error=None, http=200, try_no=1, start=0.0):
            return dict(seq=seq, job=job, stage=stage, arg="english", appid=9300 + job,
                        started=start + seq, finished=start + seq + 0.5, error=error,
                        http=http, gap=0.1, bytes=None, try_no=try_no)
        jobs = [dict(id=1, state="queued"), dict(id=2, state="ok"), dict(id=3, state="failed"),
                dict(id=4, state="wait"), dict(id=5, state="failed"), dict(id=6, state="wait"),
                dict(id=7, state="failed"), dict(id=8, state="ok")]
        rows = [
            row(1, 2, "html", "HTTP_503", 503, 1), row(2, 2, "html", None, 200, 2),
            row(3, 3, "detail", "DETAIL_UNAVAILABLE", 200, 1),
            row(4, 4, "html", "HTTP_302", 302, 1),
            row(5, 5, "detail", "TIMEOUT", None, 1),
            row(6, 6, "review", "INTERRUPTED", None, 1),
            row(7, 7, "review", "HTTP_503", 503, 1), row(8, 7, "review", "HTTP_503", 503, 2),
            row(9, 8, "review", None, 200, 1),
        ]
        bundle = SimpleNamespace(
            control=dict(started=0.0, stopped=30.0, concurrency=4), attempts=rows,
            workers=[dict(id=1, started=0.0, ended=30.0, outcome="DONE")], jobs=jobs)
        m = R.concurrency_metrics(bundle)
        # executed = state != queued: jobs 2..8 = 7. Residual system = failed/wait whose last
        # attempt is not an item anomaly: job 5 TIMEOUT, job 6 unrecovered INTERRUPTED, job 7
        # HTTP_503. Recovered retry-ok job 2, item anomalies jobs 3/4 and ok job 8 do not count.
        self.assertEqual(m["executed_jobs"], 7)
        self.assertEqual(m["residual_system_jobs"], 3)
        self.assertAlmostEqual(m["residual_system_ratio"], 3 / 7, places=6)
        # html attempts: seq 1, 2, 4; only seq 4 is HTTP_302.
        self.assertEqual((m["html_attempts"], m["html_302"]), (3, 1))
        self.assertAlmostEqual(m["html_302_ratio"], 1 / 3, places=6)
        # store lane = detail + html = seq 1,2,3,4,5 (5 attempts); item_failed = jobs 3 and 4 = 2.
        self.assertEqual(m["lanes"]["store"]["attempts"], 5)
        self.assertEqual(m["item_failed"], 2)
        self.assertAlmostEqual(m["store_item_failure_ratio"], 2 / 5, places=6)
        # Existing keys keep their meaning alongside the additions.
        self.assertEqual((m["attempts"], m["valid"], m["failed"], m["system_failed"]),
                         (9, 2, 7, 5))
        self.assertEqual(m["item_error_counts"], {"DETAIL_UNAVAILABLE": 1, "HTTP_302": 1})
        self.assertEqual(m["rate_limited"], 0)
        self.assertEqual(m["starts_after_block"], 0)


class Stage5OfflinePatchTests(unittest.TestCase):
    """Stage 5A offline micro-fixes: D3 clock rollback, D4 catalog residual, 302 split."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(dir=L.BASE / "_scratch")
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)

    def test_d3_close_abandoned_settled_not_before_orphan_event_after_rollback(self):
        cfg = BATCH.BatchConfig.from_dict(config_dict(
            batch_id="b5-clock-rollback", mode="retry_gap", concurrency=1, max_calls=5,
            window_seconds=300, reserve_seconds=45, review_min_gap_s=0.02,
            store_min_gap_s=0.02))
        folder = self.root / "clock-rollback-ledger"
        start = time.time() - 1000.0
        mono0 = time.monotonic() - 1000.0
        L.create(folder, start, mono0, config=cfg)
        db = L.connect(folder)
        try:
            with db:
                L.add_sample(db, "retry_gap", [6001], target_stages=["html"])
            worker = L.worker_start(db, start + 1.0)
            ready, _wait, pending = L.pick_many(db, start + 1.0, 1)
            seq = L.reserve(db, ready[0][0], worker, start + 5.0, mono0 + 5.0,
                            ready[0][1], pending)
            self.assertEqual(seq, 1)
            # The event landed at start+50; the process died before finish() and then
            # the wall clock was corrected backwards to start+40.
            L.save(folder, L.event(seq, start + 50.0, 500, "HTTP_500", 10), None,
                   width=L.head(db)["seq_width"])
        finally:
            db.close()
        fake_now = start + 40.0
        with patch.object(V, "time", SimpleNamespace(time=lambda: fake_now)):
            result = V._close_abandoned(folder, COMMIT)
        self.assertEqual(result["status"], "TIME")
        self.assertAlmostEqual(result["settled"], start + 50.0, places=6)
        self.assertEqual(result["stopped"], P.iso(start + 50.0))
        self.assertGreaterEqual(result["settled"], start + 50.0)
        db = L.connect(folder, readonly=True)
        try:
            self.assertAlmostEqual(L.head(db)["stopped"], start + 50.0, places=6)
            attempts = [dict(row) for row in db.execute("SELECT * FROM trace")]
            self.assertEqual(len(attempts), 1)
            self.assertAlmostEqual(attempts[0]["finished"], start + 50.0, places=6)
            self.assertGreaterEqual(L.head(db)["stopped"], attempts[0]["finished"])
        finally:
            db.close()
        target = self.root / "clock-rollback.zip"
        reader = B.seal_shard(folder, target, script_commit=COMMIT)
        self.addCleanup(reader.close)
        verified = B.verify_bundle(target, reader.sha256)
        self.addCleanup(verified.close)
        self.assertGreaterEqual(verified.control["stopped"], verified.attempts[0]["finished"])
        self.assertEqual(verified.control["status"], "TIME")

    def test_d4_residual_system_jobs_counts_catalog_item_error(self):
        def row(seq, job, stage, error=None, http=200, try_no=1):
            return dict(seq=seq, job=job, stage=stage, arg="english", appid=9400 + job,
                        started=float(seq), finished=seq + 0.5, error=error, http=http,
                        gap=0.1, bytes=None, try_no=try_no)
        jobs = [dict(id=1, state="failed", stage="catalog"),
                dict(id=2, state="failed", stage="catalog"),
                dict(id=3, state="failed", stage="detail"),
                dict(id=4, state="queued", stage="review"),
                dict(id=5, state="wait", stage="catalog")]
        rows = [row(1, 1, "catalog", "HTTP_302", 302),
                row(2, 2, "catalog", "HTTP_404", 404),
                row(3, 3, "detail", "HTTP_302", 302)]
        bundle = SimpleNamespace(
            control=dict(started=0.0, stopped=30.0, concurrency=1), attempts=rows,
            workers=[dict(id=1, started=0.0, ended=30.0, outcome="DONE")], jobs=jobs)
        m = R.concurrency_metrics(bundle)
        # Executed jobs: 1,2,3,5 (job 4 is queued). Residual system failures: both
        # catalog jobs (even though HTTP_302/HTTP_404 are ITEM_ERRORS) and job 5 whose
        # final attempt is missing; job 3 is a non-catalog item anomaly only.
        self.assertEqual(m["executed_jobs"], 4)
        self.assertEqual(m["residual_system_jobs"], 3)
        self.assertAlmostEqual(m["residual_system_ratio"], 3 / 4, places=6)
        # Catalog rows never count as html_302 or item_failed.
        self.assertEqual((m["html_attempts"], m["html_302"], m["item_failed"]), (0, 0, 1))

    def test_non_302_item_failure_ratio_value_and_old_keys_unchanged(self):
        def row(seq, job, stage, error=None, http=200, try_no=1):
            return dict(seq=seq, job=job, stage=stage, arg="english", appid=9500 + job,
                        started=float(seq), finished=seq + 0.5, error=error, http=http,
                        gap=0.1, bytes=None, try_no=try_no)
        jobs = [dict(id=1, state="ok", stage="review"),
                dict(id=2, state="failed", stage="html"),
                dict(id=3, state="failed", stage="detail"),
                dict(id=4, state="failed", stage="review"),
                dict(id=5, state="queued", stage="review")]
        rows = [row(1, 1, "review"), row(2, 2, "html", "HTTP_302", 302),
                row(3, 3, "detail", "HTTP_404", 404),
                row(4, 4, "review", "HTTP_503", 503)]
        bundle = SimpleNamespace(
            control=dict(started=0.0, stopped=30.0, concurrency=2), attempts=rows,
            workers=[dict(id=1, started=0.0, ended=30.0, outcome="DONE")], jobs=jobs)
        m = R.concurrency_metrics(bundle)
        # Old keys keep their exact formulas: item_failed=2 over 2 store attempts.
        self.assertEqual((m["attempts"], m["valid"], m["failed"]), (4, 1, 3))
        self.assertEqual((m["item_failed"], m["system_failed"]), (2, 1))
        self.assertEqual(m["item_error_counts"], {"HTTP_302": 1, "HTTP_404": 1})
        self.assertAlmostEqual(m["item_failure_ratio"], 2 / 4, places=6)
        self.assertEqual(m["lanes"]["store"]["attempts"], 2)
        self.assertAlmostEqual(m["store_item_failure_ratio"], 2 / 2, places=6)
        self.assertEqual((m["html_attempts"], m["html_302"]), (1, 1))
        self.assertAlmostEqual(m["html_302_ratio"], 1.0, places=6)
        # New read-only key strips only html HTTP_302 from the item failure numerator.
        self.assertAlmostEqual(m["non_302_item_failure_ratio"], (2 - 1) / 2, places=6)
        # Zero store-lane attempts: both ratios are None, never a ZeroDivisionError.
        empty_rows = [row(1, 1, "review")]
        empty_jobs = [dict(id=1, state="ok", stage="review")]
        empty = SimpleNamespace(
            control=dict(started=0.0, stopped=5.0, concurrency=1), attempts=empty_rows,
            workers=[dict(id=1, started=0.0, ended=5.0, outcome="DONE")], jobs=empty_jobs)
        me = R.concurrency_metrics(empty)
        self.assertEqual(me["lanes"]["store"]["attempts"], 0)
        self.assertIsNone(me["store_item_failure_ratio"])
        self.assertIsNone(me["non_302_item_failure_ratio"])


def auth_retry_plan(batch_id, appids):
    items = [dict(ordinal=n, appid=int(appid), cohort="retry_gap", force_full=0,
                  target_stages=["html"])
             for n, appid in enumerate(appids, 1)]
    doc = dict(schema=PLAN.PLAN_SCHEMA, kind="retry_gap", mode="retry_gap",
               batch_id=batch_id, protocol="rv-s1-b0.2", cohort="retry_gap",
               counts={"retry_gap": len(items)}, items=items)
    data = P.packed(doc)
    return doc, data


def auth_shard_config(folder_root, batch_id, appids, **overrides):
    _, data = auth_retry_plan(batch_id, appids)
    plan_path = Path(folder_root) / f"{batch_id}.plan.json"
    plan_path.write_bytes(data)
    base = dict(
        batch_id=batch_id, mode="retry_gap", valid_from_utc="2020-01-01T00:00:00Z",
        valid_until_utc="2035-01-01T00:00:00Z", max_calls=max(20, len(appids) * 3),
        window_seconds=7200, reserve_seconds=45, concurrency=1, review_min_gap_s=2.6,
        store_min_gap_s=2.6, interrupt_at=None, plan_path=str(plan_path),
        plan_sha256=P.digest(data), fetch_catalog=False, include_anchors=False,
        protocol="rv-s1-b0.2")
    base.update(overrides)
    return BATCH.BatchConfig.from_dict(base)


def simulate_auth(folder, cfg, respond, creds=None, limit=10000):
    """Fast synthetic-clock driver for b0.2 using real attempt_auth/L APIs.

    ``respond(row)`` returns the transport dict (or raises) for one html attempt;
    wall timestamps advance without real sleeping while respecting configured
    pacing, retry due times and block/CHECK halts.
    """
    db = L.connect(folder)
    try:
        c = L.head(db)
        width, start, mono0 = c["seq_width"], c["started"], c["mono"]
        t = start
        worker = L.worker_start(db, t)
        outcome = None
        last_finish = start
        for _ in range(limit):
            stop = L.check_limits(db, t, mono0 + (t - start)) or L.halt_reason(db)
            if stop:
                outcome = stop
                break
            ready, wait, pending = L.pick_many(db, t, 1)
            if ready:
                row, gap = ready[0]
                seq = L.reserve(db, row, worker, t, mono0 + (t - start), gap, pending)
                latency = 0.4

                def fake_transport(job, tls_, ctrl_):
                    nonlocal latency
                    r = respond(dict(job))
                    latency = float(r.pop("latency", 0.4)) if isinstance(r, dict) else 0.4
                    return r

                finish_t = t + max(latency, 0.01)
                job = {k: row[k] for k in ("id", "cohort", "appid", "stage", "arg")}
                with patch.object(C.time, "time", return_value=finish_t):
                    ev, body, diag = C.attempt_auth(
                        job, seq, None, dict(L.head(db)), fake_transport, creds=creds)
                    L.save(folder, ev, body, width=width)
                    L.save_auth_diag(folder, seq, diag, width=width)
                    L.finish(db, folder, ev)
                last_finish = max(last_finish, ev["finished"])
                t = max(finish_t, t + float(gap))
                continue
            if pending == 0 and wait is None:
                outcome = "DONE"
                break
            if wait is None:
                outcome = "CHECK"
                break
            t += max(wait, 1e-6)
        else:
            outcome = outcome or "CHECK"
        if outcome is None:
            outcome = "CHECK"
        end_t = max(t, last_finish)
        L.worker_stop(db, worker, outcome, end_t)
        return outcome
    finally:
        db.close()


class AuthShardProtocolTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(dir=L.BASE / "_scratch")
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.creds = {"steamLoginSecure": "SYNTHETIC_STEAMLOGINSECURE_0123456789abcdef",
                      "sessionid": "SYNTHETIC_SESSIONID_9876543210abcdef"}

    def assertInvalid(self, code, func, *args, **kwargs):
        with self.assertRaises(P.Invalid) as caught:
            func(*args, **kwargs)
        self.assertEqual(caught.exception.args[0], code)

    def test_b0_2_shard_seal_verify_html_tags_only_and_diag_whitelist(self):
        ids = [920001, 920002, 920003, 920004, 920005, 920006, 920007]
        cfg = auth_shard_config(self.root, "auth-shard-mix-1", ids)
        folder = self.root / "ledger-a"
        plan_doc, plan_bytes = auth_retry_plan(cfg.batch_id, ids)
        L.create(folder, epoch_t("2026-12-31T00:00:00Z"), 0.0, config=cfg,
                 plan_items=plan_doc["items"], plan_bytes=plan_bytes)

        tag_map = {
            920001: [f"Alpha{k}" for k in range(14)],
            920003: ["Cozy", "Farming", "Indie"],
        }
        loc_marker = "https://store.steampowered.com/?snr=LOCATION_SECRET_MARKER_778899"

        def respond(job):
            appid = job["appid"]
            if appid in tag_map:
                return dict(status=200, headers={"Content-Encoding": "identity",
                                                 "Set-Cookie": "steamLoginSecure=evil"},
                            body=html_wire_tags(appid, tag_map[appid]),
                            latency=0.5)
            if appid == 920002:
                # Two consecutive SITE_ERRORs then a REDIRECT_OTHER and HTTP_404:
                # item terminal errors never trip the 3-error system CHECK.
                return dict(status=200, body=b"<html><title>Site Error</title></html>",
                            latency=0.3)
            if appid == 920004:
                return dict(status=200, body=b"<html><title>Site Error</title></html>",
                            latency=0.3)
            if appid == 920005:
                return dict(status=302, headers={"Location": loc_marker}, body=None,
                            latency=0.3)
            if appid == 920006:
                # Layer 3 TIMEOUT on try 1 then recovered on try 2.
                state = respond.calls.get(appid, 0)
                respond.calls[appid] = state + 1
                if state == 0:
                    return dict(status=None, error="TIMEOUT", body=None, latency=0.2)
                return dict(status=200, body=html_wire_tags(appid, ["Strategy", "RPG"]),
                            latency=0.5)
            return dict(status=404, body=None, latency=0.2)

        respond.calls = {}
        outcome = simulate_auth(folder, cfg, respond, creds=self.creds)
        self.assertEqual(outcome, "DONE")
        target = self.root / "auth-shard-mix-1.zip"
        reader = B.seal_shard(folder, target, script_commit=COMMIT)
        self.addCleanup(reader.close)
        self.assertEqual(reader.manifest["protocol"], "rv-s1-b0.2")
        self.assertEqual(reader.control["protocol"], "rv-s1-b0.2")
        self.assertEqual(reader.protocol, "rv-s1-b0.2")
        # Raw member kinds: html_tags_only only for b0.2 html successes.
        for row in reader.attempts:
            if row["error"] is None:
                rec = reader.records[row["artifact"]]
                self.assertEqual(rec["kind"], "html_tags_only")
                body = reader.body(row)
                tags = P.parse_html_tags_only(body, appid=row["appid"])
                self.assertEqual(P.html_tags_only_bytes(row["appid"], tags), body)
                self.assertNotIn(b"<html", body)
                self.assertEqual(row["wire_sha"], P.digest(html_wire_tags(
                    row["appid"], tag_map.get(row["appid"], ["Strategy", "RPG"]))))
                self.assertNotEqual(row["wire_sha"], row["sha256"])
        # Job states and retries per three-tier table.
        db_jobs = {j["appid"]: j for j in reader.jobs}
        self.assertEqual(db_jobs[920002]["state"], "failed")
        self.assertEqual(db_jobs[920004]["state"], "failed")
        self.assertEqual(db_jobs[920005]["state"], "failed")
        self.assertEqual(db_jobs[920007]["state"], "failed")
        self.assertEqual(db_jobs[920006]["state"], "ok")
        self.assertEqual(db_jobs[920001]["state"], "ok")
        self.assertIsNotNone(reader.auth_diag)
        d_by_seq = {d["seq"]: d for d in reader.auth_diag}
        for row in reader.attempts:
            d = d_by_seq[row["seq"]]
            self.assertEqual(set(d), L.AUTH_DIAG_FIELDS)
            self.assertNotEqual(d["tag_count"], 0)  # never zero on failure/unknown
        r302 = next(d for d in reader.auth_diag if d["error"] == "REDIRECT_OTHER")
        self.assertEqual(r302["redirect_class"], "store_home")
        # Verify the decompressed content of EVERY zip member leaks neither raw
        # HTML nor raw Location nor Cookie values nor session key names.
        import zipfile
        with zipfile.ZipFile(target, "r") as z:
            names = z.namelist()
            self.assertIn(B.AUTH_DIAG_MEMBER, names)
            for name in names:
                if name.endswith(".jsonl") or name.endswith(".json") or name.startswith("raw/"):
                    raw_member = z.read(name)
                    self.assertNotIn(b"LOCATION_SECRET_MARKER_778899", raw_member)
                    self.assertNotIn(self.creds["steamLoginSecure"].encode(), raw_member)
                    self.assertNotIn(self.creds["sessionid"].encode(), raw_member)
                    self.assertNotIn(b"Set-Cookie", raw_member)
        self.assertEqual(C.scan_secret_leaks([target], self.creds), [])
        # Tampering with auth_diag member is rejected by verify_bundle.
        bad_zip = self.root / "auth-shard-bad-diag.zip"

        def corrupt_diag(name, data):
            if name == B.AUTH_DIAG_MEMBER:
                lines = data.decode("utf-8").splitlines()
                obj = json.loads(lines[0])
                obj["tag_count"] = 99  # mismatch with job result or whitelist range
                lines[0] = P.packed(obj).decode("utf-8")
                return ("\n".join(lines) + "\n").encode("utf-8")
            return data

        self._rewrite_zip(target, bad_zip, corrupt_diag)
        self.assertRaises(P.Invalid, B.verify_bundle, bad_zip, B.file_sha(bad_zip))

    def _rewrite_zip(self, src, dst, transform):
        import zipfile
        with zipfile.ZipFile(src, "r") as zin, zipfile.ZipFile(dst, "x") as zout:
            for info in zin.infolist():
                zout.writestr(info, transform(info.filename, zin.read(info.filename)))
        return dst

    def test_b0_2_batch_level_block_stops_immediately_and_checks_three_errors(self):
        # Case 1: 302 to login on item 2 -> BLOCKED, item 1 succeeded, items 3/4 never ran.
        ids = [921001, 921002, 921003, 921004]
        cfg = auth_shard_config(self.root, "auth-block-login-1", ids)
        folder = self.root / "ledger-block"
        plan_doc, plan_bytes = auth_retry_plan(cfg.batch_id, ids)
        L.create(folder, epoch_t("2026-12-31T01:00:00Z"), 0.0, config=cfg,
                 plan_items=plan_doc["items"], plan_bytes=plan_bytes)

        def respond_login(job):
            if job["appid"] == 921001:
                return dict(status=200, body=html_wire_tags(921001, ["Puzzle", "Casual"]), latency=0.3)
            return dict(status=302, headers={"Location": "https://store.steampowered.com/login/?redir=abc"},
                        latency=0.2)

        outcome = simulate_auth(folder, cfg, respond_login, creds=self.creds)
        self.assertEqual(outcome, "BLOCKED")
        reader = B.seal_shard(folder, self.root / "block.zip", script_commit=COMMIT)
        self.addCleanup(reader.close)
        self.assertEqual(reader.control["status"], "BLOCKED")
        self.assertEqual(len(reader.attempts), 2)
        self.assertEqual([r["error"] for r in reader.attempts], [None, "LOGIN_REDIRECT"])
        states = {j["appid"]: j["state"] for j in reader.jobs}
        self.assertEqual(states, {921001: "ok", 921002: "wait", 921003: "queued", 921004: "queued"})
        self.assertEqual(reader.auth_diag[-1]["redirect_class"], "login")
        self.assertIsNone(reader.auth_diag[-1]["tag_count"])

        # Case 2: 3 consecutive system errors -> CHECK stop (with retries or across jobs).
        ids2 = [922001, 922002, 922003]
        cfg2 = auth_shard_config(self.root, "auth-check-3err-1", ids2, max_calls=10)
        folder2 = self.root / "ledger-check"
        plan_doc2, plan_bytes2 = auth_retry_plan(cfg2.batch_id, ids2)
        L.create(folder2, epoch_t("2026-12-31T02:00:00Z"), 0.0, config=cfg2,
                 plan_items=plan_doc2["items"], plan_bytes=plan_bytes2)
        outcome2 = simulate_auth(
            folder2, cfg2,
            lambda job: dict(status=None, error="TIMEOUT", latency=0.2), creds=self.creds)
        self.assertEqual(outcome2, "CHECK")
        reader2 = B.seal_shard(folder2, self.root / "check.zip", script_commit=COMMIT)
        self.addCleanup(reader2.close)
        self.assertEqual(reader2.control["status"], "CHECK")
        # Every attempt failed, no success stored, tag_count all None.
        self.assertTrue(all(r["error"] == "TIMEOUT" for r in reader2.attempts))
        self.assertTrue(all(d["tag_count"] is None for d in reader2.auth_diag))

    def test_b0_2_real_work_batch_scheduler_single_thread_and_pacing(self):
        # Real work_batch scheduler (concurrency=1, store_min_gap_s=2.6) with fake
        # transport: proves real worker thread + L.save + L.finish + halt path.
        ids = [923001, 923002]
        cfg = auth_shard_config(self.root, "auth-real-wb-1", ids, max_calls=10,
                                window_seconds=120)
        folder, marker = C.batch_paths(cfg)
        # Redirect batch_paths into test root by patching L.AREA parent.
        with patch.object(L, "AREA", self.root / "steam-synthetic-area"):
            folder, marker = C.batch_paths(cfg)
            C.begin_batch(cfg, require_plan=True)
            db = L.connect(folder)
            try:
                self.assertEqual(L.head(db)["protocol"], "rv-s1-b0.2")
                self.assertEqual(L.head(db)["concurrency"], 1)
                self.assertFalse((folder / "raw" / "000001.body").exists())
                w = L.worker_start(db, time.time())
                outcome = C.work_batch(
                    db, folder, cfg, w, tls=C.context(),
                    transport=lambda job, tls_, ctrl_: dict(
                        status=200, headers={}, body=html_wire_tags(job["appid"], ["Deckbuilding", "Roguelike"])),
                    verbose=False, auth_creds=self.creds)
                L.worker_stop(db, w, outcome, time.time())
                self.assertEqual(outcome, "DONE")
                self.assertEqual(L.head(db)["status"], "DONE")
            finally:
                db.close()
            reader = B.seal_shard(folder, self.root / "real-wb.zip", script_commit=COMMIT)
            self.addCleanup(reader.close)
            self.assertEqual(len(reader.attempts), 2)
            for r in reader.attempts:
                self.assertGreaterEqual(r["gap"], 2.6)
            t0, t1 = reader.attempts[0]["started"], reader.attempts[1]["started"]
            self.assertGreaterEqual(t1 - t0 + 0.001, 2.6)
            self.assertEqual(C.scan_secret_leaks([self.root / "real-wb.zip"], self.creds), [])

    # ------------------------------------------------------------------ M4 -- #

    def _make_planless_b02_ledger(self, name, sample_tokens, job_stage, job_arg, appid):
        """Plan-less b0.2 ledger (no plan.json) with one failed SITE_ERROR attempt.

        Rows are inserted directly to model a forged/off-spec ledger on disk;
        verify_bundle must refuse any non-html target stage or arg.
        """
        cfg = BATCH.BatchConfig.from_dict(config_dict(
            batch_id=f"auth-planless-{name}", mode="retry_gap", plan_path=None,
            plan_sha256=None, protocol="rv-s1-b0.2", max_calls=10,
            window_seconds=3600, reserve_seconds=45,
            review_min_gap_s=2.6, store_min_gap_s=2.6))
        folder = self.root / f"ledger_planless_{name}"
        start = epoch_t("2026-12-31T03:00:00Z")
        L.create(folder, start, 0.0, config=cfg)
        db = L.connect(folder)
        try:
            with db:
                db.execute(
                    "INSERT INTO sample(cohort,ordinal,appid,force_full,target_stages) "
                    "VALUES(?,?,?,?,?)",
                    ("retry_gap", 1, appid, 0, P.packed(list(sample_tokens)).decode("utf-8")))
                cur = db.execute(
                    "INSERT INTO jobs(cohort,appid,stage,arg) VALUES(?,?,?,?)",
                    ("retry_gap", appid, job_stage, job_arg))
                job_id = cur.lastrowid
            worker = L.worker_start(db, start + 0.5)
            t0 = start + 2.6
            with db:
                db.execute(
                    "INSERT INTO attempts(seq,job,worker,try_no,started,gap,pending) "
                    "VALUES(?,?,?,?,?,?,?)", (1, job_id, worker, 1, t0, 2.6, 0))
                db.execute("UPDATE jobs SET state='flying' WHERE id=?", (job_id,))
            ev = L.event(1, t0 + 0.4, 200, "SITE_ERROR")
            L.save(folder, ev, None, width=6)
            diag = L.default_auth_diag(dict(
                seq=1, appid=appid, http=200, error="SITE_ERROR",
                wire_bytes=None, wire_sha=None))
            L.save_auth_diag(folder, 1, diag, width=6)
            L.finish(db, folder, ev)
            L.worker_stop(db, worker, "DONE", t0 + 5.0)
        finally:
            db.close()
        self.assertFalse((folder / "plan.json").exists())
        return folder, cfg

    def test_m4_planless_b02_non_html_jobs_rejected_positive_html_accepted(self):
        # Positive: plan-less b0.2 with html/english jobs seals and verifies cleanly.
        good_folder, _ = self._make_planless_b02_ledger("okhtml", ["html"], "html", "english", 924001)
        good_zip = self.root / "planless_ok_html.zip"
        reader = B.seal_shard(good_folder, good_zip, script_commit=COMMIT)
        self.addCleanup(reader.close)
        self.assertEqual(reader.protocol, "rv-s1-b0.2")
        self.assertIsNone(reader.plan_sha256)
        self.assertNotIn("plan.json", reader.records)
        self.assertIn(B.AUTH_DIAG_MEMBER, reader.records)
        verified = B.verify_bundle(good_zip, B.file_sha(good_zip))
        try:
            self.assertEqual(verified.batch_id, reader.batch_id)
        finally:
            verified.close()

        # Negative: plan-less b0.2 with non-html target tokens matching jobs/attempts
        # (before M4 this passed both tokens validation and per-job stage set check).
        bad_specs = [
            ("bad-detail", ["detail"], "detail", "english", 924011),
            ("bad-review", ["review:english"], "review", "english", 924012),
            ("bad-multi", ["html", "detail"], "detail", "english", 924013),
            ("bad-mix-nonhtml", ["detail"], "html", "english", 924014),
        ]
        for name, tokens, st, arg, appid in bad_specs:
            with self.subTest(name=name):
                folder, _ = self._make_planless_b02_ledger(name, tokens, st, arg, appid)
                target = self.root / f"{name}.zip"
                self.assertInvalid("TARGET_STAGES", B.seal_shard, folder, target,
                                   script_commit=COMMIT)
                self.assertFalse(target.exists())
                self.assertFalse(target.with_suffix(".zip.part").exists())

    def test_m4_validate_v2_attempts_checks_stage_and_arg_on_failed_attempts(self):
        # Surgical check: even with _validate_v2_jobs bypassed, a failed non-html
        # or non-english attempt must be rejected by validate_v2_attempts itself.
        good_folder, _ = self._make_planless_b02_ledger("srcforatt", ["html"], "html", "english", 924021)
        good_zip = self.root / "m4_src_for_attempts.zip"
        r0 = B.seal_shard(good_folder, good_zip, script_commit=COMMIT)
        self.addCleanup(r0.close)

        for label, st, arg in (("failed_detail", "detail", "english"),
                               ("failed_review", "review", "all"),
                               ("failed_html_wrong_arg", "html", "schinese")):
            with self.subTest(case=label):
                tables = {
                    "control": [dict(r0.control)],
                    "workers": json.loads(json.dumps(r0.workers)),
                    "sample": json.loads(json.dumps(r0.samples)),
                    "jobs": json.loads(json.dumps(r0.jobs)),
                    "attempts": json.loads(json.dumps(r0.attempts)),
                }
                tables["control"][0]["status"] = "CHECK"
                tables["control"][0]["pending"] = 1
                row = tables["attempts"][0]
                row["stage"], row["arg"] = st, arg
                row["http"], row["error"] = None, "TIMEOUT"
                row["artifact"] = row["bytes"] = row["sha256"] = None
                row["wire_bytes"] = row["wire_sha"] = None
                row["gap"] = float(tables["control"][0]["review_min_gap_s"])
                job = tables["jobs"][0]
                job["stage"], job["arg"] = st, arg
                job["state"], job["result"] = "wait", None
                diag = dict(r0.auth_diag[0])
                diag.update(http=None, error="TIMEOUT", wire_bytes=None, wire_sha=None,
                            redirect_class=None, html_lang=None, has_canonical_app=False,
                            has_site_error_marker=False, has_challenge_marker=False,
                            tag_count=None)
                with patch.object(B, "_validate_v2_jobs", return_value=None):
                    self.assertInvalid(
                        "TARGET_STAGES", B.validate_v2_attempts,
                        tables, lambda name: r0.read_member(name), r0.records,
                        r0.manifest, B._v2_config(dict(r0.control)),
                        plan_bytes=None, raw_names=set(), auth_diag=[diag])

    def test_m4_verify_bundle_member_ceiling_counts_auth_diag_member(self):
        # Full-budget member boundary: HARD_MAX_CALLS + len(INDEX) + 3 members when
        # index/auth_diag.jsonl is present must NOT trip DUPLICATE_MEMBER.
        base = BATCH.HARD_MAX_CALLS + len(B.INDEX)

        def write_zip(path, total_members, include_diag):
            names = ["manifest.json"]
            if include_diag:
                names.append(B.AUTH_DIAG_MEMBER)
            i = 0
            while len(names) < total_members:
                names.append(f"filler/{i:05d}.bin")
                i += 1
            self.assertEqual(len(names), total_members)
            with zipfile.ZipFile(path, "x", zipfile.ZIP_STORED) as z:
                for n in names:
                    z.writestr(n, b"{}" if n == "manifest.json" else b"")
            return path

        def expect_code(zip_path, expected_code):
            with self.assertRaises(P.Invalid) as caught:
                B.verify_bundle(zip_path, B.file_sha(zip_path))
            self.assertEqual(caught.exception.args[0], expected_code)

        # At exact b0.2 limit (auth_diag present): passes member-count gate and
        # reaches manifest schema validation ("VERSION" on dummy {} manifest).
        at_cap_diag = write_zip(self.root / "cap_b02_at.zip", base + 3, True)
        expect_code(at_cap_diag, "VERSION")
        # One above b0.2 limit: rejected as DUPLICATE_MEMBER before manifest read.
        over_cap_diag = write_zip(self.root / "cap_b02_over.zip", base + 4, True)
        expect_code(over_cap_diag, "DUPLICATE_MEMBER")

        # Legacy b0.1 limit unchanged: base + 2 accepted by member-count gate,
        # base + 3 without auth_diag rejected.
        at_cap_b01 = write_zip(self.root / "cap_b01_at.zip", base + 2, False)
        expect_code(at_cap_b01, "VERSION")
        over_cap_b01 = write_zip(self.root / "cap_b01_over.zip", base + 3, False)
        expect_code(over_cap_b01, "DUPLICATE_MEMBER")


def epoch_t(text):
    from datetime import datetime
    return datetime.fromisoformat(text.replace("Z", "+00:00")).timestamp()


def html_wire_tags(appid, tags):
    body = "".join(f'<a class="app_tag"> {tag} </a>' for tag in tags)
    return (f'<html lang="en"><title>Synthetic</title><link rel="canonical" '
            f'href="https://{P.STORE}/app/{appid}/Synthetic/">'
            f'<div class="popular_tags">{body}</div></html>').encode("utf-8")


if __name__ == "__main__":
    unittest.main()
