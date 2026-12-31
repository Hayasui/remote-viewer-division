"""B4 offline tests: multi-batch series build, cross-package lineage, R8 and scale.

Synthetic v2 ledgers and archives live in temporary folders under ``_scratch``.
Only the mixed-series test reads the pinned S1 archive, when available.
No network, no credentials, no writes to the real S1-local ledger,
``归档/`` or ``交付/``. The heavy ~28k full-scale benchmark runs only when the
environment variable ``RV_RUN_SCALE_OFFLINE=1`` is set.
"""
import hashlib
import io
import json
import os
import random
import shutil
import sqlite3
import statistics
import subprocess
import sys
import tempfile
import time
import unittest
import zipfile
from collections import Counter
from contextlib import redirect_stdout
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from steam import PROTOCOL
from steam import batch as BATCH
from steam import collect as C
from steam import export as E
from steam import ledger as L
from steam import model as M
from steam import package as B
from steam import plan as PLAN
from steam import protocol as P
from steam import report as R
from steam import verify as V

T1 = "2026-11-30T00:00:00Z"
T2 = "2026-12-01T00:00:00Z"
COMMIT = "0123456789abcdef0123456789abcdef01234567"


def epoch(text):
    return datetime.fromisoformat(text.replace("Z", "+00:00")).timestamp()


E1, E2 = epoch(T1), epoch(T2)


def config_dict(batch_id, **overrides):
    base = dict(
        batch_id=batch_id, mode="bench", valid_from_utc="2020-01-01T00:00:00Z",
        valid_until_utc="2035-01-01T00:00:00Z", max_calls=200, window_seconds=3600,
        reserve_seconds=45, concurrency=1, review_min_gap_s=0.05, store_min_gap_s=0.05,
        interrupt_at=None, plan_path=None, plan_sha256=None, fetch_catalog=False,
        include_anchors=False)
    base.update(overrides)
    return base


def review_wire(total, positive=None):
    positive = total if positive is None else positive
    return P.packed({"response": {"query_summary": {
        "total_reviews": total, "total_positive": positive,
        "total_negative": total - positive}}})


def detail_wire(appid, name="A Cottage", released="12 Jan 2015", kind="game", soon=False):
    data = dict(
        steam_appid=appid, type=kind,
        release_date=dict(date=released, coming_soon=soon), name=name,
        short_description="An old farm.", about_the_game="<p>Explore a <b>farm</b>.</p>",
        detailed_description="Repair the house near the farm.",
        developers=["Studio"], publishers=["Company"], required_age="0",
        genres=[dict(id="1", description="Adventure")],
        categories=[dict(id=8, description="Single-player")])
    return P.packed({str(appid): {"success": True, "data": data}})


def html_wire(appid, tags=("Cozy",)):
    body = "".join(f'<a class="app_tag"> {tag} </a>' for tag in tags)
    return (f'<html lang="en"><title>Synthetic</title><link rel="canonical" '
            f'href="https://{P.STORE}/app/{appid}/Synthetic/">'
            f'<div class="popular_tags">{body}</div></html>').encode("utf-8")


def simulate(folder, cfg, respond, limit=10000):
    """Deterministic single-thread emulation of ``collect.work_batch`` on a v2 ledger."""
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
                        ev = L.event(seq, finish, status, f"HTTP_{status}", plan.get("retry"))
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


def respond_fixture01(job):
    appid, stage = job["appid"], job["stage"]
    if stage == "review":
        counts = {900001: (150, 100, 20), 900002: (220, 120, 30),
                  900003: (50, 40, 10)}[appid]
        return dict(latency=0.0, wire=review_wire(counts[P.LANGS.index(job["arg"])]))
    if stage == "detail":
        names = {900001: "A Cottage", 900002: "Second Farm", 900003: "Tiny Seed"}
        return dict(latency=0.0, wire=detail_wire(appid, name=names[appid]))
    if stage == "html":
        tags = {900001: ("Cozy",), 900002: ("Cozy", "Town")}.get(appid, ("Tiny",))
        return dict(latency=0.0, wire=html_wire(appid, tags))
    raise AssertionError(stage)


def respond_fixture02(job):
    appid, stage = job["appid"], job["stage"]
    if stage == "review":
        counts = {900001: (80, 50, 5), 900004: (205, 110, 25)}[appid]
        return dict(latency=0.0, wire=review_wire(counts[P.LANGS.index(job["arg"])]))
    if stage == "detail":
        names = {900001: "New Title", 900004: "Fresh Start"}
        released = {900001: "12 Jan 2015", 900004: "03 Mar 2021"}[appid]
        return dict(latency=0.0, wire=detail_wire(appid, name=names[appid], released=released))
    if stage == "html":
        tags = {900001: ("Indie",), 900004: ("Cozy", "City"),
                900002: ("Town", "Market")}[appid]
        return dict(latency=0.0, wire=html_wire(appid, tags))
    raise AssertionError(stage)


def respond_alt01(job):
    """Same batch_id fixture-01 later in time with different content and digest."""
    appid, stage = job["appid"], job["stage"]
    assert appid == 900009
    if stage == "review":
        counts = (210, 120, 30)
        return dict(latency=0.0, wire=review_wire(counts[P.LANGS.index(job["arg"])]))
    if stage == "detail":
        return dict(latency=0.0, wire=detail_wire(appid, name="Alternate Title"))
    if stage == "html":
        return dict(latency=0.0, wire=html_wire(appid, ("Alt",)))
    raise AssertionError(stage)


def make_package(folder, target, batch_id, start, cohorts, respond, *, fetch_catalog=False):
    cfg = BATCH.BatchConfig.from_dict(config_dict(batch_id=batch_id, fetch_catalog=fetch_catalog))
    folder = Path(folder)
    folder.parent.mkdir(parents=True, exist_ok=True)
    L.create(folder, start, 0.0, config=cfg)
    db = L.connect(folder)
    try:
        with db:
            for cohort, ids, options in cohorts:
                L.add_sample(db, cohort, ids, **options)
    finally:
        db.close()
    outcome = simulate(folder, cfg, respond)
    if outcome != "DONE":
        raise AssertionError(f"fixture {batch_id} ended {outcome}")
    return B.seal_shard(folder, target, script_commit=COMMIT)


@unittest.skipUnless(B.BUNDLE.is_file(), "requires the local S1 archive (not in Git)")
class S1MixedSeries(unittest.TestCase):
    def test_pinned_baseline_update_and_gap_rebuild(self):
        scratch = L.BASE / "_scratch"
        scratch.mkdir(exist_ok=True)
        tmp = tempfile.TemporaryDirectory(dir=scratch)
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        first = E.open_s1_baseline()
        self.addCleanup(first.close)
        self.assertEqual(first.manifest["format"], B.FORMAT_V1)
        self.assertEqual(first.batch_id, "steam-local-20261222")
        self.assertEqual(first.sha256,
                         "6c3cc965154d74237fc7c3414df05dc10249241ff4e73fce22b4862eae8eca0d")

        def respond(job):
            if job["stage"] == "catalog":
                page = {"apps": [{"appid": 413150, "name": "Synthetic directory rename"},
                                 {"appid": 410000001, "name": "Discovered before sampling"}]}
                return dict(wire=P.packed({"response": {} if job["arg"] == "tail" else page}))
            if job["stage"] == "review":
                return dict(wire=review_wire(10))
            if job["stage"] == "detail":
                doc = json.loads(detail_wire(job["appid"], name="Synthetic rename"))
                data = doc[str(job["appid"])]["data"]
                del data["developers"]
                data["categories"] = []
                return dict(wire=P.packed(doc))
            self.assertEqual(job["stage"], "html")
            return dict(wire=html_wire(job["appid"]))

        start = epoch("2026-12-23T00:00:00Z")
        update = make_package(root / "update", root / "update.zip", "b6-update", start,
                              [("update", [413150], {})], respond, fetch_catalog=True)
        self.addCleanup(update.close)
        gap = make_package(root / "gap", root / "gap.zip", "b6-gap", start + 3600,
                           [("retry_gap", [825300], {"target_stages": ["html"]}),
                            ("new", [410000001], {})], respond)
        self.addCleanup(gap.close)
        series = [first, update, gap]
        target = root / "mixed"
        checksum = E.build_series(series, target, COMMIT)
        manifest = E.audit_series(target, series, checksum)
        self.assertEqual([b["batch_id"] for b in manifest["included_batches"]],
                         [first.batch_id, "b6-update", "b6-gap"])
        base = manifest["included_batches"][0]
        self.assertEqual(base["archive_sha256"], first.sha256)
        self.assertEqual(base["schema"], first.manifest["sample_schema"])
        self.assertTrue(all(base[k] is None for k in
                            ("config_sha256", "plan_sha256", "shard_id", "shard_index", "shard_total")))
        db = E.open_ro(target / E.DB)
        try:
            self.assertEqual(db.execute(
                "SELECT count(*) FROM admissions WHERE first_batch=?", (first.batch_id,)
            ).fetchone()[0], 138)
            self.assertEqual(db.execute(
                "SELECT total FROM reviews WHERE appid=413150 AND language='all'"
            ).fetchone()[0], 10)
            self.assertEqual(db.execute(
                "SELECT batch_id FROM tags WHERE appid=825300 AND active=1"
            ).fetchone()[0], "b6-gap")
            present = {r[0] for r in db.execute("SELECT appid FROM registry WHERE catalog_present=1")}
            self.assertEqual(present, {413150, 410000001})
            self.assertEqual(tuple(db.execute(
                "SELECT r.directory_name,r.batch_id,a.batch_id,r.first_seen_at=a.first_seen_at "
                "FROM registry r JOIN aliases a USING(appid) "
                "WHERE appid=410000001 AND origin='directory'"
            ).fetchone()), ("Discovered before sampling", "b6-gap", "b6-update", 1))
            self.assertEqual(db.execute(
                "SELECT count(*) FROM registry WHERE catalog_present=0 AND catalog_absent_since IS NOT NULL"
            ).fetchone()[0], len({s["appid"] for s in first.samples} & first.catalog.keys()) - 1)
            self.assertEqual(tuple(db.execute(
                "SELECT directory_name,last_modified FROM registry WHERE appid=413150"
            ).fetchone()), ("Synthetic directory rename", first.catalog[413150]["last_modified"]))
            for table, column, key in (("companies", "role", "developers"),
                                       ("classifications", "kind", "categories")):
                self.assertEqual({r[0] for r in db.execute(
                    f"SELECT batch_id FROM {table} WHERE appid=413150 AND {column}=?", (key,)
                )}, {first.batch_id})
            copy = sqlite3.connect(":memory:")
            self.addCleanup(copy.close)
            db.backup(copy)
            copy.row_factory = sqlite3.Row
            sources = {b.batch_id: b for b in series}
            for sql, reason in (
                    ("UPDATE registry SET last_modified=-1 WHERE appid=413150", "DIRECTORY_PROOF"),
                    ("UPDATE registry SET catalog_present=NULL WHERE appid=410000001", "DIRECTORY_PROOF"),
                    ("UPDATE companies SET seq=-1 WHERE appid=413150", "COMPANY_PROOF"),
                    ("UPDATE classifications SET seq=-1 WHERE appid=413150", "CLASSIFICATION_PROOF")):
                self.assertGreater(copy.execute(sql).rowcount, 0)
                with self.assertRaisesRegex(P.Invalid, "^" + reason + "$"):
                    E.check_lineage_series(copy, sources)
                copy.rollback()
        finally:
            db.close()
        rebuilt = E.rebuild_series(target, series, manifest)
        self.assertEqual(rebuilt["logical_tables"], len(E.TABLES))

        for bad in ([first], [update, first], [first, first, update]):
            with self.assertRaisesRegex(P.Invalid, "^S1_POSITION$"):
                E.build_series(bad, root / "wrong-order", COMMIT)
            self.assertFalse((root / "wrong-order").exists())
        tampered = root / B.BUNDLE.name
        shutil.copyfile(B.BUNDLE, tampered)
        with tampered.open("ab") as stream:
            stream.write(b"changed")
        with patch.object(B, "BUNDLE", tampered), self.assertRaisesRegex(P.Invalid, "^ARCHIVE_HASH$"):
            E.open_s1_baseline()


class R8Series(unittest.TestCase):
    """R8: two sealed v2 shard archives -> cumulative v2 library -> replay/tamper/rebuild."""

    @classmethod
    def setUpClass(cls):
        scratch = L.BASE / "_scratch"
        scratch.mkdir(exist_ok=True)
        cls.tmp = tempfile.TemporaryDirectory(dir=scratch)
        cls.addClassCleanup(cls.tmp.cleanup)
        cls.root = Path(cls.tmp.name)
        cls.pkg1_zip = cls.root / "fixture-01.zip"
        cls.pkg1_folder = cls.root / "ledger-fixture-01"
        cls.pkg1 = make_package(
            cls.pkg1_folder, cls.pkg1_zip, "fixture-01", E1,
            [("bench_c1", [900001, 900002, 900003], {})], respond_fixture01)
        cls.addClassCleanup(cls.pkg1.close)
        cls.pkg2_zip = cls.root / "fixture-02.zip"
        cls.pkg2_folder = cls.root / "ledger-fixture-02"
        cls.pkg2 = make_package(
            cls.pkg2_folder, cls.pkg2_zip, "fixture-02", E2,
            [("update", [900001], {}), ("new", [900004], {}),
             ("retry_gap", [900002], {"target_stages": ["html"]})], respond_fixture02)
        cls.addClassCleanup(cls.pkg2.close)

    def assertInvalid(self, code, func, *args, **kwargs):
        with self.assertRaises(P.Invalid) as caught:
            func(*args, **kwargs)
        self.assertEqual(caught.exception.args[0], code)

    def copy_tree(self, src, name):
        dest = self.root / name
        shutil.copytree(src, dest)
        return dest

    def rewrite_zip(self, src, dst, transform):
        dst.parent.mkdir(parents=True, exist_ok=True)
        with zipfile.ZipFile(src, "r") as zin, zipfile.ZipFile(dst, "x") as zout:
            for name in zin.namelist():
                data = transform(name, zin.read(name))
                if data is not None:
                    zout.writestr(name, data)
        return dst

    # ------------------------------------------------------------------
    # R8 core: build, audit, replay zero-write, tamper rejection, rebuild.
    # ------------------------------------------------------------------
    def test_R8_build_series_replay_conflict_rebuild(self):
        target = self.root / "series-out"
        checksum = E.build_series([self.pkg1, self.pkg2], target, COMMIT)
        self.assertEqual(len(checksum), 64)
        manifest = E.audit_series(target, [self.pkg1, self.pkg2], checksum)
        self.assertEqual(manifest["task"], "local-only-series")
        self.assertEqual(manifest["series_format"], "steam-series-manifest-1")
        self.assertEqual(manifest["schema"], M.SCHEMA_V3)
        self.assertEqual(manifest["schema"], "rv-steam-local-3")
        self.assertEqual(manifest["protocol"], PROTOCOL)
        self.assertEqual(manifest["build_commit"], COMMIT)
        self.assertTrue(manifest["series_id"].startswith("steam-series-"))
        self.assertEqual(manifest["series_id"], E.series_id([self.pkg1, self.pkg2]))
        self.assertEqual([b["batch_id"] for b in manifest["included_batches"]],
                         ["fixture-01", "fixture-02"])
        self.assertEqual([b["archive_sha256"] for b in manifest["included_batches"]],
                         [self.pkg1.sha256, self.pkg2.sha256])
        self.assertEqual(manifest["included_batches"][0]["period"],
                         [P.iso(E1), P.iso(self.pkg1.control["stopped"])])
        self.assertEqual(sorted(manifest["records"]), sorted(E.TABLES))
        self.assertEqual(len(E.TABLES), 17)
        self.assertEqual(manifest["records"]["games"], 3)
        self.assertEqual(manifest["records"]["admissions"], 3)
        self.assertEqual(manifest["records"]["registry"], 4)
        self.assertFalse((target / "benchmark.json").exists())
        self.assertEqual(sorted(p.name for p in target.iterdir()),
                         sorted(["SHA256.txt", "csv", E.DB, E.MANIFEST, E.DICTIONARY]))

        db = sqlite3.connect(target / E.DB)
        self.addCleanup(db.close)
        columns = [r[1] for r in db.execute("PRAGMA table_info(registry)")]
        self.assertIn("catalog_present", columns)
        self.assertIn("catalog_absent_since", columns)
        self.assertIsNone(db.execute("SELECT catalog_present FROM registry LIMIT 1").fetchone()[0])
        self.assertEqual(tuple(db.execute("SELECT name FROM details WHERE appid=900001").fetchone()),
                         ("New Title",))
        self.assertEqual(db.execute(
            "SELECT batch_id FROM texts WHERE appid=900001 AND field='short_description'"
        ).fetchone()[0], "fixture-02")
        self.assertEqual(db.execute(
            "SELECT first_batch FROM admissions WHERE appid=900001").fetchone()[0], "fixture-01")
        self.assertEqual(db.execute(
            "SELECT first_batch FROM admissions WHERE appid=900004").fetchone()[0], "fixture-02")
        self.assertEqual(tuple(db.execute(
            "SELECT decision,next_queue FROM registry WHERE appid=900003").fetchone()),
            ("below_threshold", "rescan"))
        evidence = json.loads(db.execute(
            "SELECT first_evidence FROM admissions WHERE appid=900001").fetchone()[0])
        self.assertEqual({key: value["batch_id"] for key, value in evidence.items()},
                         {"all": "fixture-01", "english": "fixture-01",
                          "schinese": "fixture-01", "detail": "fixture-01"})
        active = [tuple(r) for r in db.execute(
            "SELECT tag,tag_rank FROM tags WHERE appid=900002 AND active=1 ORDER BY tag_rank")]
        self.assertEqual(active, [("Town", 1), ("Market", 2)])
        self.assertEqual(tuple(db.execute(
            "SELECT active,batch_id FROM tags WHERE appid=900002 AND tag='Cozy'").fetchone()),
            (0, "fixture-01"))
        self.assertEqual([tuple(r) for r in db.execute(
            "SELECT origin,name FROM aliases WHERE appid=900001 ORDER BY name")],
            [("appdetails", "A Cottage"), ("appdetails", "New Title")])
        read_only = E.open_ro(target / E.DB)
        try:
            self.assertTrue(E.dictionary(read_only).decode("utf-8")
                            .startswith("# Steam 累积库字段字典"))
        finally:
            read_only.close()

        # (a) Replaying either shard writes zero rows.
        before = db.total_changes
        self.assertEqual(M.apply_bundle(db, self.pkg1, reindex_after=False), 0)
        self.assertEqual(M.apply_bundle(db, self.pkg2, reindex_after=False), 0)
        self.assertEqual(db.total_changes, before)
        self.assertEqual(db.execute("SELECT count(*) FROM batches").fetchone()[0], 2)

        # (b1) One changed body byte fails the archive digest or member digest.
        def flip(name, data):
            if name.startswith("raw/") and data:
                return data[:-1] + bytes([data[-1] ^ 1])
            return data
        tampered = self.rewrite_zip(self.pkg1_zip, self.root / "tampered-body.zip", flip)
        self.assertInvalid("ARCHIVE_HASH", B.verify_bundle, tampered, self.pkg1.sha256)
        self.assertInvalid("MEMBER_HASH", B.verify_bundle, tampered, B.file_sha(tampered))

        # (b2) A valid alternative archive reusing batch_id fixture-01 with another digest:
        dfolder = self.root / "alt-01" / "ledger"
        alt_zip = self.root / "alt-01" / "fixture-01-alt.zip"
        alt = make_package(
            dfolder, alt_zip, "fixture-01", E2 + 3600,
            [("bench_c1", [900009], {})], respond_alt01)
        self.addCleanup(alt.close)
        self.assertNotEqual(alt.sha256, self.pkg1.sha256)
        before = db.total_changes
        self.assertInvalid("BATCH_CONFLICT", M.apply_bundle, db, alt, reindex_after=False)
        self.assertEqual(db.total_changes, before)
        self.assertEqual(db.execute("SELECT archive_sha256 FROM batches WHERE batch_id='fixture-01'")
                         .fetchone()[0], self.pkg1.sha256)
        # Auditing the release against a reswapped/alternate shard is refused too.
        self.assertInvalid("BATCH_CONFLICT", E.audit_series, target, [self.pkg1, alt])

        # (c) Rebuild from an empty database: per-table digests and every CSV row match.
        rebuilt = E.rebuild_series(target, [self.pkg1, self.pkg2], manifest)
        self.assertEqual(rebuilt["logical_tables"], len(E.TABLES))
        self.assertTrue(rebuilt["byte_identical"])
        self.assertEqual(rebuilt["sqlite_sha256"], B.file_sha(target / E.DB))
        with tempfile.TemporaryDirectory(dir=self.root) as tmp:
            fresh_path = Path(tmp) / "fresh.sqlite"
            counts = E.make_series_db(fresh_path, [self.pkg1, self.pkg2])
            self.assertEqual(counts, manifest["records"])
            fresh = E.open_ro(fresh_path)
            try:
                self.assertEqual(E.rows_digest(fresh), manifest["logical_sha256"])
                for table in E.TABLES:
                    self.assertEqual(E.csv_matches(fresh, table, target / "csv" / f"{table}.csv"),
                                     counts[table])
            finally:
                fresh.close()

        # Existing release directory is never overwritten or replaced.
        manifest_sha = B.file_sha(target / E.MANIFEST)
        self.assertInvalid("ALREADY_BUILT", E.build_series, [self.pkg1, self.pkg2], target, COMMIT)
        self.assertEqual(B.file_sha(target / E.MANIFEST), manifest_sha)
        self.assertEqual([p.name for p in self.root.iterdir() if p.name.startswith("S4_")], [])

    # ------------------------------------------------------------------
    # Audit rejections: missing shard, wrong digest, manifest/file tampering.
    # ------------------------------------------------------------------
    def test_audit_series_rejections(self):
        target = self.root / "series-reject"
        checksum = E.build_series([self.pkg1, self.pkg2], target, COMMIT)
        self.assertInvalid("SERIES_BATCHES", E.audit_series, target, [self.pkg1])
        self.assertInvalid("SERIES_EMPTY", E.audit_series, target, [])
        self.assertInvalid("BATCH_CONFLICT", E.audit_series, target,
                           [self.pkg1, self.pkg2, self.pkg2])
        self.assertInvalid("OUT_OF_ORDER", E.audit_series, target, [self.pkg2, self.pkg1])
        self.assertInvalid("MANIFEST_HASH", E.audit_series, target,
                           [self.pkg1, self.pkg2], "0" * 64)

        # Wrong archive digest recorded in the manifest (detached digest recomputed).
        wrong = self.copy_tree(target, "series-wrong-sha")
        mfile = wrong / E.MANIFEST
        doc = json.loads(mfile.read_bytes())
        doc["included_batches"][0]["archive_sha256"] = "0" * 64
        mfile.write_bytes(P.packed(doc))
        new_sha = B.file_sha(mfile)
        (wrong / E.DETACHED).write_text(f"{new_sha}  {E.MANIFEST}\n", encoding="utf-8",
                                        newline="\n")
        self.assertInvalid("BATCH_CONFLICT", E.audit_series, wrong, [self.pkg1, self.pkg2])

        # Manifest bytes changed without updating the detached digest.
        stale = self.copy_tree(target, "series-stale-detached")
        (stale / E.MANIFEST).write_bytes((stale / E.MANIFEST).read_bytes() + b"\n")
        self.assertInvalid("MANIFEST_HASH", E.audit_series, stale, [self.pkg1, self.pkg2])

        # A CSV file no longer matches the manifest inventory.
        csv_bad = self.copy_tree(target, "series-csv-tamper")
        csv_file = csv_bad / "csv" / "tags.csv"
        csv_file.write_bytes(csv_file.read_bytes() + b"extra\r\n")
        self.assertInvalid("FILE_HASH_csv/tags.csv", E.audit_series, csv_bad,
                           [self.pkg1, self.pkg2])

        # A missing packaged file is rejected.
        missing = self.copy_tree(target, "series-missing-file")
        (missing / "csv" / "gaps.csv").unlink()
        self.assertInvalid("SERIES_FILES", E.audit_series, missing, [self.pkg1, self.pkg2])

        # Manifest logical digests altered with a matching detached digest are caught.
        logic_bad = self.copy_tree(target, "series-logic-bad")
        mfile = logic_bad / E.MANIFEST
        doc = json.loads(mfile.read_bytes())
        doc["logical_sha256"]["games"] = "0" * 64
        mfile.write_bytes(P.packed(doc))
        new_sha = B.file_sha(mfile)
        (logic_bad / E.DETACHED).write_text(f"{new_sha}  {E.MANIFEST}\n", encoding="utf-8",
                                            newline="\n")
        self.assertInvalid("LOGICAL_HASH", E.audit_series, logic_bad, [self.pkg1, self.pkg2])
        self.assertEqual(checksum, B.file_sha(target / E.MANIFEST))

    # ------------------------------------------------------------------
    # F7b / F10.4 stage 5 offline regressions (in-process, no clean tree needed).
    # ------------------------------------------------------------------
    def series_args(self, **overrides):
        base = dict(
            command="build-series", plan=None, catalog=None, db=None, gap_filter=None,
            batch_id=None, retry_batch_id=None, out_dir=None, seeds=None, size=None,
            exclude_s1=False, prefix=None, shard_size=None, cohort=None, archive_sha=None,
            s1_baseline=False, archives=None, archive_list=None, ledger=None, target=None,
            manifest_sha=None, shard_id=None, shard_index=None, shard_total=None, index=None,
            shard_limit=None)
        base.update(overrides)
        return SimpleNamespace(**base)

    def test_f7b_build_releases_readers_and_lineage_streams_text_once(self):
        target = self.root / "series-f7b"
        readers = [V.open_v2_archive(self.pkg1_zip), V.open_v2_archive(self.pkg2_zip)]
        self.addCleanup(lambda: [reader.close() for reader in readers])
        original_audit = E.audit_series
        seen = []

        def checking_audit(target_dir, bundles, expected=None):
            seen.append([getattr(bundle, "_zip", "missing") for bundle in bundles])
            return original_audit(target_dir, bundles, expected)

        with patch.object(E, "audit_series", side_effect=checking_audit):
            checksum = E.build_series(readers, target, COMMIT)
        self.assertEqual(len(checksum), 64)
        # At audit entry the first set of v2 readers was already closed (no second open
        # set coexisting with live ZIP handles); closed readers reopen lazily afterwards.
        self.assertEqual(seen, [[None, None]])
        self.assertTrue(E.audit_series(target, readers, checksum)["series_id"].startswith(
            "steam-series-"))
        self.assertTrue(readers[0].body(readers[0].attempts[0]))

        db = E.open_ro(target / E.DB)
        self.addCleanup(db.close)
        bundle_map = {reader.batch_id: reader for reader in readers}
        indexes = {reader.batch_id: {a["seq"]: a for a in reader.attempts}
                   for reader in readers}
        groups = [tuple(row) for row in db.execute(
            "SELECT appid,batch_id,seq,count(*) FROM texts "
            "GROUP BY appid,batch_id,seq ORDER BY appid,batch_id,seq")]
        self.assertGreaterEqual(len(groups), 2)
        self.assertTrue(all(row[3] == 3 for row in groups))
        original_body = B.BundleReader.body
        calls = Counter()

        def counting_body(reader, attempt):
            calls[(reader.batch_id, attempt["seq"])] += 1
            return original_body(reader, attempt)

        with patch.object(B.BundleReader, "body", counting_body):
            E._check_texts(db, bundle_map, indexes)
        # Each detail is unpacked once for all three text fields of its group.
        self.assertEqual(sum(calls.values()), len(groups))
        for _appid, batch, seq, _fields in groups:
            self.assertEqual(calls[(batch, seq)], 1)

        class StreamOnlyRequests:
            """Fail if lineage loads the whole requests table with fetchall()."""

            def __init__(self, inner):
                self._inner = inner

            def execute(self, sql, params=()):
                cursor = self._inner.execute(sql, params)
                if "FROM requests ORDER BY" in sql:
                    class Cursor:
                        def __iter__(self_cursor):
                            return iter(cursor)

                        def fetchall(self_cursor):
                            raise AssertionError("requests must be streamed")

                        def __getattr__(self_cursor, name):
                            return getattr(cursor, name)
                    return Cursor()
                return cursor

            def __getattr__(self, name):
                return getattr(self._inner, name)

        E.check_lineage_series(StreamOnlyRequests(db), bundle_map)

    def test_f10_4_archive_sidecar_or_explicit_digest_required(self):
        orphan = self.root / "orphan-copy.zip"
        shutil.copyfile(self.pkg1_zip, orphan)
        self.assertFalse(orphan.with_name(orphan.name + ".sha256").exists())
        with self.assertRaises(P.Invalid) as caught:
            V.open_v2_archive(orphan)
        self.assertEqual(caught.exception.args[0], "ARCHIVE_DIGEST")
        explicit = V.open_v2_archive(orphan, self.pkg1.sha256)
        self.addCleanup(explicit.close)
        self.assertEqual((explicit.sha256, len(explicit.attempts)),
                         (self.pkg1.sha256, len(self.pkg1.attempts)))
        with patch.object(V, "worktree_head", return_value=COMMIT):
            with self.assertRaises(P.Invalid) as caught:
                V.series_check(self.series_args(
                    archives=[str(orphan)], target=str(self.root / "orphan-target")))
            self.assertEqual(caught.exception.args[0], "ARCHIVE_DIGEST")
            self.assertFalse((self.root / "orphan-target").exists())
            # Explicit pinned digest through the CLI path works without a sidecar.
            built = V.series_check(self.series_args(
                archives=[str(orphan)], archive_sha=self.pkg1.sha256,
                target=str(self.root / "orphan-explicit")))
            self.assertEqual(built["included_batches"][0]["archive_sha256"],
                             self.pkg1.sha256)
            self.assertTrue((self.root / "orphan-explicit" / E.MANIFEST).is_file())
            # A sidecar with the wrong file name is rejected as before.
            bad_side = self.root / "orphan-bad.zip"
            shutil.copyfile(self.pkg1_zip, bad_side)
            bad_side.with_name(bad_side.name + ".sha256").write_text(
                f"{self.pkg1.sha256}  someone-else.zip\n", encoding="utf-8")
            with self.assertRaises(P.Invalid) as caught:
                V.open_v2_archive(bad_side)
            self.assertEqual(caught.exception.args[0], "DETACHED_HASH")

    def test_archive_list_matches_ordered_archives(self):
        manual_target = self.root / "series-manual"
        list_target = self.root / "series-list"
        archive_list = self.root / "archives.txt"
        # Relative entries resolve against the list file's folder; blanks and # comments skip.
        lines = ["# ordered v2 shards", "", "  fixture-01.zip  ",
                 "# second shard follows", "fixture-02.zip", ""]
        archive_list.write_text("\n".join(lines), encoding="utf-8")
        with patch.object(V, "worktree_head", return_value=COMMIT):
            manual = V.series_check(self.series_args(
                archives=[str(self.pkg1_zip), str(self.pkg2_zip)],
                target=str(manual_target)))
            listed = V.series_check(self.series_args(
                archive_list=str(archive_list), target=str(list_target)))
        for key in ("series_id", "build_commit", "script_commit", "schema",
                    "included_batches"):
            self.assertEqual(listed[key], manual[key], key)
        m1 = json.loads((manual_target / E.MANIFEST).read_bytes())
        m2 = json.loads((list_target / E.MANIFEST).read_bytes())
        self.assertEqual({k: v for k, v in m1.items() if k != "generated_at"},
                         {k: v for k, v in m2.items() if k != "generated_at"})
        # Order in the list is honoured: reversed order is refused as OUT_OF_ORDER.
        reversed_list = self.root / "archives-reversed.txt"
        reversed_list.write_text("fixture-02.zip\nfixture-01.zip\n", encoding="utf-8")
        with patch.object(V, "worktree_head", return_value=COMMIT):
            with self.assertRaises(P.Invalid) as caught:
                V.series_check(self.series_args(
                    archive_list=str(reversed_list),
                    target=str(self.root / "series-reversed")))
        self.assertEqual(caught.exception.args[0], "OUT_OF_ORDER")
        # audit/rebuild accept the same list; mixing --archive and --archive-list is refused.
        with patch.object(V, "worktree_head", return_value=COMMIT):
            audited = V.series_check(self.series_args(
                command="audit-series", archive_list=str(archive_list),
                target=str(list_target)))
            rebuilt = V.series_check(self.series_args(
                command="rebuild-series", archive_list=str(archive_list),
                target=str(list_target)))
            with self.assertRaises(P.Invalid) as caught:
                V.series_check(self.series_args(
                    command="audit-series", archives=[str(self.pkg1_zip)],
                    archive_list=str(archive_list), target=str(list_target)))
        self.assertEqual(audited["series_id"], m1["series_id"])
        self.assertTrue(rebuilt["rebuilt"]["logical_tables"])
        self.assertEqual(caught.exception.args[0], "ARCHIVE_ARGS")
        # Missing list or list left empty after comments gives explicit failures.
        with self.assertRaises(P.Invalid) as caught:
            V.read_archive_list(self.root / "no-such-list.txt")
        self.assertEqual(caught.exception.args[0], "ARCHIVE_LIST")
        empty_list = self.root / "empty.txt"
        empty_list.write_text("# nothing\n\n", encoding="utf-8")
        with patch.object(V, "worktree_head", return_value=COMMIT):
            with self.assertRaises(P.Invalid) as caught:
                V.series_check(self.series_args(
                    archive_list=str(empty_list), target=str(self.root / "series-empty")))
        self.assertEqual(caught.exception.args[0], "ARCHIVE_REQUIRED")

    # ------------------------------------------------------------------
    # New offline CLI commands (requires a clean committed worktree).
    # ------------------------------------------------------------------
    def cli(self, *args):
        return subprocess.run(
            [sys.executable, "-I", "-B", "-X", "utf8", str(ROOT / "steam" / "verify.py"),
             *args], cwd=ROOT, capture_output=True, text=True, encoding="utf-8")

    def test_verify_cli_series_commands(self):
        status = subprocess.run(["git", "status", "--porcelain"], cwd=ROOT,
                                capture_output=True, text=True, encoding="utf-8").stdout.strip()
        self.assertEqual(status, "", "new CLI commands require a clean committed worktree")
        head = subprocess.run(["git", "rev-parse", "HEAD"], cwd=ROOT,
                              capture_output=True, text=True, encoding="utf-8").stdout.strip()
        self.assertRegex(head, r"^[0-9a-f]{40}$")

        # An unsealed cli ledger for the seal-shard command.
        cli_folder = self.root / "cli-ledger"
        cfg = BATCH.BatchConfig.from_dict(config_dict(batch_id="cli-shard"))
        L.create(cli_folder, E1, 0.0, config=cfg)
        db = L.connect(cli_folder)
        try:
            with db:
                L.add_sample(db, "bench_c1", [920001])
        finally:
            db.close()

        def respond_cli(job):
            if job["stage"] == "review":
                counts = (205, 120, 30)
                return dict(latency=0.02, wire=review_wire(counts[P.LANGS.index(job["arg"])]))
            if job["stage"] == "detail":
                return dict(latency=0.02, wire=detail_wire(job["appid"], name="CLI Title"))
            return dict(latency=0.02, wire=html_wire(job["appid"], ("Cozy", "Town")))

        self.assertEqual(simulate(cli_folder, cfg, respond_cli), "DONE")
        shard_zip = self.root / "cli-shard.zip"

        proc = self.cli("seal-shard", "--ledger", str(cli_folder), "--target", str(shard_zip))
        self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
        sealed = json.loads(proc.stdout)
        self.assertEqual(sealed["script_commit"], head)
        self.assertEqual(sealed["archive_script_commit"], head)
        self.assertEqual(sealed["batch_id"], "cli-shard")
        self.assertEqual(sealed["attempts"], 5)
        self.assertTrue(shard_zip.is_file())
        again = self.cli("seal-shard", "--ledger", str(cli_folder), "--target", str(shard_zip))
        self.assertEqual(again.returncode, 2)
        self.assertTrue(again.stdout.startswith("STOP ALREADY_SEALED"), again.stdout)

        proc = self.cli("metrics-shard", "--archive", str(shard_zip))
        self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
        metrics = json.loads(proc.stdout)
        self.assertEqual(metrics["script_commit"], head)
        self.assertEqual(metrics["batch_id"], "cli-shard")
        self.assertEqual(metrics["archive_sha256"], B.file_sha(shard_zip))
        self.assertEqual(metrics["concurrency"]["configured_concurrency"], 1)
        self.assertEqual(metrics["concurrency"]["peak_concurrency"], 1)
        self.assertEqual(metrics["concurrency"]["attempts"], 5)
        self.assertEqual(metrics["concurrency"]["valid"], 5)

        cli_target = self.root / "cli-series"
        proc = self.cli("build-series", "--archive", str(self.pkg1_zip),
                        "--archive", str(self.pkg2_zip), "--target", str(cli_target))
        self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
        built = json.loads(proc.stdout)
        self.assertEqual(built["build_commit"], head)
        self.assertEqual(built["script_commit"], head)
        self.assertEqual(built["schema"], "rv-steam-local-3")
        self.assertEqual(built["series_id"], E.series_id([self.pkg1, self.pkg2]))
        self.assertTrue((cli_target / E.MANIFEST).is_file())
        again = self.cli("build-series", "--archive", str(self.pkg1_zip),
                         "--archive", str(self.pkg2_zip), "--target", str(cli_target))
        self.assertEqual(again.returncode, 2)
        self.assertTrue(again.stdout.startswith("STOP ALREADY_BUILT"), again.stdout)

        proc = self.cli("audit-series", "--archive", str(self.pkg1_zip),
                        "--archive", str(self.pkg2_zip), "--target", str(cli_target))
        self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
        audited = json.loads(proc.stdout)
        self.assertEqual(audited["script_commit"], head)
        self.assertEqual(audited["build_commit"], head)
        self.assertEqual(audited["schema"], "rv-steam-local-3")
        self.assertEqual(audited["records"]["games"], 3)
        self.assertEqual(len(audited["included_batches"]), 2)

        proc = self.cli("rebuild-series", "--archive", str(self.pkg1_zip),
                        "--archive", str(self.pkg2_zip), "--target", str(cli_target))
        self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
        rebuilt = json.loads(proc.stdout)
        self.assertEqual(rebuilt["script_commit"], head)
        self.assertEqual(rebuilt["rebuilt"]["logical_tables"], len(E.TABLES))
        self.assertTrue(rebuilt["rebuilt"]["byte_identical"])

        catalog = self.root / "catalog.json"
        catalog.write_text(json.dumps([105, 101, 104, 102, 103]), encoding="utf-8")
        plans_dir = self.root / "cli-plans"
        proc = self.cli("plan", "--catalog", str(catalog), "--shard-size", "2",
                        "--prefix", "cli-plan", "--out-dir", str(plans_dir))
        self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
        planned = json.loads(proc.stdout)
        self.assertEqual(planned["kind"], "full-shards")
        self.assertEqual(planned["shard_total"], 3)
        self.assertEqual([p["count"] for p in planned["plans"]], [2, 2, 1])
        self.assertEqual([p["first_appid"] for p in planned["plans"]], [101, 103, 105])
        self.assertEqual(planned["script_commit"], head)
        for item in planned["plans"]:
            self.assertTrue(Path(item["path"]).is_file())
        first_plan = plans_dir / "cli-plan-001.json"
        proc = self.cli("plan", "--plan", str(first_plan))
        self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
        inspected = json.loads(proc.stdout)
        self.assertEqual(inspected["kind"], "shard")
        self.assertEqual(inspected["count"], 2)
        self.assertEqual(inspected["plan_sha256"], B.file_sha(first_plan))
        self.assertEqual(inspected["script_commit"], head)
        again = self.cli("plan", "--catalog", str(catalog), "--shard-size", "2",
                         "--prefix", "cli-plan", "--out-dir", str(plans_dir))
        self.assertEqual(again.returncode, 2)
        self.assertTrue(again.stdout.startswith("STOP PLAN_EXISTS"), again.stdout)

        # Incremental plan against the newly built cumulative database (read-only).
        all_catalog = self.root / "catalog-inc.json"
        all_catalog.write_text(json.dumps([900001, 900002, 900004, 900099]), encoding="utf-8")
        proc = self.cli("plan", "--db", str(cli_target / E.DB), "--catalog", str(all_catalog),
                        "--batch-id", "cli-inc")
        self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
        incremental = json.loads(proc.stdout)
        self.assertEqual(incremental["kind"], "incremental")
        self.assertEqual(incremental["counts"],
                         {"update": 3, "rescan": 1, "new": 1, "retry_gap": 0})
        self.assertEqual(incremental["source"]["admissions"], 3)
        self.assertEqual(incremental["script_commit"], head)
        for suffix in ("-wal", "-shm", "-journal"):
            self.assertFalse((cli_target / (E.DB + suffix)).exists())


def peak_working_set_mib():
    """Process peak working set on Windows (includes SQLite C memory); None elsewhere."""
    if os.name != "nt":
        return None
    try:
        import ctypes
        from ctypes import wintypes

        class Counters(ctypes.Structure):
            _fields_ = [
                ("cb", wintypes.DWORD), ("PageFaultCount", wintypes.DWORD),
                ("PeakWorkingSetSize", ctypes.c_size_t),
                ("WorkingSetSize", ctypes.c_size_t),
                ("QuotaPeakPagedPoolUsage", ctypes.c_size_t),
                ("QuotaPagedPoolUsage", ctypes.c_size_t),
                ("QuotaPeakNonPagedPoolUsage", ctypes.c_size_t),
                ("QuotaNonPagedPoolUsage", ctypes.c_size_t),
                ("PagefileUsage", ctypes.c_size_t),
                ("PeakPagefileUsage", ctypes.c_size_t)]

        kernel32 = ctypes.windll.kernel32
        psapi = ctypes.windll.psapi
        kernel32.GetCurrentProcess.restype = wintypes.HANDLE
        psapi.GetProcessMemoryInfo.argtypes = [wintypes.HANDLE, ctypes.POINTER(Counters),
                                               wintypes.DWORD]
        psapi.GetProcessMemoryInfo.restype = wintypes.BOOL
        counters = Counters()
        counters.cb = ctypes.sizeof(counters)
        if not psapi.GetProcessMemoryInfo(kernel32.GetCurrentProcess(),
                                          ctypes.byref(counters), counters.cb):
            return None
        return round(counters.PeakWorkingSetSize / 1024 ** 2, 1)
    except Exception:
        return None


VOCAB = (
    "farm game world build play story indie action adventure cozy town market city river "
    "forest mountain island harbor garden kitchen workshop engine puzzle mystery quest hero "
    "journey magic sword shield dragon castle village trader harvest season winter summer "
    "autumn spring night morning light shadow fire water earth wind stone wood iron gold "
    "silver bronze copper crystal emerald ruby sapphire meadow orchard bakery tavern library "
    "temple tower bridge road trail valley canyon desert ocean beach cave dungeon throne "
    "kingdom empire colony station planet galaxy robot pilot captain sailor merchant farmer "
    "builder painter singer dancer runner rider hunter gatherer explorer scholar teacher"
).split()
# Document prevalence of the five neutral probe words measured read-only on the signed
# 138-title S1 sample: game 104/138, world 69/138, play 59/138, build 32/138, farm 1/138.
# Synthetic probe words are injected at these rates over a filler vocabulary so the
# benchmark does not saturate every query with nearly all 28k documents.
PROBE_DOC_RATES = (("game", 0.75), ("world", 0.50), ("play", 0.43),
                   ("build", 0.23), ("farm", 0.01))
FILLER_VOCAB = tuple(word for word in VOCAB if word not in dict(PROBE_DOC_RATES))
TAG_POOL = (
    "Indie Action Adventure Cozy Story Rich Singleplayer Multiplayer RPG Simulation Strategy "
    "Puzzle Platformer Horror Survival Fantasy Sci-Fi Pixel Graphics Atmospheric Relaxing "
    "Funny Cute Colorful Sandbox Crafting Building Farming Open World Exploration Mystery "
    "Dungeons Dragons Magic Music Rhythm Sports Racing Card Board Classic Retro 2D 3D "
    "Early Access Free to Play Female Protagonist Space Aliens Robots Time Travel"
).split()


class ScaleOffline(unittest.TestCase):
    """Full-scale offline benchmark; gated by RV_RUN_SCALE_OFFLINE=1 and auto-cleaned."""

    @unittest.skipUnless(os.environ.get("RV_RUN_SCALE_OFFLINE") == "1",
                         "set RV_RUN_SCALE_OFFLINE=1 to run the 28k full-scale offline benchmark")
    def test_full_scale_offline_benchmark(self):
        total_games = int(os.environ.get("RV_SCALE_GAMES", "28000"))
        scratch = L.BASE / "_scratch"
        scratch.mkdir(exist_ok=True)
        batch_id = "scale-fixture"
        base_epoch = 1796000000.0
        archive_sha = hashlib.sha256(b"scale-archive").hexdigest()
        table_counts = {}

        with tempfile.TemporaryDirectory(prefix="S4_scale_", dir=scratch) as tmp:
            root = Path(tmp)
            db_path = root / "steam.sqlite"
            csv_dir = root / "csv"
            csv_dir.mkdir()
            rng = random.Random(20261222)
            db = sqlite3.connect(db_path)
            try:
                started = time.perf_counter()
                M.initialize(db, schema=M.SCHEMA_V3)
                db.execute("PRAGMA synchronous=FULL")
                schema_seconds = time.perf_counter() - started
                db.execute("BEGIN")
                db.execute("INSERT INTO batches VALUES(?,?,?,?,?,?,?,?,?)",
                           (batch_id, "Steam", M.SCHEMA_V3, PROTOCOL, COMMIT, archive_sha,
                            P.iso(base_epoch), P.iso(base_epoch + 3600), "DONE"))
                chunk = 250
                load_start = time.perf_counter()
                for first in range(1, total_games + 1, chunk):
                    last = min(total_games, first + chunk - 1)
                    observations, registry, admissions, details = [], [], [], []
                    aliases, companies, classifications, texts = [], [], [], []
                    tags, reviews, statuses, requests = [], [], [], []
                    for i in range(first, last + 1):
                        appid = 700000 + i
                        stamp = P.iso(base_epoch + i)
                        earlier = P.iso(base_epoch + i - 1)
                        name = f"Synthetic Game {i:05d}"
                        s_all, s_en, s_zh, s_detail, s_html = (
                            (i - 1) * 5 + k for k in (1, 2, 3, 4, 5))
                        total_all = 205 + (i % 90)
                        total_en = 100 + (i % 30)
                        total_zh = 15 + (i % 20)
                        pos_all = int(total_all * 0.85)
                        pos_en = total_en - (i % 5)
                        pos_zh = total_zh - (i % 4)
                        counts = {"all": (total_all, pos_all),
                                  "english": (total_en, pos_en),
                                  "schinese": (total_zh, pos_zh)}
                        evidence = {
                            "all": {"batch_id": batch_id, "seq": s_all, "at": stamp,
                                    "counts": {"total_reviews": total_all,
                                               "total_positive": pos_all,
                                               "total_negative": total_all - pos_all}},
                            "english": {"batch_id": batch_id, "seq": s_en, "at": stamp,
                                        "counts": {"total_reviews": total_en,
                                                   "total_positive": pos_en,
                                                   "total_negative": total_en - pos_en}},
                            "schinese": {"batch_id": batch_id, "seq": s_zh, "at": stamp,
                                         "counts": {"total_reviews": total_zh,
                                                    "total_positive": pos_zh,
                                                    "total_negative": total_zh - pos_zh}},
                            "detail": {"batch_id": batch_id, "seq": s_detail, "at": stamp,
                                       "gate": "eligible", "type": "game",
                                       "release": {"date": "12 Jan 2015",
                                                   "coming_soon": False}}}
                        observations.append((batch_id, "scale", appid, stamp,
                                             hashlib.sha256(f"obs-{appid}".encode()).hexdigest(),
                                             "all", "eligible", "admitted"))
                        registry.append((appid, name, None, None, 1700000000 + i, i,
                                         stamp, stamp, batch_id, "scale", "all", "eligible",
                                         "admitted", "update",
                                         f"https://{P.STORE}/app/{appid}/?l=english", 1, None))
                        admissions.append((appid, "all", total_all, total_en, total_zh,
                                           batch_id, "scale", stamp,
                                           P.packed(evidence).decode()))
                        details.append((appid, name, "game", 0, "12 Jan 2015", "2015-01-12",
                                        "0",
                                        '{"adult_signal_sources":[],"content_descriptors":null,'
                                        '"ratings":null}', None, 0, 0, 0, stamp, batch_id,
                                        s_detail))
                        aliases.append((appid, name, "appdetails", stamp, stamp, batch_id,
                                        s_detail))
                        if i % 5 == 0:
                            aliases.append((appid, f"Old Title {i:05d}", "appdetails",
                                            earlier, earlier, batch_id, s_detail))
                        companies.append((appid, "developers", 1, f"Studio {i % 500}",
                                          batch_id, s_detail))
                        if i % 7 == 0:
                            companies.append((appid, "developers", 2, "Second Studio",
                                              batch_id, s_detail))
                        companies.append((appid, "publishers", 1, f"Publisher {i % 300}",
                                          batch_id, s_detail))
                        classifications.extend([
                            (appid, "genres", 1, "1", "Action", batch_id, s_detail),
                            (appid, "genres", 2, "23", "Indie", batch_id, s_detail),
                            (appid, "categories", 1, "2", "Single-player", batch_id, s_detail),
                            (appid, "categories", 2, "22", "Steam Achievements", batch_id,
                             s_detail),
                            (appid, "categories", 3, "23", "Steam Cloud", batch_id, s_detail)])
                        fields = [[rng.choice(FILLER_VOCAB) for _ in range(16)],
                                  [rng.choice(FILLER_VOCAB) for _ in range(105)],
                                  [rng.choice(FILLER_VOCAB) for _ in range(70)],
                                  [rng.choice(FILLER_VOCAB) for _ in range(75)]]
                        for word, rate in PROBE_DOC_RATES:
                            if rng.random() < rate:
                                which = rng.choices((0, 1, 3), weights=(1, 3, 4))[0]
                                fields[which].insert(
                                    rng.randrange(len(fields[which]) + 1), word)
                        short = " ".join(fields[0])
                        about_a = " ".join(fields[1])
                        detail_a = " ".join(fields[2])
                        detail_b = " ".join(fields[3])
                        for field, raw, plain in (
                                ("short_description", short, short),
                                ("about_the_game", f"<p>{about_a}</p>", about_a),
                                ("detailed_description",
                                 f"<p>{detail_a}</p><p>{detail_b}</p>",
                                 detail_a + "\n" + detail_b)):
                            missing = int(field == "detailed_description" and i % 100 == 0)
                            texts.append((appid, field, raw, plain,
                                          f"/{appid}/data/{field}", stamp, batch_id, s_detail,
                                          missing))
                        start_tag = i % (len(TAG_POOL) - 10)
                        for rank in range(1, 11):
                            tag = TAG_POOL[(start_tag + rank) % len(TAG_POOL)]
                            tags.append((appid, tag, rank, 1, stamp, batch_id, s_html, stamp,
                                         batch_id, s_html))
                        if i % 2 == 0:
                            tags.append((appid, "Legacy Tag", 11, 0, earlier, batch_id,
                                         s_html, earlier, batch_id, s_html))
                        for lang, seq in (("all", s_all), ("english", s_en),
                                          ("schinese", s_zh)):
                            total, positive = counts[lang]
                            negative = total - positive
                            reviews.append((appid, lang, total, positive, negative,
                                            positive / total, "OK", stamp, batch_id, seq))
                        for stage, arg, seq in (
                                ("review", "all", s_all), ("review", "english", s_en),
                                ("review", "schinese", s_zh), ("detail", "english", s_detail),
                                ("html", "english", s_html)):
                            statuses.append((appid, stage, arg, "OK", None, stamp, batch_id,
                                             seq, stamp, batch_id, seq))
                        for stage, arg, seq in (
                                ("review", "all", s_all), ("review", "english", s_en),
                                ("review", "schinese", s_zh), ("detail", "english", s_detail),
                                ("html", "english", s_html)):
                            wire_sha = hashlib.sha256(f"wire-{seq}".encode()).hexdigest()
                            body_sha = hashlib.sha256(f"body-{seq}".encode()).hexdigest()
                            requests.append((batch_id, seq, "scale", appid, stage, arg, 1,
                                             200, None, stamp, 800 + seq % 400, wire_sha,
                                             f"raw/{seq:06d}.body", body_sha))
                    db.executemany("INSERT INTO observations VALUES(?,?,?,?,?,?,?,?)",
                                   observations)
                    db.executemany("INSERT INTO registry VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                                   registry)
                    db.executemany("INSERT INTO admissions VALUES(?,?,?,?,?,?,?,?,?)", admissions)
                    db.executemany("INSERT INTO details VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                                   details)
                    db.executemany("INSERT INTO aliases VALUES(?,?,?,?,?,?,?)", aliases)
                    db.executemany("INSERT INTO companies VALUES(?,?,?,?,?,?)", companies)
                    db.executemany("INSERT INTO classifications VALUES(?,?,?,?,?,?,?)",
                                   classifications)
                    db.executemany("INSERT INTO texts VALUES(?,?,?,?,?,?,?,?,?)", texts)
                    db.executemany("INSERT INTO tags VALUES(?,?,?,?,?,?,?,?,?,?)", tags)
                    db.executemany("INSERT INTO reviews VALUES(?,?,?,?,?,?,?,?,?,?)", reviews)
                    db.executemany("INSERT INTO stage_status VALUES(?,?,?,?,?,?,?,?,?,?,?)",
                                   statuses)
                    db.executemany("INSERT INTO requests VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                                   requests)
                db.execute(E.GAPS_SQL)
                db.commit()
                load_seconds = time.perf_counter() - load_start
                for table in E.TABLES:
                    table_counts[table] = db.execute(
                        f"SELECT count(*) FROM {table}").fetchone()[0]
                db_bytes_before = db_path.stat().st_size
                reindex_start = time.perf_counter()
                M.reindex(db)
                reindex_seconds = time.perf_counter() - reindex_start
                db_bytes = db_path.stat().st_size
            finally:
                db.close()

            ro = E.open_ro(db_path)
            try:
                words = ("farm", "game", "world", "build", "play")
                timings, hits = [], 0
                for i in range(50):
                    word = words[i % len(words)]
                    t = time.perf_counter()
                    found = M.locate(ro, word, limit=5)
                    timings.append((time.perf_counter() - t) * 1000)
                    hits += len(found)
                p50 = statistics.median(timings)
                p95 = R.pct(timings, .95)
                match_docs = {}
                for word in words:
                    filt = "{" + " ".join(M.FIELDS) + '} : "' + word + '"'
                    match_docs[word] = ro.execute(
                        "SELECT count(*) FROM game_fts WHERE game_fts MATCH ?",
                        (filt,)).fetchone()[0]
                csv_start = time.perf_counter()
                csv_detail = {}
                for table in E.TABLES:
                    t = time.perf_counter()
                    path = csv_dir / f"{table}.csv"
                    rows = E.write_table(ro, table, path)
                    csv_detail[table] = dict(rows=rows, bytes=path.stat().st_size,
                                             seconds=round(time.perf_counter() - t, 3))
                    self.assertEqual(rows, table_counts[table])
                csv_seconds = time.perf_counter() - csv_start
                digest_start = time.perf_counter()
                logical = E.rows_digest(ro)
                digest_seconds = time.perf_counter() - digest_start
                self.assertEqual(len(logical), len(E.TABLES))
            finally:
                ro.close()
            peak_mib = peak_working_set_mib()
            readings = dict(
                games=total_games, tables=len(E.TABLES),
                schema_seconds=round(schema_seconds, 3),
                load_seconds=round(load_seconds, 3),
                build_seconds=round(schema_seconds + load_seconds, 3),
                db_bytes_before_reindex=db_bytes_before,
                db_bytes=db_bytes, db_mib=round(db_bytes / 1024 ** 2, 1),
                reindex_seconds=round(reindex_seconds, 3),
                locate_lookups=50, locate_p50_ms=round(p50, 3),
                locate_p95_ms=round(p95, 3), locate_max_ms=round(max(timings), 3),
                locate_hits=hits, locate_match_docs=match_docs,
                locate_first5_ms=[round(t, 3) for t in timings[:5]],
                csv_seconds=round(csv_seconds, 3),
                csv_total_bytes=sum(v["bytes"] for v in csv_detail.values()),
                csv_total_mib=round(sum(v["bytes"] for v in csv_detail.values()) / 1024 ** 2, 1),
                csv_total_rows=sum(v["rows"] for v in csv_detail.values()),
                csv_tables=csv_detail,
                logical_digest_seconds=round(digest_seconds, 3),
                table_counts=table_counts,
                peak_working_set_mib=peak_mib)
            print("SCALE_OFFLINE_READINGS=" + P.packed(readings).decode())
            ScaleOffline.last_readings = readings
            self.assertLess(p95, 100.0, "locate P95 gate is 100 ms")
            if peak_mib is not None:
                self.assertLess(peak_mib, 2048.0, "peak working set gate is 2 GiB")


class F2RecoverySeries(unittest.TestCase):
    """F2 regression (1): a shard stopped by COUNT leaves NOT_STARTED rows that
    plan_incremental recovers in full instead of sinking them into unclassified."""

    def test_f2_count_shard_not_started_recovered_by_plan_incremental(self):
        scratch = L.BASE / "_scratch"
        scratch.mkdir(exist_ok=True)
        tmp = tempfile.TemporaryDirectory(dir=scratch)
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        ids = [9101, 9102, 9103, 9104, 9105]
        cfg = BATCH.BatchConfig.from_dict(config_dict(
            batch_id="f2-count", mode="bench", max_calls=2, concurrency=1,
            review_min_gap_s=0.05, store_min_gap_s=0.05))
        folder = root / "f2-ledger"
        L.create(folder, E1, 0.0, config=cfg)
        db = L.connect(folder)
        try:
            with db:
                L.add_sample(db, "bench_c1", ids)
        finally:
            db.close()
        self.assertEqual(simulate(folder, cfg, lambda job: dict(latency=0.0,
                                                                 wire=review_wire(50))), "COUNT")
        reader = B.seal_shard(folder, root / "f2.zip", script_commit=COMMIT)
        self.addCleanup(reader.close)
        self.assertEqual([a["appid"] for a in reader.attempts], ids[:2])
        dbfile = root / "f2-series.sqlite"
        counts = E.make_series_db(dbfile, [reader])
        self.assertEqual(counts["registry"], 5)
        self.assertEqual(counts["admissions"], 0)
        con = sqlite3.connect(dbfile)
        try:
            rows = dict(con.execute(
                "SELECT appid,decision||'/'||next_queue FROM registry ORDER BY appid"))
        finally:
            con.close()
        self.assertEqual(rows, {9101: "below_threshold/rescan", 9102: "below_threshold/rescan",
                                9103: "not_started/new", 9104: "not_started/new",
                                9105: "not_started/new"})
        plan = PLAN.plan_incremental(str(dbfile), ids)
        self.assertEqual(plan.counts,
                         {"update": 0, "rescan": 2, "new": 3, "retry_gap": 0})
        self.assertEqual([item["appid"] for item in plan.new], [9103, 9104, 9105])
        self.assertEqual(plan.unclassified, ())
        self.assertEqual(plan.source["unclassified"], 0)
        self.assertIsNotNone(plan.incremental)
        # Every sampled AppID is recovered into exactly one base queue.
        queued = [item["appid"] for cohort in ("update", "rescan", "new")
                  for item in plan.cohorts[cohort]]
        self.assertEqual(sorted(queued), ids)


class F5PureV2Series(unittest.TestCase):
    """F5 regression: pure v2 multi-shard series keep directory metadata and the
    down-listing signal; a CHECK batch with a successful tail still counts as complete."""

    def setUp(self):
        scratch = L.BASE / "_scratch"
        scratch.mkdir(exist_ok=True)
        self.tmp = tempfile.TemporaryDirectory(dir=scratch)
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)

    def make_bundle(self, batch_id, start, samples, respond, *, fetch_catalog=False,
                    max_calls=200):
        cfg = BATCH.BatchConfig.from_dict(config_dict(
            batch_id=batch_id, mode="bench", fetch_catalog=fetch_catalog,
            max_calls=max_calls, concurrency=1, window_seconds=3600, reserve_seconds=45))
        folder = self.root / ("ledger-" + batch_id)
        L.create(folder, start, 0.0, config=cfg)
        db = L.connect(folder)
        try:
            with db:
                for cohort, ids, options in samples:
                    L.add_sample(db, cohort, ids, **options)
        finally:
            db.close()
        outcome = simulate(folder, cfg, respond)
        reader = B.seal_shard(folder, self.root / (batch_id + ".zip"), script_commit=COMMIT)
        self.addCleanup(reader.close)
        return outcome, reader, cfg

    def test_f5_pure_v2_multi_shard_directory_projection(self):
        start = epoch("2026-11-30T00:00:00Z")
        cat1 = [dict(appid=101, name="Alpha", last_modified=101, price_change_number=1),
                dict(appid=102, name="Beta", last_modified=102, price_change_number=1),
                dict(appid=103, name="   ", last_modified=103, price_change_number=1),
                dict(appid=104, name="Delta", last_modified=104, price_change_number=1),
                dict(appid=105, name="Epsilon", last_modified=105, price_change_number=1)]
        cat3 = [dict(appid=101, name="Alpha", last_modified=301, price_change_number=3),
                dict(appid=102, name="Beta", last_modified=302, price_change_number=3),
                dict(appid=103, name="   ", last_modified=303, price_change_number=3),
                dict(appid=105, name="Epsilon", last_modified=305, price_change_number=3),
                dict(appid=106, name="Zeta", last_modified=306, price_change_number=3)]

        def catalog_responder(entries, sample_respond):
            def respond(job):
                if job["stage"] == "catalog":
                    wire = (P.packed({"response": {"apps": entries}}) if job["arg"] == "page"
                            else b'{"response":{}}')
                    return dict(latency=0.0, wire=wire)
                return sample_respond(job)
            return respond

        def sample1(job):
            return dict(latency=0.0, wire=review_wire(50))

        def sample2(job):
            appid = job["appid"]
            if job["stage"] == "review":
                total = {102: 50, 103: 50, 104: 250}[appid]
                return dict(latency=0.0, wire=review_wire(total))
            if job["stage"] == "detail":
                return dict(latency=0.0, wire=detail_wire(104, name="Delta"))
            return dict(latency=0.0, wire=html_wire(104, ("Cozy", "Town")))

        def sample3(job):
            if job["stage"] == "review":
                # Slow system failures: the catalog tail settles at t+4 while these are
                # still in flight; three consecutive HTTP_500 after it end the batch CHECK.
                return dict(latency=5.0, status=500)
            raise AssertionError(job["stage"])

        outcome1, reader1, _ = self.make_bundle(
            "f5-b1", start, [("bench_c1", [101], {})],
            catalog_responder(cat1, sample1), fetch_catalog=True)
        self.assertEqual(outcome1, "DONE")
        outcome2, reader2, _ = self.make_bundle(
            "f5-b2", start + 3600, [("bench_c1", [102, 103, 104], {})],
            sample2, fetch_catalog=False)
        self.assertEqual(outcome2, "DONE")
        outcome3, reader3, cfg3 = self.make_bundle(
            "f5-b3", start + 7200, [("bench_c1", [105, 106], {})],
            catalog_responder(cat3, sample3), fetch_catalog=True)
        self.assertEqual(outcome3, "CHECK")
        self.assertNotEqual(reader3.control["status"], "DONE")
        tail = [a for a in reader3.attempts
                if a["stage"] == "catalog" and a["arg"] == "tail"]
        self.assertEqual(len(tail), 1)
        self.assertIsNone(tail[0]["error"])  # tail succeeded although the batch is CHECK

        series = [reader1, reader2, reader3]
        target = self.root / "f5-series"
        checksum = E.build_series(series, target, COMMIT)
        manifest = E.audit_series(target, series, checksum)
        self.assertEqual(manifest["schema"], "rv-steam-local-3")
        self.assertEqual(manifest["schema"], M.SCHEMA_V3)
        self.assertEqual(manifest["records"]["registry"], 6)
        db = E.open_ro(target / E.DB)
        try:
            cols = [r[1] for r in db.execute("PRAGMA table_info(registry)")]
            self.assertIn("catalog_batch_id", cols)
            rows = {r["appid"]: dict(r) for r in db.execute(
                """SELECT appid,directory_name,catalog_batch_id,catalog_seq,catalog_row,
                          last_modified,catalog_present,catalog_absent_since,batch_id
                   FROM registry ORDER BY appid""")}
            absent_since = P.iso(reader3.control["stopped"])
            expected = {
                101: ("Alpha", "f5-b3", 1, 1, 301, 1, None, "f5-b1"),
                102: ("Beta", "f5-b3", 1, 2, 302, 1, None, "f5-b2"),
                103: ("   ", "f5-b3", 1, 3, 303, 1, None, "f5-b2"),
                104: ("Delta", "f5-b1", 1, 4, 104, 0, absent_since, "f5-b2"),
                105: ("Epsilon", "f5-b3", 1, 4, 305, 1, None, "f5-b3"),
                106: ("Zeta", "f5-b3", 1, 5, 306, 1, None, "f5-b3"),
            }
            self.assertEqual(set(rows), set(expected))
            for appid, values in expected.items():
                values_actual = (rows[appid]["directory_name"],
                                 rows[appid]["catalog_batch_id"], rows[appid]["catalog_seq"],
                                 rows[appid]["catalog_row"], rows[appid]["last_modified"],
                                 rows[appid]["catalog_present"],
                                 rows[appid]["catalog_absent_since"], rows[appid]["batch_id"])
                self.assertEqual(values_actual, values, appid)
            # Blank directory names never create a directory alias; their source batch is
            # still recorded on the registry row itself (no broken pointer).
            self.assertEqual(db.execute("""SELECT count(*) FROM aliases WHERE appid=103
                                           AND origin='directory'""").fetchone()[0], 0)
            self.assertEqual(tuple(db.execute(
                """SELECT batch_id,last_seen_at FROM aliases WHERE appid=101
                   AND origin='directory' AND name='Alpha'""").fetchone()),
                ("f5-b3", P.iso(reader3.attempts[0]["finished"])))
            header = (target / "csv" / "registry.csv").read_text(encoding="utf-8-sig").splitlines()[0]
            self.assertIn("catalog_batch_id", header)
            self.assertIn("catalog_batch_id", (target / E.DICTIONARY).read_text(encoding="utf-8"))
        finally:
            db.close()
        rebuilt = E.rebuild_series(target, series, manifest)
        self.assertEqual(rebuilt["logical_tables"], len(E.TABLES))
        self.assertTrue(rebuilt["byte_identical"])


    def test_f5_incomplete_catalog_after_complete_is_projected_and_audited(self):
        """D1: a fetch_catalog batch whose tail never succeeded after a complete catalog
        batch must not be overwritten by the older complete directory nor crash audit."""
        start = epoch("2026-12-01T00:00:00Z")
        cat_a = [dict(appid=101, name="Alpha A", last_modified=110, price_change_number=11),
                 dict(appid=102, name="Beta A", last_modified=120, price_change_number=12)]
        cat_b = [dict(appid=101, name="Alpha B partial", last_modified=410,
                      price_change_number=41),
                 dict(appid=107, name="Gamma B partial", last_modified=420,
                      price_change_number=42)]

        def respond_a(job):
            if job["stage"] == "catalog":
                wire = (P.packed({"response": {"apps": cat_a}}) if job["arg"] == "page"
                        else b'{"response":{}}')
                return dict(latency=0.0, wire=wire)
            if job["stage"] == "review":
                return dict(latency=0.0, wire=review_wire(50))
            raise AssertionError(job["stage"])

        def respond_b(job):
            if job["stage"] == "catalog":
                if job["arg"] == "page":
                    return dict(latency=0.0, wire=P.packed({"response": {"apps": cat_b}}))
                return dict(latency=0.0, status=500)  # tail never succeeds -> no closed state
            if job["stage"] == "review":
                return dict(latency=0.0, wire=review_wire(50))
            raise AssertionError(job["stage"])

        outcome_a, reader_a, _ = self.make_bundle(
            "f5i-a", start, [("bench_c1", [101, 102], {})], respond_a, fetch_catalog=True)
        self.assertEqual(outcome_a, "DONE")
        outcome_b, reader_b, _ = self.make_bundle(
            "f5i-b", start + 3600, [("bench_c1", [101, 107], {})], respond_b,
            fetch_catalog=True)
        self.assertEqual(outcome_b, "CHECK")
        tails = [a for a in reader_b.attempts if a["stage"] == "catalog" and a["arg"] == "tail"]
        self.assertEqual(len(tails), 2)
        self.assertTrue(all(a["error"] == "HTTP_500" for a in tails))
        self.assertEqual({a["appid"] for a in reader_b.samples}, {101, 107})

        series = [reader_a, reader_b]
        target = self.root / "f5i-series"
        checksum = E.build_series(series, target, COMMIT)
        manifest = E.audit_series(target, series, checksum)
        self.assertEqual(manifest["schema"], "rv-steam-local-3")
        self.assertEqual(manifest["records"]["registry"], 3)
        db = E.open_ro(target / E.DB)
        try:
            rows = {r["appid"]: dict(r) for r in db.execute(
                """SELECT appid,directory_name,catalog_batch_id,catalog_seq,catalog_row,
                          last_modified,catalog_present,catalog_absent_since,batch_id
                   FROM registry ORDER BY appid""")}
            self.assertEqual(set(rows), {101, 102, 107})
            expected = {
                # 101 overlaps both batches: the later incomplete listing wins its fields.
                101: ("Alpha B partial", "f5i-b", 1, 1, 410, 1, None, "f5i-b"),
                102: ("Beta A", "f5i-a", 1, 2, 120, 1, None, "f5i-a"),
                # 107 only exists in the incomplete page: fields kept, presence untouched.
                107: ("Gamma B partial", "f5i-b", 1, 2, 420, None, None, "f5i-b"),
            }
            for appid, values in expected.items():
                actual = (rows[appid]["directory_name"], rows[appid]["catalog_batch_id"],
                          rows[appid]["catalog_seq"], rows[appid]["catalog_row"],
                          rows[appid]["last_modified"], rows[appid]["catalog_present"],
                          rows[appid]["catalog_absent_since"], rows[appid]["batch_id"])
                self.assertEqual(actual, values, appid)
            aliases = {(r[0], r[1]): (r[2], r[3]) for r in db.execute(
                """SELECT appid,name,batch_id,seq FROM aliases WHERE origin='directory'""")}
            self.assertEqual(aliases[(101, "Alpha B partial")], ("f5i-b", 1))
            self.assertEqual(aliases[(102, "Beta A")], ("f5i-a", 1))
            self.assertEqual(aliases[(107, "Gamma B partial")], ("f5i-b", 1))
        finally:
            db.close()
        rebuilt = E.rebuild_series(target, series, manifest)
        self.assertEqual(rebuilt["logical_tables"], len(E.TABLES))
        self.assertTrue(rebuilt["byte_identical"])


class F10LineageCases(unittest.TestCase):
    """F10.1/F10.2 lineage regressions on real synthetic v2 ledgers."""

    def setUp(self):
        scratch = L.BASE / "_scratch"
        scratch.mkdir(exist_ok=True)
        self.tmp = tempfile.TemporaryDirectory(dir=scratch)
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)

    def test_f10_1_concurrent_detail_completion_order(self):
        document = dict(
            schema=PLAN.PLAN_SCHEMA, kind="incremental", batch_id="f10-concurrent",
            mode="incremental", counts={"update": 1, "rescan": 0, "new": 1}, excluded=[],
            unclassified=[], items=[
                dict(ordinal=1, appid=9501, cohort="update", force_full=1,
                     target_stages=None),
                dict(ordinal=1, appid=9501, cohort="new", force_full=0, target_stages=None)])
        data = P.packed(document)
        plan_path = self.root / "f10-plan.json"
        plan_path.write_bytes(data)
        cfg = BATCH.BatchConfig.from_dict(config_dict(
            "f10-concurrent", mode="incremental", concurrency=2, max_calls=200,
            review_min_gap_s=0.0001, store_min_gap_s=0.0001,
            plan_path=str(plan_path), plan_sha256=P.digest(data)))

        def transport(job, tls, control):
            if job["stage"] == "review":
                return 200, None, review_wire(250)
            if job["stage"] == "detail":
                time.sleep(0.45 if job["cohort"] == "update" else 0.03)
                name = "Update Title" if job["cohort"] == "update" else "New Title"
                return 200, None, detail_wire(9501, name=name)
            time.sleep(0.03)
            return 200, None, html_wire(9501, ("Cozy", "Town"))

        with patch.object(L, "AREA", self.root / "steam-synthetic-base"):
            folder, _marker = C.begin_batch(cfg, require_plan=True)
            code = C.run_batch(folder, cfg, transport=transport, hard_timer=False,
                               verbose=False)
            self.assertEqual(code, 0)
            probe = L.connect(folder, readonly=True)
            try:
                self.assertEqual(L.status(probe)["state"], "DONE")
                rows = [dict(r) for r in probe.execute(
                    "SELECT seq,cohort,stage,error,finished FROM trace ORDER BY seq")]
            finally:
                probe.close()
            details = {r["cohort"]: r for r in rows if r["stage"] == "detail"}
            self.assertEqual(set(details), {"update", "new"})
            # The higher seq (update cohort) finished LATER: seq order alone misreports.
            self.assertLess(details["update"]["seq"], details["new"]["seq"])
            self.assertGreater(details["update"]["finished"], details["new"]["finished"])
            self.assertTrue(all(r["error"] is None for r in rows))
            reader = B.seal_shard(folder, self.root / "f10.zip", script_commit=COMMIT)
            self.addCleanup(reader.close)
            target = self.root / "f10-series"
            checksum = E.build_series([reader], target, COMMIT)
            manifest = E.audit_series(target, [reader], checksum)
            self.assertEqual(manifest["schema"], M.SCHEMA_V3)
            db = E.open_ro(target / E.DB)
            try:
                self.assertEqual(tuple(db.execute(
                    "SELECT name,batch_id,seq FROM details WHERE appid=9501").fetchone()),
                    ("Update Title", "f10-concurrent", details["update"]["seq"]))
            finally:
                db.close()
            rebuilt = E.rebuild_series(target, [reader], manifest)
            self.assertTrue(rebuilt["byte_identical"])

    def test_f10_2_unadmitted_retry_gap_html_does_not_misreport_tags_evidence(self):
        cfg = BATCH.BatchConfig.from_dict(config_dict(
            "f10-gap", mode="retry_gap", max_calls=10, review_min_gap_s=0.02,
            store_min_gap_s=0.02))
        folder = self.root / "f10-gap-ledger"
        L.create(folder, E1, 0.0, config=cfg)
        db = L.connect(folder)
        try:
            with db:
                L.add_sample(db, "retry_gap", [9301], target_stages=["html"])
        finally:
            db.close()
        self.assertEqual(simulate(folder, cfg, lambda job: dict(
            latency=0.0, wire=html_wire(9301, ("Cozy", "Town")))), "DONE")
        reader = B.seal_shard(folder, self.root / "f10-gap.zip", script_commit=COMMIT)
        self.addCleanup(reader.close)
        dbfile = self.root / "f10-gap.sqlite"
        counts = E.make_series_db(dbfile, [reader])
        self.assertEqual((counts["admissions"], counts["tags"], counts["registry"]), (0, 0, 1))
        con = sqlite3.connect(dbfile)
        try:
            self.assertEqual(tuple(con.execute(
                """SELECT status,failure,last_good_seq FROM stage_status
                   WHERE appid=9301 AND stage='html' AND arg='english'""").fetchone()),
                ("OK", None, 1))
            self.assertEqual(con.execute("SELECT count(*) FROM tags").fetchone()[0], 0)
            self.assertEqual(con.execute("SELECT count(*) FROM admissions").fetchone()[0], 0)
        finally:
            con.close()
        target = self.root / "f10-gap-series"
        checksum = E.build_series([reader], target, COMMIT)
        E.audit_series(target, [reader], checksum)


class Stage5BCatalogSnapshotBatchTests(unittest.TestCase):
    """Stage 5B: plan-less 0-sample pure catalog snapshot batch (mode="catalog").

    Covers the real scheduler reaching a natural DONE, seal/verify/metrics-shard, and a
    chronological series with normal v2 shards where the snapshot batch supplies the
    directory projection without contributing admissions, texts or observations.
    """

    def setUp(self):
        scratch = L.BASE / "_scratch"
        scratch.mkdir(exist_ok=True)
        self.tmp = tempfile.TemporaryDirectory(dir=scratch)
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.area_patch = patch.object(L, "AREA", self.root / "steam-synthetic-base")
        self.area_patch.start()
        self.addCleanup(self.area_patch.stop)

    def catalog_config(self, batch_id, **overrides):
        base = dict(mode="catalog", fetch_catalog=True, include_anchors=False,
                    plan_path=None, plan_sha256=None, max_calls=20, window_seconds=3600,
                    reserve_seconds=45, concurrency=1, review_min_gap_s=0.05,
                    store_min_gap_s=0.05)
        base.update(overrides)
        return BATCH.BatchConfig.from_dict(config_dict(batch_id, **base))

    @staticmethod
    def catalog_entries(ids):
        return [dict(appid=appid, name=f"Game {appid}", last_modified=1000 + appid,
                     price_change_number=7) for appid in ids]

    def catalog_responder(self, ids, page_size):
        entries = self.catalog_entries(ids)

        def respond(job):
            self.assertEqual(job["stage"], "catalog")
            if job["arg"] == "tail":
                return dict(latency=0.0, wire=b'{"response":{}}')
            remaining = [entry for entry in entries if entry["appid"] > job["appid"]]
            chunk = remaining[:page_size]
            self.assertTrue(chunk)
            payload = dict(apps=chunk)
            if len(remaining) > page_size:
                payload.update(have_more_results=True, last_appid=chunk[-1]["appid"])
            return dict(latency=0.0, wire=P.packed({"response": payload}))
        return respond

    def test_catalog_snapshot_batch_done_seal_verify_and_metrics(self):
        cfg = self.catalog_config("b5b-cat")
        folder, marker = C.begin_batch(cfg, require_plan=True)
        self.assertTrue(marker.is_file() and folder.is_dir())
        ids = [101, 102, 103, 104, 105]
        self.assertEqual(simulate(folder, cfg, self.catalog_responder(ids, 2)), "DONE")
        db = L.connect(folder, readonly=True)
        try:
            summary = L.status(db)
            self.assertEqual(db.execute("SELECT count(*) FROM sample").fetchone()[0], 0)
            jobs = [tuple(row) for row in db.execute(
                "SELECT cohort,appid,stage,arg,state FROM jobs ORDER BY id")]
            attempts = [tuple(row) for row in db.execute(
                "SELECT seq,cohort,appid,stage,arg,http,error FROM trace ORDER BY seq")]
        finally:
            db.close()
        self.assertEqual((summary["mode"], summary["state"], summary["used"],
                          summary["pending"], summary["queue"]),
                         ("catalog", "DONE", 4, 0, {"ok": 4}))
        self.assertEqual(jobs, [("catalog", 0, "catalog", "page", "ok"),
                                ("catalog", 102, "catalog", "page", "ok"),
                                ("catalog", 104, "catalog", "page", "ok"),
                                ("catalog", 105, "catalog", "tail", "ok")])
        self.assertEqual(attempts, [(seq, "catalog", cursor, "catalog", arg, 200, None)
                                    for seq, cursor, arg in ((1, 0, "page"), (2, 102, "page"),
                                                             (3, 104, "page"), (4, 105, "tail"))])
        target = self.root / "b5b-cat.zip"
        reader = B.seal_shard(folder, target, script_commit=COMMIT)
        self.addCleanup(reader.close)
        m = reader.manifest
        self.assertEqual((m["format"], m["task"], m["mode"], m["batch_id"], m["shard_id"]),
                         (B.FORMAT_V2, B.V2_TASK, "catalog", "b5b-cat", "b5b-cat"))
        self.assertEqual((m["shard_index"], m["shard_total"], m["plan_sha256"]),
                         (1, 1, None))
        self.assertEqual((reader.control["status"], reader.control["fetch_catalog"]),
                         ("DONE", 1))
        self.assertEqual(reader.samples, [])
        self.assertEqual(len(reader.jobs), 4)
        self.assertTrue(all(job["stage"] == "catalog" and job["cohort"] == "catalog" and
                            job["state"] == "ok" for job in reader.jobs))
        self.assertEqual(set(reader.catalog), set(ids))
        expected_positions = {101: (1, 1), 102: (1, 2), 103: (2, 1), 104: (2, 2),
                              105: (3, 1)}
        for appid, item in reader.catalog.items():
            self.assertEqual((item["appid"], item["name"], item["last_modified"],
                              item["price_change_number"], item["seq"], item["position"]),
                             (appid, f"Game {appid}", 1000 + appid, 7,
                              *expected_positions[appid]))
        self.assertNotIn("plan.json", reader.records)
        self.assertEqual([(reader.records[f"raw/{seq:06d}.body"]["kind"],
                           reader.records[f"raw/{seq:06d}.body"]["rows"])
                          for seq in (1, 2, 3, 4)],
                         [("catalog", 2), ("catalog", 2), ("catalog", 1), ("catalog", 0)])
        verified = B.verify_bundle(target, reader.sha256)
        self.addCleanup(verified.close)
        self.assertEqual((verified.sha256, verified.mode, verified.batch_id, verified.samples),
                         (reader.sha256, "catalog", "b5b-cat", []))
        self.assertEqual(verified.catalog, reader.catalog)
        metrics = R.concurrency_metrics(verified)
        self.assertEqual((metrics["configured_concurrency"], metrics["attempts"],
                          metrics["valid"], metrics["failed"], metrics["rate_limited"],
                          metrics["error_counts"]), (1, 4, 4, 0, 0, {}))
        self.assertEqual((metrics["lanes"]["catalog"]["attempts"],
                          metrics["lanes"]["review"]["attempts"],
                          metrics["lanes"]["store"]["attempts"]), (4, 0, 0))
        full = R.metrics(verified)
        self.assertEqual((full["status"], full["used"], full["directory_unique"],
                          full["directory_repeats"], full["sample"]["planned"],
                          full["job_states"], full["completeness"]["admitted_unique"]),
                         ("DONE", 4, 5, 0, 0, {"ok": 4}, 0))
        self.assertFalse(full["projection"]["available"])
        args = SimpleNamespace(command="metrics-shard", archives=[str(target)], archive_sha=None,
                               s1_baseline=False)
        with patch.object(V, "worktree_head", return_value=COMMIT):
            payload = V.series_check(args)
        self.assertEqual((payload["mode"], payload["batch_id"], payload["plan_sha256"],
                          payload["archive_sha256"], payload["concurrency"]["attempts"]),
                         ("catalog", "b5b-cat", None, reader.sha256, 4))

    def test_catalog_snapshot_seal_rejects_business_sample_rows(self):
        cfg = self.catalog_config("b5b-cat-bad")
        folder, _ = C.begin_batch(cfg, require_plan=True)
        self.assertEqual(simulate(folder, cfg, self.catalog_responder([101, 102], 2)), "DONE")
        db = L.connect(folder)
        try:
            with db:
                db.execute("INSERT INTO sample(cohort,ordinal,appid,force_full,target_stages) "
                           "VALUES('shard',1,101,0,NULL)")
        finally:
            db.close()
        target = self.root / "b5b-cat-bad.zip"
        with self.assertRaises(P.Invalid) as caught:
            B.seal_shard(folder, target, script_commit=COMMIT)
        self.assertEqual(caught.exception.args[0], "COHORT")
        self.assertFalse(target.exists())
        self.assertFalse(target.with_suffix(".zip.part").exists())

    # ------------------------------------------------------------------
    # S5-03: a polluted catalog ledger is refused before the first dispatch.
    # ------------------------------------------------------------------
    def test_s5_03_polluted_catalog_ledger_refused_before_any_transport_call(self):
        calls = []

        def transport(job, tls, control):
            calls.append((job["cohort"], job["appid"], job["stage"], job["arg"]))
            raise AssertionError("transport must never be reached for a polluted ledger")

        def polluted(batch_id, inject):
            cfg = self.catalog_config(batch_id, max_calls=10)
            folder, _marker = C.begin_batch(cfg, require_plan=True)
            db = L.connect(folder)
            try:
                with db:
                    inject(db)
            finally:
                db.close()
            return cfg, folder

        cases = (
            ("business-sample", "COHORT",
             lambda db: L.add_sample(db, "shard", [101])),
            ("retry-gap-sample", "COHORT",
             lambda db: L.add_sample(db, "retry_gap", [102], target_stages=["html"])),
            ("business-review-job", "MISSING_OR_EXTRA_JOB",
             lambda db: L.enqueue(db, "shard", 101, "review", "all")),
            ("business-detail-job", "MISSING_OR_EXTRA_JOB",
             lambda db: L.enqueue(db, "bench_c1", 103, "detail", "english")),
            ("catalog-job-wrong-cohort", "MISSING_OR_EXTRA_JOB",
             lambda db: db.execute(
                 "INSERT INTO jobs(cohort,appid,stage,arg) VALUES('shard',0,'catalog','page')")),
            ("catalog-job-wrong-arg", "MISSING_OR_EXTRA_JOB",
             lambda db: db.execute(
                 "INSERT INTO jobs(cohort,appid,stage,arg) VALUES('catalog',0,'catalog','english')")),
        )
        for label, code, inject in cases:
            with self.subTest(case=label):
                calls.clear()
                cfg, folder = polluted(f"s5c-cat-{label}", inject)
                with self.assertRaises(P.Invalid) as caught:
                    C.run_batch(folder, cfg, transport=transport, hard_timer=False,
                                verbose=False)
                self.assertEqual(caught.exception.args[0], code)
                self.assertEqual(calls, [])
                db = L.connect(folder, readonly=True)
                try:
                    self.assertEqual(db.execute("SELECT count(*) FROM attempts").fetchone()[0], 0)
                    self.assertEqual(L.head(db)["status"], "NEW")
                    self.assertIsNone(L.head(db)["stopped"])
                finally:
                    db.close()

    def test_s5_03_reserve_rechecks_catalog_task_stage_cohort_and_arg(self):
        cfg = self.catalog_config("s5c-cat-reserve", max_calls=10)
        folder, _marker = C.begin_batch(cfg, require_plan=True)
        db = L.connect(folder)
        self.addCleanup(db.close)
        # Inject a queued business job; park the legitimate catalog page behind it.
        with db:
            L.enqueue(db, "shard", 101, "review", "all")
            db.execute("UPDATE jobs SET due=? WHERE stage='catalog'", (time.time() + 3600.0,))
        worker = L.worker_start(db, time.time())
        now = time.time()
        ready, _wait, pending = L.pick_many(db, now, 1)
        self.assertEqual((ready[0][0]["stage"], ready[0][0]["cohort"],
                          ready[0][0]["appid"], ready[0][0]["arg"]),
                         ("review", "shard", 101, "all"))
        row, gap = ready[0]
        with self.assertRaises(P.Invalid) as caught:
            L.reserve(db, row, worker, now, time.monotonic(), gap, pending)
        self.assertEqual(caught.exception.args[0], "MISSING_OR_EXTRA_JOB")
        # Even a forged caller-supplied job view cannot smuggle the business row through:
        # reserve re-reads the authoritative jobs row by id.
        forged = dict(row)
        forged.update(cohort="catalog", stage="catalog", arg="page", appid=0)
        with self.assertRaises(P.Invalid) as caught:
            L.reserve(db, forged, worker, now, time.monotonic(), 0.05, pending)
        self.assertEqual(caught.exception.args[0], "MISSING_OR_EXTRA_JOB")
        self.assertEqual(L.used(db), 0)
        self.assertEqual(L.head(db)["last_wall"], L.head(db)["started"])
        states = dict(db.execute("SELECT state,count(*) FROM jobs GROUP BY state"))
        self.assertEqual(states, {"queued": 2})
        # A catalog job with an invalid arg is refused by the same guard.
        with db:
            db.execute("INSERT INTO jobs(cohort,appid,stage,arg) VALUES('catalog',0,'catalog','english')")
            bad_id = db.execute("SELECT last_insert_rowid()").fetchone()[0]
            bad = dict(db.execute("SELECT * FROM jobs WHERE id=?", (bad_id,)).fetchone())
        with self.assertRaises(P.Invalid) as caught:
            L.reserve(db, bad, worker, now, time.monotonic(), 4.0, pending)
        self.assertEqual(caught.exception.args[0], "MISSING_OR_EXTRA_JOB")
        # The legitimate catalog page task still reserves normally afterwards.
        with db:
            db.execute("DELETE FROM jobs WHERE id=?", (bad_id,))
            db.execute("UPDATE jobs SET due=0 WHERE stage='catalog'")
        ready, _wait, pending = L.pick_many(db, now, 1)
        self.assertEqual((ready[0][0]["stage"], ready[0][0]["cohort"], ready[0][0]["arg"]),
                         ("catalog", "catalog", "page"))
        seq = L.reserve(db, ready[0][0], worker, now, time.monotonic(), ready[0][1], pending)
        self.assertEqual(seq, 1)

    def test_catalog_snapshot_real_scheduler_reaches_natural_done(self):
        cfg = self.catalog_config("b5b-cat-real", max_calls=10)
        folder, marker = C.begin_batch(cfg, require_plan=True)
        calls = []

        def transport(job, tls, control):
            calls.append((job["cohort"], job["appid"], job["stage"], job["arg"]))
            self.assertEqual(job["stage"], "catalog")
            wire = (b'{"response":{}}' if job["arg"] == "tail" else
                    P.packed({"response": {"apps": self.catalog_entries([201, 202])}}))
            return 200, None, wire

        code = C.run_batch(folder, cfg, transport=transport, hard_timer=False, verbose=False)
        self.assertEqual(code, 0)
        self.assertEqual(calls, [("catalog", 0, "catalog", "page"),
                                 ("catalog", 202, "catalog", "tail")])
        db = L.connect(folder, readonly=True)
        try:
            summary = L.status(db)
            samples = db.execute("SELECT count(*) FROM sample").fetchone()[0]
        finally:
            db.close()
        self.assertEqual((summary["mode"], summary["state"], summary["used"],
                          summary["pending"], summary["queue"], samples),
                         ("catalog", "DONE", 2, 0, {"ok": 2}, 0))

    def test_catalog_snapshot_series_with_normal_v2_shards(self):
        start0 = epoch("2026-12-01T00:00:00Z")
        ids = [101, 102, 103, 104, 105, 106]
        cat_cfg = self.catalog_config("b5b-cat")
        cat_folder, _ = C.begin_batch(cat_cfg, now=start0, mono=0.0, require_plan=True)
        self.assertEqual(simulate(cat_folder, cat_cfg, self.catalog_responder(ids, 2)), "DONE")
        cat_reader = B.seal_shard(cat_folder, self.root / "b5b-cat.zip", script_commit=COMMIT)
        self.addCleanup(cat_reader.close)
        self.assertEqual(cat_reader.samples, [])
        self.assertEqual(len(cat_reader.attempts), 4)

        def make_shard(prefix, appids, start, respond):
            plan = PLAN.plan_full_shards(appids, len(appids), batch_prefix=prefix)[0]
            path = self.root / "plans" / f"{plan.batch_id}.json"
            path.parent.mkdir(parents=True, exist_ok=True)
            plan.write(path)
            cfg = BATCH.BatchConfig.from_dict(config_dict(
                plan.batch_id, mode="shard", plan_path=str(path), plan_sha256=plan.sha256,
                fetch_catalog=False, include_anchors=False, max_calls=100,
                window_seconds=3600, reserve_seconds=45, concurrency=1,
                review_min_gap_s=0.05, store_min_gap_s=0.05))
            folder, _ = C.begin_batch(cfg, now=start, mono=0.0, require_plan=True)
            self.assertEqual(simulate(folder, cfg, respond), "DONE")
            reader = B.seal_shard(folder, self.root / f"{plan.batch_id}.zip",
                                  script_commit=COMMIT)
            self.addCleanup(reader.close)
            return plan, reader

        def respond1(job):
            appid, stage = job["appid"], job["stage"]
            if stage == "review":
                total = 250 if appid == 101 and job["arg"] == "all" else (
                    120 if appid == 101 else 50)
                return dict(latency=0.0, wire=review_wire(total))
            if stage == "detail":
                self.assertEqual(appid, 101)
                return dict(latency=0.0, wire=detail_wire(101, name="Alpha Detail"))
            self.assertEqual((stage, appid), ("html", 101))
            return dict(latency=0.0, wire=html_wire(101, ("Cozy", "Town")))

        def respond2(job):
            appid, stage = job["appid"], job["stage"]
            if stage == "review":
                total = 220 if appid == 106 and job["arg"] == "all" else (
                    110 if appid == 106 else 30)
                return dict(latency=0.0, wire=review_wire(total))
            if stage == "detail":
                self.assertEqual(appid, 106)
                return dict(latency=0.0, wire=detail_wire(106, name="Zeta Detail",
                                                         released="03 Mar 2021"))
            self.assertEqual((stage, appid), ("html", 106))
            return dict(latency=0.0, wire=html_wire(106, ("Indie",)))

        plan1, reader1 = make_shard("b5b-data", [101, 104], start0 + 3600, respond1)
        plan2, reader2 = make_shard("b5b-data2", [105, 106], start0 + 7200, respond2)
        self.assertEqual((plan1.batch_id, plan2.batch_id),
                         ("b5b-data-001", "b5b-data2-001"))
        series = [cat_reader, reader1, reader2]
        target = self.root / "b5b-series"
        checksum = E.build_series(series, target, COMMIT)
        manifest = E.audit_series(target, series, checksum)
        self.assertEqual(manifest["schema"], M.SCHEMA_V3)
        self.assertEqual([b["batch_id"] for b in manifest["included_batches"]],
                         ["b5b-cat", "b5b-data-001", "b5b-data2-001"])
        self.assertEqual([b["mode"] for b in manifest["included_batches"]],
                         ["catalog", "shard", "shard"])
        self.assertEqual([b["plan_sha256"] for b in manifest["included_batches"]],
                         [None, plan1.sha256, plan2.sha256])
        self.assertEqual({key: manifest["records"][key] for key in
                          ("registry", "admissions", "games", "texts", "observations",
                           "aliases", "tags", "reviews", "requests")},
                         {"registry": 4, "admissions": 2, "games": 2, "texts": 6,
                          "observations": 4, "aliases": 6, "tags": 3, "reviews": 8,
                          "requests": 16})
        db = E.open_ro(target / E.DB)
        try:
            rows = {r["appid"]: dict(r) for r in db.execute(
                """SELECT appid,directory_name,last_modified,price_change_number,catalog_seq,
                          catalog_row,catalog_present,catalog_absent_since,catalog_batch_id,
                          batch_id FROM registry ORDER BY appid""")}
            self.assertEqual(set(rows), {101, 104, 105, 106})
            expected = {
                101: ("Game 101", 1101, 7, 1, 1, "b5b-data-001"),
                104: ("Game 104", 1104, 7, 2, 2, "b5b-data-001"),
                105: ("Game 105", 1105, 7, 3, 1, "b5b-data2-001"),
                106: ("Game 106", 1106, 7, 3, 2, "b5b-data2-001"),
            }
            for appid, values in expected.items():
                row = rows[appid]
                self.assertEqual((row["directory_name"], row["last_modified"],
                                  row["price_change_number"], row["catalog_seq"],
                                  row["catalog_row"], row["batch_id"]), values, appid)
                self.assertEqual((row["catalog_present"], row["catalog_absent_since"],
                                  row["catalog_batch_id"]), (1, None, "b5b-cat"), appid)
            self.assertEqual({r["appid"]: (r["first_batch"], r["first_cohort"], r["first_route"])
                              for r in db.execute("SELECT * FROM admissions ORDER BY appid")},
                             {101: ("b5b-data-001", "shard", "all"),
                              106: ("b5b-data2-001", "shard", "all")})
            self.assertEqual({r["appid"]: (r["batch_id"], r["seq"]) for r in db.execute(
                "SELECT appid,batch_id,seq FROM details ORDER BY appid")},
                {101: ("b5b-data-001", 2), 106: ("b5b-data2-001", 3)})
            self.assertEqual(dict(db.execute(
                "SELECT appid,count(*) FROM texts GROUP BY appid ORDER BY appid").fetchall()),
                {101: 3, 106: 3})
            self.assertEqual({r[0] for r in db.execute("SELECT DISTINCT batch_id FROM texts")},
                             {"b5b-data-001", "b5b-data2-001"})
            self.assertEqual({r[0] for r in db.execute(
                "SELECT DISTINCT batch_id FROM observations")},
                {"b5b-data-001", "b5b-data2-001"})
            directory_aliases = {(r["appid"], r["name"]): (r["batch_id"], r["seq"])
                                 for r in db.execute(
                "SELECT appid,name,batch_id,seq FROM aliases WHERE origin='directory'")}
            self.assertEqual(directory_aliases, {
                (101, "Game 101"): ("b5b-cat", 1), (104, "Game 104"): ("b5b-cat", 2),
                (105, "Game 105"): ("b5b-cat", 3), (106, "Game 106"): ("b5b-cat", 3)})
            self.assertEqual({(r["appid"], r["name"]): r["batch_id"] for r in db.execute(
                "SELECT appid,name,batch_id FROM aliases WHERE origin='appdetails'")},
                {(101, "Alpha Detail"): "b5b-data-001", (106, "Zeta Detail"): "b5b-data2-001"})
        finally:
            db.close()
        header = (target / "csv" / "registry.csv").read_text(encoding="utf-8-sig").splitlines()[0]
        self.assertIn("catalog_batch_id", header)
        rebuilt = E.rebuild_series(target, series, manifest)
        self.assertEqual(rebuilt["logical_tables"], len(E.TABLES))
        self.assertTrue(rebuilt["byte_identical"])
        # A catalog snapshot batch alone also forms a valid (empty registry) v3 series.
        solo = self.root / "b5b-cat-only-series"
        solo_checksum = E.build_series([cat_reader], solo, COMMIT)
        solo_manifest = E.audit_series(solo, [cat_reader], solo_checksum)
        self.assertEqual({key: solo_manifest["records"][key] for key in
                          ("registry", "games", "admissions", "observations", "requests",
                           "batches")},
                         {"registry": 0, "games": 0, "admissions": 0, "observations": 0,
                          "requests": 4, "batches": 1})
        solo_rebuilt = E.rebuild_series(solo, [cat_reader], solo_manifest)
        self.assertEqual(solo_rebuilt["logical_tables"], len(E.TABLES))
        self.assertTrue(solo_rebuilt["byte_identical"])


class Stage5CSpaceSidecarTests(unittest.TestCase):
    """S5-06: legal archive names containing spaces round-trip through sidecars."""

    def setUp(self):
        scratch = L.BASE / "_scratch"
        scratch.mkdir(exist_ok=True)
        self.tmp = tempfile.TemporaryDirectory(dir=scratch)
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.area_patch = patch.object(L, "AREA", self.root / "steam-synthetic-base")
        self.area_patch.start()
        self.addCleanup(self.area_patch.stop)

    def cli_args(self, **overrides):
        base = dict(
            command="metrics-shard", plan=None, catalog=None, db=None, gap_filter=None,
            batch_id=None, retry_batch_id=None, out_dir=None, seeds=None, size=None,
            exclude_s1=False, prefix=None, shard_size=None, cohort=None, archive_sha=None,
            s1_baseline=False, archives=None, archive_list=None, ledger=None, target=None,
            manifest_sha=None, shard_id=None, shard_index=None, shard_total=None, index=None,
            shard_limit=None)
        base.update(overrides)
        return SimpleNamespace(**base)

    def sealed_ledger(self, batch_id, start, cohorts, respond):
        cfg = BATCH.BatchConfig.from_dict(config_dict(batch_id=batch_id))
        folder = self.root / f"ledger-{batch_id}"
        L.create(folder, start, 0.0, config=cfg)
        db = L.connect(folder)
        try:
            with db:
                for cohort, ids in cohorts:
                    L.add_sample(db, cohort, ids)
        finally:
            db.close()
        self.assertEqual(simulate(folder, cfg, respond), "DONE")
        return folder

    def test_s5_06_space_archive_names_round_trip_seal_metrics_and_archive_list(self):
        shards = self.root / "归档 shards"
        shards.mkdir()
        zip1 = shards / "batch 01.zip"
        folder1 = self.sealed_ledger("b5c-space-01", E1,
                                     [("bench_c1", [900001, 900002, 900003])],
                                     respond_fixture01)
        with patch.object(V, "worktree_head", return_value=COMMIT):
            sealed1 = V.series_check(self.cli_args(command="seal-shard",
                                                   ledger=str(folder1), target=str(zip1)))
        sha1 = B.file_sha(zip1)
        self.assertEqual((sealed1["archive"], sealed1["sha256"], sealed1["batch_id"]),
                         (str(zip1), sha1, "b5c-space-01"))
        side1 = zip1.with_name(zip1.name + ".sha256")
        self.assertTrue(side1.is_file())
        self.assertEqual(side1.read_bytes(), f"{sha1}  batch 01.zip\n".encode("utf-8"))
        # open_v2_archive reads its own sidecar; the space inside the full file name stays.
        reader = V.open_v2_archive(zip1)
        self.addCleanup(reader.close)
        self.assertEqual((reader.sha256, reader.batch_id, reader.mode),
                         (sha1, "b5c-space-01", "bench"))
        self.assertEqual(len(reader.attempts), sealed1["attempts"])
        # metrics-shard resolves the same sidecar when no pinned digest is passed.
        with patch.object(V, "worktree_head", return_value=COMMIT):
            metrics = V.series_check(self.cli_args(command="metrics-shard",
                                                   archives=[str(zip1)]))
        self.assertEqual((metrics["archive_sha256"], metrics["batch_id"], metrics["mode"]),
                         (sha1, "b5c-space-01", "bench"))
        self.assertEqual(metrics["concurrency"]["attempts"], len(reader.attempts))
        # Second archive with a space in its name, later period.
        zip2 = shards / "batch 02.zip"
        folder2 = self.sealed_ledger("b5c-space-02", E2, [("bench_c1", [900004])],
                                     respond_fixture02)
        with patch.object(V, "worktree_head", return_value=COMMIT):
            sealed2 = V.series_check(self.cli_args(command="seal-shard",
                                                   ledger=str(folder2), target=str(zip2)))
        sha2 = B.file_sha(zip2)
        self.assertEqual(sealed2["sha256"], sha2)
        self.assertEqual((zip2.with_name(zip2.name + ".sha256")).read_bytes(),
                         f"{sha2}  batch 02.zip\n".encode("utf-8"))
        # archive-list with relative paths containing spaces, comments and blank lines.
        listing = shards / "archives list.txt"
        listing.write_text("# ordered shards with spaces in names\n\nbatch 01.zip\n"
                           "batch 02.zip\n", encoding="utf-8")
        self.assertEqual(V.read_archive_list(listing), [str(zip1), str(zip2)])
        series_target = self.root / "space-series"
        with patch.object(V, "worktree_head", return_value=COMMIT):
            built = V.series_check(self.cli_args(command="build-series",
                                                 archive_list=str(listing),
                                                 target=str(series_target)))
            audited = V.series_check(self.cli_args(command="audit-series",
                                                   archive_list=str(listing),
                                                   target=str(series_target)))
        self.assertEqual([b["batch_id"] for b in built["included_batches"]],
                         ["b5c-space-01", "b5c-space-02"])
        self.assertEqual([b["archive_sha256"] for b in built["included_batches"]],
                         [sha1, sha2])
        self.assertEqual(audited["series_id"], built["series_id"])
        self.assertEqual(sorted(b["batch_id"] for b in audited["included_batches"]),
                         ["b5c-space-01", "b5c-space-02"])
        # A wrong name that merely differs inside its spaces is still rejected.
        wrong = shards / "batch wrong.zip"
        wrong.write_bytes(zip1.read_bytes())
        wrong.with_name(wrong.name + ".sha256").write_text(
            f"{sha1}  batch 01.zip\n", encoding="utf-8", newline="\n")
        with self.assertRaises(P.Invalid) as caught:
            V.open_v2_archive(wrong)
        self.assertEqual(caught.exception.args[0], "DETACHED_HASH")

    def test_s5_06_malformed_or_misencoded_sidecar_is_detached_hash(self):
        folder = self.sealed_ledger("b5c-space-bad", E1, [("bench_c1", [900001])],
                                    respond_fixture01)
        zip_path = self.root / "plain.zip"
        with patch.object(V, "worktree_head", return_value=COMMIT):
            sealed = V.series_check(self.cli_args(command="seal-shard",
                                                  ledger=str(folder), target=str(zip_path)))
        sha = sealed["sha256"]
        side = zip_path.with_name(zip_path.name + ".sha256")
        self.assertEqual(side.read_bytes(), f"{sha}  plain.zip\n".encode("utf-8"))

        def write_side(data):
            side.chmod(0o666)
            side.write_bytes(data)

        good = V.open_v2_archive(zip_path)
        self.addCleanup(good.close)
        self.assertEqual((good.sha256, good.batch_id), (sha, "b5c-space-bad"))
        # A sidecar without a trailing newline follows the same convention.
        write_side(f"{sha}  plain.zip".encode("utf-8"))
        bare = V.open_v2_archive(zip_path)
        self.addCleanup(bare.close)
        self.assertEqual(bare.sha256, sha)
        bad_cases = (
            ("non-utf8", b"\xff\xfe\x00" + f"{sha}  plain.zip\n".encode("utf-8")),
            ("single-space-separator", f"{sha} plain.zip\n".encode("utf-8")),
            ("uppercase-digest", f"{sha.upper()}  plain.zip\n".encode("utf-8")),
            ("short-digest", f"{sha[:-1]}  plain.zip\n".encode("utf-8")),
            ("missing-name", f"{sha}  \n".encode("utf-8")),
            ("wrong-name", f"{sha}  someone else.zip\n".encode("utf-8")),
            ("extra-newline", f"{sha}  plain.zip\n\n".encode("utf-8")),
            ("crlf", f"{sha}  plain.zip\r\n".encode("utf-8")),
            ("empty-file", b""),
        )
        for label, data in bad_cases:
            with self.subTest(case=label):
                write_side(data)
                with self.assertRaises(P.Invalid) as caught:
                    V.open_v2_archive(zip_path)
                self.assertEqual(caught.exception.args[0], "DETACHED_HASH")
        # A missing sidecar keeps its own distinct code; an explicit digest needs none.
        side.unlink()
        with self.assertRaises(P.Invalid) as caught:
            V.open_v2_archive(zip_path)
        self.assertEqual(caught.exception.args[0], "ARCHIVE_DIGEST")
        explicit = V.open_v2_archive(zip_path, sha)
        self.addCleanup(explicit.close)
        self.assertEqual(explicit.sha256, sha)


def simulate_auth_v2(folder, cfg, respond, creds=None, limit=10000):
    """Synthetic-clock single-thread b0.2 driver using real ledger/collect APIs."""
    import threading as _th
    db = L.connect(folder)
    try:
        c = L.head(db)
        width, start, mono0 = c["seq_width"], c["started"], c["mono"]
        t = start
        worker = L.worker_start(db, t)
        outcome = None
        last_finish = start
        stop_event = _th.Event()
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
                    r = dict(respond(dict(job)))
                    latency = float(r.pop("latency", 0.4))
                    return r

                finish_t = t + max(latency, 0.01)
                job = {k: row[k] for k in ("id", "cohort", "appid", "stage", "arg")}
                with patch.object(C.time, "time", return_value=finish_t):
                    ev, body, diag = C.attempt_auth(
                        job, seq, None, dict(L.head(db)), fake_transport,
                        creds=creds, stop=stop_event)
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
        if outcome is None:
            outcome = "CHECK"
        L.worker_stop(db, worker, outcome, max(t, last_finish))
        return outcome
    finally:
        db.close()


class AuthMixedSeriesTests(unittest.TestCase):
    """Spec v2 5.4/5.5 mixed rv-s1-b0.1 + rv-s1-b0.2 series and metrics."""

    def setUp(self):
        scratch = L.BASE / "_scratch"
        scratch.mkdir(exist_ok=True)
        self.tmp = tempfile.TemporaryDirectory(dir=scratch)
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.creds = {"steamLoginSecure": "SYNTHETIC_STEAMLOGINSECURE_0123456789abcdef",
                      "sessionid": "SYNTHETIC_SESSIONID_9876543210abcdef"}

    def build_mixed_fixture(self):
        a1, a2, a3, a4 = 930001, 930002, 930003, 930004
        appids = [a1, a2, a3, a4]
        tags_a1 = ["RecoveredTagAlphaX", "TurnBased", "Indie", "Strategy", "RPG",
                   "PixelArt", "Coop", "StoryRich", "Deckbuilding", "Tactics",
                   "Fantasy", "PvE"]

        def respond_b01(job):
            stage, appid = job["stage"], job["appid"]
            if stage == "review":
                return dict(latency=0.0, wire=review_wire(210))
            if stage == "detail":
                return dict(latency=0.0, wire=detail_wire(appid, name=f"Game {appid}"))
            if appid == a4:
                return dict(latency=0.0, wire=html_wire(appid, ("AlreadyCozy",)))
            return dict(status=302, latency=0.0)

        b0_reader = make_package(
            self.root / "b0_ledger", self.root / "b0_1.zip", "b0-anon-base", E1,
            [("bench_c1", appids, {})], respond_b01)
        self.addCleanup(b0_reader.close)
        db1 = self.root / "after_b01.sqlite"
        E.make_series_db(db1, [b0_reader])

        plans = PLAN.plan_retry_gap(db1, failures=("HTTP_302",), shard_size=2,
                                    wave="mix", date_str="20270110")
        self.assertEqual([p.appids for p in plans], [[a1, a2], [a3]])

        def respond_auth(job):
            appid = job["appid"]
            if appid == a1:
                return dict(status=200, headers={}, body=html_wire(appid, tuple(tags_a1)),
                            latency=0.5)
            if appid == a2:
                return dict(status=200, headers={},
                            body=b"<html><head><title>Site Error</title></head><body>unavailable in your region</body></html>",
                            latency=0.5)
            return dict(status=302, headers={"Location": "https://store.steampowered.com/"},
                        latency=0.5)

        auth_readers = []
        for index, plan in enumerate(plans):
            plan_path = self.root / f"{plan.batch_id}.json"
            plan.write(plan_path)
            cfg = BATCH.BatchConfig.from_dict(config_dict(
                plan.batch_id, mode="retry_gap", plan_path=str(plan_path),
                plan_sha256=plan.sha256, protocol="rv-s1-b0.2", store_min_gap_s=2.6,
                review_min_gap_s=2.6, max_calls=50, window_seconds=3600,
                reserve_seconds=45))
            folder = self.root / f"auth_ledger_{index}"
            start = E1 + 3600.0 * (index + 1)
            L.create(folder, start, 0.0, config=cfg, plan_items=plan.items,
                     plan_bytes=plan.data)
            outcome = simulate_auth_v2(folder, cfg, respond_auth, creds=self.creds)
            self.assertEqual(outcome, "DONE")
            r = B.seal_shard(folder, self.root / f"auth_{index}.zip",
                             script_commit=COMMIT)
            self.addCleanup(r.close)
            auth_readers.append(r)
        return (b0_reader, auth_readers), (a1, a2, a3, a4, tags_a1)

    def test_mixed_series_build_audit_rebuild_db_csv_fts_and_metrics(self):
        (b0, auth), (a1, a2, a3, a4, tags_a1) = self.build_mixed_fixture()
        r1, r2 = auth
        readers = [b0, r1, r2]
        target = self.root / "mixed_series"
        sha = E.build_series(readers, target, COMMIT)
        m = E.audit_series(target, readers, sha)
        self.assertEqual(m["protocol"], "mixed")
        self.assertEqual(m["series_format"], E.SERIES_FORMAT)
        self.assertEqual(m["schema"], "rv-steam-local-3")
        self.assertEqual([b["protocol"] for b in m["included_batches"]],
                         ["rv-s1-b0.1", "rv-s1-b0.2", "rv-s1-b0.2"])
        for rec in m["included_batches"]:
            self.assertEqual(set(rec), E.BATCH_RECORD_MIXED_KEYS)
        self.assertEqual(len(E.TABLES), 17)
        rebuilt = E.rebuild_series(target, readers, m)
        self.assertTrue(rebuilt["byte_identical"])
        self.assertEqual(rebuilt["logical_tables"], 17)

        # Verify V.series_check exit-0 semantics for build/audit/rebuild-series and
        # metrics-shard via V.main() (patched worktree_head for unit test isolation).
        def run_cli(*argv):
            buf = io.StringIO()
            with patch.object(sys, "argv", ["verify.py", *argv]), \
                    patch.object(V, "worktree_head", return_value=COMMIT), \
                    redirect_stdout(buf):
                code = V.main()
            return code, json.loads(buf.getvalue()) if code == 0 else buf.getvalue()

        arch_args = []
        for r in readers:
            arch_args.extend(["--archive", str(r.path)])
        code_b, out_b = run_cli("build-series", *arch_args, "--target",
                                str(self.root / "mixed_cli"))
        self.assertEqual(code_b, 0, out_b)
        self.assertEqual(out_b["series_id"], m["series_id"])
        self.assertRegex(out_b["manifest_sha256"], r"^[0-9a-f]{64}$")
        code_a, out_a = run_cli("audit-series", *arch_args, "--target", str(target))
        self.assertEqual(code_a, 0, out_a)
        code_r, out_r = run_cli("rebuild-series", *arch_args, "--target", str(target))
        self.assertEqual(code_r, 0, out_r)
        self.assertTrue(out_r["rebuilt"]["byte_identical"])

        code_m1, out_m1 = run_cli("metrics-shard", "--archive", str(r1.path))
        self.assertEqual(code_m1, 0)
        ar1 = out_m1["auth_retry"]
        self.assertEqual((ar1["planned_items"], ar1["recovered"], ar1["site_error"]),
                         (2, 1, 1))
        self.assertEqual(ar1["recovery_rate_attempted"], 0.5)
        self.assertEqual(ar1["site_error_rate_attempted"], 0.5)
        self.assertIn("LOGIN_REDIRECT", ar1["stop_code_counts"])
        code_m2, out_m2 = run_cli("metrics-shard", "--archive", str(r2.path))
        self.assertEqual(code_m2, 0)
        ar2 = out_m2["auth_retry"]
        self.assertEqual(ar2["redirect_other"], 1)
        self.assertEqual(ar2["redirect_other_classes"]["store_home"], 1)
        self.assertEqual(ar2["redirect_other_rate_attempted"], 1.0)
        # b0.1 metrics-shard has unchanged keys (no auth_retry key injected).
        code_m0, out_m0 = run_cli("metrics-shard", "--archive", str(b0.path))
        self.assertEqual(code_m0, 0)
        self.assertNotIn("auth_retry", out_m0)

        # Database-level expected states (spec 5.5).
        db = E.open_ro(target / E.DB)
        try:
            self.assertEqual(M._schema(db), "rv-steam-local-3")
            html_status = {r["appid"]: r["html_status"]
                           for r in db.execute("SELECT appid,html_status FROM games")}
            self.assertEqual(html_status[a1], "OK")
            self.assertEqual(html_status[a2], "RETRY")
            self.assertEqual(html_status[a3], "RETRY")
            self.assertEqual(html_status[a4], "OK")
            tags_stored = [r["tag"] for r in db.execute(
                "SELECT tag FROM tags WHERE appid=? AND active=1 ORDER BY tag_rank", (a1,))]
            self.assertEqual(tags_stored, tags_a1)
            self.assertEqual(db.execute(
                "SELECT count(*) FROM tags WHERE appid IN (?,?)", (a2, a3)).fetchone()[0], 0)
            gap_fail = {r["appid"]: r["failure"] for r in db.execute(
                "SELECT appid,failure FROM gaps WHERE stage='html'")}
            self.assertNotIn(a1, gap_fail)
            self.assertEqual(gap_fail[a2], "SITE_ERROR")
            self.assertEqual(gap_fail[a3], "REDIRECT_OTHER")
            batch_proto = {r["batch_id"]: r["protocol"] for r in db.execute(
                "SELECT batch_id,protocol FROM batches")}
            self.assertEqual(batch_proto, {
                b0.batch_id: "rv-s1-b0.1", r1.batch_id: "rv-s1-b0.2",
                r2.batch_id: "rv-s1-b0.2"})
            fts_hits = [r[0] for r in db.execute(
                "SELECT rowid FROM game_fts WHERE game_fts MATCH ?", (tags_a1[0],))]
            self.assertIn(a1, fts_hits)
        finally:
            db.close()

        # 17 CSV files with exact header column names from DB tables, and CSVs
        # byte-identical to a rebuild.
        csv_files = sorted((target / "csv").glob("*.csv"))
        self.assertEqual(len(csv_files), 17)
        self.assertEqual({p.stem for p in csv_files}, set(E.TABLES))
        dictionary_text = (target / E.DICTIONARY).read_text(encoding="utf-8")
        self.assertIn("mixed", dictionary_text)
        self.assertIn("html_tags_only", dictionary_text)

        # Pure b0.1 series stays byte-compatible in shape and series_id formula.
        pure_target = self.root / "pure_b01_series"
        pure_sha = E.build_series([b0], pure_target, COMMIT)
        pm = E.audit_series(pure_target, [b0], pure_sha)
        self.assertEqual(pm["protocol"], "rv-s1-b0.1")
        self.assertEqual(set(pm["included_batches"][0]), E.BATCH_RECORD_KEYS)
        self.assertNotIn("protocol", pm["included_batches"][0])
        expected_old_sid = E.SERIES_ID_PREFIX + P.digest(P.packed(
            [[b0.batch_id, b0.sha256]]))[:16]
        self.assertEqual(pm["series_id"], expected_old_sid)
        self.assertTrue(E.rebuild_series(pure_target, [b0], pm)["byte_identical"])

        # Identity sensitivity: different protocol labels never share series_id.
        def stub(batch_id, proto):
            return SimpleNamespace(
                manifest={"format": B.FORMAT_V2, "batch_id": batch_id, "protocol": proto},
                control={"protocol": proto, "run": batch_id}, sha256="f" * 64)

        self.assertNotEqual(
            E.series_id([stub("batch-x", "rv-s1-b0.1")]),
            E.series_id([stub("batch-x", "rv-s1-b0.2")]))
        pair_a = [stub("b1", "rv-s1-b0.1"), stub("b2", "rv-s1-b0.2")]
        pair_b = [stub("b1", "rv-s1-b0.1"), stub("b2", "rv-s1-b0.1")]
        self.assertNotEqual(E.series_id(pair_a), E.series_id(pair_b))

    def _run_small_b02_shard(self, label, appids, respond, start):
        items = [dict(ordinal=n, appid=a, cohort="retry_gap", force_full=0,
                      target_stages=["html"])
                 for n, a in enumerate(appids, 1)]
        plan = PLAN._plan(dict(
            schema=PLAN.PLAN_SCHEMA, kind="retry_gap", mode="retry_gap",
            batch_id=f"auth-cm-{label}", protocol="rv-s1-b0.2", cohort="retry_gap",
            counts={"retry_gap": len(items)}, items=items))
        plan_path = self.root / f"{plan.batch_id}.json"
        plan.write(plan_path)
        cfg = BATCH.BatchConfig.from_dict(config_dict(
            plan.batch_id, mode="retry_gap", plan_path=str(plan_path),
            plan_sha256=plan.sha256, protocol="rv-s1-b0.2", store_min_gap_s=2.6,
            review_min_gap_s=2.6, max_calls=30, window_seconds=3600, reserve_seconds=45))
        folder = self.root / f"ledger_{label}"
        L.create(folder, start, 0.0, config=cfg, plan_items=plan.items,
                 plan_bytes=plan.data)
        outcome = simulate_auth_v2(folder, cfg, respond, creds=self.creds)
        reader = B.seal_shard(folder, self.root / f"{label}.zip", script_commit=COMMIT)
        self.addCleanup(reader.close)
        return outcome, reader

    def test_concurrency_metrics_protocol_dispatch_for_b02_and_b01_parity(self):
        # M1: b0.2 SITE_ERROR / REDIRECT_OTHER count as item_failed with
        # residual_system_jobs == 0; LOGIN_REDIRECT stop sets first_block_seq.
        a1, a2, a3 = 931101, 931102, 931103

        def respond_items(job):
            a = job["appid"]
            if a == a1:
                return dict(status=200, headers={}, body=html_wire(a, ("RecoveredOne", "RPG")),
                            latency=0.2)
            if a == a2:
                return dict(status=200, headers={},
                            body=b"<html><title>Site Error</title></html>", latency=0.2)
            return dict(status=302, headers={"Location": "https://store.steampowered.com/"},
                        latency=0.2)

        outcome, reader_a = self._run_small_b02_shard(
            "items", [a1, a2, a3], respond_items, E1 + 7200.0)
        self.assertEqual(outcome, "DONE")
        cm_a = R.concurrency_metrics(reader_a)
        self.assertEqual(cm_a["item_failed"], 2)
        self.assertEqual(cm_a["item_error_counts"], {"SITE_ERROR": 1, "REDIRECT_OTHER": 1})
        self.assertEqual(cm_a["system_failed"], 0)
        self.assertEqual(cm_a["residual_system_jobs"], 0)
        self.assertEqual(cm_a["residual_system_ratio"], 0.0)
        self.assertIsNone(cm_a["first_block_seq"])
        m_a = R.metrics(reader_a)
        self.assertEqual(m_a["concurrency"], cm_a)
        self.assertEqual(m_a["auth_retry"]["site_error"], 1)
        self.assertEqual(m_a["auth_retry"]["redirect_other"], 1)

        # LOGIN_REDIRECT stop shard: item 1 blocked, item 2 succeeds, item 3 not sent.
        b1, b2, b3 = 931201, 931202, 931203
        b_calls = []

        def respond_block(job):
            a = job["appid"]
            b_calls.append(a)
            if a == b2:
                return dict(status=302, headers={
                    "Location": f"https://store.steampowered.com/login/?redir=/app/{b2}"},
                    latency=0.2)
            return dict(status=200, headers={}, body=html_wire(a, ("BeforeBlock",)),
                        latency=0.2)

        outcome_b, reader_b = self._run_small_b02_shard(
            "block", [b1, b2, b3], respond_block, E1 + 10800.0)
        self.assertEqual(outcome_b, "BLOCKED")
        self.assertEqual(b_calls, [b1, b2])
        cm_b = R.concurrency_metrics(reader_b)
        self.assertIsNotNone(cm_b["first_block_seq"])
        self.assertEqual(cm_b["first_block_seq"], 2)
        self.assertIsNotNone(cm_b["first_block_at"])
        self.assertEqual(cm_b["starts_after_block"], 0)
        self.assertEqual(cm_b["item_failed"], 0)
        m_b = R.metrics(reader_b)
        self.assertEqual(m_b["auth_retry"]["first_stop_error"], "LOGIN_REDIRECT")
        self.assertEqual(m_b["concurrency"]["first_block_seq"], 2)

        # metrics-shard CLI exposes the same corrected concurrency block.
        for r, want_item_failed, want_block_seq in (
                (reader_a, 2, None), (reader_b, 0, 2)):
            buf = io.StringIO()
            with patch.object(sys, "argv", ["verify.py", "metrics-shard",
                                           "--archive", str(r.path)]), \
                    patch.object(V, "worktree_head", return_value=COMMIT), \
                    redirect_stdout(buf):
                code = V.main()
            self.assertEqual(code, 0)
            out = json.loads(buf.getvalue())
            self.assertEqual(out["concurrency"]["item_failed"], want_item_failed)
            self.assertEqual(out["concurrency"]["first_block_seq"], want_block_seq)
            if want_block_seq is None:
                self.assertEqual(out["concurrency"]["residual_system_jobs"], 0)

        # Pure b0.1 parity: fields match legacy L.ITEM_ERRORS / L.BLOCK_ERRORS formula.
        b01_ids = [931301, 931302, 931303]

        def respond_b01(job):
            if job["stage"] == "review":
                return dict(latency=0.0, wire=review_wire(210))
            if job["stage"] == "detail":
                return dict(latency=0.0, wire=detail_wire(job["appid"], name=f"Game {job['appid']}"))
            if job["appid"] in (931301, 931302):
                return dict(status=302, latency=0.0)
            return dict(latency=0.0, wire=html_wire(job["appid"], ("AlreadyOk",)))

        b01_reader = make_package(
            self.root / "b01_cm_ledger", self.root / "b01_cm.zip", "b01-cm-legacy-parity",
            E1, [("bench_c1", b01_ids, {})], respond_b01)
        self.addCleanup(b01_reader.close)
        rows_b01 = b01_reader.attempts
        cm_b01 = R.concurrency_metrics(b01_reader)
        legacy_item_failed = sum(1 for r in rows_b01 if r["stage"] != "catalog"
                                 and r["error"] in L.ITEM_ERRORS)
        legacy_bad = sum(1 for r in rows_b01 if r["error"])
        legacy_blocked = [r for r in rows_b01 if r["http"] in (401, 403, 429)
                          or r["error"] in L.BLOCK_ERRORS]
        self.assertEqual(legacy_item_failed, 2)
        self.assertEqual(cm_b01["item_failed"], legacy_item_failed)
        self.assertEqual(cm_b01["system_failed"], legacy_bad - legacy_item_failed)
        self.assertEqual(cm_b01["first_block_seq"],
                         legacy_blocked[0]["seq"] if legacy_blocked else None)
        self.assertIsNone(cm_b01["first_block_seq"])
        self.assertEqual(cm_b01["residual_system_jobs"], 0)


class SpecV2SampleTests(unittest.TestCase):
    """Spec v2 section 8.2 frozen acceptance samples S1-S6 (100% offline, synthetic secrets).

    Run all six samples together with:
      python -I -B -X utf8 -m unittest discover -s tests -k "SpecV2SampleTests"
    """

    S1_TAGS = ["Action", "Indie", "Adventure", "RPG", "Strategy", "Simulation",
               "Early Access", "Singleplayer", "Atmospheric", "Story Rich",
               "Exploration", "Survival", "Open World", "Fantasy", "PvE", "Co-op"]

    def setUp(self):
        scratch = L.BASE / "_scratch"
        scratch.mkdir(exist_ok=True)
        self.tmp = tempfile.TemporaryDirectory(dir=scratch)
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.creds = {
            "steamLoginSecure": "SYNTHETIC_STEAMLOGINSECURE_S6_0123456789abcdef",
            "sessionid": "SYNTHETIC_SESSIONID_S6_0123456789abcdef",
        }
        self.g_session = "SYNTHETIC_G_SESSIONID_S6_ABCDEF987654321"

    def assertInvalid(self, code, func, *args, **kwargs):
        with self.assertRaises(P.Invalid) as caught:
            func(*args, **kwargs)
        self.assertEqual(caught.exception.args[0], code)

    def s1_page(self, appid, tags=None, extra=None):
        """Stage-0 normal_app DOM form: en html, title, canonical, popular_tags anchors."""
        tags = list(tags if tags is not None else self.S1_TAGS)
        if extra is None:
            extra = f'<script>var g_sessionID = "{self.g_session}";</script>'
        anchors = "".join(
            f'<a href="https://store.steampowered.com/tags/en/{t}" '
            f'class="app_tag" style="display:inline-block">{t}</a>' for t in tags)
        return (
            f'<html lang="en"><head><meta charset="utf-8">'
            f'<title>Normal Sample Game</title>'
            f'<link rel="canonical" href="https://store.steampowered.com/app/{appid}/Normal-Sample-Game/">'
            f'</head><body>{extra}<div id="appHubAppName">Normal Sample Game</div>'
            f'<div class="popular_tags">{anchors}</div></body></html>'
        ).encode("utf-8")

    def seed_b01(self, label, appids, start=E1, html_fail=True):
        def respond(job):
            st, appid = job["stage"], job["appid"]
            if st == "review":
                return dict(latency=0.0, wire=review_wire(220))
            if st == "detail":
                return dict(latency=0.0, wire=detail_wire(appid, name=f"Seed Game {appid}"))
            if html_fail:
                return dict(status=302, latency=0.0)
            return dict(latency=0.0, wire=html_wire(appid, ("PreExistingTag",)))

        reader = make_package(
            self.root / f"seed_ledger_{label}", self.root / f"seed_{label}.zip",
            f"seed-b01-{label}", start, [("bench_c1", list(appids), {})], respond)
        self.addCleanup(reader.close)
        return reader

    def merge_db(self, bundles, name):
        path = self.root / name
        counts = E.make_series_db(path, list(bundles))
        self.assertEqual(counts["games"], counts["admissions"])
        return path

    def run_b02(self, plan, start, respond, creds=None, label=None):
        label = label or plan.batch_id
        plan_path = self.root / f"{plan.batch_id}.plan.json"
        plan.write(plan_path)
        cfg = BATCH.BatchConfig.from_dict(config_dict(
            plan.batch_id, mode="retry_gap", plan_path=str(plan_path),
            plan_sha256=plan.sha256, protocol="rv-s1-b0.2", store_min_gap_s=2.6,
            review_min_gap_s=2.6, max_calls=max(50, len(plan.items) * 3),
            window_seconds=3600, reserve_seconds=45))
        folder = self.root / f"auth_ledger_{label}"
        L.create(folder, start, 0.0, config=cfg, plan_items=plan.items,
                 plan_bytes=plan.data)
        outcome = simulate_auth_v2(folder, cfg, respond,
                                   creds=creds if creds is not None else self.creds)
        reader = B.seal_shard(folder, self.root / f"{label}.zip", script_commit=COMMIT)
        self.addCleanup(reader.close)
        return outcome, cfg, folder, reader

    def make_plan_doc(self, batch_id, appids, wave="smp", date_str="20270201"):
        from steam import plan as PLAN
        items = [dict(ordinal=n, appid=a, cohort="retry_gap", force_full=0,
                      target_stages=["html"])
                 for n, a in enumerate(appids, 1)]
        doc = dict(schema=PLAN.PLAN_SCHEMA, kind="retry_gap", mode="retry_gap",
                   batch_id=batch_id, protocol="rv-s1-b0.2", cohort="retry_gap",
                   counts={"retry_gap": len(items)}, items=items)
        return PLAN._plan(doc)

    # ------------------------------------------------------------------ S1 -- #
    def test_S1_normal_recovery_real_form(self):
        from steam import plan as PLAN
        a_gap, a_ok = 960101, 960102
        seed_reader = self.seed_b01("s1", [a_gap, a_ok], html_fail=True)
        # a_ok was not 302 before? Keep both RETRY then only run a_gap so a_gap recovers.
        seed_db = self.merge_db([seed_reader], "s1_before.sqlite")
        plan = PLAN.plan_retry_gap(seed_db, failures=["HTTP_302"], appids=[a_gap],
                                   wave="s1w", date_str="20270201")[0]
        self.assertEqual(plan.appids, [a_gap])

        raw_html = self.s1_page(a_gap, self.S1_TAGS)
        # Pure function assertions first: HTTP 200, normal_app, lang=en, ordered tags.
        pure = C.classify_auth_response(a_gap, 200, {"Set-Cookie": "ignored=1"},
                                        raw_html, creds=self.creds)
        self.assertEqual(pure["http"], 200)
        self.assertEqual(pure["page_kind"], "normal_app")
        self.assertEqual(pure["html_lang"], "en")
        self.assertIsNone(pure["error"])
        parsed_tags = P.parse_html_tags_only(pure["body_out"], appid=a_gap)
        self.assertEqual(parsed_tags, self.S1_TAGS)
        self.assertTrue(12 <= len(parsed_tags) <= 20)
        self.assertEqual(pure["body_out"], P.packed({
            "appid": a_gap, "format": "html_tags_only", "lang": "en", "tags": self.S1_TAGS}))
        self.assertNotIn(b"<html", pure["body_out"])

        outcome, cfg, folder, reader = self.run_b02(
            plan, E1 + 3600.0, lambda job: dict(status=200, headers={}, body=raw_html),
            label="s1_ok")
        self.assertEqual(outcome, "DONE")
        self.assertEqual(len(reader.attempts), 1)
        att = reader.attempts[0]
        self.assertIsNone(att["error"])
        self.assertEqual(reader.records[att["artifact"]]["kind"], "html_tags_only")
        self.assertEqual(att["wire_sha"], P.digest(raw_html))
        self.assertEqual(att["wire_bytes"], len(raw_html))
        stored = reader.body(att)
        self.assertEqual(stored, pure["body_out"])
        self.assertNotIn(b"<html", stored)
        self.assertEqual(reader.auth_diag[0]["tag_count"], len(self.S1_TAGS))
        self.assertEqual(reader.auth_diag[0]["html_lang"], "en")

        merged_db = self.merge_db([seed_reader, reader], "s1_after.sqlite")
        db = E.open_ro(merged_db)
        try:
            self.assertEqual(db.execute(
                "SELECT html_status FROM games WHERE appid=?", (a_gap,)).fetchone()[0], "OK")
            stored_tags = [r[0] for r in db.execute(
                "SELECT tag FROM tags WHERE appid=? AND active=1 ORDER BY tag_rank",
                (a_gap,))]
            self.assertEqual(stored_tags, self.S1_TAGS)
            self.assertEqual(db.execute(
                "SELECT count(*) FROM gaps WHERE appid=? AND stage='html'",
                (a_gap,)).fetchone()[0], 0)
        finally:
            db.close()
        # No raw HTML anywhere in ledger raw/ or archive raw members.
        self.assertEqual([p.name for p in (folder / "raw").iterdir()],
                         [Path(att["artifact"]).name])
        for name in [n for n in reader.records if n.startswith("raw/")]:
            self.assertNotIn(b"<html", reader.read_member(name))
        self.assertEqual(C.scan_secret_leaks([folder, reader.path], self.creds), [])

    # ------------------------------------------------------------------ S2 -- #
    def test_S2_site_error_terminal_once_no_retry_no_stop_excluded_later(self):
        from steam import plan as PLAN
        appids = [960201, 960202, 960203, 960204, 960205]  # 5 consecutive SITE_ERROR
        seed_reader = self.seed_b01("s2", appids)
        seed_db = self.merge_db([seed_reader], "s2_before.sqlite")
        plans = PLAN.plan_retry_gap(seed_db, failures=["HTTP_302"], wave="s2w",
                                    date_str="20270201")
        self.assertEqual(len(plans), 1)
        plan = plans[0]
        self.assertEqual(plan.appids, appids)

        bodies = {
            "title": b'<html><head><title>Site Error</title></head><body>Steam error page</body></html>',
            "region1": b'<html lang="en"><head><title>Steam</title></head><body>Not available to purchase: unavailable in your region</body></html>',
            "region2": b'<html lang="en"><body>This game is not available in your region.</body></html>',
        }
        order = ["title", "region1", "region2", "title", "region1"]

        def respond(job):
            kind = order[job["appid"] - appids[0]]
            return dict(status=200, headers={}, body=bodies[kind], latency=0.3)

        outcome, cfg, folder, reader = self.run_b02(plan, E1 + 3600.0, respond,
                                                    label="s2_site")
        # 5 consecutive SITE_ERROR: zero retries, NO 3-error CHECK stop, DONE.
        self.assertEqual(outcome, "DONE")
        self.assertEqual(reader.control["status"], "DONE")
        self.assertEqual(len(reader.attempts), len(appids))  # 1 attempt per app, 0 retries
        self.assertTrue(all(r["try_no"] == 1 and r["error"] == "SITE_ERROR" and
                            r["http"] == 200 and r["artifact"] is None
                            for r in reader.attempts))
        self.assertTrue(all(d["error"] == "SITE_ERROR" and d["tag_count"] is None
                            and d["has_site_error_marker"] is True
                            for d in reader.auth_diag))
        self.assertTrue(all(j["state"] == "failed" for j in reader.jobs))
        self.assertEqual(list((folder / "raw").iterdir()), [])
        # Pure classifier page_kind is site_error for both forms.
        for k, body in bodies.items():
            r = C.classify_auth_response(appids[0], 200, {}, body, creds=self.creds)
            self.assertEqual((r["page_kind"], r["error"]), ("site_error", "SITE_ERROR"))

        merged_db = self.merge_db([seed_reader, reader], "s2_after.sqlite")
        db = E.open_ro(merged_db)
        try:
            for a in appids:
                self.assertEqual(db.execute(
                    "SELECT html_status FROM games WHERE appid=?", (a,)).fetchone()[0], "RETRY")
                self.assertEqual(db.execute(
                    "SELECT count(*) FROM tags WHERE appid=?", (a,)).fetchone()[0], 0)
            gap_rows = [tuple(r) for r in db.execute(
                "SELECT appid,failure FROM gaps WHERE stage='html' ORDER BY appid")]
            self.assertEqual(gap_rows, [(a, "SITE_ERROR") for a in appids])
        finally:
            db.close()
        # Later batches never select them by default (and exclude_failures still wins
        # even if caller explicitly lists SITE_ERROR in failures).
        for flist in (None, ["HTTP_302", "SITE_ERROR"]):
            kw = {} if flist is None else {"failures": flist}
            later = PLAN.plan_retry_gap(merged_db, wave="s2later", date_str="20270202", **kw)
            picked = {a for p in later for a in p.appids}
            self.assertEqual(picked & set(appids), set())

    # ------------------------------------------------------------------ S3 -- #
    def test_S3_batch_stop_and_redirect_split(self):
        from steam import plan as PLAN
        base_appid = 960300

        stop_cases = [
            ("login_302", dict(status=302, headers={
                "Location": "https://store.steampowered.com/login/?redir=RAWLOC_MARKER_30303"},
                body=None), "LOGIN_REDIRECT", "login"),
            ("agecheck_302", dict(status=302, headers={
                "Location": "https://store.steampowered.com/agecheck/app/960301/?RAWLOC_MARKER_30303=1"},
                body=None), "AGECHECK_302", "agecheck"),
            ("http401", dict(status=401, body=None), "HTTP_401", None),
            ("http403", dict(status=403, body=None), "HTTP_403", None),
            ("http429", dict(status=429, headers={"Retry-After": "60"}, body=None), "HTTP_429", None),
            ("challenge_id", dict(status=200, body=b'<html><body><div id="captcha"></div></body></html>'),
             "CHALLENGE", None),
            ("challenge_title", dict(status=200, body=b'<html><title>Access Denied</title></html>'),
             "CHALLENGE", None),
        ]
        for idx, (name, trig_resp, expected_err, expected_rclass) in enumerate(stop_cases):
            with self.subTest(case=name):
                appids = [base_appid + 10 * (idx + 1) + k for k in range(3)]
                plan = self.make_plan_doc(f"auth-s3-{name}", appids)
                calls = []

                def respond(job):
                    calls.append(job["appid"])
                    if job["appid"] == appids[1]:
                        return dict(trig_resp, latency=0.2)
                    return dict(status=200, body=html_wire(job["appid"], ("TagA", "TagB")),
                                latency=0.2)

                start = E1 + 86400.0 * (idx + 2)
                outcome, cfg, folder, reader = self.run_b02(plan, start, respond,
                                                            label=f"s3_{name}")
                # (a)(b) immediate BLOCKED, zero retry on trigger, items after NOT_STARTED.
                self.assertEqual(outcome, "BLOCKED")
                self.assertEqual(len(reader.attempts), 2)
                self.assertEqual([r["try_no"] for r in reader.attempts], [1, 1])
                self.assertEqual(reader.attempts[1]["error"], expected_err)
                self.assertEqual(calls, appids[:2])  # third item's transport never called
                self.assertEqual(reader.auth_diag[1]["error"], expected_err)
                self.assertEqual(reader.auth_diag[1]["redirect_class"], expected_rclass)
                self.assertIsNone(reader.auth_diag[1]["tag_count"])
                states = {j["appid"]: j["state"] for j in reader.jobs}
                self.assertEqual(states[appids[2]], "queued")

                # Fresh standalone series DB: unexecuted item is NOT_STARTED in gaps.
                fresh_db = self.merge_db([reader], f"s3_fresh_{name}.sqlite")
                db = E.open_ro(fresh_db)
                try:
                    ns = db.execute(
                        "SELECT status,failure,seq FROM stage_status "
                        "WHERE appid=? AND stage='html'", (appids[2],)).fetchone()
                    self.assertEqual(tuple(ns), ("NOT_STARTED", "NOT_STARTED", None))
                    self.assertIsNotNone(db.execute(
                        "SELECT 1 FROM gaps WHERE appid=? AND failure='NOT_STARTED'",
                        (appids[2],)).fetchone())
                finally:
                    db.close()

                # Raw Location never persisted in any ledger file or zip member.
                marker = b"RAWLOC_MARKER_30303"
                for f in folder.rglob("*"):
                    if f.is_file():
                        self.assertNotIn(marker, f.read_bytes(), str(f))
                import zipfile
                with zipfile.ZipFile(reader.path, "r") as z:
                    for member in z.namelist():
                        self.assertNotIn(marker, z.read(member), member)
                self.assertEqual(C.scan_secret_leaks([folder, reader.path], self.creds), [])

        # (c) Non-login/non-agecheck redirects -> per-item REDIRECT_OTHER and CONTINUE.
        appids_c = [960901, 960902, 960903, 960904]
        plan_c = self.make_plan_doc("auth-s3-redirect-other", appids_c)
        locs = {
            960901: ("https://store.steampowered.com/?from=HOME_RAWLOC_XYZ", "store_home"),
            960902: (f"https://store.steampowered.com/app/960902/Slug-Here/?k=SLUG_RAWLOC_XYZ",
                     "same_app_slug"),
            960903: ("/sale/something/?z=OTHER_RAWLOC_XYZ", "other"),
        }

        def respond_c(job):
            appid = job["appid"]
            if appid in locs:
                return dict(status=302, headers={"Location": locs[appid][0]}, latency=0.2)
            return dict(status=200, body=html_wire(appid, ("KeptGoing",)), latency=0.3)

        outcome_c, cfg_c, folder_c, reader_c = self.run_b02(
            plan_c, E1 + 900000.0, respond_c, label="s3_other")
        self.assertEqual(outcome_c, "DONE")
        self.assertEqual(len(reader_c.attempts), 4)
        self.assertEqual([r["error"] for r in reader_c.attempts],
                         ["REDIRECT_OTHER", "REDIRECT_OTHER", "REDIRECT_OTHER", None])
        self.assertTrue(all(r["try_no"] == 1 for r in reader_c.attempts))
        self.assertEqual([d["redirect_class"] for d in reader_c.auth_diag[:3]],
                         ["store_home", "same_app_slug", "other"])
        allowed_classes = {"login", "agecheck", "store_home", "same_app_slug", "other"}
        self.assertTrue(all(d["redirect_class"] in allowed_classes
                            for d in reader_c.auth_diag[:3]))
        import zipfile
        for token in (b"HOME_RAWLOC_XYZ", b"SLUG_RAWLOC_XYZ", b"OTHER_RAWLOC_XYZ"):
            for f in folder_c.rglob("*"):
                if f.is_file():
                    self.assertNotIn(token, f.read_bytes())
            with zipfile.ZipFile(reader_c.path, "r") as z:
                for member in z.namelist():
                    self.assertNotIn(token, z.read(member))

    # ------------------------------------------------------------------ S4 -- #
    def test_S4_mixed_series_build_audit_rebuild_17csv_and_fts(self):
        from steam import plan as PLAN
        a_ok, a_site, a_redir = 961001, 961002, 961003
        b0_reader = self.seed_b01("s4", [a_ok, a_site, a_redir])
        seed_db = self.merge_db([b0_reader], "s4_before.sqlite")
        plan = PLAN.plan_retry_gap(seed_db, failures=["HTTP_302"], wave="s4w",
                                   date_str="20270203")[0]
        self.assertEqual(plan.appids, [a_ok, a_site, a_redir])

        def respond_auth(job):
            appid = job["appid"]
            if appid == a_ok:
                return dict(status=200, body=self.s1_page(appid, ["S4RecoverTagAlpha", "Indie", "RPG"]))
            if appid == a_site:
                return dict(status=200, body=b"<html><title>Site Error</title></html>")
            return dict(status=302, headers={"Location": "https://store.steampowered.com/"})

        outcome, cfg, folder, auth_reader = self.run_b02(plan, E1 + 3600.0, respond_auth,
                                                         label="s4_b02")
        self.assertEqual(outcome, "DONE")
        readers = [b0_reader, auth_reader]

        # Library build/audit/rebuild + V.main() CLI exit 0 for all three.
        target = self.root / "s4_series"
        sha = E.build_series(readers, target, COMMIT)
        m = E.audit_series(target, readers, sha)
        rb = E.rebuild_series(target, readers, m)
        self.assertTrue(rb["byte_identical"])

        def run_cli(*argv):
            buf = io.StringIO()
            with patch.object(sys, "argv", ["verify.py", *argv]), \
                    patch.object(V, "worktree_head", return_value=COMMIT), \
                    redirect_stdout(buf):
                code = V.main()
            return code, json.loads(buf.getvalue()) if code == 0 else buf.getvalue()

        arch_args = []
        for r in readers:
            arch_args.extend(["--archive", str(r.path)])
        code_b, out_b = run_cli("build-series", *arch_args, "--target",
                                str(self.root / "s4_series_cli"))
        self.assertEqual(code_b, 0, out_b)
        code_a, out_a = run_cli("audit-series", *arch_args, "--target", str(target))
        self.assertEqual(code_a, 0, out_a)
        code_r, out_r = run_cli("rebuild-series", *arch_args, "--target", str(target))
        self.assertEqual(code_r, 0, out_r)
        self.assertTrue(out_r["rebuilt"]["byte_identical"])
        self.assertEqual(out_a["series_id"], m["series_id"])
        self.assertEqual(m["protocol"], "mixed")
        self.assertEqual([b["protocol"] for b in m["included_batches"]],
                         ["rv-s1-b0.1", "rv-s1-b0.2"])

        # Pure b0.1 series for 17-CSV column comparison and zero-drift shape.
        pure_target = self.root / "s4_pure_b01_series"
        pure_sha = E.build_series([b0_reader], pure_target, COMMIT)
        pm = E.audit_series(pure_target, [b0_reader], pure_sha)
        self.assertEqual(pm["protocol"], "rv-s1-b0.1")
        self.assertEqual(pm["series_id"], E.SERIES_ID_PREFIX + P.digest(P.packed(
            [[b0_reader.batch_id, b0_reader.sha256]]))[:16])
        self.assertEqual(set(pm["included_batches"][0]), E.BATCH_RECORD_KEYS)
        self.assertTrue(E.rebuild_series(pure_target, [b0_reader], pm)["byte_identical"])

        csv_files = sorted((target / "csv").glob("*.csv"))
        self.assertEqual(len(csv_files), 17)
        self.assertEqual(len(E.TABLES), 17)
        for p in csv_files:
            pure_header = (pure_target / "csv" / p.name).read_bytes().split(b"\r\n")[0]
            mixed_header = p.read_bytes().split(b"\r\n")[0]
            self.assertEqual(mixed_header, pure_header, p.name)

        db = E.open_ro(target / E.DB)
        try:
            self.assertEqual(M._schema(db), "rv-steam-local-3")
            self.assertEqual(db.execute(
                "SELECT html_status FROM games WHERE appid=?", (a_ok,)).fetchone()[0], "OK")
            self.assertEqual([r[0] for r in db.execute(
                "SELECT tag FROM tags WHERE appid=? AND active=1 ORDER BY tag_rank",
                (a_ok,))], ["S4RecoverTagAlpha", "Indie", "RPG"])
            self.assertEqual(db.execute(
                "SELECT count(*) FROM gaps WHERE appid=? AND stage='html'",
                (a_ok,)).fetchone()[0], 0)
            gap_fail = {r["appid"]: r["failure"] for r in db.execute(
                "SELECT appid,failure FROM gaps WHERE stage='html'")}
            self.assertEqual(gap_fail, {a_site: "SITE_ERROR", a_redir: "REDIRECT_OTHER"})
            self.assertEqual(db.execute(
                "SELECT count(*) FROM tags WHERE appid IN (?,?)", (a_site, a_redir)).fetchone()[0], 0)
            self.assertIn(a_ok, [r[0] for r in db.execute(
                "SELECT rowid FROM game_fts WHERE game_fts MATCH ?", ("S4RecoverTagAlpha",))])
        finally:
            db.close()

    # ------------------------------------------------------------------ S5 -- #
    def test_S5_reuse_idempotence_and_resume_after_stop(self):
        from steam import plan as PLAN
        appids = list(range(962001, 962009))  # 8 admitted HTTP_302 items
        b0_reader = self.seed_b01("s5", appids)
        v0_db = self.merge_db([b0_reader], "s5_v0.sqlite")

        # 1) Second planning on the same DB is byte-identical and names never collide.
        first_pass = PLAN.plan_retry_gap(v0_db, failures=["HTTP_302"], shard_size=3,
                                         wave="reuse", date_str="20270210")
        second_pass = PLAN.plan_retry_gap(v0_db, failures=["HTTP_302"], shard_size=3,
                                          wave="reuse", date_str="20270210")
        self.assertEqual([p.data for p in first_pass], [p.data for p in second_pass])
        self.assertEqual([p.sha256 for p in first_pass], [p.sha256 for p in second_pass])
        self.assertEqual([len(p.appids) for p in first_pass], [3, 3, 2])
        batch_ids_seen = [p.batch_id for p in first_pass]
        self.assertEqual(len(batch_ids_seen), len(set(batch_ids_seen)))

        # 2) Run shard 1: 1 recovered, 1 SITE_ERROR, 1 REDIRECT_OTHER; merge into v1.
        p1 = first_pass[0]

        def respond_s1(job):
            a = job["appid"]
            if a == appids[0]:
                return dict(status=200, body=self.s1_page(a, ["ReuseAlphaTag", "Indie"]))
            if a == appids[1]:
                return dict(status=200, body=b"<html><title>Site Error</title></html>")
            return dict(status=302, headers={"Location": "https://store.steampowered.com/"})

        outcome1, _, _, r_s1 = self.run_b02(p1, E1 + 3600.0, respond_s1, label="s5_pass1")
        self.assertEqual(outcome1, "DONE")
        v1_db = self.merge_db([b0_reader, r_s1], "s5_v1.sqlite")

        # After merge: recovered and permanent failures are not re-queued.
        next_plans = PLAN.plan_retry_gap(v1_db, failures=["HTTP_302"], wave="reuse",
                                         date_str="20270211", shard_size=10)
        self.assertEqual(next_plans[0].appids, appids[3:])
        self.assertNotIn(next_plans[0].batch_id, batch_ids_seen)
        batch_ids_seen.extend(p.batch_id for p in next_plans)

        # Sealed-but-unmerged shard skipped via exclude_appids.
        skip_plans = PLAN.plan_retry_gap(v1_db, failures=["HTTP_302"],
                                         exclude_appids=appids[3:6],
                                         wave="reuse", date_str="20270211")
        self.assertEqual(skip_plans[0].appids, appids[6:])

        # 3) Mid-way stop batch on a 4-item slice: partial success, then LOGIN_REDIRECT,
        # leaving 2 NOT_STARTED items behind.
        resume_slice = PLAN.plan_retry_gap(v1_db, failures=["HTTP_302"],
                                           appids=appids[3:7], wave="reuse",
                                           date_str="20270211")
        p_mid = resume_slice[0]
        self.assertEqual(p_mid.appids, appids[3:7])
        mid_calls = []

        def respond_mid(job):
            a = job["appid"]
            mid_calls.append(a)
            if a == appids[3]:
                return dict(status=200, body=self.s1_page(a, ["PartialRecoverTag"]))
            return dict(status=302, headers={
                "Location": "https://store.steampowered.com/login/?redir=/app/"})

        outcome_mid, _, folder_mid, r_mid = self.run_b02(
            p_mid, E1 + 7200.0, respond_mid, label="s5_midstop")
        self.assertEqual(outcome_mid, "BLOCKED")
        self.assertEqual(mid_calls, appids[3:5])  # items 6,7 never sent
        self.assertEqual(len(r_mid.attempts), 2)
        states_mid = {j["appid"]: j["state"] for j in r_mid.jobs}
        self.assertEqual(states_mid[appids[5]], "queued")
        self.assertEqual(states_mid[appids[6]], "queued")

        v2_db = self.merge_db([b0_reader, r_s1, r_mid], "s5_v2.sqlite")
        db = E.open_ro(v2_db)
        try:
            hs = {r["appid"]: r["html_status"] for r in db.execute(
                "SELECT appid,html_status FROM games")}
            self.assertEqual(hs[appids[0]], "OK")      # recovered earlier
            self.assertEqual(hs[appids[3]], "OK")      # recovered in stopped batch
            self.assertEqual(hs[appids[1]], "RETRY")   # SITE_ERROR
            self.assertEqual(hs[appids[2]], "RETRY")   # REDIRECT_OTHER
            for a in (appids[5], appids[6]):
                self.assertIsNotNone(db.execute(
                    "SELECT 1 FROM gaps WHERE appid=? AND stage='html'", (a,)).fetchone())
        finally:
            db.close()

        # 4) Next slice after stop: NOT_STARTED (and F2-preserved) items auto-enter,
        # recovered/SITE_ERROR/REDIRECT_OTHER never re-enter; deterministic shards.
        auto_plans = PLAN.plan_retry_gap(v2_db, failures=["HTTP_302"], shard_size=2,
                                         wave="reuse", date_str="20270212")
        auto_plans2 = PLAN.plan_retry_gap(v2_db, failures=["HTTP_302"], shard_size=2,
                                          wave="reuse", date_str="20270212")
        self.assertEqual([p.data for p in auto_plans], [p.data for p in auto_plans2])
        auto_ids = sorted(a for p in auto_plans for a in p.appids)
        self.assertEqual(auto_ids, [appids[5], appids[6], appids[7]])
        # Re-login SOP failure allowlist also picks up the item stopped at LOGIN_REDIRECT.
        relogin_plans = PLAN.plan_retry_gap(
            v2_db, failures=["HTTP_302", "LOGIN_REDIRECT"], wave="reuse",
            date_str="20270212")
        self.assertEqual(relogin_plans[0].appids,
                         [appids[4], appids[5], appids[6], appids[7]])
        new_batch_ids = [p.batch_id for p in auto_plans]
        self.assertFalse(set(new_batch_ids) & set(batch_ids_seen))
        self.assertEqual(len(new_batch_ids), len(set(new_batch_ids)))

    # ------------------------------------------------------------------ S6 -- #
    def test_S6_credential_offense_defense(self):
        from steam import plan as PLAN
        import urllib.parse
        import zipfile

        # Fixture A: normal HTML containing g_sessionID-style markup + sessionid text.
        appids_a = [963001, 963002]
        plan_a = self.make_plan_doc("auth-s6-a", appids_a)
        extra_a = (f'<script type="text/javascript">var g_sessionID = "{self.g_session}"; '
                   f'var sessionid = "{self.creds["sessionid"]}";</script>')
        outcome_a, _, folder_a, reader_a = self.run_b02(
            plan_a, E1 + 3600.0,
            lambda job: dict(status=200, body=self.s1_page(job["appid"], self.S1_TAGS,
                                                           extra=extra_a)),
            label="s6_a")
        self.assertEqual(outcome_a, "DONE")  # runtime guard does NOT false-positive
        self.assertTrue(all(r["error"] is None for r in reader_a.attempts))
        merged_a = self.merge_db([reader_a], "s6_a.sqlite")
        csv_dir = self.root / "s6_a_csv"
        csv_dir.mkdir()
        db = E.open_ro(merged_a)
        try:
            for table in E.TABLES:
                E.write_table(db, table, csv_dir / f"{table}.csv")
        finally:
            db.close()

        secret_cookies = {
            "steamLoginSecure": self.creds["steamLoginSecure"],
            "sessionid": self.creds["sessionid"],
            "g_sessionID": self.g_session,
        }
        for target in (folder_a, reader_a.path, merged_a, csv_dir):
            self.assertEqual(C.scan_secret_leaks([target], secret_cookies), [],
                             f"session leakage in {target}")
        with zipfile.ZipFile(reader_a.path, "r") as z:
            for name in z.namelist():
                data = z.read(name)
                if name.startswith("raw/"):
                    self.assertNotIn(b"g_sessionID", data)
                    self.assertNotIn(b"<html", data)

        # Fixture B: steamLoginSecure test value containing %7C%7C; three echo forms
        # (raw, unquoted '||', lowercase '%7c%7c') must all trip SECRET_GUARD with zero leak.
        steam_value_b = "SYNTHETIC_STEAMLOGINSECURE_S6%7C%7C0123456789abcdef"
        creds_b = dict(self.creds, steamLoginSecure=steam_value_b)
        secret_cookies_b = {
            "steamLoginSecure": steam_value_b,
            "sessionid": self.creds["sessionid"],
            "g_sessionID": self.g_session,
        }
        unquoted_b = urllib.parse.unquote(steam_value_b)
        self.assertIn("||", unquoted_b)
        lower_pct_b = steam_value_b.replace("%7C%7C", "%7c%7c")
        self.assertIn("%7c%7c", lower_pct_b)
        b_cases = (("raw", steam_value_b, E1 + 7200.0),
                   ("unquoted", unquoted_b, E1 + 10800.0),
                   ("lower_pct", lower_pct_b, E1 + 14400.0))
        for mode, echoed, start_b in b_cases:
            with self.subTest(mode=mode):
                appids_b = [963101, 963102, 963103]
                plan_b = self.make_plan_doc(f"auth-s6-b-{mode}", appids_b)
                b_calls = []

                def respond_b(job):
                    b_calls.append(job["appid"])
                    if job["appid"] == appids_b[1]:
                        return dict(status=200, headers={"Set-Cookie": f"steamLoginSecure={echoed}"},
                                    body=self.s1_page(job["appid"], extra=f"<!-- {echoed} -->"))
                    return dict(status=200, body=self.s1_page(job["appid"], self.S1_TAGS))

                outcome_b, _, folder_b, reader_b = self.run_b02(
                    plan_b, start_b, respond_b, creds=creds_b, label=f"s6_b_{mode}")
                self.assertEqual(outcome_b, "BLOCKED")  # immediate SECRET_GUARD stop
                self.assertEqual(b_calls, appids_b[:2])  # third item never requested
                self.assertEqual(len(reader_b.attempts), 2)
                bad_row = reader_b.attempts[1]
                self.assertEqual(bad_row["error"], "SECRET_GUARD")
                self.assertEqual(bad_row["try_no"], 1)
                self.assertIsNone(bad_row["artifact"])
                self.assertIsNone(bad_row["bytes"])
                self.assertIsNone(bad_row["sha256"])
                # Zero raw payload on disk: only item 1's projection exists under raw/.
                self.assertEqual(sorted(p.name for p in (folder_b / "raw").iterdir()),
                                 ["000001.body"])
                self.assertEqual(sorted(p for p in reader_b.records if p.startswith("raw/")),
                                 ["raw/000001.body"])
                # Zero secret value (any case/encoding form) or key fragment in ledger/zip.
                for target in (folder_b, reader_b.path):
                    self.assertEqual(C.scan_secret_leaks([target], secret_cookies_b), [],
                                     f"secret leaked to {target}")
                echoed_lower_b = echoed.lower().encode("utf-8")
                for f in folder_b.rglob("*"):
                    if f.is_file():
                        self.assertNotIn(echoed_lower_b, f.read_bytes().lower(), str(f))
                self.assertNotIn(steam_value_b.lower().encode("utf-8"),
                                 (folder_b / "ledger.sqlite").read_bytes().lower())
                db = L.connect(folder_b, readonly=True)
                try:
                    status_txt = P.packed(L.status(db)).decode("utf-8").lower()
                finally:
                    db.close()
                self.assertNotIn(steam_value_b.lower(), status_txt)
                self.assertNotIn(unquoted_b.lower(), status_txt)
                self.assertNotIn("steamLoginSecure", P.packed(reader_b.auth_diag).decode())
                self.assertNotIn(steam_value_b, P.packed(reader_b.attempts).decode())

        # Decoded / encoded variant of steamLoginSecure also trips SECRET_GUARD.
        creds_pct = {"steamLoginSecure": "SYNTHETIC_STEAMLOGINSECURE_100%2F99ZZ"}
        decoded_echo = urllib.parse.unquote(creds_pct["steamLoginSecure"])
        self.assertNotEqual(decoded_echo, creds_pct["steamLoginSecure"])
        r_enc = C.classify_auth_response(
            963201, 200, {}, f"value={decoded_echo}".encode(), creds=creds_pct)
        self.assertEqual(r_enc["error"], "SECRET_GUARD")

    def test_b0_2_crash_restore_reparse_projection_body(self):
        # Simulate crash after L.save(projection) but before L.finish(): attempts row
        # has finished IS NULL while events/*.json and raw/*.body exist on disk.
        appid = 964001
        plan = self.make_plan_doc("auth-restore-proj", [appid])
        cfg = BATCH.BatchConfig.from_dict(config_dict(
            plan.batch_id, mode="retry_gap", plan_path=None, plan_sha256=None,
            protocol="rv-s1-b0.2", store_min_gap_s=2.6, review_min_gap_s=2.6,
            max_calls=10, window_seconds=3600, reserve_seconds=45))
        folder = self.root / "restore_ledger"
        start = E1 + 50000.0
        L.create(folder, start, 0.0, config=cfg, plan_items=plan.items, plan_bytes=plan.data)
        raw_html = self.s1_page(appid, ["RestoreTagA", "RestoreTagB"])
        db = L.connect(folder)
        try:
            worker = L.worker_start(db, start + 0.5)
            row = db.execute("SELECT * FROM jobs LIMIT 1").fetchone()
            seq = L.reserve(db, row, worker, start + 2.6, 2.6, 2.6, 0)
            out = C.classify_auth_response(appid, 200, {}, raw_html, creds=self.creds)
            ev = L.event(seq, start + 3.0, 200, result=out["result"])
            ev["wire_bytes"] = out["wire_bytes"]
            ev["wire_sha"] = out["wire_sha"]
            L.save(folder, ev, out["body_out"], width=6)
            L.save_auth_diag(folder, seq, dict(
                seq=seq, appid=appid, http=200, error=None, wire_bytes=ev["wire_bytes"],
                wire_sha=ev["wire_sha"], redirect_class=None, html_lang="en",
                has_canonical_app=True, has_site_error_marker=False,
                has_challenge_marker=False, tag_count=2), width=6)
            # Crash before L.finish: attempts.finished is still NULL.
            self.assertIsNone(db.execute("SELECT finished FROM attempts WHERE seq=?",
                                         (seq,)).fetchone()[0])
            L.restore(db, folder, start + 10.0)
            self.assertEqual(db.execute("SELECT state FROM jobs WHERE id=?",
                                        (row["id"],)).fetchone()[0], "ok")
            L.worker_stop(db, worker, "DONE", start + 11.0)
        finally:
            db.close()
        reader = B.seal_shard(folder, self.root / "restore.zip", script_commit=COMMIT)
        self.addCleanup(reader.close)
        self.assertEqual(reader.control["status"], "DONE")
        self.assertEqual(P.parse_html_tags_only(reader.body(reader.attempts[0]), appid=appid),
                         ["RestoreTagA", "RestoreTagB"])

        # B2 subcases: crash window after L.save(body/event) with NO diag/*.json written.
        # Both before L.finish (attempts.finished IS NULL) and after L.finish must
        # restore and seal cleanly, rebuilding diag with tag_count == jobs.result.tags.
        for idx, (case_label, already_finished) in enumerate((
                ("before_finish_no_diag", False), ("after_finish_no_diag", True))):
            with self.subTest(case=case_label):
                appid_b = 964101 + idx
                plan_b = self.make_plan_doc(f"auth-restore-nodiag-{idx}", [appid_b])
                cfg_b = BATCH.BatchConfig.from_dict(config_dict(
                    plan_b.batch_id, mode="retry_gap", plan_path=None, plan_sha256=None,
                    protocol="rv-s1-b0.2", store_min_gap_s=2.6, review_min_gap_s=2.6,
                    max_calls=10, window_seconds=3600, reserve_seconds=45))
                folder_b = self.root / f"restore_nodiag_ledger_{idx}"
                start_b = E1 + 60000.0 + idx * 1000.0
                L.create(folder_b, start_b, 0.0, config=cfg_b,
                         plan_items=plan_b.items, plan_bytes=plan_b.data)
                raw_html_b = self.s1_page(appid_b, ["RestoreTagA", "RestoreTagB"])
                db = L.connect(folder_b)
                try:
                    worker = L.worker_start(db, start_b + 0.5)
                    row = db.execute("SELECT * FROM jobs LIMIT 1").fetchone()
                    seq = L.reserve(db, row, worker, start_b + 2.6, 2.6, 2.6, 0)
                    out = C.classify_auth_response(appid_b, 200, {}, raw_html_b,
                                                   creds=self.creds)
                    ev = L.event(seq, start_b + 3.0, 200, result=out["result"])
                    ev["wire_bytes"] = out["wire_bytes"]
                    ev["wire_sha"] = out["wire_sha"]
                    # Only L.save; deliberately never call L.save_auth_diag.
                    L.save(folder_b, ev, out["body_out"], width=6)
                    self.assertFalse((folder_b / "diag" / "000001.json").exists())
                    if already_finished:
                        L.finish(db, folder_b, ev)
                        self.assertIsNotNone(db.execute(
                            "SELECT finished FROM attempts WHERE seq=?", (seq,)).fetchone()[0])
                    else:
                        self.assertIsNone(db.execute(
                            "SELECT finished FROM attempts WHERE seq=?", (seq,)).fetchone()[0])
                    L.restore(db, folder_b, start_b + 10.0)
                    self.assertEqual(db.execute("SELECT state FROM jobs WHERE id=?",
                                                (row["id"],)).fetchone()[0], "ok")
                    self.assertTrue((folder_b / "diag" / "000001.json").is_file())
                    L.worker_stop(db, worker, "DONE", start_b + 11.0)
                finally:
                    db.close()
                reader_b = B.seal_shard(folder_b, self.root / f"restore_nodiag_{idx}.zip",
                                        script_commit=COMMIT)
                self.addCleanup(reader_b.close)
                self.assertEqual(reader_b.control["status"], "DONE")
                self.assertEqual(len(reader_b.auth_diag), 1)
                self.assertEqual(reader_b.auth_diag[0]["tag_count"], 2)
                self.assertEqual(reader_b.auth_diag[0]["html_lang"], "en")
                self.assertIs(reader_b.auth_diag[0]["has_canonical_app"], True)
                self.assertIsNone(reader_b.auth_diag[0]["error"])
                self.assertEqual(reader_b.auth_diag[0]["http"], 200)
                self.assertTrue(L.validate_auth_diag(reader_b.auth_diag[0]))


class AuthClassify200GuardTests(unittest.TestCase):
    """M2: 200-page CHALLENGE > SITE_ERROR priority and login/agecheck normal-page guard."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()  # system temp, outside repo
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.creds = {"steamLoginSecure": "SYNTHETIC_STEAMLOGINSECURE_M2_0123456789abcd",
                      "sessionid": "SYNTHETIC_SESSIONID_M2_9876543210"}

    def page(self, appid, title, tags=(), canonical=None, extra="", lang="en"):
        if canonical is None:
            canonical = f"https://store.steampowered.com/app/{appid}/M2-Slug/"
        links = "".join(
            f'<link rel="canonical" href="{canonical}">' if canonical else "")
        anchors = "".join(
            f'<a href="https://store.steampowered.com/tags/en/{t}" class="app_tag">{t}</a>'
            for t in tags)
        popular = f'<div class="popular_tags">{anchors}</div>' if tags else ""
        return (
            f'<html lang="{lang}"><head><meta charset="utf-8"><title>{title}</title>'
            f'{links}</head><body>{extra}{popular}</body></html>'
        ).encode("utf-8")

    def run_shard(self, name, appids, respond, start):
        items = [dict(ordinal=n, appid=a, cohort="retry_gap", force_full=0,
                      target_stages=["html"])
                 for n, a in enumerate(appids, 1)]
        plan = PLAN._plan(dict(
            schema=PLAN.PLAN_SCHEMA, kind="retry_gap", mode="retry_gap",
            batch_id=f"auth-m2-{name}", protocol="rv-s1-b0.2", cohort="retry_gap",
            counts={"retry_gap": len(items)}, items=items))
        plan_path = self.root / f"{plan.batch_id}.json"
        plan.write(plan_path)
        cfg = BATCH.BatchConfig.from_dict(config_dict(
            plan.batch_id, mode="retry_gap", plan_path=str(plan_path),
            plan_sha256=plan.sha256, protocol="rv-s1-b0.2", store_min_gap_s=2.6,
            review_min_gap_s=2.6, max_calls=20, window_seconds=3600, reserve_seconds=45))
        folder = self.root / f"ledger_{name}"
        L.create(folder, start, 0.0, config=cfg, plan_items=plan.items,
                 plan_bytes=plan.data)
        outcome = simulate_auth_v2(folder, cfg, respond, creds=self.creds)
        reader = B.seal_shard(folder, self.root / f"{name}.zip", script_commit=COMMIT)
        self.addCleanup(reader.close)
        return outcome, folder, reader

    def test_challenge_takes_precedence_over_site_error(self):
        appid = 940101
        both_htmls = [
            b'<html><head><title>Site Error</title></head><body>'
            b'<div id="captcha"></div>unavailable in your region</body></html>',
            # Normal canonical present: captcha id AND "Site Error" title both true.
            self.page(appid, "Site Error", tags=(),
                      extra='<div id="captcha"></div><p>unavailable in your region</p>'),
            # Challenge title words + region text, no canonical.
            b'<html><head><title>Access Denied</title></head>'
            b'<body>not available in your region</body></html>',
        ]
        for idx, body in enumerate(both_htmls):
            with self.subTest(idx=idx):
                r = C.classify_auth_response(appid, 200, {}, body, creds=self.creds)
                self.assertEqual(r["error"], "CHALLENGE")
                self.assertEqual(r["page_kind"], "challenge")
                self.assertIs(r["has_challenge_marker"], True)
                self.assertIs(r["has_site_error_marker"], True)
                self.assertIsNone(r["body_out"])
                self.assertIsNone(r["tag_count"])
                self.assertTrue(L.is_block("rv-s1-b0.2", r["http"], r["error"]))
                err, tags, _ = C.analyze_auth_200(body, appid)
                self.assertEqual((err, tags), ("CHALLENGE", None))

        # End-to-end: first item CHALLENGE + SITE_ERROR page stops shard BLOCKED,
        # zero retry and item 2 transport never called.
        appids = [940111, 940112]
        calls = []

        def respond(job):
            calls.append(job["appid"])
            if job["appid"] == appids[0]:
                return dict(status=200, headers={}, body=both_htmls[1], latency=0.2)
            return dict(status=200, headers={}, body=self.page(job["appid"], "Normal", ["TagA"]),
                        latency=0.2)

        outcome, folder, reader = self.run_shard(
            "chal_prio", appids, respond, E1 + 20000.0)
        self.assertEqual(outcome, "BLOCKED")
        self.assertEqual(calls, [appids[0]])
        self.assertEqual(len(reader.attempts), 1)
        self.assertEqual(reader.attempts[0]["error"], "CHALLENGE")
        self.assertEqual(reader.attempts[0]["try_no"], 1)
        self.assertEqual(reader.auth_diag[0]["error"], "CHALLENGE")
        self.assertIsNone(reader.auth_diag[0]["tag_count"])
        self.assertEqual(list((folder / "raw").iterdir()), [])

    def test_normal_page_protected_from_login_and_agecheck_markers(self):
        appid = 940201
        tags = ["Adventure", "Indie", "RPG"]
        # (b) Required fixture: title contains "Sign In" but canonical + tags normal.
        sign_in_html = self.page(appid, "Sign In to Adventure", tags=tags)
        r = C.classify_auth_response(appid, 200, {}, sign_in_html, creds=self.creds)
        self.assertIsNone(r["error"])
        self.assertEqual(r["page_kind"], "normal_app")
        self.assertEqual(P.parse_html_tags_only(r["body_out"], appid=appid), tags)

        # End-to-end recovery on an admitted HTTP_302 gap: html_status OK, tags
        # written in page order, html gap cleared (same seed pattern as S1).
        def respond_b01(job):
            st, a = job["stage"], job["appid"]
            if st == "review":
                return dict(latency=0.0, wire=review_wire(220))
            if st == "detail":
                return dict(latency=0.0, wire=detail_wire(a, name="Sign In to Adventure"))
            return dict(status=302, latency=0.0)

        b0_reader = make_package(
            self.root / "m2_seed_ledger", self.root / "m2_seed.zip", "m2-seed-b01",
            E1, [("bench_c1", [appid], {})], respond_b01)
        self.addCleanup(b0_reader.close)
        outcome, folder, reader = self.run_shard(
            "normal_signin", [appid], lambda job: dict(
                status=200, headers={}, body=self.page(job["appid"], "Sign In to Adventure",
                                                       tags=tags), latency=0.2),
            E1 + 21000.0)
        self.assertEqual(outcome, "DONE")
        self.assertIsNone(reader.attempts[0]["error"])
        self.assertEqual(reader.auth_diag[0]["tag_count"], len(tags))
        self.assertIs(reader.auth_diag[0]["has_canonical_app"], True)
        self.assertEqual(reader.auth_diag[0]["html_lang"], "en")
        merged = self.root / "m2_normal.sqlite"
        E.make_series_db(merged, [b0_reader, reader])
        db = E.open_ro(merged)
        try:
            self.assertEqual(db.execute(
                "SELECT html_status FROM games WHERE appid=?", (appid,)).fetchone()[0], "OK")
            self.assertEqual([x[0] for x in db.execute(
                "SELECT tag FROM tags WHERE appid=? AND active=1 ORDER BY tag_rank",
                (appid,))], tags)
            self.assertEqual(db.execute(
                "SELECT count(*) FROM gaps WHERE appid=? AND stage='html'",
                (appid,)).fetchone()[0], 0)
        finally:
            db.close()
        self.assertEqual(C.scan_secret_leaks([folder, reader.path], self.creds), [])

        # Other normal-page protections: agecheck words, login form id / action, age inputs.
        protected_cases = [
            ("age gate title", self.page(appid, "Age Gate Chronicles", tags=tags)),
            ("age check title", self.page(appid, "Age Check: Odyssey", tags=tags)),
            ("login_form div", self.page(appid, "Adventure", tags=tags,
                                         extra='<div id="login_form"></div>')),
            ("login form action", self.page(appid, "Adventure", tags=tags,
                                            extra='<form action="https://store.steampowered.com/login"></form>')),
            ("agecheck form", self.page(appid, "Adventure", tags=tags,
                                        extra='<form id="agecheck_form"><input name="ageyear"></form>')),
        ]
        for label, html_b in protected_cases:
            with self.subTest(protected=label):
                pr = C.classify_auth_response(appid, 200, {}, html_b, creds=self.creds)
                self.assertIsNone(pr["error"])
                self.assertEqual(pr["page_kind"], "normal_app")
                self.assertEqual(P.parse_html_tags_only(pr["body_out"], appid=appid), tags)

        # Unprotected pages still stop reliably as LOGIN_REDIRECT / AGECHECK_302.
        real_login = self.page(
            appid, "Sign In", tags=(), canonical="https://store.steampowered.com/login/",
            extra='<form id="login_form" action="/login"></form>')
        rl = C.classify_auth_response(appid, 200, {}, real_login, creds=self.creds)
        self.assertEqual((rl["error"], rl["page_kind"]), ("LOGIN_REDIRECT", "login"))
        self.assertTrue(L.is_block("rv-s1-b0.2", rl["http"], rl["error"]))

        real_age = self.page(
            appid, "Age Gate", tags=(),
            canonical=f"https://store.steampowered.com/agecheck/app/{appid}/",
            extra='<form id="agecheck_form"><select name="ageday"></select>'
                  '<input name="ageyear"></form>')
        ra = C.classify_auth_response(appid, 200, {}, real_age, creds=self.creds)
        self.assertEqual((ra["error"], ra["page_kind"]), ("AGECHECK_302", "agecheck"))
        self.assertTrue(L.is_block("rv-s1-b0.2", ra["http"], ra["error"]))

        # Rule branch: canonical_normal True + login title but store_tags fails -> LOGIN_REDIRECT.
        no_tags_login_title = self.page(appid, "Sign In to Adventure", tags=())
        rn = C.classify_auth_response(appid, 200, {}, no_tags_login_title, creds=self.creds)
        self.assertEqual(rn["error"], "LOGIN_REDIRECT")
        self.assertTrue(L.is_block("rv-s1-b0.2", rn["http"], rn["error"]))


if __name__ == "__main__":
    unittest.main()
