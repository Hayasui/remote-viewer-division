"""B3 offline tests: R5-R7 fixed samples, planner read-only checks, incremental merge.

All synthetic data lives in memory or temporary folders; the signed delivery folder is
only ever read (immutable read-only URI) and its bytes are checked before and after.
No network request and no credential access happens here.
"""
import json
import random
import sqlite3
import sys
import tempfile
import unittest
from datetime import datetime
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from steam import PROTOCOL, SCHEMA
from steam import batch as BATCH
from steam import export as E
from steam import ledger as L
from steam import model as M
from steam import plan as PLAN
from steam import protocol as P
from steam.protocol import Invalid, LANGS

T1 = "2026-11-30T00:00:00Z"
T2 = "2026-12-01T00:00:00Z"
T3 = "2026-12-02T00:00:00Z"
DELIVERY = ROOT / "交付" / "Steam_本机小样_20261222"
COMMIT = "a" * 40


def epoch(text):
    return datetime.fromisoformat(text.replace("Z", "+00:00")).timestamp()


E1, E2, E3 = epoch(T1), epoch(T2), epoch(T3)


def stats(total, positive=None, negative=None):
    if positive is None and negative is None:
        positive, negative = total, 0
    elif negative is None:
        negative = total - positive
    elif positive is None:
        positive = total - negative
    assert positive >= 0 and negative >= 0 and positive + negative == total
    return dict(total_reviews=total, total_positive=positive, total_negative=negative)


def make_stats(value):
    return stats(*value) if isinstance(value, tuple) else stats(value, value)


def detail_value(appid, year=2015, name="A Cottage", **overrides):
    value = dict(
        type="game", steam_appid=appid, name=name,
        release_date=dict(date=f"01 Jan, {year}", coming_soon=False),
        developers=["Studio"], publishers=["Company"], required_age="0",
        genres=[{"id": "1", "description": "Adventure"}],
        categories=[{"id": 8, "description": "Single-player"}],
        short_description="An old farm.",
        about_the_game="<p>Explore a <b>farm</b>.</p><p>Food &amp; water.</p>",
        detailed_description="Repair the house.")
    value.update(overrides)
    return value


def full_obs(appid, at, batch, counts=(150, 100, 20), *, cohort="fixture", year=2015,
             name="A Cottage", tags=("Cozy",), catalog=None, detail_failure=None,
             html_failure=None, detail_overrides=None, include_html=True):
    reads = []
    for n, value in enumerate(counts, 1):
        if value is None:
            reads.append(M.Reading("review", LANGS[n - 1], at, n, failure="TIMEOUT"))
        else:
            reads.append(M.Reading("review", LANGS[n - 1], at, n, make_stats(value)))
    if detail_failure:
        reads.append(M.Reading("detail", "english", at, 4, failure=detail_failure))
    else:
        detail = detail_value(appid, year=year, name=name, **(detail_overrides or {}))
        reads.append(M.Reading("detail", "english", at, 4, detail))
    if include_html:
        if html_failure:
            reads.append(M.Reading("html", "english", at, 5, failure=html_failure))
        else:
            reads.append(M.Reading("html", "english", at, 5, list(tags)))
    return M.Observation(batch, cohort, appid, at, dict(catalog or {}), tuple(reads))


def batch_config(**overrides):
    base = dict(
        batch_id="plan-unit", mode="shard", valid_from_utc="2026-12-01T00:00:00Z",
        valid_until_utc="2026-12-02T00:00:00Z", max_calls=20, window_seconds=3600,
        reserve_seconds=45, concurrency=1, review_min_gap_s=0.1, store_min_gap_s=0.1,
        interrupt_at=None, plan_path=None, plan_sha256=None, fetch_catalog=False,
        include_anchors=False)
    base.update(overrides)
    return base


class FakeBundle:
    """Minimal in-memory v2-like bundle: five stages for one AppID, real decoded bodies."""

    def __init__(self, batch, appid, at_epoch, *, cohort="fixture", sha256=None,
                 counts=(220, 120, 10), year=2015, name="A Cottage", tags=("Cozy",),
                 status="DONE"):
        self.control = dict(run=batch, protocol=PROTOCOL, started=at_epoch,
                            stopped=at_epoch, status=status)
        self.manifest = dict(script_commit=COMMIT)
        self.sha256 = sha256 or P.digest(batch.encode("utf-8"))
        self.catalog = {}
        self.jobs, self.attempts, self.bodies = [], [], {}
        self._add(cohort, appid, "review", "all",
                  P.packed({"response": {"query_summary": {"total_reviews": counts[0],
                              "total_positive": counts[0], "total_negative": 0}}}), at_epoch)
        for lang, total in zip(LANGS[1:], counts[1:]):
            self._add(cohort, appid, "review", lang,
                      P.packed({"response": {"query_summary": {"total_reviews": total,
                                  "total_positive": total, "total_negative": 0}}}), at_epoch)
        self._add(cohort, appid, "detail", "english",
                  P.packed({str(appid): {"success": True,
                                         "data": detail_value(appid, year, name)}}), at_epoch)
        body = "".join(f'<a class="app_tag">{tag}</a>' for tag in tags)
        page = (f'<html lang="en"><title>{name}</title><link rel="canonical" '
                f'href="https://{P.STORE}/app/{appid}/A-Cottage/">'
                f'<div class="popular_tags">{body}</div></html>').encode("utf-8")
        self._add(cohort, appid, "html", "english", page, at_epoch)

    def _add(self, cohort, appid, stage, arg, wire, finished):
        seq = len(self.attempts) + 1
        result, body = P.decode(stage, appid, arg, wire, finished)
        artifact = f"raw/{seq:06d}.body"
        self.jobs.append(dict(id=seq, cohort=cohort, appid=appid, stage=stage, arg=arg))
        self.attempts.append(dict(
            seq=seq, job=seq, cohort=cohort, appid=appid, stage=stage, arg=arg, try_no=1,
            http=200, error=None, finished=finished, wire_bytes=len(wire),
            wire_sha=P.digest(wire), artifact=artifact, sha256=P.digest(body),
            bytes=len(body)))
        self.bodies[artifact] = body

    def body(self, attempt):
        return self.bodies[attempt["artifact"]]


def merged_bundle(batch, app_ids, at_epoch=E1):
    """One synthetic bundle carrying several sampled AppIDs (one observation each)."""
    class Combined:
        pass

    combined = Combined()
    sources = [FakeBundle(batch, appid, at_epoch) for appid in app_ids]
    combined.control = dict(sources[0].control)
    combined.manifest = dict(sources[0].manifest)
    combined.sha256 = sources[0].sha256
    combined.catalog = {}
    combined.jobs, combined.attempts, combined.bodies = [], [], {}
    for source in sources:
        offset = len(combined.jobs)
        for job in source.jobs:
            combined.jobs.append(dict(job, id=job["id"] + offset))
        for attempt in source.attempts:
            seq = attempt["seq"] + offset
            artifact = f"raw/{seq:06d}.body"
            combined.attempts.append(dict(attempt, seq=seq, job=attempt["job"] + offset,
                                          artifact=artifact))
            combined.bodies[artifact] = source.bodies[attempt["artifact"]]
    combined.body = lambda attempt: combined.bodies[attempt["artifact"]]
    return combined


class IncrementalSamples(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)
        M.initialize(self.db, schema=M.SCHEMA_V3)
        with self.db:
            for name, stamp in (("fixture-01", T1), ("fixture-02", T2), ("fixture-03", T3)):
                self.db.execute("INSERT INTO batches VALUES(?,?,?,?,?,?,?,?,?)",
                                (name, "fixture", M.SCHEMA_V3, PROTOCOL, "fixture",
                                 "synthetic", stamp, stamp, "DONE"))

    def one(self, sql, params=()):
        row = self.db.execute(sql, params).fetchone()
        return None if row is None else tuple(row)

    def rows(self, sql, params=()):
        return [tuple(row) for row in self.db.execute(sql, params)]

    def test_R5_stock_drop_full_refresh(self):
        first = full_obs(900005, T1, "fixture-01", (220, 120, 10), name="Old Title")
        self.assertTrue(M.apply(self.db, first))
        frozen = self.one("SELECT * FROM admissions")
        self.assertEqual(frozen[:8],
                         (900005, "all", 220, 120, 10, "fixture-01", "fixture", T1))
        evidence = json.loads(frozen[8])
        self.assertEqual(set(evidence), {"all", "english", "schinese", "detail"})
        self.assertEqual((evidence["all"]["batch_id"], evidence["all"]["seq"]),
                         ("fixture-01", 1))
        self.assertEqual((evidence["detail"]["batch_id"], evidence["detail"]["seq"]),
                         ("fixture-01", 4))
        self.assertEqual(self.rows("""SELECT tag,active,tag_rank FROM tags
                                      ORDER BY tag_rank"""), [("Cozy", 1, 1)])

        second = full_obs(900005, T2, "fixture-02", (80, 50, 5), cohort="update",
                          name="New Title", tags=("Indie",))
        self.assertTrue(M.apply(self.db, second))
        # Frozen first admission and retention in the update queue.
        self.assertEqual(self.one("SELECT * FROM admissions"), frozen)
        self.assertEqual(
            self.one("""SELECT route,type_gate,decision,next_queue,batch_id,cohort,checked_at
                        FROM registry WHERE appid=900005"""),
            ("rescan", "eligible", "retained", "update", "fixture-02", "update", T2))
        self.assertEqual(self.one("SELECT name,first_all,decision,last_detail FROM games"),
                         ("New Title", 220, "retained", T2))
        self.assertEqual(self.rows("""SELECT language,total,positive,negative,measured_at,batch_id
                                      FROM reviews WHERE appid=900005 ORDER BY language"""),
                         [("all", 80, 80, 0, T2, "fixture-02"),
                          ("english", 50, 50, 0, T2, "fixture-02"),
                          ("schinese", 5, 5, 0, T2, "fixture-02")])
        self.assertEqual(self.rows("""SELECT field,plain_text,verified_at,batch_id,missing_latest
                                      FROM texts WHERE appid=900005 ORDER BY field"""),
                         [("about_the_game", "Explore a farm.\nFood & water.", T2,
                           "fixture-02", 0),
                          ("detailed_description", "Repair the house.", T2, "fixture-02", 0),
                          ("short_description", "An old farm.", T2, "fixture-02", 0)])
        # Rename keeps both names.
        self.assertEqual(self.rows("""SELECT origin,name,first_seen_at,last_seen_at,batch_id,seq
                                      FROM aliases WHERE appid=900005 ORDER BY name"""),
                         [("appdetails", "New Title", T2, T2, "fixture-02", 4),
                          ("appdetails", "Old Title", T1, T1, "fixture-01", 4)])
        # Old tag deactivated, new tag active at rank 1.
        self.assertEqual(self.rows("""SELECT tag,tag_rank,active,first_seen_at,first_batch,
                                             last_seen_at,batch_id
                                      FROM tags WHERE appid=900005 ORDER BY tag"""),
                         [("Cozy", 1, 0, T1, "fixture-01", T1, "fixture-01"),
                          ("Indie", 1, 1, T2, "fixture-02", T2, "fixture-02")])
        self.assertEqual(
            self.one("""SELECT status,failure,checked_at,last_good_at,last_good_batch
                        FROM stage_status WHERE appid=900005 AND stage='html'"""),
            ("OK", None, T2, T2, "fixture-02"))
        before = self.db.total_changes
        self.assertFalse(M.apply(self.db, second))
        self.assertEqual(self.db.total_changes, before)

    def test_R5_update_cohort_dispatches_full_refresh_after_drop(self):
        cfg = BATCH.BatchConfig.from_dict(batch_config(batch_id="r5-sched", mode="bench"))
        with tempfile.TemporaryDirectory(dir=L.BASE / "_scratch") as tmp:
            folder = Path(tmp) / "r5-ledger"
            L.create(folder, 1796000000.0, 0.0, config=cfg)
            db = L.connect(folder)
            try:
                with db:
                    L.add_sample(db, "update", [900005])
                self.assertEqual(db.execute(
                    "SELECT cohort,ordinal,appid,force_full,target_stages FROM sample"
                ).fetchall()[0][:], ("update", 1, 900005, 1, None))
                self.assertEqual([tuple(r) for r in db.execute(
                    "SELECT stage,arg FROM jobs ORDER BY id")], [("review", "all")])
                all_job = dict(db.execute(
                    "SELECT cohort,appid,stage,arg FROM jobs WHERE stage='review'").fetchone())
                with db:
                    L.advance(db, folder, all_job,
                              dict(total_reviews=80, total_positive=50, total_negative=30))
                self.assertEqual(sorted(tuple(r) for r in db.execute(
                    "SELECT stage,arg FROM jobs")),
                    [("detail", "english"), ("review", "all"), ("review", "english"),
                     ("review", "schinese")])
                detail_job = dict(db.execute(
                    "SELECT cohort,appid,stage,arg FROM jobs WHERE stage='detail'").fetchone())
                with db:
                    L.advance(db, folder, detail_job, {"gate": "eligible"})
                self.assertEqual(sorted(tuple(r) for r in db.execute(
                    "SELECT stage,arg FROM jobs")),
                    [("detail", "english"), ("html", "english"), ("review", "all"),
                     ("review", "english"), ("review", "schinese")])
            finally:
                db.close()

    def test_R6_catalog_absent_and_detail_unavailable(self):
        catalog = dict(appid=900006, name="A Cottage", seq=1, position=1,
                       last_modified=111, price_change_number=222, at=T1)
        first = full_obs(900006, T1, "fixture-01", (220, 110, 20), catalog=catalog)
        self.assertTrue(M.apply(self.db, first))
        self.assertEqual(self.one("SELECT catalog_present,catalog_absent_since FROM registry"),
                         (None, None))
        frozen_admission = self.one("SELECT * FROM admissions")
        frozen_texts = self.rows("""SELECT appid,field,raw_html,plain_text,source_pointer,
                                           verified_at,batch_id,seq
                                    FROM texts WHERE appid=900006 ORDER BY field""")
        frozen_tags = self.rows("SELECT * FROM tags WHERE appid=900006 ORDER BY tag")
        self.assertEqual(len(frozen_texts), 3)
        self.assertEqual(len(frozen_tags), 1)
        summary = M.apply_catalog_snapshot(self.db, "fixture-01", T1, [900006, 900099])
        self.assertEqual((summary["present_in_registry"], summary["marked_present"],
                          summary["unregistered_present"], summary["newly_absent"]),
                         (1, 1, 1, 0))
        self.assertEqual(self.one("SELECT catalog_present,catalog_absent_since FROM registry"),
                         (1, None))

        second = full_obs(900006, T2, "fixture-02", (220, 110, 20), cohort="update",
                          detail_failure="DETAIL_UNAVAILABLE", html_failure="HTTP_302")
        self.assertTrue(M.apply(self.db, second))
        self.assertEqual(self.one("SELECT * FROM admissions"), frozen_admission)
        self.assertEqual(self.rows("""SELECT appid,field,raw_html,plain_text,source_pointer,
                                             verified_at,batch_id,seq
                                      FROM texts WHERE appid=900006 ORDER BY field"""),
                         frozen_texts)
        self.assertEqual(self.rows("SELECT missing_latest FROM texts WHERE appid=900006"),
                         [(1,), (1,), (1,)])
        self.assertEqual(self.rows("SELECT * FROM tags WHERE appid=900006 ORDER BY tag"),
                         frozen_tags)
        self.assertEqual(self.one("SELECT count(*) FROM games"), (1,))
        self.assertEqual(self.one("SELECT decision,name,last_detail FROM games WHERE appid=900006"),
                         ("retained", "A Cottage", T1))
        self.assertEqual(
            self.one("""SELECT route,type_gate,decision,next_queue,catalog_present
                        FROM registry WHERE appid=900006"""),
            ("all", "unknown", "retained", "update", 1))
        self.assertEqual(self.rows("""SELECT stage,arg,status,failure,checked_at,last_good_at,
                                             last_good_batch
                                      FROM stage_status WHERE appid=900006
                                        AND stage IN ('detail','html') ORDER BY stage"""),
                         [("detail", "english", "RETRY", "DETAIL_UNAVAILABLE", T2, T1,
                           "fixture-01"),
                          ("html", "english", "RETRY", "HTTP_302", T2, T1, "fixture-01")])
        self.db.execute(E.GAPS_SQL)
        self.assertEqual(self.rows("""SELECT stage,arg,status,failure FROM gaps
                                      WHERE appid=900006 AND stage!='text' ORDER BY stage"""),
                         [("detail", "english", "RETRY", "DETAIL_UNAVAILABLE"),
                          ("html", "english", "RETRY", "HTTP_302")])

        # A title never seen in any snapshot stays NULL; a previously seen missing title
        # becomes catalog_present=0 with the first missing time.
        never = full_obs(900020, T1, "fixture-01", (220, 110, 20), tags=("Cozy",))
        self.assertTrue(M.apply(self.db, never))
        self.assertEqual(self.one("SELECT catalog_present,catalog_absent_since FROM registry "
                                  "WHERE appid=900020"), (None, None))
        summary = M.apply_catalog_snapshot(self.db, "fixture-02", T2, [900010])
        self.assertEqual((summary["present_in_registry"], summary["newly_absent"],
                          summary["unknown_untouched"], summary["unregistered_present"]),
                         (0, 1, 1, 1))
        self.assertEqual(self.one("""SELECT catalog_present,catalog_absent_since,decision,next_queue
                                     FROM registry WHERE appid=900006"""),
                         (0, T2, "retained", "update"))
        self.assertEqual(self.one("SELECT catalog_present,catalog_absent_since FROM registry "
                                  "WHERE appid=900020"), (None, None))
        self.assertEqual(self.one("SELECT * FROM admissions WHERE appid=900006"),
                         frozen_admission)
        self.assertEqual(self.rows("""SELECT appid,field,raw_html,plain_text,source_pointer,
                                             verified_at,batch_id,seq
                                      FROM texts WHERE appid=900006 ORDER BY field"""),
                         frozen_texts)
        self.assertEqual(self.rows("SELECT * FROM tags WHERE appid=900006 ORDER BY tag"),
                         frozen_tags)
        self.assertEqual(self.one("SELECT count(*) FROM games WHERE appid=900006"), (1,))

        before = self.db.total_changes
        repeat = M.apply_catalog_snapshot(self.db, "fixture-02", T2, [900010])
        self.assertEqual((repeat["newly_absent"], repeat["still_absent"]), (0, 1))
        self.assertEqual(self.db.total_changes, before)
        self.assertEqual(self.one("SELECT catalog_absent_since FROM registry WHERE appid=900006"),
                         (T2,))

        summary = M.apply_catalog_snapshot(self.db, "fixture-03", T3, [900006])
        self.assertEqual((summary["reappeared"], summary["unknown_untouched"]), (1, 1))
        self.assertEqual(self.one("""SELECT catalog_present,catalog_absent_since
                                     FROM registry WHERE appid=900006"""), (1, None))
        self.assertEqual(self.one("SELECT catalog_present,catalog_absent_since FROM registry "
                                  "WHERE appid=900020"), (None, None))

        before = self.db.total_changes
        self.assertFalse(M.apply(self.db, second))
        self.assertEqual(self.db.total_changes, before)

        legacy = sqlite3.connect(":memory:")
        self.addCleanup(legacy.close)
        M.initialize(legacy)
        with legacy:
            legacy.execute("INSERT INTO batches VALUES(?,?,?,?,?,?,?,?,?)",
                           ("fixture-01", "fixture", SCHEMA, PROTOCOL, "fixture",
                            "synthetic", T1, T1, "DONE"))
        with self.assertRaises(Invalid) as caught:
            M.apply_catalog_snapshot(legacy, "fixture-01", T1, [1])
        self.assertEqual(caught.exception.args[0], "SCHEMA_V2_REQUIRED")

    def test_R7_targeted_followup_preserves_and_first_admits(self):
        # (a) 900007: qualifying reviews in fixture-01, detail timed out; a targeted
        # detail+html follow-up in fixture-02 completes the first admission.
        first = full_obs(900007, T1, "fixture-01", ((210, 180), (100, 80), (20, 15)),
                         year=2016, detail_failure="TIMEOUT", html_failure="TIMEOUT")
        self.assertTrue(M.apply(self.db, first))
        self.assertEqual(self.one("SELECT count(*) FROM admissions WHERE appid=900007"), (0,))
        self.assertEqual(self.one("""SELECT route,type_gate,decision,next_queue,batch_id
                                     FROM registry WHERE appid=900007"""),
                         ("all", "unknown", "detail_unknown", "rescan", "fixture-01"))
        self.assertEqual(self.rows("""SELECT language,total,positive,negative,measured_at,
                                             batch_id,seq FROM reviews
                                      WHERE appid=900007 ORDER BY language"""),
                         [("all", 210, 180, 30, T1, "fixture-01", 1),
                          ("english", 100, 80, 20, T1, "fixture-01", 2),
                          ("schinese", 20, 15, 5, T1, "fixture-01", 3)])
        self.assertEqual(self.one("SELECT count(*) FROM details WHERE appid=900007"), (0,))
        self.assertEqual(self.one("SELECT count(*) FROM texts WHERE appid=900007"), (0,))

        followup = M.Observation("fixture-02", "retry_gap", 900007, T2, {}, (
            M.Reading("detail", "english", T2, 1, detail_value(900007, 2016, "A Cottage")),
            M.Reading("html", "english", T2, 2, ["Cozy"])))
        self.assertTrue(M.apply(self.db, followup))
        row = self.one("SELECT * FROM admissions WHERE appid=900007")
        self.assertEqual(row[:8], (900007, "all", 210, 100, 20, "fixture-02",
                                   "retry_gap", T2))
        evidence = json.loads(row[8])
        self.assertEqual(set(evidence), {"all", "english", "schinese", "detail"})
        self.assertEqual(evidence["all"],
                         {"batch_id": "fixture-01", "seq": 1, "at": T1,
                          "counts": {"total_reviews": 210, "total_positive": 180,
                                     "total_negative": 30}})
        self.assertEqual(evidence["english"],
                         {"batch_id": "fixture-01", "seq": 2, "at": T1,
                          "counts": {"total_reviews": 100, "total_positive": 80,
                                     "total_negative": 20}})
        self.assertEqual(evidence["schinese"],
                         {"batch_id": "fixture-01", "seq": 3, "at": T1,
                          "counts": {"total_reviews": 20, "total_positive": 15,
                                     "total_negative": 5}})
        self.assertEqual(evidence["detail"],
                         {"batch_id": "fixture-02", "seq": 1, "at": T2, "gate": "eligible",
                          "release": {"date": "01 Jan, 2016", "coming_soon": False},
                          "type": "game"})
        self.assertEqual(self.one("""SELECT route,type_gate,decision,next_queue,batch_id,cohort,
                                            checked_at FROM registry WHERE appid=900007"""),
                         ("all", "eligible", "admitted", "update", "fixture-02",
                          "retry_gap", T2))
        self.assertEqual(self.one("SELECT count(*),max(name),max(first_all) FROM games"),
                         (1, "A Cottage", 210))
        self.assertEqual(self.rows("""SELECT field,batch_id,verified_at,missing_latest
                                      FROM texts WHERE appid=900007 ORDER BY field"""),
                         [("about_the_game", "fixture-02", T2, 0),
                          ("detailed_description", "fixture-02", T2, 0),
                          ("short_description", "fixture-02", T2, 0)])
        self.assertEqual(self.rows("""SELECT role,name,ordinal FROM companies
                                      WHERE appid=900007 ORDER BY role"""),
                         [("developers", "Studio", 1), ("publishers", "Company", 1)])
        self.assertEqual(self.rows("""SELECT kind,label FROM classifications
                                      WHERE appid=900007 ORDER BY kind"""),
                         [("categories", "Single-player"), ("genres", "Adventure")])
        self.assertEqual(self.rows("""SELECT tag,tag_rank,active,first_seen_at,first_batch,
                                             last_seen_at,batch_id,seq FROM tags
                                      WHERE appid=900007"""),
                         [("Cozy", 1, 1, T2, "fixture-02", T2, "fixture-02", 2)])
        self.assertEqual(self.rows("""SELECT stage,arg,status,failure,checked_at,batch_id,seq,
                                             last_good_at,last_good_batch
                                      FROM stage_status WHERE appid=900007
                                      ORDER BY stage,arg"""),
                         [("detail", "english", "OK", None, T2, "fixture-02", 1, T2,
                           "fixture-02"),
                          ("html", "english", "OK", None, T2, "fixture-02", 2, T2,
                           "fixture-02"),
                          ("review", "all", "OK", None, T1, "fixture-01", 1, T1, "fixture-01"),
                          ("review", "english", "OK", None, T1, "fixture-01", 2, T1,
                           "fixture-01"),
                          ("review", "schinese", "OK", None, T1, "fixture-01", 3, T1,
                           "fixture-01")])
        before = self.db.total_changes
        self.assertFalse(M.apply(self.db, followup))
        self.assertEqual(self.db.total_changes, before)

        # (b) 900001: admitted in fixture-01, HTML timed out in fixture-02, a fixture-03
        # html-only follow-up updates tags/stage_status without erasing route/type_gate.
        base = full_obs(900001, T1, "fixture-01", (150, 100, 20), name="A Cottage")
        self.assertTrue(M.apply(self.db, base))
        frozen = self.one("SELECT * FROM admissions WHERE appid=900001")
        self.assertEqual(frozen[:8], (900001, "english", 150, 100, 20, "fixture-01",
                                      "fixture", T1))
        timed_out = full_obs(900001, T2, "fixture-02", (150, 100, 20), cohort="update",
                             name="A Cottage", html_failure="TIMEOUT")
        self.assertTrue(M.apply(self.db, timed_out))
        self.assertEqual(self.one("""SELECT route,type_gate,decision,next_queue
                                     FROM registry WHERE appid=900001"""),
                         ("english", "eligible", "retained", "update"))
        self.assertEqual(self.one("""SELECT status,failure,checked_at,last_good_at,last_good_batch
                                     FROM stage_status WHERE appid=900001 AND stage='html'"""),
                         ("RETRY", "TIMEOUT", T2, T1, "fixture-01"))
        only_html = M.Observation("fixture-03", "retry_gap", 900001, T3, {}, (
            M.Reading("html", "english", T3, 1, ["Cozy", "Town"]),))
        self.assertTrue(M.apply(self.db, only_html))
        self.assertEqual(self.one("""SELECT route,type_gate,decision,next_queue,batch_id,cohort,
                                            checked_at FROM registry WHERE appid=900001"""),
                         ("english", "eligible", "retained", "update", "fixture-03",
                          "retry_gap", T3))
        self.assertEqual(self.one("SELECT * FROM admissions WHERE appid=900001"), frozen)
        self.assertEqual(self.rows("""SELECT tag,tag_rank,active,first_seen_at,first_batch,first_seq,
                                             last_seen_at,batch_id,seq
                                      FROM tags WHERE appid=900001 ORDER BY tag_rank"""),
                         [("Cozy", 1, 1, T1, "fixture-01", 5, T3, "fixture-03", 1),
                          ("Town", 2, 1, T3, "fixture-03", 1, T3, "fixture-03", 1)])
        self.assertEqual(self.one("""SELECT status,failure,checked_at,batch_id,seq,last_good_at,
                                            last_good_batch,last_good_seq
                                     FROM stage_status WHERE appid=900001 AND stage='html'"""),
                         ("OK", None, T3, "fixture-03", 1, T3, "fixture-03", 1))
        # No detail/html reading was invented for the other fields: texts keep fixture-02.
        self.assertEqual(self.rows("""SELECT DISTINCT batch_id,verified_at,missing_latest
                                      FROM texts WHERE appid=900001"""),
                         [("fixture-02", T2, 0)])
        before = self.db.total_changes
        self.assertFalse(M.apply(self.db, only_html))
        self.assertEqual(self.db.total_changes, before)

    def test_f2_not_started_keeps_prior_failure_and_success_states(self):
        # (2) Three HTTP_302 html failures, then a batch where those html jobs were never sent.
        targets = (900011, 900012, 900013)
        for appid in targets:
            self.assertTrue(M.apply(self.db, full_obs(appid, T1, "fixture-01",
                                                      (250, 130, 10), html_failure="HTTP_302")))
        before = self.rows("""SELECT appid,status,failure,checked_at,batch_id,seq FROM stage_status
                              WHERE stage='html' ORDER BY appid""")
        self.assertEqual([r[1:] for r in before],
                         [("RETRY", "HTTP_302", T1, "fixture-01", 5)] * 3)
        for appid in targets:
            obs = M.Observation("fixture-02", "fixture", appid, T2, {},
                                (M.Reading("html", "english", T2, None, None, "NOT_STARTED"),))
            self.assertTrue(M.apply(self.db, obs))
        after = self.rows("""SELECT appid,status,failure,checked_at,batch_id,seq FROM stage_status
                             WHERE stage='html' ORDER BY appid""")
        self.assertEqual(after, before)  # the HTTP_302 evidence is not erased
        for appid in targets:
            row = self.one("SELECT decision,next_queue,type_gate FROM registry WHERE appid=?",
                           (appid,))
            self.assertEqual(row, ("retained", "update", "eligible"))
        # (3) An update batch stopped by COUNT: review/all succeeded, the rest never started.
        appid = 900021
        self.assertTrue(M.apply(self.db, full_obs(appid, T1, "fixture-01", (250, 120, 10))))
        good = self.rows("""SELECT stage,arg,status,failure,checked_at,batch_id,seq FROM stage_status
                            WHERE appid=? ORDER BY stage,arg""", (appid,))
        self.assertEqual(len(good), 5)
        self.assertTrue(all(r[2] == "OK" and r[3] is None for r in good))
        update = M.Observation("fixture-02", "update", appid, T2, {}, (
            M.Reading("review", "all", T2, 1, make_stats(150)),
            M.Reading("review", "english", T2, None, None, "NOT_STARTED"),
            M.Reading("review", "schinese", T2, None, None, "NOT_STARTED"),
            M.Reading("detail", "english", T2, None, None, "NOT_STARTED")))
        self.assertTrue(M.apply(self.db, update))
        self.assertEqual(self.rows("SELECT field,missing_latest FROM texts WHERE appid=? "
                                   "ORDER BY field", (appid,)),
                         [("about_the_game", 0), ("detailed_description", 0),
                          ("short_description", 0)])
        status = {tuple(r[:2]): tuple(r[2:]) for r in self.rows(
            """SELECT stage,arg,status,failure,checked_at,batch_id,seq FROM stage_status
               WHERE appid=?""", (appid,))}
        self.assertEqual(status[("review", "all")],
                         ("OK", None, T2, "fixture-02", 1))
        self.assertEqual(status[("review", "english")],
                         ("OK", None, T1, "fixture-01", 2))
        self.assertEqual(status[("review", "schinese")],
                         ("OK", None, T1, "fixture-01", 3))
        self.assertEqual(status[("detail", "english")],
                         ("OK", None, T1, "fixture-01", 4))
        self.assertEqual(status[("html", "english")],
                         ("OK", None, T1, "fixture-01", 5))
        self.assertEqual(self.one("""SELECT route,type_gate,decision,next_queue FROM registry
                                     WHERE appid=?""", (appid,)),
                         ("all", "eligible", "retained", "update"))
        # F2 path B: an unadmitted rescan row (below threshold) whose review/all is
        # NOT_STARTED in a later incremental batch must keep route/decision/rescan and
        # never be downgraded to next_queue='new' (which plan_incremental would lose).
        appid2 = 900022
        self.assertTrue(M.apply(self.db, full_obs(appid2, T1, "fixture-01", (50, 30, 5))))
        self.assertEqual(self.one("""SELECT route,type_gate,decision,next_queue FROM registry
                                     WHERE appid=?""", (appid2,)),
                         ("rescan", "eligible", "below_threshold", "rescan"))
        self.assertEqual(self.one("SELECT count(*) FROM admissions WHERE appid=?", (appid2,)),
                         (0,))
        review_before = self.one("""SELECT status,failure,checked_at,batch_id,seq FROM stage_status
                                    WHERE appid=? AND stage='review' AND arg='all'""", (appid2,))
        self.assertEqual(review_before, ("OK", None, T1, "fixture-01", 1))
        never_started = M.Observation("fixture-02", "update", appid2, T2, {}, (
            M.Reading("review", "all", T2, None, None, "NOT_STARTED"),))
        self.assertTrue(M.apply(self.db, never_started))
        self.assertEqual(self.one("""SELECT route,type_gate,decision,next_queue FROM registry
                                     WHERE appid=?""", (appid2,)),
                         ("rescan", "eligible", "below_threshold", "rescan"))
        self.assertEqual(self.one("""SELECT status,failure,checked_at,batch_id,seq FROM stage_status
                                     WHERE appid=? AND stage='review' AND arg='all'""", (appid2,)),
                         review_before)
        self.assertEqual(self.one("SELECT count(*) FROM admissions WHERE appid=?", (appid2,)),
                         (0,))

    def test_v1_single_batch_evidence_layout_is_unchanged(self):
        db = sqlite3.connect(":memory:")
        self.addCleanup(db.close)
        M.initialize(db)
        with db:
            db.execute("INSERT INTO batches VALUES(?,?,?,?,?,?,?,?,?)",
                       ("fixture-01", "fixture", SCHEMA, PROTOCOL, "fixture",
                        "synthetic", T1, T1, "DONE"))
        obs = full_obs(900001, T1, "fixture-01", (150, 100, 20))
        self.assertTrue(M.apply(db, obs))
        evidence = json.loads(db.execute("SELECT first_evidence FROM admissions").fetchone()[0])
        counts = lambda n: {"total_reviews": n, "total_positive": n, "total_negative": 0}
        self.assertEqual(evidence, {
            "all": {"seq": 1, "at": T1, "counts": counts(150)},
            "english": {"seq": 2, "at": T1, "counts": counts(100)},
            "schinese": {"seq": 3, "at": T1, "counts": counts(20)},
            "detail": {"seq": 4, "at": T1, "gate": "eligible",
                       "release": {"date": "01 Jan, 2015", "coming_soon": False},
                       "type": "game"}})
        cols = [r[1] for r in db.execute("PRAGMA table_info(registry)")]
        self.assertEqual(cols, ["appid", "directory_name", "catalog_seq", "catalog_row",
                                "last_modified", "price_change_number", "first_seen_at",
                                "checked_at", "batch_id", "cohort", "route", "type_gate",
                                "decision", "next_queue", "store_url"])


class MergeTests(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)
        M.initialize(self.db, schema=M.SCHEMA_V3)

    def one(self, sql, params=()):
        row = self.db.execute(sql, params).fetchone()
        return None if row is None else tuple(row)

    def test_register_idempotent_replay_and_conflict(self):
        bundle = FakeBundle("series-01", 900101, E1)
        with self.db:
            self.assertTrue(M.register(self.db, bundle))
        self.assertEqual(
            self.one("""SELECT batch_id,source,schema_version,protocol,source_commit,
                               archive_sha256,started_at,stopped_at,outcome FROM batches"""),
            ("series-01", "Steam", M.SCHEMA_V3, PROTOCOL, COMMIT, bundle.sha256,
             P.iso(E1), P.iso(E1), "DONE"))
        self.assertEqual(self.one("SELECT count(*) FROM requests"), (5,))
        before = self.db.total_changes
        with self.db:
            self.assertFalse(M.register(self.db, bundle))
        self.assertEqual(self.db.total_changes, before)
        self.assertEqual(self.one("SELECT count(*) FROM requests"), (5,))
        # Same batch_id, different archive digest.
        other = FakeBundle("series-01", 900101, E1, sha256="2" * 64)
        with self.assertRaises(Invalid) as caught:
            with self.db:
                M.register(self.db, other)
        self.assertEqual(caught.exception.args[0], "BATCH_CONFLICT")
        self.assertEqual(self.db.total_changes, before)
        self.assertEqual(self.one("SELECT archive_sha256 FROM batches"), (bundle.sha256,))
        # Same batch_id and digest but altered content is also refused.
        tampered = FakeBundle("series-01", 900101, E1, sha256=bundle.sha256)
        tampered.attempts[0]["http"] = 418
        with self.assertRaises(Invalid) as caught:
            with self.db:
                M.register(self.db, tampered)
        self.assertEqual(caught.exception.args[0], "BATCH_CONFLICT")
        self.assertEqual(self.db.total_changes, before)
        self.assertEqual(self.one("SELECT count(*) FROM batches"), (1,))
        self.assertEqual(self.one("SELECT count(*) FROM requests"), (5,))

    def test_replay_zero_writes_conflict_and_cross_period_out_of_order(self):
        b1 = FakeBundle("series-01", 900101, E1)
        b2 = FakeBundle("series-02", 900101, E2)
        b3 = FakeBundle("series-03", 900101, E3)
        self.assertEqual(M.apply_bundle(self.db, b1), 1)
        self.assertEqual(self.one("SELECT count(*) FROM admissions"), (1,))
        frozen = self.one("SELECT * FROM admissions")
        before = self.db.total_changes
        self.assertEqual(M.apply_bundle(self.db, b1), 0)
        self.assertEqual(self.db.total_changes, before)
        self.assertEqual(self.one("SELECT count(*) FROM batches"), (1,))
        self.assertEqual(self.one("SELECT count(*) FROM observations"), (1,))

        self.assertEqual(M.apply_bundle(self.db, b3), 1)
        self.assertEqual(self.one("SELECT * FROM admissions"), frozen)
        self.assertEqual(self.one("SELECT checked_at FROM registry"), (P.iso(E3),))
        # Conflict under the same batch_id after registration.
        conflict = FakeBundle("series-03", 900101, E3, sha256="f" * 64)
        before = self.db.total_changes
        with self.assertRaises(Invalid) as caught:
            M.apply_bundle(self.db, conflict)
        self.assertEqual(caught.exception.args[0], "BATCH_CONFLICT")
        self.assertEqual(self.db.total_changes, before)
        # Importing the middle period after a newer one is refused before any write.
        before = self.db.total_changes
        with self.assertRaises(Invalid) as caught:
            M.apply_bundle(self.db, b2)
        self.assertEqual(caught.exception.args[0], "OUT_OF_ORDER")
        self.assertEqual(self.db.total_changes, before)
        self.assertEqual(self.one("SELECT count(*) FROM batches"), (2,))
        self.assertEqual(self.one("SELECT count(*) FROM batches WHERE batch_id='series-02'"),
                         (0,))
        self.assertEqual(self.one("SELECT count(*) FROM requests WHERE batch_id='series-02'"),
                         (0,))
        self.assertEqual(self.one("SELECT count(*) FROM observations"), (2,))
        self.assertEqual(self.one("SELECT checked_at FROM registry"), (P.iso(E3),))

    def test_f7b_apply_bundle_single_transaction_and_atomic_rollback(self):
        def trace(db):
            log = []
            db.set_trace_callback(lambda sql: log.append(sql.strip().upper()))
            return log

        def combine(batch, first_appid, second_appid):
            class Combined:
                pass
            combined = Combined()
            sources = [FakeBundle(batch, first_appid, E1),
                       FakeBundle(batch, second_appid, E1)]
            combined.control = dict(sources[0].control)
            combined.manifest = dict(sources[0].manifest)
            combined.sha256 = sources[0].sha256
            combined.catalog = {}
            combined.jobs, combined.attempts, combined.bodies = [], [], {}
            for source in sources:
                offset = len(combined.jobs)
                for job in source.jobs:
                    combined.jobs.append(dict(job, id=job["id"] + offset))
                for attempt in source.attempts:
                    seq = attempt["seq"] + offset
                    artifact = f"raw/{seq:06d}.body"
                    combined.attempts.append(dict(attempt, seq=seq, job=attempt["job"] + offset,
                                                  artifact=artifact))
                    combined.bodies[artifact] = source.bodies[attempt["artifact"]]

            def body(attempt):
                return combined.bodies[attempt["artifact"]]

            combined.body = body
            return combined

        bundle = combine("series-f7b", 900111, 900112)
        self.assertEqual(len(M.observations(bundle)), 2)
        db = sqlite3.connect(":memory:")
        self.addCleanup(db.close)
        M.initialize(db, schema=M.SCHEMA_V3)
        log = trace(db)
        self.assertEqual(M.apply_bundle(db, bundle, reindex_after=False), 2)
        # One outer COMMIT for registration + every observation of the shard; each
        # observation is one SAVEPOINT/RELEASE pair without its own commit.
        self.assertEqual(log.count("COMMIT"), 1)
        self.assertEqual(log.count("ROLLBACK"), 0)
        self.assertEqual(sum(1 for sql in log if sql.startswith("SAVEPOINT ")), 2)
        self.assertEqual(sum(1 for sql in log if sql.startswith("RELEASE ")), 2)
        self.assertEqual(db.execute("SELECT count(*) FROM observations").fetchone()[0], 2)
        self.assertEqual(db.execute("SELECT count(*) FROM admissions").fetchone()[0], 2)
        self.assertEqual(db.execute("SELECT count(*) FROM requests").fetchone()[0], 10)

        # A failure in the second observation rolls the whole shard back atomically.
        failed = sqlite3.connect(":memory:")
        self.addCleanup(failed.close)
        M.initialize(failed, schema=M.SCHEMA_V3)
        failed_log = trace(failed)
        real_apply = M.apply
        calls = []

        def flaky(db_, obs, *, savepoint=False):
            calls.append(obs.appid)
            if len(calls) == 2:
                raise Invalid("TEST_ABORT")
            return real_apply(db_, obs, savepoint=savepoint)

        with patch.object(M, "apply", side_effect=flaky):
            with self.assertRaises(Invalid) as caught:
                M.apply_bundle(failed, bundle, reindex_after=False)
        self.assertEqual(caught.exception.args[0], "TEST_ABORT")
        self.assertEqual(calls, [900111, 900112])
        self.assertEqual(failed_log.count("COMMIT"), 0)
        self.assertEqual(failed_log.count("ROLLBACK"), 1)
        for table in ("batches", "requests", "observations", "registry", "admissions"):
            count = failed.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
            self.assertEqual(count, 0, table)

    def test_apply_bundle_reindexes_only_when_requested(self):
        b1 = FakeBundle("series-01", 900101, E1)
        b2 = FakeBundle("series-02", 900102, E2)
        b3 = FakeBundle("series-03", 900103, E3)
        with patch.object(M, "reindex", wraps=M.reindex) as spy:
            self.assertEqual(M.apply_bundle(self.db, b1, reindex_after=False), 1)
            self.assertEqual(spy.call_count, 0)
            self.assertEqual(self.one("SELECT count(*) FROM game_fts"), (0,))
            self.assertEqual(self.one("SELECT count(*) FROM games"), (1,))
            self.assertEqual(M.apply_bundle(self.db, b2, reindex_after=False), 1)
            self.assertEqual(spy.call_count, 0)
            self.assertEqual(self.one("SELECT count(*) FROM game_fts"), (0,))
            self.assertEqual(self.one("SELECT count(*) FROM games"), (2,))
            self.assertEqual(M.apply_bundle(self.db, b3, reindex_after=True), 1)
            self.assertEqual(spy.call_count, 1)
            self.assertEqual(self.one("SELECT count(*) FROM game_fts"), (3,))
            before = self.db.total_changes
            self.assertEqual(M.apply_bundle(self.db, b3, reindex_after=False), 0)
            self.assertEqual(self.db.total_changes, before)
            self.assertEqual(spy.call_count, 1)
        self.assertEqual({h["appid"] for h in M.locate(self.db, "farm")},
                         {900101, 900102, 900103})

    # ------------------------------------------------------------------
    # S5-02: a replay onto an already registered, partially applied batch must
    # still roll the whole shard back on a later failure.
    # ------------------------------------------------------------------
    TABLES = ("batches", "requests", "observations", "registry", "admissions", "details",
              "reviews", "texts", "tags", "stage_status", "aliases", "companies",
              "classifications")

    def dump(self):
        return {table: sorted(tuple(row) for row in self.db.execute(
            f"SELECT * FROM {table}")) for table in self.TABLES}

    def test_s5_02_registered_partial_replay_failure_rolls_back_whole_shard(self):
        bundle = merged_bundle("series-s502", [900131, 900132, 900133])
        stream = M.observations(bundle)
        self.assertEqual([obs.appid for obs in stream], [900131, 900132, 900133])
        # Pre-commit the registration and only the first of the three observations.
        with self.db:
            self.assertTrue(M.register(self.db, bundle))
        self.assertTrue(M.apply(self.db, stream[0]))
        self.assertFalse(self.db.in_transaction)
        self.assertEqual(self.one("SELECT count(*) FROM observations"), (1,))
        self.assertEqual(self.one("SELECT count(*) FROM registry"), (1,))
        self.assertEqual(self.one("SELECT count(*) FROM admissions"), (1,))
        # Registration stores the request rows of the whole 3-AppID bundle: 3 x 5.
        self.assertEqual(self.one("SELECT count(*) FROM requests"), (15,))
        # A real database constraint makes the third observation's write fail.
        with self.db:
            self.db.execute("""CREATE TRIGGER s502_block_third BEFORE INSERT ON observations
                               WHEN NEW.appid=900133
                               BEGIN SELECT RAISE(ABORT,'S502_INJECTED'); END""")
        before = self.dump()
        with self.assertRaises(sqlite3.IntegrityError) as caught:
            M.apply_bundle(self.db, bundle, reindex_after=False)
        self.assertIn("S502_INJECTED", str(caught.exception))
        # Nothing from the second observation survives; the previously committed
        # registration and first observation are intact and untouched.
        self.assertFalse(self.db.in_transaction)
        self.assertEqual(self.dump(), before)
        self.assertEqual(self.one("SELECT count(*) FROM observations"), (1,))
        self.assertEqual(self.one("SELECT count(*) FROM registry"), (1,))
        self.assertEqual(self.one("SELECT count(*) FROM admissions"), (1,))
        self.assertEqual(self.one("SELECT count(*) FROM requests"), (15,))
        self.assertEqual(self.one("SELECT count(*) FROM batches"), (1,))
        self.assertEqual(self.one("SELECT group_concat(appid) FROM registry"), ("900131",))
        self.assertEqual(self.one("SELECT group_concat(appid) FROM admissions"), ("900131",))
        self.assertEqual(self.one("SELECT count(*) FROM texts"), (3,))
        self.assertEqual(self.one("SELECT group_concat(DISTINCT appid) FROM texts"),
                         ("900131",))
        # With the injected fault removed the same call finishes the remaining two.
        with self.db:
            self.db.execute("DROP TRIGGER s502_block_third")
        self.assertEqual(M.apply_bundle(self.db, bundle, reindex_after=False), 2)
        self.assertEqual(self.one("SELECT count(*) FROM observations"), (3,))
        self.assertEqual(self.one("SELECT count(*) FROM registry"), (3,))
        self.assertEqual(self.one("SELECT count(*) FROM admissions"), (3,))
        self.assertEqual(self.one("SELECT count(*) FROM batches"), (1,))
        before = self.dump()
        self.assertEqual(M.apply_bundle(self.db, bundle, reindex_after=False), 0)
        self.assertEqual(self.dump(), before)

    def test_s5_02_reindex_refresh_is_inside_the_whole_call_transaction(self):
        bundle = merged_bundle("series-s502r", [900141, 900142])
        with patch.object(M, "reindex", side_effect=Invalid("FTS_FAIL")):
            with self.assertRaises(Invalid) as caught:
                M.apply_bundle(self.db, bundle, reindex_after=True)
        self.assertEqual(caught.exception.args[0], "FTS_FAIL")
        self.assertFalse(self.db.in_transaction)
        # Registration, every observation and the FTS refresh share one boundary: a
        # failure in the refresh leaves no applied rows behind.
        for table in ("batches", "requests", "observations", "registry", "admissions",
                      "texts", "reviews", "tags", "game_fts"):
            self.assertEqual(self.one(f"SELECT count(*) FROM {table}"), (0,), table)
        # Without the injected refresh failure the same call completes and indexes.
        self.assertEqual(M.apply_bundle(self.db, bundle, reindex_after=True), 2)
        self.assertFalse(self.db.in_transaction)
        self.assertEqual(self.one("SELECT count(*) FROM observations"), (2,))
        self.assertEqual(self.one("SELECT count(*) FROM game_fts"), (2,))
        self.assertEqual({hit["appid"] for hit in M.locate(self.db, "farm")},
                         {900141, 900142})

    def test_5d_n4_s502_reindex_after_midrefresh_failure_rolls_back_whole_call(self):
        """N4 (S5-02): reindex really runs inside the call; a failure after DELETE rolls back."""
        base = FakeBundle("series-s502-base", 900151, E1)
        self.assertEqual(M.apply_bundle(self.db, base, reindex_after=True), 1)
        self.assertEqual(self.one("SELECT count(*) FROM game_fts"), (1,))
        self.assertEqual({h["appid"] for h in M.locate(self.db, "farm")}, {900151})

        def fts_rows(db):
            return [tuple(r) for r in db.execute(
                "SELECT rowid,appid,name FROM game_fts ORDER BY rowid")]

        before_tables = self.dump()
        before_fts = fts_rows(self.db)
        bundle = merged_bundle("series-s502-mid", [900161, 900162], at_epoch=E2)
        real_index_rows = M.index_rows
        produced = []

        def failing_index_rows(db):
            for n, row in enumerate(real_index_rows(db)):
                produced.append(row[0])
                if n == 1:
                    # Controlled injection after DELETE FROM game_fts has run and the
                    # first rebuilt row has already been inserted inside the transaction.
                    raise Invalid("FTS_MID_FAIL")
                yield row

        log = []
        self.db.set_trace_callback(lambda sql: log.append(sql.strip().upper()))
        try:
            with patch.object(M, "index_rows", side_effect=failing_index_rows):
                with self.assertRaises(Invalid) as caught:
                    M.apply_bundle(self.db, bundle, reindex_after=True)
        finally:
            self.db.set_trace_callback(None)
        self.assertEqual(caught.exception.args[0], "FTS_MID_FAIL")
        # The refresh really executed inside the call: the old index was deleted and at
        # least one new row was inserted before the fault aborted the rebuild.
        self.assertTrue(any(sql.startswith("DELETE FROM GAME_FTS") for sql in log), log)
        self.assertTrue(any(sql.startswith("INSERT INTO GAME_FTS") for sql in log), log)
        self.assertEqual(produced, [900151, 900161])
        self.assertEqual(log.count("COMMIT"), 0)
        self.assertEqual(log.count("ROLLBACK"), 1)
        # Whole-call rollback: the registration, both new observations and the partial
        # FTS rebuild are gone; the pre-existing index and every table stay intact.
        self.assertFalse(self.db.in_transaction)
        self.assertEqual(fts_rows(self.db), before_fts)
        self.assertEqual(self.dump(), before_tables)
        self.assertEqual(self.one("SELECT count(*) FROM observations"), (1,))
        self.assertEqual(self.one("SELECT count(*) FROM batches"), (1,))
        self.assertEqual(self.one("SELECT count(*) FROM game_fts"), (1,))
        self.assertEqual({h["appid"] for h in M.locate(self.db, "farm")}, {900151})

        # A successful reindex_after=True call commits exactly once for registration,
        # both observations and the complete refresh (DELETE + rebuild + integrity-check).
        fresh = sqlite3.connect(":memory:")
        self.addCleanup(fresh.close)
        M.initialize(fresh, schema=M.SCHEMA_V3)
        self.assertEqual(M.apply_bundle(fresh, base, reindex_after=False), 1)
        fresh_log = []
        fresh.set_trace_callback(lambda sql: fresh_log.append(sql.strip().upper()))
        try:
            applied = M.apply_bundle(fresh, bundle, reindex_after=True)
        finally:
            fresh.set_trace_callback(None)
        self.assertEqual(applied, 2)
        self.assertEqual(fresh_log.count("COMMIT"), 1)
        self.assertEqual(fresh_log.count("ROLLBACK"), 0)
        self.assertEqual(sum(1 for sql in fresh_log if sql.startswith("SAVEPOINT ")), 2)
        self.assertEqual(sum(1 for sql in fresh_log if sql.startswith("RELEASE ")), 2)
        self.assertTrue(any(sql.startswith("DELETE FROM GAME_FTS") for sql in fresh_log))
        self.assertTrue(any(sql.startswith("INSERT INTO GAME_FTS") for sql in fresh_log))
        self.assertFalse(fresh.in_transaction)
        self.assertEqual(fresh.execute("SELECT count(*) FROM game_fts").fetchone()[0], 3)
        self.assertEqual({h["appid"] for h in M.locate(fresh, "farm")},
                         {900151, 900161, 900162})


class PlannerTests(unittest.TestCase):
    def test_plan_full_shards_disjoint_complete_and_reproducible(self):
        ids = list(range(1, 24))
        random.Random(7).shuffle(ids)
        plans = PLAN.plan_full_shards(ids, 4, batch_prefix="t")
        self.assertEqual([len(p.items) for p in plans], [4, 4, 4, 4, 4, 3])
        self.assertEqual([p.batch_id for p in plans],
                         ["t-001", "t-002", "t-003", "t-004", "t-005", "t-006"])
        seen = []
        for index, plan in enumerate(plans, 1):
            doc = plan.document
            self.assertEqual((doc["schema"], doc["kind"], doc["mode"], doc["cohort"]),
                             (PLAN.PLAN_SCHEMA, "shard", "shard", "shard"))
            self.assertEqual((doc["shard_index"], doc["shard_total"], doc["shard_size"]),
                             (index, 6, 4))
            self.assertEqual((doc["catalog_total"], doc["count"]),
                             (23, len(plan.items)))
            self.assertEqual(doc["first_appid"], plan.items[0]["appid"])
            self.assertEqual(doc["last_appid"], plan.items[-1]["appid"])
            self.assertEqual([i["ordinal"] for i in plan.items],
                             list(range(1, len(plan.items) + 1)))
            self.assertTrue(all(i["cohort"] == "shard" and i["force_full"] == 0 and
                                i["target_stages"] is None for i in plan.items))
            appids = plan.appids
            self.assertEqual(appids, sorted(appids))
            self.assertEqual(plan.sha256, P.digest(plan.data))
            self.assertEqual(len(plan.sha256), 64)
            self.assertEqual(P.packed(P.parse_json(plan.data)), plan.data)
            self.assertTrue(BATCH.BATCH_ID_RE.fullmatch(plan.batch_id))
            config = BATCH.BatchConfig.from_dict(batch_config(
                batch_id=plan.batch_id, mode="shard", plan_path=f"plans/{plan.batch_id}.json",
                plan_sha256=plan.sha256))
            self.assertEqual(config.plan_sha256, plan.sha256)
            seen.extend(appids)
        self.assertEqual(seen, sorted(ids))
        self.assertEqual(len(seen), len(set(seen)))
        again = PLAN.plan_full_shards(list(reversed(ids)), 4, batch_prefix="t")
        self.assertEqual([p.data for p in again], [p.data for p in plans])
        self.assertEqual([p.sha256 for p in again], [p.sha256 for p in plans])
        other = PLAN.plan_full_shards(ids, 4, batch_prefix="u")
        self.assertNotEqual(other[0].sha256, plans[0].sha256)
        with tempfile.TemporaryDirectory(dir=L.BASE / "_scratch") as tmp:
            target = plans[0].write(Path(tmp) / "plans" / "t-001.json")
            self.assertEqual(target.read_bytes(), plans[0].data)
            with self.assertRaises(FileExistsError):
                plans[0].write(target)
        for bad in ([1, 1], [], [0], [True]):
            with self.assertRaises(Invalid):
                PLAN.plan_full_shards(bad, 2)
        with self.assertRaises(Invalid):
            PLAN.plan_full_shards([1, 2], 0)

    def delivery_state(self, folder):
        state = {}
        for path in sorted(folder.rglob("*")):
            key = path.relative_to(folder).as_posix()
            if path.is_dir():
                state[key] = ("dir",)
            else:
                info = path.stat()
                state[key] = ("file", info.st_size, info.st_mtime_ns,
                              P.digest(path.read_bytes()))
        return state

    def registry_ids_readonly(self, path):
        uri = path.resolve().as_uri() + "?mode=ro&immutable=1"
        db = sqlite3.connect(uri, uri=True)
        try:
            db.execute("PRAGMA query_only=ON")
            return [row[0] for row in db.execute("SELECT appid FROM registry ORDER BY appid")]
        finally:
            db.close()

    def test_plan_incremental_and_full_shards_on_delivery_readonly(self):
        db_path = DELIVERY / "steam.sqlite"
        self.assertTrue(db_path.is_file())
        before = self.delivery_state(DELIVERY)
        catalog = self.registry_ids_readonly(db_path)
        self.assertEqual(len(catalog), 1003)
        self.assertEqual(len(catalog), len(set(catalog)))
        result = PLAN.plan_incremental(db_path, catalog,
                                       gap_filter={"stage": "html", "failure": "HTTP_302"})
        self.assertEqual(dict(result.counts),
                         {"update": 138, "rescan": 863, "new": 0, "retry_gap": 6})
        self.assertEqual(result.source, dict(registry_rows=1003, admissions=138,
                                             catalog_total=1003, absent_from_catalog=0,
                                             excluded=2, unclassified=0))
        self.assertEqual([item["appid"] for item in result.excluded], [12690, 25990])
        self.assertTrue(all(item["decision"] == "pre_2010" for item in result.excluded))
        update_ids = [item["appid"] for item in result.update]
        rescan_ids = [item["appid"] for item in result.rescan]
        self.assertEqual(len(update_ids), 138)
        self.assertEqual(len(rescan_ids), 863)
        self.assertEqual(update_ids, sorted(update_ids))
        self.assertEqual(rescan_ids, sorted(rescan_ids))
        self.assertFalse(set(update_ids) & set(rescan_ids))
        self.assertEqual(result.new, ())
        self.assertEqual(len(update_ids) + len(rescan_ids) + len(result.excluded), 1003)
        self.assertTrue(all(item["force_full"] == 1 and item["target_stages"] is None and
                            item["cohort"] == "update" for item in result.update))
        self.assertEqual([item["ordinal"] for item in result.update], list(range(1, 139)))
        self.assertTrue(all(item["force_full"] == 0 and item["target_stages"] is None and
                            item["cohort"] == "rescan" for item in result.rescan))
        self.assertEqual([item["ordinal"] for item in result.rescan], list(range(1, 864)))
        expected_gaps = [825300, 1014730, 1039940, 2294540, 3400350, 3570940]
        self.assertEqual([item["appid"] for item in result.retry], expected_gaps)
        for item in result.retry:
            self.assertEqual((item["cohort"], item["force_full"], item["target_stages"]),
                             ("retry_gap", 0, ["html"]))
            self.assertEqual(item["overlaps"], ["update"])
        self.assertEqual(result.overlaps,
                         {appid: ("update",) for appid in expected_gaps})
        incremental = result.incremental
        self.assertIsNotNone(incremental)
        self.assertEqual((incremental.batch_id, incremental.mode),
                         ("incremental", "incremental"))
        self.assertEqual(incremental.document["counts"],
                         {"update": 138, "rescan": 863, "new": 0})
        self.assertEqual(incremental.items,
                         [*result.update, *result.rescan, *result.new])
        self.assertEqual(P.packed(P.parse_json(incremental.data)), incremental.data)
        self.assertEqual(incremental.sha256, P.digest(incremental.data))
        self.assertEqual(incremental.document["excluded"], list(result.excluded))
        gap_plan = result.retry_gap
        self.assertIsNotNone(gap_plan)
        self.assertEqual((gap_plan.batch_id, gap_plan.mode), ("incremental-gaps", "retry_gap"))
        self.assertEqual(gap_plan.document["filter"], {"failure": "HTTP_302", "stage": "html"})
        self.assertEqual(gap_plan.items, list(result.retry))
        self.assertEqual(P.packed(P.parse_json(gap_plan.data)), gap_plan.data)
        self.assertEqual(gap_plan.sha256, P.digest(gap_plan.data))
        BATCH.BatchConfig.from_dict(batch_config(
            batch_id=incremental.batch_id, mode="incremental", plan_path="plans/inc.json",
            plan_sha256=incremental.sha256))
        BATCH.BatchConfig.from_dict(batch_config(
            batch_id=gap_plan.batch_id, mode="retry_gap", plan_path="plans/gaps.json",
            plan_sha256=gap_plan.sha256))
        # Deterministic reruns produce identical bytes and digests.
        again = PLAN.plan_incremental(db_path, catalog,
                                      gap_filter={"stage": "html", "failure": "HTTP_302"})
        self.assertEqual(again.incremental.data, incremental.data)
        self.assertEqual(again.retry_gap.data, gap_plan.data)
        # Without an explicit filter no retry work is mixed in.
        plain = PLAN.plan_incremental(db_path, catalog)
        self.assertEqual(dict(plain.counts),
                         {"update": 138, "rescan": 863, "new": 0, "retry_gap": 0})
        self.assertIsNone(plain.retry_gap)
        self.assertIsNone(plain.gap_filter)
        self.assertEqual(plain.incremental.data, incremental.data)
        # New catalog IDs absent from the historical registry go to the new cohort.
        extended = PLAN.plan_incremental(db_path, catalog + [999999992, 999999991])
        self.assertEqual(dict(extended.counts),
                         {"update": 138, "rescan": 863, "new": 2, "retry_gap": 0})
        self.assertEqual([item["appid"] for item in extended.new],
                         [999999991, 999999992])
        self.assertEqual([(i["ordinal"], i["force_full"], i["target_stages"])
                          for i in extended.new],
                         [(1, 0, None), (2, 0, None)])
        self.assertEqual(extended.source["catalog_total"], 1005)
        with self.assertRaises(Invalid) as caught:
            PLAN.plan_incremental(db_path, catalog, gap_filter={})
        self.assertEqual(caught.exception.args[0], "GAP_FILTER")
        # Full-shard planning over the same catalog: mutually disjoint and complete.
        shards = PLAN.plan_full_shards(catalog, 400, batch_prefix="rv")
        self.assertEqual([p.document["shard_total"] for p in shards], [3, 3, 3])
        self.assertEqual([len(p.items) for p in shards], [400, 400, 203])
        union = [appid for plan in shards for appid in plan.appids]
        self.assertEqual(union, sorted(catalog))
        self.assertEqual(len(union), len(set(union)))
        self.assertEqual(len({plan.sha256 for plan in shards}), 3)
        after = self.delivery_state(DELIVERY)
        self.assertEqual(after, before)
        self.assertFalse(any(name.endswith(("-wal", "-shm", "-journal")) for name in after))

    def test_plan_benchmark_cohorts_fixed_seed_disjoint(self):
        ids = list(range(1, 41))
        seeds = {1: 11, 2: 22, 4: 33}
        plans = PLAN.plan_benchmark_cohorts(ids, seeds, 5, batch_prefix="bench")
        self.assertEqual([p.document["tier"] for p in plans], [1, 2, 4])
        self.assertEqual([p.batch_id for p in plans], ["bench-c1", "bench-c2", "bench-c4"])
        self.assertEqual([p.document["cohort"] for p in plans],
                         ["bench_c1", "bench_c2", "bench_c4"])
        groups = [set(p.appids) for p in plans]
        self.assertTrue(all(len(p.items) == 5 and len(g) == 5 for p, g in zip(plans, groups)))
        self.assertFalse(groups[0] & groups[1] or groups[0] & groups[2] or groups[1] & groups[2])
        self.assertEqual(set().union(*groups) <= set(ids), True)
        for plan in plans:
            doc = plan.document
            self.assertEqual((doc["schema"], doc["kind"], doc["mode"]),
                             (PLAN.PLAN_SCHEMA, "bench", "bench"))
            self.assertEqual((doc["size"], doc["catalog_total"], doc["pool_total"]),
                             (5, 40, 40))
            self.assertEqual(doc["seed"], seeds[doc["tier"]])
            self.assertEqual([i["ordinal"] for i in plan.items], [1, 2, 3, 4, 5])
            self.assertTrue(all(i["cohort"] == doc["cohort"] and i["force_full"] == 0 and
                                i["target_stages"] is None for i in plan.items))
            self.assertEqual(plan.sha256, P.digest(plan.data))
            self.assertEqual(P.packed(P.parse_json(plan.data)), plan.data)
        repeat = PLAN.plan_benchmark_cohorts(list(reversed(ids)), [11, 22, 33], 5,
                                             batch_prefix="bench")
        self.assertEqual([p.data for p in repeat], [p.data for p in plans])
        self.assertEqual([p.sha256 for p in repeat], [p.sha256 for p in plans])
        with self.assertRaises(Invalid) as caught:
            PLAN.plan_benchmark_cohorts(ids, {1: 1, 2: 2}, 5)
        self.assertEqual(caught.exception.args[0], "SEEDS")
        with self.assertRaises(Invalid) as caught:
            PLAN.plan_benchmark_cohorts(ids, seeds, 14)
        self.assertEqual(caught.exception.args[0], "COHORT_SIZE")
        with self.assertRaises(Invalid) as caught:
            PLAN.plan_benchmark_cohorts([1, 2, 2, 3], seeds, 1)
        self.assertEqual(caught.exception.args[0], "CATALOG_DUPLICATE")
        # Explicit exclusions and the signed S1-local draw are honoured.
        small = PLAN.plan_benchmark_cohorts(list(range(1, 31)), {1: 5, 2: 6, 4: 7}, 3,
                                            exclude=[1, 2])
        self.assertTrue(all(1 not in p.appids and 2 not in p.appids for p in small))
        self.assertEqual({p.document["pool_total"] for p in small}, {28})
        catalog = list(range(1, 1101))
        s1 = set(random.Random(L.SEED).sample(catalog, L.SAMPLE))
        plans = PLAN.plan_benchmark_cohorts(catalog, {1: 1, 2: 2, 4: 3}, 10,
                                            exclude_s1=True)
        self.assertEqual({p.document["pool_total"] for p in plans}, {100})
        self.assertTrue(all(p.document["exclude_s1"] is True for p in plans))
        chosen = [appid for p in plans for appid in p.appids]
        self.assertEqual(len(chosen), 30)
        self.assertFalse(set(chosen) & s1)


if __name__ == "__main__":
    unittest.main()
