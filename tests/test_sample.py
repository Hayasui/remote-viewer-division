"""Signed fixed inputs plus local regressions. Nothing is written to the live batch."""
import json
import sqlite3
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from steam import PROTOCOL, SCHEMA
from steam import model as M
from steam.protocol import Invalid, LANGS

T1 = "2026-11-30T00:00:00Z"
T2 = "2026-12-01T00:00:00Z"
T3 = "2026-12-02T00:00:00Z"
T4 = "2026-12-03T00:00:00Z"


def observation(appid, year, counts, number=1, tags=("Cozy",), **overrides):
    stamp = (T1, T2, T3, T4)[number-1]
    batch = f"fixture-{number:02}"
    reads = []
    for seq, (lang, total) in enumerate(zip(LANGS, counts), 1):
        if total is not None:
            stats = dict(total_reviews=total, total_positive=total, total_negative=0)
            reads.append(M.Reading("review", lang, stamp, seq, stats))
        else:
            reads.append(M.Reading("review", lang, stamp, seq, failure="TIMEOUT"))
    detail = dict(type="game", steam_appid=appid, name="A Cottage",
                  release_date=dict(date=f"01 Jan, {year}", coming_soon=False),
                  developers=["Studio"], publishers=["Company"], required_age="0",
                  genres=[{"id": "1", "description": "Adventure"}],
                  categories=[{"id": 8, "description": "Single-player"}],
                  short_description="An old farm.",
                  about_the_game="<p>Explore a <b>farm</b>.</p><p>Food &amp; water.</p>",
                  detailed_description="Repair the house.")
    detail.update(overrides)
    reads.append(M.Reading("detail", "english", stamp, 4, detail))
    if tags is None:
        reads.append(M.Reading("html", "english", stamp, 5, failure="TIMEOUT"))
    else:
        reads.append(M.Reading("html", "english", stamp, 5, list(tags)))
    return M.Observation(batch, "fixture", appid, stamp, {}, tuple(reads))


class Sample(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)
        M.initialize(self.db)
        with self.db:
            for i, stamp in enumerate((T1, T2, T3, T4), 1):
                self.db.execute("INSERT INTO batches VALUES(?,?,?,?,?,?,?,?,?)",
                                (f"fixture-{i:02}", "fixture", SCHEMA, PROTOCOL,
                                 "fixture", "synthetic", stamp, stamp, "DONE"))

    def one(self, sql):
        return tuple(self.db.execute(sql).fetchone())

    def test_R1_english_replay_html_timeout(self):
        obs = observation(900001, 2015, (150, 100, 20))
        self.assertTrue(M.apply(self.db, obs))
        frozen = self.one("SELECT * FROM admissions")
        self.assertEqual(frozen[:8],
                         (900001, "english", 150, 100, 20, "fixture-01", "fixture", T1))
        self.assertEqual(json.loads(frozen[-1])["english"]["counts"]["total_reviews"], 100)
        before = self.db.total_changes
        self.assertFalse(M.apply(self.db, obs))
        self.assertEqual(before, self.db.total_changes)
        M.apply(self.db, observation(900001, 2015, (150, 100, 20), 2, tags=None))
        self.assertEqual(self.one("SELECT count(*) FROM games"), (1,))
        self.assertEqual(self.one("SELECT * FROM admissions"), frozen)
        self.assertEqual(self.one("""SELECT tag,tag_rank,active,first_seen_at,last_seen_at
                                     FROM tags"""), ("Cozy", 1, 1, T1, T1))
        self.assertEqual(self.one("""SELECT status,failure,checked_at,last_good_at,last_good_batch
                                     FROM stage_status WHERE stage='html'"""),
                         ("RETRY", "TIMEOUT", T2, T1, "fixture-01"))

    def test_R3_all(self):
        M.apply(self.db, observation(900002, 2016, (200, 99, 10)))
        self.assertEqual(self.one("""SELECT first_route,first_all,first_english,first_schinese
                                     FROM games"""), ("all", 200, 99, 10))
        self.assertEqual(self.one("SELECT count(*) FROM reviews"), (3,))

    def test_R4_rescan_schinese(self):
        first = observation(900004, 2020, (199, 99, 99))
        M.apply(self.db, first)
        self.assertEqual(self.one("SELECT count(*) FROM admissions"), (0,))
        self.assertEqual(self.one("SELECT count(*) FROM texts"), (0,))
        self.assertEqual(self.one("SELECT next_queue,decision FROM registry"),
                         ("rescan", "below_threshold"))
        second = observation(900004, 2020, (199, 99, 100), 2)
        self.assertTrue(M.apply(self.db, second))
        evidence = self.one("SELECT * FROM admissions")
        self.assertEqual(evidence[:8], (900004, "schinese", 199, 99, 100, "fixture-02",
                                        "fixture", T2))
        before = self.db.total_changes
        self.assertFalse(M.apply(self.db, second))
        self.assertFalse(M.apply(self.db, first))
        self.assertEqual(self.db.total_changes, before)
        self.assertEqual(self.one("SELECT * FROM admissions"), evidence)
        self.assertEqual(self.one("SELECT next_queue FROM registry"), ("update",))
        self.assertEqual(self.one("SELECT count(*) FROM games"), (1,))
        self.assertEqual(self.one("SELECT count(*) FROM observations"), (2,))

    def test_tag_history_and_order(self):
        for batch, tags in enumerate([("Cozy", "Town"), ("Town",), None, ("Town", "Cozy")], 1):
            M.apply(self.db, observation(91, 2017, (300, 200, 30), batch, tags=tags))
            expected = [(1, 1, T1, T1), (0, 1, T1, T1), (0, 1, T1, T1), (1, 2, T1, T4)]
            self.assertEqual(self.one("""SELECT active,tag_rank,first_seen_at,last_seen_at
                                         FROM tags WHERE tag='Cozy'"""), expected[batch-1])
        self.assertEqual(self.one("SELECT count(*) FROM tags"), (2,))

    def test_incomplete_evidence_does_not_destroy(self):
        M.apply(self.db, observation(403, 2016, (200, 99, 10)))
        M.apply(self.db, observation(403, 2016, (None, None, None), 2, None,
                                     short_description="", about_the_game="<br>"))
        self.assertEqual(self.one("""SELECT total,count_state,attempt_state,measured_at
                                     FROM review_state WHERE language='all'"""),
                         (200, "OK", "RETRY", T1))
        self.assertEqual(self.one("""SELECT plain_text,missing_latest,verified_at
                                     FROM texts WHERE field='short_description'"""),
                         ("An old farm.", 1, T1))
        self.assertEqual(self.one("SELECT count(*) FROM games"), (1,))
        with self.assertRaises(Invalid):
            M.apply(self.db, observation(403, 2016, (200, 99, 10), 3, tags=[]))
        self.assertEqual(self.one("SELECT last_seen_at FROM tags"), (T1,))
        self.assertEqual(self.one("SELECT count(*) FROM observations"), (2,))

    def test_detail_failed_after_admission(self):
        M.apply(self.db, observation(900006, 2015, (210, 100, 94)))
        later = observation(900006, 2015, (50, 30, 17), 2)
        failed = M.Reading("detail", "english", T2, 4, failure="DETAIL_UNAVAILABLE")
        obs = M.Observation(later.batch, later.cohort, later.appid, T2, {},
                            (*later.readings[:3], failed))
        M.apply(self.db, obs)
        self.assertEqual(self.one("SELECT decision,first_all,last_detail FROM games"),
                         ("retained", 210, T1))
        self.assertEqual(self.one("SELECT status,last_good_at FROM stage_status WHERE stage='detail'"),
                         ("RETRY", T1))
        M.reindex(self.db)
        hits = M.locate(self.db, "farm")
        self.assertTrue(hits and all(h["stale"] for h in hits))
        self.assertTrue(all(h["verified_at"] == T1 for h in hits))
        for h in hits:
            index = h["start"] - h["context_start"]
            self.assertEqual(h["context"][index:index+4], "farm")

    def test_explicit_zero_and_dip(self):
        M.apply(self.db, observation(404, 2016, (200, 99, 10)))
        M.apply(self.db, observation(404, 2016, (0, 0, 0), 2, name="Different"))
        self.assertEqual(self.one("""SELECT positive_rate,status,total FROM reviews
                                     WHERE language='all'"""), (None, "NO_REVIEWS", 0))
        self.assertEqual(self.one("SELECT decision,first_all,name FROM games"),
                         ("retained", 200, "Different"))
        self.assertEqual(self.one("SELECT count(*) FROM aliases"), (2,))

    def test_frozen_replay_and_out_of_order(self):
        M.apply(self.db, observation(41, 2019, (300, 100, 0), 2))
        with self.assertRaisesRegex(Invalid, "REPLAY_CONFLICT"):
            M.apply(self.db, observation(41, 2019, (301, 100, 0), 2))
        with self.assertRaisesRegex(Invalid, "OUT_OF_ORDER"):
            M.apply(self.db, observation(41, 2019, (300, 100, 0), 1))
        with self.assertRaises(sqlite3.IntegrityError):
            self.db.execute("UPDATE admissions SET first_route='english'")
        with self.assertRaises(sqlite3.IntegrityError):
            self.db.execute("DELETE FROM admissions")
        self.assertEqual(self.one("SELECT first_all FROM admissions"), (300,))

    def test_date_and_entity_exclusions(self):
        for appid, kwargs, decision in [
            (51, {"type": "dlc"}, "non_game"),
            (52, dict(release_date={"date": "23 Mar 2009", "coming_soon": False}), "pre_2010"),
            (53, dict(release_date={"date": "Soon", "coming_soon": True}), "unreleased"),
            (54, dict(release_date={"date": "Q3 2024", "coming_soon": False}), "date_unknown")]:
            M.apply(self.db, observation(appid, 2018, (400, 200, 100), **kwargs))
            self.assertEqual(self.db.execute("SELECT decision FROM registry WHERE appid=?",
                                             (appid,)).fetchone()[0], decision)
        self.assertEqual(self.one("SELECT count(*) FROM games"), (0,))
        self.assertEqual(self.one("SELECT count(*) FROM details"), (4,))

    def test_suspect_filter_and_adult_evidence(self):
        M.apply(self.db, observation(61, 2018, (400, 200, 100), required_age=18,
                                     name="Mystery DLC", genres=[{"id": 1, "description": "Utilities"}]))
        M.apply(self.db, observation(62, 2018, (400, 200, 100), name="",
                                     genres=[{"id": 1, "description": "Early Access"}]))
        self.assertEqual(self.one("""SELECT name_anomaly,adult_signal,software_suspect
                                     FROM games WHERE appid=61"""), (1, 1, 1))
        self.assertEqual(self.one("SELECT appid,early_access,name_anomaly FROM default_games"),
                         (62, 1, 1))
        M.reindex(self.db)
        self.assertEqual({h["appid"] for h in M.locate(self.db, "farm")}, {62})

    def test_explicit_regional_age_and_missing_ratings(self):
        M.apply(self.db, observation(65, 2016, (201, 12, 4), required_age=0,
                                     ratings={"dejus": {"rating": "18"}, "esrb": None}))
        self.assertEqual(self.one("SELECT required_age,adult_signal FROM games"), ("0", 1))
        self.assertEqual(json.loads(self.one("SELECT age_evidence FROM details")[0])
                         ["adult_signal_sources"], ["ratings.dejus.rating"])
        M.apply(self.db, observation(66, 2016, (201, 12, 4), required_age=0, ratings=None))
        self.assertEqual(self.one("SELECT adult_signal FROM games WHERE appid=66"), (None,))

    def test_match_offsets_skip_inside_word(self):
        M.apply(self.db, observation(77, 2014, (230, 100, 60),
                                     short_description="Farmer, build a farm."))
        M.reindex(self.db)
        first = M.locate(self.db, "farm", 1)[0]
        self.assertEqual((first["matched"], first["start"], first["end"]), ("farm", 16, 20))

    def test_fts_and_text_positions(self):
        obs = observation(72, 2012, (200, 3, 0))
        M.apply(self.db, obs)
        M.reindex(self.db)
        hits = M.locate(self.db, "farm")
        self.assertEqual([h["field"] for h in hits], ["short_description", "about_the_game"])
        for h in hits:
            t = self.db.execute("SELECT plain_text,raw_html FROM texts WHERE field=?",
                                (h["field"],)).fetchone()
            self.assertEqual(t[0][h["start"]:h["end"]], "farm")
            self.assertEqual(t[1], obs.readings[3].value[h["field"]])
        self.assertEqual(self.one("SELECT plain_text FROM texts WHERE field='about_the_game'"),
                         ("Explore a farm.\nFood & water.",))
        self.assertEqual(self.one("SELECT count(*) FROM game_fts WHERE game_fts MATCH 'cozy'"), (1,))
        M.reindex(self.db)
        self.assertEqual(M.locate(self.db, "farm"), hits)
        self.assertFalse(M.locate(self.db, '" OR *'))
        self.assertFalse(self.db.execute("PRAGMA foreign_key_check").fetchall())


if __name__ == "__main__":
    unittest.main()
