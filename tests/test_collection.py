"""Offline only. All network operations are fake, with no credential reads."""
import json
import sqlite3
import sys
import tempfile
import unittest
from datetime import date
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from steam import collect as C
from steam import ledger as L
from steam import protocol as P


def reviews(t, p=0):
    return P.packed({"response": {"query_summary": {
        "total_reviews": t, "total_positive": p, "total_negative": t - p},
        "reviews": [{"text": "not-for-storage", "author": {"id": 1}}]}})


def page(appid=42, n=22):
    tags = "".join(f'<a class="app_tag"> Tag {k} </a>' for k in range(n))
    return (f'<html lang="en"><title>Sample</title><link rel="canonical" '
            f'href="https://{P.STORE}/app/{appid}/Sample/"><a class="app_tag">wrong</a>'
            f'<div class="popular_tags">{tags}</div></html>').encode()


class Parsers(unittest.TestCase):
    def test_b0(self):
        for lang in P.LANGS:
            host, path, opts = P.request_spec("review", 463220, lang)
            self.assertEqual((host, path), (P.API, P.REVIEWS))
            self.assertEqual(json.loads(opts["input_json"]), dict(
                languages=[lang], purchase_type=1, appid=463220, num_per_page=1,
                filter_offtopic_activity=True))
        self.assertEqual(P.request_spec("detail", 1, "english")[2],
                         {"l": "english", "appids": 1})
        with self.assertRaises(P.Invalid):
            P.request_spec("review", True, "english")

    def test_summary_guard(self):
        meta, body = P.decode("review", 42, "all", reviews(0), 0)
        self.assertEqual(meta["total_reviews"], 0)
        self.assertNotIn(b"reviews\": [", body)
        self.assertNotIn(b"author", body)
        self.assertNotIn(b"not-for-storage", body)
        for bad in [b"", b"{}", b"{", reviews(2,3), reviews(-1), reviews(True),
                    reviews(0).replace(b'"total_negative":0', b'"total_negative":"0"'),
                    reviews(0).replace(b'"total_reviews":0', b'"total_reviews":1'),
                    reviews(0).replace(b'"total_reviews":0', b'"total_reviews":0,"total_reviews":0')]:
            with self.assertRaises(P.Invalid):
                P.summary(bad)

    def test_catalog(self):
        def cat(ids, **kw):
            return P.packed(dict(response=dict(apps=[dict(appid=i, name="") for i in ids], **kw)))
        response = cat([10, 12], have_more_results=True, last_appid=12)
        self.assertTrue(P.catalog_page(response, 0, "page")[1])
        for raw in [cat([10, 10]), cat([1]), cat([11], have_more_results=True),
                    cat([11], last_appid=99), b'{"response":{}}', cat([])]:
            with self.assertRaises(P.Invalid):
                P.catalog_page(raw, 1, "page")
        with self.assertRaises(P.Invalid):
            P.catalog_page(b'{"response":{}}', 0, "tail")
        self.assertEqual(P.catalog_page(b'{"response":{}}', 12, "tail"), ([], False))

    def test_html(self):
        self.assertEqual(P.store_tags(page(), 42), [f"Tag {k}" for k in range(20)])
        for raw in [page(43), page(n=0), page()[:-10], page().replace(b'lang="en"', b'lang="ru"'),
                    page().replace(b"Sample", b"Captcha")]:
            with self.assertRaises(P.Invalid):
                P.store_tags(raw, 42)

    def test_detail_identity_and_date(self):
        with self.assertRaises(P.Invalid):
            P.details(P.packed({"42": {"success": True, "data": {"steam_appid": 43}}}), 42)
        with self.assertRaises(P.Invalid):
            P.details(P.packed({"42": {"success": False}}), 42)
        for kind, raw, soon, gate in [
            ("game", "Jan 1, 2010", False, "eligible"),
            ("game", "1 Jan, 2010", False, "eligible"),
            ("game", "2009-12-31", False, "pre_2010"),
            ("game", "1 Mar 2012", True, "unreleased"),
            ("game", "1 Mar 2028", False, "unreleased"),
            ("game", "1 Mar 2020", None, "date_unknown"),
            ("game", "Q4 2025", False, "date_unknown"),
            ("dlc", "12 Jul, 2016", False, "non_game")]:
            d = dict(type=kind, release_date=dict(coming_soon=soon, date=raw))
            self.assertEqual(P.type_gate(d, date(2026, 12, 22)), gate)

    def test_routes(self):
        for numbers, outcome in [
            ((None, None, None), "unknown"), ((0, None, None), "rescan"),
            ((99, 0, 0), "rescan"), ((100, 100, 0), "english"),
            ((199, 99, None), "unknown"), ((199, None, 100), "schinese"),
            ((199, 99, 99), "rescan"), ((199, 99, 100), "schinese"),
            ((200, None, None), "all")]:
            self.assertEqual(P.admission(*numbers), outcome)

    def test_safe_error(self):
        job = dict(stage="review", appid=413150, arg="all")
        def offline(*_):
            raise TimeoutError("sensitive test text")
        ev, body = C.attempt(job, 1, None, None, offline)
        self.assertEqual(ev["error"], "TIMEOUT")
        self.assertNotIn(b"sensitive", P.packed(ev))
        self.assertIsNone(body)
        self.assertEqual(C.retry_seconds("120", 1), 120)
        self.assertEqual(C.retry_seconds("Sun, 06 Nov 1994 08:49:37 GMT", 0), 784111777)
        self.assertIsNone(C.retry_seconds("text", 0))

    def test_transport_boundary(self):
        received = []
        dummy = b"A" * 32
        class Fake:
            status = 200
            length = None
            def __init__(self, host, **kw):
                self.host = host
            def set_debuglevel(self, n):
                assert n == 0
            def request(self, verb, path, headers):
                received.append((self.host, path, "x-webapi-key" in headers))
            def getresponse(self):
                return self
            def getheader(self, _, default=None):
                return default
            def read(self, *_):
                return dummy
            def close(self):
                pass
            def __enter__(self):
                return self
            def __exit__(self, *_):
                pass
        with patch.object(C, "credential", return_value=dummy) as reader, \
             patch.object(C.http.client, "HTTPSConnection", Fake), patch.object(L, "left", return_value=300):
            for stage, appid, arg in [("catalog", 0, "page"), ("review", 42, "english"),
                                       ("detail", 42, "english"), ("html", 42, "english")]:
                ev, body = C.attempt(dict(stage=stage, appid=appid, arg=arg), 1, None, {})
                self.assertIsNone(body)
                if stage == "catalog":
                    self.assertEqual(ev["error"], "SECRET_GUARD")
                    self.assertIsNone(ev["wire_sha"])
            reader.assert_called_once()
        self.assertEqual([t[2] for t in received], [True, False, False, False])
        self.assertTrue(all(dummy.decode() not in t[1] for t in received))


class Ledger(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(dir=L.BASE / "_scratch")
        self.addCleanup(self.tmp.cleanup)
        self.folder = Path(self.tmp.name) / "offline"
        L.create(self.folder, 100., 50.)
        self.db = L.connect(self.folder)
        self.addCleanup(self.db.close)
        self.worker = L.worker_start(self.db, 100.)

    def next_job(self, wall):
        job, delay, gap, pending = L.pick(self.db, wall)
        self.assertEqual(delay, 0)
        return job, L.reserve(self.db, job, self.worker, wall, wall - 50, gap, pending)

    def good(self, wall, wire):
        job, seq = self.next_job(wall)
        result, body = P.decode(job["stage"], job["appid"], job["arg"], wire, wall)
        ev = L.event(seq, wall+.5, 200, result=result, wire=wire)
        L.save(self.folder, ev, body)
        L.finish(self.db, self.folder, ev)
        return job

    def test_exclusive(self):
        with L.exclusive(self.folder):
            with self.assertRaises(OSError):
                with L.exclusive(self.folder):
                    self.fail("Two owners")
        with self.assertRaises(FileExistsError):
            L.create(self.folder, 120, 70)

    def test_crash_before_result(self):
        _, seq = self.next_job(101)
        self.assertEqual(seq, 1)
        L.restore(self.db, self.folder, 103)
        worker = L.worker_start(self.db, 104)
        job, delay, gap, pending = L.pick(self.db, 110)
        self.assertEqual(delay, 23)
        self.assertEqual(L.reserve(self.db, job, worker, 134, 84, gap, pending), 2)
        self.assertEqual(L.used(self.db), 2)
        self.assertEqual(L.head(self.db)["deadline"], 3700)
        self.assertEqual(self.db.execute("SELECT error FROM attempts WHERE seq=1").fetchone()[0],
                         "INTERRUPTED")

    def test_crash_after_evidence(self):
        _, seq = self.next_job(101)
        wire = b'{"response":{"apps":[{"appid":42,"name":""}]}}'
        result, body = P.decode("catalog", 0, "page", wire, 102)
        ev = L.event(seq, 102, 200, result=result, wire=wire)
        L.save(self.folder, ev, body)
        L.restore(self.db, self.folder, 103)
        L.restore(self.db, self.folder, 104)
        self.assertEqual(L.used(self.db), 1)
        self.assertEqual(L.pick(self.db, 120)[0]["arg"], "tail")
        with self.assertRaises(P.Invalid):
            L.finish(self.db, self.folder, ev)
        with self.assertRaises(FileExistsError):
            L.persist(self.folder / ev["artifact"], b"new data")
        (self.folder / ev["artifact"]).write_bytes(b"tampered")
        with self.assertRaises(P.Invalid):
            L.restore(self.db, self.folder, 105)

    def test_limit_after_restart(self):
        self.next_job(105)
        L.worker_stop(self.db, self.worker, "PAUSE_TEST", 107)
        with L.connect(self.folder) as db:
            L.restore(db, self.folder, 108)
            L.worker_start(db, 110)
            self.assertEqual(L.used(db), 1)
            self.assertIsNone(L.check_limits(db, 110, 60))
            self.assertEqual(L.check_limits(db, 101, 60), "CLOCK")
            self.assertEqual(L.check_limits(db, 3700, 60), "TIME")
            self.assertEqual(L.check_limits(db, 110, 3650), "TIME")
            self.assertEqual(L.check_limits(db, 110, 10), "CLOCK")
            self.assertEqual(L.head(db)["interrupted"], 1)
            with patch.object(L, "MAX_CALLS", 1):
                self.assertEqual(L.check_limits(db, 110, 60), "COUNT")
                with self.assertRaisesRegex(P.Invalid, "COUNT"):
                    L.reserve(db, L.pick(db, 150)[0], 2, 150, 100, 4, 1)
            self.assertEqual(L.used(db), 1)
        db.close()

    def test_real_ceiling(self):
        with self.db:
            for i in range(1, 2001):
                L.enqueue(self.db, "random", i, "review", "all")
                self.db.execute("""INSERT INTO attempts(seq,job,worker,try_no,started,gap,pending)
                                   VALUES(?,?,1,1,100,3,1)""", (i, i+1))
        self.assertEqual(L.check_limits(self.db, 102, 52), "COUNT")
        with self.assertRaisesRegex(P.Invalid, "COUNT"):
            self.next_job(110)
        self.assertEqual(L.used(self.db), 2000)

    def test_rate_limit_halts(self):
        _, seq = self.next_job(101)
        ev = L.event(seq, 102, 429, "HTTP_429", 180)
        L.save(self.folder, ev)
        L.finish(self.db, self.folder, ev)
        self.assertEqual(L.halt_reason(self.db), "BLOCKED")
        self.assertEqual(L.pick(self.db, 105)[1], 177)
        L.worker_stop(self.db, 1, "BLOCKED", 104)
        with self.assertRaises(P.Invalid):
            L.worker_start(self.db, 200)

    def test_catalog_to_queues(self):
        ids = [dict(appid=i+1, name="") for i in range(1200)]
        self.good(100, P.packed(dict(response=dict(apps=ids))))
        self.good(105, b'{"response":{}}')
        self.assertEqual(self.db.execute("SELECT count(*) FROM sample").fetchone()[0], 1003)
        self.assertEqual(self.good(110, reviews(199))["arg"], "all")
        self.assertEqual(self.good(115, reviews(99))["arg"], "english")
        self.assertEqual(self.good(120, reviews(100))["arg"], "schinese")
        self.assertEqual(L.pick(self.db, 125)[0]["stage"], "detail")
        self.assertEqual(L.status(self.db)["used"], 5)
        self.assertEqual(L.gap_for("review", 299), 2.5)
        self.assertEqual(L.gap_for("html", 60), 3.5)


if __name__ == "__main__":
    unittest.main()
