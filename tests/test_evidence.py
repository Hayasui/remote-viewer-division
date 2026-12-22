"""End-to-end detached archive, rejection, SQLite rebuild and CSV tests. Offline data."""
import json
import sqlite3
import sys
import tempfile
import unittest
import zipfile
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from steam import export as E
from steam import ledger as L
from steam import package as B
from steam import protocol as P
from steam import report as R


def simulated(job):
    appid, stage = job["appid"], job["stage"]
    if stage == "catalog":
        if job["arg"] == "tail":
            return b'{"response":{}}'
        return P.packed(dict(response=dict(apps=[
            {"appid": i, "name": "First,\n\"title\"" if i == 41 else r"\N"}
            for i in range(41, 47)])))
    if stage == "review":
        counts = {41: (199, 99, 100), 42: (99, 60, 30), 43: (0, 0, 0),
                  44: (200, 0, 0), 45: (205, 20, 0), 46: (200, 100, 99)}
        value = counts.get(appid, (300, 100, 15))[P.LANGS.index(job["arg"])]
        return P.packed(dict(response=dict(query_summary=dict(
            total_reviews=value, total_positive=value, total_negative=0),
            reviews=[dict(author="NEVER_STORED", text="not archived")])))
    if stage == "detail":
        d = dict(steam_appid=appid, type="dlc" if appid == 45 else "game",
                 release_date=dict(date="12 Jan 2020", coming_soon=False),
                 name="Farm, Home", short_description='A farm, a "house".',
                 about_the_game="<p>Find water</p>\n<p>Make food.</p>",
                 detailed_description="👋 Welcome" if appid != 46 else "",
                 developers=["Team A", "Team B"], publishers=["Team B"],
                 genres=[dict(id="01", description="Casual")],
                 categories=[dict(id=3, description="Single-player")])
        return P.packed({str(appid): dict(success=True, data=d)})
    return (f'<html lang="en"><title>Test</title><link rel="canonical" '
            f'href="https://{P.STORE}/app/{appid}/">'
            '<div class="popular_tags"><a class="app_tag">Cozy</a></div></html>').encode()


def make_fixture(folder):
    now = 1796000000.
    L.create(folder, now, 60.)
    db = L.connect(folder)
    try:
        worker = L.worker_start(db, now)
        for _ in range(100):
            choice = L.pick(db, now)
            if choice is None:
                if not db.execute("SELECT 1 FROM sample WHERE cohort='anchor_end'").fetchone():
                    with db:
                        L.add_sample(db, "anchor_end", [413150])
                    continue
                break
            job, delay, gap, pending = choice
            now += delay + .05
            seq = L.reserve(db, job, worker, now, now - 1796000000. + 60, gap, pending)
            if job["stage"] == "html" and job["appid"] == 44:
                ev, body = L.event(seq, now+.4, 302, "HTTP_302"), None
            elif job["stage"] == "review" and job["appid"] == 42 and job["state"] == "queued":
                ev, body = L.event(seq, now+.4, 503, "HTTP_503"), None
            else:
                wire = simulated(job)
                result, body = P.decode(job["stage"], job["appid"], job["arg"], wire, now+.4)
                ev = L.event(seq, now+.4, 200, result=result, wire=wire)
            L.save(folder, ev, body)
            L.finish(db, folder, ev)
            now += .5
            if seq == 7:
                L.worker_stop(db, worker, "PAUSE_TEST", now)
                now += 4
                L.restore(db, folder, now)
                worker = L.worker_start(db, now)
        L.worker_stop(db, worker, "DONE", now)
    finally:
        db.close()


class Evidence(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.TemporaryDirectory(dir=L.BASE / "_scratch")
        cls.addClassCleanup(cls.tmp.cleanup)
        cls.root = Path(cls.tmp.name)
        cls.folder = cls.root / "mock"
        cls.zip = cls.root / "evidence.zip"
        cls.patch = patch.object(L, "SAMPLE", 6)
        cls.patch.start()
        cls.addClassCleanup(cls.patch.stop)
        make_fixture(cls.folder)
        cls.bundle = B.seal(cls.folder, cls.zip)
        cls.metrics = R.metrics(cls.bundle)

    def test_runtime_budget_and_redaction(self):
        b = B.read_bundle(self.zip, self.bundle.sha256)
        self.assertEqual(len(b.catalog), 6)
        self.assertEqual([w["start_used"] for w in b.workers], [0, 7])
        self.assertFalse(any(b"NEVER_STORED" in v for v in b.bodies.values()))
        self.assertEqual(self.metrics["aggregate"]["failed_attempts"], 3)
        self.assertEqual(self.metrics["aggregate"]["retries"], 2)
        self.assertEqual(self.metrics["aggregate"]["recovered"], 1)
        self.assertEqual(self.metrics["aggregate"]["unresolved"], 1)
        self.assertEqual(self.metrics["resume"][0]["pause_seconds"], 4)
        self.assertEqual(self.metrics["sample"]["true_zero"], 1)
        self.assertEqual(self.metrics["sample"]["admitted"], 3)
        self.assertEqual(self.metrics["sample"]["admitted_html"], 2)
        self.assertTrue(self.metrics["over_one_percent"])
        self.assertEqual(self.metrics["projection"]["expected_admitted"], 3)
        self.assertEqual(self.metrics["projection"]["estimated_retries"], 2)
        self.assertEqual(self.metrics["completeness"]["admitted_unique"], 6)
        self.assertEqual(R.metrics(b), self.metrics)

    def test_immutable_and_conflict(self):
        with self.assertRaisesRegex(P.Invalid, "ALREADY_SEALED"):
            B.seal(self.folder, self.zip)
        with self.assertRaisesRegex(P.Invalid, "ARCHIVE_HASH"):
            B.read_bundle(self.zip, "0"*64)

    def tamper(self, case):
        target = self.root / (case + ".zip")
        with zipfile.ZipFile(self.zip) as src:
            data = {f: src.read(f) for f in src.namelist()}
        summary = json.loads(data["manifest.json"])
        if case == "missing":
            del data["raw/0001.body"]
        elif case == "corrupt":
            data["raw/0001.body"] += b" "
        elif case == "version":
            summary["sample_schema"] = "future"
        elif case == "duplicate":
            summary["files"].append(summary["files"][0])
        elif case == "request":
            key = "index/attempts.jsonl"
            rows = [json.loads(line) for line in data[key].splitlines()]
            rows[2]["request"]["host"] = "invalid"
            data[key] = B._jsonl(rows)
            for record in summary["files"]:
                if record["file"] == key:
                    record.update(B.manifest_record(key, data[key], len(rows), "index"))
        data["manifest.json"] = P.packed(summary)
        with zipfile.ZipFile(target, "x") as out:
            for name, body in data.items():
                out.writestr(name, body)
        return target

    def test_archive_rejection(self):
        for case, reason in [("missing", "ARCHIVE_LIST"), ("corrupt", "MEMBER_HASH"),
                             ("version", "VERSION"), ("duplicate", "ARCHIVE_LIST"),
                             ("request", "PARAMETERS")]:
            with self.subTest(case=case):
                target = self.tamper(case)
                with self.assertRaisesRegex(P.Invalid, reason):
                    B.read_bundle(target, B.file_sha(target))

    def test_export_audit_rebuild(self):
        target = self.root / "output"
        checksum = E.make_sample(self.bundle, "fixture", self.metrics, target)
        m = E.audit(target, self.bundle, checksum, metrics=self.metrics)
        self.assertEqual(m["records"]["gaps"], 2)
        self.assertEqual(m["records"]["admissions"], 6)
        self.assertEqual(m["records"]["registry"], 9)
        self.assertEqual(m["records"]["observations"], 10)
        copies = E.rebuild(target, self.bundle, m)
        self.assertEqual(copies["logical_tables"], len(E.TABLES))
        with self.assertRaisesRegex(P.Invalid, "ALREADY_BUILT"):
            E.make_sample(self.bundle, "fixture", self.metrics, target)
        path = target / "csv" / "tags.csv"
        path.write_bytes(path.read_bytes() + b"extra\n")
        with self.assertRaisesRegex(P.Invalid, "FILE_HASH"):
            E.audit(target, self.bundle, checksum)
        self.assertEqual(E.cell(None), r"\N")
        self.assertEqual(E.cell(r"\N"), r"\\N")
        self.assertEqual(E.cell(""), "")

    def test_local_reference_tampering(self):
        path = self.root / "validation.sqlite"
        E.make_db(path, self.bundle)
        db = sqlite3.connect(path)
        self.addCleanup(db.close)
        db.row_factory = sqlite3.Row
        for query, code in [
                ("UPDATE registry SET catalog_row=7 WHERE appid=41", "DIRECTORY_PROOF"),
                ("UPDATE requests SET http=418 WHERE seq=1", "REQUEST_PROOF"),
                ("UPDATE companies SET name='other' WHERE appid=41", "COMPANY_PROOF"),
                ("UPDATE classifications SET ordinal=3 WHERE appid=41", "CLASSIFICATION_PROOF"),
                ("UPDATE texts SET plain_text='corrupt' WHERE appid=41", "TEXT_EVIDENCE"),
                ("UPDATE tags SET tag_rank=2 WHERE appid=41", "TAGS_EVIDENCE")]:
            with self.subTest(query=query):
                db.execute(query)
                with self.assertRaisesRegex(P.Invalid, code):
                    E.check_links(db, self.bundle)
                db.rollback()
        self.assertEqual(E.check_links(db, self.bundle)["games"], 6)

    def test_offline_missing_or_surplus_tasks(self):
        tables = {"control": [self.bundle.control], "jobs": self.bundle.jobs,
                  "attempts": self.bundle.attempts, "sample": self.bundle.samples,
                  "workers": self.bundle.workers}
        rec = {r["file"]: r for r in self.bundle.manifest["files"]}
        with self.assertRaisesRegex(P.Invalid, "ATTEMPT_SEQUENCE"):
            B.validate_attempts({**tables, "attempts": tables["attempts"][1:]},
                                self.bundle.bodies, rec)
        with self.assertRaisesRegex(P.Invalid, "SAMPLE_DRAW"):
            B.validate_attempts({**tables, "sample": tables["sample"][:-1]},
                                self.bundle.bodies, rec)


if __name__ == "__main__":
    unittest.main()
