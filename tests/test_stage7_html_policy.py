"""Stage 7 (7A) offline regression tests: update_html_policy, permanent exclusions,
4/5-stage update ledger/package/verify contracts, historical failure penetration,
three-batch series preservation/audit/rebuild, and opt-in auth-OK refresh switch.

Strictly offline: zero network requests, zero credential access, read-only immutable
access to any existing SQLite DB, all temporary artifacts under ``_scratch``.
"""
import io
import json
import shutil
import sqlite3
import sys
import tempfile
import unittest
import zipfile
from contextlib import redirect_stdout
from datetime import datetime
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from steam import PROTOCOL, PROTOCOL_AUTH
from steam import batch as BATCH
from steam import collect as C
from steam import export as E
from steam import ledger as L
from steam import model as M
from steam import package as PACK
from steam import plan as PLAN
from steam import protocol as P
from steam import verify as V
from steam.protocol import Invalid

COMMIT = "0123456789abcdef0123456789abcdef01234567"
VALID_FROM = "2020-01-01T00:00:00Z"
VALID_UNTIL = "2035-01-01T00:00:00Z"
DELIVERY_DB = ROOT / "交付" / "Steam_本机小样_20261222" / "steam.sqlite"
MIXED85_DB = (ROOT / "_scratch" / "7c_20261231" / "series_20261231"
              / "mixed_series" / "steam.sqlite")
EXCLUDE_CONFIG = ROOT / "config" / "steam_html_permanent_exclude.json"
SKIP_TARGETS = ["review:all", "review:english", "review:schinese", "detail"]

# Pre-edit T1 baseline digests captured on clean HEAD 896a8d2 before 7A changes.
BASELINE_S1_INC_SHA = "d0c17f437e21cbe32c1f52b08ddf1bafaa0247737d894828303f84185a3ae9b9"
BASELINE_S1_GAP_SHA = "bad2e53fec7e4f8a9e568bafda4dbfa558f276714e8f9f2fd846be4d94ae4799"
BASELINE_DB85_UPD_SHA = "b1aad62ab721a87e24d4546bd301c4692fc9c30b403f5ea206a80db5076cd071"
BASELINE_DB85_RETRY_SHA = "a9cff76e089411fc044665c5088173fc3d96c9411d6d9bfc6dc077941b788a92"


def review_wire(total, positive=None):
    positive = total if positive is None else positive
    return P.packed({"response": {"query_summary": {
        "total_reviews": total, "total_positive": positive,
        "total_negative": total - positive}}})


def detail_wire(appid, *, name="Synthetic Game", short_desc="Short desc.",
                about="<p>About game.</p>", detailed="Detailed desc.",
                released="12 Jan 2020", kind="game", soon=False):
    data = dict(
        steam_appid=appid, type=kind,
        release_date=dict(date=released, coming_soon=soon),
        name=name, short_description=short_desc, about_the_game=about,
        detailed_description=detailed,
        developers=["Studio A"], publishers=["Publisher B"],
        genres=[dict(id="1", description="Action")],
        categories=[dict(id=2, description="Single-player")],
    )
    return P.packed({str(appid): {"success": True, "data": data}})


def html_wire(appid, tags=("Cozy", "Indie", "Adventure")):
    body = "".join(f'<a class="app_tag"> {t} </a>' for t in tags)
    return (f'<html lang="en"><title>App {appid}</title><link rel="canonical" '
            f'href="https://{P.STORE}/app/{appid}/App_{appid}/">'
            f'<div class="popular_tags">{body}</div></html>').encode("utf-8")


def site_error_html():
    return (b'<html lang="en"><title>Site Error</title>'
            b'<body>This item is currently unavailable in your region</body></html>')


def run_verify_main(*argv, commit=COMMIT):
    buf = io.StringIO()
    with patch.object(sys, "argv", ["verify.py", *argv]), \
            patch.object(V, "worktree_head", return_value=commit), \
            redirect_stdout(buf):
        code = V.main()
    return code, buf.getvalue().strip()


def _epoch(iso_text):
    return datetime.fromisoformat(iso_text.replace("Z", "+00:00")).timestamp()


def _simulate_batch(folder, cfg, respond, *, start_epoch, auth_creds=None):
    """Deterministic single-thread simulator for v2 b0.1 and b0.2 ledgers."""
    db = L.connect(folder)
    try:
        c = L.head(db)
        width, mono0 = c["seq_width"], c["mono"]
        proto = c["protocol"]
        t = float(start_epoch)
        worker = L.worker_start(db, t)
        outcome = None
        for _ in range(5000):
            stop = L.check_limits(db, t, mono0 + (t - start_epoch)) or L.halt_reason(db)
            if stop:
                outcome = stop
                break
            head = L.head(db)
            if head["pending"] == 0:
                outcome = "DONE"
                break
            ready, wait, pending = L.pick_many(db, t, 1)
            if not ready:
                if wait is None:
                    outcome = "CHECK"
                    break
                t += max(wait, 0.01)
                continue
            row, gap = ready[0]
            seq = L.reserve(db, row, worker, t, mono0 + (t - start_epoch), gap, pending)
            job = dict(row)
            finished = t + 0.05
            if proto == PROTOCOL_AUTH:
                resp = respond(job)
                out = C.classify_auth_response(
                    job["appid"], resp.get("status"), resp.get("headers"),
                    resp.get("body"), creds=auth_creds)
                if out["error"] is None:
                    ev = L.event(seq, finished, 200, wire=out["body_out"],
                                 result=out["result"])
                    ev["wire_bytes"] = out["wire_bytes"]
                    ev["wire_sha"] = out["wire_sha"]
                    body_out = out["body_out"]
                else:
                    ev = L.event(seq, finished, out["http"], out["error"])
                    ev["wire_bytes"] = out["wire_bytes"]
                    ev["wire_sha"] = out["wire_sha"]
                    body_out = None
                diag = dict(
                    seq=seq, appid=job["appid"], http=ev["http"], error=ev["error"],
                    wire_bytes=ev["wire_bytes"], wire_sha=ev["wire_sha"],
                    redirect_class=out["redirect_class"], html_lang=out["html_lang"],
                    has_canonical_app=out["has_canonical_app"],
                    has_site_error_marker=out["has_site_error_marker"],
                    has_challenge_marker=out["has_challenge_marker"],
                    tag_count=out["tag_count"])
                L.save(folder, ev, body_out, width=width)
                L.save_auth_diag(folder, seq, diag, width=width)
            else:
                resp = respond(job)
                status = resp.get("status", 200)
                if status != 200:
                    ev = L.event(seq, finished, status, f"HTTP_{status}", resp.get("retry"))
                    L.save(folder, ev, None, width=width)
                else:
                    wire = resp["wire"]
                    result, body = P.decode(job["stage"], job["appid"], job["arg"],
                                            wire, finished)
                    ev = L.event(seq, finished, 200, wire=wire, result=result)
                    L.save(folder, ev, body, width=width)
            L.finish(db, folder, ev)
            t = finished + 0.05
        if outcome is None:
            outcome = "CHECK"
        L.worker_stop(db, worker, outcome, t)
        return outcome, t
    finally:
        db.close()


def _rewrite_zip_members(src_zip, dst_zip, mutator):
    """Rewrite a v2 archive zip, recomputing manifest member sizes/hashes/uncompressed_bytes."""
    with zipfile.ZipFile(src_zip, "r") as zin:
        raw = {name: zin.read(name) for name in zin.namelist()}
    manifest = P.parse_json(raw["manifest.json"])
    mutator(raw, manifest)
    total = 0
    for item in manifest["files"]:
        data = raw[item["file"]]
        item["bytes"] = len(data)
        item["sha256"] = P.digest(data)
        if item["kind"] == "index":
            item["rows"] = len(data.splitlines())
        total += len(data)
    manifest["uncompressed_bytes"] = total
    raw["manifest.json"] = P.packed(manifest)
    with zipfile.ZipFile(dst_zip, "x", zipfile.ZIP_DEFLATED, compresslevel=6) as zout:
        for name, data in raw.items():
            zout.writestr(name, data)
    return PACK.file_sha(dst_zip)


class Stage7HtmlPolicyTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(dir=L.BASE / "_scratch")
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.area_patch = patch.object(L, "AREA", self.root / "steam-stage7-base")
        self.area_patch.start()
        self.addCleanup(self.area_patch.stop)

    def make_config(self, mode, **overrides):
        base = dict(
            batch_id="s7-unit", mode=mode, valid_from_utc=VALID_FROM,
            valid_until_utc=VALID_UNTIL, max_calls=100, window_seconds=3600,
            reserve_seconds=45, concurrency=1, review_min_gap_s=0.02,
            store_min_gap_s=0.02, interrupt_at=None, plan_path=None, plan_sha256=None,
            fetch_catalog=False, include_anchors=False)
        base.update(overrides)
        return BATCH.BatchConfig.from_dict(base)

    def assertInvalid(self, code, fn, *args, **kwargs):
        with self.assertRaises(Invalid) as caught:
            fn(*args, **kwargs)
        self.assertEqual(caught.exception.args[0], code)

    def _readonly_ids(self, db_path, where=""):
        uri = db_path.resolve().as_uri() + "?mode=ro&immutable=1"
        db = sqlite3.connect(uri, uri=True)
        try:
            db.execute("PRAGMA query_only=ON")
            return [row[0] for row in db.execute(
                f"SELECT appid FROM registry {where} ORDER BY appid")]
        finally:
            db.close()

    # ------------------------------------------------------------------
    # Controlled permanent exclusion config file integrity
    # ------------------------------------------------------------------
    def test_controlled_exclude_config_file(self):
        self.assertTrue(EXCLUDE_CONFIG.is_file())
        ids = PLAN.load_appid_file(EXCLUDE_CONFIG)
        expected = [
            12140, 115320, 212410, 234080, 239250,
            282530, 301120, 830640, 1023970, 1599340, 3061570,
        ]
        self.assertEqual(ids, expected)
        self.assertEqual(len(ids), 11)
        doc = json.loads(EXCLUDE_CONFIG.read_text(encoding="utf-8"))
        self.assertEqual(doc["appids"], expected)
        self.assertEqual(set(doc["notes"].keys()), {str(i) for i in expected})

    # ------------------------------------------------------------------
    # T1: default zero-drift byte/hash parity
    # ------------------------------------------------------------------
    def test_T1_default_zero_drift(self):
        self.assertTrue(DELIVERY_DB.is_file())
        catalog = self._readonly_ids(DELIVERY_DB)
        default_res = PLAN.plan_incremental(DELIVERY_DB, catalog)
        explicit_all = PLAN.plan_incremental(
            DELIVERY_DB, catalog, update_html_policy="all", exclude_html_appids=())
        self.assertEqual(default_res.incremental.data, explicit_all.incremental.data)
        self.assertEqual(default_res.incremental.sha256, BASELINE_S1_INC_SHA)
        self.assertNotIn("update_html_policy", default_res.incremental.document)
        self.assertNotIn("update_html_skipped", default_res.incremental.document)

        gap_res = PLAN.plan_incremental(
            DELIVERY_DB, catalog, gap_filter={"stage": "html", "failure": "HTTP_302"})
        self.assertEqual(gap_res.incremental.sha256, BASELINE_S1_INC_SHA)
        self.assertEqual(gap_res.retry_gap.sha256, BASELINE_S1_GAP_SHA)

        # CLI default payload keeps exact original key set without new policy keys.
        cat_file = self.root / "s1-cat.json"
        cat_file.write_text(json.dumps(catalog), encoding="utf-8")
        out_dir = self.root / "s1-out"
        code, out = run_verify_main(
            "plan", "--db", str(DELIVERY_DB), "--catalog", str(cat_file),
            "--out-dir", str(out_dir))
        self.assertEqual(code, 0, out)
        payload = json.loads(out)
        self.assertNotIn("update_html_policy", payload)
        self.assertNotIn("update_html_skipped", payload)
        self.assertEqual(payload["incremental"]["plan_sha256"], BASELINE_S1_INC_SHA)
        self.assertEqual(Path(payload["incremental"]["path"]).read_bytes(),
                         default_res.incremental.data)

    # ------------------------------------------------------------------
    # T2 + refresh_auth_ok switch on real 85-batch mixed_series DB (read-only)
    # ------------------------------------------------------------------
    def test_T2_85_batch_readonly_counts_and_refresh_switch(self):
        if not MIXED85_DB.is_file():
            self.skipTest("85-batch mixed_series DB not present")
        dir_before = sorted(p.name for p in MIXED85_DB.parent.iterdir())
        catalog = self._readonly_ids(MIXED85_DB, "WHERE catalog_present=1")
        self.assertEqual(len(catalog), 210393)

        # Default all (zero drift vs pre-edit SHA-256).
        res_all = PLAN.plan_incremental(
            MIXED85_DB, catalog, batch_id="baseline-t1", cohort="update")
        self.assertEqual(res_all.counts["update"], 25531)
        self.assertEqual(res_all.shards[0].sha256, BASELINE_DB85_UPD_SHA)
        self.assertTrue(all(it["target_stages"] is None for it in res_all.update))

        # skip_auth + controlled 11-item exclusion file.
        res_skip = PLAN.plan_incremental(
            MIXED85_DB, catalog, batch_id="t2-skip", cohort="update",
            update_html_policy="skip_auth", exclude_html_appids=EXCLUDE_CONFIG)
        self.assertEqual(res_skip.counts["update"], 25531)
        skipped = [it for it in res_skip.update if it["target_stages"] is not None]
        kept = [it for it in res_skip.update if it["target_stages"] is None]
        self.assertEqual(len(skipped), 2298)
        self.assertEqual(len(kept), 23233)
        self.assertTrue(all(it["target_stages"] == SKIP_TARGETS for it in skipped))
        self.assertTrue(all(it["force_full"] == 1 for it in res_skip.update))
        # Structural validation passes on the emitted plan.
        plan_skip = res_skip.shards[0]
        cfg_skip = self.make_config(
            "incremental", batch_id=plan_skip.batch_id,
            plan_path="p.json", plan_sha256=plan_skip.sha256)
        self.assertEqual(len(C.validate_plan(plan_skip.document, cfg_skip)), 25531)

        # missing_only + controlled exclusion file -> all 25,531 skipped.
        res_miss_excl = PLAN.plan_incremental(
            MIXED85_DB, catalog, batch_id="t2-miss-excl", cohort="update",
            update_html_policy="missing_only", exclude_html_appids=EXCLUDE_CONFIG)
        self.assertEqual(res_miss_excl.counts["update"], 25531)
        self.assertEqual(
            sum(1 for it in res_miss_excl.update if it["target_stages"] == SKIP_TARGETS),
            25531)

        # missing_only WITHOUT exclusion file -> 25,528 skipped; only 12140/234080/830640 remain.
        res_miss_noexcl = PLAN.plan_incremental(
            MIXED85_DB, catalog, batch_id="t2-miss-noexcl", cohort="update",
            update_html_policy="missing_only")
        self.assertEqual(res_miss_noexcl.counts["update"], 25531)
        miss_skipped = [it for it in res_miss_noexcl.update if it["target_stages"] is not None]
        miss_kept = [it["appid"] for it in res_miss_noexcl.update if it["target_stages"] is None]
        self.assertEqual(len(miss_skipped), 25528)
        self.assertEqual(miss_kept, [12140, 234080, 830640])

        # plan_retry_gap default (refresh_auth_ok=False): zero drift vs pre-edit SHA-256.
        rg_default = PLAN.plan_retry_gap(MIXED85_DB, wave="t1", date_str="20270102")
        self.assertEqual([a for p in rg_default for a in p.appids], [12140, 234080])
        self.assertEqual([p.sha256 for p in rg_default], [BASELINE_DB85_RETRY_SHA])
        self.assertNotIn("refresh_auth_ok", rg_default[0].document["filter"])

        # plan_retry_gap default + exclude file -> 0 selected.
        rg_excl = PLAN.plan_retry_gap(
            MIXED85_DB, exclude_appids=EXCLUDE_CONFIG, wave="t1", date_str="20270102")
        self.assertEqual(rg_excl, [])

        # plan_retry_gap with refresh_auth_ok=True + exclude file -> exactly 2,287.
        rg_refresh = PLAN.plan_retry_gap(
            MIXED85_DB, exclude_appids=EXCLUDE_CONFIG, wave="t7ref",
            date_str="20270102", refresh_auth_ok=True)
        refresh_ids = [a for p in rg_refresh for a in p.appids]
        self.assertEqual(len(refresh_ids), 2287)
        excl_set = set(PLAN.load_appid_file(EXCLUDE_CONFIG))
        self.assertFalse(set(refresh_ids) & excl_set)
        self.assertTrue(rg_refresh[0].document["filter"]["refresh_auth_ok"])
        self.assertTrue(all(it["target_stages"] == ["html"] for it in rg_refresh[0].items))

        # No -wal / -shm / -journal or any sidecar created in mixed_series dir.
        dir_after = sorted(p.name for p in MIXED85_DB.parent.iterdir())
        self.assertEqual(dir_after, dir_before)
        self.assertFalse(any(name.endswith(("-wal", "-shm", "-journal")) for name in dir_after))

    # ------------------------------------------------------------------
    # T3: Ledger 4/5-stage dispatch, review/all short-circuit, seal & metrics
    # ------------------------------------------------------------------
    def test_T3_ledger_4_and_5_stage_dispatch_and_short_circuit(self):
        # Build a synthetic incremental plan with 4 update items:
        # 5001 normal 5-stage; 5002 skip-HTML 4-stage;
        # 5003 normal 5-stage review/all fails; 5004 skip-HTML 4-stage review/all fails.
        items = [
            dict(ordinal=1, appid=5001, cohort="update", force_full=1, target_stages=None),
            dict(ordinal=2, appid=5002, cohort="update", force_full=1,
                 target_stages=list(SKIP_TARGETS)),
            dict(ordinal=3, appid=5003, cohort="update", force_full=1, target_stages=None),
            dict(ordinal=4, appid=5004, cohort="update", force_full=1,
                 target_stages=list(SKIP_TARGETS)),
        ]
        doc = dict(
            schema=PLAN.PLAN_SCHEMA, kind="incremental", batch_id="s7-t3-upd-001",
            mode="incremental",
            counts={"update": 4, "rescan": 0, "new": 0},
            items=items,
        )
        plan_bytes = P.packed(doc)
        plan_path = self.root / "s7-t3-upd-001.json"
        plan_path.write_bytes(plan_bytes)
        cfg = self.make_config(
            "incremental", batch_id="s7-t3-upd-001",
            plan_path=str(plan_path), plan_sha256=P.digest(plan_bytes),
            concurrency=2, max_calls=50)

        folder, _marker = C.begin_batch(cfg, require_plan=True)
        # Initial jobs must be only review/all for all 4 items (preserving short-circuit).
        db = L.connect(folder, readonly=True)
        try:
            init_samples = [tuple(r) for r in db.execute(
                "SELECT cohort,ordinal,appid,force_full,target_stages FROM sample ORDER BY ordinal")]
            init_jobs = [tuple(r) for r in db.execute(
                "SELECT appid,stage,arg,state FROM jobs ORDER BY appid")]
        finally:
            db.close()
        canon4 = P.packed(SKIP_TARGETS).decode("utf-8")
        self.assertEqual(init_samples, [
            ("update", 1, 5001, 1, None),
            ("update", 2, 5002, 1, canon4),
            ("update", 3, 5003, 1, None),
            ("update", 4, 5004, 1, canon4),
        ])
        self.assertEqual(init_jobs, [
            (5001, "review", "all", "queued"),
            (5002, "review", "all", "queued"),
            (5003, "review", "all", "queued"),
            (5004, "review", "all", "queued"),
        ])

        # Also verify add_sample matches ingest_plan bookkeeping for 4-stage update.
        ref_folder = self.root / "s7-t3-add-sample-ref"
        L.create(ref_folder, 1796000000.0, 0.0, config=cfg)
        rdb = L.connect(ref_folder)
        try:
            with rdb:
                L.add_sample(rdb, "update", [5001])
                L.add_sample(rdb, "update", [5002], target_stages=SKIP_TARGETS)
            ref_rows = [tuple(r) for r in rdb.execute(
                "SELECT cohort,ordinal,appid,force_full,target_stages FROM sample ORDER BY ordinal")]
            self.assertEqual(ref_rows, [
                ("update", 1, 5001, 1, None),
                ("update", 2, 5002, 1, canon4),
            ])
        finally:
            rdb.close()

        calls = []

        def fake_transport(job, tls, control):
            calls.append((job["appid"], job["stage"], job["arg"]))
            if job["appid"] in (5003, 5004) and job["stage"] == "review" and job["arg"] == "all":
                return 404, None, None
            if job["stage"] == "review":
                # Below 100 reviews -> update force_full still expands all 3 langs + detail!
                return 200, None, review_wire(50)
            if job["stage"] == "detail":
                return 200, None, detail_wire(job["appid"])
            if job["stage"] == "html":
                return 200, None, html_wire(job["appid"])
            raise AssertionError(job)

        rc = C.run_batch(folder, cfg, transport=fake_transport, hard_timer=False, verbose=False)
        self.assertEqual(rc, 0)

        by_app = {}
        for appid, stage, arg in calls:
            by_app.setdefault(appid, set()).add((stage, arg))
        self.assertEqual(by_app[5001], {
            ("review", "all"), ("review", "english"), ("review", "schinese"),
            ("detail", "english"), ("html", "english"),
        })
        self.assertEqual(by_app[5002], {
            ("review", "all"), ("review", "english"), ("review", "schinese"),
            ("detail", "english"),
        })
        self.assertNotIn(("html", "english"), by_app[5002])
        self.assertEqual(by_app[5003], {("review", "all")})
        self.assertEqual(by_app[5004], {("review", "all")})
        self.assertEqual(len(calls), 5 + 4 + 1 + 1)

        # seal-shard and metrics-shard both exit 0.
        archive_path = self.root / "sealed-t3" / "s7-t3-upd-001.zip"
        index_path = self.root / "sealed-t3" / "s7-t3-upd-001.shards.jsonl"
        sc, sout = run_verify_main(
            "seal-shard", "--ledger", str(folder), "--target", str(archive_path),
            "--index", str(index_path))
        self.assertEqual(sc, 0, sout)
        seal_info = json.loads(sout)
        self.assertEqual((seal_info["attempts"], seal_info["samples"]), (11, 4))

        mc, mout = run_verify_main(
            "metrics-shard", "--archive", str(archive_path),
            "--archive-sha", seal_info["sha256"])
        self.assertEqual(mc, 0, mout)
        metrics_info = json.loads(mout)
        self.assertEqual(metrics_info["concurrency"]["html_attempts"], 1)
        self.assertEqual(metrics_info["concurrency"]["executed_jobs"], 11)

        # Pure 4-stage shard (0 html requests): metrics-shard safely returns html_302_ratio=None.
        doc_zero = dict(
            schema=PLAN.PLAN_SCHEMA, kind="incremental", batch_id="s7-t3-zero-html",
            mode="incremental",
            counts={"update": 1, "rescan": 0, "new": 0},
            items=[dict(ordinal=1, appid=5002, cohort="update", force_full=1,
                        target_stages=list(SKIP_TARGETS))],
        )
        p_zero = self.root / "s7-t3-zero-html.json"
        b_zero = P.packed(doc_zero)
        p_zero.write_bytes(b_zero)
        cfg_zero = self.make_config(
            "incremental", batch_id="s7-t3-zero-html",
            plan_path=str(p_zero), plan_sha256=P.digest(b_zero), max_calls=20)
        f_zero, _ = C.begin_batch(cfg_zero, require_plan=True)
        self.assertEqual(C.run_batch(f_zero, cfg_zero, transport=fake_transport,
                                     hard_timer=False, verbose=False), 0)
        a_zero = self.root / "sealed-t3" / "s7-t3-zero-html.zip"
        sc0, sout0 = run_verify_main(
            "seal-shard", "--ledger", str(f_zero), "--target", str(a_zero))
        self.assertEqual(sc0, 0, sout0)
        mc0, mout0 = run_verify_main(
            "metrics-shard", "--archive", str(a_zero),
            "--archive-sha", json.loads(sout0)["sha256"])
        self.assertEqual(mc0, 0, mout0)
        m0 = json.loads(mout0)
        self.assertEqual(m0["concurrency"]["html_attempts"], 0)
        self.assertIsNone(m0["concurrency"]["html_302_ratio"])

    # ------------------------------------------------------------------
    # T4: Negative guards in collect.validate_plan, ledger, package.verify_bundle
    # ------------------------------------------------------------------
    def test_T4_negative_guards_plan_and_package(self):
        base_doc = dict(
            schema=PLAN.PLAN_SCHEMA, kind="incremental", batch_id="s7-t4-bad",
            mode="incremental", counts={"update": 1, "rescan": 1, "new": 0},
            items=[
                dict(ordinal=1, appid=6001, cohort="update", force_full=1,
                     target_stages=list(SKIP_TARGETS)),
                dict(ordinal=1, appid=6002, cohort="rescan", force_full=0,
                     target_stages=None),
            ],
        )
        cfg = self.make_config("incremental", batch_id="s7-t4-bad")
        self.assertEqual(len(C.validate_plan(base_doc, cfg)), 2)

        for bad_targets in (
            ["html"],
            ["review:all"],
            [],
            ["review:all", "review:english", "review:schinese", "detail", "html"],
            ["detail", "review:all", "review:english", "review:schinese"],
            "detail",
        ):
            doc = json.loads(json.dumps(base_doc))
            doc["items"][0]["target_stages"] = bad_targets
            self.assertInvalid("PLAN_TARGET_STAGES", C.validate_plan, doc, cfg)

        # update with force_full=0 rejected.
        doc_ff0 = json.loads(json.dumps(base_doc))
        doc_ff0["items"][0]["force_full"] = 0
        self.assertInvalid("PLAN_FORCE_FULL", C.validate_plan, doc_ff0, cfg)

        # rescan with 4-stage target_stages rejected.
        doc_res = json.loads(json.dumps(base_doc))
        doc_res["items"][1]["target_stages"] = list(SKIP_TARGETS)
        self.assertInvalid("PLAN_TARGET_STAGES", C.validate_plan, doc_res, cfg)

        # verify.py plan --plan rejects bad update target_stages with exit 2.
        bad_plan_file = self.root / "bad-t4-plan.json"
        doc_bad_cli = json.loads(json.dumps(base_doc))
        doc_bad_cli["items"][0]["target_stages"] = ["html"]
        bad_plan_file.write_bytes(P.packed(doc_bad_cli))
        code, out = run_verify_main("plan", "--plan", str(bad_plan_file))
        self.assertEqual((code, out), (2, "STOP PLAN_TARGET_STAGES"))

        # ledger.add_sample rejects bad update target_stages & non-update target_stages.
        led = self.root / "s7-t4-ledger"
        L.create(led, 1796000000.0, 0.0, config=cfg)
        db = L.connect(led)
        try:
            self.assertInvalid("TARGET_STAGES", L.add_sample, db, "update", [6001],
                               target_stages=["html"])
            self.assertInvalid("TARGET_STAGES", L.add_sample, db, "update", [6001],
                               target_stages=["review:all"])
            self.assertInvalid("TARGET_STAGES", L.add_sample, db, "rescan", [6002],
                               target_stages=SKIP_TARGETS)
        finally:
            db.close()

        # Build a valid 4-stage update sealed archive, then tamper it in three ways.
        good_doc = dict(
            schema=PLAN.PLAN_SCHEMA, kind="incremental", batch_id="s7-t4-seal",
            mode="incremental", counts={"update": 1, "rescan": 0, "new": 0},
            items=[dict(ordinal=1, appid=6001, cohort="update", force_full=1,
                        target_stages=list(SKIP_TARGETS))],
        )
        p_good = self.root / "s7-t4-seal.json"
        b_good = P.packed(good_doc)
        p_good.write_bytes(b_good)
        cfg_good = self.make_config(
            "incremental", batch_id="s7-t4-seal",
            plan_path=str(p_good), plan_sha256=P.digest(b_good), max_calls=20)
        start_ts = _epoch("2026-12-10T00:00:00Z")
        f_good, _ = C.begin_batch(cfg_good, now=start_ts, mono=0.0, require_plan=True)

        def ok_resp(job):
            if job["stage"] == "review":
                return dict(status=200, wire=review_wire(250))
            if job["stage"] == "detail":
                return dict(status=200, wire=detail_wire(job["appid"]))
            raise AssertionError(job)

        outcome, _ = _simulate_batch(f_good, cfg_good, ok_resp, start_epoch=start_ts)
        self.assertEqual(outcome, "DONE")
        good_zip = self.root / "s7-t4-good.zip"
        reader = PACK.seal_shard(f_good, good_zip, script_commit=COMMIT)
        reader.close()

        # Tamper A: change sample.jsonl target_stages to ["html"] -> PLAN_MISMATCH.
        def tamper_sample_only(raw, manifest):
            rows = [P.parse_json(ln) for ln in raw["index/sample.jsonl"].splitlines()]
            rows[0]["target_stages"] = P.packed(["html"]).decode("utf-8")
            raw["index/sample.jsonl"] = b"".join(P.packed(r) + b"\n" for r in rows)

        t_zip_a = self.root / "s7-t4-tamper-a.zip"
        sha_a = _rewrite_zip_members(good_zip, t_zip_a, tamper_sample_only)
        self.assertInvalid("PLAN_MISMATCH", PACK.verify_bundle, t_zip_a, sha_a)

        # Tamper B: tamper BOTH plan.json (with matching config/manifest hashes) AND sample.jsonl
        # to ["review:all"] -> collect.validate_plan inside verify_bundle rejects PLAN_TARGET_STAGES.
        def tamper_plan_and_sample(raw, manifest):
            pdoc = P.parse_json(raw["plan.json"])
            pdoc["items"][0]["target_stages"] = ["review:all"]
            new_pbytes = P.packed(pdoc)
            new_psha = P.digest(new_pbytes)
            raw["plan.json"] = new_pbytes
            manifest["plan_sha256"] = new_psha
            crows = [P.parse_json(ln) for ln in raw["index/control.jsonl"].splitlines()]
            cdict = json.loads(crows[0]["config_json"])
            cdict["plan_sha256"] = new_psha
            new_cfg = BATCH.BatchConfig.from_dict(cdict)
            crows[0]["config_json"] = new_cfg.config_json
            crows[0]["config_sha256"] = new_cfg.config_sha256
            manifest["config_sha256"] = new_cfg.config_sha256
            raw["index/control.jsonl"] = P.packed(crows[0]) + b"\n"
            srows = [P.parse_json(ln) for ln in raw["index/sample.jsonl"].splitlines()]
            srows[0]["target_stages"] = P.packed(["review:all"]).decode("utf-8")
            raw["index/sample.jsonl"] = b"".join(P.packed(r) + b"\n" for r in srows)

        t_zip_b = self.root / "s7-t4-tamper-b.zip"
        sha_b = _rewrite_zip_members(good_zip, t_zip_b, tamper_plan_and_sample)
        self.assertInvalid("PLAN_TARGET_STAGES", PACK.verify_bundle, t_zip_b, sha_b)
        mc_b, mout_b = run_verify_main("metrics-shard", "--archive", str(t_zip_b),
                                       "--archive-sha", sha_b)
        self.assertEqual((mc_b, mout_b), (2, "STOP PLAN_TARGET_STAGES"))

        # Tamper C: non-plan-schema stub plan + bad sample.jsonl target_stages -> COHORT.
        def tamper_stub_cohort(raw, manifest):
            stub = P.packed({"stub": True})
            stub_sha = P.digest(stub)
            raw["plan.json"] = stub
            manifest["plan_sha256"] = stub_sha
            crows = [P.parse_json(ln) for ln in raw["index/control.jsonl"].splitlines()]
            cdict = json.loads(crows[0]["config_json"])
            cdict["plan_sha256"] = stub_sha
            new_cfg = BATCH.BatchConfig.from_dict(cdict)
            crows[0]["config_json"] = new_cfg.config_json
            crows[0]["config_sha256"] = new_cfg.config_sha256
            manifest["config_sha256"] = new_cfg.config_sha256
            raw["index/control.jsonl"] = P.packed(crows[0]) + b"\n"
            srows = [P.parse_json(ln) for ln in raw["index/sample.jsonl"].splitlines()]
            srows[0]["target_stages"] = P.packed(["html"]).decode("utf-8")
            raw["index/sample.jsonl"] = b"".join(P.packed(r) + b"\n" for r in srows)

        t_zip_c = self.root / "s7-t4-tamper-c.zip"
        sha_c = _rewrite_zip_members(good_zip, t_zip_c, tamper_stub_cohort)
        self.assertInvalid("COHORT", PACK.verify_bundle, t_zip_c, sha_c)

        # Tamper D: inject an extra queued html job into a 4-stage update archive (update
        # control.pending + status so earlier checks pass and _expected_tasks catches it) ->
        # MISSING_OR_EXTRA_JOB.
        def tamper_extra_html_job(raw, manifest):
            jrows = [P.parse_json(ln) for ln in raw["index/jobs.jsonl"].splitlines()]
            jrows.append(dict(id=len(jrows) + 1, cohort="update", appid=6001,
                              stage="html", arg="english", state="queued",
                              due=0.0, result=None))
            raw["index/jobs.jsonl"] = b"".join(P.packed(r) + b"\n" for r in jrows)
            crows = [P.parse_json(ln) for ln in raw["index/control.jsonl"].splitlines()]
            crows[0]["status"] = "TIME"
            crows[0]["pending"] = 1
            raw["index/control.jsonl"] = P.packed(crows[0]) + b"\n"
            wrows = [P.parse_json(ln) for ln in raw["index/workers.jsonl"].splitlines()]
            wrows[-1]["outcome"] = "TIME"
            raw["index/workers.jsonl"] = b"".join(P.packed(r) + b"\n" for r in wrows)

        t_zip_d = self.root / "s7-t4-tamper-d.zip"
        sha_d = _rewrite_zip_members(good_zip, t_zip_d, tamper_extra_html_job)
        self.assertInvalid("MISSING_OR_EXTRA_JOB", PACK.verify_bundle, t_zip_d, sha_d)
        mc_d, mout_d = run_verify_main("metrics-shard", "--archive", str(t_zip_d),
                                       "--archive-sha", sha_d)
        self.assertEqual((mc_d, mout_d), (2, "STOP MISSING_OR_EXTRA_JOB"))

    # ------------------------------------------------------------------
    # T5 + T6 + T7: 3-batch series (anon + b0.2 auth + skip_auth update),
    # state preservation, historical penetration, audit & byte-identical rebuild
    # ------------------------------------------------------------------
    def test_T5_T6_T7_three_batch_series_preserve_penetrate_audit_rebuild(self):
        # Batch 1 (rv-s1-b0.1, shard): 7001/7002 HTTP_302; 7003/7004 anon OK.
        p1 = PLAN.plan_full_shards([7001, 7002, 7003, 7004], 10, batch_prefix="s7b1")[0]
        p1_path = self.root / "plans" / f"{p1.batch_id}.json"
        p1.write(p1_path)
        cfg1 = self.make_config(
            "shard", batch_id=p1.batch_id, plan_path=str(p1_path),
            plan_sha256=p1.sha256, max_calls=50)
        t1_start = _epoch("2026-12-01T00:00:00Z")
        f1, _ = C.begin_batch(cfg1, now=t1_start, mono=0.0, require_plan=True)

        def resp_b1(job):
            appid, stage = job["appid"], job["stage"]
            if stage == "review":
                return dict(status=200, wire=review_wire(300, 270))
            if stage == "detail":
                return dict(status=200, wire=detail_wire(
                    appid, name=f"Game {appid} v1",
                    short_desc=f"Short v1 {appid}", about=f"<p>About v1 {appid}</p>",
                    detailed=f"Detail v1 {appid}"))
            if stage == "html":
                if appid in (7001, 7002):
                    return dict(status=302, wire=None)
                if appid == 7003:
                    return dict(status=200, wire=html_wire(appid, ("AnonOld", "Classic")))
                return dict(status=200, wire=html_wire(appid, ("KeepMe",)))
            raise AssertionError(job)

        out1, t1_end = _simulate_batch(f1, cfg1, resp_b1, start_epoch=t1_start)
        self.assertEqual(out1, "DONE")
        z1 = self.root / "archives" / f"{p1.batch_id}.zip"
        r1 = PACK.seal_shard(f1, z1, script_commit=COMMIT)
        r1.close()

        # Build series after Batch 1 so plan_retry_gap can read real DB.
        s1_dir = self.root / "series-after-b1"
        E.build_series([PACK.verify_bundle(z1, r1.sha256)], s1_dir, COMMIT)
        db1_path = s1_dir / E.DB

        # Batch 2 (rv-s1-b0.2, retry_gap): plan_retry_gap picks [7001, 7002].
        p2_list = PLAN.plan_retry_gap(db1_path, wave="s7", date_str="20261202")
        self.assertEqual(len(p2_list), 1)
        p2 = p2_list[0]
        self.assertEqual(p2.appids, [7001, 7002])
        p2_path = self.root / "plans" / f"{p2.batch_id}.json"
        p2.write(p2_path)
        cfg2 = self.make_config(
            "retry_gap", batch_id=p2.batch_id, protocol=PROTOCOL_AUTH,
            plan_path=str(p2_path), plan_sha256=p2.sha256,
            store_min_gap_s=2.6, review_min_gap_s=2.6, max_calls=10)
        t2_start = t1_end + 60.0
        f2, _ = C.begin_batch(cfg2, now=t2_start, mono=0.0, require_plan=True)

        def resp_b2(job):
            appid = job["appid"]
            if appid == 7001:
                return dict(status=200, headers={"content-encoding": "identity"},
                            body=html_wire(appid, ("AuthRecovered", "Mature")))
            if appid == 7002:
                return dict(status=200, headers={"content-encoding": "identity"},
                            body=site_error_html())
            raise AssertionError(job)

        out2, t2_end = _simulate_batch(
            f2, cfg2, resp_b2, start_epoch=t2_start,
            auth_creds={"steamLoginSecure": "synthetic_token_0123456789"})
        self.assertEqual(out2, "DONE")
        z2 = self.root / "archives" / f"{p2.batch_id}.zip"
        r2 = PACK.seal_shard(f2, z2, script_commit=COMMIT)
        r2.close()

        # Build intermediate series (Batch 1 + Batch 2).
        s2_dir = self.root / "series-after-b2"
        E.build_series([PACK.verify_bundle(z1, r1.sha256),
                        PACK.verify_bundle(z2, r2.sha256)], s2_dir, COMMIT)
        db2_path = s2_dir / E.DB
        # Record Batch 2's tags_verified_at for 7001.
        c2 = E.open_ro(db2_path)
        try:
            b2_tags_verified_7001 = c2.execute(
                "SELECT tags_verified_at FROM games WHERE appid=7001").fetchone()[0]
            self.assertIsNotNone(b2_tags_verified_7001)
        finally:
            c2.close()

        # Plan Batch 3 using update_html_policy="skip_auth".
        inc3 = PLAN.plan_incremental(
            db2_path, [7001, 7002, 7003, 7004], batch_id="s7b3",
            cohort="update", update_html_policy="skip_auth")
        self.assertEqual(len(inc3.shards), 1)
        p3 = inc3.shards[0]
        targets_by_id = {it["appid"]: it["target_stages"] for it in p3.items}
        self.assertEqual(targets_by_id, {
            7001: SKIP_TARGETS,
            7002: SKIP_TARGETS,
            7003: None,
            7004: None,
        })
        p3_path = self.root / "plans" / f"{p3.batch_id}.json"
        p3.write(p3_path)
        cfg3 = self.make_config(
            "incremental", batch_id=p3.batch_id, plan_path=str(p3_path),
            plan_sha256=p3.sha256, max_calls=50)
        t3_start = t2_end + 60.0
        f3, _ = C.begin_batch(cfg3, now=t3_start, mono=0.0, require_plan=True)

        b3_calls = []

        def resp_b3(job):
            appid, stage = job["appid"], job["stage"]
            b3_calls.append((appid, stage, job["arg"]))
            if stage == "review":
                return dict(status=200, wire=review_wire(450, 400))
            if stage == "detail":
                return dict(status=200, wire=detail_wire(
                    appid, name=f"Game {appid} v3",
                    short_desc=f"Short v3 {appid}", about=f"<p>About v3 {appid}</p>",
                    detailed=f"Detail v3 {appid}"))
            if stage == "html":
                if appid == 7003:
                    return dict(status=302, wire=None)
                if appid == 7004:
                    return dict(status=200, wire=html_wire(appid, ("KeepMe", "Fresh")))
                raise AssertionError(f"HTML must not be requested for {appid}")
            raise AssertionError(job)

        out3, _ = _simulate_batch(f3, cfg3, resp_b3, start_epoch=t3_start)
        self.assertEqual(out3, "DONE")
        html_called_b3 = {a for a, st, _ in b3_calls if st == "html"}
        self.assertEqual(html_called_b3, {7003, 7004})
        z3 = self.root / "archives" / f"{p3.batch_id}.zip"
        r3 = PACK.seal_shard(f3, z3, script_commit=COMMIT)
        r3.close()

        # T7: verify.py build-series -> audit-series -> rebuild-series all exit 0.
        archive_list = self.root / "series-b3-archives.txt"
        archive_list.write_text("\n".join([str(z1), str(z2), str(z3)]) + "\n",
                                encoding="utf-8")
        s3_dir = self.root / "series-after-b3"

        bc, bout = run_verify_main(
            "build-series", "--archive-list", str(archive_list),
            "--target", str(s3_dir))
        self.assertEqual(bc, 0, bout)
        build_res = json.loads(bout)
        manifest_sha = build_res["manifest_sha256"]

        ac, aout = run_verify_main(
            "audit-series", "--archive-list", str(archive_list),
            "--target", str(s3_dir), "--manifest-sha", manifest_sha)
        self.assertEqual(ac, 0, aout)
        audit_res = json.loads(aout)
        self.assertEqual(len(audit_res["records"]), 17)

        rc_rb, rbout = run_verify_main(
            "rebuild-series", "--archive-list", str(archive_list),
            "--target", str(s3_dir), "--manifest-sha", manifest_sha)
        self.assertEqual(rc_rb, 0, rbout)
        rb_res = json.loads(rbout)
        self.assertTrue(rb_res["rebuilt"]["byte_identical"])
        self.assertEqual(rb_res["rebuilt"]["logical_tables"], 17)

        # Verify 17 CSV files and headers match 2-batch series headers identically.
        csv_s2 = sorted(p.name for p in (s2_dir / "csv").glob("*.csv"))
        csv_s3 = sorted(p.name for p in (s3_dir / "csv").glob("*.csv"))
        self.assertEqual(len(csv_s3), 17)
        self.assertEqual(csv_s3, csv_s2)
        for fname in csv_s3:
            h2 = (s2_dir / "csv" / fname).read_text(encoding="utf-8-sig").splitlines()[0]
            h3 = (s3_dir / "csv" / fname).read_text(encoding="utf-8-sig").splitlines()[0]
            self.assertEqual(h3, h2, fname)

        # T5 semantic assertions on the 3-batch SQLite DB.
        db3_path = s3_dir / E.DB
        db3 = E.open_ro(db3_path)
        try:
            # 7001 (auth-recovered): reviews/details/texts updated to b3; html OK;
            # tags & FTS intact; tags_verified_at preserved from b2; 0 gaps.
            self.assertEqual(
                db3.execute("SELECT total,batch_id FROM reviews WHERE appid=7001 AND language='all'"
                            ).fetchone()[:], (450, p3.batch_id))
            self.assertEqual(
                db3.execute("SELECT name,batch_id FROM details WHERE appid=7001").fetchone()[:],
                ("Game 7001 v3", p3.batch_id))
            self.assertEqual(
                {r[0] for r in db3.execute("SELECT batch_id FROM texts WHERE appid=7001")},
                {p3.batch_id})
            g7001 = db3.execute(
                "SELECT html_status,tags_verified_at FROM games WHERE appid=7001").fetchone()
            self.assertEqual(g7001["html_status"], "OK")
            self.assertEqual(g7001["tags_verified_at"], b2_tags_verified_7001)
            tags_7001 = [r[0] for r in db3.execute(
                "SELECT tag FROM tags WHERE appid=7001 AND active=1 ORDER BY tag_rank")]
            self.assertEqual(tags_7001, ["AuthRecovered", "Mature"])
            fts_hits = [r[0] for r in db3.execute(
                "SELECT appid FROM game_fts WHERE game_fts MATCH 'AuthRecovered'")]
            self.assertEqual(fts_hits, [7001])
            self.assertEqual(
                db3.execute("SELECT count(*) FROM gaps WHERE appid=7001").fetchone()[0], 0)

            # 7002 (SITE_ERROR): reviews/details updated to b3; stage_status & gaps still SITE_ERROR.
            self.assertEqual(
                db3.execute("SELECT total,batch_id FROM reviews WHERE appid=7002 AND language='all'"
                            ).fetchone()[:], (450, p3.batch_id))
            self.assertEqual(
                db3.execute("SELECT name,batch_id FROM details WHERE appid=7002").fetchone()[:],
                ("Game 7002 v3", p3.batch_id))
            ss_7002 = db3.execute(
                "SELECT status,failure FROM stage_status "
                "WHERE appid=7002 AND stage='html' AND arg='english'").fetchone()
            self.assertEqual((ss_7002["status"], ss_7002["failure"]), ("RETRY", "SITE_ERROR"))
            gap_7002 = db3.execute(
                "SELECT status,failure FROM gaps "
                "WHERE appid=7002 AND stage='html' AND arg='english'").fetchone()
            self.assertEqual((gap_7002["status"], gap_7002["failure"]), ("RETRY", "SITE_ERROR"))

            # 7003 (anon OK newly returning 302 in b3): RETRY HTTP_302 in gaps.
            gap_7003 = db3.execute(
                "SELECT status,failure FROM gaps "
                "WHERE appid=7003 AND stage='html' AND arg='english'").fetchone()
            self.assertEqual((gap_7003["status"], gap_7003["failure"]), ("RETRY", "HTTP_302"))
            # 7004 (anon OK refreshed in b3): tags updated.
            tags_7004 = [r[0] for r in db3.execute(
                "SELECT tag FROM tags WHERE appid=7004 AND active=1 ORDER BY tag_rank")]
            self.assertEqual(tags_7004, ["KeepMe", "Fresh"])
        finally:
            db3.close()

        # plan_retry_gap on DB3 selects only [7003] (not 7001 OK, not 7002 SITE_ERROR).
        rg3 = PLAN.plan_retry_gap(db3_path, wave="s7", date_str="20261205")
        self.assertEqual([a for p in rg3 for a in p.appids], [7003])

        # Opt-in refresh_auth_ok=True adds 7001 (auth OK), still excludes 7002 (SITE_ERROR).
        rg3_ref = PLAN.plan_retry_gap(
            db3_path, wave="s7", date_str="20261205", refresh_auth_ok=True)
        self.assertEqual([a for p in rg3_ref for a in p.appids], [7001, 7003])
        rg3_ref_only = PLAN.plan_retry_gap(
            db3_path, failures=(), include_not_started=False,
            wave="s7", date_str="20261205", refresh_auth_ok=True)
        self.assertEqual([a for p in rg3_ref_only for a in p.appids], [7001])

        # T6: Historical penetration exclusion (overwrite 7002 stage_status.failure back to HTTP_302).
        tampered_db = self.root / "t6-penetration.sqlite"
        shutil.copy2(db3_path, tampered_db)
        tconn = sqlite3.connect(tampered_db)
        try:
            with tconn:
                tconn.execute(
                    "UPDATE stage_status SET failure='HTTP_302', status='RETRY' "
                    "WHERE appid=7002 AND stage='html' AND arg='english'")
        finally:
            tconn.close()

        # 7002 now shows HTTP_302 in gaps, yet plan_retry_gap MUST select 0 for appids=[7002].
        rg_t6 = PLAN.plan_retry_gap(
            tampered_db, appids=[7002], wave="t6", date_str="20261206")
        self.assertEqual(rg_t6, [])
        # Even across whole DB, 7002 stays excluded while 7003 is still picked.
        rg_t6_all = PLAN.plan_retry_gap(tampered_db, wave="t6", date_str="20261206")
        self.assertEqual([a for p in rg_t6_all for a in p.appids], [7003])
        # Even with refresh_auth_ok=True, 7002 stays excluded.
        rg_t6_ref = PLAN.plan_retry_gap(
            tampered_db, appids=[7002], wave="t6", date_str="20261206",
            refresh_auth_ok=True)
        self.assertEqual(rg_t6_ref, [])
        # And plan_incremental(skip_auth) STILL assigns 4-stage targets to 7002!
        inc_t6 = PLAN.plan_incremental(
            tampered_db, [7001, 7002, 7003, 7004], cohort="update",
            update_html_policy="skip_auth")
        t6_targets = {it["appid"]: it["target_stages"] for it in inc_t6.update}
        self.assertEqual(t6_targets[7002], SKIP_TARGETS)
        self.assertEqual(t6_targets[7001], SKIP_TARGETS)
        self.assertIsNone(t6_targets[7003])
        self.assertIsNone(t6_targets[7004])

    # ------------------------------------------------------------------
    # CLI passthrough and argument conflict guards in verify.py
    # ------------------------------------------------------------------
    def test_verify_cli_stage7_flags_and_conflicts(self):
        # Build a minimal rv-steam-local-3 DB with auth-OK, anon-OK, SITE_ERROR, HTTP_302.
        db_path = self.root / "cli-s7.sqlite"
        conn = sqlite3.connect(db_path)
        try:
            M.initialize(conn, schema=M.SCHEMA_V3)
            conn.execute(E.GAPS_SQL)
            with conn:
                conn.execute("INSERT INTO batches VALUES(?,?,?,?,?,?,?,?,?)", (
                    "b-anon", "Steam", M.SCHEMA_V3, PROTOCOL, COMMIT, "1" * 64,
                    "2026-12-01T00:00:00Z", "2026-12-01T01:00:00Z", "DONE"))
                conn.execute("INSERT INTO batches VALUES(?,?,?,?,?,?,?,?,?)", (
                    "b-auth", "Steam", M.SCHEMA_V3, PROTOCOL_AUTH, COMMIT, "2" * 64,
                    "2026-12-02T00:00:00Z", "2026-12-02T01:00:00Z", "DONE"))
                for aid in (8001, 8002, 8003, 8004):
                    conn.execute(
                        "INSERT INTO registry VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)", (
                            aid, f"G{aid}", 1, 1, 0, 0, "2026-12-01T00:00:00Z",
                            "2026-12-01T00:00:00Z", "b-anon", "shard", "all",
                            "eligible", "admitted", "update",
                            f"https://store.steampowered.com/app/{aid}/?l=english",
                            1, None, "b-anon"))
                    conn.execute(
                        "INSERT INTO admissions VALUES(?,?,?,?,?,?,?,?,?)", (
                            aid, "all", 250, 150, 10, "b-anon", "shard",
                            "2026-12-01T00:00:00Z", "{}"))
                # 8001: anon OK; 8002: auth OK; 8003: auth SITE_ERROR (tampered to HTTP_302);
                # 8004: anon HTTP_302 (manual exclude).
                conn.executemany(
                    "INSERT INTO stage_status VALUES(?,?,?,?,?,?,?,?,?,?,?)", [
                        (8001, "html", "english", "OK", None, "2026-12-01T00:05:00Z",
                         "b-anon", 1, "2026-12-01T00:05:00Z", "b-anon", 1),
                        (8002, "html", "english", "OK", None, "2026-12-02T00:05:00Z",
                         "b-auth", 1, "2026-12-02T00:05:00Z", "b-auth", 1),
                        (8003, "html", "english", "RETRY", "HTTP_302", "2026-12-02T00:06:00Z",
                         "b-anon", 2, None, None, None),
                        (8004, "html", "english", "RETRY", "HTTP_302", "2026-12-01T00:06:00Z",
                         "b-anon", 3, None, None, None),
                    ])
                conn.execute(
                    "INSERT INTO requests VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)", (
                        "b-auth", 2, "retry_gap", 8003, "html", "english", 1, 200,
                        "SITE_ERROR", "2026-12-02T00:05:30Z", 100, "a" * 64, None, None))
        finally:
            conn.close()

        cat_file = self.root / "cli-s7-cat.json"
        cat_file.write_text(json.dumps([8001, 8002, 8003, 8004]), encoding="utf-8")
        excl_file = self.root / "cli-s7-excl.json"
        excl_file.write_text(json.dumps({"appids": [8004]}), encoding="utf-8")

        # CLI incremental --update-html-policy skip-auth + --exclude-html-appids.
        out_skip = self.root / "cli-out-skip"
        code, out = run_verify_main(
            "plan", "--db", str(db_path), "--catalog", str(cat_file),
            "--batch-id", "cli7", "--cohort", "update",
            "--update-html-policy", "skip-auth",
            "--exclude-html-appids", str(excl_file),
            "--out-dir", str(out_skip))
        self.assertEqual(code, 0, out)
        payload = json.loads(out)
        self.assertEqual(payload["update_html_policy"], "skip_auth")
        self.assertEqual(payload["update_html_skipped"], 3)
        emitted = json.loads((out_skip / "cli7-update-001.json").read_text(encoding="utf-8"))
        self.assertEqual(
            {it["appid"]: it["target_stages"] for it in emitted["items"]},
            {8001: None, 8002: SKIP_TARGETS, 8003: SKIP_TARGETS, 8004: SKIP_TARGETS})

        # CLI incremental --update-html-policy missing-only (no exclude) -> 8001/8002/8003 skipped.
        out_miss = self.root / "cli-out-miss"
        code, out = run_verify_main(
            "plan", "--db", str(db_path), "--catalog", str(cat_file),
            "--batch-id", "cli7m", "--cohort", "update",
            "--update-html-policy", "missing-only",
            "--out-dir", str(out_miss))
        self.assertEqual(code, 0, out)
        payload_m = json.loads(out)
        self.assertEqual(payload_m["update_html_policy"], "missing_only")
        self.assertEqual(payload_m["update_html_skipped"], 3)

        # CLI retry-gap --refresh-auth-ok + --exclude-appids -> selects only 8002.
        out_ref = self.root / "cli-out-ref"
        code, out = run_verify_main(
            "plan", "--retry-gap", "--db", str(db_path),
            "--wave", "cli7", "--date", "20270102",
            "--exclude-appids", str(excl_file),
            "--refresh-auth-ok", "--out-dir", str(out_ref))
        self.assertEqual(code, 0, out)
        payload_r = json.loads(out)
        self.assertEqual(payload_r["appids"], [8002])

        # CLI conflict guards.
        for argv in (
            ("plan", "--retry-gap", "--db", str(db_path), "--date", "20270102",
             "--update-html-policy", "skip-auth"),
            ("plan", "--retry-gap", "--db", str(db_path), "--date", "20270102",
             "--exclude-html-appids", str(excl_file)),
            ("plan", "--db", str(db_path), "--catalog", str(cat_file),
             "--refresh-auth-ok"),
            ("plan", "--catalog", str(cat_file), "--shard-size", "2",
             "--update-html-policy", "skip-auth"),
            ("plan", "--catalog", str(cat_file), "--shard-size", "2",
             "--exclude-html-appids", str(excl_file)),
        ):
            with self.subTest(argv=argv):
                c_err, o_err = run_verify_main(*argv)
                self.assertEqual((c_err, o_err), (2, "STOP ARGS_CONFLICT"))

        # Python API validation.
        self.assertInvalid("UPDATE_HTML_POLICY", PLAN.plan_incremental,
                           db_path, [8001, 8002, 8003, 8004],
                           update_html_policy="skip-auth")
        self.assertInvalid("BOOL_PARAM", PLAN.plan_retry_gap,
                           db_path, wave="w1", date_str="20270102",
                           refresh_auth_ok=1)


if __name__ == "__main__":
    unittest.main()
