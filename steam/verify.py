"""Explicitly offline commands for the signed local benchmark and its sample."""
from __future__ import annotations

import argparse
import re
import sqlite3
import statistics
import subprocess
import sys
import time
import zipfile
from pathlib import Path

if __name__ == "__main__" and __package__ is None:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from steam import export as E
from steam import ledger as L
from steam import model as M
from steam import package as B
from steam import protocol as P
from steam import report as R

MODULES = ("__init__", "protocol", "ledger", "collect", "package", "model", "export",
           "report", "verify")


def revision():
    """Only the local committed source may be used to label a finished build."""
    def git(*args):
        return subprocess.run(["git", *args], cwd=L.BASE, check=True, capture_output=True,
                              text=True, encoding="utf-8").stdout.strip()
    paths = ["steam/" + name + ".py" for name in MODULES]
    git("ls-files", "--error-unmatch", "--", *paths)
    git("diff", "--quiet", "HEAD", "--", *paths)
    git("diff", "--quiet", B.SOURCE_COMMIT, "--", *paths[:4])
    version = git("rev-parse", "HEAD")
    P.require(re.fullmatch("[a-f0-9]{40}", version), "BLOCKED_VERSION")
    return version


def fts_check(db, bundle, repeat=50):
    """A technical check with neutral English words, not a downstream research query."""
    words = ("farm", "game", "world", "build", "play")
    timings, hits = [], []
    for i in range(repeat):
        word = words[i % len(words)]
        start = time.perf_counter()
        records = M.locate(db, word, limit=5)
        timings.append((time.perf_counter()-start)*1000)
        if i < len(words):
            for h in records:
                r = bundle.attempts[h["seq"]-1]
                text = P.details(bundle.body(r), h["appid"])[h["field"]]
                P.require(M.plain(text)[h["start"]:h["end"]] == h["matched"] and
                          h["matched"].lower() == word, "LOCATOR")
                hits.append(h)
    return dict(lookups=repeat, p50_ms=statistics.median(timings),
                p95_ms=R.pct(timings, .95), verified_positions=len(hits),
                example=next((h for h in hits if h["appid"] == 413150), hits[0] if hits else None))


def check(args):
    if args.command == "seal":
        revision()
        with L.exclusive(L.AREA):
            bundle = B.seal()
        return dict(archive=str(B.BUNDLE), sha256=bundle.sha256,
                    inventory=len(bundle.manifest["files"]),
                    ledger_sha256=bundle.manifest["ledger_sha256"],
                    attempts=len(bundle.attempts), samples=len(bundle.samples))
    bundle = B.load_pinned(args.archive_sha)
    if args.command == "metrics":
        return R.metrics(bundle)
    if args.command == "build":
        commit = revision()
        numbers = R.metrics(bundle)
        checksum = E.make_sample(bundle, commit, numbers)
        return dict(sample=str(E.OUTPUT), sha256=checksum, archive_sha256=bundle.sha256,
                    commit=commit)
    manifest = E.audit(E.OUTPUT, bundle, args.manifest_sha, metrics=R.metrics(bundle))
    db = E.open_ro(E.OUTPUT / E.DB)
    try:
        if args.command == "find":
            return M.locate(db, args.term, args.limit)
        search = fts_check(db, bundle)
    finally:
        db.close()
    result = dict(archive_sha256=bundle.sha256, manifest_sha256=B.file_sha(E.OUTPUT / E.MANIFEST),
                  code=manifest["build_commit"], records=manifest["records"],
                  fts=search, sqlite_sha256=B.file_sha(E.OUTPUT / E.DB))
    if args.command == "rebuild":
        timed = time.perf_counter()
        result["rebuilt"] = E.rebuild(E.OUTPUT, bundle, manifest)
        result["rebuild_seconds"] = time.perf_counter() - timed
    return result


def main():
    ap = argparse.ArgumentParser(description="Steam S1 offline evidence and sample checks")
    ap.add_argument("command", choices=("seal", "metrics", "build", "audit", "rebuild", "find"))
    ap.add_argument("--archive-sha", help="Pinned SHA-256 of the evidence ZIP from the receipt")
    ap.add_argument("--manifest-sha", help="Pinned SHA-256 of the sample manifest")
    ap.add_argument("--term", default="farm", help="A literal English word or phrase")
    ap.add_argument("--limit", type=int, default=5)
    args = ap.parse_args()
    try:
        print(P.packed(check(args)).decode())
    except (P.Invalid, KeyError, sqlite3.Error, ValueError, TypeError, OSError,
            zipfile.BadZipFile, subprocess.SubprocessError) as exc:
        reason = exc.args[0] if isinstance(exc, P.Invalid) else type(exc).__name__
        print("STOP", reason)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
