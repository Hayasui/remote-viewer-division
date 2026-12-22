"""Local sample model. Only typed observations enter. No HTTP, keys or live updates."""
from __future__ import annotations

import re
import sqlite3
from collections import defaultdict
from dataclasses import asdict, dataclass
from datetime import date, datetime
from html.parser import HTMLParser

from . import PROTOCOL, RUN, SCHEMA
from . import protocol as P

FIELDS = ("short_description", "about_the_game", "detailed_description")
SOFTWARE = frozenset(s.casefold() for s in (
    "Animation & Modeling", "Audio Production", "Design & Illustration", "Education",
    "Game Development", "Photo Editing", "Software Training", "Utilities",
    "Video Production", "Web Publishing", "Accounting"))
DDL = """
PRAGMA foreign_keys=ON;
CREATE TABLE batches(
    batch_id TEXT PRIMARY KEY, source TEXT NOT NULL, schema_version TEXT NOT NULL,
    protocol TEXT NOT NULL, source_commit TEXT NOT NULL, archive_sha256 TEXT NOT NULL,
    started_at TEXT NOT NULL, stopped_at TEXT NOT NULL, outcome TEXT NOT NULL
) STRICT;
CREATE TABLE requests(
    batch_id TEXT REFERENCES batches, seq INTEGER, cohort TEXT, appid INTEGER, stage TEXT,
    arg TEXT, attempt INTEGER, http INTEGER, failure TEXT, finished_at TEXT,
    wire_bytes INTEGER, wire_sha256 TEXT, member TEXT, member_sha256 TEXT,
    PRIMARY KEY(batch_id,seq)
) STRICT;
CREATE TABLE observations(
    batch_id TEXT REFERENCES batches, cohort TEXT, appid INTEGER, observed_at TEXT,
    input_sha256 TEXT NOT NULL, route TEXT, type_gate TEXT, decision TEXT,
    PRIMARY KEY(batch_id,cohort,appid)
) STRICT;
CREATE TABLE registry(
    appid INTEGER PRIMARY KEY CHECK(appid>0), directory_name TEXT, catalog_seq INTEGER,
    catalog_row INTEGER, last_modified INTEGER, price_change_number INTEGER,
    first_seen_at TEXT NOT NULL, checked_at TEXT NOT NULL, batch_id TEXT REFERENCES batches,
    cohort TEXT, route TEXT, type_gate TEXT, decision TEXT, next_queue TEXT,
    store_url TEXT NOT NULL
) STRICT;
CREATE TABLE stage_status(
    appid INTEGER REFERENCES registry, stage TEXT, arg TEXT, status TEXT, failure TEXT,
    checked_at TEXT, batch_id TEXT REFERENCES batches, seq INTEGER,
    last_good_at TEXT, last_good_batch TEXT, last_good_seq INTEGER,
    PRIMARY KEY(appid,stage,arg)
) STRICT;
CREATE TABLE reviews(
    appid INTEGER REFERENCES registry, language TEXT CHECK(language IN ('all','english','schinese')),
    total INTEGER NOT NULL CHECK(total>=0), positive INTEGER NOT NULL CHECK(positive>=0),
    negative INTEGER NOT NULL CHECK(negative>=0), positive_rate REAL, status TEXT,
    measured_at TEXT NOT NULL, batch_id TEXT REFERENCES batches, seq INTEGER,
    PRIMARY KEY(appid,language), CHECK(positive+negative=total),
    CHECK((total=0 AND positive_rate IS NULL AND status='NO_REVIEWS') OR
          (total>0 AND positive_rate IS NOT NULL AND positive_rate BETWEEN 0 AND 1
           AND status='OK'))
) STRICT;
CREATE TABLE admissions(
    appid INTEGER PRIMARY KEY REFERENCES registry, first_route TEXT NOT NULL
    CHECK(first_route IN ('all','english','schinese')), first_all INTEGER NOT NULL,
    first_english INTEGER, first_schinese INTEGER, first_batch TEXT REFERENCES batches,
    first_cohort TEXT NOT NULL, first_at TEXT NOT NULL, first_evidence TEXT NOT NULL
) STRICT;
CREATE TRIGGER frozen_update BEFORE UPDATE ON admissions BEGIN
    SELECT RAISE(ABORT,'immutable admission'); END;
CREATE TRIGGER frozen_delete BEFORE DELETE ON admissions BEGIN
    SELECT RAISE(ABORT,'immutable admission'); END;
CREATE TABLE details(
    appid INTEGER PRIMARY KEY REFERENCES registry, name TEXT, app_type TEXT NOT NULL,
    coming_soon INTEGER, release_raw TEXT, release_iso TEXT, required_age TEXT,
    age_evidence TEXT, adult_signal INTEGER, early_access INTEGER, name_anomaly INTEGER,
    software_suspect INTEGER, checked_at TEXT, batch_id TEXT REFERENCES batches,
    seq INTEGER
) STRICT;
CREATE TABLE aliases(
    appid INTEGER REFERENCES registry, name TEXT, origin TEXT, first_seen_at TEXT,
    last_seen_at TEXT, batch_id TEXT REFERENCES batches, seq INTEGER,
    PRIMARY KEY(appid,name,origin)
) STRICT;
CREATE TABLE companies(
    appid INTEGER REFERENCES admissions, role TEXT, ordinal INTEGER, name TEXT,
    batch_id TEXT REFERENCES batches, seq INTEGER, PRIMARY KEY(appid,role,ordinal)
) STRICT;
CREATE TABLE classifications(
    appid INTEGER REFERENCES admissions, kind TEXT, ordinal INTEGER, official_id TEXT,
    label TEXT NOT NULL, batch_id TEXT REFERENCES batches, seq INTEGER,
    PRIMARY KEY(appid,kind,ordinal)
) STRICT;
CREATE TABLE texts(
    appid INTEGER REFERENCES admissions, field TEXT, raw_html TEXT NOT NULL, plain_text TEXT NOT NULL,
    source_pointer TEXT NOT NULL, verified_at TEXT, batch_id TEXT REFERENCES batches, seq INTEGER,
    missing_latest INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY(appid,field), CHECK(length(trim(plain_text))>0)
) STRICT;
CREATE TABLE tags(
    appid INTEGER REFERENCES admissions, tag TEXT, tag_rank INTEGER NOT NULL
    CHECK(tag_rank BETWEEN 1 AND 20), active INTEGER NOT NULL CHECK(active IN (0,1)),
    first_seen_at TEXT NOT NULL, first_batch TEXT REFERENCES batches, first_seq INTEGER,
    last_seen_at TEXT NOT NULL, batch_id TEXT REFERENCES batches, seq INTEGER,
    PRIMARY KEY(appid,tag)
) STRICT;
CREATE UNIQUE INDEX active_rank ON tags(appid,tag_rank) WHERE active=1;
CREATE INDEX tags_search ON tags(tag,active);
CREATE INDEX queue ON registry(next_queue);
CREATE INDEX attempts ON requests(appid,stage,arg);
CREATE INDEX errors ON requests(failure) WHERE failure IS NOT NULL;
CREATE VIEW games AS
    SELECT a.*,r.store_url,r.decision,r.checked_at AS last_check,d.name,d.release_raw,
      d.release_iso,d.required_age,d.adult_signal,d.early_access,d.name_anomaly,
      d.software_suspect,d.checked_at AS last_detail,h.status AS html_status,
      h.last_good_at AS tags_verified_at
    FROM admissions a JOIN registry r USING(appid) JOIN details d USING(appid)
    LEFT JOIN stage_status h ON a.appid=h.appid AND h.stage='html' AND h.arg='english';
CREATE VIEW default_games AS SELECT * FROM games WHERE software_suspect=0;
CREATE VIEW review_state AS
    SELECT s.appid,s.arg AS language,s.status AS attempt_state,s.failure,s.checked_at,
      r.total,r.positive,r.negative,r.positive_rate,r.status AS count_state,r.measured_at
    FROM stage_status s LEFT JOIN reviews r ON r.appid=s.appid AND s.arg=r.language
    WHERE s.stage='review';
CREATE VIRTUAL TABLE game_fts USING fts5(
    appid UNINDEXED,name,aliases,short_description,about_the_game,detailed_description,
    genres,categories,tags,tokenize='unicode61 remove_diacritics 2'
);
"""


class Plain(HTMLParser):
    """Preserve paragraph boundaries. Locations refer to the resulting Unicode string."""

    blocks = {"br", "div", "p", "li", "ul", "ol", "h1", "h2", "h3", "h4", "tr", "hr"}

    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.parts = []
        self.hidden = 0

    def handle_starttag(self, tag, attrs):
        if tag in ("script", "style"):
            self.hidden += 1
        elif tag in self.blocks and not self.hidden:
            self.parts.append("\n")

    def handle_endtag(self, tag):
        if tag in ("script", "style"):
            self.hidden = max(0, self.hidden - 1)
        elif tag in self.blocks and not self.hidden:
            self.parts.append("\n")

    def handle_data(self, data):
        if not self.hidden:
            self.parts.append(data)


def plain(raw):
    parser = Plain()
    parser.feed(raw)
    parser.close()
    lines = (" ".join(s.split()) for s in "".join(parser.parts).splitlines())
    return "\n".join(s for s in lines if s)


@dataclass(frozen=True)
class Reading:
    stage: str
    arg: str
    at: str
    seq: int | None
    value: object = None
    failure: str | None = None


@dataclass(frozen=True)
class Observation:
    batch: str
    cohort: str
    appid: int
    at: str
    catalog: dict
    readings: tuple[Reading, ...]


def observations(bundle):
    """One observation per sampled ID and control window. Never blend anchors into draw."""
    steps = defaultdict(list)
    last = {r["job"]: r for r in bundle.attempts}
    for job in bundle.jobs:
        stage, arg, appid = job["stage"], job["arg"], job["appid"]
        if stage == "catalog":
            continue
        row = last.get(job["id"])
        data = None
        if not row:
            stamp, seq, failure = P.iso(bundle.control["stopped"]), None, "NOT_STARTED"
        else:
            stamp, seq, failure = P.iso(row["finished"]), row["seq"], row["error"]
            if not failure:
                body = bundle.body(row)
                data = (P.summary(body) if stage == "review" else
                        P.details(body, appid) if stage == "detail" else
                        P.store_tags(body, appid))
        steps[job["cohort"], appid].append(Reading(stage, arg, stamp, seq, data, failure))
    source = {r["seq"]: P.iso(r["finished"]) for r in bundle.attempts
              if r["stage"] == "catalog" and not r["error"]}
    result = []
    for (cohort, appid), readings in steps.items():
        catalog = dict(bundle.catalog.get(appid, {}))
        if catalog:
            catalog["at"] = source[catalog["seq"]]
        result.append(Observation(RUN, cohort, appid, max(s.at for s in readings),
                                  catalog, tuple(readings)))
    return sorted(result, key=lambda x: (x.at, x.appid, x.cohort))


def initialize(db):
    db.row_factory = sqlite3.Row
    db.executescript(DDL)


def register(db, bundle):
    c = bundle.control
    db.execute("INSERT INTO batches VALUES(?,?,?,?,?,?,?,?,?)",
               (RUN, "Steam", SCHEMA, PROTOCOL, bundle.manifest["script_commit"],
                bundle.sha256, P.iso(c["started"]), P.iso(c["stopped"]), c["status"]))
    db.executemany("INSERT INTO requests VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)", (
        (RUN, r["seq"], r["cohort"], r["appid"], r["stage"], r["arg"], r["try_no"],
         r["http"], r["error"], P.iso(r["finished"]), r["wire_bytes"], r["wire_sha"],
         r["artifact"], r["sha256"]) for r in bundle.attempts))


def _alias(db, obs, name, origin, stamp, seq):
    if isinstance(name, str) and name.strip():
        db.execute("""INSERT INTO aliases VALUES(?,?,?,?,?,?,?)
                    ON CONFLICT(appid,name,origin) DO UPDATE SET
                    last_seen_at=excluded.last_seen_at,batch_id=excluded.batch_id,seq=excluded.seq
                    WHERE excluded.last_seen_at >= aliases.last_seen_at""",
                   (obs.appid, name, origin, stamp, stamp, obs.batch, seq))


def _status(db, obs, step):
    if step.failure == "NOT_STARTED":
        status = "NOT_STARTED"
    elif step.failure:
        status = "RETRY"
    else:
        status = "OK"
    good = (step.at, obs.batch, step.seq) if status == "OK" else (None, None, None)
    db.execute("""INSERT INTO stage_status VALUES(?,?,?,?,?,?,?,?,?,?,?)
                  ON CONFLICT(appid,stage,arg) DO UPDATE SET
                  status=excluded.status,failure=excluded.failure,checked_at=excluded.checked_at,
                  batch_id=excluded.batch_id,seq=excluded.seq,
                  last_good_at=coalesce(excluded.last_good_at,stage_status.last_good_at),
                  last_good_batch=coalesce(excluded.last_good_batch,stage_status.last_good_batch),
                  last_good_seq=coalesce(excluded.last_good_seq,stage_status.last_good_seq)""",
               (obs.appid, step.stage, step.arg, status, step.failure, step.at, obs.batch,
                step.seq, *good))


def _review(db, obs, step):
    counts = step.value
    t, p, n = (counts["total_" + k] for k in ("reviews", "positive", "negative"))
    P.require(all(type(k) is int and k >= 0 for k in (t, p, n)) and t == p + n, "COUNTS")
    db.execute("""INSERT INTO reviews VALUES(?,?,?,?,?,?,?,?,?,?)
                  ON CONFLICT(appid,language) DO UPDATE SET total=excluded.total,
                  positive=excluded.positive,negative=excluded.negative,
                  positive_rate=excluded.positive_rate,status=excluded.status,
                  measured_at=excluded.measured_at,batch_id=excluded.batch_id,seq=excluded.seq""",
               (obs.appid, step.arg, t, p, n, p/t if t else None, "OK" if t else "NO_REVIEWS",
                step.at, obs.batch, step.seq))


def _age_evidence(detail):
    """Do not equate a zero global age with the absence of a regional 18+ rating."""
    sources = []

    def explicit(value):
        token = str(value).strip().rstrip("+")
        return token.isdecimal() and 1 <= len(token) <= 2 and int(token) >= 18

    if explicit(detail.get("required_age")):
        sources.append("required_age")
    ratings = detail.get("ratings")
    if isinstance(ratings, dict):
        for region, record in sorted(ratings.items()):
            if (isinstance(record, dict) and
                    str(record.get("rating", "")).strip() in {"18", "18+"}):
                sources.append(f"ratings.{region}.rating")
    evidence = dict(content_descriptors=detail.get("content_descriptors"),
                    ratings=ratings, adult_signal_sources=sources)
    return (1 if sources else None), P.packed(evidence).decode()


def _metadata(db, obs, step, admitted):
    d = step.value
    data = d.get("release_date")
    rel = data if isinstance(data, dict) else {}
    raw = rel.get("date")
    parsed = P.parse_release(raw)
    age = d.get("required_age")
    adult, evidence = _age_evidence(d)
    name = d.get("name")
    genres = {i["description"].strip().casefold() for i in d.get("genres", [])}
    early = 1 if "early access" in genres else 0 if genres else None
    anomaly = int(not name or not name.strip() or
                  bool(re.search(r"\b(?:demo|dlc|soundtrack|playtest)\s*$", name, re.I)))
    suspect = int(bool(genres) and genres <= SOFTWARE)
    db.execute("""INSERT INTO details VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                  ON CONFLICT(appid) DO UPDATE SET name=coalesce(nullif(trim(excluded.name),''),
                      details.name),app_type=excluded.app_type, coming_soon=excluded.coming_soon,
                  release_raw=excluded.release_raw,release_iso=excluded.release_iso,
                  required_age=excluded.required_age,age_evidence=excluded.age_evidence,
                  adult_signal=excluded.adult_signal,early_access=excluded.early_access,
                  name_anomaly=excluded.name_anomaly,software_suspect=excluded.software_suspect,
                  checked_at=excluded.checked_at,batch_id=excluded.batch_id,seq=excluded.seq""",
               (obs.appid, name, d["type"], rel.get("coming_soon"), raw,
                parsed.isoformat() if parsed else None, str(age) if age is not None else None,
                evidence, adult, early, anomaly, suspect, step.at,
                obs.batch, step.seq))
    _alias(db, obs, name, "appdetails", step.at, step.seq)
    if not admitted:
        return
    for role in ("developers", "publishers"):
        names = d.get(role)
        if isinstance(names, list) and all(isinstance(x, str) for x in names) and names:
            db.execute("DELETE FROM companies WHERE appid=? AND role=?", (obs.appid, role))
            db.executemany("INSERT INTO companies VALUES(?,?,?,?,?,?)",
                           ((obs.appid, role, n, title, obs.batch, step.seq)
                            for n, title in enumerate(names, 1)))
    for kind in ("genres", "categories"):
        records = d.get(kind)
        if records:
            db.execute("DELETE FROM classifications WHERE appid=? AND kind=?", (obs.appid, kind))
            db.executemany("INSERT INTO classifications VALUES(?,?,?,?,?,?,?)",
                           ((obs.appid, kind, n, str(item["id"]), item["description"],
                             obs.batch, step.seq) for n, item in enumerate(records, 1)))
    for field in FIELDS:
        original = d.get(field, "")
        text = plain(original)
        if not text:
            db.execute("UPDATE texts SET missing_latest=1 WHERE appid=? AND field=?",
                       (obs.appid, field))
            continue
        db.execute("""INSERT INTO texts VALUES(?,?,?,?,?,?,?,?,0)
                      ON CONFLICT(appid,field) DO UPDATE SET raw_html=excluded.raw_html,
                      plain_text=excluded.plain_text,source_pointer=excluded.source_pointer,
                      verified_at=excluded.verified_at, batch_id=excluded.batch_id,
                      seq=excluded.seq,missing_latest=0""",
                   (obs.appid, field, original, text, f"/{obs.appid}/data/{field}",
                    step.at, obs.batch, step.seq))


def _tags(db, obs, step):
    tags = step.value
    P.require(isinstance(tags, list) and 0 < len(tags) <= 20 and len(set(tags)) == len(tags)
              and all(isinstance(tag, str) and tag.strip() for tag in tags), "EMPTY_TAGS")
    db.execute("UPDATE tags SET active=0 WHERE appid=?", (obs.appid,))
    db.executemany("""INSERT INTO tags VALUES(?,?,?,1,?,?,?,?,?,?)
                      ON CONFLICT(appid,tag) DO UPDATE SET tag_rank=excluded.tag_rank,
                      active=1,last_seen_at=excluded.last_seen_at,batch_id=excluded.batch_id,
                      seq=excluded.seq""",
                   ((obs.appid, tag, n, step.at, obs.batch, step.seq, step.at, obs.batch, step.seq)
                    for n, tag in enumerate(tags, 1)))


def _choose(existing, route, gate, has_pending):
    if existing:
        return "retained", "update"
    if route == "rescan":
        return "below_threshold", "rescan"
    if route == "unknown":
        return ("not_started", "new") if has_pending else ("review_unknown", "rescan")
    if gate == "eligible":
        return "admitted", "update"
    if gate in ("non_game", "pre_2010"):
        return gate, "excluded"
    if gate in ("unreleased", "date_unknown"):
        return gate, "rescan"
    return "detail_unknown", "rescan"


def apply(db, obs):
    """Idempotent transaction per observation. Conflicts never silently overwrite history."""
    incoming = P.digest(P.packed(asdict(obs)))
    key = (obs.batch, obs.cohort, obs.appid)
    prior = db.execute("""SELECT input_sha256 FROM observations
                          WHERE batch_id=? AND cohort=? AND appid=?""", key).fetchone()
    if prior:
        P.require(prior[0] == incoming, "REPLAY_CONFLICT")
        return False
    latest = db.execute("SELECT checked_at FROM registry WHERE appid=?", (obs.appid,)).fetchone()
    P.require(not latest or datetime.fromisoformat(latest[0]) <= datetime.fromisoformat(obs.at),
              "OUT_OF_ORDER")
    steps = {(r.stage, r.arg): r for r in obs.readings}
    P.require(len(steps) == len(obs.readings), "DUPLICATE_STAGE")
    P.require(all((s.failure is None) == (s.value is not None) for s in obs.readings),
              "FAILURE_PAYLOAD")
    ok = {k: v for k, v in steps.items() if not v.failure}
    counts = [ok["review", lang].value["total_reviews"] if ("review", lang) in ok else None
              for lang in P.LANGS]
    route = P.admission(*counts)
    detail = ok.get(("detail", "english"))
    html = ok.get(("html", "english"))
    if detail:
        P.require(detail.value["steam_appid"] == obs.appid, "CROSS_APP")
        gate = P.type_gate(detail.value, date.fromisoformat(detail.at[:10]))
    else:
        gate = "unknown" if ("detail", "english") in steps else "not_checked"
    existing = db.execute("SELECT 1 FROM admissions WHERE appid=?", (obs.appid,)).fetchone()
    decision, queue = _choose(existing, route, gate, any(
        r.failure == "NOT_STARTED" for r in obs.readings))
    cat = obs.catalog
    P.require(not cat or cat.get("appid") == obs.appid, "CATALOG_ID")
    with db:
        db.execute("INSERT INTO observations VALUES(?,?,?,?,?,?,?,?)",
                   (*key, obs.at, incoming, route, gate, decision))
        db.execute("""INSERT INTO registry VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                      ON CONFLICT(appid) DO UPDATE SET
                      directory_name=coalesce(excluded.directory_name,registry.directory_name),
                      catalog_seq=coalesce(excluded.catalog_seq,registry.catalog_seq),
                      catalog_row=coalesce(excluded.catalog_row,registry.catalog_row),
                      last_modified=coalesce(excluded.last_modified,registry.last_modified),
                      price_change_number=coalesce(excluded.price_change_number,
                                                   registry.price_change_number),
                      checked_at=excluded.checked_at,batch_id=excluded.batch_id,
                      cohort=excluded.cohort,route=excluded.route,type_gate=excluded.type_gate,
                      decision=excluded.decision,next_queue=excluded.next_queue""",
                   (obs.appid, cat.get("name"), cat.get("seq"), cat.get("position"),
                    cat.get("last_modified"), cat.get("price_change_number"),
                    cat.get("at", obs.at), obs.at, obs.batch, obs.cohort, route, gate,
                    decision, queue, f"https://{P.STORE}/app/{obs.appid}/?l=english"))
        _alias(db, obs, cat.get("name"), "directory", cat.get("at"), cat.get("seq"))
        for step in obs.readings:
            _status(db, obs, step)
            if step.stage == "review" and not step.failure:
                _review(db, obs, step)
        if decision == "admitted":
            evidence = {r.arg: dict(seq=r.seq, at=r.at, counts=r.value)
                        for r in ok.values() if r.stage == "review"}
            evidence["detail"] = dict(seq=detail.seq, at=detail.at, gate=gate,
                                      release=detail.value["release_date"], type="game")
            first_at = max(detail.at, ok["review", "all"].at, ok["review", route].at)
            db.execute("INSERT INTO admissions VALUES(?,?,?,?,?,?,?,?,?)",
                       (obs.appid, route, *counts, obs.batch, obs.cohort, first_at,
                        P.packed(evidence).decode()))
        if detail:
            _metadata(db, obs, detail, queue == "update")
        elif ("detail", "english") in steps and existing:
            db.execute("UPDATE texts SET missing_latest=1 WHERE appid=?", (obs.appid,))
        if html and queue == "update":
            _tags(db, obs, html)
    return True


def index_rows(db):
    for r in db.execute("SELECT appid,name FROM games ORDER BY appid"):
        appid, name = r
        texts = dict(db.execute("SELECT field,plain_text FROM texts WHERE appid=?", (appid,)))
        aliases = [x[0] for x in db.execute("""SELECT DISTINCT name FROM aliases WHERE appid=?
                                             ORDER BY name""", (appid,)) if x[0] != name]
        labels = {k: "\n".join(x[0] for x in db.execute("""SELECT label FROM classifications
                        WHERE appid=? AND kind=? ORDER BY ordinal""", (appid, k)))
                  for k in ("genres", "categories")}
        tags = [x[0] for x in db.execute("""SELECT tag FROM tags WHERE appid=? AND active=1
                                          ORDER BY tag_rank""", (appid,))]
        yield (appid, appid, name or "", "\n".join(aliases), *(texts.get(k, "") for k in FIELDS),
               labels["genres"], labels["categories"], "\n".join(tags))


def reindex(db):
    """FTS is entirely derived. No refresh ever calls Steam."""
    with db:
        db.execute("DELETE FROM game_fts")
        db.executemany("""INSERT INTO game_fts(rowid,appid,name,aliases,short_description,
                          about_the_game,detailed_description,genres,categories,tags)
                          VALUES(?,?,?,?,?,?,?,?,?,?)""", index_rows(db))
        db.execute("INSERT INTO game_fts(game_fts) VALUES('integrity-check')")


def locate(db, term, limit=10):
    """Literal phrase in a single English text field. Offsets are zero-based, end exclusive."""
    P.require(isinstance(term, str) and term.strip() and 1 <= limit <= 100, "QUERY")
    phrase = '"' + term.replace('"', '""') + '"'
    boundary_left = r"(?<![^\W_])" if term[0].isalnum() else ""
    boundary_right = r"(?![^\W_])" if term[-1].isalnum() else ""
    pattern = re.compile(boundary_left + re.escape(term) + boundary_right, re.I)
    filt = "{" + " ".join(FIELDS) + "} : " + phrase
    rows = db.execute("""SELECT g.appid,g.name FROM game_fts f JOIN default_games g
                         ON g.appid=f.rowid WHERE game_fts MATCH ? ORDER BY rank,g.appid""",
                      (filt,)).fetchall()
    hits = []
    for appid, name in rows:
        for field in FIELDS:
            row = db.execute("SELECT * FROM texts WHERE appid=? AND field=?",
                             (appid, field)).fetchone()
            if not row:
                continue
            text = row["plain_text"]
            match = pattern.search(text)
            if match:
                start, end = match.span()
                left, right = max(0, start-60), min(len(text), end+60)
                hits.append(dict(appid=appid, name=name, field=field, start=start, end=end,
                                 matched=match.group(), context=text[left:right], context_start=left,
                                 batch=row["batch_id"], seq=row["seq"],
                                 pointer=row["source_pointer"], verified_at=row["verified_at"],
                                 stale=bool(row["missing_latest"])))
                if len(hits) >= limit:
                    return hits
    return hits


def build(db, bundle):
    initialize(db)
    with db:
        register(db, bundle)
    stream = observations(bundle)
    for obs in stream:
        P.require(apply(db, obs), "DUPLICATE_INPUT")
    before = db.total_changes
    for obs in stream:
        P.require(not apply(db, obs), "REPLAY_WROTE")
    P.require(db.total_changes == before, "REPLAY_CHANGED_ROWS")
    reindex(db)
    return len(stream)
