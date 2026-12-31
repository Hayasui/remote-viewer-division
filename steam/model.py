"""Local sample model. Only typed observations enter. No HTTP, keys or live updates."""
from __future__ import annotations

import re
import sqlite3
from collections import defaultdict
from contextlib import contextmanager
from dataclasses import asdict, dataclass
from datetime import date, datetime
from html.parser import HTMLParser

from . import PROTOCOL, ALLOWED_PROTOCOLS, SCHEMA
from . import protocol as P

SCHEMA_V2 = "rv-steam-local-2"
SCHEMA_V3 = "rv-steam-local-3"
# Schemas that carry the multi-batch capability (catalog presence columns). v1 stays frozen.
CAPABILITY_SCHEMAS = (SCHEMA_V2, SCHEMA_V3)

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
# v2 only appends two nullable registry columns; the v1 DDL above stays byte-identical.
_V2_TAIL = "    store_url TEXT NOT NULL\n) STRICT;"
_V2_NEW = ("    store_url TEXT NOT NULL,\n"
           "    catalog_present INTEGER CHECK(catalog_present IN (0,1)),\n"
           "    catalog_absent_since TEXT\n) STRICT;")
if DDL.count(_V2_TAIL) != 1:
    raise RuntimeError("v1 registry DDL shape changed")
DDL_V2 = DDL.replace(_V2_TAIL, _V2_NEW)
# v3 only appends one nullable registry column naming the catalog batch that supplied
# directory_name / catalog_seq / catalog_row; v1 and v2 DDL stay byte-identical.
_V3_NEW = ("    store_url TEXT NOT NULL,\n"
           "    catalog_present INTEGER CHECK(catalog_present IN (0,1)),\n"
           "    catalog_absent_since TEXT,\n"
           "    catalog_batch_id TEXT REFERENCES batches\n) STRICT;")
DDL_V3 = DDL.replace(_V2_TAIL, _V3_NEW)


def _schema(db):
    """Return the initialized model schema of ``db`` from its registry columns."""
    columns = {row[1] for row in db.execute("PRAGMA table_info(registry)")}
    if "catalog_batch_id" in columns:
        return SCHEMA_V3
    return SCHEMA_V2 if "catalog_present" in columns else SCHEMA


def _multibatch(db):
    """True for the v2/v3 capability schemas; the frozen v1 path never enters here."""
    return _schema(db) in CAPABILITY_SCHEMAS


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


def _batch_id(bundle):
    batch = bundle.control["run"]
    P.require(isinstance(batch, str) and bool(batch), "BATCH_ID")
    return batch


def observations(bundle):
    """One observation per sampled ID and control window. Never blend anchors into draw."""
    batch = _batch_id(bundle)
    control_keys = bundle.control.keys()
    proto = bundle.control["protocol"] if "protocol" in control_keys else PROTOCOL
    P.require(proto in ALLOWED_PROTOCOLS, "PROTOCOL")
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
                        P.html_tags_for_protocol(proto, body, appid))
        steps[job["cohort"], appid].append(Reading(stage, arg, stamp, seq, data, failure))
    source = {r["seq"]: P.iso(r["finished"]) for r in bundle.attempts
              if r["stage"] == "catalog" and not r["error"]}
    result = []
    for (cohort, appid), readings in steps.items():
        catalog = dict(bundle.catalog.get(appid, {}))
        if catalog:
            catalog["at"] = source[catalog["seq"]]
        result.append(Observation(batch, cohort, appid, max(s.at for s in readings),
                                  catalog, tuple(readings)))
    return sorted(result, key=lambda x: (x.at, x.appid, x.cohort))


def initialize(db, *, schema=SCHEMA):
    """Initialize a fresh model database. Default remains the unchanged v1 schema."""
    db.row_factory = sqlite3.Row
    P.require(schema in (SCHEMA, SCHEMA_V2, SCHEMA_V3), "SCHEMA")
    db.executescript(DDL if schema == SCHEMA else DDL_V2 if schema == SCHEMA_V2 else DDL_V3)


def _bundle_rows(bundle, batch_id):
    return [(batch_id, r["seq"], r["cohort"], r["appid"], r["stage"], r["arg"], r["try_no"],
             r["http"], r["error"], P.iso(r["finished"]), r["wire_bytes"], r["wire_sha"],
             r["artifact"], r["sha256"]) for r in bundle.attempts]


def register(db, bundle):
    """Register one bundle once.

    Replaying the same batch with the same archive digest and identical request rows
    returns ``False`` and writes nothing. The same ``batch_id`` with a different digest
    or different stored content raises ``BATCH_CONFLICT``. Returns ``True`` when the
    batch was newly registered.
    """
    c = bundle.control
    batch = _batch_id(bundle)
    proto = c["protocol"] if "protocol" in c.keys() else PROTOCOL
    P.require(proto in ALLOWED_PROTOCOLS and
              bundle.manifest.get("protocol", proto) == proto, "PROTOCOL")
    header = (batch, "Steam", _schema(db), proto, bundle.manifest["script_commit"],
              bundle.sha256, P.iso(c["started"]), P.iso(c["stopped"]), c["status"])
    rows = _bundle_rows(bundle, batch)
    existing = db.execute("SELECT * FROM batches WHERE batch_id=?", (batch,)).fetchone()
    if existing is not None:
        P.require(tuple(existing) == header, "BATCH_CONFLICT")
        stored = db.execute("""SELECT batch_id,seq,cohort,appid,stage,arg,attempt,http,failure,
                               finished_at,wire_bytes,wire_sha256,member,member_sha256
                               FROM requests WHERE batch_id=? ORDER BY seq""",
                            (batch,)).fetchall()
        P.require(len(stored) == len(rows) and
                  all(tuple(row) == values for row, values in zip(stored, rows)),
                  "BATCH_CONFLICT")
        return False
    db.execute("INSERT INTO batches VALUES(?,?,?,?,?,?,?,?,?)", header)
    db.executemany("INSERT INTO requests VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)", rows)
    return True


def _alias(db, obs, name, origin, stamp, seq):
    if isinstance(name, str) and name.strip():
        db.execute("""INSERT INTO aliases VALUES(?,?,?,?,?,?,?)
                    ON CONFLICT(appid,name,origin) DO UPDATE SET
                    last_seen_at=excluded.last_seen_at,batch_id=excluded.batch_id,seq=excluded.seq
                    WHERE excluded.last_seen_at >= aliases.last_seen_at""",
                   (obs.appid, name, origin, stamp, stamp, obs.batch, seq))


def _status(db, obs, step):
    if step.failure == "NOT_STARTED" and _multibatch(db):
        # F2: a queued-never-sent request carries no evidence. Never let it overwrite an
        # existing status/failure/seq of an earlier batch; only seed a missing row.
        exists = db.execute("SELECT 1 FROM stage_status WHERE appid=? AND stage=? AND arg=?",
                            (obs.appid, step.stage, step.arg)).fetchone()
        if exists is not None:
            return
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


def _stored_reviews(db, appid):
    """Verified last-good review counts per language from the previous batches."""
    return {row[0]: (row[1], row[2], row[3], row[4], row[5], row[6]) for row in db.execute(
        """SELECT language,total,positive,negative,measured_at,batch_id,seq
           FROM reviews WHERE appid=?""", (appid,))}


def _review_evidence(entry, explicit):
    item = dict(seq=entry["seq"], at=entry["at"], counts=entry["counts"])
    if explicit:
        item["batch_id"] = entry["batch_id"]
    return item


@contextmanager
def _write_scope(db, savepoint):
    """One atomic unit for an observation.

    Standalone callers keep the original ``with db:`` commit per observation. Inside
    :func:`apply_bundle`, where one outer transaction spans the whole shard, a named
    SAVEPOINT gives the same per-observation rollback on error without committing (and
    fsyncing) every single observation.
    """
    if not savepoint:
        with db:
            yield
        return
    name = "apply_observation"
    db.execute(f"SAVEPOINT {name}")
    try:
        yield
    except BaseException:
        db.execute(f"ROLLBACK TO {name}")
        db.execute(f"RELEASE {name}")
        raise
    db.execute(f"RELEASE {name}")


def apply(db, obs, *, savepoint=False):
    """Idempotent transaction per observation. Conflicts never silently overwrite history.

    Targeted follow-ups only carry the stages they fetched. When a stage has no reading
    in this observation at all, an existing registry route/type_gate is preserved rather
    than overwritten with ``unknown``/``not_checked``. An unadmitted title that was
    missing only its detail can qualify from previously verified review counts stored in
    ``reviews``; on the v2 schema every first-admission evidence entry names its own
    ``batch_id`` and ``seq`` (the v1 single-batch layout stays byte-compatible).
    """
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
    schema = _schema(db)
    v2 = schema in CAPABILITY_SCHEMAS
    v3 = schema == SCHEMA_V3
    has_reviews = any(stage == "review" for stage, _ in steps)
    prior_row = db.execute(
        "SELECT route,type_gate,decision,next_queue FROM registry WHERE appid=?",
        (obs.appid,)).fetchone()
    prior_route = None if prior_row is None else prior_row[0]
    prior_gate = None if prior_row is None else prior_row[1]
    # F2: NOT_STARTED readings carry no evidence; on v2/v3 they never downgrade a row.
    not_started = [r for r in obs.readings if r.failure == "NOT_STARTED"] if v2 else []
    pending_reviews = any(r.stage == "review" for r in not_started)
    pending_detail = any(r.stage == "detail" for r in not_started)
    stored = _stored_reviews(db, obs.appid)
    evidence = {}
    counts = []
    if has_reviews:
        for lang in P.LANGS:
            step = steps.get(("review", lang))
            if step is not None:
                if step.failure is None:
                    value = step.value
                    counts.append(value["total_reviews"])
                    evidence[lang] = dict(seq=step.seq, at=step.at, counts=value,
                                          batch_id=obs.batch)
                else:
                    counts.append(None)
                continue
            saved = stored.get(lang)
            if saved is None:
                counts.append(None)
                continue
            total, positive, negative, measured_at, batch_id, seq = saved
            counts.append(total)
            evidence[lang] = dict(seq=seq, at=measured_at, batch_id=batch_id,
                                  counts=dict(total_reviews=total, total_positive=positive,
                                              total_negative=negative))
        route = P.admission(*counts)
    else:
        for lang in P.LANGS:
            saved = stored.get(lang)
            if saved is None:
                counts.append(None)
                continue
            total, positive, negative, measured_at, batch_id, seq = saved
            counts.append(total)
            evidence[lang] = dict(seq=seq, at=measured_at, batch_id=batch_id,
                                  counts=dict(total_reviews=total, total_positive=positive,
                                              total_negative=negative))
        from_stored = P.admission(*counts)
        if prior_route not in (None, "unknown"):
            route = prior_route
        elif from_stored in P.LANGS:
            route = from_stored
        elif prior_route is not None:
            route = prior_route
        else:
            route = from_stored
    if pending_reviews and route == "unknown" and prior_route is not None:
        route = prior_route
    detail = ok.get(("detail", "english"))
    html = ok.get(("html", "english"))
    if detail:
        P.require(detail.value["steam_appid"] == obs.appid, "CROSS_APP")
        gate = P.type_gate(detail.value, date.fromisoformat(detail.at[:10]))
    elif ("detail", "english") in steps and not pending_detail:
        gate = "unknown"
    else:
        gate = prior_gate if prior_gate is not None else "not_checked"
    existing = db.execute("SELECT 1 FROM admissions WHERE appid=?", (obs.appid,)).fetchone()
    decision, queue = _choose(existing, route, gate, any(
        r.failure == "NOT_STARTED" for r in obs.readings))
    if v2 and prior_row is not None and not_started and route == "unknown":
        decision, queue = prior_row[2], prior_row[3]
    if decision == "admitted" and detail is None:
        # Never invent detail evidence: wait for a real detail reading before admitting.
        decision, queue = "detail_unknown", "rescan"
    cat = obs.catalog
    P.require(not cat or cat.get("appid") == obs.appid, "CATALOG_ID")
    with _write_scope(db, savepoint):
        db.execute("INSERT INTO observations VALUES(?,?,?,?,?,?,?,?)",
                   (*key, obs.at, incoming, route, gate, decision))
        registry_sql = """INSERT INTO registry(appid,directory_name,catalog_seq,catalog_row,
                      last_modified,price_change_number,first_seen_at,checked_at,batch_id,
                      cohort,route,type_gate,decision,next_queue,store_url%s)
                      VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?%s)
                      ON CONFLICT(appid) DO UPDATE SET
                      directory_name=coalesce(excluded.directory_name,registry.directory_name),
                      catalog_seq=coalesce(excluded.catalog_seq,registry.catalog_seq),
                      catalog_row=coalesce(excluded.catalog_row,registry.catalog_row),
                      last_modified=coalesce(excluded.last_modified,registry.last_modified),
                      price_change_number=coalesce(excluded.price_change_number,
                                                   registry.price_change_number),
                      %schecked_at=excluded.checked_at,batch_id=excluded.batch_id,
                      cohort=excluded.cohort,route=excluded.route,type_gate=excluded.type_gate,
                      decision=excluded.decision,next_queue=excluded.next_queue"""
        registry_values = (
            obs.appid, cat.get("name"), cat.get("seq"), cat.get("position"),
            cat.get("last_modified"), cat.get("price_change_number"),
            cat.get("at", obs.at), obs.at, obs.batch, obs.cohort, route, gate,
            decision, queue, f"https://{P.STORE}/app/{obs.appid}/?l=english")
        if v3:
            db.execute(registry_sql % (
                ",catalog_batch_id", ",?",
                "catalog_batch_id=coalesce(excluded.catalog_batch_id,"
                "registry.catalog_batch_id),"),
                registry_values + (obs.batch if cat else None,))
        else:
            db.execute(registry_sql % ("", "", ""), registry_values)
        _alias(db, obs, cat.get("name"), "directory", cat.get("at"), cat.get("seq"))
        for step in obs.readings:
            _status(db, obs, step)
            if step.stage == "review" and not step.failure:
                _review(db, obs, step)
        if decision == "admitted":
            explicit = v2 or any(entry["batch_id"] != obs.batch for entry in evidence.values())
            record = {lang: _review_evidence(evidence[lang], explicit)
                      for lang in P.LANGS if lang in evidence}
            record["detail"] = dict(seq=detail.seq, at=detail.at, gate=gate,
                                    release=detail.value["release_date"], type="game")
            if explicit:
                record["detail"]["batch_id"] = obs.batch
            first_at = max(detail.at, evidence["all"]["at"], evidence[route]["at"])
            db.execute("INSERT INTO admissions VALUES(?,?,?,?,?,?,?,?,?)",
                       (obs.appid, route, *counts, obs.batch, obs.cohort, first_at,
                        P.packed(record).decode()))
        if detail:
            _metadata(db, obs, detail, queue == "update")
        elif ("detail", "english") in steps and existing and not pending_detail:
            db.execute("UPDATE texts SET missing_latest=1 WHERE appid=?", (obs.appid,))
        if html and queue == "update":
            _tags(db, obs, html)
    return True


def apply_catalog_snapshot(db, batch_id, observed_at, present_appids):
    """Record catalog presence conservatively on a v2 database. Never deletes rows.

    Run only after a batch that contains the complete catalog. Registry rows seen in
    ``present_appids`` become ``catalog_present=1`` with ``catalog_absent_since`` cleared.
    Rows previously present (``1``) but absent here become ``0`` and keep the first time
    they were missed. Rows already absent keep their original timestamp; rows never seen
    in any snapshot (``NULL``) stay ``NULL``. Admissions, decisions, queues, texts and
    tags are never touched.
    """
    P.require(_schema(db) in CAPABILITY_SCHEMAS, "SCHEMA_V2_REQUIRED")
    P.require(isinstance(batch_id, str) and bool(batch_id), "BATCH_ID")
    P.require(db.execute("SELECT 1 FROM batches WHERE batch_id=?", (batch_id,)).fetchone()
              is not None, "BATCH_UNKNOWN")
    P.require(isinstance(observed_at, str) and bool(observed_at), "OBSERVED_AT")
    try:
        datetime.fromisoformat(observed_at.replace("Z", "+00:00"))
    except ValueError:
        raise P.Invalid("OBSERVED_AT") from None
    present = list(present_appids)
    P.require(present and all(type(i) is int and i > 0 for i in present), "CATALOG_IDS")
    present_set = set(present)
    P.require(len(present) == len(present_set), "CATALOG_DUPLICATE")
    rows = [tuple(row) for row in db.execute(
        "SELECT appid,catalog_present,catalog_absent_since FROM registry ORDER BY appid")]
    summary = dict(registry_rows=len(rows), present_in_registry=0,
                   unregistered_present=0, marked_present=0, already_present=0,
                   reappeared=0, newly_absent=0, still_absent=0, unknown_untouched=0)
    mark_present, mark_absent = [], []
    registry_ids = set()
    for appid, flag, since in rows:
        registry_ids.add(appid)
        if appid in present_set:
            summary["present_in_registry"] += 1
            if flag == 1 and since is None:
                summary["already_present"] += 1
            else:
                mark_present.append((appid,))
                summary["reappeared" if flag == 0 else "marked_present"] += 1
        elif flag == 1:
            mark_absent.append((observed_at, appid))
            summary["newly_absent"] += 1
        elif flag == 0:
            summary["still_absent"] += 1
        else:
            summary["unknown_untouched"] += 1
    summary["unregistered_present"] = len(present_set - registry_ids)
    with db:
        if mark_present:
            db.executemany("""UPDATE registry SET catalog_present=1,catalog_absent_since=NULL
                              WHERE appid=?""", mark_present)
        if mark_absent:
            db.executemany("""UPDATE registry SET catalog_present=0,
                              catalog_absent_since=coalesce(catalog_absent_since,?)
                              WHERE appid=?""", mark_absent)
    return summary


def _check_order(db, stream):
    for obs in stream:
        incoming = P.digest(P.packed(asdict(obs)))
        prior = db.execute("""SELECT input_sha256 FROM observations
                              WHERE batch_id=? AND cohort=? AND appid=?""",
                           (obs.batch, obs.cohort, obs.appid)).fetchone()
        if prior is not None:
            P.require(prior[0] == incoming, "REPLAY_CONFLICT")
            continue
        latest = db.execute("SELECT checked_at FROM registry WHERE appid=?",
                            (obs.appid,)).fetchone()
        P.require(not latest or latest[0] is None or
                  datetime.fromisoformat(latest[0]) <= datetime.fromisoformat(obs.at),
                  "OUT_OF_ORDER")


def apply_bundle(db, bundle, *, reindex_after=False):
    """Merge one verified bundle (v1 Evidence or v2 BundleReader) into an initialized DB.

    ``register`` is idempotent: replaying the same archive writes zero rows. A different
    archive or content under the same ``batch_id`` raises ``BATCH_CONFLICT``; an
    out-of-order observation raises ``OUT_OF_ORDER`` before this bundle writes anything.
    The derived FTS index is rebuilt only when ``reindex_after`` is true, so several
    shards can be merged with ``False`` and ``reindex(db)`` run once at the end.
    Returns the number of newly applied observations (0 for a full replay).

    F7b/S5-02: the whole call is one atomic unit. The transaction is opened explicitly
    with ``BEGIN IMMEDIATE`` *before* ``register`` so it also spans a replay onto a
    batch that is already registered (``register`` then only reads) and its partially
    applied observations; each observation uses a nested SAVEPOINT. Any failure rolls
    the entire scope back: no partial shard or half-registered batch survives, and
    previously committed observations are neither rolled back nor polluted. The optional
    ``reindex_after`` refresh runs inside the same transaction, so a refresh failure also
    rolls the whole call back and a successful call commits registration, observations
    and the FTS index together. Standalone ``apply`` / ``reindex`` keep their own
    ``with db:`` commit semantics.
    """
    tables = {row[0] for row in db.execute(
        "SELECT name FROM sqlite_master WHERE type='table'")}
    P.require({"batches", "requests", "observations", "registry"} <= tables,
              "NOT_INITIALIZED")
    stream = observations(bundle)
    _check_order(db, stream)
    applied = 0
    with db:
        if not db.in_transaction:
            # Explicit outermost transaction: register() alone may only SELECT.
            db.execute("BEGIN IMMEDIATE")
        register(db, bundle)
        for obs in stream:
            if apply(db, obs, savepoint=True):
                applied += 1
        if reindex_after:
            reindex(db)  # derived FTS refresh inside the same atomic unit
    return applied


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
