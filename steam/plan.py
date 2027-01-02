"""Offline deterministic task planner for Steam batches. Read-only, no network, no keys.

Every plan document is canonical JSON (``protocol.packed``: UTF-8, sorted keys, compact
separators) and is returned as a :class:`Plan` carrying the exact bytes and their
SHA-256 as ``plan_sha256``.  That is the contract the v2 archive verifier in
``package.py`` pins: ``plan.json`` is one canonical-JSON member whose digest equals the
batch config's ``plan_sha256``, the manifest's ``plan_sha256`` and the shard index entry.

Item fields mirror the v2 ledger ``sample`` table one-to-one:

* ``cohort``: ``shard`` / ``update`` / ``rescan`` / ``new`` / ``retry_gap`` / ``bench_c<N>``;
* ``ordinal``: 1-based position inside its cohort (ascending AppID unless sampled);
* ``appid``: positive integer;
* ``force_full``: ``1`` only for the ``update`` cohort (refresh three languages, detail
  and HTML even when reviews fell below 100), ``0`` otherwise;
* ``target_stages``: ``None`` except for ``retry_gap`` items, which carry a list of
  ledger ``TARGET_TOKENS`` such as ``["html"]``.

No function here opens a network connection, reads a credential or writes to a database.
The previous-generation SQLite file is opened with ``mode=ro&immutable=1`` so planning
never creates ``-wal``/``-shm``/``-journal`` files next to it.  Only ``Plan.write`` writes
a plan file, and only to the new path the caller explicitly passes.
"""
from __future__ import annotations

import math
import random
import re
import json
import sqlite3
from collections import defaultdict
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal, InvalidOperation
from fractions import Fraction
from pathlib import Path

from . import PROTOCOL_AUTH
from . import batch as BATCH
from . import ledger as L
from . import protocol as P

PLAN_SCHEMA = "rv-steam-plan-1"
TIERS = (1, 2, 4)
BASE_COHORTS = ("update", "rescan", "new")
GAP_FILTER_KEYS = ("stage", "arg", "failure", "status")
# Explicit gap (stage, arg) -> canonical ledger retry_gap token (a TARGET_TOKENS key).
GAP_TOKENS = {
    ("review", "all"): "review:all",
    ("review", "english"): "review:english",
    ("review", "schinese"): "review:schinese",
    ("detail", "english"): "detail",
    ("html", "english"): "html",
}
TOKEN_ORDER = ("review:all", "review:english", "review:schinese", "detail", "html")
GAP_COLUMNS = {"stage": 1, "arg": 2, "status": 3, "failure": 4}
# Default permanent per-item exclusions for authenticated html gap retry
# (spec v2 section 6 tier 2). Never hardcodes any wave-specific AppID.
DEFAULT_AUTH_EXCLUDE_FAILURES = ("SITE_ERROR", "REDIRECT_OTHER", "HTTP_404")
UPDATE_HTML_POLICIES = ("all", "skip_auth", "missing_only")


@dataclass(frozen=True)
class Plan:
    """One canonical plan document plus its exact bytes and digest."""

    document: Mapping
    data: bytes
    sha256: str

    @property
    def batch_id(self):
        return self.document["batch_id"]

    @property
    def mode(self):
        return self.document["mode"]

    @property
    def items(self):
        return self.document["items"]

    @property
    def appids(self):
        return [item["appid"] for item in self.items]

    def write(self, path):
        """Write the plan bytes once to a new file; an existing file is never replaced."""
        target = Path(path)
        target.parent.mkdir(parents=True, exist_ok=True)
        with target.open("xb") as stream:
            stream.write(self.data)
        return target


@dataclass(frozen=True)
class IncrementalPlan:
    """Deterministic four-list split of one incremental planning pass."""

    cohorts: Mapping
    excluded: tuple
    unclassified: tuple
    absent_from_catalog: tuple
    overlaps: Mapping
    counts: Mapping
    source: Mapping
    gap_filter: Mapping | None
    incremental: Plan | None
    retry_gap: Plan | None
    # F9: ordered sub-plans when ``cohort`` and/or ``shard_size`` is requested. Empty
    # tuple for the unchanged default single-plan behaviour.
    shards: tuple = ()

    @property
    def update(self):
        return self.cohorts["update"]

    @property
    def rescan(self):
        return self.cohorts["rescan"]

    @property
    def new(self):
        return self.cohorts["new"]

    @property
    def retry(self):
        return self.cohorts["retry_gap"]


def _batch_id(value, code="BATCH_ID"):
    P.require(isinstance(value, str) and bool(BATCH.BATCH_ID_RE.fullmatch(value))
              and ".." not in value and not value.endswith(".once"), code)
    return value


def _catalog(ids):
    values = list(ids)
    P.require(all(type(i) is int and i > 0 for i in values), "CATALOG_IDS")
    P.require(len(values) == len(set(values)), "CATALOG_DUPLICATE")
    P.require(bool(values), "CATALOG_EMPTY")
    return sorted(values)


def _plan(document):
    """Freeze a document as canonical bytes and verify the round trip."""
    try:
        data = P.packed(document)
    except (TypeError, ValueError):
        raise P.Invalid("PLAN_JSON") from None
    P.require(P.packed(P.parse_json(data)) == data, "PLAN_JSON")
    return Plan(document, data, P.digest(data))


def _item(ordinal, appid, cohort, force_full=0, target_stages=None, **extra):
    item = dict(ordinal=ordinal, appid=appid, cohort=cohort, force_full=force_full,
                target_stages=target_stages)
    item.update(extra)
    return item


def plan_full_shards(catalog_ids, shard_size, *, batch_prefix="full"):
    """Split the sorted catalog into contiguous, disjoint, complete shards.

    Each shard is one ``mode='shard'`` batch plan whose ``shard_index``/``shard_total``
    describe the split.  Every returned plan is canonical JSON with its own
    ``plan_sha256``; the same inputs always produce byte-identical plans.
    """
    ids = _catalog(catalog_ids)
    P.require(type(shard_size) is int and shard_size >= 1, "SHARD_SIZE")
    P.require(isinstance(batch_prefix, str) and bool(batch_prefix), "BATCH_ID")
    total = len(ids)
    shard_total = math.ceil(total / shard_size)
    plans = []
    for index in range(1, shard_total + 1):
        chunk = ids[(index - 1) * shard_size:index * shard_size]
        batch_id = _batch_id(f"{batch_prefix}-{index:03d}")
        document = dict(
            schema=PLAN_SCHEMA, kind="shard", batch_id=batch_id, mode="shard",
            cohort="shard", shard_index=index, shard_total=shard_total,
            shard_size=shard_size, catalog_total=total, count=len(chunk),
            first_appid=chunk[0], last_appid=chunk[-1],
            items=[_item(n, appid, "shard") for n, appid in enumerate(chunk, 1)],
        )
        plans.append(_plan(document))
    return plans


# Static ladder parsing (D1): decimal fraction and size tokens for the --ladder CLI.
_LADDER_FRACTION_RE = re.compile(r"[+-]?(?:[0-9]+(?:\.[0-9]+)?|\.[0-9]+)")
_LADDER_INT_RE = re.compile(r"[+-]?[0-9]+")
_LADDER_DECIMAL_RE = re.compile(r"[+-]?(?:[0-9]+\.[0-9]+|\.[0-9]+)")


def parse_ladder(text):
    """Parse ``--ladder`` text such as ``"0.05:1200,0.25:2000,1.0:4500"``.

    Returns a tuple of exact ``(Fraction, int)`` pairs. Malformed text (empty,
    missing/extra colon, non-decimal token) raises ``LADDER_FORMAT``; a well-formed
    non-integer size such as ``1200.5`` raises ``LADDER_SIZE``. Range, order and
    positive-size rules are enforced by :func:`plan_ladder_shards`.
    """
    P.require(isinstance(text, str) and bool(text.strip()), "LADDER_FORMAT")
    entries = []
    for raw in text.split(","):
        part = raw.strip()
        P.require(part.count(":") == 1, "LADDER_FORMAT")
        left, right = (piece.strip() for piece in part.split(":"))
        P.require(bool(_LADDER_FRACTION_RE.fullmatch(left)), "LADDER_FORMAT")
        if _LADDER_INT_RE.fullmatch(right):
            size = int(right)
        elif _LADDER_DECIMAL_RE.fullmatch(right):
            raise P.Invalid("LADDER_SIZE")
        else:
            raise P.Invalid("LADDER_FORMAT")
        try:
            fraction = Fraction(Decimal(left))
        except InvalidOperation:
            raise P.Invalid("LADDER_FORMAT") from None
        entries.append((fraction, size))
    return tuple(entries)


def _ladder_fraction(value):
    """Exact rational for a ladder fraction; decimals are read from their short text."""
    if type(value) is int:
        return Fraction(value)
    if type(value) is float:
        P.require(math.isfinite(value), "LADDER_FRACTION")
        return Fraction(str(value))
    if isinstance(value, Fraction):
        return value
    raise P.Invalid("LADDER_FRACTION")


def _ladder_pairs(ladder):
    """Validate the ordered ``(upper_fraction, appids_per_shard)`` table."""
    P.require(isinstance(ladder, (list, tuple)) and bool(ladder), "LADDER_FORMAT")
    pairs, previous = [], Fraction(0)
    for entry in ladder:
        P.require(isinstance(entry, (list, tuple)) and len(entry) == 2, "LADDER_FORMAT")
        fraction = _ladder_fraction(entry[0])
        # Strictly increasing, in (0, 1]; the final upper fraction must be exactly 1.
        P.require(previous < fraction <= 1, "LADDER_FRACTION")
        size = entry[1]
        P.require(type(size) is int and size >= 1, "LADDER_SIZE")
        pairs.append((fraction, size))
        previous = fraction
    P.require(previous == 1, "LADDER_FRACTION")
    return pairs


def plan_ladder_shards(catalog_ids, ladder, *, batch_prefix="ladder"):
    """Slice the sorted catalog into standard shard plans along a static ladder.

    ``ladder`` is an ordered non-empty sequence of ``(upper_fraction, appids_per_shard)``
    pairs. Fractions are exact decimals (``int``, ``float``, ``Fraction``), strictly
    increasing, in ``(0, 1]``, with the last one equal to 1. For ``N`` catalog IDs the
    cumulative upper position of a band is ``ceil(N * upper_fraction)`` in exact
    rational arithmetic, so float drift never moves a boundary; band ``k`` covers the
    sorted half-open positions ``[upper(k-1), upper(k))`` with ``upper(0) = 0``. Each
    band is cut internally into consecutive chunks of at most its own
    ``appids_per_shard`` (the final chunk may be shorter). Bands that round to an empty
    range contribute no shard.

    Every returned plan is a canonical ``rv-steam-plan-1`` document with
    ``kind='shard'``, ``mode='shard'``, ``cohort='shard'``, a unique batch id
    ``<prefix>-<NNN>`` (global running index over the ladder), the full shard summary
    fields ``shard_index``/``shard_total``/``shard_size``/``catalog_total``/``count``/
    ``first_appid``/``last_appid`` and the ladder provenance fields ``ladder_index``
    (1-based band), ``ladder_band_total`` and ``ladder_upper_fraction`` (numeric echo).
    Chunks are disjoint, ascending inside each chunk and their union is exactly the
    sorted unique catalog. Error codes: non-empty ordered pair table ``LADDER_FORMAT``;
    fraction range/order/final value ``LADDER_FRACTION``; shard size
    ``LADDER_SIZE``; catalog ``CATALOG_IDS``/``CATALOG_DUPLICATE``/``CATALOG_EMPTY``;
    prefix ``BATCH_ID``.
    """
    ids = _catalog(catalog_ids)
    P.require(isinstance(batch_prefix, str) and bool(batch_prefix), "BATCH_ID")
    pairs = _ladder_pairs(ladder)
    total = len(ids)
    chunks, lower = [], 0
    for band_index, (upper_fraction, band_size) in enumerate(pairs, 1):
        upper = math.ceil(Fraction(total) * upper_fraction)
        band = ids[lower:upper]
        lower = upper
        for start in range(0, len(band), band_size):
            chunks.append((band_index, upper_fraction, band_size, band[start:start + band_size]))
    shard_total = len(chunks)
    plans = []
    for index, (band_index, upper_fraction, band_size, chunk) in enumerate(chunks, 1):
        batch_id = _batch_id(f"{batch_prefix}-{index:03d}")
        document = dict(
            schema=PLAN_SCHEMA, kind="shard", batch_id=batch_id, mode="shard",
            cohort="shard", shard_index=index, shard_total=shard_total,
            shard_size=band_size, catalog_total=total, count=len(chunk),
            first_appid=chunk[0], last_appid=chunk[-1],
            ladder_index=band_index, ladder_band_total=len(pairs),
            ladder_upper_fraction=float(upper_fraction),
            items=[_item(n, appid, "shard") for n, appid in enumerate(chunk, 1)],
        )
        plans.append(_plan(document))
    return plans


def _connect_readonly(db_path):
    path = Path(db_path)
    P.require(path.is_file(), "PLAN_DB_MISSING")
    uri = path.resolve().as_uri() + "?mode=ro&immutable=1"
    db = sqlite3.connect(uri, uri=True)
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA query_only=ON")
    return db


def _gap_filter(raw):
    P.require(isinstance(raw, Mapping) and bool(raw) and set(raw) <= set(GAP_FILTER_KEYS),
              "GAP_FILTER")
    selected = {}
    for key in GAP_FILTER_KEYS:
        if key not in raw:
            continue
        value = raw[key]
        if isinstance(value, str):
            values = [value]
        elif isinstance(value, (list, tuple)) and value and all(
                isinstance(x, str) and x for x in value):
            values = list(value)
        else:
            raise P.Invalid("GAP_FILTER")
        P.require(all(bool(x) for x in values), "GAP_FILTER")
        selected[key] = sorted(set(values))
    normalized = {key: (vals[0] if len(vals) == 1 else vals)
                  for key, vals in selected.items()}
    return selected, normalized


def _load_exclude_ids(value):
    if isinstance(value, (str, Path)):
        return set(load_appid_file(value))
    try:
        ids = set(value)
    except TypeError:
        raise P.Invalid("EXCLUDE_IDS") from None
    P.require(all(type(i) is int and i > 0 for i in ids), "EXCLUDE_IDS")
    return ids


def _historical_auth_excluded(db, exclude_failures):
    codes = sorted(set(exclude_failures))
    if not codes:
        return set()
    marks = ",".join("?" * len(codes))
    return {
        int(row[0]) for row in db.execute(
            f"SELECT DISTINCT r.appid FROM requests r "
            f"JOIN batches b ON b.batch_id=r.batch_id "
            f"WHERE b.protocol=? AND r.stage='html' AND r.failure IN ({marks})",
            (PROTOCOL_AUTH, *codes))
    }


def plan_incremental(db_path, catalog_ids, *, batch_id="incremental", retry_batch_id=None,
                     gap_filter=None, cohort=None, shard_size=None,
                     update_html_policy="all", exclude_html_appids=()):
    """Classify stock, rescan, new and explicit gap-retry work from a previous database.

    The previous SQLite file is opened read-only and immutable; nothing is written to it
    or its folder.  Lists:

    * ``update``: every ``admissions`` row (``force_full=1``);
    * ``rescan``: ``registry.next_queue='rescan'`` (excluded rows are never promoted);
    * ``new``: catalog IDs absent from the historical ``registry``, plus never-started
      rows (``registry.next_queue='new' AND decision='not_started'``) that are still in
      the catalog, so an interrupted shard is recovered in full instead of being sunk
      into ``unclassified``;
    * ``retry_gap``: only when ``gap_filter`` (e.g. ``{"stage":"html","failure":"HTTP_302"}``)
      is given explicitly; never folded into the regular queues.

    ``update_html_policy`` controls whether ``update`` items skip the anonymous HTML stage
    by carrying the canonical 4-stage ``target_stages`` list
    ``["review:all", "review:english", "review:schinese", "detail"]``:

    * ``"all"`` (default): keeps existing behaviour byte-for-byte when
      ``exclude_html_appids`` is empty (no extra top-level keys); any explicit
      ``exclude_html_appids`` still receive the 4-stage list;
    * ``"skip_auth"``: skips HTML for admitted titles whose ``stage_status``
      (``html/english``) ``last_good_batch`` came from ``rv-s1-b0.2``, whose current
      ``stage_status.failure`` or historical ``rv-s1-b0.2`` html ``requests.failure`` is in
      ``DEFAULT_AUTH_EXCLUDE_FAILURES``, or that appear in ``exclude_html_appids``;
    * ``"missing_only"``: widens the first condition to all admitted titles whose
      ``stage_status`` (``html/english``) is ``status='OK'`` (or whose ``last_good_batch``
      came from ``rv-s1-b0.2``), plus the same permanent-failure and exclusion checks.

    ``update``/``rescan``/``new`` are pairwise disjoint.  ``retry_gap`` is an explicit
    overlay and each of its items records ``overlaps`` with the base cohorts.  Excluded
    and unrecognised registry rows are listed verbatim in the plan document, never queued.

    F9 optional slicing (defaults keep the single combined plan above byte-identical):

    * ``cohort`` limits the regular items to one base cohort (``update``/``rescan``/
      ``new``);
    * ``shard_size`` splits every selected cohort separately into ordered chunks of at
      most that many items.  Each chunk is a standard ``rv-steam-plan-1`` document with
      ``kind='incremental'``, ``mode='incremental'``, its own batch id
      ``<batch_id>-<cohort>-<NNN>``, ordinals restarting at 1 and per-shard ``counts``;
      it is directly accepted by ``collect.load_plan`` and ``seal_shard``.  The ordered
      chunks are returned in ``shards`` (update, then rescan, then new); ``incremental``
      is then ``None`` so one request never emits both a combined and a sliced plan.

    S5-05: after generation every emitted plan (combined plan, all sliced sub-plans and
    the optional ``retry_gap`` plan) must have a pairwise distinct ``batch_id``. A
    custom ``retry_batch_id`` that collides with a sliced sub-plan id such as
    ``<batch_id>-update-001`` (or with the combined plan id) raises ``BATCH_CONFLICT``
    and no plan is returned.
    """
    base_batch = _batch_id(batch_id)
    if cohort is not None:
        P.require(isinstance(cohort, str) and cohort in BASE_COHORTS, "COHORT")
    if shard_size is not None:
        P.require(type(shard_size) is int and shard_size >= 1, "SHARD_SIZE")
    P.require(type(update_html_policy) is str and
              update_html_policy in UPDATE_HTML_POLICIES, "UPDATE_HTML_POLICY")
    excl_html_ids = _load_exclude_ids(exclude_html_appids)
    catalog = _catalog(catalog_ids)
    catalog_set = set(catalog)
    selected = normalized = None
    if gap_filter is not None:
        selected, normalized = _gap_filter(gap_filter)
    skip_html_db = set()
    db = _connect_readonly(db_path)
    try:
        names = {row["name"] for row in db.execute("SELECT name FROM sqlite_master")}
        P.require({"registry", "admissions", "stage_status"} <= names, "PLAN_DB_SHAPE")
        registry = [(row["appid"], row["next_queue"], row["decision"]) for row in
                    db.execute("SELECT appid,next_queue,decision FROM registry ORDER BY appid")]
        admitted = [row[0] for row in db.execute(
            "SELECT appid FROM admissions ORDER BY appid")]
        if "gaps" in names:
            gap_rows = [(row["appid"], row["stage"], row["arg"], row["status"],
                         row["failure"]) for row in db.execute(
                "SELECT appid,stage,arg,status,failure FROM gaps ORDER BY appid,stage,arg")]
        else:
            gap_rows = [(row["appid"], row["stage"], row["arg"], row["status"],
                         row["failure"]) for row in db.execute(
                "SELECT appid,stage,arg,status,failure FROM stage_status "
                "WHERE status!='OK' ORDER BY appid,stage,arg")]
        if update_html_policy != "all":
            P.require({"batches", "requests"} <= names, "PLAN_DB_SHAPE")
            ss_cols = {row[1] for row in db.execute("PRAGMA table_info(stage_status)")}
            P.require("last_good_batch" in ss_cols, "PLAN_DB_SHAPE")
            if update_html_policy == "skip_auth":
                skip_html_db.update(int(row[0]) for row in db.execute(
                    "SELECT s.appid FROM stage_status s "
                    "JOIN batches b ON b.batch_id=s.last_good_batch "
                    "WHERE s.stage='html' AND s.arg='english' AND b.protocol=?",
                    (PROTOCOL_AUTH,)))
            else:
                skip_html_db.update(int(row[0]) for row in db.execute(
                    "SELECT s.appid FROM stage_status s "
                    "LEFT JOIN batches b ON b.batch_id=s.last_good_batch "
                    "WHERE s.stage='html' AND s.arg='english' "
                    "AND (s.status='OK' OR b.protocol=?)",
                    (PROTOCOL_AUTH,)))
            excl_marks = ",".join("?" * len(DEFAULT_AUTH_EXCLUDE_FAILURES))
            skip_html_db.update(int(row[0]) for row in db.execute(
                f"SELECT appid FROM stage_status "
                f"WHERE stage='html' AND arg='english' AND failure IN ({excl_marks})",
                DEFAULT_AUTH_EXCLUDE_FAILURES))
            skip_html_db.update(
                _historical_auth_excluded(db, DEFAULT_AUTH_EXCLUDE_FAILURES))
    finally:
        db.close()

    registry_ids = {appid for appid, _, _ in registry}
    admitted_set = set(admitted)
    P.require(admitted_set <= registry_ids, "PLAN_DB_SHAPE")
    update_ids = sorted(admitted_set)
    skip_html_ids = (skip_html_db | excl_html_ids) & admitted_set
    rescan_ids, excluded, unclassified = [], [], []
    never_started = set()
    for appid, queue, decision in registry:
        if appid in admitted_set:
            continue
        if queue == "rescan":
            rescan_ids.append(appid)
        elif queue == "excluded":
            excluded.append(dict(appid=appid, decision=decision))
        elif queue == "new" and decision == "not_started":
            never_started.add(appid)
        else:
            unclassified.append(dict(appid=appid, next_queue=queue, decision=decision))
    new_ids = sorted(appid for appid in catalog
                     if appid not in registry_ids or appid in never_started)
    absent = sorted(registry_ids - catalog_set)

    tokens_by_appid = defaultdict(set)
    if selected is not None:
        for row in gap_rows:
            if all(row[GAP_COLUMNS[key]] in values for key, values in selected.items()):
                token = GAP_TOKENS.get((row[1], row[2]))
                P.require(token is not None, "GAP_UNSUPPORTED")
                tokens_by_appid[row[0]].add(token)
    retry_ids = sorted(tokens_by_appid)
    base_sets = {"update": set(update_ids), "rescan": set(rescan_ids), "new": set(new_ids)}
    overlaps = {appid: tuple(cohort for cohort in BASE_COHORTS
                             if appid in base_sets[cohort]) for appid in retry_ids}

    skip_targets = list(L.UPDATE_SKIP_HTML_TARGETS)
    cohorts = {
        "update": tuple(
            _item(n, appid, "update", force_full=1,
                  target_stages=(list(skip_targets) if appid in skip_html_ids else None))
            for n, appid in enumerate(update_ids, 1)),
        "rescan": tuple(_item(n, appid, "rescan")
                        for n, appid in enumerate(rescan_ids, 1)),
        "new": tuple(_item(n, appid, "new") for n, appid in enumerate(new_ids, 1)),
        "retry_gap": tuple(
            _item(n, appid, "retry_gap",
                  target_stages=[t for t in TOKEN_ORDER if t in tokens_by_appid[appid]],
                  overlaps=list(overlaps[appid]))
            for n, appid in enumerate(retry_ids, 1)),
    }
    counts = {cohort: len(cohorts[cohort])
              for cohort in ("update", "rescan", "new", "retry_gap")}
    source = dict(registry_rows=len(registry), admissions=len(update_ids),
                  catalog_total=len(catalog), absent_from_catalog=len(absent),
                  excluded=len(excluded), unclassified=len(unclassified))

    incremental = None
    shards = ()
    if cohort is None and shard_size is None:
        regular_items = [item for name in BASE_COHORTS for item in cohorts[name]]
        if regular_items:
            document = dict(
                schema=PLAN_SCHEMA, kind="incremental", batch_id=base_batch,
                mode="incremental", source=source,
                counts={name: counts[name] for name in BASE_COHORTS},
                excluded=excluded, unclassified=unclassified, items=regular_items,
            )
            incremental = _plan(document)
    else:
        selected = BASE_COHORTS if cohort is None else (cohort,)
        plans = []
        for name in selected:
            items = cohorts[name]
            if not items:
                continue
            size = len(items) if shard_size is None else shard_size
            shard_total = math.ceil(len(items) / size)
            for index in range(1, shard_total + 1):
                chunk = items[(index - 1) * size:index * size]
                chunk_items = [dict(item, ordinal=position)
                               for position, item in enumerate(chunk, 1)]
                sub_batch = _batch_id(f"{base_batch}-{name}-{index:03d}")
                document = dict(
                    schema=PLAN_SCHEMA, kind="incremental", batch_id=sub_batch,
                    mode="incremental", source=source,
                    counts={key: (len(chunk_items) if key == name else 0)
                            for key in BASE_COHORTS},
                    shard_cohort=name, shard_index=index, shard_total=shard_total,
                    shard_size=size, excluded=excluded, unclassified=unclassified,
                    items=chunk_items,
                )
                plans.append(_plan(document))
        shards = tuple(plans)
    retry_gap = None
    if retry_ids:
        gap_batch = _batch_id(f"{base_batch}-gaps" if retry_batch_id is None
                              else retry_batch_id)
        document = dict(
            schema=PLAN_SCHEMA, kind="retry_gap", batch_id=gap_batch, mode="retry_gap",
            filter=normalized, counts={"retry_gap": counts["retry_gap"]},
            overlaps=[dict(appid=appid, also_in=list(overlaps[appid]))
                      for appid in retry_ids],
            items=list(cohorts["retry_gap"]),
        )
        retry_gap = _plan(document)
    # S5-05: every plan emitted by one planning pass (combined plan, all sliced
    # sub-plans and the optional retry_gap plan) must carry a distinct batch_id. A
    # custom retry_batch_id can otherwise collide with a sliced sub-plan id such as
    # "<batch_id>-update-001"; refuse the whole pass before any plan is returned/written.
    emitted = ([incremental] if incremental is not None else []) + list(shards) + (
        [retry_gap] if retry_gap is not None else [])
    batch_ids = [plan.batch_id for plan in emitted]
    P.require(len(batch_ids) == len(set(batch_ids)), "BATCH_CONFLICT")
    return IncrementalPlan(cohorts=cohorts, excluded=tuple(excluded),
                           unclassified=tuple(unclassified),
                           absent_from_catalog=tuple(absent), overlaps=overlaps,
                           counts=counts, source=source, gap_filter=normalized,
                           incremental=incremental, retry_gap=retry_gap, shards=shards)


def plan_benchmark_cohorts(catalog_ids, seeds, size_per_tier, *, exclude=(),
                           exclude_s1=False, batch_prefix="bench"):
    """Draw three disjoint fixed-seed cohorts for the 1/2/4-way benchmark batches.

    ``seeds`` is either a mapping ``{1: seed1, 2: seed2, 4: seed4}`` or a three-item
    sequence in tier order.  Tiers are drawn in order 1, 2, 4 from the remaining
    candidates so the three groups never overlap.  ``exclude`` removes explicit IDs and
    ``exclude_s1=True`` also removes the signed S1-local random draw
    (``random.Random(ledger.SEED).sample(sorted_ids, ledger.SAMPLE)``) to keep the
    benchmark independent of the earlier sample.
    """
    ids = _catalog(catalog_ids)
    P.require(type(size_per_tier) is int and size_per_tier >= 1, "COHORT_SIZE")
    if isinstance(seeds, Mapping):
        P.require(set(seeds) == set(TIERS), "SEEDS")
        seed_map = {tier: seeds[tier] for tier in TIERS}
    elif isinstance(seeds, (list, tuple)):
        P.require(len(seeds) == len(TIERS), "SEEDS")
        seed_map = dict(zip(TIERS, seeds))
    else:
        raise P.Invalid("SEEDS")
    P.require(all(type(seed) is int for seed in seed_map.values()), "SEEDS")
    excluded = set(exclude)
    P.require(all(type(i) is int and i > 0 for i in excluded), "EXCLUDE_IDS")
    pool = [appid for appid in ids if appid not in excluded]
    if exclude_s1:
        P.require(len(ids) >= L.SAMPLE, "CATALOG_INCOMPLETE")
        s1 = set(random.Random(L.SEED).sample(list(ids), L.SAMPLE))
        pool = [appid for appid in pool if appid not in s1]
    P.require(len(pool) >= size_per_tier * len(TIERS), "COHORT_SIZE")
    remaining = list(pool)
    plans = []
    for tier in TIERS:
        picked = random.Random(seed_map[tier]).sample(remaining, size_per_tier)
        chosen = set(picked)
        remaining = [appid for appid in remaining if appid not in chosen]
        batch_id = _batch_id(f"{batch_prefix}-c{tier}")
        cohort = f"bench_c{tier}"
        document = dict(
            schema=PLAN_SCHEMA, kind="bench", batch_id=batch_id, mode="bench",
            tier=tier, cohort=cohort, seed=seed_map[tier], size=size_per_tier,
            catalog_total=len(ids), pool_total=len(pool), exclude_s1=bool(exclude_s1),
            items=[_item(n, appid, cohort) for n, appid in enumerate(picked, 1)],
        )
        plans.append(_plan(document))
    return plans


def load_appid_file(path):
    """Load AppIDs for ``--exclude-appids`` from JSON or plain integer text.

    Accepted file shapes: JSON list of ints, JSON object with ``appids`` list,
    or plain text integers separated by whitespace/commas (lines starting with
    ``#`` are treated as comments). Returns sorted unique positive ints.
    """
    file = Path(path)
    P.require(file.is_file(), "EXCLUDE_FILE_MISSING")
    try:
        raw = file.read_bytes()
        P.require(len(raw) <= 16 * 1024 * 1024, "EXCLUDE_FILE_SIZE")
        text = raw.decode("utf-8-sig")
    except (OSError, UnicodeError):
        raise P.Invalid("EXCLUDE_FILE") from None
    stripped = text.lstrip()
    if stripped.startswith("["):
        try:
            obj = json.loads(text)
        except ValueError:
            raise P.Invalid("EXCLUDE_FILE") from None
        ids = obj
    elif stripped.startswith("{"):
        try:
            obj = json.loads(text)
        except ValueError:
            raise P.Invalid("EXCLUDE_FILE") from None
        P.require(isinstance(obj, dict) and isinstance(obj.get("appids"), list),
                  "EXCLUDE_FILE")
        ids = obj["appids"]
    else:
        ids = []
        for line in text.splitlines():
            line = line.split("#", 1)[0]
            for tok in re.split(r"[\s,;]+", line.strip()):
                if not tok:
                    continue
                P.require(tok.isdigit(), "EXCLUDE_FILE")
                ids.append(int(tok))
    P.require(isinstance(ids, list) and
              all(type(i) is int and i > 0 for i in ids), "EXCLUDE_FILE")
    return sorted(set(ids))


def _norm_str_codes(value, code, default=()):
    if value is None:
        values = list(default)
    elif isinstance(value, str):
        values = [part.strip() for part in value.split(",") if part.strip()]
    elif isinstance(value, (list, tuple, set, frozenset)):
        values = []
        for item in value:
            P.require(type(item) is str, code)
            for part in item.split(","):
                if part.strip():
                    values.append(part.strip())
    else:
        raise P.Invalid(code)
    return sorted(set(values))


def _norm_date_str(value):
    P.require(value is not None, "PLAN_DATE_REQUIRED")
    P.require(isinstance(value, str) and
              re.fullmatch(r"(?:\d{8}|\d{4}-\d{2}-\d{2})", value), "PLAN_DATE")
    fmt = "%Y%m%d" if "-" not in value else "%Y-%m-%d"
    try:
        moment = datetime.strptime(value, fmt)
    except ValueError:
        raise P.Invalid("PLAN_DATE") from None
    return moment.strftime("%Y%m%d")


def plan_retry_gap(db_path, *, stage="html", admitted_only=True,
                   failures=("HTTP_302",), exclude_failures=DEFAULT_AUTH_EXCLUDE_FAILURES,
                   exclude_appids=(), appids=None, limit=None, shard_size=None,
                   wave="w1", date_str=None, shard_offset=0,
                   include_not_started=True, refresh_auth_ok=False):
    """Offline reusable ``retry_gap`` planner and deterministic shard cutter.

    CLI equivalent: ``verify.py plan --retry-gap --db <steam.sqlite>
    [--failure HTTP_302] [--exclude-appids <file>] [--appids <csv>]
    [--limit N] [--shard-size N] --wave <wave> --date <YYYYMMDD>
    [--refresh-auth-ok] [--out-dir <dir>]``.

    * Opens ``db_path`` read-only and immutable (``mode=ro&immutable=1``,
      ``PRAGMA query_only=ON``); never writes to it or creates -wal/-shm files,
      and never requires ``--catalog``.
    * Selects distinct AppIDs from ``gaps`` where ``stage='html'`` joined to
      ``admissions`` when ``admitted_only=True`` (default). A candidate is picked
      when at least one html gap row has ``failure`` in ``failures`` (default
      ``('HTTP_302',)``), or when ``include_not_started=True`` (default) and it has
      a ``NOT_STARTED`` html row (so unsent items from a stopped shard re-enter).
    * When ``refresh_auth_ok=True`` (default ``False``), also includes titles whose
      ``stage_status`` (``html/english``) is ``status='OK'`` with ``last_good_batch``
      from ``rv-s1-b0.2`` (restricted to ``admissions`` when ``admitted_only=True``),
      so a user-authorized stock tag refresh can slice them into ``retry_gap`` shards.
      When ``False``, output bytes and ``plan_sha256`` remain byte-identical.
    * Items whose html gap ``failure`` is in ``exclude_failures`` (default
      ``('SITE_ERROR', 'REDIRECT_OTHER', 'HTTP_404')``) — or that ever recorded a
      failure in ``exclude_failures`` on ``stage='html'`` in a historical ``rv-s1-b0.2``
      batch (``requests JOIN batches``) — are never picked by default, and
      ``exclude_appids`` (AppID iterable or path to an exclusion file) plus ``appids``
      (optional subset) are applied deterministically.
    * Results are sorted ascending by AppID, optionally truncated to ``limit``,
      and sliced into ``shard_size``-sized canonical ``rv-steam-plan-1`` documents
      (``kind='retry_gap'``, ``mode='retry_gap'``, ``protocol='rv-s1-b0.2'``,
      ``target_stages=['html']``). Batch names are
      ``steam-<wave>-auth-<YYYYMMDD>-p-<NNN>`` starting at ``shard_offset + 1``.
      Same DB + same parameters always produce byte-identical plans and hashes.
    * Returns ``list[Plan]`` (empty list when nothing is selected). Each plan is
      accepted directly by ``collect.load_plan`` / ``collect.validate_plan`` and
      ``package.seal_shard`` with an ``rv-s1-b0.2`` ``BatchConfig``.
    """
    P.require(stage == "html", "TARGET_STAGES")
    P.require(type(admitted_only) is bool and type(include_not_started) is bool and
              type(refresh_auth_ok) is bool, "BOOL_PARAM")
    failure_list = _norm_str_codes(failures, "FAILURE_LIST", ("HTTP_302",))
    exclude_failure_list = _norm_str_codes(exclude_failures, "FAILURE_LIST",
                                           DEFAULT_AUTH_EXCLUDE_FAILURES)
    failure_set = set(failure_list)
    exclude_failure_set = set(exclude_failure_list)

    excl_ids = _load_exclude_ids(exclude_appids)

    appids_set = None
    if appids is not None:
        if isinstance(appids, str):
            parts = [p.strip() for p in appids.split(",") if p.strip()]
            try:
                appids_set = {int(p) for p in parts}
            except ValueError:
                raise P.Invalid("EXCLUDE_IDS") from None
        else:
            try:
                appids_set = set(appids)
            except TypeError:
                raise P.Invalid("EXCLUDE_IDS") from None
        P.require(all(type(i) is int and i > 0 for i in appids_set), "EXCLUDE_IDS")

    P.require(limit is None or (type(limit) is int and limit >= 1), "LIMIT")
    P.require(shard_size is None or (type(shard_size) is int and shard_size >= 1),
              "SHARD_SIZE")
    P.require(type(shard_offset) is int and shard_offset >= 0, "SHARD_OFFSET")
    P.require(isinstance(wave, str) and
              re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9-]{0,15}", wave), "WAVE")
    ymd = _norm_date_str(date_str)

    hist_excluded = set()
    auth_ok_ids = set()
    db = _connect_readonly(db_path)
    try:
        names = {row["name"] for row in db.execute("SELECT name FROM sqlite_master")}
        P.require({"gaps", "admissions"} <= names, "PLAN_DB_SHAPE")
        join_sql = ("JOIN admissions a ON a.appid=g.appid" if admitted_only
                    else "LEFT JOIN admissions a ON a.appid=g.appid")
        gaps_by_appid = defaultdict(list)
        for row in db.execute(
                f"SELECT g.appid AS appid, g.failure AS failure, g.status AS status "
                f"FROM gaps g {join_sql} WHERE g.stage='html'"):
            gaps_by_appid[int(row["appid"])].append((row["failure"], row["status"]))
        if exclude_failure_set and {"requests", "batches"} <= names:
            hist_excluded = _historical_auth_excluded(db, exclude_failure_set)
        if refresh_auth_ok:
            P.require({"stage_status", "batches"} <= names, "PLAN_DB_SHAPE")
            ss_cols = {row[1] for row in db.execute("PRAGMA table_info(stage_status)")}
            P.require("last_good_batch" in ss_cols, "PLAN_DB_SHAPE")
            adm_join = "JOIN admissions a ON a.appid=s.appid" if admitted_only else ""
            auth_ok_ids = {
                int(row[0]) for row in db.execute(
                    f"SELECT s.appid FROM stage_status s {adm_join} "
                    f"JOIN batches b ON b.batch_id=s.last_good_batch "
                    f"WHERE s.stage='html' AND s.arg='english' "
                    f"AND s.status='OK' AND b.protocol=?",
                    (PROTOCOL_AUTH,))
            }
    finally:
        db.close()

    selected_set = set()
    for appid, rows in gaps_by_appid.items():
        if appid in excl_ids or appid in hist_excluded:
            continue
        if appids_set is not None and appid not in appids_set:
            continue
        gap_failures = {f for f, _ in rows}
        if gap_failures & exclude_failure_set:
            continue
        hit = bool(gap_failures & failure_set)
        if not hit and include_not_started:
            hit = any(f == "NOT_STARTED" or s == "NOT_STARTED" for f, s in rows)
        if hit:
            selected_set.add(appid)
    if refresh_auth_ok:
        for appid in auth_ok_ids:
            if appid in excl_ids or appid in hist_excluded:
                continue
            if appids_set is not None and appid not in appids_set:
                continue
            if appid in gaps_by_appid:
                gap_failures = {f for f, _ in gaps_by_appid[appid]}
                if gap_failures & exclude_failure_set:
                    continue
            selected_set.add(appid)
    selected = sorted(selected_set)
    if limit is not None:
        selected = selected[:limit]

    plans = []
    if not selected:
        return plans
    size = len(selected) if shard_size is None else shard_size
    shard_total = math.ceil(len(selected) / size)
    filter_doc = dict(
        stage="html", arg="english", admitted_only=bool(admitted_only),
        failure=failure_list, exclude_failures=exclude_failure_list,
        exclude_appids=sorted(excl_ids),
        include_not_started=bool(include_not_started))
    if refresh_auth_ok:
        filter_doc["refresh_auth_ok"] = True
    for position in range(1, shard_total + 1):
        chunk = selected[(position - 1) * size:position * size]
        nnn = shard_offset + position
        batch_id = _batch_id(f"steam-{wave}-auth-{ymd}-p-{nnn:03d}")
        items = [_item(n, appid, "retry_gap", force_full=0, target_stages=["html"])
                 for n, appid in enumerate(chunk, 1)]
        document = dict(
            schema=PLAN_SCHEMA, kind="retry_gap", batch_id=batch_id,
            mode="retry_gap", protocol=PROTOCOL_AUTH, cohort="retry_gap",
            filter=filter_doc, counts={"retry_gap": len(items)},
            shard_index=position, shard_total=shard_total,
            shard_size=size, count=len(items), items=items,
        )
        plans.append(_plan(document))
    batch_ids = [p.batch_id for p in plans]
    P.require(len(batch_ids) == len(set(batch_ids)), "BATCH_CONFLICT")
    return plans
