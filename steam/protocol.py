"""Deterministic request definitions and parsers. No network or secrets here."""
from __future__ import annotations

import hashlib
import json
import re
from datetime import date, datetime, timezone
from html.parser import HTMLParser
from urllib.parse import urlencode, urlsplit

from . import ALLOWED_PROTOCOLS, PROTOCOL, PROTOCOL_AUTH

API = "api.steampowered.com"
STORE = "store.steampowered.com"
CATALOG = "/IStoreService/GetAppList/v1/"
REVIEWS = "/IUserReviewsService/GetAppReviews/v1/"
LANGS = ("all", "english", "schinese")
PAGE = 50000


class Invalid(ValueError):
    """A fixed, non-sensitive reason code. Never include response text."""


def require(condition, code="BAD_STRUCTURE"):
    if not condition:
        raise Invalid(code)


def packed(value):
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"),
                      sort_keys=True, allow_nan=False).encode("utf-8")


def digest(data):
    return hashlib.sha256(data).hexdigest()


def iso(ts):
    return datetime.fromtimestamp(ts, timezone.utc).isoformat(timespec="milliseconds")


def request_spec(stage, appid, arg):
    require(type(appid) is int and appid >= (0 if stage == "catalog" else 1))
    if stage == "catalog":
        require(arg in ("page", "tail"))
        params = dict(include_games=True, include_dlc=False, include_software=False,
                      include_videos=False, include_hardware=False, last_appid=appid,
                      max_results=PAGE if arg == "page" else 32)
        return API, CATALOG, {"input_json": packed(params).decode()}
    if stage == "review":
        require(arg in LANGS)
        params = dict(appid=appid, languages=[arg], purchase_type=1,
                      filter_offtopic_activity=True, num_per_page=1)
        return API, REVIEWS, {"input_json": packed(params).decode()}
    require(arg == "english")
    if stage == "detail":
        return STORE, "/api/appdetails", {"appids": appid, "l": "english"}
    require(stage == "html")
    return STORE, f"/app/{appid}/", {"l": "english"}


def endpoint(stage, appid, arg):
    host, path, params = request_spec(stage, appid, arg)
    return host, path + "?" + urlencode(params)


def _pairs(pairs):
    obj = dict(pairs)
    require(len(obj) == len(pairs), "DUPLICATE_KEY")
    return obj


def parse_json(raw):
    try:
        value = json.loads(raw.decode("utf-8-sig"), object_pairs_hook=_pairs)
    except (UnicodeError, json.JSONDecodeError, RecursionError):
        raise Invalid("BAD_JSON") from None
    require(isinstance(value, dict))
    return value


def catalog_page(raw, cursor, arg):
    resp = parse_json(raw).get("response")
    require(isinstance(resp, dict), "CATALOG_SHAPE")
    if arg == "tail":
        require(cursor > 0 and resp == {}, "TAIL_NOT_CONFIRMED")
        return [], False
    rows = resp.get("apps")
    require(isinstance(rows, list) and 0 < len(rows) <= PAGE, "CATALOG_EMPTY")
    last = cursor
    for row in rows:
        require(isinstance(row, dict), "CATALOG_ROW")
        appid = row.get("appid")
        require(type(appid) is int and appid > last, "CATALOG_ORDER")
        require(isinstance(row.get("name"), str), "CATALOG_NAME")
        last = appid
    more = resp.get("have_more_results", False)
    require(type(more) is bool, "CATALOG_FLAG")
    require((not more and "last_appid" not in resp) or
            (type(resp.get("last_appid")) is int and resp["last_appid"] == last),
            "CATALOG_CURSOR")
    return rows, more


def summary(raw):
    resp = parse_json(raw).get("response")
    require(isinstance(resp, dict) and isinstance(resp.get("query_summary"), dict),
            "NO_SUMMARY")
    counts = {key: resp["query_summary"].get(key)
              for key in ("total_reviews", "total_positive", "total_negative")}
    require(all(type(n) is int and n >= 0 for n in counts.values()), "BAD_COUNTS")
    require(counts["total_positive"] + counts["total_negative"] ==
            counts["total_reviews"], "COUNTS_CONFLICT")
    return counts


def admission(all_count, english=None, schinese=None):
    if all_count is None:
        return "unknown"
    if all_count < 100:
        return "rescan"
    if all_count >= 200:
        return "all"
    if english is not None and english >= 100:
        return "english"
    if schinese is not None and schinese >= 100:
        return "schinese"
    return "unknown" if english is None or schinese is None else "rescan"


def details(raw, appid):
    item = parse_json(raw).get(str(appid))
    require(isinstance(item, dict), "DETAIL_ID")
    require(item.get("success") is True, "DETAIL_UNAVAILABLE")
    d = item.get("data")
    require(isinstance(d, dict) and type(d.get("steam_appid")) is int
            and d["steam_appid"] == appid, "DETAIL_ID")
    require(isinstance(d.get("type"), str) and d["type"].strip(), "DETAIL_TYPE")
    for key in ("name", "short_description", "about_the_game", "detailed_description"):
        require(key not in d or isinstance(d[key], str), "DETAIL_FIELD")
    for key in ("genres", "categories"):
        require(isinstance(d.get(key, []), list) and all(
            isinstance(row, dict) and isinstance(row.get("description"), str)
            and type(row.get("id")) in (int, str) for row in d.get(key, [])), "TAXONOMY")
    return d


MONTHS = {month: number for number, month in enumerate(
    "jan feb mar apr may jun jul aug sep oct nov dec".split(), 1)}


def parse_release(text):
    """English dates only. Never infer a year from a quarter, TBA or a range."""
    if not isinstance(text, str):
        return None
    words = text.strip().replace(",", " ").replace(".", "").lower().split()
    try:
        if len(words) == 3 and len(words[2]) == 4:
            a, b, y = words
            if a[:3] in MONTHS and a.isalpha() and b.isdecimal():
                return date(int(y), MONTHS[a[:3]], int(b))
            if b[:3] in MONTHS and b.isalpha() and a.isdecimal():
                return date(int(y), MONTHS[b[:3]], int(a))
        if re.fullmatch(r"\d{4}-\d{2}-\d{2}", text.strip()):
            return date.fromisoformat(text.strip())
    except (ValueError, OverflowError):
        return None
    return None


def type_gate(detail, today):
    if detail["type"] != "game":
        return "non_game"
    rel = detail.get("release_date")
    if not isinstance(rel, dict):
        return "date_unknown"
    if rel.get("coming_soon") is True:
        return "unreleased"
    released = parse_release(rel.get("date"))
    if released is None or rel.get("coming_soon") is not False:
        return "date_unknown"
    if released > today:
        return "unreleased"
    if released.year < 2010:
        return "pre_2010"
    return "eligible"


class StorePage(HTMLParser):
    """Collect raw tag-anchor text and identity markers; visibility is not filtered.

    Tag anchors: every ``<a>`` whose ``class`` token list contains ``app_tag`` while
    inside a ``<div>`` region. The region opens on a ``<div>`` carrying the
    ``popular_tags`` class and closes when that ``<div>`` and every nested ``<div>``
    have ended; nested non-div markup does not change the depth. The anchor text is
    everything received between that ``<a>`` start tag and its ``</a>`` (nested inline
    markup included), whitespace-collapsed and trimmed. Empty anchors are skipped and
    at most the first 20 non-empty anchors are kept, in document order. No visibility
    rule is applied: elements hidden by ``style="display:none"``, the ``hidden``
    attribute or similar are captured like any other, so ``tags`` can contain entries a
    browser would not show. No character is specially excluded or stripped; a ``+`` is
    kept literally when it is text inside a captured ``app_tag`` anchor and never
    reaches ``tags`` when it sits outside such an anchor (for example in an add-tag
    control with another class). :func:`store_tags` then requires the captured list to
    be non-empty and free of duplicate text.

    Identity markers: ``lang`` keeps the value of the last ``html`` start tag seen;
    ``canonical`` accumulates every ``<link>`` whose ``rel`` token list contains
    ``canonical``; ``title`` accumulates the text inside ``<title>``; ``challenge`` is
    set when any element id, compared case-insensitively, is ``captcha``,
    ``captcha_entry`` or ``challenge-form``. The parser only extracts these raw values;
    acceptance and rejection rules live in :func:`store_tags`.
    """

    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.inside = 0
        self.tag = None
        self.tags = []
        self.canonical = []
        self.title = []
        self.in_title = False
        self.lang = None
        self.challenge = False

    def handle_starttag(self, name, attrs):
        attrs = dict(attrs)
        classes = (attrs.get("class") or "").split()
        if name == "html":
            self.lang = attrs.get("lang")
        if name == "link" and "canonical" in (attrs.get("rel") or "").lower().split():
            self.canonical.append(attrs.get("href") or "")
        if name == "div" and (self.inside or "popular_tags" in classes):
            self.inside += 1
        if name == "a" and self.inside and "app_tag" in classes:
            self.tag = []
        if name == "title":
            self.in_title = True
        if (attrs.get("id") or "").lower() in ("captcha", "captcha_entry", "challenge-form"):
            self.challenge = True

    def handle_data(self, text):
        if self.tag is not None:
            self.tag.append(text)
        if self.in_title:
            self.title.append(text)

    def handle_endtag(self, name):
        if name == "a" and self.tag is not None:
            text = " ".join("".join(self.tag).split())
            if text and len(self.tags) < 20:
                self.tags.append(text)
            self.tag = None
        if name == "div" and self.inside:
            self.inside -= 1
        if name == "title":
            self.in_title = False


CHALLENGE_TITLE_WORDS = ("captcha", "access denied", "too many requests", "just a moment")


def store_tags(raw, appid):
    """Extract popular tags. F6a: a normal page is recognised by its canonical link and
    tags first; the title words only flag a challenge when no normal canonical exists."""
    html = StorePage()
    try:
        html.feed(raw.decode("utf-8-sig"))
        html.close()
    except (UnicodeError, ValueError, AssertionError):
        raise Invalid("BAD_HTML") from None
    title = "".join(html.title).strip().lower()
    try:
        links = [urlsplit(url) for url in html.canonical]
    except ValueError:
        raise Invalid("HTML_ID") from None
    normal = any(u.hostname == STORE and u.path.rstrip("/").split("/")[:3] ==
                 ["", "app", str(appid)] for u in links)
    title_hit = any(x in title for x in CHALLENGE_TITLE_WORDS)
    # A challenge form always blocks; title words alone only when the page lost its
    # normal canonical identity (e.g. "Access Denied on Steam" interstitial).
    require(not html.challenge and not (title_hit and not normal), "CHALLENGE")
    require(title and b"</html" in raw.lower(), "HTML_INCOMPLETE")
    require(not html.lang or html.lang.lower().split("-")[0] == "en", "HTML_LANGUAGE")
    require(normal, "HTML_ID")
    require(html.tags and len(set(html.tags)) == len(html.tags), "TAGS_UNKNOWN")
    return html.tags


HTML_TAGS_FORMAT = "html_tags_only"
HTML_TAGS_KEYS = frozenset(("appid", "format", "lang", "tags"))
MAX_HTML_TAGS = 20


def _clean_html_tags(tags):
    require(isinstance(tags, list) and 0 < len(tags) <= MAX_HTML_TAGS,
            "HTML_TAGS_SCHEMA")
    for tag in tags:
        require(type(tag) is str and bool(tag) and tag == tag.strip()
                and " ".join(tag.split()) == tag
                and all(ord(ch) >= 0x20 for ch in tag), "HTML_TAGS_SCHEMA")
    require(len(set(tags)) == len(tags), "HTML_TAGS_SCHEMA")
    return list(tags)


def html_tags_only_bytes(appid, tags):
    """Canonical ``html_tags_only`` projection bytes (sorted keys, compact, UTF-8).

    Contains only ``appid``, ``format``, ``lang`` and ordered unique non-empty
    ``tags``: no timestamp, no digest, no raw HTML and no cookie/session field.
    """
    require(type(appid) is int and appid > 0, "HTML_TAGS_SCHEMA")
    clean = _clean_html_tags(tags)
    return packed({"appid": appid, "format": HTML_TAGS_FORMAT, "lang": "en",
                   "tags": clean})


def parse_html_tags_only(raw, appid=None):
    """Validate a canonical ``html_tags_only`` projection and return its tag list."""
    require(isinstance(raw, (bytes, bytearray)) and 0 < len(raw) <= 65536,
            "HTML_TAGS_SCHEMA")
    data = bytes(raw)
    try:
        obj = parse_json(data)
    except Invalid:
        raise Invalid("HTML_TAGS_SCHEMA") from None
    require(isinstance(obj, dict) and set(obj) == HTML_TAGS_KEYS,
            "HTML_TAGS_SCHEMA")
    require(obj["format"] == HTML_TAGS_FORMAT and obj["lang"] == "en",
            "HTML_TAGS_SCHEMA")
    require(type(obj["appid"]) is int and obj["appid"] > 0, "HTML_TAGS_SCHEMA")
    if appid is not None:
        require(type(appid) is int and obj["appid"] == appid, "HTML_TAGS_SCHEMA")
    tags = _clean_html_tags(obj["tags"])
    require(packed(obj) == data, "HTML_TAGS_SCHEMA")
    return tags


def html_tags_for_protocol(protocol, raw, appid):
    """Parse stored html evidence by protocol: b0.1 HTML vs b0.2 projection."""
    require(protocol in ALLOWED_PROTOCOLS, "PROTOCOL")
    if protocol == PROTOCOL_AUTH:
        return parse_html_tags_only(raw, appid=appid)
    return store_tags(raw, appid)


def decode(stage, appid, arg, raw, timestamp, protocol=PROTOCOL):
    """Return metadata and the permitted evidence bytes, never review bodies.

    For ``(protocol='rv-s1-b0.2', stage='html')`` ``raw`` is the stored
    ``html_tags_only`` projection, not raw HTML; decoding it returns the same
    canonical bytes so REPARSE stays idempotent. Raw b0.2 HTML responses are
    classified in memory in ``collect`` and never passed here.
    """
    require(protocol in ALLOWED_PROTOCOLS, "PROTOCOL")
    if protocol == PROTOCOL_AUTH:
        require(stage == "html", "TARGET_STAGES")
        tags = parse_html_tags_only(raw, appid=appid)
        return {"tags": len(tags)}, html_tags_only_bytes(appid, tags)
    require(raw, "EMPTY")
    if stage == "catalog":
        rows, more = catalog_page(raw, appid, arg)
        return dict(n=len(rows), last=rows[-1]["appid"] if rows else appid, more=more), raw
    if stage == "review":
        counts = summary(raw)
        return counts, packed({"response": {"query_summary": counts}})
    if stage == "detail":
        d = details(raw, appid)
        return {"gate": type_gate(d, datetime.fromtimestamp(timestamp, timezone.utc).date())}, raw
    require(stage == "html")
    return {"tags": len(store_tags(raw, appid))}, raw
