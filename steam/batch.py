"""Frozen batch authorization config for production runs. No network, no credentials.

A batch is described by one JSON authorization file. Missing or malformed fields are
rejected with a fixed reason code; nothing is silently defaulted except ``interrupt_at``
which is optional and defaults to ``None``. ``config_sha256`` is the SHA-256 of the
canonical JSON (sorted keys, compact separators, UTF-8) of the normalized fields, so
the same authorization always hashes to the same value on any machine.
"""
from __future__ import annotations

import json
import math
import os
import re
import sys
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path

from . import ALLOWED_PROTOCOLS, PROTOCOL, PROTOCOL_AUTH
from .protocol import Invalid, digest, packed, require

# "catalog" is the plan-less 0-sample pure directory snapshot batch: fetch_catalog must
# be true, include_anchors false and no plan may be authorized.
MODES = ("sample", "shard", "incremental", "retry_gap", "bench", "catalog")
CONCURRENCIES = (1, 2, 4)
HARD_CONCURRENCY = 4
HARD_MAX_CALLS = 20000
MAX_WINDOW_SECONDS = 86400
MIN_RESERVE_SECONDS = 40
MAX_GAP_SECONDS = 3600.0
SEQ_WIDTH = 6
BATCH_ID_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,63}")
SHA256_RE = re.compile(r"[0-9a-f]{64}")

# Every key that must be present in the authorization JSON. ``interrupt_at`` is the only
# optional key (absent means None).
REQUIRED_FIELDS = (
    "batch_id", "mode", "valid_from_utc", "valid_until_utc", "max_calls",
    "window_seconds", "reserve_seconds", "concurrency", "review_min_gap_s",
    "store_min_gap_s", "plan_path", "plan_sha256", "fetch_catalog", "include_anchors",
)
OPTIONAL_FIELDS = ("interrupt_at",)
ALL_FIELDS = REQUIRED_FIELDS + OPTIONAL_FIELDS


def _is_int(value):
    return type(value) is int


def _is_number(value):
    return type(value) in (int, float) and math.isfinite(value)


def _utc(value):
    """Parse an explicit UTC timestamp and return (canonical text, epoch seconds)."""
    require(isinstance(value, str) and value.strip(), "CONFIG_TYPE")
    text = value.strip()
    try:
        moment = datetime.fromisoformat(text.replace("Z", "+00:00") if text.endswith("Z") else text)
    except ValueError:
        raise Invalid("CONFIG_WINDOW") from None
    require(moment.tzinfo is not None and moment.utcoffset() == timedelta(0),
            "CONFIG_WINDOW")
    moment = moment.astimezone(timezone.utc)
    canonical = moment.isoformat().replace("+00:00", "Z")
    return canonical, moment.timestamp()


@dataclass(frozen=True, slots=True)
class BatchConfig:
    """Immutable, auditable batch authorization."""

    batch_id: str
    mode: str
    valid_from_utc: str
    valid_until_utc: str
    max_calls: int
    window_seconds: int
    reserve_seconds: int
    concurrency: int
    review_min_gap_s: float
    store_min_gap_s: float
    interrupt_at: int | None
    plan_path: str | None
    plan_sha256: str | None
    fetch_catalog: bool
    include_anchors: bool
    protocol: str = PROTOCOL
    config_json: str = field(init=False, repr=False, compare=False)
    config_sha256: str = field(init=False, repr=False)
    valid_from_epoch: float = field(init=False, repr=False, compare=False)
    valid_until_epoch: float = field(init=False, repr=False, compare=False)

    def __post_init__(self):
        # Direct construction is validated too, so no caller can bypass the hard caps.
        require(isinstance(self.batch_id, str) and BATCH_ID_RE.fullmatch(self.batch_id)
                and ".." not in self.batch_id and not self.batch_id.endswith(".once"),
                "CONFIG_BATCH_ID")
        require(type(self.mode) is str and self.mode in MODES, "CONFIG_MODE")
        from_text, from_epoch = _utc(self.valid_from_utc)
        until_text, until_epoch = _utc(self.valid_until_utc)
        require(from_epoch < until_epoch, "CONFIG_WINDOW")
        require(_is_int(self.max_calls) and 1 <= self.max_calls <= HARD_MAX_CALLS,
                "CONFIG_MAX_CALLS")
        require(_is_int(self.reserve_seconds), "CONFIG_TYPE")
        require(self.reserve_seconds >= MIN_RESERVE_SECONDS, "CONFIG_RESERVE")
        require(_is_int(self.window_seconds) and 0 < self.window_seconds <= MAX_WINDOW_SECONDS,
                "CONFIG_WINDOW_SECONDS")
        require(self.window_seconds > self.reserve_seconds, "CONFIG_WINDOW_SECONDS")
        require(_is_int(self.concurrency), "CONFIG_TYPE")
        require(self.concurrency in CONCURRENCIES, "CONFIG_CONCURRENCY")
        for value in (self.review_min_gap_s, self.store_min_gap_s):
            require(type(value) in (int, float), "CONFIG_TYPE")
            require(math.isfinite(value) and 0 < value <= MAX_GAP_SECONDS, "CONFIG_GAP")
        if self.interrupt_at is not None:
            require(_is_int(self.interrupt_at), "CONFIG_TYPE")
            require(1 <= self.interrupt_at <= self.max_calls, "CONFIG_INTERRUPT")
        require(self.plan_path is None or
                (type(self.plan_path) is str and 0 < len(self.plan_path) <= 1024),
                "CONFIG_PLAN")
        require(self.plan_sha256 is None or
                (type(self.plan_sha256) is str and SHA256_RE.fullmatch(self.plan_sha256)),
                "CONFIG_PLAN")
        require((self.plan_path is None) == (self.plan_sha256 is None), "CONFIG_PLAN")
        require(type(self.fetch_catalog) is bool, "CONFIG_TYPE")
        require(type(self.include_anchors) is bool, "CONFIG_TYPE")
        if self.mode == "catalog":
            # Pure directory snapshot batch: catalog pages only, never samples or anchors.
            require(self.fetch_catalog is True and self.include_anchors is False and
                    self.plan_path is None and self.plan_sha256 is None, "CONFIG_CATALOG")
        # Normalize before hashing so the same authorization hashes identically whether
        # timestamps used "Z" or "+00:00" and whether gaps were written as ints or floats.
        object.__setattr__(self, "valid_from_utc", from_text)
        object.__setattr__(self, "valid_until_utc", until_text)
        object.__setattr__(self, "valid_from_epoch", from_epoch)
        object.__setattr__(self, "valid_until_epoch", until_epoch)
        object.__setattr__(self, "review_min_gap_s", float(self.review_min_gap_s))
        object.__setattr__(self, "store_min_gap_s", float(self.store_min_gap_s))
        # Protocol tag: absent from canonical bytes for rv-s1-b0.1 (zero drift),
        # written into the canonical body for rv-s1-b0.2 only.
        require(type(self.protocol) is str and self.protocol in ALLOWED_PROTOCOLS,
                "CONFIG_PROTOCOL")
        if self.protocol == PROTOCOL_AUTH:
            # Windows-local, single-threaded html-only retry_gap channel.
            require(os.name == "nt" and sys.platform == "win32", "CONFIG_PROTOCOL")
            require(self.mode == "retry_gap", "CONFIG_PROTOCOL")
            require(self.concurrency == 1, "CONFIG_PROTOCOL")
            require(self.fetch_catalog is False and self.include_anchors is False,
                    "CONFIG_PROTOCOL")
            require(self.store_min_gap_s >= 2.6, "CONFIG_PROTOCOL")
        canonical = packed(self.body()).decode("utf-8")
        object.__setattr__(self, "config_json", canonical)
        object.__setattr__(self, "config_sha256", digest(canonical.encode("utf-8")))

    def body(self):
        body = {name: getattr(self, name) for name in ALL_FIELDS}
        if self.protocol != PROTOCOL:
            body["protocol"] = self.protocol
        return body

    def to_dict(self):
        return self.body()

    @property
    def sha256(self):
        return self.config_sha256

    def check_window(self, now):
        """Raise GRANT_WINDOW unless ``now`` sits inside the authorized UTC window."""
        require(self.valid_from_epoch <= now <= self.valid_until_epoch, "GRANT_WINDOW")

    @classmethod
    def from_dict(cls, raw):
        require(isinstance(raw, dict), "CONFIG_TYPE")
        extra = set(raw) - set(ALL_FIELDS) - {"protocol"}
        require(not extra, "CONFIG_UNKNOWN")
        missing = set(REQUIRED_FIELDS) - set(raw)
        require(not missing, "CONFIG_MISSING")
        protocol = raw.get("protocol", PROTOCOL)
        require(type(protocol) is str and protocol in ALLOWED_PROTOCOLS,
                "CONFIG_PROTOCOL")
        values = {}
        values["protocol"] = protocol
        require(type(raw["batch_id"]) is str, "CONFIG_TYPE")
        require(BATCH_ID_RE.fullmatch(raw["batch_id"]) and ".." not in raw["batch_id"]
                and not raw["batch_id"].endswith(".once"), "CONFIG_BATCH_ID")
        values["batch_id"] = raw["batch_id"]
        require(type(raw["mode"]) is str, "CONFIG_TYPE")
        require(raw["mode"] in MODES, "CONFIG_MODE")
        values["mode"] = raw["mode"]
        values["valid_from_utc"] = raw["valid_from_utc"]
        values["valid_until_utc"] = raw["valid_until_utc"]
        for name in ("valid_from_utc", "valid_until_utc"):
            require(type(raw[name]) is str, "CONFIG_TYPE")
        require(_is_int(raw["max_calls"]), "CONFIG_TYPE")
        require(1 <= raw["max_calls"] <= HARD_MAX_CALLS, "CONFIG_MAX_CALLS")
        values["max_calls"] = raw["max_calls"]
        for name in ("window_seconds", "reserve_seconds", "concurrency"):
            require(_is_int(raw[name]), "CONFIG_TYPE")
        values["window_seconds"] = raw["window_seconds"]
        values["reserve_seconds"] = raw["reserve_seconds"]
        values["concurrency"] = raw["concurrency"]
        for name in ("review_min_gap_s", "store_min_gap_s"):
            require(type(raw[name]) in (int, float), "CONFIG_TYPE")
            require(math.isfinite(raw[name]) and 0 < raw[name] <= MAX_GAP_SECONDS,
                    "CONFIG_GAP")
            values[name] = float(raw[name])
        interrupt = raw.get("interrupt_at", None)
        if interrupt is not None:
            require(_is_int(interrupt), "CONFIG_TYPE")
            require(1 <= interrupt <= max(raw["max_calls"], 0), "CONFIG_INTERRUPT")
        values["interrupt_at"] = interrupt
        for name in ("plan_path", "plan_sha256"):
            require(name in raw, "CONFIG_MISSING")
            value = raw[name]
            require(value is None or type(value) is str, "CONFIG_TYPE")
            values[name] = value
        values["plan_sha256"] = raw["plan_sha256"]
        require((raw["plan_path"] is None) == (raw["plan_sha256"] is None), "CONFIG_PLAN")
        if raw["mode"] == "catalog":
            # Reject a stray plan_path before the plan-less normalization below drops it.
            require(raw["plan_path"] is None, "CONFIG_CATALOG")
        if raw["plan_sha256"] is not None:
            require(bool(SHA256_RE.fullmatch(raw["plan_sha256"])), "CONFIG_PLAN")
            values["plan_path"] = raw["plan_path"]
            require(0 < len(raw["plan_path"]) <= 1024, "CONFIG_PLAN")
        else:
            values["plan_path"] = None
        for name in ("fetch_catalog", "include_anchors"):
            require(type(raw[name]) is bool, "CONFIG_TYPE")
            values[name] = raw[name]
        return cls(**values)

    @classmethod
    def from_json(cls, text):
        def strict_pairs(pairs):
            obj = dict(pairs)
            require(len(obj) == len(pairs), "CONFIG_JSON")
            return obj
        try:
            raw = json.loads(text, object_pairs_hook=strict_pairs)
        except Invalid:
            raise
        except (ValueError, TypeError, RecursionError):
            raise Invalid("CONFIG_JSON") from None
        return cls.from_dict(raw)

    @classmethod
    def from_file(cls, path):
        path = Path(path)
        require(path.is_file(), "CONFIG_FILE")
        try:
            raw = path.read_bytes()
        except OSError:
            raise Invalid("CONFIG_FILE") from None
        require(len(raw) <= 65536, "CONFIG_FILE")
        try:
            text = raw.decode("utf-8")
        except UnicodeDecodeError:
            raise Invalid("CONFIG_JSON") from None
        return cls.from_json(text)

    load = from_file


def load(path):
    """Module-level convenience alias for ``BatchConfig.from_file``."""
    return BatchConfig.from_file(path)
