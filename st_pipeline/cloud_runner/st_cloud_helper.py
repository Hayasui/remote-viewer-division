#!/usr/bin/env python3
"""ST 首期 B3 云端纯标准库执行助手（单文件可自足运行；零第三方 import；云端不 import 本机 `st_rvd`）。

基线：ST-OFFLINE-v1.0-20261229（签认生效版 SHA-256 前 16 位 3ae3844e494c8df5 + 文末四条补记）。

职责边界（§6.2、§6.3、§6.8、§6.9）：
- 本机 `planner` 是唯一工单规划权威；云端只按工单 `tasks[]` 与 `policy.allowed_tools` 严格串行（`concurrency=1`）执行，
  不手改业务口径、不跨工单去重、不建 SQLite、不产出下游研究交付件、绝不从枚举行内 publisher_id 派生递归任务。
- 本助手自身不发起任何 HTTP/网络请求：真实云端由 LLM 调用 harness 的 ST MCP 工具，再通过 `next-task` / `record`（或
  `run --bridge-command` 外部桥）把工具结果交给本助手捕获落盘；离线测试注入 fake `caller` 与 `sleep_fn`。
- 每次实际 MCP 调用（含失败与重试）前核减 `budget_cap_calls`（<=30）硬顶，触顶即停（`stopped_reason="budget_cap"`）；
  每次调用后即时追加 `calls_ledger.jsonl`（17 字段，`call_seq` 从 1 连续递增）并原子更新 `checkpoint.json`。

子命令：
  init / next-task / record（别名 capture） / run（别名 execute，可配 --bridge-command 外部离线桥） / pack / status
"""

from __future__ import annotations

import argparse
from decimal import Decimal, InvalidOperation
import hashlib
import inspect
import json
import os
from pathlib import Path, PurePosixPath
import re
import shutil
import stat
import subprocess
import sys
import time
from datetime import datetime, timezone
from typing import Any, Callable
import zipfile

try:  # 包内导入（本机测试 import st_pipeline.cloud_runner.st_cloud_helper）
    from . import schemas_minimal as _SM
except Exception:  # pragma: no cover - 云端脚本同目录平铺形态
    try:
        import schemas_minimal as _SM  # type: ignore
    except Exception:
        _SM = None  # type: ignore

# ---------------------------------------------------------------------------
# 基线常量（与 B1 constants.py 对齐；独立复制，不 import st_rvd）
# ---------------------------------------------------------------------------

BASELINE_ID = "ST-OFFLINE-v1.0-20261229"
WORK_ORDER_SCHEMA_VERSION = "st-wo-1.0"
BUNDLE_MANIFEST_SCHEMA_VERSION = "st-bm-1.0"
CHECKPOINT_SCHEMA_VERSION = "st-cloud-checkpoint-1.0"
DEFAULT_PIPELINE_VERSION = "st-rvd-b2-1.0.0"

STAGES = ("S0", "P0", "P1", "P2", "SMOKE")
TASK_MODES = ("single_call", "paginate_publisher_apps", "sub_app_with_fallback")

CORE_ALLOWED_TOOLS = (
    "sensortower-search-entities",
    "sensortower-get-publisher-apps",
    "sensortower-get-sub-app-details",
    "sensortower-get-app-performance-metrics",
)
TOP_APPS_TOOL = "sensortower-get-top-apps"
FORBIDDEN_TOOLS = frozenset(
    {
        "sensortower-get-unified-app-details",
        "sensortower-get-app-details",
        "sensortower-export-custom-csv",
        "sensortower-list-custom-fields",
    }
)
TOOL_SHORT_NAMES = {
    "sensortower-search-entities": "search",
    "sensortower-get-publisher-apps": "pubapps",
    "sensortower-get-sub-app-details": "subdetail",
    "sensortower-get-app-performance-metrics": "metrics",
    "sensortower-get-top-apps": "topapps",
}

CAPTURE_MODES = (
    "harness_spillover_copied",
    "transcript_extracted",
    "agent_inline_serialized",
    "error_text",
)
STOPPED_REASONS = (
    "completed",
    "budget_cap",
    "soft_page_cap_paused",
    "circuit_breaker",
    "manual_stop",
)
COVERAGE_STATUSES = ("complete", "partial", "not_enumerable", "failed")
SCOPE_POLICIES = ("full_enum", "subsidiary_only", "known_apps_only")

LEDGER_REQUIRED_FIELDS = (
    "call_seq",
    "run_id",
    "task_key",
    "attempt",
    "tool_name",
    "params_json",
    "started_at_utc",
    "finished_at_utc",
    "elapsed_ms",
    "outcome",
    "error_class",
    "error_message",
    "raw_relpath",
    "raw_bytes",
    "raw_sha256",
    "capture_mode",
    "summary_counts",
)

MAX_BUDGET_CAP_CALLS = 30
MAX_SINGLE_FILE_BYTES = 10 * 1024 * 1024
MAX_TOTAL_UNCOMPRESSED_BYTES = 100 * 1024 * 1024
MAX_COMPRESSION_RATIO = 50.0

ENUM_LIMIT_LADDER = (100, 50, 25, 10)
METRICS_LIMIT_LADDER = (50, 25, 10)
BACKOFF_SECONDS = (15, 45)
MAX_BACKOFF_RETRIES = 2
CIRCUIT_BREAKER_429_THRESHOLD = 2
CIRCUIT_BREAKER_5XX_TIMEOUT_THRESHOLD = 3
DEFAULT_SOFT_PAGE_CAP_ROWS = 500
DEFAULT_METRICS_BATCH_SIZE = 50

COUNTRY_READABILITY_PREFERENCE = [
    "GB", "CA", "AU", "SG", "JP", "KR", "TW", "HK", "CN", "DE", "FR", "BR", "RU",
]

GOSSIP_HARBOR_UNIFIED_ID = "62997510bafac62d04f854a3"
GOSSIP_HARBOR_RECENT_REVENUE_BASELINE = "621898001.17"
GOSSIP_HARBOR_SENTINEL_TOLERANCE = "0.01"

DEFAULT_DATA_ROOT = "/data-cfs-extra/project_data"
MANIFEST_FILENAME = "bundle_manifest.json"
LEDGER_FILENAME = "calls_ledger.jsonl"
CHECKPOINT_FILENAME = "checkpoint.json"

CREDENTIAL_PATTERN_SPECS = (
    ("authorization_header", re.compile(rb"Authorization\s*:")),
    ("bearer_token", re.compile(rb"\bBearer\s+\S+")),
    ("cookie_header", re.compile(rb"Cookie\s*:")),
    ("set_cookie_header", re.compile(rb"Set-Cookie\s*:")),
    ("apikey_token_pattern", re.compile(b"".join((b"api", b"_key")), re.IGNORECASE)),
    ("x_apikey_header_pattern", re.compile(b"".join((b"x-api", b"-key\\s*:")), re.IGNORECASE)),
    ("json_access_token", re.compile(rb'"access_token"\s*:\s*"[^"]+"')),
    ("json_refresh_token", re.compile(rb'"refresh_token"\s*:\s*"[^"]+"')),
)

_UNIFIED_PUBLISHER_ID_RE = re.compile(r"^[0-9a-f]{24}$")


# ---------------------------------------------------------------------------
# 异常类型
# ---------------------------------------------------------------------------


class CloudHelperError(RuntimeError):
    """云端助手通用运行错误。"""


class WorkOrderValidationError(CloudHelperError, ValueError):
    """工单 schema / 授权引用 / 阶段等基础校验失败。"""


class BudgetCapError(CloudHelperError, ValueError):
    """`budget_cap_calls` 非 1..30 整数或预算配置非法。"""


class ToolNotAllowedError(CloudHelperError, ValueError):
    """工具不在工单白名单、在永久禁用名单或含禁用 `custom_fields` 参数。"""


class CaptureError(CloudHelperError):
    """原始回包捕获失败（无可用来源或文件超限）。"""


class InlineValidationError(ValueError):
    """inline 载荷强校验失败（0 业务 JSON 写入）。"""

    def __init__(self, errors: list[str]) -> None:
        self.errors = list(errors)
        super().__init__("inline validation failed: " + "; ".join(self.errors[:8]))


class PackSecurityError(CloudHelperError):
    """封包前自检发现凭据特征、超限或路径异常，拒绝打出回传 zip。"""


# ---------------------------------------------------------------------------
# 基础纯函数与 schema 校验委托
# ---------------------------------------------------------------------------


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def sha256_file(path: str | Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def canonical_tool_name(tool_name: str) -> str:
    if not isinstance(tool_name, str):
        return ""
    return tool_name.rsplit("__", 1)[-1] if "__" in tool_name else tool_name


def is_valid_unified_publisher_id(value: object) -> bool:
    return isinstance(value, str) and bool(_UNIFIED_PUBLISHER_ID_RE.match(value))


def validate_tool_allowed(tool_name: str, allowed_tools: Any = None) -> str:
    """工具白名单与永久禁用名单双重守卫（对齐 B1 `constants.validate_tool_allowed`）。"""
    canon = canonical_tool_name(tool_name)
    if canon in FORBIDDEN_TOOLS:
        raise ToolNotAllowedError(f"forbidden tool: {canon}")
    allow_set = set(CORE_ALLOWED_TOOLS if allowed_tools is None else (canonical_tool_name(t) for t in allowed_tools))
    if canon not in allow_set:
        raise ToolNotAllowedError(f"tool not in allowed_tools whitelist: {canon}")
    return canon


def _safe_slug(value: Any, max_len: int = 48) -> str:
    s = re.sub(r"[^A-Za-z0-9_-]", "_", str(value if value is not None else "x"))
    s = s.strip("_") or "x"
    return s[:max_len]


def _params_dict(params: Any) -> dict[str, Any]:
    if isinstance(params, dict):
        return params
    if isinstance(params, str):
        try:
            v = json.loads(params)
            return v if isinstance(v, dict) else {}
        except Exception:
            return {}
    return {}


def error_text_to_str(raw: bytes | str | None) -> str:
    if raw is None:
        return ""
    text = raw.decode("utf-8", errors="replace") if isinstance(raw, (bytes, bytearray)) else str(raw)
    stripped = text.strip()
    if len(stripped) >= 2 and stripped.startswith('"') and stripped.endswith('"'):
        try:
            decoded = json.loads(stripped)
            if isinstance(decoded, str):
                return decoded
        except Exception:
            pass
    return text


def _find_stringified_nulls(obj: Any, path: str = "") -> list[str]:
    hits: list[str] = []
    if isinstance(obj, dict):
        for k, v in obj.items():
            child = f"{path}.{k}" if path else str(k)
            if k in ("prefix", "value") and isinstance(v, str) and v.strip().lower() == "null":
                hits.append(f"stringified null at {child}")
            hits.extend(_find_stringified_nulls(v, child))
    elif isinstance(obj, list):
        for i, v in enumerate(obj):
            hits.extend(_find_stringified_nulls(v, f"{path}[{i}]"))
    return hits


def _builtin_validate_inline_payload(payload: Any, tool_name: str, params: Any = None) -> list[str]:
    """`_SM` 不可导入时的同口径兜底（保证 `st_cloud_helper.py` 单文件亦自足强校验）。"""
    errors: list[str] = []
    canon = canonical_tool_name(tool_name)
    p = _params_dict(params)
    if not isinstance(payload, dict):
        return [f"payload root must be a JSON object for {canon}"]
    errors.extend(_find_stringified_nulls(payload))
    detail_keys = (
        "active", "advertised_on_any_network", "app_id", "app_view_url", "available_countries", "categories",
        "cohort_id", "content_rating", "country", "country_release_date", "current_version", "description",
        "feature_graphic", "file_size", "first_released_in", "game_intel_data", "has_in_app_purchases",
        "humanized_worldwide_last_month_downloads", "humanized_worldwide_last_month_revenue", "icon_url", "installs",
        "language", "minimum_os_version", "name", "os", "pre_order_countries", "price", "publisher_country",
        "publisher_id", "publisher_name", "publisher_profile_url", "rating", "rating_breakdown", "rating_count",
        "recent_release_date", "release_date", "release_status", "screenshots", "stock_ticker", "store_removal_date",
        "support_url", "supported_languages", "top_countries", "top_in_app_purchases", "trailers", "valid_countries",
        "website_url", "worldwide_last_month_downloads", "worldwide_last_month_revenue", "worldwide_release_date",
    )
    if canon == "sensortower-get-sub-app-details":
        missing = [k for k in detail_keys if k not in payload]
        if missing:
            errors.append(f"missing top-level keys ({len(missing)}): {', '.join(missing[:8])}")
        if "app_id" in payload and payload.get("app_id") is None:
            errors.append("detail app_id is null")
        exp_app = p.get("app_id")
        if exp_app is not None and "app_id" in payload and str(payload.get("app_id")) != str(exp_app):
            errors.append(f"echo app_id mismatch: expected {exp_app!r}, got {payload.get('app_id')!r}")
        exp_country = p.get("country")
        if exp_country is not None and payload.get("country") is not None and str(payload.get("country")) != str(exp_country):
            errors.append(f"echo country mismatch: expected {exp_country!r}, got {payload.get('country')!r}")
    elif canon == "sensortower-get-publisher-apps":
        if not isinstance(payload.get("data"), list):
            errors.append("publisher-apps payload missing list 'data'")
        if not isinstance(payload.get("meta"), dict):
            errors.append("publisher-apps payload missing object 'meta'")
        else:
            mc = payload["meta"].get("count")
            if mc is None or isinstance(mc, bool) or not isinstance(mc, int):
                errors.append("publisher-apps meta.count must be an integer")
        exp_pub = p.get("publisher_id")
        if exp_pub is not None and isinstance(payload.get("data"), list):
            if not is_valid_unified_publisher_id(exp_pub) and str(exp_pub).isdigit():
                errors.append("publisher-apps requested publisher_id is non-hex native numeric id")
    elif canon == "sensortower-get-app-performance-metrics":
        if not isinstance(payload.get("data"), list):
            errors.append("metrics payload missing list 'data'")
    elif canon in ("sensortower-get-top-apps", "sensortower-search-entities"):
        pass
    else:
        if canon in FORBIDDEN_TOOLS:
            errors.append(f"forbidden tool payload: {canon}")
        elif canon not in CORE_ALLOWED_TOOLS:
            errors.append(f"tool not in core whitelist: {canon}")
    return errors


def validate_inline_payload(payload: Any, tool_name: str, params: Any = None) -> list[str]:
    """委托同目录 `schemas_minimal.validate_inline_payload`（不可导入时用内置同口径副本）。"""
    if _SM is not None:
        return list(_SM.validate_inline_payload(payload, tool_name, params))
    return _builtin_validate_inline_payload(payload, tool_name, params)


def validate_inline_json_bytes(raw: bytes, tool_name: str, params: Any = None) -> tuple[Any | None, list[str]]:
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError as exc:
        return None, [f"payload is not valid UTF-8: {exc}"]
    try:
        payload = json.loads(text)
    except Exception as exc:
        return None, [f"invalid JSON syntax: {exc}"]
    errs = validate_inline_payload(payload, tool_name, params)
    return (payload if not errs else None), errs


# ---------------------------------------------------------------------------
# 错误分类、熔断与 P0/P1/P2 纯算法（口径对齐 B1 `parsers.py`）
# ---------------------------------------------------------------------------


def classify_error(
    message: str | bytes | None,
    *,
    status_code: int | None = None,
    tool_name: str | None = None,
    stage: str | None = None,
    params: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """错误分类矩阵（与 B1 `parsers.classify_error` 同序同分支；补充常见非标准状态码文本识别）。"""
    text = error_text_to_str(message)
    canon_tool = canonical_tool_name(tool_name or "")
    is_enum = canon_tool == "sensortower-get-publisher-apps" or (not canon_tool and stage == "P0")
    is_detail = canon_tool == "sensortower-get-sub-app-details"
    is_metrics = canon_tool == "sensortower-get-app-performance-metrics"

    http_m = re.search(r"\bHTTP\s+(\d{3})\b", text, re.IGNORECASE)
    http_status = status_code
    if http_status is None and http_m:
        http_status = int(http_m.group(1))
    if http_status is None:
        alt_m = re.search(r"\b(?:status(?:\s+code)?|error|code)\s*[:=]?\s*(401|403|404|422|429|5\d\d)\b", text, re.IGNORECASE)
        if alt_m:
            http_status = int(alt_m.group(1))

    base: dict[str, Any] = {
        "error_class": "unknown_error",
        "http_status": http_status,
        "retryable": False,
        "max_retries": 0,
        "action": "no_retry_fail",
        "stop_scope": None,
        "backoff_seconds": [],
        "circuit_counter": None,
        "circuit_threshold": None,
        "failure_status": "fetch_failed",
        "coverage_status": "failed" if is_enum else None,
        "store_hit_status": "fetch_failed" if is_detail else None,
        "value_status": "fetch_failed" if is_metrics else None,
        "saved_ext": ".txt",
        "terminal_for_resume": False,
    }

    if http_status == 401:
        base.update({"error_class": "http_401", "action": "circuit_breaker", "stop_scope": "global"})
    elif http_status == 403:
        base.update({"error_class": "http_403", "action": "circuit_breaker", "stop_scope": "global"})
    elif http_status == 404:
        base.update({"error_class": "http_404", "terminal_for_resume": True, "coverage_status": "not_enumerable" if is_enum else None})
    elif http_status == 422:
        base.update({"error_class": "http_422", "terminal_for_resume": True})
    elif (
        "Invalid structured content returned by tool" in text
        or "Output validation error" in text
        or ("Failed validating" in text and "schema" in text and "Invalid arguments" not in text)
    ):
        base.update({"error_class": "output_validation_error", "terminal_for_resume": True})
    elif "Invalid arguments" in text or "takes a single value" in text:
        base.update({"error_class": "input_validation_error", "action": "stop_order_fix_planner", "stop_scope": "order"})
    elif re.search(r"Result size\s+[\d,]+\s+exceeds limit", text):
        ladder_kind = "enum_limit" if is_enum else ("metrics_batch" if is_metrics else "generic")
        base.update({
            "error_class": "result_size_exceeded",
            "retryable": True,
            "action": "reduce_limit",
            "ladder_kind": ladder_kind,
        })
    elif http_status == 429:
        base.update({
            "error_class": "http_429",
            "retryable": True,
            "max_retries": MAX_BACKOFF_RETRIES,
            "action": "backoff_retry",
            "backoff_seconds": list(BACKOFF_SECONDS),
            "circuit_counter": "429",
            "circuit_threshold": CIRCUIT_BREAKER_429_THRESHOLD,
        })
    elif http_status is not None and 500 <= int(http_status) <= 599:
        base.update({
            "error_class": "http_5xx",
            "retryable": True,
            "max_retries": MAX_BACKOFF_RETRIES,
            "action": "backoff_retry",
            "backoff_seconds": list(BACKOFF_SECONDS),
            "circuit_counter": "5xx_timeout",
            "circuit_threshold": CIRCUIT_BREAKER_5XX_TIMEOUT_THRESHOLD,
        })
    elif re.search(r"(?i)\btimed?\s*out\b|\btimeout\b|TimeoutError", text):
        base.update({
            "error_class": "timeout",
            "retryable": True,
            "max_retries": MAX_BACKOFF_RETRIES,
            "action": "backoff_retry",
            "backoff_seconds": list(BACKOFF_SECONDS),
            "circuit_counter": "5xx_timeout",
            "circuit_threshold": CIRCUIT_BREAKER_5XX_TIMEOUT_THRESHOLD,
        })
    return base


def next_limit_after_size_error(current_limit: int, ladder: Any = ENUM_LIMIT_LADDER) -> int | None:
    rungs = sorted({int(x) for x in ladder if int(x) < int(current_limit)}, reverse=True)
    return rungs[0] if rungs else None


def next_metrics_batch_size(current_size: int, ladder: Any = METRICS_LIMIT_LADDER) -> int | None:
    return next_limit_after_size_error(current_size, ladder)


def breaker_record(breaker: dict[str, Any], cls: dict[str, Any], *, threshold_429: int = CIRCUIT_BREAKER_429_THRESHOLD, threshold_5xx_timeout: int = CIRCUIT_BREAKER_5XX_TIMEOUT_THRESHOLD) -> dict[str, Any]:
    if cls.get("error_class") in ("http_401", "http_403"):
        breaker["tripped"] = True
        breaker["tripped_by"] = cls.get("error_class")
    counter = cls.get("circuit_counter")
    if counter == "429":
        breaker["count_429"] = int(breaker.get("count_429", 0)) + 1
    elif counter == "5xx_timeout":
        breaker["count_5xx_timeout"] = int(breaker.get("count_5xx_timeout", 0)) + 1
    breaker.setdefault("count_429", 0)
    breaker.setdefault("count_5xx_timeout", 0)
    if breaker["count_429"] >= int(threshold_429) or breaker["count_5xx_timeout"] >= int(threshold_5xx_timeout):
        breaker["tripped"] = True
        breaker["tripped_by"] = breaker.get("tripped_by") or cls.get("error_class")
    return breaker


def classify_store_hit(
    resp: dict[str, Any],
    requested_country: str,
    sub_canonical_country: str | None = None,
) -> tuple[str, str | None]:
    """与 B1 `parsers.classify_store_hit` 完全一致的商店页命中判定。"""
    valid = list(resp.get("valid_countries") or [])
    hard_hit = (
        resp.get("active") is True
        and resp.get("release_status") != "INACTIVE"
        and requested_country in valid
        and resp.get("country_release_date") is not None
    )
    if hard_hit:
        if requested_country == "US":
            return "hit_us", "US"
        if sub_canonical_country and requested_country == sub_canonical_country:
            return "hit_canonical_fallback", requested_country
        return "hit_other_valid_fallback", requested_country
    if (
        resp.get("active") is False
        or resp.get("release_status") == "INACTIVE"
        or resp.get("store_removal_date") is not None
    ):
        return "inactive_or_delisted_residual", None
    if len(valid) == 0:
        return "no_valid_country_unconfirmed", None
    return "miss_fallback_exhausted", None


def build_fallback_countries(j1: dict[str, Any], c1: str, sub_canonical_country: str | None = None) -> list[str]:
    valid = list(j1.get("valid_countries") or [])
    valid_set = set(valid)
    ordered: list[str] = []
    if sub_canonical_country:
        ordered.append(sub_canonical_country)
    ordered.extend(list(j1.get("top_countries") or []))
    ordered.extend(COUNTRY_READABILITY_PREFERENCE)
    ordered.extend(sorted(valid))
    result: list[str] = []
    seen: set[str] = set()
    for c in ordered:
        if not c or c == c1 or c not in valid_set or c in seen:
            continue
        seen.add(c)
        result.append(c)
    return result


def plan_p1_first_lookup(j1: dict[str, Any], c1: str, sub_canonical_country: str | None = None) -> dict[str, Any]:
    status, confirmed = classify_store_hit(j1, c1, sub_canonical_country)
    if status.startswith("hit_") or status in ("inactive_or_delisted_residual", "no_valid_country_unconfirmed"):
        return {"store_hit_status": status, "confirmed_country": confirmed, "need_fallback": False, "next_country": None}
    queue = build_fallback_countries(j1, c1, sub_canonical_country)
    return {
        "store_hit_status": status,
        "confirmed_country": None,
        "need_fallback": bool(queue),
        "next_country": queue[0] if queue else None,
        "fallback_queue": queue,
    }


def plan_p1_after_fallback(j2: dict[str, Any], c2: str, sub_canonical_country: str | None = None) -> dict[str, Any]:
    status, confirmed = classify_store_hit(j2, c2, sub_canonical_country)
    if status.startswith("hit_"):
        return {"store_hit_status": status, "confirmed_country": confirmed}
    return {"store_hit_status": "miss_fallback_exhausted", "confirmed_country": None}


def summarize_p0_from_state(
    ts: dict[str, Any],
    *,
    soft_cap_rows: int,
    allow_large_full_enum: bool,
    scope_policy: str,
    hard_failed: bool,
    budget_stopped: bool,
    stopped_reason_override: str | None = None,
    error_note: str | None = None,
) -> dict[str, Any]:
    """按 B1 `parsers.summarize_p0_pages` 同口径从增量页聚合状态汇总 `st_publisher_coverage` 摘要。"""
    nonempty_meta_counts = [int(x) for x in ts.get("nonempty_meta_counts", [])]
    pages_fetched = int(ts.get("pages_fetched", 0))
    rows_fetched = int(ts.get("rows_fetched", 0))
    unique_count = len(ts.get("seen_ids", []))
    non_primary_rows = int(ts.get("non_primary_publisher_rows", 0))
    has_duplicate_ids = bool(ts.get("has_duplicate_ids", False))
    row_id_mismatch = bool(ts.get("row_id_mismatch", False))
    last_page_full = bool(ts.get("last_page_full", False))
    first_offset = ts.get("first_offset")
    first_mc = ts.get("first_meta_count")
    qpid = str(ts.get("queried_publisher_id") or "")
    not_enumerable = bool(ts.get("not_enumerable", False))
    mc_drift = bool(ts.get("meta_count_drift", False))

    meta_count = nonempty_meta_counts[0] if nonempty_meta_counts else first_mc
    meta_counts_constant = not mc_drift

    soft_cap_paused = False
    if pages_fetched and not allow_large_full_enum:
        if (first_offset == 0 or first_offset is None) and first_mc is not None and int(first_mc) > int(soft_cap_rows) and pages_fetched == 1:
            soft_cap_paused = True

    natural_end = bool(pages_fetched) and (not last_page_full or soft_cap_paused)
    note_parts: list[str] = []
    paused_pending = False
    stopped_reason = stopped_reason_override

    if not_enumerable:
        coverage_status = "not_enumerable"
        note_parts.append("HTTP 404 publisher not enumerable")
    elif hard_failed and rows_fetched == 0:
        coverage_status = "failed"
        note_parts.append("call failed without valid page")
    else:
        is_complete_data = (
            pages_fetched > 0
            and meta_counts_constant
            and meta_count is not None
            and unique_count == meta_count
            and not has_duplicate_ids
            and not row_id_mismatch
            and natural_end
            and scope_policy == "full_enum"
            and not budget_stopped
            and not hard_failed
        )
        if is_complete_data:
            coverage_status = "complete"
        elif soft_cap_paused and not hard_failed and not budget_stopped:
            coverage_status = "partial"
            paused_pending = True
            stopped_reason = stopped_reason or "soft_page_cap_paused"
            note_parts.append(f"paused_pending_scope_decision: soft_page_cap_paused meta_count={meta_count} > {soft_cap_rows}")
        else:
            coverage_status = "partial"
            if scope_policy != "full_enum":
                note_parts.append(f"scope_policy={scope_policy} only specified subsidiaries/known apps covered")
            if has_duplicate_ids:
                note_parts.append("cross-page duplicate app_id detected (deduplicated)")
            if row_id_mismatch:
                note_parts.append("row app_id != id mismatch")
            if not meta_counts_constant:
                note_parts.append("nonempty meta.count drift detected")
            if hard_failed:
                note_parts.append("pagination interrupted by call error")
            if budget_stopped or stopped_reason == "budget_cap":
                stopped_reason = stopped_reason or "budget_cap"
                note_parts.append("budget_cap reached before completion")
            if not natural_end and not soft_cap_paused and not budget_stopped and not hard_failed:
                note_parts.append("pagination stopped before non-full page (incomplete coverage)")
            if meta_count is not None and unique_count != meta_count:
                note_parts.append(f"unique_apps_fetched={unique_count} != meta_count={meta_count}")

    if coverage_status == "complete":
        pagination_drift_flag = 0
        if stopped_reason is None:
            stopped_reason = "completed"
    elif coverage_status == "partial":
        pagination_drift_flag = 1
    else:
        pagination_drift_flag = 1 if (has_duplicate_ids or not meta_counts_constant) else 0

    if error_note:
        note_parts.append(str(error_note))
    coverage_note = "; ".join(note_parts) if note_parts else None

    return {
        "coverage_status": coverage_status,
        "meta_count": meta_count,
        "rows_fetched": rows_fetched,
        "unique_apps_fetched": unique_count,
        "pages_fetched": pages_fetched,
        "non_primary_publisher_rows": non_primary_rows,
        "pagination_drift_flag": pagination_drift_flag,
        "stopped_reason": stopped_reason,
        "paused_pending_scope_decision": paused_pending,
        "soft_page_cap_paused": soft_cap_paused,
        "natural_end": natural_end,
        "coverage_note": coverage_note,
        "queried_publisher_id": qpid or None,
    }


# ---------------------------------------------------------------------------
# spillover 与 transcript 定位/提取（只读源文件；不读凭据配置）
# ---------------------------------------------------------------------------


def extract_spillover_path_from_text(text: str | None) -> str | None:
    """从 harness 工具返回提示中提取 `tool-results/...txt`（或 `.json`）文件路径。

    支持带引号路径、POSIX 绝对路径 `/...`、Windows 盘符 `C:\\...` 与含空格目录名（如 `Remote Viewers Division`）。
    """
    if not text or not isinstance(text, str):
        return None
    # 1) 引号包裹的完整路径（允许内部空格）
    mq = re.search(r"[\"']([^\"'\r\n]*tool-results[\\/][^\"'\r\n]*?\.(?:txt|json))[\"']", text)
    if mq:
        return mq.group(1).strip()
    # 2) 未加引号的绝对路径（盘符/根斜杠/UNC 起头，允许路径段内空格，止于 .txt/.json）
    ma = re.search(r"((?:[A-Za-z]:[\\/]|/|\\\\)[^\r\n\"'<>]*?tool-results[\\/][^\r\n\"'<>]*?\.(?:txt|json))", text)
    if ma:
        cand = ma.group(1).rstrip(".,;)")
        # 若提示语中含空格前缀非路径段（如 `saved to /path/...` 已以 / 起头不会混入），直接候选
        return cand if cand else None
    # 3) 兜底：不含空白的路径片段
    m = re.search(r"([^\s\"'<>]*tool-results[\\/][^\s\"'<>]+?\.(?:txt|json))", text)
    if m:
        return m.group(1).rstrip(".,;)")
    return None


def _tool_result_content_bytes(content: Any) -> bytes | None:
    """把 transcript 中 `tool_result.content` 还原为原始返回体字节（不重排 JSON 键、不截断）。"""
    if content is None:
        return None
    if isinstance(content, (bytes, bytearray)):
        return bytes(content)
    if isinstance(content, str):
        return content.encode("utf-8")
    if isinstance(content, list):
        texts = []
        all_text = bool(content)
        for item in content:
            if isinstance(item, dict) and isinstance(item.get("text"), str) and item.get("type", "text") == "text":
                texts.append(item["text"])
            else:
                all_text = False
                break
        if all_text:
            return "".join(texts).encode("utf-8")
        return json.dumps(content, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    if isinstance(content, dict):
        if isinstance(content.get("text"), str) and content.get("type", "text") == "text":
            return content["text"].encode("utf-8")
        return json.dumps(content, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    return json.dumps(content, ensure_ascii=False).encode("utf-8")


def _iter_tool_result_candidates(obj: Any):
    """产出 JSONL 一行对象内所有疑似 `tool_result` 块（dict）。"""
    if isinstance(obj, list):
        for item in obj:
            yield from _iter_tool_result_candidates(item)
        return
    if isinstance(obj, dict):
        if "tool_use_id" in obj and ("content" in obj or obj.get("type") == "tool_result"):
            yield obj
        msg = obj.get("message")
        if isinstance(msg, dict):
            yield from _iter_tool_result_candidates(msg.get("content"))
        if isinstance(obj.get("content"), list):
            for item in obj["content"]:
                yield from _iter_tool_result_candidates(item)
        if isinstance(obj.get("tool_result"), dict):
            yield from _iter_tool_result_candidates(obj["tool_result"])


def iter_transcript_files(
    *,
    transcript_path: str | Path | None = None,
    transcript_dirs: list[str | Path] | None = None,
    max_files: int = 200,
) -> list[Path]:
    """按优先级列出候选会话 transcript `.jsonl`（显式路径优先，其余按 mtime 新到旧）。"""
    explicit: list[Path] = []
    seen: set[str] = set()
    if transcript_path:
        p = Path(transcript_path)
        if p.is_file():
            rp = str(p.resolve())
            if rp not in seen:
                seen.add(rp)
                explicit.append(p)

    roots: list[Path] = []
    for d in transcript_dirs or []:
        if d:
            roots.append(Path(d))
    if not roots and not explicit:
        env_dir = os.environ.get("CLAUDE_PROJECTS_DIR")
        if env_dir:
            roots.append(Path(env_dir))
        home_proj = Path.home() / ".claude" / "projects"
        if home_proj.is_dir():
            roots.append(home_proj)
        agent_home = Path("/data-cfs-extra/agent_home")
        if agent_home.is_dir():
            try:
                for sub in sorted(agent_home.glob("*/.claude/projects")):
                    if sub.is_dir():
                        roots.append(sub)
            except OSError:
                pass

    found: list[Path] = []
    for r in roots:
        try:
            if r.is_file() and r.suffix.lower() == ".jsonl":
                found.append(r)
            elif r.is_dir():
                for p in r.rglob("*.jsonl"):
                    if p.is_file():
                        found.append(p)
                        if len(found) >= max_files * 4:
                            break
        except OSError:
            continue

    def _mtime(p: Path) -> float:
        try:
            return p.stat().st_mtime
        except OSError:
            return 0.0

    found.sort(key=_mtime, reverse=True)
    out = list(explicit)
    for p in found[: max_files * 2]:
        rp = str(p.resolve())
        if rp not in seen:
            seen.add(rp)
            out.append(p)
            if len(out) >= max_files:
                break
    return out


def extract_tool_result_from_transcript(
    tool_use_id: str,
    *,
    transcript_path: str | Path | None = None,
    transcript_dirs: list[str | Path] | None = None,
) -> dict[str, Any]:
    """按 `tool_use_id` 在会话 JSONL 中定位最新匹配 `tool_result` 原始返回体。

    返回 `{found, readable, content_bytes, is_error, source_file, errors}`；不读取任何凭据文件。
    """
    result = {"found": False, "readable": False, "content_bytes": None, "is_error": False, "source_file": None, "errors": []}
    if not tool_use_id:
        result["errors"].append("empty tool_use_id")
        return result

    files = iter_transcript_files(transcript_path=transcript_path, transcript_dirs=transcript_dirs)
    target = str(tool_use_id)
    for fp in files:
        try:
            with open(fp, "r", encoding="utf-8", errors="replace") as f:
                lines = f.readlines()
            result["readable"] = True
        except OSError as exc:
            result["errors"].append(f"cannot read transcript {fp}: {exc}")
            continue

        last_match: dict[str, Any] | None = None
        last_obj: dict[str, Any] | None = None
        for line in lines:
            if not line.strip() or target not in line:
                continue
            try:
                obj = json.loads(line)
            except Exception:
                continue
            if not isinstance(obj, dict):
                continue
            for cand in _iter_tool_result_candidates(obj):
                if str(cand.get("tool_use_id")) == target and "content" in cand:
                    last_match = cand
                    last_obj = obj
        if last_match is not None and last_obj is not None:
            b = _tool_result_content_bytes(last_match.get("content"))
            result.update(
                {
                    "found": True,
                    "content_bytes": b,
                    "is_error": bool(last_match.get("is_error")),
                    "source_file": str(fp.resolve()),
                }
            )
            return result

        # 兼容 Claude Code 顶层 `toolUseResult` 附带形态（要求同条消息中出现目标 tool_use_id）
        for line in lines:
            if target not in line or '"toolUseResult"' not in line:
                continue
            try:
                obj = json.loads(line)
            except Exception:
                continue
            if isinstance(obj, dict) and "toolUseResult" in obj and target in line:
                tur = obj.get("toolUseResult")
                b = None
                is_err = False
                if isinstance(tur, dict) and "content" in tur:
                    b = _tool_result_content_bytes(tur.get("content"))
                    is_err = bool(tur.get("is_error"))
                elif isinstance(tur, (str, dict, list)):
                    b = _tool_result_content_bytes(tur)
                if b is not None:
                    result.update({"found": True, "content_bytes": b, "is_error": is_err, "source_file": str(fp.resolve())})
                    return result
    return result


# ---------------------------------------------------------------------------
# 工单与路径解析
# ---------------------------------------------------------------------------


def resolve_run_dir(
    run_dir: str | Path | None = None,
    *,
    data_root: str | Path | None = None,
    project_id: str | None = None,
    run_id: str | None = None,
    work_order: dict[str, Any] | None = None,
) -> Path:
    """解析云端工单运行目录。

    优先级：显式 `run_dir` > `<data_root>/<project_id>/st_runs/<run_id>`（默认 data_root 为
    `/data-cfs-extra/project_data`，可用参数或环境变量 `ST_DATA_ROOT` / `ST_PROJECT_ID` 注入；测试传临时根目录）。
    """
    if run_dir is not None and str(run_dir) != "":
        return Path(run_dir)
    wo = work_order or {}
    rid = run_id or wo.get("run_id") or os.environ.get("ST_RUN_ID")
    if not rid:
        raise WorkOrderValidationError("run_id is required to resolve persistent run directory")
    droot = Path(data_root or os.environ.get("ST_DATA_ROOT") or DEFAULT_DATA_ROOT)
    pid = project_id or os.environ.get("ST_PROJECT_ID") or "default"
    return droot / str(pid) / "st_runs" / str(rid)


def load_work_order(work_order: dict[str, Any] | None = None, work_order_path: str | Path | None = None) -> dict[str, Any]:
    if work_order is None:
        if work_order_path is None:
            raise WorkOrderValidationError("either work_order or work_order_path is required")
        work_order = json.loads(Path(work_order_path).read_text(encoding="utf-8-sig"))
    if not isinstance(work_order, dict):
        raise WorkOrderValidationError("work_order must be a JSON object")
    return work_order


def validate_work_order_static(work_order: dict[str, Any]) -> dict[str, Any]:
    """工单出单后云端入口静态复核：必填键、硬顶 <=30、授权引用、白名单与禁 `custom_fields`。"""
    required = (
        "schema_version", "batch_id", "run_id", "stage", "created_at_utc",
        "pipeline_version", "authorization_ref", "budget_cap_calls", "policy", "tasks",
    )
    missing = [k for k in required if k not in work_order]
    if missing:
        raise WorkOrderValidationError(f"work_order missing required fields: {missing}")
    if work_order.get("schema_version") != WORK_ORDER_SCHEMA_VERSION:
        raise WorkOrderValidationError(f"work_order schema_version must be {WORK_ORDER_SCHEMA_VERSION}, got {work_order.get('schema_version')!r}")
    if work_order.get("stage") not in STAGES:
        raise WorkOrderValidationError(f"work_order stage must be in {STAGES}, got {work_order.get('stage')!r}")

    cap = work_order.get("budget_cap_calls")
    if isinstance(cap, bool) or not isinstance(cap, int) or cap < 1 or cap > MAX_BUDGET_CAP_CALLS:
        raise BudgetCapError(f"budget_cap_calls must be an integer within 1..{MAX_BUDGET_CAP_CALLS}, got {cap!r}")

    auth_ref = work_order.get("authorization_ref")
    if not isinstance(auth_ref, str) or not auth_ref.strip():
        raise WorkOrderValidationError("authorization_ref must be a non-empty string (Gate-1)")

    policy = work_order.get("policy")
    if not isinstance(policy, dict):
        raise WorkOrderValidationError("work_order.policy must be an object")
    raw_allow = policy.get("allowed_tools") or work_order.get("allowed_tools") or list(CORE_ALLOWED_TOOLS)
    ceiling = set(CORE_ALLOWED_TOOLS) | {TOP_APPS_TOOL}
    allowed: list[str] = []
    for t in raw_allow:
        canon = validate_tool_allowed(t, ceiling)
        if canon not in allowed:
            allowed.append(canon)
    if not allowed:
        raise WorkOrderValidationError("policy.allowed_tools must be a non-empty whitelist")

    tasks = work_order.get("tasks")
    if not isinstance(tasks, list) or not tasks:
        raise WorkOrderValidationError("work_order.tasks must be a non-empty list")

    seen_tk: set[str] = set()
    for i, t in enumerate(tasks):
        if not isinstance(t, dict):
            raise WorkOrderValidationError(f"tasks[{i}] must be an object")
        tk = t.get("task_key")
        if not isinstance(tk, str) or not tk.strip():
            raise WorkOrderValidationError(f"tasks[{i}] missing non-empty task_key")
        if tk in seen_tk:
            raise WorkOrderValidationError(f"duplicate task_key in work order: {tk}")
        seen_tk.add(tk)
        mode = t.get("mode")
        if mode not in TASK_MODES:
            raise WorkOrderValidationError(f"task {tk} has invalid mode {mode!r}")
        params = t.get("params")
        if not isinstance(params, dict):
            raise WorkOrderValidationError(f"task {tk} params must be an object")
        if "custom_fields" in params:
            raise ToolNotAllowedError(f"task {tk} contains forbidden custom_fields filter")
        if mode == "paginate_publisher_apps":
            lim = params.get("limit")
            if lim is not None and (isinstance(lim, bool) or not isinstance(lim, int) or lim < 1 or lim > 200):
                raise WorkOrderValidationError(f"task {tk} paginate limit must be integer 1..200, got {lim!r}")
        # 出单后云端入口二次硬拦禁用/非白名单工具（#2 云端纵深防御）
        validate_tool_allowed(t.get("tool"), allowed)

    return {**work_order, "_canonical_allowed_tools": allowed}


# ---------------------------------------------------------------------------
# 云端执行器（串行状态机 + 四档捕获 + 逐调用台账/检查点 + 封包）
# ---------------------------------------------------------------------------


def _load_version_info() -> dict[str, Any]:
    vpath = Path(__file__).resolve().parent / "VERSION.json"
    if vpath.is_file():
        try:
            data = json.loads(vpath.read_text(encoding="utf-8"))
            if isinstance(data, dict):
                return data
        except Exception:
            pass
    return {
        "version": "1.0.0",
        "pipeline_version": DEFAULT_PIPELINE_VERSION,
        "runner_version": DEFAULT_PIPELINE_VERSION,
    }


class CloudRunner:
    """单工单云端串行执行状态机（可在交互式 `next-task`/`record` 与注入 `caller` 循环间无缝切换）。"""

    def __init__(
        self,
        work_order: dict[str, Any],
        *,
        run_dir: str | Path | None = None,
        data_root: str | Path | None = None,
        project_id: str | None = None,
        sleep_fn: Callable[[float], None] | None = None,
        clock_fn: Callable[[], str] | None = None,
        transcript_path: str | Path | None = None,
        transcript_dirs: list[str | Path] | None = None,
        spillover_dirs: list[str | Path] | None = None,
    ) -> None:
        self.work_order = validate_work_order_static(dict(work_order))
        self.batch_id = str(self.work_order["batch_id"])
        self.run_id = str(self.work_order["run_id"])
        self.stage = str(self.work_order["stage"])
        self.policy = dict(self.work_order.get("policy") or {})
        self.allowed_tools = list(self.work_order["_canonical_allowed_tools"])
        self.budget_cap_calls = min(int(self.work_order["budget_cap_calls"]), MAX_BUDGET_CAP_CALLS)
        self.concurrency = 1

        self.run_dir = resolve_run_dir(run_dir, data_root=data_root, project_id=project_id, work_order=self.work_order)
        self.raw_dir = self.run_dir / "raw"
        self.ledger_path = self.run_dir / LEDGER_FILENAME
        self.checkpoint_path = self.run_dir / CHECKPOINT_FILENAME
        self.raw_dir.mkdir(parents=True, exist_ok=True)

        self.sleep_fn = sleep_fn
        self.clock_fn = clock_fn
        self.transcript_path = str(transcript_path) if transcript_path else None
        self.transcript_dirs = list(transcript_dirs) if transcript_dirs else []
        self.spillover_dirs = list(spillover_dirs) if spillover_dirs else []
        self.version_info = _load_version_info()

        self.tasks_by_key = {t["task_key"]: dict(t) for t in self.work_order["tasks"]}
        self.task_order = [t["task_key"] for t in self.work_order["tasks"]]

        ledger_rows = self._read_ledger_from_disk()
        self._ledger_count = len(ledger_rows)

        if self.checkpoint_path.is_file():
            loaded = json.loads(self.checkpoint_path.read_text(encoding="utf-8"))
            if not isinstance(loaded, dict) or loaded.get("run_id") != self.run_id:
                raise WorkOrderValidationError(
                    f"existing checkpoint run_id {loaded.get('run_id') if isinstance(loaded, dict) else None!r} "
                    f"does not match work order run_id {self.run_id!r}; use a separate run_dir per run_id"
                )
            self.state = loaded
            # 台账为调用计数事实源；若 checkpoint 滞后于已追加台账则按台账数对齐
            self.state["calls_made"] = self._ledger_count
            self.state.setdefault("tasks_state", {})
            for t in self.work_order["tasks"]:
                self.state["tasks_state"].setdefault(t["task_key"], self._initial_task_state(t))
            self.state.setdefault("breaker", {"count_429": 0, "count_5xx_timeout": 0, "tripped": False})
            self.state.setdefault("backoff_delays", [])
        else:
            self.state = {
                "schema_version": CHECKPOINT_SCHEMA_VERSION,
                "baseline_id": BASELINE_ID,
                "batch_id": self.batch_id,
                "run_id": self.run_id,
                "stage": self.stage,
                "concurrency": 1,
                "budget_cap_calls": self.budget_cap_calls,
                "calls_made": 0,
                "task_order": list(self.task_order),
                "tasks_state": {t["task_key"]: self._initial_task_state(t) for t in self.work_order["tasks"]},
                "breaker": {"count_429": 0, "count_5xx_timeout": 0, "tripped": False, "tripped_by": None},
                "stopped": False,
                "stopped_reason": None,
                "stop_detail": None,
                "pending_call": None,
                "backoff_delays": [],
                "updated_at_utc": self._now_iso(),
            }
            if ledger_rows:
                self._rebuild_state_from_ledger(ledger_rows)

        self._save_checkpoint()

    # ---- 时间与持久化 ----

    def _now_iso(self) -> str:
        if self.clock_fn is not None:
            return str(self.clock_fn())
        return utc_now_iso()

    def _read_ledger_from_disk(self) -> list[dict[str, Any]]:
        if not self.ledger_path.is_file():
            return []
        rows = []
        for line in self.ledger_path.read_text(encoding="utf-8").splitlines():
            if line.strip():
                rows.append(json.loads(line))
        return rows

    @property
    def calls_made(self) -> int:
        return self._ledger_count

    @property
    def budget_remaining(self) -> int:
        return max(0, self.budget_cap_calls - self._ledger_count)

    def _save_checkpoint(self) -> None:
        self.state["calls_made"] = self._ledger_count
        self.state["budget_remaining"] = self.budget_remaining
        self.state["updated_at_utc"] = self._now_iso()
        tmp = self.checkpoint_path.with_name(f"{CHECKPOINT_FILENAME}.tmp.{os.getpid()}")
        tmp.write_text(json.dumps(self.state, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        os.replace(tmp, self.checkpoint_path)

    def _append_ledger(self, row: dict[str, Any]) -> None:
        for f in LEDGER_REQUIRED_FIELDS:
            if f not in row:
                raise CloudHelperError(f"internal error: ledger row missing {f}")
        if int(row["call_seq"]) != self._ledger_count + 1:
            raise CloudHelperError(f"call_seq {row['call_seq']} != expected {self._ledger_count + 1}")
        self.run_dir.mkdir(parents=True, exist_ok=True)
        with open(self.ledger_path, "a", encoding="utf-8", newline="\n") as f:
            f.write(json.dumps(row, ensure_ascii=False) + "\n")
            f.flush()
            os.fsync(f.fileno())
        self._ledger_count += 1

    def _rebuild_state_from_ledger(self, ledger_rows: list[dict[str, Any]]) -> None:
        """无 checkpoint 仅有台账时的保守恢复（标记已见 task 终态，熔断计数重算）。"""
        for r in ledger_rows:
            tk = r.get("task_key")
            ts = self.state["tasks_state"].get(tk)
            if ts is not None:
                ts["calls_count"] = int(ts.get("calls_count", 0)) + 1
                cls = {"error_class": r.get("error_class"), "circuit_counter": None}
                if r.get("error_class") == "http_429":
                    cls["circuit_counter"] = "429"
                elif r.get("error_class") in ("http_5xx", "timeout"):
                    cls["circuit_counter"] = "5xx_timeout"
                if r.get("outcome") == "error":
                    breaker_record(self.state["breaker"], cls)

    # ---- 任务初始状态与摘要 ----

    def _initial_task_state(self, task: dict[str, Any]) -> dict[str, Any]:
        params = dict(task.get("params") or {})
        ctx = dict(task.get("context") or {})
        tool = canonical_tool_name(task["tool"])
        mode = task["mode"]
        ts: dict[str, Any] = {
            "task_key": task["task_key"],
            "tool": tool,
            "mode": mode,
            "base_params": params,
            "context": ctx,
            "done": False,
            "status": "pending",
            "attempt_for_step": 0,
            "backoff_retry_count": 0,
            "calls_count": 0,
            "errors": [],
        }
        if mode == "paginate_publisher_apps" or (tool == "sensortower-get-publisher-apps" and mode == "paginate_publisher_apps"):
            init_limit = int(params.get("limit") or self.policy.get("initial_enum_limit") or 100)
            ts.update(
                {
                    "publisher_id": str(params.get("publisher_id") or ctx.get("queried_publisher_id") or ""),
                    "offset": int(params.get("offset") or 0),
                    "initial_limit": init_limit,
                    "current_limit": init_limit,
                    "soft_cap_rows": int(ctx.get("soft_page_cap_rows") or self.policy.get("enum_auto_page_soft_cap_rows") or DEFAULT_SOFT_PAGE_CAP_ROWS),
                    "allow_large_full_enum": bool(ctx.get("allow_large_full_enum", self.policy.get("allow_large_full_enum", False))),
                    "scope_policy": str(ctx.get("scope_policy") or "full_enum"),
                    "pages_fetched": 0,
                    "rows_fetched": 0,
                    "seen_ids": [],
                    "nonempty_meta_counts": [],
                    "non_primary_publisher_rows": 0,
                    "has_duplicate_ids": False,
                    "row_id_mismatch": False,
                    "meta_count_drift": False,
                    "last_page_full": False,
                    "first_offset": None,
                    "first_meta_count": None,
                    "not_enumerable": False,
                    "soft_cap_paused_flag": False,
                    "natural_stopped": False,
                    "size_ladder_exhausted": False,
                    "max_pages": (int(ctx["max_pages"]) if ctx.get("max_pages") is not None else None),
                }
            )
        elif tool == "sensortower-get-sub-app-details" and mode in ("sub_app_with_fallback", "single_call"):
            c1 = str(params.get("country") or ctx.get("initial_country") or "US")
            ts.update(
                {
                    "sub_app_id": str(params.get("app_id")),
                    "c1": c1,
                    "current_country": c1,
                    "sub_canonical_country": ctx.get("sub_canonical_country"),
                    "max_fallbacks": int(ctx.get("max_fallbacks", 1 if mode == "sub_app_with_fallback" else 0)),
                    "step": "initial",
                    "fallback_used": False,
                    "fallback_country": None,
                    "final_hit_status": None,
                    "confirmed_country": None,
                }
            )
        elif tool == "sensortower-get-app-performance-metrics":
            ids = params.get("unified_app_ids") or ctx.get("requested_ids")
            if not ids and params.get("unified_app_id") is not None:
                ids = [params["unified_app_id"]]
            orig_ids = [str(x) for x in (ids or [])]
            bs = len(orig_ids) if orig_ids else int(self.policy.get("metrics_batch_size") or DEFAULT_METRICS_BATCH_SIZE)
            ts.update(
                {
                    "orig_ids": list(orig_ids),
                    "remaining_ids": list(orig_ids),
                    "current_batch_size": max(1, bs),
                    "active_batch": list(orig_ids[: max(1, bs)]),
                    "batch_counter": 1,
                    "current_batch_seq": 1,
                    "size_ladder_exhausted": False,
                }
            )
        return ts

    def task_summary(self, task_key: str) -> dict[str, Any]:
        ts = self.state["tasks_state"][task_key]
        t = self.tasks_by_key[task_key]
        tool = ts["tool"]
        order_sr = self._resolved_stopped_reason()
        if ts["mode"] == "paginate_publisher_apps" or (tool == "sensortower-get-publisher-apps" and ts["mode"] == "paginate_publisher_apps"):
            if ts.get("soft_cap_paused_flag"):
                sr_override = "soft_page_cap_paused"
            elif order_sr == "budget_cap":
                sr_override = "budget_cap"
            elif ts.get("size_ladder_exhausted") or ts.get("stopped_by_max_pages") or ts.get("drift_stopped"):
                sr_override = "manual_stop"
            else:
                sr_override = None

            # B1 ingest 计算 coverage_status 时 hard_failed = bool(errors)；保证 helper 摘要与 DB 覆盖状态一致
            hard_failed = bool(ts.get("errors"))
            summ = summarize_p0_from_state(
                ts,
                soft_cap_rows=int(ts.get("soft_cap_rows") or DEFAULT_SOFT_PAGE_CAP_ROWS),
                allow_large_full_enum=bool(ts.get("allow_large_full_enum")),
                scope_policy=str(ts.get("scope_policy") or "full_enum"),
                hard_failed=hard_failed,
                budget_stopped=(order_sr == "budget_cap"),
                stopped_reason_override=sr_override,
                error_note=((ts["errors"][-1].get("text") or "")[:200] if ts.get("errors") and ts["errors"][-1].get("text") else None),
            )
            if summ["coverage_status"] == "complete" and not sr_override and order_sr == "completed":
                summ["stopped_reason"] = "completed"
            elif summ["stopped_reason"] is None:
                if order_sr in ("circuit_breaker", "budget_cap"):
                    summ["stopped_reason"] = order_sr
                elif summ["coverage_status"] in ("partial", "failed"):
                    summ["stopped_reason"] = "manual_stop"
            bsr = self._resolved_stopped_reason()
            if summ["soft_page_cap_paused"]:
                bsr = "soft_page_cap_paused"
            if bsr not in STOPPED_REASONS:
                bsr = "manual_stop"
            summ.update(
                {
                    "task_key": task_key,
                    "tool": tool,
                    "publisher_id": ts.get("publisher_id"),
                    "seed_key": ts.get("context", {}).get("seed_key"),
                    "calls_made": int(ts.get("calls_count", 0)),
                    "bundle_stopped_reason": bsr,
                    "size_ladder_exhausted": bool(ts.get("size_ladder_exhausted")),
                    "task_done": bool(ts.get("done")),
                }
            )
            return summ

        if tool == "sensortower-get-sub-app-details":
            return {
                "task_key": task_key,
                "tool": tool,
                "store_hit_status": ts.get("final_hit_status"),
                "confirmed_country": ts.get("confirmed_country"),
                "initial_country": ts.get("c1"),
                "current_country": ts.get("current_country"),
                "fallback_country": ts.get("fallback_country"),
                "fallback_used": bool(ts.get("fallback_used")),
                "task_done": bool(ts.get("done")),
                "calls_made": int(ts.get("calls_count", 0)),
            }

        return {
            "task_key": task_key,
            "tool": tool,
            "status": ts.get("status"),
            "task_done": bool(ts.get("done")),
            "calls_made": int(ts.get("calls_count", 0)),
            "remaining_ids_count": len(ts.get("remaining_ids", [])) if "remaining_ids" in ts else None,
            "size_ladder_exhausted": bool(ts.get("size_ladder_exhausted", False)),
        }

    def _resolved_stopped_reason(self) -> str:
        sr = self.state.get("stopped_reason")
        if self.state.get("stopped"):
            return sr if sr in STOPPED_REASONS else "manual_stop"
        if self.state.get("finished_all_tasks"):
            return "completed"
        return sr if sr in STOPPED_REASONS else "completed"

    def _stop_order(self, reason: str, detail: str) -> None:
        if reason not in STOPPED_REASONS:
            reason = "manual_stop"
        self.state["stopped"] = True
        self.state["stopped_reason"] = reason
        if self.state.get("stop_detail") is None:
            self.state["stop_detail"] = detail
        self.state["pending_call"] = None

    # ---- next-task：计算并预留下一次调用（严格串行、调用前预算核减） ----

    def next_step(self, *, reserve: bool = True) -> dict[str, Any]:
        """返回下一动作：

        - `{"action": "call_tool", ...}`：可立即由 LLM/桥发起一次 MCP 调用；
        - `{"action": "capture_pending", ...}`：已有预留调用未回写，防重复发起；
        - `{"action": "stop", "stopped_reason": ..., "pack": True}`：停单封包。
        """
        if self.state.get("pending_call") and reserve:
            pc = dict(self.state["pending_call"])
            return {
                "action": "capture_pending",
                "concurrency": 1,
                "pending_call": pc,
                "message": "A call was already dispatched via next-task and awaits record; do not re-invoke MCP unless confirmed never sent.",
            }

        if self.state.get("stopped"):
            return {
                "action": "stop",
                "concurrency": 1,
                "stopped_reason": self._resolved_stopped_reason(),
                "stop_detail": self.state.get("stop_detail"),
                "calls_made": self.calls_made,
                "budget_remaining": self.budget_remaining,
                "pack": True,
            }

        # 工单级预算硬闸：每次调用（含失败重试/降档/翻页）前核减
        if self.calls_made >= self.budget_cap_calls:
            self._stop_order("budget_cap", f"calls_made={self.calls_made} reached budget_cap_calls={self.budget_cap_calls}")
            self._save_checkpoint()
            return {
                "action": "stop",
                "concurrency": 1,
                "stopped_reason": "budget_cap",
                "stop_detail": self.state.get("stop_detail"),
                "calls_made": self.calls_made,
                "budget_remaining": 0,
                "pack": True,
            }

        for tk in self.task_order:
            ts = self.state["tasks_state"][tk]
            if ts.get("done"):
                continue
            t = self.tasks_by_key[tk]
            tool = ts["tool"]
            base_params = dict(ts["base_params"])

            # P2 若 active_batch 已空但仍有 remaining_ids 则补切；若全空则直接完成任务
            if tool == "sensortower-get-app-performance-metrics":
                if not ts.get("active_batch") and ts.get("remaining_ids"):
                    ts["active_batch"] = list(ts["remaining_ids"][: int(ts["current_batch_size"])])
                if not ts.get("active_batch"):
                    ts["done"] = True
                    ts["status"] = ts.get("status") if ts.get("status") != "pending" else "ok"
                    continue

            try:
                canon_tool = validate_tool_allowed(tool, self.allowed_tools)
            except ToolNotAllowedError as exc:
                ts["done"] = True
                ts["status"] = "failed"
                self._stop_order("manual_stop", f"cloud tool whitelist guard blocked call: {exc}")
                self._save_checkpoint()
                return {
                    "action": "stop",
                    "concurrency": 1,
                    "stopped_reason": "manual_stop",
                    "stop_detail": self.state.get("stop_detail"),
                    "error_class": "tool_not_allowed",
                    "pack": True,
                }

            params, entity_key, country = self._params_for_current_step(ts, base_params)
            ts["attempt_for_step"] = int(ts.get("attempt_for_step", 0)) + 1
            attempt = int(ts["attempt_for_step"])
            sleep_before = ts.pop("pending_sleep_seconds", 0) or 0
            if sleep_before:
                self.state.setdefault("backoff_delays", []).append(int(sleep_before))

            step = {
                "action": "call_tool",
                "concurrency": 1,
                "run_id": self.run_id,
                "batch_id": self.batch_id,
                "stage": self.stage,
                "task_key": tk,
                "tool": canon_tool,
                "params": params,
                "call_seq": self.calls_made + 1,
                "attempt": attempt,
                "entity_key": entity_key,
                "country": country,
                "sleep_before_call_seconds": int(sleep_before),
                "started_at_utc": self._now_iso(),
                "token": f"{self.run_id}:{self.calls_made + 1}:{attempt}:{_safe_slug(tk, 24)}",
                "capture_modes_order": list(CAPTURE_MODES[:3]) + ["error_text"],
            }
            if reserve:
                self.state["pending_call"] = dict(step)
                self._save_checkpoint()
            return step

        # 所有任务已完成
        self.state["finished_all_tasks"] = True
        self.state["stopped"] = True
        self.state["stopped_reason"] = "completed"
        self.state["stop_detail"] = self.state.get("stop_detail") or "all work order tasks reached terminal state"
        self._save_checkpoint()
        return {
            "action": "stop",
            "concurrency": 1,
            "stopped_reason": "completed",
            "stop_detail": self.state.get("stop_detail"),
            "calls_made": self.calls_made,
            "budget_remaining": self.budget_remaining,
            "pack": True,
        }

    def _params_for_current_step(self, ts: dict[str, Any], base_params: dict[str, Any]) -> tuple[dict[str, Any], str, str | None]:
        tool = ts["tool"]
        params = dict(base_params)
        params.pop("custom_fields", None)
        ctx = ts.get("context") or {}

        if ts["mode"] == "paginate_publisher_apps":
            params["publisher_id"] = ts.get("publisher_id") or base_params.get("publisher_id")
            params["limit"] = int(ts["current_limit"])
            params["offset"] = int(ts["offset"])
            params["sort_by"] = base_params.get("sort_by") or self.policy.get("sort_by") or "downloads"
            seed = ctx.get("seed_key") or ts.get("publisher_id")
            entity_key = f"{seed}_l{params['limit']}_o{params['offset']}"
            return params, _safe_slug(entity_key, 64), (str(params["country"]) if params.get("country") else None)

        if tool == "sensortower-get-sub-app-details" and ts["mode"] in ("sub_app_with_fallback", "single_call"):
            params["app_id"] = ts["sub_app_id"]
            params["country"] = ts["current_country"]
            return params, _safe_slug(ts["sub_app_id"], 56), str(ts["current_country"])

        if tool == "sensortower-get-app-performance-metrics" and ("unified_app_ids" in base_params or ts.get("active_batch")):
            params["unified_app_ids"] = list(ts["active_batch"])
            metric = str(params.get("metric") or "metrics")
            bseq = ts.get("current_batch_seq", 1)
            entity_key = f"{metric}_b{int(bseq):03d}_n{len(ts['active_batch'])}"
            return params, _safe_slug(entity_key, 64), None

        raw_entity = base_params.get("app_id") or base_params.get("publisher_id") or ctx.get("seed_key") or ts["task_key"]
        country = str(params["country"]) if params.get("country") else None
        return params, _safe_slug(raw_entity, 56), country

    # ---- 捕获与入账 ----

    def _raw_filename(self, step: dict[str, Any], *, ext: str) -> str:
        cs = int(step["call_seq"])
        short_tool = TOOL_SHORT_NAMES.get(canonical_tool_name(step["tool"]), "tool")
        stage = _safe_slug(self.stage, 16)
        ent = _safe_slug(step.get("entity_key") or "entity", 56)
        parts = [f"{cs:04d}", stage, short_tool, ent]
        if step.get("country"):
            parts.append(_safe_slug(step["country"], 12))
        if int(step.get("attempt") or 1) > 1:
            parts.append(f"a{int(step['attempt'])}")
        name = "_".join(parts) + ext
        # 文件名白名单自检：不含点目录/反斜杠/冒号，长度安全
        if not re.fullmatch(r"[A-Za-z0-9_.-]+\.(json|txt)", name):
            raise CaptureError(f"unsafe generated raw filename: {name!r}")
        return f"raw/{name}"

    def _write_raw_exclusive(self, relpath: str, data: bytes) -> None:
        target = (self.run_dir / Path(*PurePosixPath(relpath).parts)).resolve()
        if not target.is_relative_to(self.raw_dir.resolve()):
            raise CaptureError(f"raw path escapes raw/: {relpath}")
        if len(data) > MAX_SINGLE_FILE_BYTES:
            raise CaptureError(f"raw payload exceeds 10 MiB per-file limit ({len(data)} bytes): {relpath}")
        target.parent.mkdir(parents=True, exist_ok=True)
        if target.exists() and target.read_bytes() != data:
            raise CaptureError(f"refuse to overwrite differing raw file: {relpath}")
        target.write_bytes(data)

    def _capture_to_raw(self, step: dict[str, Any], source: dict[str, Any]) -> dict[str, Any]:
        """把调用来源解析成 raw/ 内唯一文件并返回台账捕获字段（绝不把脏 JSON 作为 ok 写入）。"""
        tool = step["tool"]
        params = step["params"]
        task_ctx = dict(self.tasks_by_key[step["task_key"]].get("context") or {})
        canon_country = task_ctx.get("sub_canonical_country")
        kind = source.get("kind")
        is_err_flag = bool(
            kind == "error"
            or source.get("is_error") is True
            or source.get("outcome") == "error"
            or source.get("__outcome__") == "error"
            or source.get("error_text") is not None
        )

        # 1) 明确工具报错 → error_text `.txt` 原样保存
        if is_err_flag:
            rb = source.get("raw_bytes")
            if not isinstance(rb, (bytes, bytearray)):
                txt = source.get("error_text")
                if txt is None:
                    txt = source.get("error") if source.get("error") is not None else source.get("message")
                if isinstance(txt, (bytes, bytearray)):
                    rb = bytes(txt)
                else:
                    rb = str(txt if txt is not None else "unknown tool error").encode("utf-8")
            else:
                rb = bytes(rb)
            text = error_text_to_str(rb)
            cls = classify_error(text, status_code=source.get("status_code"), tool_name=tool, stage=self.stage, params=params)
            raw_rel = self._raw_filename(step, ext=".txt")
            self._write_raw_exclusive(raw_rel, rb)
            summary = self._error_summary_counts(cls)
            return {
                "outcome": "error",
                "error_class": cls["error_class"],
                "error_message": text,
                "raw_relpath": raw_rel,
                "raw_bytes": len(rb),
                "raw_sha256": sha256_bytes(rb),
                "capture_mode": "error_text",
                "summary_counts": summary,
                "_cls": cls,
                "_err_text_for_cls": text,
            }

        prefer = str(source.get("prefer") or "auto")

        # 2) harness spillover：shutil.copyfile 逐字节复制原件并解析、算 SHA-256
        explicit_sp = (
            source.get("spillover_file")
            or source.get("spillover_path")
            or source.get("tool_result_file")
            or source.get("tool_result_path")
        )
        sp_path = explicit_sp
        if not sp_path and source.get("tool_response_text") and prefer in ("auto", "spillover"):
            sp_path = extract_spillover_path_from_text(source.get("tool_response_text"))
        if prefer in ("auto", "spillover") and sp_path:
            sp = Path(str(sp_path))
            if not sp.is_file():
                if explicit_sp or Path(str(sp_path)).is_absolute() or str(sp_path).startswith(("/", "\\")) or re.match(r"^[A-Za-z]:", str(sp_path)):
                    raise CaptureError(f"spillover file path not found or not a regular file: {sp_path}")
            if sp.is_file():
                try:
                    src_size = sp.stat().st_size
                except OSError as exc:
                    raise CaptureError(f"cannot stat spillover file {sp}: {exc}") from exc
                if src_size > MAX_SINGLE_FILE_BYTES:
                    raise CaptureError(f"spillover file exceeds 10 MiB single-file cap: {src_size} bytes ({sp})")
                # 先复制到 .part 临时名，确认有效性后定稿为 .json 或 .txt，保证 raw/ 无孤儿文件
                tmp_rel = f"raw/.capture_tmp_{int(step['call_seq']):04d}_{os.getpid()}.part"
                tmp_abs = self.run_dir / Path(*PurePosixPath(tmp_rel).parts)
                try:
                    shutil.copyfile(str(sp), str(tmp_abs))
                    copied_b = tmp_abs.read_bytes()
                    payload, verrs = validate_inline_json_bytes(copied_b, tool, params)
                    if payload is not None and not verrs:
                        raw_rel = self._raw_filename(step, ext=".json")
                        os.replace(tmp_abs, self.run_dir / Path(*PurePosixPath(raw_rel).parts))
                        assert (self.run_dir / Path(*PurePosixPath(raw_rel).parts)).read_bytes() == copied_b
                        return {
                            "outcome": "ok",
                            "error_class": None,
                            "error_message": None,
                            "raw_relpath": raw_rel,
                            "raw_bytes": len(copied_b),
                            "raw_sha256": sha256_bytes(copied_b),
                            "capture_mode": "harness_spillover_copied",
                            "summary_counts": self._ok_summary_counts(tool, params, payload, canon_country),
                            "_payload": payload,
                            "_cls": None,
                            "_err_text_for_cls": None,
                        }
                    # 非合法 JSON 或 schema 不过：原件字节原样保留为 .txt 并记 error（不冒充 ok）
                    raw_rel = self._raw_filename(step, ext=".txt")
                    os.replace(tmp_abs, self.run_dir / Path(*PurePosixPath(raw_rel).parts))
                    text = error_text_to_str(copied_b)
                    cls = classify_error(text, tool_name=tool, stage=self.stage, params=params)
                    if cls["error_class"] == "unknown_error":
                        cls = dict(cls)
                        cls["error_class"] = "output_validation_error"
                        cls["action"] = "no_retry_fail"
                        cls["retryable"] = False
                    msg = "; ".join(verrs[:5]) if verrs else text[:500]
                    return {
                        "outcome": "error",
                        "error_class": cls["error_class"],
                        "error_message": msg or "spillover content failed JSON/schema validation",
                        "raw_relpath": raw_rel,
                        "raw_bytes": len(copied_b),
                        "raw_sha256": sha256_bytes(copied_b),
                        "capture_mode": "harness_spillover_copied",
                        "summary_counts": self._error_summary_counts(cls),
                        "_payload": None,
                        "_cls": cls,
                        "_err_text_for_cls": msg,
                    }
                finally:
                    if tmp_abs.exists():
                        tmp_abs.unlink()

        # 3) transcript 按 tool_use_id 提取原始返回体；不可读/未命中则降级 agent_inline_serialized
        tool_use_id = source.get("tool_use_id")
        prefer_transcript = prefer in ("auto", "transcript")
        if tool_use_id and prefer_transcript:
            ext = extract_tool_result_from_transcript(
                str(tool_use_id),
                transcript_path=source.get("transcript_path") or self.transcript_path,
                transcript_dirs=source.get("transcript_dirs") or self.transcript_dirs,
            )
            if ext["found"] and ext.get("content_bytes") is not None:
                b = bytes(ext["content_bytes"])
                if ext.get("is_error"):
                    text = error_text_to_str(b)
                    cls = classify_error(text, status_code=source.get("status_code"), tool_name=tool, stage=self.stage, params=params)
                    raw_rel = self._raw_filename(step, ext=".txt")
                    self._write_raw_exclusive(raw_rel, b)
                    return {
                        "outcome": "error",
                        "error_class": cls["error_class"],
                        "error_message": text,
                        "raw_relpath": raw_rel,
                        "raw_bytes": len(b),
                        "raw_sha256": sha256_bytes(b),
                        "capture_mode": "error_text",
                        "summary_counts": self._error_summary_counts(cls),
                        "_payload": None,
                        "_cls": cls,
                        "_err_text_for_cls": text,
                    }
                payload, verrs = validate_inline_json_bytes(b, tool, params)
                if payload is not None and not verrs:
                    raw_rel = self._raw_filename(step, ext=".json")
                    self._write_raw_exclusive(raw_rel, b)
                    return {
                        "outcome": "ok",
                        "error_class": None,
                        "error_message": None,
                        "raw_relpath": raw_rel,
                        "raw_bytes": len(b),
                        "raw_sha256": sha256_bytes(b),
                        "capture_mode": "transcript_extracted",
                        "summary_counts": self._ok_summary_counts(tool, params, payload, canon_country),
                        "_payload": payload,
                        "_cls": None,
                        "_err_text_for_cls": None,
                    }
                # transcript 提取出内容但未过强校验：按输出校验错误原样落 `.txt`（不放进 ok）
                cls = classify_error("Output validation error: " + "; ".join(verrs[:4]), tool_name=tool, stage=self.stage, params=params)
                raw_rel = self._raw_filename(step, ext=".txt")
                self._write_raw_exclusive(raw_rel, b)
                msg = "; ".join(verrs[:5]) or "transcript payload failed validation"
                cls = {**cls, "error_class": "output_validation_error", "action": "no_retry_fail", "retryable": False}
                return {
                    "outcome": "error",
                    "error_class": "output_validation_error",
                    "error_message": msg,
                    "raw_relpath": raw_rel,
                    "raw_bytes": len(b),
                    "raw_sha256": sha256_bytes(b),
                    "capture_mode": "transcript_extracted",
                    "summary_counts": self._error_summary_counts(cls),
                    "_payload": None,
                    "_cls": cls,
                    "_err_text_for_cls": "Output validation error: " + msg,
                }
            # transcript 不可读/未找到：若有 inline 保底则继续走下方 inline（降级 agent_inline_serialized）

        # 4) agent_inline_serialized：经 schemas_minimal 强校验后落盘；脏载荷 0 JSON 写入
        inline_val = self._pick_inline(source)
        if inline_val is not None or "inline" in source or "inline_payload" in source:
            if isinstance(inline_val, (bytes, bytearray)):
                payload, verrs = validate_inline_json_bytes(bytes(inline_val), tool, params)
                raw_candidate_b = bytes(inline_val)
            elif isinstance(inline_val, str):
                payload, verrs = validate_inline_json_bytes(inline_val.encode("utf-8"), tool, params)
                raw_candidate_b = inline_val.encode("utf-8")
            else:
                payload = inline_val
                verrs = validate_inline_payload(payload, tool, params)
                raw_candidate_b = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8") if isinstance(payload, dict) else b"null"

            if verrs or payload is None or not isinstance(payload, dict):
                errs = list(verrs) or ["inline payload must be a JSON object"]
                # 入账为 output_validation_error `.txt`（0 业务脏 JSON 写入），由状态机 0 重试处理
                cls = classify_error("Output validation error: inline payload rejected: " + "; ".join(errs[:4]), tool_name=tool, stage=self.stage, params=params)
                cls = {**cls, "error_class": "output_validation_error", "action": "no_retry_fail", "retryable": False}
                err_txt = ("inline payload rejected by schemas_minimal (0 business json written): " + "; ".join(errs)).encode("utf-8")
                raw_rel = self._raw_filename(step, ext=".txt")
                self._write_raw_exclusive(raw_rel, err_txt)
                return {
                    "outcome": "error",
                    "error_class": "output_validation_error",
                    "error_message": "inline payload rejected by schemas_minimal: " + "; ".join(errs),
                    "raw_relpath": raw_rel,
                    "raw_bytes": len(err_txt),
                    "raw_sha256": sha256_bytes(err_txt),
                    "capture_mode": "error_text",
                    "summary_counts": {**self._error_summary_counts(cls), "inline_rejected": True, "validation_errors": errs[:10]},
                    "_payload": None,
                    "_cls": cls,
                    "_err_text_for_cls": "Output validation error: inline payload rejected",
                    "_inline_rejected": True,
                }

            raw_rel = self._raw_filename(step, ext=".json")
            self._write_raw_exclusive(raw_rel, raw_candidate_b)
            return {
                "outcome": "ok",
                "error_class": None,
                "error_message": None,
                "raw_relpath": raw_rel,
                "raw_bytes": len(raw_candidate_b),
                "raw_sha256": sha256_bytes(raw_candidate_b),
                "capture_mode": "agent_inline_serialized",
                "summary_counts": self._ok_summary_counts(tool, params, payload, canon_country),
                "_payload": payload,
                "_cls": None,
                "_err_text_for_cls": None,
            }

        # 5) 什么来源都没给：绝不伪造成功；记捕获失败错误行（调用预算已实际消耗，占独立 call_seq）
        msg = f"no capturable source returned for call_seq={step['call_seq']} (need spillover_file, tool_use_id, inline, or error_text)"
        cls = classify_error(msg, tool_name=tool, stage=self.stage, params=params)
        cls = {**cls, "error_class": "capture_missing_source", "action": "no_retry_fail", "retryable": False}
        rb = msg.encode("utf-8")
        raw_rel = self._raw_filename(step, ext=".txt")
        self._write_raw_exclusive(raw_rel, rb)
        return {
            "outcome": "error",
            "error_class": "capture_missing_source",
            "error_message": msg,
            "raw_relpath": raw_rel,
            "raw_bytes": len(rb),
            "raw_sha256": sha256_bytes(rb),
            "capture_mode": "error_text",
            "summary_counts": {**self._error_summary_counts(cls), "capture_missing_source": True},
            "_payload": None,
            "_cls": cls,
            "_err_text_for_cls": msg,
        }

    @staticmethod
    def _pick_inline(source: dict[str, Any]) -> Any:
        for k in ("inline", "inline_payload"):
            if k in source and source[k] is not None:
                return source[k]
        if "payload" in source and source["payload"] is not None:
            return source["payload"]
        return None

    def _ok_summary_counts(
        self, tool: str, params: dict[str, Any], payload: dict[str, Any], sub_canonical_country: str | None = None
    ) -> dict[str, Any]:
        if tool == "sensortower-get-publisher-apps":
            meta = payload.get("meta") or {}
            return {"rows": len(payload.get("data") or []), "meta_count": meta.get("count"), "limit": params.get("limit"), "offset": params.get("offset")}
        if tool == "sensortower-get-sub-app-details":
            status, confirmed = classify_store_hit(payload, str(params.get("country") or "US"), sub_canonical_country)
            return {"store_hit_status": status, "confirmed_country": confirmed}
        if tool == "sensortower-get-app-performance-metrics":
            sc: dict[str, Any] = {
                "returned_rows": len(payload.get("data") or []),
                "requested_ids_count": len(params.get("unified_app_ids") or []),
                "metric": params.get("metric"),
            }
            sc.update(self._check_revenue_sentinel(payload, params))
            return sc
        return {"keys_count": len(payload)}

    def _check_revenue_sentinel(self, payload: dict[str, Any], params: dict[str, Any]) -> dict[str, Any]:
        """补记 4：近期窗收入含 Gossip Harbor 时非阻断比对；漂移只告警，绝不改值或判管线失败。"""
        policy = self.policy
        start_d = params.get("start_date")
        recent_start = policy.get("recent_start_date", "2026-06-01")
        metric = params.get("metric")
        if metric != "revenue" or start_d != recent_start:
            return {}
        expected = Decimal(str(policy.get("revenue_sentinel_recent_expected", GOSSIP_HARBOR_RECENT_REVENUE_BASELINE)))
        tol = Decimal(str(policy.get("revenue_sentinel_tolerance", GOSSIP_HARBOR_SENTINEL_TOLERANCE)))
        sentinel_id = str(policy.get("revenue_sentinel_unified_app_id", GOSSIP_HARBOR_UNIFIED_ID))
        for item in payload.get("data") or []:
            if isinstance(item, dict) and str(item.get("unified_app_id")) == sentinel_id and item.get("revenue") is not None:
                try:
                    raw_val = item.get("revenue")
                    val = Decimal(str(raw_val))
                except (InvalidOperation, ValueError, TypeError):
                    return {"sentinel_drift_warning": {"reason": "non_numeric_sentinel_value", "raw_value_repr": str(item.get("revenue"))}}
                diff = abs(val - expected)
                out: dict[str, Any] = {
                    "sentinel_checked": True,
                    "sentinel_unified_app_id": sentinel_id,
                    "sentinel_abs_diff": format(diff, "f"),
                }
                if diff > tol:
                    out["sentinel_drift_warning"] = {
                        "warning_type": "sentinel_drift_warning",
                        "unified_app_id": sentinel_id,
                        "raw_value": raw_val,
                        "baseline": str(expected),
                        "abs_diff": format(diff, "f"),
                        "tolerance": str(tol),
                        "note": "formal revenue drift warning only; raw value preserved and pipeline not blocked (addendum 4)",
                    }
                return out
        return {}

    @staticmethod
    def _error_summary_counts(cls: dict[str, Any]) -> dict[str, Any]:
        sc: dict[str, Any] = {"failure_status": cls.get("failure_status") or "fetch_failed"}
        for k in ("coverage_status", "store_hit_status", "value_status"):
            if cls.get(k) is not None:
                sc[k] = cls[k]
        return sc

    def capture_and_record(
        self,
        step: dict[str, Any],
        source: dict[str, Any],
        *,
        task_ctx_for_sentinel: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """把一次已完成 MCP 调用的结果捕获写入 `raw/`，追加 ledger 并即时更新 checkpoint。

        幂等保护：若该 `call_seq` 已在台账中（重复 record），返回原台账行而不重复追加。
        """
        del task_ctx_for_sentinel
        cs = int(step["call_seq"])
        if cs <= self._ledger_count:
            rows = self._read_ledger_from_disk()
            for r in rows:
                if int(r["call_seq"]) == cs:
                    return r
            raise CloudHelperError(f"ledger count {self._ledger_count} inconsistent with call_seq {cs}")

        if cs != self._ledger_count + 1:
            raise CloudHelperError(f"out-of-order record call_seq={cs}, expected {self._ledger_count + 1}")

        pc = self.state.get("pending_call")
        if pc is not None and pc.get("token") != step.get("token"):
            # 非 pending 路径（如手工 record）允许按 step 入账，但预算上限仍须满足
            pass
        if cs > self.budget_cap_calls:
            raise BudgetCapError(f"refuse to record call_seq={cs} beyond budget_cap_calls={self.budget_cap_calls}")

        cap = self._capture_to_raw(step, source)
        finished = self._now_iso()
        elapsed_ms = source.get("elapsed_ms")
        if elapsed_ms is None:
            elapsed_ms = step.get("elapsed_ms")
        if elapsed_ms is None:
            try:
                t0 = datetime.strptime(step.get("started_at_utc", ""), "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
                t1 = datetime.strptime(finished, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
                elapsed_ms = max(0, int((t1 - t0).total_seconds() * 1000))
            except Exception:
                elapsed_ms = 0
        elapsed_ms = max(0, int(elapsed_ms or 0))

        row = {
            "call_seq": cs,
            "run_id": self.run_id,
            "task_key": step["task_key"],
            "attempt": int(step.get("attempt") or 1),
            "tool_name": canonical_tool_name(step["tool"]),
            "params_json": json.dumps(step["params"], ensure_ascii=False, sort_keys=True),
            "started_at_utc": step.get("started_at_utc") or finished,
            "finished_at_utc": finished,
            "elapsed_ms": elapsed_ms,
            "outcome": cap["outcome"],
            "error_class": cap["error_class"],
            "error_message": cap["error_message"],
            "raw_relpath": cap["raw_relpath"],
            "raw_bytes": cap["raw_bytes"],
            "raw_sha256": cap["raw_sha256"],
            "capture_mode": cap["capture_mode"],
            "summary_counts": cap["summary_counts"],
        }

        # 先推进状态机（决定 task done / next step / order stop），再落 ledger 与 checkpoint，保证二者同步
        self._apply_to_state(step, cap, source)
        self._append_ledger(row)
        self.state["pending_call"] = None
        self._save_checkpoint()
        return row

    # ---- 状态机推进 ----

    def _apply_to_state(self, step: dict[str, Any], cap: dict[str, Any], source: dict[str, Any]) -> None:
        tk = step["task_key"]
        ts = self.state["tasks_state"][tk]
        task = self.tasks_by_key[tk]
        ts["calls_count"] = int(ts.get("calls_count", 0)) + 1
        tool = ts["tool"]
        mode = ts["mode"]
        outcome = cap["outcome"]

        if outcome == "ok":
            payload = cap.get("_payload")
            ts["backoff_retry_count"] = 0
            if mode == "paginate_publisher_apps":
                self._advance_p0_ok(ts, step, payload)
                return
            if tool == "sensortower-get-sub-app-details":
                self._advance_p1_ok(ts, step, payload, task)
                return
            if tool == "sensortower-get-app-performance-metrics" and ts.get("active_batch") is not None and "remaining_ids" in ts:
                self._advance_metrics_ok(ts, step)
                return
            ts["done"] = True
            ts["status"] = "ok"
            return

        # ---- error 分支 ----
        cls = cap.get("_cls") or classify_error(cap.get("error_message"), tool_name=tool, stage=self.stage, params=step["params"])
        err_text = cap.get("_err_text_for_cls") if cap.get("_err_text_for_cls") is not None else (cap.get("error_message") or "")
        ts.setdefault("errors", []).append({"call_seq": step["call_seq"], "error_class": cls["error_class"], "text": str(err_text)[:300]})

        th_429 = int(self.policy.get("circuit_breaker_429_threshold") or CIRCUIT_BREAKER_429_THRESHOLD)
        th_5xx = int(self.policy.get("circuit_breaker_5xx_timeout_threshold") or CIRCUIT_BREAKER_5XX_TIMEOUT_THRESHOLD)
        bstate = breaker_record(self.state["breaker"], cls, threshold_429=th_429, threshold_5xx_timeout=th_5xx)

        # 401/403 或 429/5xx/超时累计阈值 → 立即全局/工单熔断停单，0 额外重试、0 额外退避睡眠
        if cls.get("action") == "circuit_breaker" or bstate.get("tripped"):
            if tool == "sensortower-get-sub-app-details":
                ts["final_hit_status"] = "fetch_failed"
                ts["confirmed_country"] = None
            ts["done"] = True
            ts["status"] = "fetch_failed" if tool != "sensortower-get-publisher-apps" else "failed"
            self._stop_order("circuit_breaker", f"circuit breaker tripped by {cls['error_class']} (429={bstate['count_429']}, 5xx_timeout={bstate['count_5xx_timeout']})")
            return

        # MCP 入参校验错：0 重试，立即停单修 planner
        if cls["error_class"] == "input_validation_error":
            self._mark_task_fetch_failed(ts, tool)
            self._stop_order("manual_stop", f"MCP input validation error ({cls['error_class']}): stop order to fix planner; 0 retries")
            return

        # Result size 降档重试
        if cls["error_class"] == "result_size_exceeded" and cls.get("action") == "reduce_limit":
            if mode == "paginate_publisher_apps":
                ladder = self.policy.get("enum_limit_ladder") or list(ENUM_LIMIT_LADDER)
                nxt = next_limit_after_size_error(int(ts["current_limit"]), ladder)
                if nxt is None:
                    ts["done"] = True
                    ts["size_ladder_exhausted"] = True
                    ts["status"] = "failed"
                    self._stop_order("manual_stop", f"enum limit ladder {list(ladder)} exhausted (still result_size_exceeded); safe exit")
                else:
                    ts["current_limit"] = int(nxt)  # offset 不变，同 offset 降档
                return
            if tool == "sensortower-get-app-performance-metrics" and "remaining_ids" in ts:
                m_ladder = self.policy.get("metrics_limit_ladder") or list(METRICS_LIMIT_LADDER)
                nxt_bs = next_metrics_batch_size(int(ts["current_batch_size"]), m_ladder)
                if nxt_bs is None:
                    ts["done"] = True
                    ts["size_ladder_exhausted"] = True
                    ts["status"] = "failed"
                    self._stop_order("manual_stop", f"metrics batch ladder {list(m_ladder)} exhausted (still result_size_exceeded); safe exit")
                else:
                    ts["current_batch_size"] = int(nxt_bs)
                    ts["active_batch"] = list(ts["remaining_ids"][: int(nxt_bs)])
                return
            # 详情等无 limit/批大小参数的工具遇 size 超限：不做无效同参重试，标 fetch_failed 停该任务
            self._mark_task_fetch_failed(ts, tool)
            self._finish_or_continue_metrics_after_error(ts, tool)
            return

        # 404：0 重试；枚举标 not_enumerable，详情/指标标 fetch_failed
        if cls["error_class"] == "http_404":
            if mode == "paginate_publisher_apps" or (tool == "sensortower-get-publisher-apps" and mode == "paginate_publisher_apps"):
                ts["not_enumerable"] = True
                ts["done"] = True
                ts["status"] = "not_enumerable"
            else:
                self._mark_task_fetch_failed(ts, tool)
                self._finish_or_continue_metrics_after_error(ts, tool)
            return

        # 422 / 输出校验错等确定性任务级错误：0 重试、`.txt` 已原样落盘并标 fetch_failed，继续下一任务
        if not cls.get("retryable"):
            self._mark_task_fetch_failed(ts, tool)
            self._finish_or_continue_metrics_after_error(ts, tool)
            return

        # 可退避重试（429 / 5xx / timeout）尚未触发熔断：按 15s -> 45s 退避最多 2 次，同逻辑步重试
        max_retries = int(self.policy.get("max_backoff_retries") or MAX_BACKOFF_RETRIES)
        backoff_secs = self.policy.get("backoff_seconds") or list(BACKOFF_SECONDS)
        ts["backoff_retry_count"] = int(ts.get("backoff_retry_count", 0)) + 1
        idx = int(ts["backoff_retry_count"])
        if idx <= max_retries and idx <= len(backoff_secs):
            ts["pending_sleep_seconds"] = int(backoff_secs[idx - 1])
            # 保持当前 offset / country / active_batch 不变，下次 next_step 重试
            return

        # 超过单次请求最大退避次数（未触发熔断）：该任务 fetch_failed / partial，继续下一任务
        self._mark_task_fetch_failed(ts, tool)
        self._finish_or_continue_metrics_after_error(ts, tool)

    @staticmethod
    def _mark_task_fetch_failed(ts: dict[str, Any], tool: str) -> None:
        ts["done"] = True
        ts["status"] = "failed" if ts["mode"] == "paginate_publisher_apps" else "fetch_failed"
        if tool == "sensortower-get-sub-app-details":
            ts["final_hit_status"] = "fetch_failed"
            ts["confirmed_country"] = None

    def _finish_or_continue_metrics_after_error(self, ts: dict[str, Any], tool: str) -> None:
        if tool != "sensortower-get-app-performance-metrics" or "remaining_ids" not in ts:
            return
        # 当前失败子批已在 ledger 永久标 fetch_failed（由 ingest 写 fetch_failed 行），若还有后续子批则继续串行
        failed_set = set(ts.get("active_batch") or [])
        ts["remaining_ids"] = [x for x in ts.get("remaining_ids", []) if x not in failed_set]
        ts["done"] = False
        if ts["remaining_ids"]:
            ts["active_batch"] = list(ts["remaining_ids"][: int(ts["current_batch_size"])])
            ts["batch_counter"] = int(ts.get("batch_counter", 1)) + 1
            ts["current_batch_seq"] = ts["batch_counter"]
            ts["attempt_for_step"] = 0
        else:
            ts["done"] = True
            ts["status"] = "fetch_failed"

    def _advance_p0_ok(self, ts: dict[str, Any], step: dict[str, Any], payload: dict[str, Any]) -> None:
        data = payload.get("data") or []
        meta = payload.get("meta") or {}
        mc = meta.get("count")
        eff_limit = int(step["params"]["limit"])
        off = int(step["params"]["offset"])
        qpid = str(ts.get("publisher_id") or "")

        if ts.get("first_offset") is None:
            ts["first_offset"] = off
            ts["first_meta_count"] = mc
        ts["pages_fetched"] = int(ts.get("pages_fetched", 0)) + 1
        ts["rows_fetched"] = int(ts.get("rows_fetched", 0)) + len(data)
        ts["last_page_full"] = len(data) == eff_limit and len(data) > 0

        seen = set(ts.get("seen_ids") or [])
        page_ids: list[str] = []
        for r in data:
            if not isinstance(r, dict):
                continue
            rid = r.get("id")
            aid = r.get("app_id")
            if rid != aid:
                ts["row_id_mismatch"] = True
            key = str(aid if aid is not None else rid)
            page_ids.append(key)
            row_pid = r.get("publisher_id")
            if qpid and row_pid is not None and str(row_pid) != qpid:
                ts["non_primary_publisher_rows"] = int(ts.get("non_primary_publisher_rows", 0)) + 1
            if key in seen:
                ts["has_duplicate_ids"] = True
            else:
                seen.add(key)
                ts.setdefault("seen_ids", []).append(key)
        if len(set(page_ids)) != len(page_ids):
            ts["has_duplicate_ids"] = True

        if len(data) > 0 and mc is not None and not isinstance(mc, bool) and isinstance(mc, int):
            nmc = ts.setdefault("nonempty_meta_counts", [])
            if nmc and int(mc) != int(nmc[0]):
                ts["meta_count_drift"] = True
            nmc.append(int(mc))

        # 1) 500 行软护栏（§6.7.2.3）：存首包即停翻并暂停待裁
        if off == 0 and not ts.get("allow_large_full_enum") and mc is not None and int(mc) > int(ts.get("soft_cap_rows") or DEFAULT_SOFT_PAGE_CAP_ROWS):
            ts["soft_cap_paused_flag"] = True
            ts["done"] = True
            ts["status"] = "partial"
            self._stop_order("soft_page_cap_paused", f"soft page cap paused at offset=0: meta.count={mc} > soft_cap={ts.get('soft_cap_rows')} (allow_large_full_enum=false)")
            return

        # 2) 跨页/页内重复 ID 或非空页 meta.count 漂移：立即停该主体翻页，标 partial + pagination_drift_flag=1
        if ts.get("has_duplicate_ids") or ts.get("meta_count_drift"):
            ts["drift_stopped"] = True
            ts["done"] = True
            ts["status"] = "partial"
            return

        # 3) 自然终止：len(data) < 当次有效 limit（含整除空尾页 data=[], meta.count=0）
        if len(data) < eff_limit:
            ts["natural_stopped"] = True
            ts["done"] = True
            ts["status"] = "complete"
            return

        next_offset = off + eff_limit
        if mc is not None and next_offset > int(mc) + eff_limit:
            ts["meta_count_drift"] = True
            ts["drift_stopped"] = True
            ts["done"] = True
            ts["status"] = "partial"
            return

        # 4) max_pages 安全上限（如 G05 授权样本只翻 3 页）
        if ts.get("max_pages") is not None and int(ts["pages_fetched"]) >= int(ts["max_pages"]):
            ts["stopped_by_max_pages"] = True
            ts["done"] = True
            ts["status"] = "partial"
            return

        # 5) 推进下一页；attempt 对新页重置为 1
        ts["offset"] = next_offset
        ts["attempt_for_step"] = 0
        ts["backoff_retry_count"] = 0
        ts["done"] = False

    def _advance_p1_ok(self, ts: dict[str, Any], step: dict[str, Any], payload: dict[str, Any], task: dict[str, Any]) -> None:
        canon = ts.get("sub_canonical_country")
        if ts["mode"] == "single_call" and ts.get("max_fallbacks", 0) <= 0:
            status, confirmed = classify_store_hit(payload, str(step["params"]["country"]), canon)
            ts["final_hit_status"] = status
            ts["confirmed_country"] = confirmed
            ts["done"] = True
            ts["status"] = "done"
            return

        c = str(ts["current_country"])
        if ts.get("step") == "initial":
            dec = plan_p1_first_lookup(payload, ts.get("c1") or c, canon)
            if dec["need_fallback"] and int(ts.get("max_fallbacks", 1)) >= 1 and dec.get("next_country"):
                ts["step"] = "fallback"
                ts["fallback_used"] = True
                ts["fallback_country"] = dec["next_country"]
                ts["current_country"] = dec["next_country"]
                ts["attempt_for_step"] = 0
                ts["backoff_retry_count"] = 0
                ts["done"] = False
                return
            ts["final_hit_status"] = dec["store_hit_status"]
            ts["confirmed_country"] = dec["confirmed_country"]
            ts["done"] = True
            ts["status"] = "done"
            return

        fin = plan_p1_after_fallback(payload, c, canon)
        ts["final_hit_status"] = fin["store_hit_status"]
        ts["confirmed_country"] = fin["confirmed_country"]
        ts["done"] = True
        ts["status"] = "done"

    def _advance_metrics_ok(self, ts: dict[str, Any], step: dict[str, Any]) -> None:
        done_set = set(ts.get("active_batch") or [])
        ts["remaining_ids"] = [x for x in ts.get("remaining_ids", []) if x not in done_set]
        if ts["remaining_ids"]:
            ts["active_batch"] = list(ts["remaining_ids"][: int(ts["current_batch_size"])])
            ts["batch_counter"] = int(ts.get("batch_counter", 1)) + 1
            ts["current_batch_seq"] = ts["batch_counter"]
            ts["attempt_for_step"] = 0
            ts["backoff_retry_count"] = 0
            ts["done"] = False
        else:
            ts["done"] = True
            ts["status"] = "ok"

    # ---- 执行循环（注入 caller） ----

    @staticmethod
    def _call_caller(caller: Callable[..., Any], tool: str, params: dict[str, Any], meta: dict[str, Any]) -> Any:
        try:
            sig = inspect.signature(caller)
            try:
                sig.bind(tool, params, meta)
                return caller(tool, params, meta)
            except TypeError:
                pass
            try:
                sig.bind(tool, params)
                return caller(tool, params)
            except TypeError:
                pass
        except (ValueError, TypeError):
            # 内建可调用对象无 signature 时退回 2 参数标准约定
            pass
        return caller(tool, params)

    def run_loop(
        self,
        caller: Callable[..., Any],
        *,
        max_steps: int = 5000,
        no_sleep: bool = False,
        auto_pack: bool = True,
        bundle_out_path: str | Path | None = None,
    ) -> dict[str, Any]:
        """用注入的 `caller` 驱动串行执行循环直至停单，并（默认）封包输出 zip。

        `caller` 约定：可为 `caller(tool_name, params)` 或 `caller(tool_name, params, meta)`；返回业务 dict（视为
        inline）或捕获信封 dict（`spillover_file`/`tool_use_id`+`transcript_path`/`inline`/`error_text`/`status_code`），
        或直接抛异常（异常 `str(exc)`、`status_code`、`raw_bytes` 属性作为错误原文）。本助手不自己发网络请求。
        """
        steps = 0
        while True:
            nxt = self.next_step(reserve=True)
            if nxt["action"] == "stop":
                break
            if nxt["action"] == "capture_pending":
                nxt = nxt["pending_call"]
            steps += 1
            if steps > int(max_steps):
                self._stop_order("manual_stop", f"max_steps safety guard ({max_steps}) exceeded")
                self._save_checkpoint()
                break

            delay = int(nxt.get("sleep_before_call_seconds") or 0)
            if delay > 0 and not no_sleep and self.sleep_fn is not None:
                self.sleep_fn(delay)

            t0 = time.monotonic()
            try:
                ret = self._call_caller(caller, nxt["tool"], dict(nxt["params"]), dict(nxt))
                source = self._normalize_caller_return(ret)
            except Exception as exc:  # noqa: BLE001 - 捕获调用器抛出的工具错误文本并原样入账
                raw_b = getattr(exc, "raw_bytes", None)
                msg = getattr(exc, "message_text", None) or str(exc)
                source = {
                    "kind": "error",
                    "error_text": msg,
                    "status_code": getattr(exc, "status_code", None),
                    "raw_bytes": bytes(raw_b) if isinstance(raw_b, (bytes, bytearray)) else None,
                    "elapsed_ms": getattr(exc, "elapsed_ms", None),
                }
            elapsed_ms = int(round((time.monotonic() - t0) * 1000))
            if source.get("elapsed_ms") is None:
                source["elapsed_ms"] = max(0, elapsed_ms)
            self.capture_and_record(nxt, source)

        if auto_pack:
            pack_info = self.pack(out_path=bundle_out_path)
        else:
            pack_info = None
        return self.summary_result(pack_info=pack_info)

    @staticmethod
    def _normalize_caller_return(ret: Any) -> dict[str, Any]:
        if isinstance(ret, dict):
            if (
                ret.get("__outcome__") == "error"
                or ret.get("outcome") == "error"
                or ret.get("is_error") is True
                or ("error_text" in ret and ret.get("error_text") is not None)
            ):
                return dict(ret, kind="error") if "kind" not in ret else dict(ret)
            # 信封键检测（避免把含 `data`/`app_id` 的真实业务回包误判成信封）
            envelope_keys = {
                "spillover_file", "spillover_path", "tool_result_file", "tool_result_path",
                "tool_use_id", "transcript_path", "tool_response_text", "inline", "inline_payload",
            }
            is_envelope = any(k in ret for k in envelope_keys) or (
                "payload" in ret and not any(k in ret for k in ("app_id", "data", "searches"))
            )
            if is_envelope:
                return dict(ret)
            return {"kind": "ok", "inline": ret}
        if isinstance(ret, tuple) and len(ret) == 2:
            code_or_ok, body = ret
            if isinstance(code_or_ok, int) and not isinstance(code_or_ok, bool):
                if 200 <= int(code_or_ok) < 300:
                    if isinstance(body, (dict, str, bytes, bytearray)):
                        return {"kind": "ok", "inline": body, "status_code": int(code_or_ok)}
                else:
                    if isinstance(body, (bytes, bytearray)):
                        return {"kind": "error", "error_text": error_text_to_str(bytes(body)), "raw_bytes": bytes(body), "status_code": int(code_or_ok)}
                    return {"kind": "error", "error_text": str(body), "status_code": int(code_or_ok)}
            if isinstance(code_or_ok, bool):
                return {"kind": "ok", "inline": body} if code_or_ok else {"kind": "error", "error_text": str(body)}
        if isinstance(ret, (bytes, bytearray)):
            rb = bytes(ret)
            try:
                obj = json.loads(rb.decode("utf-8"))
                if isinstance(obj, dict):
                    return {"kind": "ok", "inline": rb}
            except Exception:
                pass
            return {"kind": "error", "error_text": rb.decode("utf-8", errors="replace"), "raw_bytes": rb}
        if isinstance(ret, str):
            try:
                obj = json.loads(ret)
                if isinstance(obj, dict):
                    return {"kind": "ok", "inline": ret}
            except Exception:
                pass
            return {"kind": "error", "error_text": ret}
        raise CaptureError(f"unsupported caller return type: {type(ret).__name__}")

    def summary_result(self, pack_info: dict[str, Any] | None = None) -> dict[str, Any]:
        ledger_rows = self._read_ledger_from_disk()
        n_ok = sum(1 for r in ledger_rows if r.get("outcome") == "ok")
        n_err = sum(1 for r in ledger_rows if r.get("outcome") == "error")
        task_results = {tk: self.task_summary(tk) for tk in self.task_order}
        out: dict[str, Any] = {
            "ok": True,
            "baseline_id": BASELINE_ID,
            "batch_id": self.batch_id,
            "run_id": self.run_id,
            "stage": self.stage,
            "concurrency": 1,
            "budget_cap_calls": self.budget_cap_calls,
            "calls_made": self.calls_made,
            "calls_total": len(ledger_rows),
            "calls_ok": n_ok,
            "calls_error": n_err,
            "budget_remaining": self.budget_remaining,
            "stopped": bool(self.state.get("stopped")),
            "stopped_reason": self._resolved_stopped_reason(),
            "stop_detail": self.state.get("stop_detail"),
            "breaker": dict(self.state.get("breaker") or {}),
            "backoff_delays": list(self.state.get("backoff_delays") or []),
            "task_results": task_results,
            "run_dir": str(self.run_dir.resolve()),
            "ledger_path": str(self.ledger_path.resolve()),
            "checkpoint_path": str(self.checkpoint_path.resolve()),
        }
        if pack_info is not None:
            out["bundle_path"] = pack_info["zip_path"]
            out["bundle_sha256"] = pack_info["sha256"]
            out["bundle_bytes"] = pack_info["bytes"]
            out["manifest"] = pack_info["manifest"]
            out["download_card"] = pack_info["download_card"]
        return out

    # ---- 封包 ----

    def pack(self, *, out_path: str | Path | None = None, packed_at_utc: str | None = None) -> dict[str, Any]:
        """打包当前工单台账与原包为 `st_bundle_<run_id>.zip`（含 `bundle_manifest.json`）。"""
        ledger_rows = self._read_ledger_from_disk()
        seqs = [int(r["call_seq"]) for r in ledger_rows]
        if seqs != list(range(1, len(seqs) + 1)):
            raise PackSecurityError(f"ledger call_seq not contiguous from 1: {seqs}")
        if len(ledger_rows) > self.budget_cap_calls:
            raise PackSecurityError(f"ledger calls {len(ledger_rows)} exceed budget_cap_calls {self.budget_cap_calls}")

        packed_at = packed_at_utc or self._now_iso()
        ledger_b = b"" if not ledger_rows else (
            "".join(json.dumps(r, ensure_ascii=False) + "\n" for r in ledger_rows).encode("utf-8")
        )
        # 校验磁盘 ledger 与解析行重序列化等价（本助手自己写出的 ledger 每行紧凑度不固定，直接复用磁盘原始字节以保持自洽）
        if self.ledger_path.is_file():
            disk_ledger_b = self.ledger_path.read_bytes()
            if disk_ledger_b.strip():
                ledger_b = disk_ledger_b

        entries: dict[str, bytes] = {}
        mfiles: list[dict[str, Any]] = []
        raw_seen: set[str] = set()
        for r in ledger_rows:
            raw_rel = str(r["raw_relpath"])
            pp = PurePosixPath(raw_rel)
            if not raw_rel.startswith("raw/") or pp.is_absolute() or ".." in pp.parts or "\\" in raw_rel or ":" in raw_rel:
                raise PackSecurityError(f"unsafe raw_relpath in ledger: {raw_rel}")
            if raw_rel in raw_seen:
                raise PackSecurityError(f"duplicate raw_relpath in ledger: {raw_rel}")
            raw_seen.add(raw_rel)
            raw_file = self.run_dir / Path(*pp.parts)
            if not raw_file.is_file():
                raise PackSecurityError(f"ledger raw file missing on disk: {raw_rel}")
            b = raw_file.read_bytes()
            if len(b) != int(r["raw_bytes"]) or sha256_bytes(b) != str(r["raw_sha256"]).lower():
                raise PackSecurityError(f"raw file bytes/sha256 mismatch with ledger (tamper detected): {raw_rel}")
            entries[raw_rel] = b
            mfiles.append(
                {
                    "relpath": raw_rel,
                    "bytes": len(b),
                    "sha256": sha256_bytes(b),
                    "call_seq": int(r["call_seq"]),
                    "capture_mode": r["capture_mode"],
                }
            )

        # raw/ 目录内不得存在未入账孤儿文件（临时 .part 已在捕获流程清理）
        for p in self.raw_dir.rglob("*"):
            if p.is_file():
                rel = p.relative_to(self.run_dir).as_posix()
                if rel not in raw_seen:
                    raise PackSecurityError(f"untracked orphan file in raw/ not referenced by ledger: {rel}")

        entries[LEDGER_FILENAME] = ledger_b
        mfiles.append(
            {
                "relpath": LEDGER_FILENAME,
                "bytes": len(ledger_b),
                "sha256": sha256_bytes(ledger_b),
                "call_seq": None,
                "capture_mode": None,
            }
        )

        total_uncomp = 0
        for rel, b in entries.items():
            if len(b) > MAX_SINGLE_FILE_BYTES:
                raise PackSecurityError(f"single file exceeds 10 MiB cap: {rel} ({len(b)} bytes)")
            total_uncomp += len(b)
            for label, pat in CREDENTIAL_PATTERN_SPECS:
                if pat.search(b):
                    raise PackSecurityError(f"credential leak pattern '{label}' found in {rel}; refuse to pack")
        if total_uncomp > MAX_TOTAL_UNCOMPRESSED_BYTES:
            raise PackSecurityError(f"total uncompressed size exceeds 100 MiB cap: {total_uncomp}")

        n_ok = sum(1 for r in ledger_rows if r.get("outcome") == "ok")
        n_err = sum(1 for r in ledger_rows if r.get("outcome") == "error")
        stopped_reason = self._resolved_stopped_reason()
        if stopped_reason not in STOPPED_REASONS:
            stopped_reason = "manual_stop"

        manifest = {
            "schema_version": BUNDLE_MANIFEST_SCHEMA_VERSION,
            "batch_id": self.batch_id,
            "run_id": self.run_id,
            "stage": self.stage,
            "runner_version": str(self.version_info.get("runner_version") or self.version_info.get("pipeline_version") or DEFAULT_PIPELINE_VERSION),
            "packed_at_utc": packed_at,
            "calls_total": len(ledger_rows),
            "calls_ok": n_ok,
            "calls_error": n_err,
            "stopped_reason": stopped_reason,
            "files": mfiles,
        }

        out_zip = Path(out_path) if out_path is not None else (self.run_dir / f"st_bundle_{self.run_id}.zip")
        out_zip.parent.mkdir(parents=True, exist_ok=True)
        manifest_bytes = json.dumps(manifest, ensure_ascii=False, indent=2).encode("utf-8")

        dt = self._zip_datetime(packed_at)
        zip_data = self._build_zip_bytes(entries, manifest_bytes, dt, compress=True)
        if self._zip_has_excess_ratio(zip_data):
            zip_data = self._build_zip_bytes(entries, manifest_bytes, dt, compress=False)

        tmp_zip = out_zip.with_name(out_zip.name + f".tmp.{os.getpid()}")
        tmp_zip.write_bytes(zip_data)
        os.replace(tmp_zip, out_zip)

        manifest_disk = self.run_dir / MANIFEST_FILENAME
        manifest_disk.write_bytes(manifest_bytes)

        final_b = out_zip.read_bytes()
        sha = sha256_bytes(final_b)
        return {
            "zip_path": str(out_zip.resolve()),
            "filename": out_zip.name,
            "bytes": len(final_b),
            "sha256": sha,
            "manifest": manifest,
            "manifest_path": str(manifest_disk.resolve()),
            "download_card": {
                "title": f"ST 采集回传包 {self.run_id}",
                "file_path": str(out_zip.resolve()),
                "filename": out_zip.name,
                "sha256": sha,
                "bytes": len(final_b),
                "stopped_reason": stopped_reason,
                "calls_total": len(ledger_rows),
                "calls_ok": n_ok,
                "calls_error": n_err,
            },
        }

    @staticmethod
    def _zip_datetime(iso_ts: str) -> tuple[int, int, int, int, int, int]:
        try:
            dt = datetime.strptime(str(iso_ts)[:19], "%Y-%m-%dT%H:%M:%S")
            if dt.year < 1980:
                dt = datetime(1980, 1, 1, 0, 0, 0)
            return (dt.year, dt.month, dt.day, dt.hour, dt.minute, dt.second)
        except Exception:
            return (2026, 1, 1, 0, 0, 0)

    @staticmethod
    def _build_zip_bytes(entries: dict[str, bytes], manifest_bytes: bytes, dt: tuple[int, ...], *, compress: bool) -> bytes:
        import io

        buf = io.BytesIO()
        compression = zipfile.ZIP_DEFLATED if compress else zipfile.ZIP_STORED
        with zipfile.ZipFile(buf, "w", compression=compression) as zf:
            ordered_names = sorted(entries.keys()) + [MANIFEST_FILENAME]
            for name in ordered_names:
                data = manifest_bytes if name == MANIFEST_FILENAME else entries[name]
                zi = zipfile.ZipInfo(filename=name, date_time=dt)  # type: ignore[arg-type]
                zi.compress_type = compression
                zi.create_system = 3
                zi.external_attr = (stat.S_IFREG | 0o644) << 16
                zf.writestr(zi, data)
        return buf.getvalue()

    @staticmethod
    def _zip_has_excess_ratio(zip_data: bytes) -> bool:
        import io

        with zipfile.ZipFile(io.BytesIO(zip_data), "r") as zf:
            infos = [zi for zi in zf.infolist() if not zi.is_dir()]
            total_u = sum(zi.file_size for zi in infos)
            total_c = sum(max(1, zi.compress_size) for zi in infos)
            for zi in infos:
                if zi.file_size > 0 and zi.file_size / max(1, zi.compress_size) > (MAX_COMPRESSION_RATIO * 0.9):
                    return True
            if total_u > 0 and total_u / max(1, total_c) > (MAX_COMPRESSION_RATIO * 0.9):
                return True
        return False


def run_work_order(
    caller: Callable[..., Any],
    work_order: dict[str, Any] | None = None,
    *,
    work_order_path: str | Path | None = None,
    run_dir: str | Path | None = None,
    data_root: str | Path | None = None,
    project_id: str | None = None,
    sleep_fn: Callable[[float], None] | None = None,
    clock_fn: Callable[[], str] | None = None,
    no_sleep: bool = False,
    auto_pack: bool = True,
    bundle_out_path: str | Path | None = None,
    transcript_path: str | Path | None = None,
    transcript_dirs: list[str | Path] | None = None,
    max_steps: int = 5000,
) -> dict[str, Any]:
    """模块级便捷入口：构造 `CloudRunner` 并运行注入 `caller` 的执行循环。"""
    wo = load_work_order(work_order, work_order_path)
    runner = CloudRunner(
        wo,
        run_dir=run_dir,
        data_root=data_root,
        project_id=project_id,
        sleep_fn=sleep_fn,
        clock_fn=clock_fn,
        transcript_path=transcript_path,
        transcript_dirs=transcript_dirs,
    )
    return runner.run_loop(
        caller,
        max_steps=max_steps,
        no_sleep=no_sleep,
        auto_pack=auto_pack,
        bundle_out_path=bundle_out_path,
    )


def pack_run_dir(
    run_dir: str | Path,
    work_order: dict[str, Any],
    *,
    out_path: str | Path | None = None,
    packed_at_utc: str | None = None,
) -> dict[str, Any]:
    runner = CloudRunner(work_order, run_dir=run_dir)
    return runner.pack(out_path=out_path, packed_at_utc=packed_at_utc)


# ---------------------------------------------------------------------------
# 外部桥执行（`run --bridge-command`）：桥负责调 MCP；helper 本身不发 HTTP
# ---------------------------------------------------------------------------


def make_subprocess_bridge(bridge_command: list[str], *, cwd: str | None = None, timeout_seconds: float = 180.0) -> Callable[..., dict[str, Any]]:
    """构造通过子进程标准输入/输出 JSON 交换的外部调用桥（桥内如何实现 MCP 由部署方决定）。"""

    def _bridge(tool: str, params: dict[str, Any], meta: dict[str, Any]) -> Any:
        payload_in = json.dumps({"tool": tool, "params": params, "call_seq": meta.get("call_seq"), "task_key": meta.get("task_key")}, ensure_ascii=False)
        proc = subprocess.run(
            bridge_command,
            input=payload_in.encode("utf-8"),
            capture_output=True,
            cwd=cwd,
            timeout=timeout_seconds,
        )
        out_b = proc.stdout or b""
        err_b = proc.stderr or b""
        if proc.returncode != 0 and not out_b.strip():
            return {"kind": "error", "error_text": err_b.decode("utf-8", errors="replace") or f"bridge exited {proc.returncode}"}
        try:
            return json.loads(out_b.decode("utf-8"))
        except Exception:
            text = out_b.decode("utf-8", errors="replace") or err_b.decode("utf-8", errors="replace")
            return {"kind": "ok", "inline": text}

    return _bridge


# ---------------------------------------------------------------------------
# CLI：next-task / record / run / pack / init / status
# ---------------------------------------------------------------------------


def _add_common_run_args(p: argparse.ArgumentParser) -> None:
    p.add_argument("--work-order", dest="work_order", default=None, help="work_order JSON 路径")
    p.add_argument("--run-dir", dest="run_dir", default=None, help="运行目录（含 raw/、calls_ledger.jsonl、checkpoint.json）")
    p.add_argument("--data-root", dest="data_root", default=None, help="持久根目录（默认 /data-cfs-extra/project_data）")
    p.add_argument("--project-id", dest="project_id", default=None, help="项目 ID（用于 <data_root>/<project_id>/st_runs/<run_id>）")
    p.add_argument("--run-id", dest="run_id", default=None)


def _resolve_wo_and_rundir_from_args(args: argparse.Namespace, *, wo_required: bool = True) -> tuple[dict[str, Any] | None, Path]:
    wo = None
    if getattr(args, "work_order", None):
        wo = load_work_order(None, args.work_order)
    if wo is None and wo_required:
        raise WorkOrderValidationError("--work-order is required for this subcommand")
    run_dir = resolve_run_dir(
        getattr(args, "run_dir", None),
        data_root=getattr(args, "data_root", None),
        project_id=getattr(args, "project_id", None),
        run_id=getattr(args, "run_id", None) or (wo.get("run_id") if wo else None),
        work_order=wo,
    )
    return wo, run_dir


def _print_json(obj: Any, *, stream: Any = None) -> None:
    print(json.dumps(obj, ensure_ascii=False, indent=2, default=str), file=(sys.stdout if stream is None else stream))


def build_cli_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="st_cloud_helper.py", description="ST B3 pure-stdlib cloud serial collector helper (offline-friendly)")
    sub = parser.add_subparsers(dest="command", required=True)

    p_init = sub.add_parser("init", help="初始化运行目录与 checkpoint（不执行任何 MCP 调用）")
    _add_common_run_args(p_init)
    p_init.set_defaults(func=_cli_init)

    p_next = sub.add_parser("next-task", help="按串行状态机输出下一动作（call_tool / capture_pending / stop）")
    _add_common_run_args(p_next)
    p_next.add_argument("--no-sleep", action="store_true", default=False, help="若 next-task 内含退避等待，不实际 sleep（默认 next-task 不代睡，由 sleep_seconds 字段告知）")
    p_next.set_defaults(func=_cli_next_task)

    p_rec = sub.add_parser("record", aliases=["capture"], help="记录刚完成的一次 MCP 调用（四档捕获 + 强校验 + 追加台账/checkpoint）")
    _add_common_run_args(p_rec)
    p_rec.add_argument("--task-key", default=None)
    p_rec.add_argument("--spillover-file", "--spillover-path", "--tool-result-file", dest="spillover_file", default=None)
    p_rec.add_argument("--tool-response-text", dest="tool_response_text", default=None, help="harness 工具返回提示原文（自动识别 tool-results 路径）")
    p_rec.add_argument("--tool-use-id", dest="tool_use_id", default=None)
    p_rec.add_argument("--transcript-path", "--transcript", dest="transcript_path", default=None)
    p_rec.add_argument("--transcript-dir", dest="transcript_dirs", action="append", default=None)
    p_rec.add_argument("--inline-json", dest="inline_json", default=None)
    p_rec.add_argument("--inline-file", dest="inline_file", default=None)
    p_rec.add_argument("--error-text", dest="error_text", default=None)
    p_rec.add_argument("--error-file", dest="error_file", default=None)
    p_rec.add_argument("--status-code", dest="status_code", type=int, default=None)
    p_rec.add_argument("--elapsed-ms", dest="elapsed_ms", type=int, default=None)
    p_rec.add_argument("--prefer", default="auto", choices=["auto", "spillover", "transcript", "inline"])
    p_rec.set_defaults(func=_cli_record)

    p_run = sub.add_parser("run", aliases=["execute"], help="串行执行循环（通过 --bridge-command 外部桥调用；helper 自身不联网）")
    _add_common_run_args(p_run)
    p_run.add_argument("--bridge-command", dest="bridge_command", nargs="+", required=True, help="外部桥命令（stdin 收 {tool,params} JSON，stdout 回 JSON）")
    p_run.add_argument("--no-sleep", action="store_true", default=False)
    p_run.add_argument("--max-steps", type=int, default=5000)
    p_run.add_argument("--out-zip", dest="out_zip", default=None)
    p_run.add_argument("--no-pack", dest="no_pack", action="store_true", default=False)
    p_run.set_defaults(func=_cli_run)

    p_pack = sub.add_parser("pack", help="打包 st_bundle_<run_id>.zip（含 bundle_manifest.json）")
    _add_common_run_args(p_pack)
    p_pack.add_argument("--out-zip", dest="out_zip", default=None)
    p_pack.add_argument("--stopped-reason", dest="stopped_reason", default=None, choices=list(STOPPED_REASONS), help="显式指定停单原因（默认沿用 checkpoint 状态）")
    p_pack.set_defaults(func=_cli_pack)

    p_st = sub.add_parser("status", help="输出当前台账/预算/熔断/任务状态摘要")
    _add_common_run_args(p_st)
    p_st.set_defaults(func=_cli_status)
    return parser


def _cli_init(args: argparse.Namespace) -> int:
    wo, run_dir = _resolve_wo_and_rundir_from_args(args)
    runner = CloudRunner(wo, run_dir=run_dir)
    _print_json(runner.summary_result())
    return 0


def _cli_next_task(args: argparse.Namespace) -> int:
    wo, run_dir = _resolve_wo_and_rundir_from_args(args)
    runner = CloudRunner(wo, run_dir=run_dir)
    out = runner.next_step(reserve=True)
    # next-task 不自行 sleep（避免云端 LLM 长阻塞不可控），在返回里明确给出 sleep_before_call_seconds 供按 RUNBOOK 执行退避
    out["next-task_note"] = "concurrency=1: invoke only this single tool once, then immediately call `record` with capture info."
    _print_json(out)
    return 0


def _cli_record(args: argparse.Namespace) -> int:
    wo, run_dir = _resolve_wo_and_rundir_from_args(args)
    runner = CloudRunner(wo, run_dir=run_dir)
    pc = runner.state.get("pending_call")
    if pc is not None and pc.get("call_seq") == runner.calls_made + 1:
        step = dict(pc)
        if args.task_key and args.task_key != step["task_key"]:
            raise WorkOrderValidationError(f"--task-key {args.task_key} != pending_call task_key {step['task_key']}")
    else:
        # 允许手工 record：按 task 状态机生成当前应有 step（仍需过预算闸）
        nxt = runner.next_step(reserve=True)
        if nxt["action"] != "call_tool":
            _print_json({"ok": False, "action": nxt["action"], "stopped_reason": nxt.get("stopped_reason"), "reason": "no pending task to record"})
            return 2
        step = nxt
        if args.task_key and args.task_key != step["task_key"]:
            raise WorkOrderValidationError(f"--task-key {args.task_key} != expected next task {step['task_key']}")

    source: dict[str, Any] = {"prefer": args.prefer, "status_code": args.status_code, "elapsed_ms": args.elapsed_ms}
    if args.transcript_path:
        source["transcript_path"] = args.transcript_path
    if args.transcript_dirs:
        source["transcript_dirs"] = args.transcript_dirs
    if args.tool_response_text:
        source["tool_response_text"] = args.tool_response_text

    if args.spillover_file:
        source["spillover_file"] = args.spillover_file
    if args.tool_use_id:
        source["tool_use_id"] = args.tool_use_id

    if args.error_file:
        source["kind"] = "error"
        source["raw_bytes"] = Path(args.error_file).read_bytes()
        source["error_text"] = error_text_to_str(source["raw_bytes"])
    elif args.error_text is not None:
        source["kind"] = "error"
        source["error_text"] = args.error_text
    elif args.inline_file:
        source["inline"] = Path(args.inline_file).read_bytes()
    elif args.inline_json is not None:
        source["inline"] = args.inline_json

    row = runner.capture_and_record(step, source)
    _print_json({"ok": True, "ledger_row": row, "runner": runner.summary_result()})
    return 0


def _cli_run(args: argparse.Namespace) -> int:
    wo, run_dir = _resolve_wo_and_rundir_from_args(args)
    runner = CloudRunner(wo, run_dir=run_dir)
    bridge = make_subprocess_bridge(list(args.bridge_command), cwd=str(run_dir))
    res = runner.run_loop(
        bridge,
        max_steps=int(args.max_steps),
        no_sleep=bool(args.no_sleep),
        auto_pack=not args.no_pack,
        bundle_out_path=args.out_zip,
    )
    _print_json(res)
    return 0


def _cli_pack(args: argparse.Namespace) -> int:
    wo, run_dir = _resolve_wo_and_rundir_from_args(args)
    runner = CloudRunner(wo, run_dir=run_dir)
    if args.stopped_reason:
        runner.state["stopped"] = True
        runner.state["stopped_reason"] = args.stopped_reason
        runner._save_checkpoint()
    info = runner.pack(out_path=args.out_zip)
    _print_json({
        "ok": True,
        **{k: v for k, v in info.items() if k != "manifest"},
        "calls_total": info["manifest"]["calls_total"],
        "calls_ok": info["manifest"]["calls_ok"],
        "calls_error": info["manifest"]["calls_error"],
        "stopped_reason": info["manifest"]["stopped_reason"],
    })
    return 0


def _cli_status(args: argparse.Namespace) -> int:
    wo, run_dir = _resolve_wo_and_rundir_from_args(args, wo_required=False)
    if wo is None:
        wo_path = run_dir / "work_order.json"
        if wo_path.is_file():
            wo = load_work_order(None, wo_path)
    if wo is None:
        ledger_rows = []
        lp = run_dir / LEDGER_FILENAME
        if lp.is_file():
            ledger_rows = [json.loads(line) for line in lp.read_text(encoding="utf-8").splitlines() if line.strip()]
        _print_json({"run_dir": str(run_dir), "calls_total": len(ledger_rows)})
        return 0
    runner = CloudRunner(wo, run_dir=run_dir)
    _print_json(runner.summary_result())
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = build_cli_parser()
    args = parser.parse_args(argv)
    try:
        return int(args.func(args))
    except Exception as exc:  # noqa: BLE001
        _print_json({"ok": False, "error_type": type(exc).__name__, "error": str(exc)}, stream=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
