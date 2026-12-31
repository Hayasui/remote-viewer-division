"""ST 首期 B3 云端最小 schema 强校验（纯标准库、零第三方依赖、独立自足）。

基线：ST-OFFLINE-v1.0-20261229（签认生效版 SHA-256 前 16 位 3ae3844e494c8df5）。
口径严格对齐本机 B1 `st_rvd.verifier.validate_inline_payload`：
- 回包根必须为 JSON 对象（dict）；
- 递归拒绝字符串化 `"null"`（`prefix` / `value` 字段值为 `"null"`/`"NULL"` 等）；
- `sensortower-get-sub-app-details` 校验全部 50 个顶层键、非空 `app_id`、回显 `app_id`/`country` 与请求一致；
- `sensortower-get-publisher-apps` 校验 `data` 列表、`meta.count` 整数、禁止纯数字原生 publisher_id；
- `sensortower-get-app-performance-metrics` 校验 `data` 列表；
- 永久禁用工具与非白名单工具一律拒收。

本模块不 import 本机 `st_rvd`，不访问网络、不读写凭据；既供 `agent_inline_serialized` 保底捕获强校验，
也在 spillover 复制与 transcript 提取落盘前做同源强校验，避免云端脏 JSON 流入回传包。
"""

from __future__ import annotations

import json
import re
from typing import Any

__all__ = [
    "DETAIL_REQUIRED_KEYS",
    "CORE_ALLOWED_TOOLS",
    "FORBIDDEN_TOOLS",
    "CAPTURE_MODES",
    "InlineValidationError",
    "canonical_tool_name",
    "is_valid_unified_publisher_id",
    "validate_inline_payload",
    "validate_inline_json",
    "assert_valid_inline_payload",
]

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
CAPTURE_MODES = (
    "harness_spillover_copied",
    "transcript_extracted",
    "agent_inline_serialized",
    "error_text",
)

# 23 份真子包详情回包共有的 50 个顶层键（与 B1 constants.DETAIL_REQUIRED_KEYS 完全一致）
DETAIL_REQUIRED_KEYS = (
    "active",
    "advertised_on_any_network",
    "app_id",
    "app_view_url",
    "available_countries",
    "categories",
    "cohort_id",
    "content_rating",
    "country",
    "country_release_date",
    "current_version",
    "description",
    "feature_graphic",
    "file_size",
    "first_released_in",
    "game_intel_data",
    "has_in_app_purchases",
    "humanized_worldwide_last_month_downloads",
    "humanized_worldwide_last_month_revenue",
    "icon_url",
    "installs",
    "language",
    "minimum_os_version",
    "name",
    "os",
    "pre_order_countries",
    "price",
    "publisher_country",
    "publisher_id",
    "publisher_name",
    "publisher_profile_url",
    "rating",
    "rating_breakdown",
    "rating_count",
    "recent_release_date",
    "release_date",
    "release_status",
    "screenshots",
    "stock_ticker",
    "store_removal_date",
    "support_url",
    "supported_languages",
    "top_countries",
    "top_in_app_purchases",
    "trailers",
    "valid_countries",
    "website_url",
    "worldwide_last_month_downloads",
    "worldwide_last_month_revenue",
    "worldwide_release_date",
)

_UNIFIED_PUBLISHER_ID_RE = re.compile(r"^[0-9a-f]{24}$")


class InlineValidationError(ValueError):
    """inline / 落盘回包强校验失败（携带逐条 `errors`）。"""

    def __init__(self, errors: list[str]) -> None:
        self.errors = list(errors)
        super().__init__("inline payload validation failed: " + "; ".join(self.errors[:8]))


def canonical_tool_name(tool_name: str) -> str:
    """去掉可选的 MCP 连接器前缀 `mcp__xxx__`，返回 `sensortower-*` 标准工具名。"""
    if not isinstance(tool_name, str):
        return ""
    return tool_name.rsplit("__", 1)[-1] if "__" in tool_name else tool_name


def is_valid_unified_publisher_id(value: object) -> bool:
    return isinstance(value, str) and bool(_UNIFIED_PUBLISHER_ID_RE.match(value))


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


def _params_dict(params: Any) -> dict[str, Any]:
    if params is None:
        return {}
    if isinstance(params, dict):
        return params
    if isinstance(params, str):
        try:
            parsed = json.loads(params)
            return parsed if isinstance(parsed, dict) else {}
        except Exception:
            return {}
    return {}


def validate_inline_payload(payload: Any, tool_name: str, params: Any = None) -> list[str]:
    """与 B1 `verifier.validate_inline_payload` 返回完全同构的错误列表（空列表 = 通过）。"""
    errors: list[str] = []
    canon = canonical_tool_name(tool_name)
    p = _params_dict(params)

    if not isinstance(payload, dict):
        return [f"payload root must be a JSON object for {canon}"]

    for hit in _find_stringified_nulls(payload):
        errors.append(hit)

    if canon == "sensortower-get-sub-app-details":
        missing = [k for k in DETAIL_REQUIRED_KEYS if k not in payload]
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


def validate_inline_json(raw: str | bytes | bytearray, tool_name: str, params: Any = None) -> tuple[Any | None, list[str]]:
    """严格 UTF-8 解码 + JSON 解析 + `validate_inline_payload` 强校验；失败返回 `(None, errors)`。"""
    try:
        if isinstance(raw, (bytes, bytearray)):
            text = bytes(raw).decode("utf-8")
        elif isinstance(raw, str):
            text = raw
        else:
            return None, [f"raw JSON input must be str or bytes, got {type(raw).__name__}"]
    except UnicodeDecodeError as exc:
        return None, [f"payload is not valid UTF-8: {exc}"]

    try:
        payload = json.loads(text)
    except Exception as exc:
        return None, [f"invalid JSON syntax: {exc}"]

    errs = validate_inline_payload(payload, tool_name, params)
    return (payload if not errs else None), errs


def assert_valid_inline_payload(payload: Any, tool_name: str, params: Any = None) -> dict[str, Any]:
    """校验通过返回原 `dict`；失败抛 `InlineValidationError`，绝不放行脏载荷。"""
    errs = validate_inline_payload(payload, tool_name, params)
    if errs:
        raise InlineValidationError(errs)
    return payload
