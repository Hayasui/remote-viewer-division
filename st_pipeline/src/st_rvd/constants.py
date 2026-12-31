"""ST 首期离线管线 B1 常量与状态字典。

基线：ST-OFFLINE-v1.0-20261229（签认生效版 SHA-256 前 16 位 3ae3844e494c8df5）。
本模块只含常量与纯校验小函数，不触碰网络、不读写数据库。
"""

from __future__ import annotations

import re

BASELINE_ID = "ST-OFFLINE-v1.0-20261229"
BASELINE_SPEC_SHA256_PREFIX = "3ae3844e494c8df5"
PIPELINE_VERSION = "st-rvd-b1-1.0.0"

WORK_ORDER_SCHEMA_VERSION = "st-wo-1.0"
BUNDLE_MANIFEST_SCHEMA_VERSION = "st-bm-1.0"

CUTOFF_DATE = "2026-11-30"
CUM_START_DATE = "2010-01-01"
RECENT_START_DATE = "2026-06-01"

# §6.1.4 ST MCP 工具白名单与永久禁用名单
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

TOOL_SUFFICES = {
    "sensortower-search-entities": "search_entities",
    "sensortower-get-publisher-apps": "get_publisher_apps",
    "sensortower-get-sub-app-details": "get_sub_app_details",
    "sensortower-get-app-performance-metrics": "get_app_performance_metrics",
    "sensortower-get-top-apps": "get_top_apps",
}

# §6.3.3 安全验包硬约束
MAX_SINGLE_FILE_BYTES = 10 * 1024 * 1024  # 10 MiB
MAX_TOTAL_UNCOMPRESSED_BYTES = 100 * 1024 * 1024  # 100 MiB
MAX_COMPRESSION_RATIO = 50.0
ALLOWED_ZIP_EXTENSIONS = frozenset({".json", ".jsonl", ".txt", ".md"})
MANIFEST_FILENAME = "bundle_manifest.json"
LEDGER_FILENAME = "calls_ledger.jsonl"
ARCHIVE_META_FILENAME = "archive_meta.json"
WORK_ORDER_FILENAME = "work_order.json"

# 凭据泄露特征（对探针全部 json/txt 回包验证 0 误伤）
CREDENTIAL_PATTERN_SPECS = (
    ("authorization_header", rb"Authorization\s*:"),
    ("bearer_token", rb"\bBearer\s+\S+"),
    ("cookie_header", rb"Cookie\s*:"),
    ("set_cookie_header", rb"Set-Cookie\s*:"),
    ("api_key_token", rb"(?i)api_key"),
    ("x_api_key_header", rb"(?i)x-api-key\s*:"),
    ("json_access_token", rb'"access_token"\s*:\s*"[^"]+"'),
    ("json_refresh_token", rb'"refresh_token"\s*:\s*"[^"]+"'),
)

# 23 份真子包详情回包共有的 50 个顶层键（§6.3.2 详情 50 键强校验）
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

# §6.6.2 状态枚举字典
COVERAGE_STATUSES = ("complete", "partial", "not_enumerable", "failed")
SCOPE_POLICIES = ("full_enum", "subsidiary_only", "known_apps_only")

STORE_HIT_STATUSES = (
    "hit_us",
    "hit_canonical_fallback",
    "hit_other_valid_fallback",
    "inactive_or_delisted_residual",
    "no_valid_country_unconfirmed",
    "miss_fallback_exhausted",
    "fetch_failed",
    "not_requested",
)

VALUE_STATUSES = (
    "positive_value",
    "explicit_zero",
    "field_null",
    "no_data_in_window",
    "display_placeholder",
    "fetch_failed",
    "not_requested",
)

NOT_REQUESTED_REASONS = (
    "post_cutoff_skipped",
    "candidate_marked_skip",
    "optional_window_disabled",
    "budget_deferred",
)

GAME_INTEL_STATUSES = (
    "populated",
    "empty_object",
    "key_missing",
    "fetch_failed",
    "not_requested",
)

WINDOW_ELIGIBILITY_VALUES = ("in_window", "post_cutoff_launch", "release_date_unknown")

SUB_ENUM_STATUS_VALUES = ("positive_value", "explicit_zero", "field_null")

ASSET_TYPES = (
    "icon",
    "feature_graphic",
    "screenshot",
    "trailer_video",
    "trailer_poster",
)

WINDOW_TYPES = ("cumulative_2010", "recent_6m")
METRIC_NAMES = ("downloads", "revenue")

CANDIDATE_SOURCES = (
    "ads02_signed_csv",
    "ads02_core_passthrough",
    "ads02_confirmed_rule",
)
SELECTION_TIERS = ("must_p1", "secondary_platform", "skip")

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

METRIC_SOURCE = "Sensor Tower MCP / get-app-performance-metrics"
PUB_APPS_SOURCE = "Sensor Tower MCP / get-publisher-apps"
ENUM_30D_NOTE = "sort_reference_only"
REVENUE_SCOPE_NOTE = "store_iap_estimate_usd_excl_ads_gross_net_unspecified"
DERIVED_URL_NOTE = "derived_from_native_id_and_confirmed_country_accessibility_unverified"

COUNTRY_READABILITY_PREFERENCE = [
    "GB",
    "CA",
    "AU",
    "SG",
    "JP",
    "KR",
    "TW",
    "HK",
    "CN",
    "DE",
    "FR",
    "BR",
    "RU",
]

GOSSIP_HARBOR_UNIFIED_ID = "62997510bafac62d04f854a3"
GOSSIP_HARBOR_RECENT_REVENUE_BASELINE = "621898001.17"
GOSSIP_HARBOR_SENTINEL_TOLERANCE = "0.01"

ENUM_LIMIT_LADDER = (100, 50, 25, 10)
METRICS_LIMIT_LADDER = (50, 25, 10)
DEFAULT_ENUM_LIMIT = 100
DEFAULT_SOFT_PAGE_CAP_ROWS = 500
DEFAULT_METRICS_BATCH_SIZE = 50
BACKOFF_SECONDS = (15, 45)
MAX_BACKOFF_RETRIES = 2
CIRCUIT_BREAKER_429_THRESHOLD = 2
CIRCUIT_BREAKER_5XX_TIMEOUT_THRESHOLD = 3

# 纯机械提示关键词（仅辅助 Ads02 阅览，不删行不筛选）
HINT_KEYWORDS = ("merge", "合成", "合并")

UNIFIED_PUBLISHER_ID_RE = re.compile(r"^[0-9a-f]{24}$")

DEFAULT_POLICY = {
    "cutoff_date": CUTOFF_DATE,
    "cum_start_date": CUM_START_DATE,
    "recent_start_date": RECENT_START_DATE,
    "recent_enabled": True,
    "enum_limit_ladder": list(ENUM_LIMIT_LADDER),
    "enum_auto_page_soft_cap_rows": DEFAULT_SOFT_PAGE_CAP_ROWS,
    "metrics_batch_size": DEFAULT_METRICS_BATCH_SIZE,
    "skip_p2_for_post_cutoff": False,
    "allowed_tools": list(CORE_ALLOWED_TOOLS),
    "initial_enum_limit": DEFAULT_ENUM_LIMIT,
    "sort_by": "downloads",
    "metrics_limit_ladder": list(METRICS_LIMIT_LADDER),
    "backoff_seconds": list(BACKOFF_SECONDS),
    "max_backoff_retries": MAX_BACKOFF_RETRIES,
    "circuit_breaker_429_threshold": CIRCUIT_BREAKER_429_THRESHOLD,
    "circuit_breaker_5xx_timeout_threshold": CIRCUIT_BREAKER_5XX_TIMEOUT_THRESHOLD,
    "revenue_sentinel_unified_app_id": GOSSIP_HARBOR_UNIFIED_ID,
    "revenue_sentinel_recent_expected": GOSSIP_HARBOR_RECENT_REVENUE_BASELINE,
    "revenue_sentinel_tolerance": GOSSIP_HARBOR_SENTINEL_TOLERANCE,
    "revenue_scope_note": REVENUE_SCOPE_NOTE,
}

PCSB_SIGNATURE = "/pcsb/"


def canonical_tool_name(tool_name: str) -> str:
    """去掉可选的 MCP 连接器前缀 mcp__xxx__，返回 sensortower-* 标准工具名。"""
    if not isinstance(tool_name, str):
        return ""
    return tool_name.rsplit("__", 1)[-1] if "__" in tool_name else tool_name


def is_valid_unified_publisher_id(value: object) -> bool:
    return isinstance(value, str) and bool(UNIFIED_PUBLISHER_ID_RE.match(value))


def validate_tool_allowed(tool_name: str, allowed_tools=None) -> str:
    """校验工具在白名单内且不在永久禁用名单；不合法抛 ValueError，返回规范工具名。"""
    canon = canonical_tool_name(tool_name)
    if canon in FORBIDDEN_TOOLS:
        raise ValueError(f"forbidden tool: {canon}")
    allow_set = set(CORE_ALLOWED_TOOLS if allowed_tools is None else allowed_tools)
    if canon not in allow_set:
        raise ValueError(f"tool not in allowed_tools whitelist: {canon}")
    return canon
