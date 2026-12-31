"""ST 首期 B1 解析器与公共纯逻辑（日期、详情、素材、指标、窗位、错误分类、分页完整性）。

全部函数离线、只依赖标准库；不直接访问 ST MCP，不读取凭据，不修改原始回包。
供 B1 ingest 及后续 B2 planner/exporter 复用。
"""

from __future__ import annotations

import calendar
import json
import re
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from typing import Any, Iterable

from . import constants as C

_EPOCH_UTC = datetime(1970, 1, 1, tzinfo=timezone.utc)


# ---------------------------------------------------------------------------
# 日期与数值基础
# ---------------------------------------------------------------------------


def epoch_ms_to_utc_date(ms: int | float | None) -> str | None:
    """epoch 毫秒按 UTC 转 YYYY-MM-DD（整数 timedelta 运算，无浮点误差、不按东八区偏移）。"""
    if ms is None or isinstance(ms, bool):
        return None
    dt = _EPOCH_UTC + timedelta(milliseconds=int(ms))
    return dt.date().isoformat()


def normalize_date_utc(value: Any) -> str | None:
    """把 epoch 毫秒（int/float/纯数字串）、ISO 时间串或 YYYY-MM-DD 统一为 UTC 日期 YYYY-MM-DD。"""
    if value is None:
        return None
    if isinstance(value, bool):
        raise ValueError(f"boolean is not a date: {value!r}")
    if isinstance(value, (int, float)):
        return epoch_ms_to_utc_date(value)
    s = str(value).strip()
    if not s:
        return None
    if re.fullmatch(r"-?\d{11,}", s):
        return epoch_ms_to_utc_date(int(s))
    if "T" in s:
        dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
        if dt.tzinfo is not None:
            dt = dt.astimezone(timezone.utc)
        return dt.date().isoformat()
    return date.fromisoformat(s[:10]).isoformat()


def date_raw_str(value: Any) -> str | None:
    return None if value is None else str(value)


def json_compact(value: Any) -> str | None:
    if value is None:
        return None
    return json.dumps(value, ensure_ascii=False, sort_keys=False, separators=(",", ":"))


def classify_numeric_value(val: Any) -> str:
    """数值三态：>0 positive_value、==0 explicit_zero、None field_null。"""
    if val is None:
        return "field_null"
    if isinstance(val, bool) or not isinstance(val, (int, float, Decimal)):
        raise ValueError(f"non-numeric metric value: {val!r}")
    if val > 0:
        return "positive_value"
    if val == 0:
        return "explicit_zero"
    raise ValueError(f"negative metric value is outside spec domain: {val!r}")


def is_stringified_null(value: Any) -> bool:
    return isinstance(value, str) and value.strip().lower() == "null"


def classify_sub_month_value(raw_obj: Any, humanized_obj: Any) -> tuple[str, Any]:
    """子包详情月值：<5k / prefix 含 < → display_placeholder（保留原 value 但不作实数）。"""
    if isinstance(raw_obj, dict) and is_stringified_null(raw_obj.get("value")):
        raise ValueError("stringified 'null' in worldwide_last_month value")
    if isinstance(humanized_obj, dict) and is_stringified_null(humanized_obj.get("prefix")):
        raise ValueError("stringified 'null' in humanized prefix")
    raw_val = raw_obj.get("value") if isinstance(raw_obj, dict) else None
    placeholder = False
    if isinstance(humanized_obj, dict):
        s = humanized_obj.get("string")
        p = humanized_obj.get("prefix")
        if (isinstance(s, str) and "<" in s) or (isinstance(p, str) and "<" in p):
            placeholder = True
    if placeholder:
        return "display_placeholder", raw_val
    return classify_numeric_value(raw_val), raw_val


def has_pcsb(url: Any) -> int:
    return int(isinstance(url, str) and C.PCSB_SIGNATURE in url)


def derive_store_url(os_name: str | None, sub_app_id: str, confirmed_country: str | None) -> str | None:
    """仅当 confirmed_country 非空时派生商店直链（可访问性未验）。"""
    if not confirmed_country:
        return None
    cc = confirmed_country.lower()
    if os_name == "ios":
        return f"https://apps.apple.com/{cc}/app/id{sub_app_id}"
    if os_name == "android":
        return f"https://play.google.com/store/apps/details?id={sub_app_id}&gl={cc}"
    return None


# ---------------------------------------------------------------------------
# 窗口资格（补记 1）与截止日硬闸（§6.7.5.1）
# ---------------------------------------------------------------------------


def compute_window_eligibility(
    release_dates: Iterable[str | None],
    activity_dates: Iterable[str | None],
    sub_release_dates: Iterable[str | None],
    cutoff_date: str = C.CUTOFF_DATE,
) -> tuple[str, int]:
    """按补记 1 计算 (window_eligibility, pre_cutoff_activity_flag)。

    R 仅取正式发行证据；活动日只驱动 pre_cutoff_activity_flag，不再把状态并入 in_window。
    """
    r_set = {d for d in release_dates if d}
    a_set = {d for d in activity_dates if d}
    sub_dates = list(sub_release_dates)
    pre_cutoff_activity_flag = int(any(d <= cutoff_date for d in a_set))
    if any(d <= cutoff_date for d in r_set):
        return "in_window", pre_cutoff_activity_flag
    has_null_sub_release = any(d is None or d == "" for d in sub_dates)
    if r_set and not has_null_sub_release:
        return "post_cutoff_launch", pre_cutoff_activity_flag
    return "release_date_unknown", pre_cutoff_activity_flag


def last_day_of_month(d: date) -> date:
    return date(d.year, d.month, calendar.monthrange(d.year, d.month)[1])


def validate_cutoff_date(cutoff_date: str, run_date: str | date) -> str:
    """截止日硬闸：必须是自然月最后一天且严格早于运行日所在自然月第一天，否则 ValueError。"""
    try:
        cd = date.fromisoformat(cutoff_date)
    except Exception as exc:
        raise ValueError(f"cutoff_date must be YYYY-MM-DD: {cutoff_date!r}") from exc
    rd = date.fromisoformat(run_date) if isinstance(run_date, str) else run_date
    first_of_run_month = date(rd.year, rd.month, 1)
    if cd != last_day_of_month(cd):
        raise ValueError(f"cutoff_date {cutoff_date} is not the last day of a calendar month")
    if not cd < first_of_run_month:
        raise ValueError(
            f"cutoff_date {cutoff_date} must be strictly earlier than {first_of_run_month.isoformat()} (run month first day)"
        )
    return cd.isoformat()


# ---------------------------------------------------------------------------
# 代表子包选择与地区前置/回退（§6.7.4 + 补记 2）
# ---------------------------------------------------------------------------


def _sub_get(s: dict[str, Any], raw_key: str, col_key: str) -> Any:
    if raw_key in s:
        return s[raw_key]
    return s.get(col_key)


def _sub_active(s: dict[str, Any]) -> bool:
    v = _sub_get(s, "active", "sub_active")
    return bool(v)


def _sub_valid(s: dict[str, Any]) -> list[str]:
    v = _sub_get(s, "valid_countries", "sub_valid_countries_json")
    if isinstance(v, str):
        try:
            v = json.loads(v)
        except Exception:
            v = []
    return list(v or [])


def _sub_app_id(s: dict[str, Any]) -> str:
    v = s.get("app_id") if "app_id" in s else s.get("sub_app_id")
    return str(v)


def sub_app_rank_key(s: dict[str, Any], has_any_active_valid: bool | None = None) -> tuple:
    """§6.7.4.1 排序键；全下架（候选无 active 且 valid 非空子包）按补记 2 最后更新日优先。"""
    valid = _sub_valid(s)
    canon = _sub_get(s, "canonical_country", "sub_canonical_country") or ""
    active_valid = int(_sub_active(s) and len(valid) > 0)
    has_us = int("US" in valid)
    has_valid_canon = int(bool(canon) and canon in valid)
    valid_cnt = len(valid)
    global_tier = 2 if valid_cnt >= 50 else (1 if valid_cnt >= 4 else (0 if valid_cnt == 0 else 1))
    updated = normalize_date_utc(_sub_get(s, "updated_date", "sub_updated_date")) or ""
    prefer_ios = int(_sub_get(s, "os", "os") == "ios")
    sid = _sub_app_id(s)
    if has_any_active_valid is False:
        # 补记 2：全下架先看最后更新日降序（空串最小），再 prefer_ios、valid_country_count、app_id
        return (0, updated, prefer_ios, valid_cnt, sid)
    if active_valid == 1 and has_us == 1 and global_tier == 2:
        return (1, 1, has_valid_canon, 2, prefer_ios, valid_cnt, updated, sid)
    return (active_valid, has_us, has_valid_canon, global_tier, valid_cnt, updated, prefer_ios, sid)


def select_rep_sub_app(
    sub_apps: list[dict[str, Any]], preferred_sub_app_id: str | int | None = None
) -> tuple[dict[str, Any] | None, str]:
    """确定性选代表子包，返回 (选中子包, rep_selection_reason)。"""
    if not sub_apps:
        return None, "no_sub_apps"
    if preferred_sub_app_id is not None and str(preferred_sub_app_id) != "":
        target = str(preferred_sub_app_id)
        for s in sub_apps:
            if _sub_app_id(s) == target:
                return s, "ads02_preferred_sub_app"
        raise ValueError(f"preferred_sub_app_id {target} not found among candidate sub_apps")
    any_active_valid = any(_sub_active(s) and len(_sub_valid(s)) > 0 for s in sub_apps)
    chosen = max(sub_apps, key=lambda s: sub_app_rank_key(s, has_any_active_valid=any_active_valid))
    return chosen, ("active_valid_rank" if any_active_valid else "last_updated_desc_all_inactive")


def plan_initial_country(
    sub_canonical_country: str | None,
    valid_countries: list[str] | None,
    preferred_country: str | None = None,
) -> str:
    """§6.7.4.2 首查地区前置规划。"""
    if preferred_country:
        return preferred_country
    valid = list(valid_countries or [])
    if "US" in valid:
        return "US"
    if sub_canonical_country and sub_canonical_country in valid:
        return sub_canonical_country
    if len(valid) > 0:
        for c in C.COUNTRY_READABILITY_PREFERENCE:
            if c in valid:
                return c
        return sorted(valid)[0]
    return "US"


def build_fallback_countries(
    j1: dict[str, Any], c1: str, sub_canonical_country: str | None = None
) -> list[str]:
    """§6.7.4.3 单次回退严格优先级队列（排除 c1，限 j1.valid_countries 内，保序去重）。"""
    valid = list(j1.get("valid_countries") or [])
    valid_set = set(valid)
    ordered: list[str] = []
    if sub_canonical_country:
        ordered.append(sub_canonical_country)
    ordered.extend(list(j1.get("top_countries") or []))
    ordered.extend(C.COUNTRY_READABILITY_PREFERENCE)
    ordered.extend(sorted(valid))
    result: list[str] = []
    seen: set[str] = set()
    for c in ordered:
        if not c or c == c1 or c not in valid_set or c in seen:
            continue
        seen.add(c)
        result.append(c)
    return result


def classify_store_hit(
    resp: dict[str, Any],
    requested_country: str,
    sub_canonical_country: str | None = None,
    *,
    sub_app_hit_hard: bool = True,
) -> tuple[str, str | None]:
    """按 §6.6.2.2 / §6.7.4.3 判定单页 store_hit_status 与 confirmed_country。"""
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


def plan_p1_first_lookup(
    j1: dict[str, Any],
    c1: str,
    sub_canonical_country: str | None = None,
) -> dict[str, Any]:
    """首查结果与是否需要回退（供 B1 测试与 B2 planner 调用）。"""
    status, confirmed = classify_store_hit(j1, c1, sub_canonical_country)
    if status.startswith("hit_") or status in (
        "inactive_or_delisted_residual",
        "no_valid_country_unconfirmed",
    ):
        return {
            "store_hit_status": status,
            "confirmed_country": confirmed,
            "need_fallback": False,
            "next_country": None,
        }
    queue = build_fallback_countries(j1, c1, sub_canonical_country)
    return {
        "store_hit_status": status,
        "confirmed_country": None,
        "need_fallback": bool(queue),
        "next_country": queue[0] if queue else None,
        "fallback_queue": queue,
    }


def plan_p1_after_fallback(
    j2: dict[str, Any],
    c2: str,
    sub_canonical_country: str | None = None,
) -> dict[str, Any]:
    """补调 1 次 c2 后的终态判定：命中记对应 hit_*，否则 miss_fallback_exhausted。"""
    status, confirmed = classify_store_hit(j2, c2, sub_canonical_country)
    if status.startswith("hit_"):
        return {"store_hit_status": status, "confirmed_country": confirmed}
    if status in ("inactive_or_delisted_residual", "no_valid_country_unconfirmed"):
        # §6.7.4.3：回退后仍不满足硬判据（且非首查即停项）按 miss_fallback_exhausted；下架残存保留原语义
        return {"store_hit_status": "miss_fallback_exhausted", "confirmed_country": None}
    return {"store_hit_status": "miss_fallback_exhausted", "confirmed_country": None}


# ---------------------------------------------------------------------------
# 商店详情与素材解析
# ---------------------------------------------------------------------------


def classify_game_intel(detail: dict[str, Any]) -> dict[str, Any]:
    gi_dims = (
        "category",
        "genre",
        "sub_genre",
        "theme",
        "setting",
        "art_style",
        "product_model",
        "camera_pov",
    )
    out: dict[str, Any] = {}
    gi = detail.get("game_intel_data") if "game_intel_data" in detail else None
    if "game_intel_data" not in detail:
        out["game_intel_status"] = "key_missing"
    elif isinstance(gi, dict) and len(gi) == 0:
        out["game_intel_status"] = "empty_object"
    elif isinstance(gi, dict) and gi:
        out["game_intel_status"] = "populated"
    else:
        out["game_intel_status"] = "key_missing"
    for dim in gi_dims:
        node = gi.get(dim) if isinstance(gi, dict) else None
        out[f"gi_{dim}"] = node.get("name") if isinstance(node, dict) else None
    out["game_intel_raw_json"] = json.dumps(gi, ensure_ascii=False, sort_keys=True) if isinstance(gi, dict) else None
    return out


def parse_store_page(
    detail: dict[str, Any],
    *,
    batch_id: str | None = None,
    requested_country: str | None = None,
    unified_app_id: str | None = None,
    sub_canonical_country: str | None = None,
    is_primary_rep: int = 1,
    observed_at_utc: str | None = None,
    source_call_id: str | None = None,
) -> dict[str, Any]:
    """把 get-sub-app-details 单份 JSON 解析为 st_store_pages 一行字典。"""
    sub_app_id = str(detail["app_id"])
    rc = requested_country or detail.get("country")
    if not rc:
        raise ValueError("requested_country is required for store page parsing")
    status, confirmed_country = classify_store_hit(detail, rc, sub_canonical_country)
    desc = detail.get("description") if isinstance(detail.get("description"), dict) else {}
    icon_url = detail.get("icon_url")
    fg_url = detail.get("feature_graphic")
    dl_status, dl_raw = classify_sub_month_value(
        detail.get("worldwide_last_month_downloads"),
        detail.get("humanized_worldwide_last_month_downloads"),
    )
    rev_status, rev_raw = classify_sub_month_value(
        detail.get("worldwide_last_month_revenue"),
        detail.get("humanized_worldwide_last_month_revenue"),
    )
    gi = classify_game_intel(detail)
    derived_url = derive_store_url(detail.get("os"), sub_app_id, confirmed_country)
    row: dict[str, Any] = {
        "batch_id": batch_id,
        "page_id": f"{sub_app_id}:{rc}",
        "unified_app_id": unified_app_id,
        "sub_app_id": sub_app_id,
        "os": detail.get("os"),
        "is_primary_rep": int(is_primary_rep),
        "requested_country": rc,
        "store_hit_status": status,
        "confirmed_country": confirmed_country,
        "observed_at_utc": observed_at_utc,
        "store_name": detail.get("name"),
        "sub_publisher_id": None if detail.get("publisher_id") is None else str(detail.get("publisher_id")),
        "sub_publisher_name": detail.get("publisher_name"),
        "sub_publisher_country": detail.get("publisher_country"),
        "full_description": desc.get("full_description"),
        "ios_subtitle": desc.get("subtitle"),
        "ios_promo_text": desc.get("promo_text"),
        "android_short_description": desc.get("short_description"),
        "icon_url": icon_url,
        "icon_has_pcsb": has_pcsb(icon_url),
        "feature_graphic_url": fg_url,
        "feature_graphic_has_pcsb": has_pcsb(fg_url),
        "app_view_url_relative": detail.get("app_view_url"),
        "derived_store_url": derived_url,
        "derived_url_note": C.DERIVED_URL_NOTE if derived_url else None,
        "categories_json": json.dumps(detail.get("categories"), ensure_ascii=False, sort_keys=True)
        if detail.get("categories") is not None
        else None,
        "active": int(detail["active"]) if isinstance(detail.get("active"), bool) else None,
        "release_status": detail.get("release_status"),
        "current_version": detail.get("current_version"),
        "valid_countries_json": json.dumps(detail["valid_countries"], ensure_ascii=False)
        if detail.get("valid_countries") is not None
        else None,
        "available_countries_json": json.dumps(detail["available_countries"], ensure_ascii=False)
        if detail.get("available_countries") is not None
        else None,
        "top_countries_json": json.dumps(detail["top_countries"], ensure_ascii=False)
        if detail.get("top_countries") is not None
        else None,
        "first_released_in_json": json.dumps(detail["first_released_in"], ensure_ascii=False)
        if detail.get("first_released_in") is not None
        else None,
        "sub_last_month_dl_raw": dl_raw,
        "sub_last_month_dl_humanized": (
            detail.get("humanized_worldwide_last_month_downloads") or {}
        ).get("string")
        if isinstance(detail.get("humanized_worldwide_last_month_downloads"), dict)
        else None,
        "sub_last_month_dl_status": dl_status,
        "sub_last_month_rev_cent_raw": rev_raw,
        "sub_last_month_rev_humanized": (
            detail.get("humanized_worldwide_last_month_revenue") or {}
        ).get("string")
        if isinstance(detail.get("humanized_worldwide_last_month_revenue"), dict)
        else None,
        "sub_last_month_rev_status": rev_status,
        "source_call_id": source_call_id,
    }
    for col, src_key in (
        ("release_date", "release_date"),
        ("worldwide_release_date", "worldwide_release_date"),
        ("country_release_date", "country_release_date"),
        ("recent_release_date", "recent_release_date"),
        ("store_removal_date", "store_removal_date"),
    ):
        raw_v = detail.get(src_key)
        row[f"{col}_ms_raw"] = raw_v if isinstance(raw_v, int) and not isinstance(raw_v, bool) else None
        row[f"{col}_iso"] = normalize_date_utc(raw_v)
    row.update(gi)
    return row


def parse_store_media(
    detail: dict[str, Any],
    *,
    batch_id: str | None,
    page_id: str,
    unified_app_id: str | None = None,
    observed_at_utc: str | None = None,
    source_call_id: str | None = None,
) -> list[dict[str, Any]]:
    """图标、置顶大图、同设备保序去重截图、预告视频/封面拆行（空 {} 跳过）。"""
    sub_app_id = str(detail["app_id"])
    rows: list[dict[str, Any]] = []

    def make_row(asset_type: str, device_group: str, dedup_order: int, url: str, first_idx: int, occ: int) -> dict[str, Any]:
        return {
            "batch_id": batch_id,
            "page_id": page_id,
            "asset_type": asset_type,
            "device_group": device_group,
            "dedup_order": dedup_order,
            "unified_app_id": unified_app_id,
            "sub_app_id": sub_app_id,
            "url": url,
            "first_raw_index": first_idx,
            "raw_occurrence_count": occ,
            "has_pcsb_signature": has_pcsb(url),
            "observed_at_utc": observed_at_utc,
            "source_call_id": source_call_id,
        }

    icon_url = detail.get("icon_url")
    if isinstance(icon_url, str) and icon_url:
        rows.append(make_row("icon", "all", 0, icon_url, 0, 1))
    fg_url = detail.get("feature_graphic")
    if isinstance(fg_url, str) and fg_url:
        rows.append(make_row("feature_graphic", "all", 0, fg_url, 0, 1))

    screenshots = detail.get("screenshots")
    if isinstance(screenshots, dict):
        for device in sorted(screenshots.keys()):
            urls = screenshots[device]
            if not isinstance(urls, list) or not urls:
                continue
            order_urls: list[str] = []
            counts: dict[str, int] = {}
            first_idx_map: dict[str, int] = {}
            for idx, u in enumerate(urls):
                if not isinstance(u, str) or not u:
                    continue
                if u not in counts:
                    counts[u] = 0
                    first_idx_map[u] = idx
                    order_urls.append(u)
                counts[u] += 1
            for dedup_order, u in enumerate(order_urls):
                rows.append(
                    make_row("screenshot", device, dedup_order, u, first_idx_map[u], counts[u])
                )

    trailers = detail.get("trailers")
    if isinstance(trailers, dict):
        for device in sorted(trailers.keys()):
            t = trailers[device]
            if not isinstance(t, dict) or len(t) == 0:
                continue
            vid = t.get("vid")
            img = t.get("img")
            if isinstance(vid, str) and vid:
                rows.append(make_row("trailer_video", device, 0, vid, 0, 1))
            if isinstance(img, str) and img:
                rows.append(make_row("trailer_poster", device, 0, img, 0, 1))
    return rows


def build_store_fetch_failed_page(
    *,
    batch_id: str,
    sub_app_id: str | int,
    requested_country: str,
    unified_app_id: str | None = None,
    os_name: str | None = None,
    is_primary_rep: int = 1,
    observed_at_utc: str | None = None,
    source_call_id: str | None = None,
) -> dict[str, Any]:
    """失败调用落 st_store_pages：store_hit_status=fetch_failed，严禁改标 not_requested。"""
    sid = str(sub_app_id)
    rc = str(requested_country)
    row = {col: None for col in _STORE_PAGE_COLUMNS}
    row.update(
        {
            "batch_id": batch_id,
            "page_id": f"{sid}:{rc}",
            "unified_app_id": unified_app_id,
            "sub_app_id": sid,
            "os": os_name,
            "is_primary_rep": int(is_primary_rep),
            "requested_country": rc,
            "store_hit_status": "fetch_failed",
            "confirmed_country": None,
            "observed_at_utc": observed_at_utc,
            "icon_has_pcsb": 0,
            "feature_graphic_has_pcsb": 0,
            "game_intel_status": "fetch_failed",
            "sub_last_month_dl_status": "fetch_failed",
            "sub_last_month_rev_status": "fetch_failed",
            "source_call_id": source_call_id,
        }
    )
    return row


_STORE_PAGE_COLUMNS = (
    "batch_id",
    "page_id",
    "unified_app_id",
    "sub_app_id",
    "os",
    "is_primary_rep",
    "requested_country",
    "store_hit_status",
    "confirmed_country",
    "observed_at_utc",
    "store_name",
    "sub_publisher_id",
    "sub_publisher_name",
    "sub_publisher_country",
    "full_description",
    "ios_subtitle",
    "ios_promo_text",
    "android_short_description",
    "icon_url",
    "icon_has_pcsb",
    "feature_graphic_url",
    "feature_graphic_has_pcsb",
    "app_view_url_relative",
    "derived_store_url",
    "derived_url_note",
    "categories_json",
    "game_intel_status",
    "gi_category",
    "gi_genre",
    "gi_sub_genre",
    "gi_theme",
    "gi_setting",
    "gi_art_style",
    "gi_product_model",
    "gi_camera_pov",
    "game_intel_raw_json",
    "active",
    "release_status",
    "release_date_ms_raw",
    "release_date_iso",
    "worldwide_release_date_ms_raw",
    "worldwide_release_date_iso",
    "country_release_date_ms_raw",
    "country_release_date_iso",
    "recent_release_date_ms_raw",
    "recent_release_date_iso",
    "store_removal_date_ms_raw",
    "store_removal_date_iso",
    "current_version",
    "valid_countries_json",
    "available_countries_json",
    "top_countries_json",
    "first_released_in_json",
    "sub_last_month_dl_raw",
    "sub_last_month_dl_humanized",
    "sub_last_month_dl_status",
    "sub_last_month_rev_cent_raw",
    "sub_last_month_rev_humanized",
    "sub_last_month_rev_status",
    "source_call_id",
)


# ---------------------------------------------------------------------------
# 指标解析、差集、哨兵与左连接保全（§6.6.2.3、§6.7.5、补记 4）
# ---------------------------------------------------------------------------


def _metric_base_row(
    unified_app_id: str,
    metric_name: str,
    window_type: str,
    start_date: str,
    end_date: str,
    observed_at_utc: str | None,
    source_call_id: str | None,
    batch_id: str | None,
) -> dict[str, Any]:
    return {
        "batch_id": batch_id,
        "unified_app_id": unified_app_id,
        "window_type": window_type,
        "metric_name": metric_name,
        "metric_source": C.METRIC_SOURCE,
        "os_scope": "unified",
        "region_scope": "WW",
        "start_date": start_date,
        "end_date": end_date,
        "currency": "USD" if metric_name == "revenue" else None,
        "revenue_scope_note": C.REVENUE_SCOPE_NOTE,
        "observed_at_utc": observed_at_utc,
        "source_call_id": source_call_id,
    }


def parse_metrics_response(
    payload: dict[str, Any],
    *,
    metric_name: str,
    requested_ids: Iterable[str],
    window_type: str = "cumulative_2010",
    start_date: str = C.CUM_START_DATE,
    end_date: str = C.CUTOFF_DATE,
    observed_at_utc: str | None = None,
    source_call_id: str | None = None,
    batch_id: str | None = None,
) -> list[dict[str, Any]]:
    """get-app-performance-metrics 解析：请求集 − 返回集 → no_data_in_window（raw_value=None）。"""
    if metric_name not in C.METRIC_NAMES:
        raise ValueError(f"invalid metric_name: {metric_name}")
    if window_type not in C.WINDOW_TYPES:
        raise ValueError(f"invalid window_type: {window_type}")
    if not isinstance(payload, dict) or not isinstance(payload.get("data"), list):
        raise ValueError("metrics payload must be an object with list 'data'")
    req_list = list(dict.fromkeys(str(x) for x in requested_ids))
    returned: dict[str, dict[str, Any]] = {}
    for item in payload["data"]:
        if isinstance(item, dict) and item.get("unified_app_id") is not None:
            returned[str(item["unified_app_id"])] = item
    out: list[dict[str, Any]] = []
    for uid in req_list:
        row = _metric_base_row(
            uid, metric_name, window_type, start_date, end_date, observed_at_utc, source_call_id, batch_id
        )
        row["is_requested"] = 1
        row["not_requested_reason"] = None
        if uid not in returned:
            row["raw_value"] = None
            row["value_status"] = "no_data_in_window"
        else:
            val = returned[uid].get(metric_name)
            row["raw_value"] = val
            row["value_status"] = classify_numeric_value(val)
        out.append(row)
    return out


def build_not_requested_metric_rows(
    *,
    requested_ids: Iterable[str],
    reason: str,
    metric_name: str,
    window_type: str = "cumulative_2010",
    start_date: str = C.CUM_START_DATE,
    end_date: str = C.CUTOFF_DATE,
    observed_at_utc: str | None = None,
    source_call_id: str | None = None,
    batch_id: str | None = None,
) -> list[dict[str, Any]]:
    if reason not in C.NOT_REQUESTED_REASONS:
        raise ValueError(f"invalid not_requested_reason: {reason}")
    out = []
    for uid in dict.fromkeys(str(x) for x in requested_ids):
        row = _metric_base_row(
            uid, metric_name, window_type, start_date, end_date, observed_at_utc, source_call_id, batch_id
        )
        row.update(
            {
                "is_requested": 0,
                "raw_value": None,
                "value_status": "not_requested",
                "not_requested_reason": reason,
            }
        )
        out.append(row)
    return out


def build_fetch_failed_metric_rows(
    *,
    requested_ids: Iterable[str],
    metric_name: str,
    window_type: str = "cumulative_2010",
    start_date: str = C.CUM_START_DATE,
    end_date: str = C.CUTOFF_DATE,
    observed_at_utc: str | None = None,
    source_call_id: str | None = None,
    batch_id: str | None = None,
) -> list[dict[str, Any]]:
    out = []
    for uid in dict.fromkeys(str(x) for x in requested_ids):
        row = _metric_base_row(
            uid, metric_name, window_type, start_date, end_date, observed_at_utc, source_call_id, batch_id
        )
        row.update(
            {
                "is_requested": 1,
                "raw_value": None,
                "value_status": "fetch_failed",
                "not_requested_reason": None,
            }
        )
        out.append(row)
    return out


def sum_metric_series(payload: dict[str, Any], metric_name: str = "revenue") -> Decimal:
    """时间序列按 Decimal 精确求和（G03 26 天残月对账）。"""
    total = Decimal("0")
    for item in payload.get("data") or []:
        val = item.get(metric_name)
        if val is not None:
            total += Decimal(str(val))
    return total


def check_revenue_sentinel(
    metric_rows: Iterable[dict[str, Any]],
    *,
    baseline: str = C.GOSSIP_HARBOR_RECENT_REVENUE_BASELINE,
    tolerance: str = C.GOSSIP_HARBOR_SENTINEL_TOLERANCE,
    strict: bool = False,
) -> dict[str, Any]:
    """哨兵 Gossip Harbor 收入比对：离线 strict 要求 0.00；正式模式偏差 >0.01 仅告警不阻断。"""
    base_d = Decimal(baseline)
    tol_d = Decimal(tolerance)
    found = None
    for r in metric_rows:
        if (
            str(r.get("unified_app_id")) == C.GOSSIP_HARBOR_UNIFIED_ID
            and r.get("metric_name") == "revenue"
            and r.get("value_status") in ("positive_value", "explicit_zero")
            and r.get("raw_value") is not None
        ):
            found = r
            break
    if found is None:
        return {
            "ok": not strict,
            "present": False,
            "abs_diff": None,
            "warning": None,
        }
    raw_val = found["raw_value"]
    diff = abs(Decimal(str(raw_val)) - base_d)
    if strict:
        ok = diff == Decimal("0.00")
        warn = None
    else:
        ok = True
        warn = None
        if diff > tol_d:
            warn = {
                "warning_type": "sentinel_drift_warning",
                "unified_app_id": C.GOSSIP_HARBOR_UNIFIED_ID,
                "expected_baseline": baseline,
                "observed_raw_value": raw_val,
                "abs_diff": str(diff),
                "tolerance": tolerance,
            }
    return {"ok": ok, "present": True, "abs_diff": f"{diff:.2f}", "warning": warn}


def build_c1_metric_records(
    candidates: Iterable[dict[str, Any]],
    metric_rows: Iterable[dict[str, Any]],
    *,
    window_type: str = "cumulative_2010",
    start_date: str = C.CUM_START_DATE,
    end_date: str = C.CUTOFF_DATE,
    default_not_requested_reason: str = "budget_deferred",
) -> list[dict[str, Any]]:
    """B1 纯逻辑：按非 skip 候选 LEFT JOIN 指标并透视成 C1 一款一行结构（供 B2 exporter 复用）。"""
    by_key: dict[tuple[str, str], dict[str, Any]] = {}
    for m in metric_rows:
        if m.get("window_type") == window_type:
            by_key[(str(m.get("unified_app_id")), str(m.get("metric_name")))] = m
    out: list[dict[str, Any]] = []
    for c in candidates:
        if c.get("selection_tier") == "skip":
            continue
        uid = str(c["unified_app_id"])
        rec: dict[str, Any] = {
            "unified_app_id": uid,
            "region_scope": "WW",
            "os_scope": "unified",
            "start_date": start_date,
            "end_date": end_date,
            "window_eligibility": c.get("window_eligibility"),
            "metric_source": C.METRIC_SOURCE,
            "currency": "USD",
            "revenue_scope_note": C.REVENUE_SCOPE_NOTE,
            "observed_at_utc": None,
            "downloads_requested": 0,
            "downloads_raw": None,
            "downloads_status": "not_requested",
            "revenue_requested": 0,
            "revenue_usd_raw": None,
            "revenue_status": "not_requested",
            "downloads_source_call_id": None,
            "revenue_source_call_id": None,
            "downloads_not_requested_reason": default_not_requested_reason,
            "revenue_not_requested_reason": default_not_requested_reason,
        }
        for metric_name, prefix in (("downloads", "downloads"), ("revenue", "revenue")):
            m = by_key.get((uid, metric_name))
            if m is not None:
                rec[f"{prefix}_requested"] = int(m.get("is_requested") or 0)
                rec[f"{prefix}_raw" if metric_name == "downloads" else "revenue_usd_raw"] = m.get("raw_value")
                rec[f"{prefix}_status"] = m.get("value_status")
                rec[f"{prefix}_not_requested_reason"] = m.get("not_requested_reason")
                rec[f"{prefix}_source_call_id"] = m.get("source_call_id")
                if m.get("observed_at_utc"):
                    rec["observed_at_utc"] = m.get("observed_at_utc")
        out.append(rec)
    return out


def build_b1_page_records(
    candidates: Iterable[dict[str, Any]], store_pages: Iterable[dict[str, Any]]
) -> list[dict[str, Any]]:
    """B1 纯逻辑：st_p1_candidates（非 skip）LEFT JOIN st_store_pages（一款可多行）。"""
    pages_by_app: dict[str, list[dict[str, Any]]] = {}
    for p in store_pages:
        if p.get("unified_app_id") is not None:
            pages_by_app.setdefault(str(p["unified_app_id"]), []).append(p)
    for uid in pages_by_app:
        pages_by_app[uid].sort(key=lambda p: (str(p.get("page_id")), str(p.get("source_call_id"))))
    out: list[dict[str, Any]] = []
    for c in candidates:
        if c.get("selection_tier") == "skip":
            continue
        uid = str(c["unified_app_id"])
        matched = pages_by_app.get(uid, [])
        if not matched:
            out.append(
                {
                    "unified_app_id": uid,
                    "page_id": None,
                    "sub_app_id": c.get("planned_rep_sub_app_id"),
                    "requested_country": c.get("planned_country"),
                    "store_hit_status": "not_requested",
                    "confirmed_country": None,
                    "is_primary_rep": 1,
                    "observed_at_utc": None,
                    "source_call_id": None,
                }
            )
        else:
            for p in matched:
                rec = dict(p)
                rec["unified_app_id"] = uid
                out.append(rec)
    return out


def validate_b1_candidate_coverage(
    records: Iterable[dict[str, Any]], candidates: Iterable[dict[str, Any]]
) -> dict[str, Any]:
    """补记 3：B1 去重 unified_app_id 覆盖非 skip 候选 100%，且每款恰一条 is_primary_rep=1。"""
    expected = {str(c["unified_app_id"]) for c in candidates if c.get("selection_tier") != "skip"}
    rec_list = list(records)
    covered = {str(r["unified_app_id"]) for r in rec_list if r.get("unified_app_id") is not None}
    primary_counts: dict[str, int] = {uid: 0 for uid in expected}
    for r in rec_list:
        uid = r.get("unified_app_id")
        if uid is not None and str(uid) in primary_counts and int(r.get("is_primary_rep") or 0) == 1:
            primary_counts[str(uid)] += 1
    bad_primary = {uid: n for uid, n in primary_counts.items() if n != 1}
    missing = sorted(expected - covered)
    return {
        "ok": not missing and not bad_primary,
        "expected_count": len(expected),
        "covered_count": len(expected & covered),
        "row_count": len(rec_list),
        "missing_ids": missing,
        "bad_primary_counts": bad_primary,
    }


# ---------------------------------------------------------------------------
# P0 分页完整性、软护栏与禁递归（§6.7.2、§6.6.2.1、#5/#6/#8）
# ---------------------------------------------------------------------------


def next_limit_after_size_error(
    current_limit: int, ladder: Iterable[int] = C.ENUM_LIMIT_LADDER
) -> int | None:
    """Result size 超限时同 offset 降档：取阶梯中小于 current_limit 的最大档；10 仍超限返回 None。"""
    rungs = sorted({int(x) for x in ladder if int(x) < int(current_limit)}, reverse=True)
    return rungs[0] if rungs else None


def next_metrics_batch_size(current_size: int, ladder: Iterable[int] = C.METRICS_LIMIT_LADDER) -> int | None:
    return next_limit_after_size_error(current_size, ladder)


def summarize_p0_pages(
    pages: list[dict[str, Any]],
    *,
    limit: int = C.DEFAULT_ENUM_LIMIT,
    soft_cap_rows: int = C.DEFAULT_SOFT_PAGE_CAP_ROWS,
    allow_large_full_enum: bool = False,
    scope_policy: str = "full_enum",
    queried_publisher_id: str | None = None,
    not_enumerable: bool = False,
    hard_failed: bool = False,
    budget_stopped: bool = False,
    stopped_reason_override: str | None = None,
    error_note: str | None = None,
) -> dict[str, Any]:
    """汇总同一主体已取得的 P0 页，判定 coverage_status / 漂移 / 软护栏 / 去重计数。

    pages 元素：{"data": [...], "meta": {...}, "limit": 当次请求有效 limit, "offset": 0-based offset}。
    nonempty_meta_counts 按 §6.6.2「非空页 meta.count 恒定」解释为去重后的非空页 count 集合。
    """
    nonempty_meta_counts: list[int] = []
    seen_ids: set[str] = set()
    has_duplicate_ids = False
    row_id_mismatch = False
    rows_fetched = 0
    non_primary_rows = 0
    dedup_rows: list[dict[str, Any]] = []
    last_page_full = False
    qpid = str(queried_publisher_id) if queried_publisher_id is not None else None

    for p in pages:
        data = p.get("data") or []
        eff_limit = int(p.get("limit") or limit)
        meta = p.get("meta") or {}
        mc = meta.get("count")
        rows_fetched += len(data)
        last_page_full = len(data) == eff_limit and len(data) > 0
        if len(data) > 0 and mc is not None:
            nonempty_meta_counts.append(int(mc))
        for r in data:
            rid = r.get("id")
            aid = r.get("app_id")
            if rid != aid:
                row_id_mismatch = True
            key = str(aid if aid is not None else rid)
            row_pid = r.get("publisher_id")
            if qpid is not None and row_pid is not None and str(row_pid) != qpid:
                non_primary_rows += 1
            if key in seen_ids:
                has_duplicate_ids = True
                continue
            seen_ids.add(key)
            dedup_rows.append(r)

    pages_fetched = len(pages)
    meta_count = (
        nonempty_meta_counts[0]
        if nonempty_meta_counts
        else (int((pages[0].get("meta") or {}).get("count") or 0) if pages else None)
    )
    distinct_nonempty_counts = set(nonempty_meta_counts)
    meta_counts_constant = len(distinct_nonempty_counts) <= 1

    # 500 行软护栏：第 0 页 meta.count > soft_cap 且未特批 allow_large_full_enum → 停翻第 0 页
    soft_cap_paused = False
    if pages and not allow_large_full_enum:
        first_mc = (pages[0].get("meta") or {}).get("count")
        first_offset = int(pages[0].get("offset", 0) or 0)
        if first_offset == 0 and first_mc is not None and int(first_mc) > int(soft_cap_rows) and pages_fetched == 1:
            soft_cap_paused = True

    natural_end = bool(pages) and (not last_page_full or soft_cap_paused)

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
            and len(seen_ids) == meta_count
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
                note_parts.append(f"nonempty meta.count drift: {sorted(distinct_nonempty_counts)}")
            if hard_failed:
                note_parts.append("pagination interrupted by call error")
            if budget_stopped or stopped_reason == "budget_cap":
                stopped_reason = stopped_reason or "budget_cap"
                note_parts.append("budget_cap reached before completion")
            if not natural_end and not soft_cap_paused and not budget_stopped and not hard_failed:
                note_parts.append("pagination stopped before non-full page (incomplete coverage)")
            if meta_count is not None and len(seen_ids) != meta_count:
                note_parts.append(f"unique_apps_fetched={len(seen_ids)} != meta_count={meta_count}")

    if coverage_status == "complete":
        pagination_drift_flag = 0
        if stopped_reason is None:
            stopped_reason = "completed"
    elif coverage_status == "partial":
        # §6.7.2.4：未满足 complete 判据判 partial（附 pagination_drift_flag=1）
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
        "unique_apps_fetched": len(seen_ids),
        "pages_fetched": pages_fetched,
        "non_primary_publisher_rows": non_primary_rows,
        "pagination_drift_flag": pagination_drift_flag,
        "stopped_reason": stopped_reason,
        "paused_pending_scope_decision": paused_pending,
        "soft_page_cap_paused": soft_cap_paused,
        "natural_end": natural_end,
        "coverage_note": coverage_note,
        "dedup_rows": dedup_rows,
    }


def filter_non_recursive_enum_targets(
    candidate_publisher_ids: Iterable[str], queried_publisher_id: str
) -> list[str]:
    """§6.7.2.5 禁递归铁律：绝不从枚举行内非主 publisher_id 派生新枚举任务。"""
    qpid = str(queried_publisher_id)
    # 只保留当次查询主体本身；行内出现的任何非主 row publisher_id 一律不进入枚举目标
    if C.is_valid_unified_publisher_id(qpid):
        return [qpid]
    return []


def collect_row_publisher_ids(rows: Iterable[dict[str, Any]]) -> list[str]:
    return [str(r["publisher_id"]) for r in rows if r.get("publisher_id") is not None]


# ---------------------------------------------------------------------------
# 错误分类、重试与熔断纯逻辑（§6.8.1）
# ---------------------------------------------------------------------------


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


def classify_error(
    message: str | bytes | None,
    *,
    status_code: int | None = None,
    tool_name: str | None = None,
    stage: str | None = None,
    params: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """把报错原文归类为 §6.8.1 重试/熔断矩阵动作及对应业务状态。"""
    text = error_text_to_str(message)
    canon_tool = C.canonical_tool_name(tool_name or "")
    is_enum = canon_tool == "sensortower-get-publisher-apps" or (not canon_tool and stage == "P0")
    is_detail = canon_tool == "sensortower-get-sub-app-details"
    is_metrics = canon_tool == "sensortower-get-app-performance-metrics"

    http_m = re.search(r"\bHTTP\s+(\d{3})\b", text)
    http_status = status_code or (int(http_m.group(1)) if http_m else None)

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
    }
    # terminal_for_resume 只把永久 404 / 422 / output_validation_error（及 ok）排除出续跑
    base["terminal_for_resume"] = False

    if http_status == 401:
        base.update(
            {
                "error_class": "http_401",
                "action": "circuit_breaker",
                "stop_scope": "global",
            }
        )
    elif http_status == 403:
        base.update(
            {
                "error_class": "http_403",
                "action": "circuit_breaker",
                "stop_scope": "global",
            }
        )
    elif http_status == 404:
        base.update(
            {
                "error_class": "http_404",
                "terminal_for_resume": True,
                "coverage_status": "not_enumerable" if is_enum else None,
            }
        )
    elif http_status == 422:
        base.update(
            {
                "error_class": "http_422",
                "terminal_for_resume": True,
            }
        )
    elif (
        "Invalid structured content returned by tool" in text
        or "Output validation error" in text
        or ("Failed validating" in text and "schema" in text and "Invalid arguments" not in text)
    ):
        base.update(
            {
                "error_class": "output_validation_error",
                "terminal_for_resume": True,
            }
        )
    elif "Invalid arguments" in text or "takes a single value" in text:
        base.update(
            {
                "error_class": "input_validation_error",
                "action": "stop_order_fix_planner",
                "stop_scope": "order",
            }
        )
    elif re.search(r"Result size\s+[\d,]+\s+exceeds limit", text):
        ladder_kind = "enum_limit" if is_enum else ("metrics_batch" if is_metrics else "generic")
        base.update(
            {
                "error_class": "result_size_exceeded",
                "retryable": True,
                "action": "reduce_limit",
                "ladder_kind": ladder_kind,
            }
        )
    elif http_status == 429:
        base.update(
            {
                "error_class": "http_429",
                "retryable": True,
                "max_retries": C.MAX_BACKOFF_RETRIES,
                "action": "backoff_retry",
                "backoff_seconds": list(C.BACKOFF_SECONDS),
                "circuit_counter": "429",
                "circuit_threshold": C.CIRCUIT_BREAKER_429_THRESHOLD,
            }
        )
    elif http_status is not None and 500 <= http_status <= 599:
        base.update(
            {
                "error_class": "http_5xx",
                "retryable": True,
                "max_retries": C.MAX_BACKOFF_RETRIES,
                "action": "backoff_retry",
                "backoff_seconds": list(C.BACKOFF_SECONDS),
                "circuit_counter": "5xx_timeout",
                "circuit_threshold": C.CIRCUIT_BREAKER_5XX_TIMEOUT_THRESHOLD,
            }
        )
    elif re.search(r"(?i)\btimed?\s*out\b|\btimeout\b|TimeoutError", text):
        base.update(
            {
                "error_class": "timeout",
                "retryable": True,
                "max_retries": C.MAX_BACKOFF_RETRIES,
                "action": "backoff_retry",
                "backoff_seconds": list(C.BACKOFF_SECONDS),
                "circuit_counter": "5xx_timeout",
                "circuit_threshold": C.CIRCUIT_BREAKER_5XX_TIMEOUT_THRESHOLD,
            }
        )
    return base


class CircuitBreakerTracker:
    """§6.8.1 单工单熔断计数纯状态机：累计 2 次 429 或 3 次 5xx/超时 → circuit_breaker。"""

    def __init__(
        self,
        *,
        threshold_429: int = C.CIRCUIT_BREAKER_429_THRESHOLD,
        threshold_5xx_timeout: int = C.CIRCUIT_BREAKER_5XX_TIMEOUT_THRESHOLD,
    ) -> None:
        self.threshold_429 = threshold_429
        self.threshold_5xx_timeout = threshold_5xx_timeout
        self.count_429 = 0
        self.count_5xx_timeout = 0
        self.tripped = False
        self.stop_reason: str | None = None

    def record(self, classification: dict[str, Any]) -> dict[str, Any]:
        if classification.get("error_class") == "http_401" or classification.get("error_class") == "http_403":
            self.tripped = True
            self.stop_reason = "circuit_breaker"
            return self.state()
        counter = classification.get("circuit_counter")
        if counter == "429":
            self.count_429 += 1
        elif counter == "5xx_timeout":
            self.count_5xx_timeout += 1
        if self.count_429 >= self.threshold_429 or self.count_5xx_timeout >= self.threshold_5xx_timeout:
            self.tripped = True
            self.stop_reason = "circuit_breaker"
        return self.state()

    def backoff_delay(self, retry_index_1based: int) -> int | None:
        """第 1 次重试前退避 15s，第 2 次重试前退避 45s，超过 2 次返回 None。"""
        if self.tripped or retry_index_1based < 1 or retry_index_1based > C.MAX_BACKOFF_RETRIES:
            return None
        return C.BACKOFF_SECONDS[retry_index_1based - 1]

    def state(self) -> dict[str, Any]:
        return {
            "tripped": self.tripped,
            "stopped_reason": self.stop_reason,
            "count_429": self.count_429,
            "count_5xx_timeout": self.count_5xx_timeout,
        }


def resumable_task_keys(
    tasks: Iterable[dict[str, Any]], ledger_rows: Iterable[dict[str, Any]]
) -> list[str]:
    """§6.8.2 断点续跑：排除已 ok 或已永久 404/422/output_validation_error 的 task_key。"""
    terminal_ok: set[str] = set()
    terminal_perm: set[str] = set()
    for row in ledger_rows:
        tk = row.get("task_key")
        if not tk:
            continue
        if row.get("outcome") == "ok":
            terminal_ok.add(tk)
        else:
            cls = row.get("error_class") or classify_error(row.get("error_message"), tool_name=row.get("tool_name"))["error_class"]
            if cls in ("http_404", "http_422", "output_validation_error"):
                terminal_perm.add(tk)
    return [t["task_key"] for t in tasks if t.get("task_key") not in terminal_ok and t.get("task_key") not in terminal_perm]
