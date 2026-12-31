"""ST 首期 B2 工单规划器（Stage 0 / P0 / P1 / P2 确定性工单、翻页降档、单次回退、预算硬闸与 dry-plan）。

基线：ST-OFFLINE-v1.0-20261229（签认生效版 SHA-256 前 16 位 3ae3844e494c8df5 + 文末四条施工口径补记）。
本模块纯标准库、全程离线：不访问网络、不调用 ST MCP、不读取任何凭据。
口径优先复用 B1 `constants` 与 `parsers` 已测纯函数，不重复造规则。
"""

from __future__ import annotations

import math
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any, Callable, Iterable
import json
import sqlite3

from . import constants as C
from . import parsers

B2_PIPELINE_VERSION = "st-rvd-b2-1.0.0"

STAGES = ("S0", "P0", "P1", "P2", "SMOKE")
TASK_MODES = ("single_call", "paginate_publisher_apps", "sub_app_with_fallback")
MAX_BUDGET_CAP_CALLS = 30
STAGE0_ANCHOR_LIMIT = 5

# 已知 404 的行内归属标签（T1 P1-2 实测 404，禁止当作可枚举发行主体；也绝不从行内递归派生）
KNOWN_404_PUBLISHER_IDS = frozenset({"61ba18d718009737863aa7db"})


class AuthorizationRequiredError(ValueError):
    """缺少有效 authorization_ref / authorized_call_cap 或触发授权调用硬顶。"""


class BudgetCapExceededError(ValueError):
    """两级预算硬闸拒绝出单（单工单 >30 或 累计已耗+新单上限 > authorized_call_cap）。"""


class ToolCallError(RuntimeError):
    """离线模拟或上层执行器回传的调用错误（可携带 status_code 与原始文本字节）。"""

    def __init__(
        self,
        message: str | bytes,
        *,
        status_code: int | None = None,
        raw_bytes: bytes | None = None,
        elapsed_ms: int = 0,
    ) -> None:
        self.message_text = parsers.error_text_to_str(message)
        self.status_code = status_code
        self.raw_bytes = raw_bytes if raw_bytes is not None else self.message_text.encode("utf-8")
        self.elapsed_ms = elapsed_ms
        super().__init__(self.message_text)


# ---------------------------------------------------------------------------
# 基础工具
# ---------------------------------------------------------------------------


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def default_run_date() -> str:
    return datetime.now(timezone.utc).date().isoformat()


def _as_bool(v: Any, default: bool = False) -> bool:
    if v is None:
        return default
    if isinstance(v, bool):
        return v
    if isinstance(v, (int, float)):
        return int(v) != 0
    s = str(v).strip().lower()
    if s in ("1", "true", "yes", "y", "on"):
        return True
    if s in ("0", "false", "no", "n", "off", ""):
        return False
    raise ValueError(f"cannot parse boolean value: {v!r}")


def _clean_str(v: Any) -> str | None:
    if v is None:
        return None
    s = str(v).strip()
    return s if s else None


def _parse_list(v: Any) -> list[str]:
    if v is None:
        return []
    if isinstance(v, str):
        s = v.strip()
        if not s:
            return []
        try:
            parsed = json.loads(s)
            if isinstance(parsed, list):
                return [str(x) for x in parsed if x is not None]
        except Exception:
            pass
        return [x.strip() for x in s.split(",") if x.strip()]
    if isinstance(v, (list, tuple, set)):
        return [str(x) for x in v if x is not None and str(x) != ""]
    return []


def _safe_slug(value: Any, max_len: int = 40) -> str:
    s = "".join(ch if (ch.isalnum() or ch in "._-") else "_" for ch in str(value or "x"))
    return s[:max_len] or "x"


# ---------------------------------------------------------------------------
# 策略、截止日硬闸与工具白名单守卫
# ---------------------------------------------------------------------------


def build_policy(
    policy: dict[str, Any] | None = None,
    *,
    run_date: str | date | None = None,
    cutoff_date: str | None = None,
    allowed_tools: Iterable[str] | None = None,
    overrides: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """合并默认策略并执行截止日硬闸与工具白名单校验。

    - cutoff_date 必须是运行日所在自然月之前的自然月最后一天（§6.7.5.1，G03 残月拒单）；
    - allowed_tools 不得含永久禁用工具或非白名单工具（#2；禁用工具即使被塞进 allowed_tools 也硬拦）；
    - initial_enum_limit 必须在 1..200（S6 实测 limit>200 触发 input_validation_error）。
    """
    merged = dict(C.DEFAULT_POLICY)
    if policy:
        for k, v in policy.items():
            if v is not None:
                merged[k] = v
    if overrides:
        for k, v in overrides.items():
            if v is not None:
                merged[k] = v

    if cutoff_date is not None:
        merged["cutoff_date"] = cutoff_date
    merged["cutoff_date"] = parsers.validate_cutoff_date(merged["cutoff_date"], run_date or default_run_date())

    if allowed_tools is not None:
        merged["allowed_tools"] = list(allowed_tools)
    raw_allow = merged.get("allowed_tools") or []
    canon_allow: list[str] = []
    # §6.1.4 工具天花板：仅 4 个核心 + 1 个按需显式授权的 get-top-apps；禁用工具即使塞进 allowed_tools 也硬拦
    allowed_ceiling = set(C.CORE_ALLOWED_TOOLS) | {C.TOP_APPS_TOOL}
    for t in raw_allow:
        canon = C.validate_tool_allowed(t, allowed_ceiling)
        if canon not in canon_allow:
            canon_allow.append(canon)
    if not canon_allow:
        raise ValueError("allowed_tools must be a non-empty whitelist")
    merged["allowed_tools"] = canon_allow

    ladder = [int(x) for x in (merged.get("enum_limit_ladder") or list(C.ENUM_LIMIT_LADDER))]
    if not ladder or any(x <= 0 for x in ladder):
        raise ValueError(f"enum_limit_ladder must contain positive integers: {ladder}")
    merged["enum_limit_ladder"] = ladder

    init_limit = int(merged.get("initial_enum_limit") or C.DEFAULT_ENUM_LIMIT)
    if init_limit < 1 or init_limit > 200:
        raise ValueError(f"initial_enum_limit must be within 1..200 (ST schema cap), got {init_limit}")
    merged["initial_enum_limit"] = init_limit

    merged["enum_auto_page_soft_cap_rows"] = int(
        merged.get("enum_auto_page_soft_cap_rows") or C.DEFAULT_SOFT_PAGE_CAP_ROWS
    )
    merged["recent_enabled"] = _as_bool(merged.get("recent_enabled"), True)
    merged["skip_p2_for_post_cutoff"] = _as_bool(merged.get("skip_p2_for_post_cutoff"), False)
    merged["metrics_batch_size"] = int(merged.get("metrics_batch_size") or C.DEFAULT_METRICS_BATCH_SIZE)
    merged["sort_by"] = merged.get("sort_by") or "downloads"
    return merged


def validate_tool_for_plan(tool: str, allowed_tools: Iterable[str] | None = None) -> str:
    """出单前工具硬守卫：禁用名单与 allowed_tools 双重拦截（#2 planner 模块级）。"""
    canon = C.validate_tool_allowed(tool, list(allowed_tools) if allowed_tools is not None else None)
    return canon


def make_task(
    *,
    task_key: str,
    tool: str,
    mode: str,
    params: dict[str, Any],
    context: dict[str, Any] | None = None,
    allowed_tools: Iterable[str] | None = None,
) -> dict[str, Any]:
    canon = validate_tool_for_plan(tool, allowed_tools)
    if mode not in TASK_MODES:
        raise ValueError(f"invalid task mode {mode!r}, expected one of {TASK_MODES}")
    if not isinstance(task_key, str) or not task_key.strip():
        raise ValueError("task_key must be a non-empty string")
    if not isinstance(params, dict):
        raise ValueError("task params must be a dict")
    if "custom_fields" in params:
        raise ValueError("custom_fields filter is forbidden by baseline §6.1.4")
    ctx = dict(context or {})
    for k in ("allow_large_full_enum", "is_primary_rep"):
        if k in ctx and ctx[k] is not None and k == "allow_large_full_enum":
            ctx[k] = _as_bool(ctx[k], False)
    return {
        "task_key": task_key,
        "tool": canon,
        "mode": mode,
        "params": dict(params),
        "context": ctx,
    }


# ---------------------------------------------------------------------------
# 两级预算硬闸与 work_order 组装（§6.5.2、§6.9.1）
# ---------------------------------------------------------------------------


def validate_order_budget(
    *,
    authorization_ref: str | None,
    authorized_call_cap: int | None,
    budget_cap_calls: int = MAX_BUDGET_CAP_CALLS,
    spent_calls: int = 0,
    task_count: int | None = None,
) -> dict[str, Any]:
    """两级预算硬闸：单单硬顶 <=30；累计已耗 + 新工单上限 <= authorized_call_cap；授权引用非空。"""
    if not isinstance(authorization_ref, str) or not authorization_ref.strip():
        raise AuthorizationRequiredError("authorization_ref must be a non-empty string to issue a work order")
    if isinstance(authorized_call_cap, bool) or not isinstance(authorized_call_cap, int) or authorized_call_cap <= 0:
        raise AuthorizationRequiredError(
            f"authorized_call_cap must be a positive integer, got {authorized_call_cap!r}"
        )
    if isinstance(budget_cap_calls, bool) or not isinstance(budget_cap_calls, int):
        raise BudgetCapExceededError(f"budget_cap_calls must be int, got {budget_cap_calls!r}")
    if budget_cap_calls <= 0 or budget_cap_calls > MAX_BUDGET_CAP_CALLS:
        raise BudgetCapExceededError(
            f"budget_cap_calls must be within 1..{MAX_BUDGET_CAP_CALLS}, got {budget_cap_calls}"
        )
    if isinstance(spent_calls, bool) or not isinstance(spent_calls, int) or spent_calls < 0:
        raise BudgetCapExceededError(f"spent_calls must be a non-negative int, got {spent_calls!r}")
    if spent_calls + budget_cap_calls > authorized_call_cap:
        raise BudgetCapExceededError(
            f"two-level budget gate rejected: spent_calls({spent_calls}) + budget_cap_calls({budget_cap_calls}) "
            f"> authorized_call_cap({authorized_call_cap})"
        )
    if task_count is not None and task_count > budget_cap_calls:
        raise BudgetCapExceededError(
            f"task_count({task_count}) exceeds budget_cap_calls({budget_cap_calls}); "
            "split tasks into multiple work orders via plan_work_orders()"
        )
    return {
        "authorization_ref": authorization_ref.strip(),
        "authorized_call_cap": authorized_call_cap,
        "budget_cap_calls": budget_cap_calls,
        "spent_calls": spent_calls,
        "cumulative_cap_after_order": spent_calls + budget_cap_calls,
        "remaining_after_order_cap": authorized_call_cap - (spent_calls + budget_cap_calls),
    }


def build_work_order(
    *,
    batch_id: str,
    run_id: str,
    stage: str,
    tasks: Iterable[dict[str, Any]],
    policy: dict[str, Any] | None = None,
    run_date: str | date | None = None,
    cutoff_date: str | None = None,
    authorization_ref: str | None = None,
    authorized_call_cap: int | None = None,
    spent_calls: int = 0,
    budget_cap_calls: int = MAX_BUDGET_CAP_CALLS,
    created_at_utc: str | None = None,
    pipeline_version: str = B2_PIPELINE_VERSION,
) -> dict[str, Any]:
    """组装符合 §6.5.2 的 `st-wo-1.0` 工单；出单前完成截止日、工具白名单与两级预算硬闸。"""
    if stage not in STAGES:
        raise ValueError(f"stage must be one of {STAGES}, got {stage!r}")
    if not batch_id or not str(batch_id).strip():
        raise ValueError("batch_id must be non-empty")
    if not run_id or not str(run_id).strip():
        raise ValueError("run_id must be non-empty")

    pol = build_policy(policy, run_date=run_date, cutoff_date=cutoff_date)
    task_list = [dict(t) for t in tasks]
    seen_keys: set[str] = set()
    clean_tasks: list[dict[str, Any]] = []
    for t in task_list:
        # make_task 内部会再次校验 tool（含 custom_fields 禁用）与 mode
        mt = make_task(
            task_key=t.get("task_key"),
            tool=t.get("tool"),
            mode=t.get("mode"),
            params=t.get("params") or {},
            context=t.get("context") or {},
            allowed_tools=pol["allowed_tools"],
        )
        if mt["task_key"] in seen_keys:
            raise ValueError(f"duplicate task_key in work order: {mt['task_key']}")
        seen_keys.add(mt["task_key"])
        clean_tasks.append(mt)

    budget_info = validate_order_budget(
        authorization_ref=authorization_ref,
        authorized_call_cap=authorized_call_cap,
        budget_cap_calls=budget_cap_calls,
        spent_calls=spent_calls,
        task_count=len(clean_tasks),
    )

    return {
        "schema_version": C.WORK_ORDER_SCHEMA_VERSION,
        "batch_id": str(batch_id),
        "run_id": str(run_id),
        "stage": stage,
        "created_at_utc": created_at_utc or utc_now_iso(),
        "pipeline_version": pipeline_version,
        "authorization_ref": budget_info["authorization_ref"],
        "authorized_call_cap": budget_info["authorized_call_cap"],
        "budget_cap_calls": budget_info["budget_cap_calls"],
        "spent_calls_at_plan": budget_info["spent_calls"],
        "policy": pol,
        "tasks": clean_tasks,
    }


def estimate_task_calls(task: dict[str, Any], *, budget_cap_calls: int = MAX_BUDGET_CAP_CALLS) -> dict[str, int]:
    """估算单个逻辑任务调用量（单次 1；P1 首查 1 + 最多 1 回退；P0 分页按预估页数与软护栏收敛）。"""
    ctx = task.get("context") or {}
    mode = task.get("mode")
    if mode == "single_call":
        return {"estimated_calls": 1, "max_calls_per_task": 1}
    if mode == "sub_app_with_fallback":
        max_fb = int(ctx.get("max_fallbacks", 1))
        est = int(ctx.get("estimated_calls", 1))
        return {"estimated_calls": max(1, est), "max_calls_per_task": min(budget_cap_calls, 1 + max(0, max_fb))}
    if mode == "paginate_publisher_apps":
        limit = int((task.get("params") or {}).get("limit") or 100)
        soft_cap = int(ctx.get("enum_auto_page_soft_cap_rows") or C.DEFAULT_SOFT_PAGE_CAP_ROWS)
        allow_large = _as_bool(ctx.get("allow_large_full_enum"), False)
        exp_rows = ctx.get("expected_total_rows")
        if ctx.get("estimated_pages") is not None:
            est = max(1, int(ctx["estimated_pages"]))
        elif exp_rows is not None:
            n_rows = int(exp_rows)
            if not allow_large and n_rows > soft_cap:
                est = 1  # 500 行软护栏：第 0 页后即停，不继续烧预算
            else:
                est = max(1, math.ceil(n_rows / max(1, limit)))
        else:
            est = 1 if not allow_large else max(1, min(3, budget_cap_calls))
        max_p = int(ctx.get("max_pages") or budget_cap_calls)
        return {"estimated_calls": est, "max_calls_per_task": min(budget_cap_calls, max_p)}
    return {"estimated_calls": 1, "max_calls_per_task": 1}


def dry_plan(
    *,
    stage: str,
    tasks: Iterable[dict[str, Any]],
    policy: dict[str, Any] | None = None,
    run_date: str | date | None = None,
    cutoff_date: str | None = None,
    authorization_ref: str | None = None,
    authorized_call_cap: int | None = None,
    spent_calls: int = 0,
    budget_cap_calls: int = MAX_BUDGET_CAP_CALLS,
) -> dict[str, Any]:
    """dry-plan 预估调用数并做 Gate-1 / 两级预算检查（不触发真实调用、不写库）。

    Gate-1 判据：输出 estimated_calls <= authorized_call_cap 且 authorization_ref 非空。
    """
    if stage not in STAGES:
        raise ValueError(f"stage must be one of {STAGES}, got {stage!r}")
    pol = build_policy(policy, run_date=run_date, cutoff_date=cutoff_date)
    task_list = list(tasks)
    for t in task_list:
        validate_tool_for_plan(t.get("tool", ""), pol["allowed_tools"])

    per_task = [estimate_task_calls(t, budget_cap_calls=min(max(1, budget_cap_calls), MAX_BUDGET_CAP_CALLS)) for t in task_list]
    est_calls = sum(x["estimated_calls"] for x in per_task)
    sum_task_max = sum(x["max_calls_per_task"] for x in per_task)

    by_tool: dict[str, int] = {}
    by_mode: dict[str, int] = {}
    for t, est in zip(task_list, per_task):
        by_tool[t["tool"]] = by_tool.get(t["tool"], 0) + est["estimated_calls"]
        by_mode[t["mode"]] = by_mode.get(t["mode"], 0) + est["estimated_calls"]

    auth_ref_ok = isinstance(authorization_ref, str) and bool(authorization_ref.strip())
    cap_ok = isinstance(authorized_call_cap, int) and not isinstance(authorized_call_cap, bool) and authorized_call_cap > 0
    cap_val = authorized_call_cap if cap_ok else 0
    spent_val = int(spent_calls or 0)

    checks = {
        "authorization_ref_present": auth_ref_ok,
        "authorized_call_cap_valid": cap_ok,
        "budget_cap_within_30": 1 <= int(budget_cap_calls) <= MAX_BUDGET_CAP_CALLS,
        "task_count_within_budget_cap": len(task_list) <= int(budget_cap_calls),
        "estimated_calls_within_budget_cap": est_calls <= int(budget_cap_calls),
        "estimated_calls_le_authorized_cap": cap_ok and est_calls <= cap_val,
        "cumulative_estimated_within_authorized_cap": cap_ok and (spent_val + est_calls) <= cap_val,
        "cumulative_order_cap_within_authorized_cap": cap_ok and (spent_val + int(budget_cap_calls)) <= cap_val,
    }
    return {
        "ok": all(checks.values()),
        "stage": stage,
        "task_count": len(task_list),
        "estimated_calls": est_calls,
        "estimated_max_calls_sum": sum_task_max,
        "single_order_call_cap": budget_cap_calls,
        "by_tool": by_tool,
        "by_mode": by_mode,
        "authorization_ref": authorization_ref,
        "authorized_call_cap": authorized_call_cap,
        "spent_calls": spent_val,
        "budget_cap_calls": budget_cap_calls,
        "policy": {
            "cutoff_date": pol["cutoff_date"],
            "recent_enabled": pol["recent_enabled"],
            "skip_p2_for_post_cutoff": pol["skip_p2_for_post_cutoff"],
            "allowed_tools": list(pol["allowed_tools"]),
        },
        "checks": checks,
    }


def plan_work_orders(
    *,
    batch_id: str,
    run_id_prefix: str,
    stage: str,
    tasks: Iterable[dict[str, Any]],
    policy: dict[str, Any] | None = None,
    run_date: str | date | None = None,
    authorization_ref: str | None = None,
    authorized_call_cap: int | None = None,
    spent_calls: int = 0,
    budget_cap_calls: int = MAX_BUDGET_CAP_CALLS,
    created_at_utc: str | None = None,
) -> list[dict[str, Any]]:
    """将任务按 `budget_cap_calls`（<=30）切成多张工单，保持顺序与 task_key 唯一。

    每张工单出单都独立过两级预算硬闸：`spent_calls + k * budget_cap_calls <= authorized_call_cap`。
    注意：同一 P0 publisher 的分页逻辑任务不会被拆开（单任务 `paginate_publisher_apps` 本身在同一工单内串行翻页）。
    """
    cap = int(budget_cap_calls)
    if cap < 1 or cap > MAX_BUDGET_CAP_CALLS:
        raise BudgetCapExceededError(f"budget_cap_calls must be 1..30, got {cap}")
    tlist = list(tasks)
    if not tlist:
        raise ValueError("cannot build work order with empty tasks")

    orders: list[dict[str, Any]] = []
    for start in range(0, len(tlist), cap):
        chunk = tlist[start : start + cap]
        idx = start // cap + 1
        run_id = run_id_prefix if (start == 0 and len(tlist) <= cap) else f"{run_id_prefix}_{idx:03d}"
        wo = build_work_order(
            batch_id=batch_id,
            run_id=run_id,
            stage=stage,
            tasks=chunk,
            policy=policy,
            run_date=run_date,
            authorization_ref=authorization_ref,
            authorized_call_cap=authorized_call_cap,
            spent_calls=int(spent_calls) + start,
            budget_cap_calls=cap,
            created_at_utc=created_at_utc,
        )
        orders.append(wo)
    return orders


def filter_resumable_tasks(
    tasks: Iterable[dict[str, Any]], ledger_rows: Iterable[dict[str, Any]]
) -> list[dict[str, Any]]:
    """§6.8.2 续跑排单：复用 B1 `parsers.resumable_task_keys` 排除已取得终态的 task_key。"""
    tlist = [dict(t) for t in tasks]
    keep = set(parsers.resumable_task_keys(tlist, ledger_rows))
    return [t for t in tlist if t.get("task_key") in keep]


# ---------------------------------------------------------------------------
# P0 -> P1 候选签字核验（§6.7.3、Gate-2）
# ---------------------------------------------------------------------------


def validate_candidates(
    candidates: Iterable[dict[str, Any]],
    *,
    known_unified_app_ids: Iterable[str] | None = None,
    explicit_registered_ids: Iterable[str] | None = None,
    candidate_source_whitelist: Iterable[str] = C.CANDIDATE_SOURCES,
    require_approved_at: bool = True,
    authorization_ref: str | None = None,
    filters: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """核验 P1/P2 候选：只认签字来源、ID 在库或显式登记、无未授权自筛、无重复 ID。"""
    rows = [dict(c) for c in candidates]
    known_set = {str(x) for x in (known_unified_app_ids or set()) if x is not None and str(x) != ""}
    explicit_set = {str(x) for x in (explicit_registered_ids or set()) if x is not None and str(x) != ""}
    src_allow = set(candidate_source_whitelist or ()) & set(C.CANDIDATE_SOURCES)

    errors: list[dict[str, Any]] = []

    # 未授权自筛：任何基于指标阈值或机械提示列的额外过滤都视为未授权自筛
    if filters:
        active_filters = {k: v for k, v in filters.items() if v not in (None, "", [], {}, False)}
        if active_filters:
            errors.append(
                {
                    "index": None,
                    "unified_app_id": None,
                    "code": "unauthorized_self_filter",
                    "detail": f"unapproved candidate filters are not allowed: {sorted(active_filters.keys())}",
                }
            )

    seen_uids: set[str] = set()
    non_skip_ids: list[str] = []
    skip_ids: list[str] = []

    for idx, c in enumerate(rows):
        uid_raw = c.get("unified_app_id")
        uid = str(uid_raw).strip() if uid_raw is not None else ""
        if not uid:
            errors.append({"index": idx, "unified_app_id": None, "code": "missing_unified_app_id", "detail": "empty unified_app_id"})
            continue

        if uid in seen_uids:
            errors.append({"index": idx, "unified_app_id": uid, "code": "duplicate_unified_app_id", "detail": "duplicate unified_app_id in candidate input"})
        seen_uids.add(uid)

        src = _clean_str(c.get("candidate_source"))
        if src is None or src not in src_allow:
            errors.append(
                {
                    "index": idx,
                    "unified_app_id": uid,
                    "code": "unsigned_candidate_source",
                    "detail": f"candidate_source {src!r} not in signed/authorized whitelist {sorted(src_allow)}",
                }
            )

        tier = _clean_str(c.get("selection_tier")) or "must_p1"
        if tier not in C.SELECTION_TIERS:
            errors.append({"index": idx, "unified_app_id": uid, "code": "invalid_selection_tier", "detail": f"selection_tier {tier!r} not in {C.SELECTION_TIERS}"})

        approved = _clean_str(c.get("approved_at_utc"))
        auth_ok = bool(_clean_str(authorization_ref) or _clean_str(c.get("authorization_ref")))
        if require_approved_at and not approved and not auth_ok:
            errors.append(
                {
                    "index": idx,
                    "unified_app_id": uid,
                    "code": "missing_candidate_approval",
                    "detail": "approved_at_utc missing and no authorization_ref provided",
                }
            )

        if uid not in known_set and uid not in explicit_set:
            errors.append(
                {
                    "index": idx,
                    "unified_app_id": uid,
                    "code": "candidate_id_not_in_catalog_or_registered",
                    "detail": "unified_app_id neither in known catalog IDs nor explicitly registered IDs",
                }
            )

        if tier == "skip":
            skip_ids.append(uid)
        else:
            non_skip_ids.append(uid)

    return {
        "ok": not errors,
        "checked_count": len(rows),
        "error_count": len(errors),
        "non_skip_count": len(set(non_skip_ids)),
        "skip_count": len(set(skip_ids)),
        "non_skip_unified_app_ids": sorted(set(non_skip_ids)),
        "skip_unified_app_ids": sorted(set(skip_ids)),
        "errors": errors,
    }


def assert_candidates_valid(
    candidates: Iterable[dict[str, Any]], **kwargs: Any
) -> dict[str, Any]:
    res = validate_candidates(candidates, **kwargs)
    if not res["ok"]:
        raise ValueError(f"candidate validation failed ({res['error_count']} errors): {res['errors'][:5]}")
    return res


# ---------------------------------------------------------------------------
# Stage 0：双锚点核验（§6.7.1）
# ---------------------------------------------------------------------------


def plan_stage0_plan(
    seeds: Iterable[dict[str, Any]],
    *,
    policy: dict[str, Any] | None = None,
    run_date: str | date | None = None,
    known_404_ids: Iterable[str] = KNOWN_404_PUBLISHER_IDS,
) -> dict[str, Any]:
    """对已有确认 24 位 hex `queried_publisher_id` 直接复用零调用；未知主体生成双锚点搜索任务。"""
    pol = build_policy(policy, run_date=run_date)
    known404 = set(known_404_ids or ())

    tasks: list[dict[str, Any]] = []
    reused_seeds: list[dict[str, Any]] = []
    not_enumerable_seeds: list[dict[str, Any]] = []

    for i, s in enumerate(seeds):
        seed_key = str(s.get("seed_key") or f"seed_{i:03d}")
        qpid = _clean_str(s.get("queried_publisher_id")) or _clean_str(s.get("unified_publisher_id"))
        explicit_not_enum = _as_bool(s.get("not_enumerable"), False) or (qpid in known404) or (_as_bool(s.get("is_404_label"), False))
        scope_policy = s.get("scope_policy") or "full_enum"

        if explicit_not_enum or scope_policy == "not_enumerable":
            not_enumerable_seeds.append(
                {
                    "seed_key": seed_key,
                    "seed_name": s.get("seed_name"),
                    "coverage_status": "not_enumerable",
                    "publisher_id": qpid,
                    "coverage_note": f"known 404/non-enumerable publisher label; linked parent group={s.get('parent_group_publisher_id')}",
                    "parent_group_publisher_id": s.get("parent_group_publisher_id"),
                }
            )
            continue

        if qpid and C.is_valid_unified_publisher_id(qpid):
            reused_seeds.append(
                {
                    "seed_key": seed_key,
                    "queried_publisher_id": qpid,
                    "reused_confirmed_publisher_id": True,
                    "s0_calls_saved": 2,
                }
            )
            continue

        anchor_app_name = _clean_str(s.get("anchor_app_name"))
        if not anchor_app_name:
            raise ValueError(f"seed {seed_key} lacks valid 24-hex queried_publisher_id and anchor_app_name for Stage 0")
        seed_name = _clean_str(s.get("seed_name")) or anchor_app_name

        base_tk = f"s0_{_safe_slug(seed_key)}"
        t_app = make_task(
            task_key=f"{base_tk}_app",
            tool="sensortower-search-entities",
            mode="single_call",
            params={"terms": [anchor_app_name], "entity_type": "app", "os": "unified", "limit": STAGE0_ANCHOR_LIMIT},
            context={
                "s0_role": "anchor_app_search",
                "seed_key": seed_key,
                "seed_name": seed_name,
                "anchor_app_name": anchor_app_name,
                "rule": "anchor from app search publisher_id only (never blind first publisher search result; 24-hex only)",
            },
            allowed_tools=pol["allowed_tools"],
        )
        t_pub = make_task(
            task_key=f"{base_tk}_pub",
            tool="sensortower-search-entities",
            mode="single_call",
            params={"terms": [seed_name], "entity_type": "publisher", "os": "unified", "limit": STAGE0_ANCHOR_LIMIT},
            context={
                "s0_role": "publisher_crosscheck",
                "seed_key": seed_key,
                "seed_name": seed_name,
                "depends_on_task_key": t_app["task_key"],
                "crosscheck_publisher_name": seed_name,
            },
            allowed_tools=pol["allowed_tools"],
        )
        tasks.extend([t_app, t_pub])

    return {
        "tasks": tasks,
        "reused_seeds": reused_seeds,
        "not_enumerable_seeds": not_enumerable_seeds,
    }


def plan_stage0_tasks(seeds: Iterable[dict[str, Any]], **kwargs: Any) -> list[dict[str, Any]]:
    return plan_stage0_plan(seeds, **kwargs)["tasks"]


def resolve_stage0_anchor(
    app_search_payload: dict[str, Any],
    publisher_search_payload: dict[str, Any] | None = None,
    *,
    anchor_app_name: str,
    seed_name: str | None = None,
    known_404_ids: Iterable[str] = KNOWN_404_PUBLISHER_IDS,
) -> dict[str, Any]:
    """从 `search-entities` 双锚点回包解析 `unified_publisher_id`。

    只取代表作 app 搜索命中项（优先名称精确匹配）的 24-hex `publisher_id`，并用 publisher 搜索交叉核对；
    绝不盲取厂商名搜索第一条，绝不接受纯数字平台原生 publisher_id；命中已知 404 归属标签标 `not_enumerable`。
    """
    known404 = set(known_404_ids or ())
    want_app = (anchor_app_name or "").strip().lower()

    all_app_results: list[dict[str, Any]] = []
    for block in (app_search_payload or {}).get("searches") or []:
        if isinstance(block, dict):
            for r in block.get("results") or []:
                if isinstance(r, dict):
                    all_app_results.append(r)

    exact = [r for r in all_app_results if str(r.get("name") or "").strip().lower() == want_app]
    pool = exact or all_app_results

    chosen_pub: str | None = None
    matched_app: dict[str, Any] | None = None
    rejected_non_hex: list[Any] = []
    for r in pool:
        pid = r.get("publisher_id")
        if C.is_valid_unified_publisher_id(pid):
            chosen_pub = str(pid)
            matched_app = r
            break
        if pid is not None:
            rejected_non_hex.append(pid)

    if chosen_pub is None:
        return {
            "resolved": False,
            "publisher_id": None,
            "coverage_status": "failed",
            "not_enumerable": False,
            "reason": "no valid 24-hex publisher_id found in app anchor search results",
            "rejected_non_hex_publisher_ids": rejected_non_hex,
        }

    if chosen_pub in known404:
        return {
            "resolved": True,
            "publisher_id": chosen_pub,
            "coverage_status": "not_enumerable",
            "not_enumerable": True,
            "anchor_unified_app_id": (matched_app or {}).get("unified_app_id") or (matched_app or {}).get("id"),
            "reason": "anchored publisher_id is a known 404 row-level attribution label",
        }

    cross_checked = False
    cross_name: str | None = None
    pub_results: list[dict[str, Any]] = []
    for block in (publisher_search_payload or {}).get("searches") or []:
        if isinstance(block, dict):
            for r in block.get("results") or []:
                if isinstance(r, dict):
                    pub_results.append(r)
    for pr in pub_results:
        pid = pr.get("publisher_id") or pr.get("id")
        if pid is not None and str(pid) == chosen_pub:
            cross_checked = True
            cross_name = pr.get("name") or pr.get("publisher_name")
            break

    pub_name = (matched_app or {}).get("publisher_name") or cross_name
    return {
        "resolved": True,
        "publisher_id": chosen_pub,
        "coverage_status": "resolved",
        "not_enumerable": False,
        "cross_checked_with_publisher_search": cross_checked,
        "queried_publisher_name": cross_name or pub_name,
        "anchor_unified_app_id": (matched_app or {}).get("unified_app_id") or (matched_app or {}).get("id"),
        "anchor_app_name": (matched_app or {}).get("name"),
        "rejected_non_hex_publisher_ids": rejected_non_hex,
        "seed_name": seed_name,
    }


# ---------------------------------------------------------------------------
# Stage P0：枚举任务、禁递归与分页状态机（§6.7.2）
# ---------------------------------------------------------------------------


def plan_p0_tasks(
    seeds: Iterable[dict[str, Any]],
    *,
    policy: dict[str, Any] | None = None,
    run_date: str | date | None = None,
    initial_limit: int | None = None,
    allow_large_full_enum: bool = False,
    known_404_ids: Iterable[str] = KNOWN_404_PUBLISHER_IDS,
) -> list[dict[str, Any]]:
    """为显式签字主体生成 P0 分页任务（绝不从枚举行内 publisher_id 派生任务）。"""
    pol = build_policy(policy, run_date=run_date)
    lim = int(initial_limit if initial_limit is not None else pol["initial_enum_limit"])
    if lim < 1 or lim > 200:
        raise ValueError(f"P0 initial limit must be 1..200, got {lim}")
    known404 = set(known_404_ids or ())

    tasks: list[dict[str, Any]] = []
    seen_seed_keys: set[str] = set()
    for i, s in enumerate(seeds):
        if s.get("coverage_status") == "not_enumerable" or _as_bool(s.get("not_enumerable"), False):
            continue
        seed_key = str(s.get("seed_key") or f"seed_{i:03d}")
        if seed_key in seen_seed_keys:
            raise ValueError(f"duplicate seed_key in P0 seeds: {seed_key}")
        seen_seed_keys.add(seed_key)

        qpid = _clean_str(s.get("queried_publisher_id")) or _clean_str(s.get("unified_publisher_id"))
        if qpid in known404:
            # 已知 404 归属标签不作为可枚举主体出单（由 coverage/not_enumerable 披露）
            continue
        if not qpid or not C.is_valid_unified_publisher_id(qpid):
            raise ValueError(
                f"seed {seed_key} queried_publisher_id {qpid!r} is not a 24-hex unified_publisher_id; run Stage 0 anchor first"
            )
        scope_policy = s.get("scope_policy") or "full_enum"
        if scope_policy not in C.SCOPE_POLICIES:
            raise ValueError(f"scope_policy {scope_policy!r} not in {C.SCOPE_POLICIES}")

        allow_large = _as_bool(s.get("allow_large_full_enum"), allow_large_full_enum)
        sort_by = s.get("sort_by") or pol.get("sort_by") or "downloads"
        tk = f"p0_{_safe_slug(seed_key)}"
        tasks.append(
            make_task(
                task_key=tk,
                tool="sensortower-get-publisher-apps",
                mode="paginate_publisher_apps",
                params={"publisher_id": qpid, "sort_by": sort_by, "limit": lim, "offset": 0},
                context={
                    "seed_key": seed_key,
                    "seed_name": s.get("seed_name"),
                    "selection_basis": s.get("selection_basis"),
                    "anchor_app_name": s.get("anchor_app_name"),
                    "anchor_unified_app_id": s.get("anchor_unified_app_id"),
                    "queried_publisher_id": qpid,
                    "queried_publisher_name": s.get("queried_publisher_name"),
                    "scope_policy": scope_policy,
                    "allow_large_full_enum": bool(allow_large),
                    "sort_by": sort_by,
                    "initial_limit": lim,
                    "soft_page_cap_rows": pol["enum_auto_page_soft_cap_rows"],
                },
                allowed_tools=pol["allowed_tools"],
            )
        )
    return tasks


def derive_followup_enum_publisher_ids(
    rows: Iterable[dict[str, Any]], queried_publisher_id: str
) -> list[str]:
    """禁递归铁律（§6.7.2.5 / G13）：行内出现的非主 row publisher_id 绝不派生新枚举目标。"""
    return parsers.filter_non_recursive_enum_targets(parsers.collect_row_publisher_ids(rows), queried_publisher_id)


class P0PaginationSession:
    """同一主体 P0 串行翻页状态机（离线交互式：next_request → feed_ok / feed_error → summary）。

    规则对齐 §6.7.2 与 B1 `summarize_p0_pages`：
    - `Result size` 超限：同 offset 按 `[100,50,25,10]` 降 limit，`10` 仍超限停并 `failed`；
    - `offset==0` 且 `meta.count > soft_cap_rows` 且未 `allow_large_full_enum`：存首包即停，`partial` + `soft_page_cap_paused`；
    - `len(data) < limit`（含空尾页 `data=[], meta.count=0`）自然终止；空页 `meta.count=0` 不视为漂移；
    - 非空页重复 ID 或非空页 `meta.count` 漂移：立即停，`partial` + `pagination_drift_flag=1`；
    - HTTP 404：`not_enumerable`；401/403 或熔断阈值：`circuit_breaker` 停；入参校验错：0 重试停单。
    """

    def __init__(
        self,
        publisher_id: str,
        *,
        seed_key: str | None = None,
        task_key: str | None = None,
        initial_limit: int = C.DEFAULT_ENUM_LIMIT,
        sort_by: str = "downloads",
        limit_ladder: Iterable[int] = C.ENUM_LIMIT_LADDER,
        soft_cap_rows: int = C.DEFAULT_SOFT_PAGE_CAP_ROWS,
        allow_large_full_enum: bool = False,
        scope_policy: str = "full_enum",
        max_pages: int | None = None,
        budget_cap_calls: int | None = None,
        context: dict[str, Any] | None = None,
    ) -> None:
        if not C.is_valid_unified_publisher_id(publisher_id):
            raise ValueError(f"publisher_id must be 24-hex unified ID, got {publisher_id!r}")
        if initial_limit < 1 or initial_limit > 200:
            raise ValueError(f"initial_limit must be within 1..200, got {initial_limit}")
        self.publisher_id = str(publisher_id)
        self.seed_key = seed_key or self.publisher_id
        self.task_key = task_key or f"p0_{_safe_slug(self.seed_key)}"
        self.initial_limit = int(initial_limit)
        self.current_limit = int(initial_limit)
        self.sort_by = sort_by
        self.limit_ladder = tuple(int(x) for x in limit_ladder)
        self.soft_cap_rows = int(soft_cap_rows)
        self.allow_large_full_enum = bool(allow_large_full_enum)
        self.scope_policy = scope_policy
        self.max_pages = max_pages
        self.budget_cap_calls = budget_cap_calls
        self.context = dict(context or {})

        self.offset = 0
        self.pages: list[dict[str, Any]] = []
        self.errors: list[dict[str, Any]] = []
        self.call_records: list[dict[str, Any]] = []
        self.seen_ids: set[str] = set()
        self.nonempty_counts: list[int] = []

        self.done = False
        self.not_enumerable = False
        self.hard_failed = False
        self.budget_stopped = False
        self.circuit_breaker = False
        self.drift_detected = False
        self.soft_cap_paused_flag = False
        self.natural_stopped = False
        self.stopped_by_max_pages = False
        self.bundle_stopped_reason = "completed"
        self.error_notes: list[str] = []
        self.backoff_delays_pending: list[int] = []

        self.breaker = parsers.CircuitBreakerTracker()
        self._attempt_for_offset = 0
        self._last_req: dict[str, Any] | None = None

        self.ctx_full = {
            "seed_key": self.seed_key,
            "queried_publisher_id": self.publisher_id,
            "scope_policy": self.scope_policy,
            "allow_large_full_enum": self.allow_large_full_enum,
            "sort_by": self.sort_by,
            **self.context,
        }

    def _make_task_dict(self) -> dict[str, Any]:
        return {
            "task_key": self.task_key,
            "tool": "sensortower-get-publisher-apps",
            "mode": "paginate_publisher_apps",
            "params": {
                "publisher_id": self.publisher_id,
                "sort_by": self.sort_by,
                "limit": self.current_limit,
                "offset": self.offset,
            },
            "context": dict(self.ctx_full),
        }

    def next_request(self) -> dict[str, Any] | None:
        if self.done:
            return None
        params = {
            "publisher_id": self.publisher_id,
            "sort_by": self.sort_by,
            "limit": self.current_limit,
            "offset": self.offset,
        }
        self._attempt_for_offset += 1
        req = {
            "task_key": self.task_key,
            "tool": "sensortower-get-publisher-apps",
            "tool_name": "sensortower-get-publisher-apps",
            "mode": "paginate_publisher_apps",
            "params": params,
            "attempt": self._attempt_for_offset,
            "context": dict(self.ctx_full),
        }
        self._last_req = req
        return req

    def _record_call(
        self,
        *,
        outcome: str,
        params: dict[str, Any],
        raw_bytes: bytes,
        attempt: int,
        elapsed_ms: int,
        error_message: str | None = None,
        error_class: str | None = None,
    ) -> None:
        self.call_records.append(
            {
                "task_key": self.task_key,
                "tool_name": "sensortower-get-publisher-apps",
                "params": dict(params),
                "outcome": outcome,
                "raw_bytes": raw_bytes,
                "attempt": attempt,
                "elapsed_ms": elapsed_ms,
                "error_message": error_message,
                "error_class": error_class,
                "entity_key": f"{self.seed_key}_{params.get('limit')}_{params.get('offset')}",
            }
        )

    def feed_ok(
        self, payload: dict[str, Any], *, raw_bytes: bytes | None = None, elapsed_ms: int = 8000
    ) -> dict[str, Any]:
        if self.done:
            raise RuntimeError("P0PaginationSession already finished")
        req = self._last_req or self.next_request()
        params = dict(req["params"])
        if not isinstance(payload, dict) or not isinstance(payload.get("data"), list) or not isinstance(payload.get("meta"), dict):
            raise ValueError("P0 payload must be an object with list 'data' and object 'meta'")
        data = payload.get("data") or []
        meta = payload.get("meta") or {}
        mc = meta.get("count")
        eff_limit = int(params["limit"])
        off = int(params["offset"])
        rb = raw_bytes if raw_bytes is not None else json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")

        self._record_call(outcome="ok", params=params, raw_bytes=rb, attempt=int(req.get("attempt", 1)), elapsed_ms=elapsed_ms)
        self.pages.append({"data": data, "meta": meta, "limit": eff_limit, "offset": off})

        # 1) 500 行软护栏：第 0 页 meta.count > soft_cap 且未特批 → 存首包即停
        if off == 0 and not self.allow_large_full_enum and mc is not None and int(mc) > self.soft_cap_rows:
            self.done = True
            self.soft_cap_paused_flag = True
            self.bundle_stopped_reason = "soft_page_cap_paused"
            return self.state()

        # 2) 跨页重复 ID 检测（去重由 summarize_p0_pages / ingest 执行；这里立即停翻并标漂移）
        page_ids = [str(r.get("app_id") if r.get("app_id") is not None else r.get("id")) for r in data if isinstance(r, dict)]
        has_dup_in_page_or_prev = len(set(page_ids)) != len(page_ids) or any(pid in self.seen_ids for pid in page_ids)
        self.seen_ids.update(page_ids)

        # 3) 非空页 meta.count 漂移（空页 meta.count=0 不纳入，G05 整除空尾页不误判）
        mc_drift = False
        if len(data) > 0 and mc is not None:
            if self.nonempty_counts and int(mc) != self.nonempty_counts[0]:
                mc_drift = True
            self.nonempty_counts.append(int(mc))

        if has_dup_in_page_or_prev or mc_drift:
            self.drift_detected = True
            self.done = True
            self.bundle_stopped_reason = "manual_stop"
            return self.state()

        # 4) 自然终止：len(data) < limit（含空尾页 0 行）
        if len(data) < eff_limit:
            self.done = True
            self.natural_stopped = True
            self.bundle_stopped_reason = "completed"
            return self.state()

        # 5) 防死循环硬顶：下一页 offset > meta_count + limit
        next_offset = off + eff_limit
        if mc is not None and next_offset > int(mc) + eff_limit:
            self.drift_detected = True
            self.done = True
            self.bundle_stopped_reason = "manual_stop"
            return self.state()

        # 6) max_pages / budget_cap 停
        ok_page_count = len(self.pages)
        if self.max_pages is not None and ok_page_count >= int(self.max_pages):
            self.done = True
            self.stopped_by_max_pages = True
            self.bundle_stopped_reason = "manual_stop"
            return self.state()
        if self.budget_cap_calls is not None and len(self.call_records) >= int(self.budget_cap_calls):
            self.done = True
            self.budget_stopped = True
            self.bundle_stopped_reason = "budget_cap"
            return self.state()

        # 继续下一满页
        self.offset = next_offset
        return self.state()

    def feed_error(
        self,
        message: str | bytes,
        *,
        status_code: int | None = None,
        raw_bytes: bytes | None = None,
        elapsed_ms: int = 1000,
    ) -> dict[str, Any]:
        if self.done:
            raise RuntimeError("P0PaginationSession already finished")
        req = self._last_req or self.next_request()
        params = dict(req["params"])
        text = parsers.error_text_to_str(message)
        rb = raw_bytes if raw_bytes is not None else text.encode("utf-8")
        cls = parsers.classify_error(
            text, status_code=status_code, tool_name="sensortower-get-publisher-apps", stage="P0", params=params
        )
        self._record_call(
            outcome="error",
            params=params,
            raw_bytes=rb,
            attempt=int(req.get("attempt", 1)),
            elapsed_ms=elapsed_ms,
            error_message=text,
            error_class=cls["error_class"],
        )
        self.errors.append({"cls": cls, "text": text, "params": params})
        self.error_notes.append(text.strip()[:200])

        # 断路器累计（429 / 5xx / 超时 与 401/403）
        breaker_state = self.breaker.record(cls)
        if cls["action"] == "circuit_breaker" or breaker_state["tripped"]:
            self.done = True
            self.circuit_breaker = True
            self.hard_failed = True
            self.bundle_stopped_reason = "circuit_breaker"
            return self.state()

        if cls["action"] == "reduce_limit" and cls["error_class"] == "result_size_exceeded":
            nxt = parsers.next_limit_after_size_error(self.current_limit, self.limit_ladder)
            if nxt is None:
                # 最低档 10 仍超限 → 停并标 failed
                self.done = True
                self.hard_failed = True
                self.bundle_stopped_reason = "manual_stop"
            else:
                self.current_limit = nxt  # offset 不变，同 offset 降档重试
            return self.state()

        if cls["error_class"] == "http_404":
            self.not_enumerable = True
            self.done = True
            self.bundle_stopped_reason = "manual_stop"
            return self.state()

        if cls["retryable"]:
            retry_idx = self._count_consecutive_retryable_errors()
            delay = self.breaker.backoff_delay(retry_idx)
            if delay is not None:
                self.backoff_delays_pending.append(delay)
                # 退避后同 offset 同 limit 重试（不推进 offset）
                return self.state()
            self.done = True
            self.hard_failed = True
            self.bundle_stopped_reason = "manual_stop"
            return self.state()

        # 其余确定性错误（422 / output_validation / input_validation / unknown）0 重试停
        self.done = True
        self.hard_failed = True
        self.bundle_stopped_reason = "manual_stop"
        return self.state()

    def _count_consecutive_retryable_errors(self) -> int:
        cnt = 0
        for c in reversed(self.call_records):
            if c["outcome"] == "error":
                cls = parsers.classify_error(c["error_message"] or "", tool_name="sensortower-get-publisher-apps")
                if cls["retryable"]:
                    cnt += 1
                    continue
            break
        return cnt

    def summary(self) -> dict[str, Any]:
        summ = parsers.summarize_p0_pages(
            self.pages,
            limit=self.initial_limit,
            soft_cap_rows=self.soft_cap_rows,
            allow_large_full_enum=self.allow_large_full_enum,
            scope_policy=self.scope_policy,
            queried_publisher_id=self.publisher_id,
            not_enumerable=self.not_enumerable,
            hard_failed=self.hard_failed,
            budget_stopped=self.budget_stopped,
            error_note=(self.error_notes[-1] if self.error_notes else None),
        )
        out = {k: v for k, v in summ.items() if k != "dedup_rows"}
        out["dedup_rows"] = summ["dedup_rows"]
        out["publisher_id"] = self.publisher_id
        out["queried_publisher_id"] = self.publisher_id
        out["seed_key"] = self.seed_key
        out["bundle_stopped_reason"] = self.bundle_stopped_reason
        out["drift_detected"] = self.drift_detected
        out["circuit_breaker"] = self.circuit_breaker
        out["calls_made"] = len(self.call_records)
        return out

    def state(self) -> dict[str, Any]:
        return {
            "done": self.done,
            "offset": self.offset,
            "current_limit": self.current_limit,
            "pages_fetched": len(self.pages),
            "calls_made": len(self.call_records),
            "unique_ids": len(self.seen_ids),
            "bundle_stopped_reason": self.bundle_stopped_reason,
            "coverage_status": self.summary()["coverage_status"],
        }

    def result(self) -> dict[str, Any]:
        out = self.summary()
        out.update(
            {
                "calls": list(self.call_records),
                "tasks": [
                    {
                        "task_key": self.task_key,
                        "tool": "sensortower-get-publisher-apps",
                        "mode": "paginate_publisher_apps",
                        "params": {
                            "publisher_id": self.publisher_id,
                            "sort_by": self.sort_by,
                            "limit": self.initial_limit,
                            "offset": 0,
                        },
                        "context": dict(self.ctx_full),
                    }
                ],
            }
        )
        return out


def run_p0_pagination(
    fetch_fn: Callable[[dict[str, Any]], Any],
    publisher_id: str,
    *,
    sleep_fn: Callable[[int], None] | None = None,
    max_steps: int = 2000,
    **session_kwargs: Any,
) -> dict[str, Any]:
    """用离线 `fetch_fn(params)` 驱动 `P0PaginationSession` 跑完整翻页/降档/软护栏流程。

    `fetch_fn` 约定：成功返回 P0 JSON dict；失败抛 `ToolCallError`（或返回 `{"__outcome__": "error", ...}`）。
    离线默认不 sleep（仅当显式传入 `sleep_fn` 才调用退避等待）。
    """
    sess = P0PaginationSession(publisher_id, **session_kwargs)
    steps = 0
    while not sess.done:
        req = sess.next_request()
        if req is None:
            break
        steps += 1
        if steps > max_steps:
            sess.done = True
            sess.hard_failed = True
            sess.error_notes.append("max_steps safety guard reached")
            break
        try:
            resp = fetch_fn(dict(req["params"]))
        except ToolCallError as exc:
            sess.feed_error(exc.message_text, status_code=exc.status_code, raw_bytes=exc.raw_bytes, elapsed_ms=exc.elapsed_ms)
            continue
        except Exception as exc:  # noqa: BLE001 - 上层离线 fetcher 普通异常按报错文本分类
            sess.feed_error(str(exc))
            continue

        if isinstance(resp, dict) and resp.get("__outcome__") == "error":
            sess.feed_error(
                resp.get("error_text") or resp.get("message") or "error",
                status_code=resp.get("status_code"),
                raw_bytes=resp.get("raw_bytes"),
            )
            continue

        sess.feed_ok(resp)

        # 若刚发生可重试 429/5xx/超时且尚未熔断，执行（可选）退避后继续同 offset 重试
        if not sess.done and sess.backoff_delays_pending:
            delays = list(sess.backoff_delays_pending)
            sess.backoff_delays_pending.clear()
            if sleep_fn is not None:
                for d in delays:
                    sleep_fn(d)

    return sess.result()


# ---------------------------------------------------------------------------
# Stage P1：代表子包、前置选区、最多 1 次回退与 P1b 开关（§6.7.4、补记 2）
# ---------------------------------------------------------------------------


def extract_sub_apps_from_p0_rows(p0_rows: Iterable[dict[str, Any]]) -> list[dict[str, Any]]:
    """把 P0 枚举行的 `ios_apps`/`android_apps` 摊平成带 `unified_app_id` 的子包字典列表。"""
    out: list[dict[str, Any]] = []
    for r in p0_rows:
        uid = r.get("app_id") if r.get("app_id") is not None else r.get("id")
        for os_key, default_os in (("ios_apps", "ios"), ("android_apps", "android")):
            for s in r.get(os_key) or []:
                if not isinstance(s, dict):
                    continue
                d = dict(s)
                d["unified_app_id"] = str(uid) if uid is not None else d.get("unified_app_id")
                if "app_id" not in d and "id" in d:
                    d["app_id"] = d["id"]
                d["os"] = d.get("os") or default_os
                out.append(d)
    return out


def sub_app_valid_countries(s: dict[str, Any]) -> list[str]:
    v = s.get("valid_countries") if "valid_countries" in s else s.get("sub_valid_countries_json")
    if isinstance(v, str):
        return _parse_list(v)
    return [str(x) for x in (v or []) if x is not None]


def sub_app_canonical_country(s: dict[str, Any]) -> str | None:
    return s.get("canonical_country") or s.get("sub_canonical_country")


def sub_app_id_of(s: dict[str, Any]) -> str:
    v = s.get("app_id") if s.get("app_id") is not None else s.get("sub_app_id")
    return str(v)


def plan_p1_candidate(
    candidate: dict[str, Any],
    sub_apps: Iterable[dict[str, Any]],
    *,
    policy: dict[str, Any] | None = None,
    enable_secondary_platform: bool = False,
) -> dict[str, Any]:
    """单候选 P1 代表页计划（选主包、前置选区、`sub_app_with_fallback` 任务上下文）。

    `sub_apps` 可为 P0 子包字典或 `st_sub_apps` 行字典（若混入其他产品的行，函数按 `unified_app_id` 自动过滤）。
    """
    uid = str(candidate["unified_app_id"])
    tier = candidate.get("selection_tier") or "must_p1"
    if tier not in C.SELECTION_TIERS:
        raise ValueError(f"selection_tier {tier!r} not in {C.SELECTION_TIERS}")

    subs_all = [dict(s) for s in sub_apps]
    subs = [s for s in subs_all if s.get("unified_app_id") is None or str(s.get("unified_app_id")) == uid]

    if tier == "skip":
        return {
            "unified_app_id": uid,
            "selection_tier": tier,
            "skipped": True,
            "skip_reason": "candidate_marked_skip",
            "rep_sub_app_id": None,
            "initial_country": None,
            "tasks": [],
        }

    pref_sub = candidate.get("preferred_sub_app_id")
    if pref_sub is None or str(pref_sub) == "":
        pref_sub = candidate.get("planned_rep_sub_app_id")
    chosen, reason = parsers.select_rep_sub_app(subs, preferred_sub_app_id=pref_sub)

    if chosen is None:
        # 无子包元数据时不臆造子包 ID：保留候选进 B1/C1 左连接（store_hit_status=not_requested）
        return {
            "unified_app_id": uid,
            "selection_tier": tier,
            "skipped": True,
            "skip_reason": "no_sub_apps",
            "rep_sub_app_id": None,
            "initial_country": None,
            "tasks": [],
        }

    sub_id = sub_app_id_of(chosen)
    canon = sub_app_canonical_country(chosen)
    valid = sub_app_valid_countries(chosen)
    pref_country = _clean_str(candidate.get("preferred_country"))
    c1 = parsers.plan_initial_country(canon, valid, preferred_country=pref_country)
    os_name = chosen.get("os")

    ctx = {
        "unified_app_id": uid,
        "sub_app_id": sub_id,
        "os": os_name,
        "sub_canonical_country": canon,
        "p0_valid_countries": list(valid),
        "initial_country": c1,
        "max_fallbacks": 1,
        "fallback_priority": "sub_canonical_country -> top_countries -> readability -> sorted(valid)",
        "is_primary_rep": 1,
        "rep_selection_reason": reason,
        "selection_tier": tier,
    }
    tk = f"p1_{_safe_slug(uid, 24)}_{_safe_slug(sub_id, 24)}_{_safe_slug(c1, 8)}"
    main_task = make_task(
        task_key=tk,
        tool="sensortower-get-sub-app-details",
        mode="sub_app_with_fallback",
        params={"app_id": sub_id, "country": c1},
        context=ctx,
        allowed_tools=(policy or C.DEFAULT_POLICY).get("allowed_tools"),
    )
    tasks = [main_task]

    # P1b 第二平台增补默认关闭；开启且 selection_tier=='secondary_platform' 时才生成 is_primary_rep=0 增补任务
    if enable_secondary_platform and tier == "secondary_platform":
        other_subs = [s for s in subs if s.get("os") and os_name and s.get("os") != os_name]
        other, other_reason = parsers.select_rep_sub_app(other_subs) if other_subs else (None, "no_secondary_platform_sub_app")
        if other is not None:
            osid = sub_app_id_of(other)
            ocanon = sub_app_canonical_country(other)
            ovalid = sub_app_valid_countries(other)
            oc1 = parsers.plan_initial_country(ocanon, ovalid, preferred_country=pref_country)
            tasks.append(
                make_task(
                    task_key=f"{tk}_p1b_{_safe_slug(osid, 20)}",
                    tool="sensortower-get-sub-app-details",
                    mode="sub_app_with_fallback",
                    params={"app_id": osid, "country": oc1},
                    context={
                        **ctx,
                        "sub_app_id": osid,
                        "os": other.get("os"),
                        "sub_canonical_country": ocanon,
                        "p0_valid_countries": ovalid,
                        "initial_country": oc1,
                        "is_primary_rep": 0,
                        "is_secondary_platform_supplement": True,
                        "rep_selection_reason": f"p1b_secondary:{other_reason}",
                    },
                    allowed_tools=(policy or C.DEFAULT_POLICY).get("allowed_tools"),
                )
            )

    return {
        "unified_app_id": uid,
        "selection_tier": tier,
        "skipped": False,
        "rep_sub_app_id": sub_id,
        "rep_os": os_name,
        "rep_selection_reason": reason,
        "sub_canonical_country": canon,
        "initial_country": c1,
        "tasks": tasks,
    }


def plan_p1_tasks(
    candidates: Iterable[dict[str, Any]],
    sub_apps: Iterable[dict[str, Any]],
    *,
    policy: dict[str, Any] | None = None,
    enable_secondary_platform: bool = False,
) -> list[dict[str, Any]]:
    """为非 `skip` 候选生成 P1 代表页任务（默认每款 1 个 `sub_app_with_fallback` 主任务）。"""
    subs_list = list(sub_apps)
    out: list[dict[str, Any]] = []
    seen_tk: set[str] = set()
    for c in sorted((dict(x) for x in candidates), key=lambda x: str(x.get("unified_app_id"))):
        res = plan_p1_candidate(
            c, subs_list, policy=policy, enable_secondary_platform=enable_secondary_platform
        )
        for t in res["tasks"]:
            if t["task_key"] in seen_tk:
                raise ValueError(f"duplicate P1 task_key generated: {t['task_key']}")
            seen_tk.add(t["task_key"])
            out.append(t)
    return out


class P1FallbackSession:
    """单个代表子包的「首查 → 最多 1 次回退」状态机（§6.7.4.3）。

    - 首查命中/下架残存/无有效现售区 → 一次即停；
    - 首查 `valid_countries` 非空但未满足硬判据 → 按 `plan_p1_first_lookup` 回退队列取队首 `c2` 补调 1 次；
    - 回退后满足硬判据按关系记 `hit_us`/`hit_canonical_fallback`/`hit_other_valid_fallback`，否则 `miss_fallback_exhausted`；
    - 调用异常记 `fetch_failed`（严禁改 `not_requested`）；429/5xx 退避重试同地区不消耗回退次数，401/403/熔断即停。
    """

    def __init__(self, task: dict[str, Any], *, allow_backoff_retry: bool = True) -> None:
        if task.get("tool") != "sensortower-get-sub-app-details":
            raise ValueError("P1FallbackSession requires a sensortower-get-sub-app-details task")
        ctx = dict(task.get("context") or {})
        params = dict(task.get("params") or {})
        self.task_key = task.get("task_key") or f"p1_{_safe_slug(params.get('app_id'))}_{params.get('country')}"
        self.sub_app_id = str(params.get("app_id"))
        self.c1 = str(params.get("country") or "US")
        self.sub_canonical_country = ctx.get("sub_canonical_country")
        self.unified_app_id = ctx.get("unified_app_id")
        self.allow_backoff_retry = allow_backoff_retry

        self.step = "initial"  # initial | fallback
        self.current_country = self.c1
        self.fallback_country: str | None = None
        self.fallback_used = False
        self.done = False
        self.circuit_breaker = False
        self.final_hit_status: str | None = None
        self.confirmed_country: str | None = None
        self.first_lookup_decision: dict[str, Any] | None = None
        self.fallback_decision: dict[str, Any] | None = None
        self.call_records: list[dict[str, Any]] = []
        self.last_error: str | None = None
        self.backoff_delays_pending: list[int] = []

        self.ctx = {
            **ctx,
            "unified_app_id": self.unified_app_id,
            "sub_canonical_country": self.sub_canonical_country,
        }
        self._task = dict(task)
        self._task["task_key"] = self.task_key
        self._task["context"] = dict(self.ctx)
        self._last_req: dict[str, Any] | None = None
        self.breaker = parsers.CircuitBreakerTracker()
        self._step_attempt = 0

    def next_request(self) -> dict[str, Any] | None:
        if self.done:
            return None
        self._step_attempt += 1
        params = {"app_id": self.sub_app_id, "country": self.current_country}
        req = {
            "task_key": self.task_key,
            "tool": "sensortower-get-sub-app-details",
            "tool_name": "sensortower-get-sub-app-details",
            "mode": self._task.get("mode") or "sub_app_with_fallback",
            "params": params,
            "attempt": self._step_attempt,
            "fallback_stage": 1 if self.step == "initial" else 2,
            "context": dict(self.ctx),
        }
        self._last_req = req
        return req

    def _record(
        self, *, outcome: str, params: dict[str, Any], raw_bytes: bytes, elapsed_ms: int, err_cls: str | None, err_msg: str | None
    ) -> None:
        self.call_records.append(
            {
                "task_key": self.task_key,
                "tool_name": "sensortower-get-sub-app-details",
                "params": dict(params),
                "outcome": outcome,
                "raw_bytes": raw_bytes,
                "attempt": len(self.call_records) + 1,
                "elapsed_ms": elapsed_ms,
                "error_class": err_cls,
                "error_message": err_msg,
                "entity_key": f"{self.sub_app_id}_{params['country']}"[:60],
            }
        )

    def feed_ok(self, payload: dict[str, Any], *, raw_bytes: bytes | None = None, elapsed_ms: int = 8000) -> dict[str, Any]:
        if self.done:
            raise RuntimeError("P1FallbackSession already finished")
        req = self._last_req or self.next_request()
        params = dict(req["params"])
        rb = raw_bytes if raw_bytes is not None else json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        self._record(outcome="ok", params=params, raw_bytes=rb, elapsed_ms=elapsed_ms, err_cls=None, err_msg=None)
        self._step_attempt = 0

        if self.step == "initial":
            res = parsers.plan_p1_first_lookup(payload, self.c1, self.sub_canonical_country)
            self.first_lookup_decision = res
            if res["need_fallback"]:
                self.step = "fallback"
                self.fallback_used = True
                self.fallback_country = res["next_country"]
                self.current_country = res["next_country"]
                return self.state()
            self.done = True
            self.final_hit_status = res["store_hit_status"]
            self.confirmed_country = res["confirmed_country"]
            return self.state()

        # 已处于最多 1 次回退步：无论命中与否均终止，不再发第 3 次请求
        fin = parsers.plan_p1_after_fallback(payload, self.current_country, self.sub_canonical_country)
        self.fallback_decision = fin
        self.done = True
        self.final_hit_status = fin["store_hit_status"]
        self.confirmed_country = fin["confirmed_country"]
        return self.state()

    def feed_error(
        self,
        message: str | bytes,
        *,
        status_code: int | None = None,
        raw_bytes: bytes | None = None,
        elapsed_ms: int = 1000,
    ) -> dict[str, Any]:
        if self.done:
            raise RuntimeError("P1FallbackSession already finished")
        req = self._last_req or self.next_request()
        params = dict(req["params"])
        text = parsers.error_text_to_str(message)
        rb = raw_bytes if raw_bytes is not None else text.encode("utf-8")
        cls = parsers.classify_error(text, status_code=status_code, tool_name="sensortower-get-sub-app-details", params=params)
        self._record(outcome="error", params=params, raw_bytes=rb, elapsed_ms=elapsed_ms, err_cls=cls["error_class"], err_msg=text)
        self.last_error = text

        bstate = self.breaker.record(cls)
        if cls["action"] == "circuit_breaker" or bstate["tripped"]:
            self.done = True
            self.circuit_breaker = True
            self.final_hit_status = "fetch_failed"
            self.confirmed_country = None
            return self.state()

        if self.allow_backoff_retry and cls["retryable"]:
            retry_no = 0
            for c in reversed(self.call_records):
                if c["outcome"] == "error" and parsers.classify_error(
                    c["error_message"] or "", tool_name="sensortower-get-sub-app-details"
                )["retryable"]:
                    retry_no += 1
                    continue
                break
            delay = self.breaker.backoff_delay(retry_no)
            if delay is not None:
                self.backoff_delays_pending.append(delay)
                # 同 step 同 country 退避重试（不推进 fallback）
                return self.state()

        self.done = True
        self.final_hit_status = "fetch_failed"
        self.confirmed_country = None
        return self.state()

    def state(self) -> dict[str, Any]:
        return {
            "done": self.done,
            "step": self.step,
            "current_country": self.current_country,
            "fallback_used": self.fallback_used,
            "store_hit_status": self.final_hit_status,
            "confirmed_country": self.confirmed_country,
            "circuit_breaker": self.circuit_breaker,
        }

    def result(self) -> dict[str, Any]:
        return {
            "task_key": self.task_key,
            "unified_app_id": self.unified_app_id,
            "sub_app_id": self.sub_app_id,
            "initial_country": self.c1,
            "fallback_country": self.fallback_country,
            "fallback_used": self.fallback_used,
            "store_hit_status": self.final_hit_status,
            "confirmed_country": self.confirmed_country,
            "circuit_breaker": self.circuit_breaker,
            "last_error": self.last_error,
            "calls": list(self.call_records),
            "tasks": [self._task],
        }


def _drive_p1_session(sess: P1FallbackSession, fetch_fn: Callable[[dict[str, Any]], Any], sleep_fn: Callable[[int], None] | None) -> dict[str, Any]:
    while not sess.done:
        req = sess.next_request()
        if req is None:
            break
        try:
            resp = fetch_fn(dict(req["params"]))
        except ToolCallError as exc:
            sess.feed_error(exc.message_text, status_code=exc.status_code, raw_bytes=exc.raw_bytes, elapsed_ms=exc.elapsed_ms)
            continue
        except Exception as exc:  # noqa: BLE001
            sess.feed_error(str(exc))
            continue

        if isinstance(resp, dict) and resp.get("__outcome__") == "error":
            sess.feed_error(
                resp.get("error_text") or resp.get("message") or "error",
                status_code=resp.get("status_code"),
                raw_bytes=resp.get("raw_bytes"),
            )
            continue
        sess.feed_ok(resp)
        if sess.backoff_delays_pending:
            delays = list(sess.backoff_delays_pending)
            sess.backoff_delays_pending.clear()
            if sleep_fn is not None:
                for d in delays:
                    sleep_fn(d)
    return sess.result()


def run_p1_lookup(
    fetch_fn: Callable[[dict[str, Any]], Any],
    task: dict[str, Any],
    *,
    sleep_fn: Callable[[int], None] | None = None,
) -> dict[str, Any]:
    """离线驱动 P1 `sub_app_with_fallback` 任务跑完首查与最多 1 次回退，返回终态与全部调用记录。"""
    return _drive_p1_session(P1FallbackSession(task), fetch_fn, sleep_fn)


# ---------------------------------------------------------------------------
# Stage P2：50 ID/批、截止日硬闸、`recent_enabled` 与 `skip_p2_for_post_cutoff`（§6.7.5、补记 1）
# ---------------------------------------------------------------------------


def plan_p2_tasks(
    candidates: Iterable[dict[str, Any]],
    *,
    window_eligibility_by_id: dict[str, str] | None = None,
    policy: dict[str, Any] | None = None,
    cutoff_date: str | None = None,
    run_date: str | date | None = None,
    recent_enabled: bool | None = None,
    skip_p2_for_post_cutoff: bool | None = None,
    batch_size: int | None = None,
) -> list[dict[str, Any]]:
    """生成 P2 `get-app-performance-metrics` 任务：50 ID/批、下载/收入分开、`aggregate=True`、`os='unified'`。"""
    pol = build_policy(policy, run_date=run_date, cutoff_date=cutoff_date)
    r_enabled = pol["recent_enabled"] if recent_enabled is None else _as_bool(recent_enabled)
    skip_post = pol["skip_p2_for_post_cutoff"] if skip_p2_for_post_cutoff is None else _as_bool(skip_p2_for_post_cutoff)
    bs = int(batch_size if batch_size is not None else pol["metrics_batch_size"])
    if bs < 1 or bs > 50:
        raise ValueError(f"metrics batch_size must be within 1..50, got {bs}")
    cd = pol["cutoff_date"]
    cum_start = pol["cum_start_date"]
    recent_start = pol["recent_start_date"]
    if recent_start > cd:
        raise ValueError(f"recent_start_date {recent_start} after cutoff_date {cd}")

    wmap = {str(k): v for k, v in (window_eligibility_by_id or {}).items()}
    to_request: set[str] = set()
    for c in candidates:
        tier = c.get("selection_tier") or "must_p1"
        if tier == "skip":
            continue
        uid = str(c["unified_app_id"])
        w_elig = c.get("window_eligibility") or wmap.get(uid) or "release_date_unknown"
        # skip_p2_for_post_cutoff 只跳严格 post_cutoff_launch；release_date_unknown 永不跳
        if skip_post and w_elig == "post_cutoff_launch":
            continue
        to_request.add(uid)

    sorted_ids = sorted(to_request)
    chunks = [sorted_ids[i : i + bs] for i in range(0, len(sorted_ids), bs)]

    windows: list[tuple[str, str]] = [("cumulative_2010", cum_start)]
    if r_enabled:
        windows.append(("recent_6m", recent_start))

    tasks: list[dict[str, Any]] = []
    for wtype, sd in windows:
        for b_idx, chunk in enumerate(chunks, start=1):
            for metric_name in ("downloads", "revenue"):
                tasks.append(
                    make_task(
                        task_key=f"p2_{wtype}_{metric_name}_b{b_idx:03d}",
                        tool="sensortower-get-app-performance-metrics",
                        mode="single_call",
                        params={
                            "metric": metric_name,
                            "unified_app_ids": list(chunk),
                            "os": "unified",
                            "start_date": sd,
                            "end_date": cd,
                            "aggregate": True,
                        },
                        context={
                            "window_type": wtype,
                            "requested_ids": list(chunk),
                            "batch_index": b_idx,
                            "batch_size": bs,
                            "skip_p2_for_post_cutoff": bool(skip_post),
                            "recent_enabled": bool(r_enabled),
                        },
                        allowed_tools=pol["allowed_tools"],
                    )
                )
    return tasks


def compute_p2_not_requested(
    candidates: Iterable[dict[str, Any]],
    tasks: Iterable[dict[str, Any]],
    *,
    policy: dict[str, Any] | None = None,
    cutoff_date: str | None = None,
    run_date: str | date | None = None,
    recent_enabled: bool | None = None,
    skip_p2_for_post_cutoff: bool | None = None,
    window_eligibility_by_id: dict[str, str] | None = None,
) -> dict[str, Any]:
    """按四枚举披露 P2 未请求原因（`post_cutoff_skipped`/`candidate_marked_skip`/`optional_window_disabled`/`budget_deferred`）。"""
    pol = build_policy(policy, run_date=run_date, cutoff_date=cutoff_date)
    r_enabled = pol["recent_enabled"] if recent_enabled is None else _as_bool(recent_enabled)
    skip_post = pol["skip_p2_for_post_cutoff"] if skip_p2_for_post_cutoff is None else _as_bool(skip_p2_for_post_cutoff)
    wmap = {str(k): v for k, v in (window_eligibility_by_id or {}).items()}

    req_cum: set[str] = set()
    req_rec: set[str] = set()
    for t in tasks:
        ctx = t.get("context") or {}
        ids = (t.get("params") or {}).get("unified_app_ids") or ctx.get("requested_ids") or []
        if ctx.get("window_type") == "recent_6m":
            req_rec.update(str(x) for x in ids)
        else:
            req_cum.update(str(x) for x in ids)

    by_reason_cum: dict[str, list[str]] = {r: [] for r in C.NOT_REQUESTED_REASONS}
    by_reason_recent: dict[str, list[str]] = {r: [] for r in C.NOT_REQUESTED_REASONS}

    for c in candidates:
        uid = str(c["unified_app_id"])
        tier = c.get("selection_tier") or "must_p1"
        w_elig = c.get("window_eligibility") or wmap.get(uid) or "release_date_unknown"
        if tier == "skip":
            by_reason_cum["candidate_marked_skip"].append(uid)
            by_reason_recent["candidate_marked_skip"].append(uid)
            continue
        if skip_post and w_elig == "post_cutoff_launch" and uid not in req_cum:
            by_reason_cum["post_cutoff_skipped"].append(uid)
        elif uid not in req_cum:
            by_reason_cum["budget_deferred"].append(uid)

        if not r_enabled:
            by_reason_recent["optional_window_disabled"].append(uid)
        elif skip_post and w_elig == "post_cutoff_launch" and uid not in req_rec:
            by_reason_recent["post_cutoff_skipped"].append(uid)
        elif uid not in req_rec:
            by_reason_recent["budget_deferred"].append(uid)

    for d in (by_reason_cum, by_reason_recent):
        for k in d:
            d[k] = sorted(set(d[k]))

    return {
        "not_requested_reasons_enum": list(C.NOT_REQUESTED_REASONS),
        "cumulative_2010": {k: {"count": len(v), "unified_app_ids": v} for k, v in by_reason_cum.items()},
        "recent_6m": {k: {"count": len(v), "unified_app_ids": v} for k, v in by_reason_recent.items()},
    }


# ---------------------------------------------------------------------------
# 跨阶段统一任务生成（供 CLI `plan` / `dry-plan` 与测试调用）
# ---------------------------------------------------------------------------


def load_db_planning_context(db_path: str | Path, batch_id: str) -> dict[str, Any]:
    """从 SQLite 只读读取某批次候选、子包、窗位与策略上下文（供 P1/P2 规划与 validate-candidates）。"""
    conn = sqlite3.connect(f"file:{Path(db_path).resolve()}?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row
    try:
        b_row = conn.execute("SELECT * FROM st_batches WHERE batch_id = ?", (batch_id,)).fetchone()
        cands = [dict(r) for r in conn.execute("SELECT * FROM st_p1_candidates WHERE batch_id = ? ORDER BY unified_app_id", (batch_id,))]
        subs = [dict(r) for r in conn.execute("SELECT * FROM st_sub_apps WHERE batch_id = ? ORDER BY unified_app_id, os, sub_app_id", (batch_id,))]
        uids = {str(r[0]) for r in conn.execute("SELECT unified_app_id FROM st_unified_apps WHERE batch_id = ?", (batch_id,))}
        sub_uids = {str(r[0]) for r in conn.execute("SELECT DISTINCT unified_app_id FROM st_sub_apps WHERE batch_id = ?", (batch_id,))}
        registered_cand_uids = {str(c["unified_app_id"]) for c in cands}
        wmap = {
            str(r["unified_app_id"]): r["window_eligibility"]
            for r in conn.execute("SELECT unified_app_id, window_eligibility FROM st_unified_apps WHERE batch_id = ?", (batch_id,))
        }
        return {
            "batch_row": dict(b_row) if b_row else None,
            "candidates": cands,
            "sub_apps": subs,
            "catalog_unified_app_ids": uids | sub_uids,
            "registered_candidate_ids": registered_cand_uids,
            "window_eligibility_by_id": wmap,
        }
    finally:
        conn.close()


def generate_stage_tasks(
    stage: str,
    *,
    seeds: Iterable[dict[str, Any]] | None = None,
    candidates: Iterable[dict[str, Any]] | None = None,
    sub_apps: Iterable[dict[str, Any]] | None = None,
    window_eligibility_by_id: dict[str, str] | None = None,
    policy: dict[str, Any] | None = None,
    run_date: str | date | None = None,
    cutoff_date: str | None = None,
    initial_enum_limit: int | None = None,
    recent_enabled: bool | None = None,
    skip_p2_for_post_cutoff: bool | None = None,
    enable_secondary_platform: bool = False,
    known_unified_app_ids: Iterable[str] | None = None,
    explicit_registered_ids: Iterable[str] | None = None,
    validate_candidates_flag: bool = False,
    require_approved_at: bool = True,
    authorization_ref: str | None = None,
    allowed_tools: Iterable[str] | None = None,
) -> list[dict[str, Any]]:
    """按阶段生成确定性任务列表（统一过截止日硬闸与工具白名单守卫）。"""
    if stage not in STAGES:
        raise ValueError(f"stage must be one of {STAGES}, got {stage!r}")
    pol_overrides: dict[str, Any] = {}
    if initial_enum_limit is not None:
        pol_overrides["initial_enum_limit"] = int(initial_enum_limit)
    if recent_enabled is not None:
        pol_overrides["recent_enabled"] = _as_bool(recent_enabled)
    if skip_p2_for_post_cutoff is not None:
        pol_overrides["skip_p2_for_post_cutoff"] = _as_bool(skip_p2_for_post_cutoff)
    pol = build_policy(policy, run_date=run_date, cutoff_date=cutoff_date, allowed_tools=allowed_tools, overrides=pol_overrides)

    if stage == "S0":
        return plan_stage0_tasks(seeds or [], policy=pol, run_date=run_date)
    if stage == "P0":
        return plan_p0_tasks(seeds or [], policy=pol, run_date=run_date, initial_limit=initial_enum_limit)
    if stage in ("P1", "P2"):
        cand_list = [dict(c) for c in (candidates or [])]
        if validate_candidates_flag:
            assert_candidates_valid(
                cand_list,
                known_unified_app_ids=known_unified_app_ids,
                explicit_registered_ids=explicit_registered_ids,
                require_approved_at=require_approved_at,
                authorization_ref=authorization_ref,
            )
        else:
            # 即便不做库级核验，也拒绝非法 selection_tier 与缺失来源标识
            for c in cand_list:
                tier = c.get("selection_tier") or "must_p1"
                if tier not in C.SELECTION_TIERS:
                    raise ValueError(f"invalid candidate selection_tier: {tier!r}")
        if stage == "P1":
            return plan_p1_tasks(
                cand_list, list(sub_apps or []), policy=pol, enable_secondary_platform=enable_secondary_platform
            )
        return plan_p2_tasks(
            cand_list,
            window_eligibility_by_id=window_eligibility_by_id,
            policy=pol,
            cutoff_date=pol["cutoff_date"],
            run_date=run_date,
            recent_enabled=pol["recent_enabled"],
            skip_p2_for_post_cutoff=pol["skip_p2_for_post_cutoff"],
            batch_size=pol["metrics_batch_size"],
        )

    # SMOKE：极小组合（1 次多词搜索 + 首个主体枚举 + 首候选代表页 + 1 次累计下载指标，<=5 个任务）
    smoke_tasks: list[dict[str, Any]] = []
    seed_list = list(seeds or [])
    if seed_list:
        terms = [_clean_str(s.get("seed_name")) for s in seed_list if _clean_str(s.get("seed_name"))][:5]
        if terms:
            smoke_tasks.append(
                make_task(
                    task_key="smoke_search_entities",
                    tool="sensortower-search-entities",
                    mode="single_call",
                    params={"terms": terms, "entity_type": "publisher", "os": "unified", "limit": 5},
                    context={"purpose": "B4 smoke entity search"},
                    allowed_tools=pol["allowed_tools"],
                )
            )
        smoke_tasks.extend(plan_p0_tasks(seed_list[:1], policy=pol, run_date=run_date))
    cand_list = [dict(c) for c in (candidates or []) if (c.get("selection_tier") or "must_p1") != "skip"]
    if cand_list and sub_apps:
        smoke_tasks.extend(plan_p1_tasks(cand_list[:1], list(sub_apps), policy=pol)[:1])
    if cand_list and len(smoke_tasks) < 5:
        uids = [str(c["unified_app_id"]) for c in cand_list[:5]]
        smoke_tasks.append(
            make_task(
                task_key="smoke_metrics_cum_downloads",
                tool="sensortower-get-app-performance-metrics",
                mode="single_call",
                params={
                    "metric": "downloads",
                    "unified_app_ids": uids,
                    "os": "unified",
                    "start_date": pol["cum_start_date"],
                    "end_date": pol["cutoff_date"],
                    "aggregate": True,
                },
                context={"window_type": "cumulative_2010", "requested_ids": uids},
                allowed_tools=pol["allowed_tools"],
            )
        )
    if not smoke_tasks:
        raise ValueError("SMOKE stage requires seeds and/or candidates to build smoke tasks")
    return smoke_tasks[:5]


# ---------------------------------------------------------------------------
# B3 自举导出衔接（仅用于 export-bootstrap / bootstrap_<run_id>.md / cloud_runner zip）
# 不改动上方任何 B2 规划、预算、回退或 dry-plan 业务逻辑。
# ---------------------------------------------------------------------------

B3_BOOTSTRAP_PERSISTENT_ROOT = "/data-cfs-extra/project_data"
CLOUD_RUNNER_TOP_DIR = "cloud_runner"


def resolve_cloud_runner_dir(cloud_runner_dir: str | Path | None = None) -> Path:
    """定位 `st_pipeline/cloud_runner` 源码目录（默认按本模块所在 `st_pipeline` 根解析）。"""
    p = Path(cloud_runner_dir) if cloud_runner_dir is not None else (Path(__file__).resolve().parents[2] / "cloud_runner")
    for req in ("st_cloud_helper.py", "schemas_minimal.py", "SKILL.md", "RUNBOOK_PROMPT.md", "VERSION.json"):
        if not (p / req).is_file():
            raise FileNotFoundError(f"cloud_runner required file missing: {p / req}")
    return p


def load_cloud_runner_version(cloud_runner_dir: str | Path | None = None) -> dict[str, Any]:
    """读取并核对 `cloud_runner/VERSION.json`。"""
    cdir = resolve_cloud_runner_dir(cloud_runner_dir)
    vinfo = json.loads((cdir / "VERSION.json").read_text(encoding="utf-8"))
    if not isinstance(vinfo, dict) or not vinfo.get("version") or not vinfo.get("pipeline_version"):
        raise ValueError("cloud_runner VERSION.json must contain version and pipeline_version")
    return vinfo


def build_cloud_runner_zip(
    out_path: str | Path | None = None,
    *,
    cloud_runner_dir: str | Path | None = None,
    top_dir: str = CLOUD_RUNNER_TOP_DIR,
) -> dict[str, Any]:
    """打出单首层目录 `cloud_runner/` 的可上传 skill zip（`cloud_runner_v<version>.zip`）。

    仅收 `.py`/`.md`/`.json` 纯文本源码与说明文件，排除 `__pycache__`、`.pyc` 与隐藏临时文件；固定时间戳保证可复现。
    """
    import hashlib
    import zipfile

    cdir = resolve_cloud_runner_dir(cloud_runner_dir)
    vinfo = load_cloud_runner_version(cdir)
    zname = f"cloud_runner_v{vinfo['version']}.zip"
    dest = Path(out_path) if out_path is not None else (Path.cwd() / zname)
    dest.parent.mkdir(parents=True, exist_ok=True)

    allowed_suffixes = {".py", ".md", ".json"}
    files: list[Path] = []
    for fp in sorted(cdir.rglob("*")):
        if not fp.is_file():
            continue
        rel_parts = fp.relative_to(cdir).parts
        if any(part == "__pycache__" or part.startswith(".") for part in rel_parts):
            continue
        if fp.suffix.lower() not in allowed_suffixes:
            continue
        files.append(fp)

    members: list[str] = []
    with zipfile.ZipFile(dest, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        for fp in files:
            rel = fp.relative_to(cdir).as_posix()
            arcname = f"{top_dir}/{rel}"
            data = fp.read_bytes()
            zi = zipfile.ZipInfo(filename=arcname, date_time=(2026, 12, 29, 0, 0, 0))
            zi.compress_type = zipfile.ZIP_DEFLATED
            zi.create_system = 3
            zi.external_attr = (0o100644) << 16
            zf.writestr(zi, data)
            members.append(arcname)

    zb = dest.read_bytes()
    return {
        "zip_path": str(dest.resolve()),
        "zip_name": dest.name,
        "bytes": len(zb),
        "sha256": hashlib.sha256(zb).hexdigest(),
        "members": members,
        "top_dir": top_dir,
        "version": vinfo["version"],
    }


def _b64_wrapped(data: bytes, width: int = 76) -> str:
    import base64

    s = base64.b64encode(data).decode("ascii")
    return "\n".join(s[i : i + width] for i in range(0, len(s), width))


def render_bootstrap_markdown(
    work_order: dict[str, Any],
    *,
    version_info: dict[str, Any] | None = None,
    project_id: str | None = None,
    persistent_root: str = B3_BOOTSTRAP_PERSISTENT_ROOT,
    cloud_runner_dir: str | Path | None = None,
) -> str:
    """生成单文本自举 `bootstrap_<run_id>.md`：内嵌助手、schema 校验器与工单，经纯标准库脚本一步落盘并自检。"""
    import hashlib

    cdir = resolve_cloud_runner_dir(cloud_runner_dir)
    vinfo = dict(version_info or load_cloud_runner_version(cdir))
    batch_id = str(work_order["batch_id"])
    run_id = str(work_order["run_id"])
    stage = str(work_order["stage"])
    pid = str(project_id) if project_id else "<project_id>"
    default_run_dir = f"{persistent_root.rstrip('/')}/{pid}/st_runs/{run_id}"
    wo_filename = f"work_order_{run_id}.json"

    wo_text = json.dumps(work_order, ensure_ascii=False, indent=2, sort_keys=True) + "\n"
    embedded: list[tuple[str, bytes]] = [
        ("st_cloud_helper.py", (cdir / "st_cloud_helper.py").read_bytes()),
        ("schemas_minimal.py", (cdir / "schemas_minimal.py").read_bytes()),
        (wo_filename, wo_text.encode("utf-8")),
        ("VERSION.json", json.dumps(vinfo, ensure_ascii=False, indent=2, sort_keys=True).encode("utf-8") + b"\n"),
        ("RUNBOOK_PROMPT.md", (cdir / "RUNBOOK_PROMPT.md").read_bytes()),
    ]

    entries_py: list[str] = []
    sha_lines: list[str] = []
    for name, data in embedded:
        sha = hashlib.sha256(data).hexdigest()
        entries_py.append(f'    "{name}": (\n        "{sha}",\n        """\\\n{_b64_wrapped(data)}\n""",\n    ),')
        sha_lines.append(f"| `{name}` | {len(data)} | `{sha}` |")
    files_literal = "{\n" + "\n".join(entries_py) + "\n}"

    py_block = (
        "#!/usr/bin/env python3\n"
        "# Auto-generated by st_rvd.planner export-bootstrap (ST-OFFLINE-v1.0-20261229). Pure stdlib, offline.\n"
        "import argparse\n"
        "import base64\n"
        "import hashlib\n"
        "import json\n"
        "import os\n"
        "from pathlib import Path\n"
        "import subprocess\n"
        "import sys\n\n"
        f"RUN_ID = {run_id!r}\n"
        f"BATCH_ID = {batch_id!r}\n"
        f"WO_FILENAME = {wo_filename!r}\n"
        f"DEFAULT_PERSISTENT_RUN_DIR = {default_run_dir!r}\n"
        f"_FILES = {files_literal}\n\n"
        "def main() -> int:\n"
        "    ap = argparse.ArgumentParser(description='ST cloud bootstrap writer (offline, stdlib only)')\n"
        "    ap.add_argument('--dir', default=None, help='target run directory override')\n"
        "    ap.add_argument('--work-order-name', default=WO_FILENAME)\n"
        "    args = ap.parse_args()\n"
        "    if args.dir:\n"
        "        target_dir = Path(args.dir).expanduser().resolve()\n"
        "    elif os.environ.get('ST_RUN_DIR'):\n"
        "        target_dir = Path(os.environ['ST_RUN_DIR']).expanduser().resolve()\n"
        "    elif os.name == 'posix':\n"
        "        _cand = DEFAULT_PERSISTENT_RUN_DIR.replace('<project_id>', os.environ.get('ST_PROJECT_ID', ''))\n"
        "        target_dir = Path(_cand) if ('<project_id>' not in _cand and '//' not in _cand.split(':', 1)[-1][1:]) else (Path.cwd() / 'st_runs' / RUN_ID).resolve()\n"
        "        try:\n"
        "            target_dir.mkdir(parents=True, exist_ok=True)\n"
        "        except OSError:\n"
        "            target_dir = (Path.cwd() / 'st_runs' / RUN_ID).resolve()\n"
        "    else:\n"
        "        target_dir = (Path.cwd() / 'st_runs' / RUN_ID).resolve()\n"
        "    target_dir.mkdir(parents=True, exist_ok=True)\n"
        "    written = []\n"
        "    for name, (expected_sha, b64s) in _FILES.items():\n"
        "        data = base64.b64decode(b64s)\n"
        "        actual_sha = hashlib.sha256(data).hexdigest()\n"
        "        if actual_sha != expected_sha:\n"
        "            raise SystemExit(f'self-check sha256 mismatch for {name}: {actual_sha} != {expected_sha}')\n"
        "        dest = (target_dir / name).resolve()\n"
        "        if not dest.is_relative_to(target_dir):\n"
        "            raise SystemExit(f'unsafe target path: {dest}')\n"
        "        dest.write_bytes(data)\n"
        "        written.append(str(dest))\n"
        "    custom_wo = args.work_order_name\n"
        "    if custom_wo and custom_wo != WO_FILENAME:\n"
        "        wo_src = target_dir / WO_FILENAME\n"
        "        wo_dst = (target_dir / custom_wo).resolve()\n"
        "        if not wo_dst.is_relative_to(target_dir):\n"
        "            raise SystemExit('unsafe work-order-name')\n"
        "        wo_dst.write_bytes(wo_src.read_bytes())\n"
        "        wo_used = wo_dst\n"
        "        written.append(str(wo_dst))\n"
        "    else:\n"
        "        wo_used = target_dir / WO_FILENAME\n"
        "    helper_path = target_dir / 'st_cloud_helper.py'\n"
        "    proc = subprocess.run(\n"
        "        [sys.executable, str(helper_path), 'status', '--run-dir', str(target_dir), '--work-order', str(wo_used)],\n"
        "        capture_output=True, text=True, encoding='utf-8', timeout=60,\n"
        "    )\n"
        "    if proc.returncode != 0:\n"
        "        sys.stderr.write(proc.stderr or proc.stdout)\n"
        "        return proc.returncode or 2\n"
        "    try:\n"
        "        status_obj = json.loads(proc.stdout)\n"
        "    except Exception:\n"
        "        status_obj = {'raw_stdout': proc.stdout[:2000]}\n"
        "    result = {\n"
        "        'ok': True,\n"
        "        'batch_id': BATCH_ID,\n"
        "        'run_id': RUN_ID,\n"
        "        'run_dir': str(target_dir),\n"
        "        'work_order_path': str(wo_used.resolve()),\n"
        "        'written_files': written,\n"
        "        'startup_status': status_obj,\n"
        "        'first_next_task_command': [sys.executable, str(helper_path), 'next-task', '--run-dir', str(target_dir), '--work-order', str(wo_used.resolve())],\n"
        "    }\n"
        "    print(json.dumps(result, ensure_ascii=False, indent=2))\n"
        "    return 0\n\n"
        "if __name__ == '__main__':\n"
        "    sys.exit(main())\n"
    )

    allowed_tools = list((work_order.get("policy") or {}).get("allowed_tools") or [])
    task_lines = []
    for t in work_order.get("tasks") or []:
        task_lines.append(f"| `{t.get('task_key')}` | `{t.get('tool')}` | `{t.get('mode')}` | `{json.dumps(t.get('params') or {}, ensure_ascii=False, sort_keys=True)}` |")

    md_lines = [
        f"# ST 云端单文本自举包｜`{run_id}`",
        "",
        f"- 基线：`ST-OFFLINE-v1.0-20261229`（`ST-OFFLINE-v1.0` 签认生效版与文末补记 1–4）。",
        f"- `batch_id`: `{batch_id}`｜`run_id`: `{run_id}`｜`stage`: `{stage}`",
        f"- `pipeline_version`: `{work_order.get('pipeline_version')}`｜云端 `runner_version`: `{vinfo.get('runner_version')}`（`VERSION.json` `version={vinfo.get('version')}`）",
        f"- 预算硬顶 `budget_cap_calls`: **{work_order.get('budget_cap_calls')}**（≤30；含失败与重试，每次调用前扣减）｜累计授权上限 `authorized_call_cap`: `{work_order.get('authorized_call_cap')}`",
        f"- `authorization_ref`: `{work_order.get('authorization_ref')}`（凭据绝不写入本文件；如需正式授权单请确认已另签 Gate-1 授权）",
        f"- 允许工具白名单 `allowed_tools`: `{', '.join(allowed_tools)}`（此外一律不调；永久禁用工具与 `custom_fields` 硬禁）",
        f"- 默认云端持久运行目录：`{default_run_dir}`（Linux 默认路径；可用 `--dir` 或环境变量 `ST_RUN_DIR` 覆盖）",
        f"- 云端助手版本：`st_cloud_helper.py` 纯标准库、`schemas_minimal.py` 纯标准库；`concurrency=1` 严格串行。",
        "",
        "## 一、执行纪律（先读）",
        "",
        "1. 严格串行 `concurrency=1`：每次只调 1 个 MCP 工具，调完立即 `record`，再 `next-task`；只调 `next-task` 给出的 `tool` 与 `params`。",
        "2. 不手改业务数据、不改 `raw/` 与台账；大回包从 `tool-results/` 由助手复制，小回包从 `transcript` 按 `tool_use_id` 提取，保底 `agent_inline_serialized` 经 `schemas_minimal` 强校验，报错存 `error_text` 原文。",
        "3. 不读凭据、不存凭据、不输出凭据；`transcript` 提取只用助手按 `tool_use_id` 读取 `tool_result`，绝不翻凭据配置。",
        "4. 401/403 **绝不自动重试**（立即 `circuit_breaker` 停单）；入参校验错 0 重试停单；429/5xx/超时按 15s→45s 退避且累计 2 次 429 或 3 次 5xx/超时熔断；预算触顶停 `budget_cap`。",
        "5. 离线合成测试不等于实跑：回传必须给 `st_bundle_<run_id>.zip` 下载卡片、SHA-256、`stopped_reason` 与实际走通的 `capture_mode`，由本机 `verify-bundle` 验真。",
        "",
        "## 二、一步自举落盘并自检（纯文本粘贴通道）",
        "",
        f"把下方围栏内的 Python 脚本完整复制保存到 `/tmp/st_bootstrap_{run_id}.py`（不含任何凭据），然后执行：",
        "",
        "```bash",
        f"# Linux 云端：写入默认持久目录（推荐显式指定 <project_id> 或 --dir 到第 0 节默认目录）",
        f"python3 /tmp/st_bootstrap_{run_id}.py --dir \"{default_run_dir}\"",
        f"# 如已用环境变量或临时目录：python3 /tmp/st_bootstrap_{run_id}.py --dir <目标运行目录>",
        "```",
        "",
        "脚本行为（全部纯标准库、零联网）：",
        f"- 在目标目录写出 `st_cloud_helper.py`、`schemas_minimal.py`、`{wo_filename}`、`VERSION.json`、`RUNBOOK_PROMPT.md` 并逐文件复算 SHA-256；",
        "- 运行一次 `st_cloud_helper.py status` 自检助手与工单可正常加载（不预占 `next-task` 调用名额、不调 MCP），打印 `first_next_task_command` 作为启动入口。",
        "",
        "## 三、内嵌文件 SHA-256 清单",
        "",
        "| 文件 | 字节 | SHA-256 |",
        "|---|---:|---|",
        *sha_lines,
        "",
        "<!-- ST_BOOTSTRAP_PY_BEGIN -->",
        "```python",
        py_block.rstrip("\n"),
        "```",
        "<!-- ST_BOOTSTRAP_PY_END -->",
        "",
        "## 四、自举后的主循环命令（`RUN_DIR` 为第二步脚本输出的 `run_dir`）",
        "",
        "```bash",
        "RUN_DIR=\"<上一步输出的 run_dir>\"",
        f"WO=\"$RUN_DIR/{wo_filename}\"",
        "HELPER=\"$RUN_DIR/st_cloud_helper.py\"",
        "",
        "# 1) 取下一动作（返回 call_tool 才调 MCP；stop 去打包；capture_pending 先补 record）",
        "python3 \"$HELPER\" next-task --run-dir \"$RUN_DIR\" --work-order \"$WO\"",
        "",
        "# 2) 按 sleep_before_call_seconds 退避（若有）后，严格调用返回的那一个 tool(params) 一次，然后四选一 record：",
        "# ① 大回包 spillover：",
        "# python3 \"$HELPER\" record --run-dir \"$RUN_DIR\" --work-order \"$WO\" --spillover-file \"<tool-results 绝对路径>\"",
        "# ② transcript（不可读时自动降级 --inline-file 保底）：",
        "# python3 \"$HELPER\" record --run-dir \"$RUN_DIR\" --work-order \"$WO\" --tool-use-id \"<tool_use_id>\" --inline-file \"$RUN_DIR/_last_inline.json\"",
        "# ③ inline 强校验保底：",
        "# python3 \"$HELPER\" record --run-dir \"$RUN_DIR\" --work-order \"$WO\" --prefer inline --inline-file \"$RUN_DIR/_last_inline.json\"",
        "# ④ 工具报错原文：",
        "# python3 \"$HELPER\" record --run-dir \"$RUN_DIR\" --work-order \"$WO\" --error-text \"<原始报错文本>\" --status-code <HTTP码>",
        "",
        "# 3) next-task 返回 action=stop 后封包回传（产出 st_bundle_<run_id>.zip）：",
        "python3 \"$HELPER\" pack --run-dir \"$RUN_DIR\" --work-order \"$WO\"",
        "```",
        "",
        "## 五、本工单任务清单（仅预览；执行顺序与步进以 `next-task` 为准）",
        "",
        "| task_key | tool | mode | params |",
        "|---|---|---|---|",
        *task_lines,
        "",
    ]
    return "\n".join(md_lines)


def export_bootstrap_package(
    work_order: dict[str, Any],
    out_dir: str | Path,
    *,
    project_id: str | None = None,
    cloud_runner_dir: str | Path | None = None,
    include_runner_zip: bool = True,
    persistent_root: str = B3_BOOTSTRAP_PERSISTENT_ROOT,
) -> dict[str, Any]:
    """导出 `work_order_<run_id>.json`、`bootstrap_<run_id>.md` 与 `cloud_runner_v<ver>.zip`（全程离线、零网络）。

    复用本模块两级预算/白名单守卫校验工单，不改动任何 B2 规划结果。
    """
    import hashlib

    if not isinstance(work_order, dict):
        raise ValueError("work_order must be a dict")
    for req in ("batch_id", "run_id", "stage", "budget_cap_calls", "policy", "tasks"):
        if req not in work_order:
            raise ValueError(f"work_order missing required field: {req}")
    if work_order["stage"] not in STAGES:
        raise ValueError(f"invalid work_order stage: {work_order['stage']!r}")

    allowed_tools = list((work_order.get("policy") or {}).get("allowed_tools") or C.CORE_ALLOWED_TOOLS)
    # 用 B2 白名单守卫复核 allowed_tools 与每个任务工具
    ceiling = set(C.CORE_ALLOWED_TOOLS) | {C.TOP_APPS_TOOL}
    for t in allowed_tools:
        validate_tool_for_plan(t, ceiling)
    for task in work_order["tasks"]:
        if "custom_fields" in (task.get("params") or {}):
            raise ValueError(f"task {task.get('task_key')} contains forbidden custom_fields")
        validate_tool_for_plan(task.get("tool"), allowed_tools)

    auth_ref = work_order.get("authorization_ref")
    cap = work_order.get("budget_cap_calls")
    if isinstance(cap, bool) or not isinstance(cap, int) or cap < 1 or cap > MAX_BUDGET_CAP_CALLS:
        raise BudgetCapExceededError(f"budget_cap_calls must be within 1..{MAX_BUDGET_CAP_CALLS}, got {cap!r}")
    if not isinstance(auth_ref, str) or not auth_ref.strip():
        raise AuthorizationRequiredError("authorization_ref must be non-empty for export-bootstrap")
    if work_order.get("authorized_call_cap") is not None:
        validate_order_budget(
            authorization_ref=auth_ref,
            authorized_call_cap=work_order.get("authorized_call_cap"),
            budget_cap_calls=cap,
            spent_calls=int(work_order.get("spent_calls_at_plan") or 0),
        )

    vinfo = load_cloud_runner_version(cloud_runner_dir)
    out = Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)
    run_id = str(work_order["run_id"])

    wo_filename = f"work_order_{run_id}.json"
    wo_path = out / wo_filename
    wo_path.write_text(json.dumps(work_order, ensure_ascii=False, indent=2, sort_keys=True) + "\n", encoding="utf-8", newline="\n")

    md_text = render_bootstrap_markdown(
        work_order,
        version_info=vinfo,
        project_id=project_id,
        persistent_root=persistent_root,
        cloud_runner_dir=cloud_runner_dir,
    )
    md_path = out / f"bootstrap_{run_id}.md"
    md_path.write_text(md_text, encoding="utf-8", newline="\n")

    zip_info = None
    if include_runner_zip:
        zip_info = build_cloud_runner_zip(
            out / f"cloud_runner_v{vinfo['version']}.zip",
            cloud_runner_dir=cloud_runner_dir,
        )

    wo_bytes = wo_path.read_bytes()
    md_bytes = md_path.read_bytes()
    return {
        "ok": True,
        "batch_id": str(work_order["batch_id"]),
        "run_id": run_id,
        "stage": str(work_order["stage"]),
        "pipeline_version": work_order.get("pipeline_version"),
        "runner_version": vinfo.get("runner_version"),
        "version_file_pipeline_version": vinfo.get("pipeline_version"),
        "cloud_runner_version": vinfo.get("version"),
        "bootstrap_path": str(md_path.resolve()),
        "bootstrap_bytes": len(md_bytes),
        "bootstrap_sha256": hashlib.sha256(md_bytes).hexdigest(),
        "work_order_path": str(wo_path.resolve()),
        "work_order_bytes": len(wo_bytes),
        "work_order_sha256": hashlib.sha256(wo_bytes).hexdigest(),
        "runner_zip": zip_info,
        "default_persistent_dir": f"{persistent_root.rstrip('/')}/{project_id or '<project_id>'}/st_runs/{run_id}",
    }
