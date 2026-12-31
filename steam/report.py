"""Deterministic local benchmark metrics. Every denominator can be audited in the archive."""
from __future__ import annotations

import json
import math
import random
from datetime import date
import re
from collections import Counter, defaultdict

from . import PROTOCOL, PROTOCOL_AUTH, ledger as L
from . import model as M
from . import package as B
from . import protocol as P

STAGES = ("catalog", "review", "detail", "html")
# Legacy S1-local archives predate the budget columns in ``control``. They always ran
# with a 2000-call ceiling and a 3600 s window. Batch (v2) bundles read both numbers
# from ``bundle.control`` instead.
LEGACY_MAX_CALLS = 2000


def budget(bundle):
    """Return ``(max_calls, window_seconds)`` from the bundle, never a global constant."""
    c = bundle.control
    keys = c.keys()
    max_calls = c["max_calls"] if "max_calls" in keys and c["max_calls"] is not None \
        else LEGACY_MAX_CALLS
    window = c["window_s"] if "window_s" in keys and c["window_s"] is not None \
        else c["deadline"] - c["started"]
    return max_calls, window


def pct(values, q):
    if not values:
        return None
    return sorted(values)[max(0, math.ceil(q * len(values)) - 1)]


def rpm(n, seconds):
    return n * 60 / seconds if seconds > 0 else None


def stage_stats(rows, duration):
    good = [r for r in rows if not r["error"]]
    bad = [r for r in rows if r["error"]]
    elapsed = [r["finished"] - r["started"] for r in rows]
    span = rows[-1]["finished"] - rows[0]["started"] if rows else 0
    service = sum(max(r["gap"], t) for r, t in zip(rows, elapsed))
    final = {r["job"]: r for r in rows}
    return dict(attempts=len(rows), valid=len(good), failed_attempts=len(bad),
                retries=sum(r["try_no"] == 2 for r in rows),
                recovered=sum(r["try_no"] == 2 for r in good),
                unresolved=sum(bool(r["error"]) for r in final.values()),
                rate_limited=sum(r["http"] == 429 for r in rows),
                denied=sum(r["http"] in (401, 403) for r in rows),
                errors=dict(Counter(r["error"] for r in bad)), span_seconds=span,
                valid_per_min=rpm(len(good), span), per_batch_min=rpm(len(good), duration),
                serial_equivalent_seconds=service,
                serial_equivalent_rpm=rpm(len(good), service),
                p50_seconds=pct(elapsed, .50), p95_seconds=pct(elapsed, .95),
                stored_bytes=sum(r["bytes"] or 0 for r in rows),
                body_bytes_observed=sum(r["wire_bytes"] or 0 for r in rows))


def draw_summary(bundle):
    apps = {}
    controls = {}
    for sample in bundle.samples:
        appid = sample["appid"]
        cohort = sample["cohort"]
        if cohort == "random":
            apps[appid] = {}
        else:
            controls[cohort, appid] = {}
    for j in bundle.jobs:
        if j["stage"] == "catalog":
            continue
        group = (apps[j["appid"]] if j["cohort"] == "random"
                 else controls[j["cohort"], j["appid"]])
        if j["state"] == "ok":
            value = json.loads(j["result"])
            if j["stage"] == "review":
                group[j["arg"]] = value["total_reviews"]
            if j["stage"] == "detail":
                group["type_gate"] = value["gate"]
            if j["stage"] == "html":
                group["tag_count"] = value["tags"]
        else:
            group[f"{j['stage']}_{j['arg']}_state"] = j["state"]
    for item in [*apps.values(), *controls.values()]:
        item["route"] = P.admission(*(item.get(k) for k in P.LANGS))
    for r in bundle.attempts:
        if r["cohort"].startswith("anchor") and r["stage"] == "html" and not r["error"]:
            html = bundle.body(r)
            match = re.search(rb'itemprop="reviewCount"\s+content="([\d,]+)"', html)
            item = controls[r["cohort"], r["appid"]]
            item["html_seq"] = r["seq"]
            item["page_review_count"] = int(match[1].replace(b",", b"")) if match else None
            item["tags"] = P.store_tags(html, r["appid"])
    valid = [a for a in apps.values() if "all" in a]
    candidates = [a for a in valid if a["all"] >= 100]
    passed = [a for a in candidates if a["route"] in P.LANGS]
    eligible = [a for a in passed if a.get("type_gate") == "eligible"]
    summary = dict(planned=len(apps), valid_all=len(valid),
                   true_zero=sum(a["all"] == 0 for a in valid),
                   below100=sum(a["all"] < 100 for a in valid),
                   candidates=len(candidates), band=sum(a["all"] < 200 for a in candidates),
                   route_counts=dict(Counter(a["route"] for a in apps.values())),
                   passing=len(passed), gate_counts=dict(Counter(
                       a.get("type_gate", "unknown") for a in passed)), admitted=len(eligible),
                   candidate_triples=sum(all(k in a for k in P.LANGS) for a in candidates),
                   admitted_triples=sum(all(k in a for k in P.LANGS) for a in eligible),
                   admitted_html=sum("tag_count" in a for a in eligible),
                   language_rescues=[dict(appid=appid, **a) for appid, a in apps.items()
                                     if a["route"] in ("english", "schinese")])
    anchors = [dict(cohort=k[0], appid=k[1], **value) for k, value in controls.items()]
    return apps, summary, anchors


def completeness(bundle):
    obs = M.observations(bundle)
    latest = {}
    by_field = Counter()
    complete = 0
    field_totals = defaultdict(int)
    successful_html = 0
    counts = []
    for event in obs:
        reads = {(s.stage, s.arg): s for s in event.readings if not s.failure}
        detail = reads.get(("detail", "english"))
        if detail and P.type_gate(detail.value, date.fromisoformat(detail.at[:10])) == "eligible":
            latest[event.appid] = (detail.value, reads)
    for d, reads in latest.values():
        fields = [k for k in M.FIELDS if M.plain(d.get(k, ""))]
        by_field.update(fields)
        complete += int(len(fields) == 3)
        for key in ("developers", "publishers", "genres", "categories", "name", "release_date"):
            field_totals[key] += int(bool(d.get(key)))
        field_totals["required_age"] += int(d.get("required_age") is not None)
        field_totals["triple_counts"] += int(all(("review", k) in reads for k in P.LANGS))
        if ("html", "english") in reads:
            successful_html += 1
            counts.append(len(reads["html", "english"].value))
    return dict(admitted_unique=len(latest), all_three_texts=complete,
                text_fields={k: by_field[k] for k in M.FIELDS},
                metadata=dict(field_totals), html_success=successful_html,
                visible_tags=sum(counts), min_tags=min(counts, default=None),
                max_tags=max(counts, default=None))


def pause_overlaps(workers, start, end):
    return sum(max(0., min(end, b["started"]) - max(start, a["ended"]))
               for a, b in zip(workers, workers[1:]) if a["ended"] is not None)


def _bootstrap(groups, n, size, base, factor, seed, rounds=4000):
    """Resample whole AppIDs. Keep all language, store and retry costs together."""
    rng = random.Random(seed)
    estimates, count_draws, calls = [], [], []
    weights = [tuple(g) for g in groups]
    for _ in range(rounds):
        rows = rng.choices(weights, k=n)
        service = sum(x[0] for x in rows)
        estimates.append((base + service * factor * size / n) / 3600)
        count_draws.append(sum(x[1] for x in rows) * size / n)
        calls.append(sum(x[2] for x in rows) * size / n)
    return dict(seed=seed, rounds=rounds,
                hours_95=[pct(estimates, .025), pct(estimates, .975)],
                admitted_95=[pct(count_draws, .025), pct(count_draws, .975)],
                calls_excluding_catalog_95=[pct(calls, .025), pct(calls, .975)])


def estimate(bundle, apps, sample):
    """Project one initial pass, never an update cadence or guaranteed completion date."""
    rows = [r for r in bundle.attempts if r["cohort"] == "random"]
    catalog = [r for r in bundle.attempts if r["stage"] == "catalog"]
    if not rows or not catalog or catalog[-1]["arg"] != "tail" or catalog[-1]["error"]:
        return {"available": False, "reason": "Incomplete frame or no sampled observations"}
    unfinished = {j["appid"] for j in bundle.jobs if j["cohort"] == "random"
                  and j["state"] not in ("ok", "failed")}
    prefix = {}
    for appid, a in apps.items():
        if appid in unfinished:
            break
        prefix[appid] = a
    if not prefix:
        return {"available": False, "reason": "No completed random prefix"}
    apps = prefix
    rows = [r for r in rows if r["appid"] in apps]
    size = len(bundle.catalog)
    n = len(apps)
    observed_candidates = sum(a.get("all", -1) >= 100 for a in apps.values())
    observed_passing = sum(a["route"] in P.LANGS for a in apps.values())
    observed_eligible = sum(a.get("type_gate") == "eligible" for a in apps.values())
    scale = size / n
    start, end = rows[0]["started"], rows[-1]["finished"]
    paused = pause_overlaps(bundle.workers, start, end)
    elapsed = end - start - paused
    cost = defaultdict(float)
    total_by_id = Counter()
    duration_by_stage = Counter()
    safe_serial = 0.
    for r in rows:
        t = r["finished"] - r["started"]
        service = max(t, r["gap"])
        cost[r["appid"]] += service
        total_by_id[r["appid"]] += 1
        duration_by_stage[r["stage"]] += service
        safe_serial += max(t, 3.0 if r["stage"] == "review" else 5.)
    factor = elapsed / sum(cost.values())
    catalog_span = catalog[-1]["finished"] - catalog[0]["started"]
    projected_attempts = {k: sum(r["stage"] == k for r in rows) * scale
                          for k in ("review", "detail", "html")}
    projected_attempts["catalog"] = len(catalog)
    planned = {k: len({r["job"] for r in rows if r["stage"] == k}) * scale
               for k in ("review", "detail", "html")}
    planned["catalog"] = len(catalog)
    bootstrap = _bootstrap([
        (cost[appid], int(a.get("type_gate") == "eligible"), total_by_id[appid])
        for appid, a in apps.items()], n, size, catalog_span, factor,
        bundle.manifest["seed"])
    planned_random = bundle.manifest.get("planned_random")
    return dict(available=True, directory=size, n=n, sample_seconds=end-start,
                full_draw=n == sample["planned"] == planned_random,
                pause_seconds=paused, active_seconds=elapsed, catalog_seconds=catalog_span,
                expected_candidates=observed_candidates * scale,
                expected_passing=observed_passing * scale,
                expected_admitted=observed_eligible * scale,
                expected_logical=planned, expected_logical_total=sum(planned.values()),
                expected_attempts=projected_attempts, expected_attempts_total=sum(projected_attempts.values()),
                estimated_retries=sum(r["try_no"] == 2 for r in rows) * scale,
                pipeline_hours=(catalog_span + elapsed * scale)/3600,
                serial_service_hours={k: v * scale / 3600 for k, v in duration_by_stage.items()},
                serial_hours=(catalog_span + sum(duration_by_stage.values()) * scale) / 3600,
                slow_serial_hours=(catalog_span + safe_serial * scale)/3600,
                overlap_factor=factor, bootstrap=bootstrap,
                uncertainty_counts=dict(
                    routes_unknown=sum(a["route"] == "unknown" for a in apps.values()),
                    gates_unknown=sum(a["route"] in P.LANGS and "type_gate" not in a
                                      for a in apps.values())),
                estimated_evidence_body_bytes=sum(r["bytes"] or 0 for r in catalog) +
                    sum(r["bytes"] or 0 for r in rows) * scale)


def concurrency_metrics(bundle):
    """Concurrency and throughput block from exact attempt intervals ``[started, finished]``.

    Works for legacy (implicitly serial) bundles and for v2 1/2/4-way batch shards.
    ``overlap_count`` counts attempts that started while at least one other attempt was
    already in flight; ``error_ratios`` divide each error code count by all attempts;
    ``first_429_at`` and ``first_block_at`` are the completion instants of the earliest
    rate-limit / block response.
    """
    c = bundle.control
    rows = bundle.attempts
    keys = c.keys()
    proto = c["protocol"] if "protocol" in keys else PROTOCOL
    item_errs = L.item_errors_for(proto)
    configured = (c["concurrency"] if "concurrency" in keys and c["concurrency"] is not None
                  else 1)
    duration = c["stopped"] - c["started"]
    sweep = B.scan_overlap(rows)
    workers = bundle.workers
    raw_span = (max(r["finished"] for r in rows) - min(r["started"] for r in rows)
                if rows else 0.0)
    # F10.3: multi-worker pause intervals are not active throughput time. Subtract them
    # from batch/span windows exactly as estimate() does via pause_overlaps.
    pause_batch = pause_overlaps(workers, c["started"], c["stopped"]) if rows else 0.0
    pause_span = (pause_overlaps(workers, min(r["started"] for r in rows),
                                 max(r["finished"] for r in rows)) if rows else 0.0)
    span = max(0.0, raw_span - pause_span)
    duration = max(0.0, duration - pause_batch)
    good = [r for r in rows if not r["error"]]
    bad = [r for r in rows if r["error"]]
    count = len(rows)
    errors = Counter(r["error"] for r in bad)
    # F6: single-item anomalies are counted apart from transfer/service failures.
    item_errors = Counter(r["error"] for r in bad
                          if r["stage"] != "catalog" and r["error"] in item_errs)
    item_failed = sum(item_errors.values())
    lanes = {}
    for lane in ("catalog", "review", "store"):
        group = [r for r in rows if L.lane(r["stage"]) == lane]
        lane_good = [r for r in group if not r["error"]]
        lane_raw = (max(r["finished"] for r in group) - min(r["started"] for r in group)
                    if group else 0.0)
        lane_pause = (pause_overlaps(workers, min(r["started"] for r in group),
                                     max(r["finished"] for r in group)) if group else 0.0)
        lane_span = max(0.0, lane_raw - lane_pause)
        lane_sweep = B.scan_overlap(group)
        lanes[lane] = dict(
            attempts=len(group), valid=len(lane_good), failed=len(group) - len(lane_good),
            span_seconds=lane_span, valid_per_min=rpm(len(lane_good), lane_span),
            batch_valid_per_min=rpm(len(lane_good), duration),
            peak_concurrency=lane_sweep["peak"], overlap_count=lane_sweep["overlap_count"],
            stored_bytes=sum(r["bytes"] or 0 for r in group))
    rate_limited = [r for r in rows if r["http"] == 429]
    first_429 = min(rate_limited, key=lambda r: (r["finished"], r["seq"])) \
        if rate_limited else None
    blocked = [r for r in rows if L.is_block(proto, r["http"], r["error"])]
    first_block = min(blocked, key=lambda r: (r["finished"], r["seq"])) \
        if blocked else None
    service = sum(max(r["gap"], r["finished"] - r["started"]) for r in rows)
    error_counts = {str(k): v for k, v in sorted(errors.items(), key=lambda kv: str(kv[0]))}
    # D4: read-only gate summaries for the between-shard checks (B7 authorization 4.2).
    # Job-level residual system failures: a job still failed/wait whose last attempt did
    # not end in a single-item anomaly. A recovered/retried-ok job is not residual; an
    # unrecovered INTERRUPTED stop remains residual. New keys only; existing keys keep
    # their values and the legacy v1 metrics() output never embeds this block.
    jobs = bundle.jobs
    executed_jobs = sum(1 for j in jobs if j["state"] != "queued")
    last_attempt = {}
    for r in rows:
        previous = last_attempt.get(r["job"])
        if previous is None or (r["seq"], r["try_no"]) > (previous["seq"], previous["try_no"]):
            last_attempt[r["job"]] = r
    residual_system_jobs = 0
    for j in jobs:
        if j["state"] not in ("failed", "wait"):
            continue
        final = last_attempt.get(j["id"])
        final_error = None if final is None else final["error"]
        # D4 micro-fix: catalog-stage failures are system failures even when the error
        # code belongs to ITEM_ERRORS (e.g. a catalog HTTP_302).
        if final is None or final["stage"] == "catalog" or final_error not in item_errs:
            residual_system_jobs += 1
    html_attempts = sum(1 for r in rows if r["stage"] == "html")
    html_302 = sum(1 for r in rows if r["stage"] == "html" and r["error"] == "HTTP_302")
    store_attempts = lanes["store"]["attempts"]
    return dict(
        configured_concurrency=configured, peak_concurrency=sweep["peak"],
        overlap_count=sweep["overlap_count"], overlap_seconds=sweep["overlap_seconds"],
        active_seconds=sweep["active_seconds"], batch_seconds=duration,
        span_seconds=span, pause_seconds=pause_batch, attempts=count, valid=len(good),
        failed=len(bad),
        valid_per_min=rpm(len(good), span), batch_valid_per_min=rpm(len(good), duration),
        item_failed=item_failed, system_failed=len(bad) - item_failed,
        item_failure_ratio=item_failed / count if count else None,
        item_error_counts={str(k): v for k, v in sorted(item_errors.items(),
                                                        key=lambda kv: str(kv[0]))},
        serial_equivalent_seconds=service,
        serial_equivalent_valid_per_min=rpm(len(good), service),
        error_counts=error_counts,
        error_ratios={k: v / count for k, v in error_counts.items()} if count else {},
        failed_ratio=len(bad) / count if count else None,
        rate_limited=len(rate_limited),
        rate_limited_ratio=len(rate_limited) / count if count else 0.0,
        first_429_at=P.iso(first_429["finished"]) if first_429 else None,
        first_429_seq=first_429["seq"] if first_429 else None,
        first_block_at=P.iso(first_block["finished"]) if first_block else None,
        first_block_seq=first_block["seq"] if first_block else None,
        starts_after_block=(sum(1 for r in rows if r["started"] > first_block["finished"])
                            if first_block else 0),
        executed_jobs=executed_jobs,
        residual_system_jobs=residual_system_jobs,
        residual_system_ratio=(residual_system_jobs / executed_jobs
                               if executed_jobs else None),
        html_attempts=html_attempts,
        html_302=html_302,
        html_302_ratio=html_302 / html_attempts if html_attempts else None,
        store_item_failure_ratio=item_failed / store_attempts if store_attempts else None,
        non_302_item_failure_ratio=((item_failed - html_302) / store_attempts
                                    if store_attempts else None),
        lanes=lanes)


def metrics(bundle):
    c = bundle.control
    rows = bundle.attempts
    duration = c["stopped"] - c["started"]
    max_calls, window = budget(bundle)
    stats = {stage: stage_stats([r for r in rows if r["stage"] == stage], duration)
             for stage in STAGES}
    langs = {k: stage_stats([r for r in rows if r["stage"] == "review" and r["arg"] == k],
                             duration) for k in P.LANGS}
    tiers = []
    for lane in ("catalog", "review", "store"):
        in_lane = [r for r in rows if L.lane(r["stage"]) == lane]
        for gap in sorted({r["gap"] for r in in_lane}, reverse=True):
            group = [r for r in in_lane if r["gap"] == gap]
            tiers.append(dict(lane=lane, gap=gap, **stage_stats(group, duration)))
    pending = Counter(j["state"] for j in bundle.jobs)
    residual = [dict(cohort=j["cohort"], appid=j["appid"], stage=j["stage"], arg=j["arg"],
                     state=j["state"], attempts=[
                         {k: r[k] for k in ("seq", "error", "http", "try_no", "retry_after")}
                         for r in rows if r["job"] == j["id"]])
                for j in bundle.jobs if j["state"] in ("failed", "wait")]
    observed = [dict(seq=r["seq"], cursor=r["appid"], arg=r["arg"],
                     **json.loads(next(j["result"] for j in bundle.jobs if j["id"] == r["job"])))
                for r in rows if r["stage"] == "catalog" and r["error"] is None]
    apps, sample, anchors = draw_summary(bundle)
    resume = []
    for a, b in zip(bundle.workers, bundle.workers[1:]):
        i = b["start_used"]
        resume.append(dict(from_worker=a["id"], to_worker=b["id"], used=i,
                           previous_seq=rows[i-1]["seq"] if i else None,
                           next_seq=rows[i]["seq"] if i < len(rows) else None,
                           previous_outcome=a["outcome"], pause_seconds=(
                               b["started"] - a["ended"] if a["ended"] else None)))
    result = dict(batch=c["run"], archive_sha256=bundle.sha256, started=P.iso(c["started"]),
                stopped=P.iso(c["stopped"]), hard_stop=P.iso(c["deadline"]),
                elapsed_seconds=duration, remaining_at_stop_s=max(0, window - duration),
                used=len(rows), remaining=max_calls-len(rows), status=c["status"],
                planned_jobs=len(bundle.jobs), job_states=dict(pending),
                max_pending_before_dispatch=max(r["pending"] for r in rows),
                aggregate=stage_stats(rows, duration), stages=stats, languages=langs,
                tiers=tiers, directory_unique=len(bundle.catalog), directory_pages=observed,
                directory_repeats=sum(r["n"] for r in observed) - len(bundle.catalog),
                workers=bundle.workers, resume=resume, residual=residual,
                residual_ratio=len(residual) / len(bundle.jobs),
                over_one_percent=len(residual)*100 > len(bundle.jobs),
                sample=sample, anchors=anchors, completeness=completeness(bundle),
                projection=estimate(bundle, apps, sample))
    if bundle.manifest.get("format") == B.FORMAT_V2:
        result["concurrency"] = concurrency_metrics(bundle)
        if bundle.control["protocol"] == PROTOCOL_AUTH:
            result["auth_retry"] = auth_retry_metrics(bundle)
    return result


def auth_retry_metrics(bundle):
    """Read-only b0.2 breakdown (spec v2 5.4/6); never alters b0.1 metric keys.

    Rates use attempted items as denominator unless suffixed ``_planned``:
    ``recovery_rate_attempted`` = recovered / attempted_items (恢复成功率),
    ``site_error_rate_attempted`` = SITE_ERROR / attempted_items (地区不可用率),
    ``redirect_other_rate_attempted`` = REDIRECT_OTHER / attempted_items
    (其他跳转率). Stop-code distribution and retry counts are attempt-level;
    outcome counts (recovered/site_error/...) are final-per-item counts.
    """
    proto = bundle.control["protocol"] if "protocol" in bundle.control.keys() \
        else None
    P.require(proto == PROTOCOL_AUTH, "PROTOCOL")
    html_jobs = [j for j in bundle.jobs if j["stage"] == "html"]
    rows = [r for r in bundle.attempts if r["stage"] == "html"]
    planned_appids = {j["appid"] for j in html_jobs}
    last_by_appid = {}
    for r in sorted(rows, key=lambda x: x["seq"]):
        last_by_appid[r["appid"]] = r
    attempted_appids = set(last_by_appid)
    attempted_items = len(attempted_appids)
    planned_items = len(planned_appids)
    outcomes = Counter(r["error"] for r in last_by_appid.values())
    recovered = sum(1 for r in last_by_appid.values() if r["error"] is None)
    site_error = outcomes.get("SITE_ERROR", 0)
    redirect_other = outcomes.get("REDIRECT_OTHER", 0)
    http_404 = outcomes.get("HTTP_404", 0)
    attempts_n = len(rows)
    retries = sum(1 for r in rows if r["try_no"] == 2)
    retried_appids = {r["appid"] for r in rows if r["try_no"] == 2}
    recovered_on_retry = len({r["appid"] for r in rows
                              if r["try_no"] == 2 and r["error"] is None})
    error_counts = {str(k): v for k, v in sorted(Counter(
        r["error"] for r in rows if r["error"]).items(), key=lambda kv: str(kv[0]))}
    stop_code_counts = {code: error_counts.get(code, 0)
                        for code in L.AUTH_STOP_ERROR_CODES}
    first_block = next((r for r in rows
                        if L.is_block(PROTOCOL_AUTH, r["http"], r["error"])), None)
    redirect_classes = {"store_home": 0, "same_app_slug": 0, "other": 0}
    for d in (getattr(bundle, "auth_diag", None) or []):
        if d.get("error") == "REDIRECT_OTHER" and d.get("redirect_class") in redirect_classes:
            redirect_classes[d["redirect_class"]] += 1
    c = bundle.control
    return dict(
        protocol=PROTOCOL_AUTH, batch_outcome=c["status"],
        planned_items=planned_items, attempted_items=attempted_items,
        not_started_items=max(0, planned_items - attempted_items),
        recovered=recovered, site_error=site_error, redirect_other=redirect_other,
        http_404=http_404,
        residual_non_item_final=sum(
            1 for r in last_by_appid.values()
            if r["error"] is not None and r["error"] not in L.AUTH_ITEM_ERRORS),
        attempts=attempts_n, retries=retries, retried_items=len(retried_appids),
        recovered_on_retry=recovered_on_retry,
        recovery_rate_attempted=(recovered / attempted_items if attempted_items else None),
        recovery_rate_planned=(recovered / planned_items if planned_items else None),
        site_error_rate_attempted=(site_error / attempted_items if attempted_items else None),
        redirect_other_rate_attempted=(redirect_other / attempted_items
                                       if attempted_items else None),
        stop_code_counts=stop_code_counts,
        first_stop_error=first_block["error"] if first_block else None,
        redirect_other_classes=redirect_classes,
        error_counts=error_counts,
    )
