"""ST 首期 B1 十张核心表的独立 SQLite DDL（对齐签认稿 §6.6.1 与文末补记 1）。"""

from __future__ import annotations

import sqlite3

from . import constants as C


def _in_check(col: str, values: tuple[str, ...], nullable: bool = True) -> str:
    quoted = ", ".join(f"'{v}'" for v in values)
    expr = f"{col} IN ({quoted})"
    if nullable:
        expr = f"{col} IS NULL OR {expr}"
    return f"CHECK ({expr})"


def _bool_check(col: str, nullable: bool = True) -> str:
    expr = f"{col} IN (0, 1)"
    if nullable:
        expr = f"{col} IS NULL OR {expr}"
    return f"CHECK ({expr})"


TABLE_PRIMARY_KEYS: dict[str, tuple[str, ...]] = {
    "st_batches": ("batch_id",),
    "st_publisher_coverage": ("batch_id", "seed_key"),
    "st_unified_apps": ("batch_id", "unified_app_id"),
    "st_publisher_app_observations": ("batch_id", "queried_publisher_id", "unified_app_id"),
    "st_sub_apps": ("batch_id", "unified_app_id", "os", "sub_app_id"),
    "st_p1_candidates": ("batch_id", "unified_app_id"),
    "st_store_pages": ("batch_id", "page_id"),
    "st_store_media_assets": (
        "batch_id",
        "page_id",
        "asset_type",
        "device_group",
        "dedup_order",
    ),
    "st_app_metrics": ("batch_id", "unified_app_id", "window_type", "metric_name"),
    "st_call_audit": ("batch_id", "run_id", "call_seq"),
}

TABLE_NAMES: tuple[str, ...] = tuple(TABLE_PRIMARY_KEYS.keys())

DDL_STATEMENTS: tuple[str, ...] = (
    f"""
    CREATE TABLE IF NOT EXISTS st_batches (
        batch_id TEXT PRIMARY KEY,
        created_at_utc TEXT NOT NULL,
        cutoff_date TEXT NOT NULL DEFAULT '{C.CUTOFF_DATE}',
        cum_start_date TEXT NOT NULL DEFAULT '{C.CUM_START_DATE}',
        recent_start_date TEXT NOT NULL DEFAULT '{C.RECENT_START_DATE}',
        recent_enabled INTEGER NOT NULL DEFAULT 1 {_bool_check('recent_enabled', nullable=False)},
        skip_p2_for_post_cutoff INTEGER NOT NULL DEFAULT 0 {_bool_check('skip_p2_for_post_cutoff', nullable=False)},
        pipeline_version TEXT,
        authorization_ref TEXT,
        authorized_call_cap INTEGER,
        notes TEXT
    )
    """,
    f"""
    CREATE TABLE IF NOT EXISTS st_publisher_coverage (
        batch_id TEXT NOT NULL,
        seed_key TEXT NOT NULL,
        seed_name TEXT,
        selection_basis TEXT,
        anchor_app_name TEXT,
        anchor_unified_app_id TEXT,
        queried_publisher_id TEXT,
        queried_publisher_name TEXT,
        source TEXT DEFAULT '{C.PUB_APPS_SOURCE}',
        scope_policy TEXT {_in_check('scope_policy', C.SCOPE_POLICIES)},
        allow_large_full_enum INTEGER {_bool_check('allow_large_full_enum')},
        coverage_status TEXT NOT NULL {_in_check('coverage_status', C.COVERAGE_STATUSES, nullable=False)},
        observed_at_utc TEXT,
        meta_count INTEGER,
        rows_fetched INTEGER,
        unique_apps_fetched INTEGER,
        pages_fetched INTEGER,
        non_primary_publisher_rows INTEGER,
        pagination_drift_flag INTEGER {_bool_check('pagination_drift_flag')},
        source_call_id TEXT,
        coverage_note TEXT,
        PRIMARY KEY (batch_id, seed_key)
    )
    """,
    f"""
    CREATE TABLE IF NOT EXISTS st_unified_apps (
        batch_id TEXT NOT NULL,
        unified_app_id TEXT NOT NULL,
        app_name TEXT,
        humanized_name TEXT,
        primary_row_publisher_id TEXT,
        primary_row_publisher_name TEXT,
        primary_queried_publisher_id TEXT,
        primary_observation_is_native INTEGER {_bool_check('primary_observation_is_native')},
        os_primary TEXT,
        unified_active INTEGER {_bool_check('unified_active')},
        unified_canonical_country TEXT,
        unified_valid_countries_json TEXT,
        unified_release_date_raw TEXT,
        unified_release_date TEXT,
        unified_updated_date_raw TEXT,
        unified_updated_date TEXT,
        earliest_known_release_date TEXT,
        window_eligibility TEXT {_in_check('window_eligibility', C.WINDOW_ELIGIBILITY_VALUES)},
        pre_cutoff_activity_flag INTEGER NOT NULL DEFAULT 0 {_bool_check('pre_cutoff_activity_flag', nullable=False)},
        icon_url_enum TEXT,
        sub_app_count_ios INTEGER,
        sub_app_count_android INTEGER,
        hit_publisher_count INTEGER,
        hint_name_has_merge INTEGER {_bool_check('hint_name_has_merge')},
        hint_keyword_hits TEXT,
        hint_in_seed_top30 INTEGER {_bool_check('hint_in_seed_top30')},
        hint_duplicate_name_in_batch INTEGER {_bool_check('hint_duplicate_name_in_batch')},
        first_observed_at_utc TEXT,
        last_observed_at_utc TEXT,
        source_call_id TEXT,
        PRIMARY KEY (batch_id, unified_app_id)
    )
    """,
    f"""
    CREATE TABLE IF NOT EXISTS st_publisher_app_observations (
        batch_id TEXT NOT NULL,
        queried_publisher_id TEXT NOT NULL,
        unified_app_id TEXT NOT NULL,
        seed_key TEXT,
        rank_in_query INTEGER,
        sort_by TEXT,
        row_publisher_id TEXT,
        row_publisher_name TEXT,
        row_publisher_ids_json TEXT,
        is_cross_publisher_row INTEGER {_bool_check('is_cross_publisher_row')},
        row_active INTEGER {_bool_check('row_active')},
        row_canonical_country TEXT,
        row_valid_countries_json TEXT,
        row_release_date TEXT,
        row_updated_date TEXT,
        enum_30d_downloads NUMERIC,
        enum_30d_revenue NUMERIC,
        enum_30d_note TEXT DEFAULT '{C.ENUM_30D_NOTE}',
        observed_at_utc TEXT,
        source_call_id TEXT,
        PRIMARY KEY (batch_id, queried_publisher_id, unified_app_id)
    )
    """,
    f"""
    CREATE TABLE IF NOT EXISTS st_sub_apps (
        batch_id TEXT NOT NULL,
        unified_app_id TEXT NOT NULL,
        os TEXT NOT NULL,
        sub_app_id TEXT NOT NULL,
        sub_app_name TEXT,
        sub_humanized_name TEXT,
        sub_publisher_id TEXT,
        sub_publisher_name TEXT,
        sub_active INTEGER {_bool_check('sub_active')},
        sub_canonical_country TEXT,
        sub_valid_countries_json TEXT,
        sub_valid_country_count INTEGER,
        sub_release_date_raw TEXT,
        sub_release_date TEXT,
        sub_updated_date_raw TEXT,
        sub_updated_date TEXT,
        sub_enum_30d_downloads NUMERIC,
        sub_enum_30d_dl_status TEXT {_in_check('sub_enum_30d_dl_status', C.SUB_ENUM_STATUS_VALUES)},
        sub_enum_30d_revenue NUMERIC,
        sub_enum_30d_rev_status TEXT {_in_check('sub_enum_30d_rev_status', C.SUB_ENUM_STATUS_VALUES)},
        source_is_native_publisher INTEGER {_bool_check('source_is_native_publisher')},
        is_selected_rep_primary INTEGER NOT NULL DEFAULT 0 {_bool_check('is_selected_rep_primary', nullable=False)},
        rep_selection_reason TEXT,
        source_queried_publisher_id TEXT,
        observed_at_utc TEXT,
        source_call_id TEXT,
        PRIMARY KEY (batch_id, unified_app_id, os, sub_app_id)
    )
    """,
    f"""
    CREATE TABLE IF NOT EXISTS st_p1_candidates (
        batch_id TEXT NOT NULL,
        unified_app_id TEXT NOT NULL,
        candidate_source TEXT {_in_check('candidate_source', C.CANDIDATE_SOURCES)},
        selection_tier TEXT NOT NULL DEFAULT 'must_p1' {_in_check('selection_tier', C.SELECTION_TIERS, nullable=False)},
        preferred_sub_app_id TEXT,
        preferred_country TEXT,
        ads02_note TEXT,
        approved_at_utc TEXT,
        planned_rep_sub_app_id TEXT,
        planned_rep_os TEXT,
        planned_rep_sub_canonical_country TEXT,
        planned_country TEXT,
        PRIMARY KEY (batch_id, unified_app_id)
    )
    """,
    f"""
    CREATE TABLE IF NOT EXISTS st_store_pages (
        batch_id TEXT NOT NULL,
        page_id TEXT NOT NULL,
        unified_app_id TEXT,
        sub_app_id TEXT,
        os TEXT,
        is_primary_rep INTEGER NOT NULL DEFAULT 1 {_bool_check('is_primary_rep', nullable=False)},
        requested_country TEXT,
        store_hit_status TEXT NOT NULL {_in_check('store_hit_status', C.STORE_HIT_STATUSES, nullable=False)},
        confirmed_country TEXT,
        observed_at_utc TEXT,
        store_name TEXT,
        sub_publisher_id TEXT,
        sub_publisher_name TEXT,
        sub_publisher_country TEXT,
        full_description TEXT,
        ios_subtitle TEXT,
        ios_promo_text TEXT,
        android_short_description TEXT,
        icon_url TEXT,
        icon_has_pcsb INTEGER {_bool_check('icon_has_pcsb')},
        feature_graphic_url TEXT,
        feature_graphic_has_pcsb INTEGER {_bool_check('feature_graphic_has_pcsb')},
        app_view_url_relative TEXT,
        derived_store_url TEXT,
        derived_url_note TEXT,
        categories_json TEXT,
        game_intel_status TEXT {_in_check('game_intel_status', C.GAME_INTEL_STATUSES)},
        gi_category TEXT,
        gi_genre TEXT,
        gi_sub_genre TEXT,
        gi_theme TEXT,
        gi_setting TEXT,
        gi_art_style TEXT,
        gi_product_model TEXT,
        gi_camera_pov TEXT,
        game_intel_raw_json TEXT,
        active INTEGER {_bool_check('active')},
        release_status TEXT,
        release_date_ms_raw INTEGER,
        release_date_iso TEXT,
        worldwide_release_date_ms_raw INTEGER,
        worldwide_release_date_iso TEXT,
        country_release_date_ms_raw INTEGER,
        country_release_date_iso TEXT,
        recent_release_date_ms_raw INTEGER,
        recent_release_date_iso TEXT,
        store_removal_date_ms_raw INTEGER,
        store_removal_date_iso TEXT,
        current_version TEXT,
        valid_countries_json TEXT,
        available_countries_json TEXT,
        top_countries_json TEXT,
        first_released_in_json TEXT,
        sub_last_month_dl_raw NUMERIC,
        sub_last_month_dl_humanized TEXT,
        sub_last_month_dl_status TEXT {_in_check('sub_last_month_dl_status', C.VALUE_STATUSES)},
        sub_last_month_rev_cent_raw NUMERIC,
        sub_last_month_rev_humanized TEXT,
        sub_last_month_rev_status TEXT {_in_check('sub_last_month_rev_status', C.VALUE_STATUSES)},
        source_call_id TEXT,
        PRIMARY KEY (batch_id, page_id)
    )
    """,
    f"""
    CREATE TABLE IF NOT EXISTS st_store_media_assets (
        batch_id TEXT NOT NULL,
        page_id TEXT NOT NULL,
        asset_type TEXT NOT NULL {_in_check('asset_type', C.ASSET_TYPES, nullable=False)},
        device_group TEXT NOT NULL,
        dedup_order INTEGER NOT NULL,
        unified_app_id TEXT,
        sub_app_id TEXT,
        url TEXT,
        first_raw_index INTEGER,
        raw_occurrence_count INTEGER,
        has_pcsb_signature INTEGER {_bool_check('has_pcsb_signature')},
        observed_at_utc TEXT,
        source_call_id TEXT,
        PRIMARY KEY (batch_id, page_id, asset_type, device_group, dedup_order)
    )
    """,
    f"""
    CREATE TABLE IF NOT EXISTS st_app_metrics (
        batch_id TEXT NOT NULL,
        unified_app_id TEXT NOT NULL,
        window_type TEXT NOT NULL {_in_check('window_type', C.WINDOW_TYPES, nullable=False)},
        metric_name TEXT NOT NULL {_in_check('metric_name', C.METRIC_NAMES, nullable=False)},
        metric_source TEXT NOT NULL DEFAULT '{C.METRIC_SOURCE}',
        os_scope TEXT NOT NULL DEFAULT 'unified',
        region_scope TEXT NOT NULL DEFAULT 'WW',
        start_date TEXT NOT NULL,
        end_date TEXT NOT NULL,
        is_requested INTEGER NOT NULL DEFAULT 1 {_bool_check('is_requested', nullable=False)},
        currency TEXT,
        raw_value NUMERIC,
        value_status TEXT NOT NULL {_in_check('value_status', C.VALUE_STATUSES, nullable=False)},
        not_requested_reason TEXT {_in_check('not_requested_reason', C.NOT_REQUESTED_REASONS)},
        revenue_scope_note TEXT DEFAULT '{C.REVENUE_SCOPE_NOTE}',
        observed_at_utc TEXT,
        source_call_id TEXT,
        CHECK (value_status <> 'not_requested' OR not_requested_reason IS NOT NULL),
        PRIMARY KEY (batch_id, unified_app_id, window_type, metric_name)
    )
    """,
    f"""
    CREATE TABLE IF NOT EXISTS st_call_audit (
        batch_id TEXT NOT NULL,
        call_seq INTEGER NOT NULL,
        run_id TEXT NOT NULL,
        task_key TEXT,
        attempt INTEGER,
        tool_name TEXT,
        params_json TEXT,
        started_at_utc TEXT,
        finished_at_utc TEXT,
        elapsed_ms NUMERIC,
        outcome TEXT {_in_check('outcome', ('ok', 'error'))},
        error_class TEXT,
        error_message TEXT,
        raw_relpath TEXT,
        raw_bytes INTEGER,
        raw_sha256 TEXT,
        capture_mode TEXT,
        summary_counts TEXT,
        bundle_sha256 TEXT,
        ingested_at_utc TEXT,
        PRIMARY KEY (batch_id, run_id, call_seq)
    )
    """,
)


INDEX_STATEMENTS: tuple[str, ...] = (
    "CREATE INDEX IF NOT EXISTS idx_st_obs_app ON st_publisher_app_observations (batch_id, unified_app_id)",
    "CREATE INDEX IF NOT EXISTS idx_st_sub_app_unified ON st_sub_apps (batch_id, unified_app_id)",
    "CREATE INDEX IF NOT EXISTS idx_st_pages_app ON st_store_pages (batch_id, unified_app_id)",
    "CREATE INDEX IF NOT EXISTS idx_st_media_page ON st_store_media_assets (batch_id, page_id)",
    "CREATE INDEX IF NOT EXISTS idx_st_metrics_app ON st_app_metrics (batch_id, unified_app_id)",
    "CREATE INDEX IF NOT EXISTS idx_st_audit_run ON st_call_audit (run_id)",
)


def create_schema(conn: sqlite3.Connection) -> None:
    """在给定连接上幂等创建 10 张表与索引（不触碰任何其他表）。"""
    for stmt in DDL_STATEMENTS:
        conn.execute(stmt)
    for stmt in INDEX_STATEMENTS:
        conn.execute(stmt)
    conn.execute("PRAGMA user_version = 1")
    conn.commit()


def table_columns(conn: sqlite3.Connection, table: str) -> tuple[str, ...]:
    return tuple(row[1] for row in conn.execute(f'PRAGMA table_info("{table}")').fetchall())
