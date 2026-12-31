"""st_rvd：ST 首期离线数据底座（B1：DDL、验包、解析、幂等入库与 rebuild-db）。

基线：ST-OFFLINE-v1.0-20261229（签认生效版 SHA-256 前 16 位 3ae3844e494c8df5）。
"""

from __future__ import annotations

from . import constants, schema_sql, parsers, verifier, ingest
from .constants import BASELINE_ID, PIPELINE_VERSION
from .schema_sql import TABLE_NAMES, TABLE_PRIMARY_KEYS, create_schema
from .verifier import VerifyResult, verify_bundle, validate_inline_payload
from .ingest import (
    RunConflictError,
    rebuild_db,
    verify_and_ingest,
    upsert_p1_candidates,
    ingest_candidates_csv,
    init_db,
    dump_all_tables,
)

__version__ = "1.0.0b1"

__all__ = [
    "BASELINE_ID",
    "PIPELINE_VERSION",
    "constants",
    "schema_sql",
    "parsers",
    "verifier",
    "ingest",
    "TABLE_NAMES",
    "TABLE_PRIMARY_KEYS",
    "create_schema",
    "VerifyResult",
    "verify_bundle",
    "validate_inline_payload",
    "RunConflictError",
    "rebuild_db",
    "verify_and_ingest",
    "upsert_p1_candidates",
    "ingest_candidates_csv",
    "init_db",
    "dump_all_tables",
    "__version__",
]
