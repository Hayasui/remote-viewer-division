"""ST 首期 B1 本机验包器（fail-closed）。

安全解压检查、manifest 字节与 SHA-256 全匹配、calls_ledger call_seq 连续唯一对应 raw/、
工具白名单、50 键与 inline 强校验（拒收字符串化 null / 缺顶层键 / 回显不符）、凭据特征扫描。
任一失败：整包移入 quarantine/，绝不写入 SQLite 或 raw_archive/。

命令行：
    python -m st_rvd.verifier verify-bundle <zip> [--quarantine-dir DIR] [--work-order FILE]
    python -m st_rvd.verifier verify-bundle <zip> --db DB --raw-archive-dir DIR --quarantine-dir DIR
"""

from __future__ import annotations

import io
import json
import re
import shutil
import stat
import sys
import zipfile
from dataclasses import dataclass, field
from pathlib import Path, PurePosixPath
from typing import Any

from . import constants as C
from .parsers import classify_error, error_text_to_str


@dataclass
class VerifyResult:
    ok: bool
    reasons: list[str] = field(default_factory=list)
    bundle_sha256: str = ""
    manifest: dict[str, Any] | None = None
    ledger: list[dict[str, Any]] = field(default_factory=list)
    zip_path: str = ""
    quarantine_path: str | None = None
    extracted_dir: str | None = None

    def __bool__(self) -> bool:
        return self.ok


def sha256_bytes(data: bytes) -> str:
    import hashlib

    return hashlib.sha256(data).hexdigest()


def sha256_file(path: str | Path) -> str:
    import hashlib

    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def _is_safe_relpath(name: str) -> tuple[bool, str]:
    if not name or not isinstance(name, str):
        return False, "empty filename"
    if "\x00" in name:
        return False, "NUL byte in filename"
    if name.startswith("/") or name.startswith("\\"):
        return False, "leading slash/backslash"
    if "\\" in name:
        return False, "backslash in path"
    if ":" in name:
        return False, "colon/drive-letter in path"
    parts = name.split("/")
    for i, part in enumerate(parts):
        if part == "..":
            return False, "dot-dot path traversal"
        if part == "" and not (i == len(parts) - 1 and name.endswith("/")):
            return False, "empty path segment"
    pp = PurePosixPath(name)
    if pp.is_absolute():
        return False, "absolute path"
    return True, ""


def _check_zip_infos(infos: list[zipfile.ZipInfo]) -> list[str]:
    errors: list[str] = []
    raw_names = [getattr(zi, "orig_filename", zi.filename) for zi in infos]
    if len(raw_names) != len(set(raw_names)) or len({zi.filename for zi in infos}) != len(infos):
        errors.append("duplicate zip member names")

    total_uncompressed = 0
    total_compressed = 0
    for zi in infos:
        # Python 3.15 ZipInfo 会把 filename 规范化为正斜杠并截断 NUL，安全审查必须查原始 orig_filename
        raw_name = getattr(zi, "orig_filename", zi.filename)
        name = zi.filename
        ok, why = _is_safe_relpath(raw_name)
        if not ok:
            errors.append(f"unsafe path '{raw_name}': {why}")
            continue
        if raw_name != name:
            errors.append(f"unsafe path: raw header filename {raw_name!r} differs from sanitized {name!r}")
            continue
        mode = (zi.external_attr >> 16) & 0xFFFF
        fmt = stat.S_IFMT(mode)
        if stat.S_ISLNK(mode):
            errors.append(f"symlink entry forbidden: {name}")
            continue
        if fmt != 0 and not (stat.S_ISREG(mode) or stat.S_ISDIR(mode)):
            errors.append(f"non-regular special file entry forbidden: {name}")
            continue
        if zi.external_attr & 0x400 and zi.create_system == 0:
            errors.append(f"reparse-point attribute forbidden: {name}")
            continue
        if name.endswith("/") or stat.S_ISDIR(mode):
            continue

        ext = PurePosixPath(name).suffix.lower()
        if ext not in C.ALLOWED_ZIP_EXTENSIONS:
            errors.append(f"extension not in whitelist (.json/.jsonl/.txt/.md): {name}")

        total_uncompressed += int(zi.file_size)
        total_compressed += int(zi.compress_size)

        if zi.file_size > C.MAX_SINGLE_FILE_BYTES:
            errors.append(f"single file exceeds 10 MB limit: {name} ({zi.file_size} bytes)")
        if zi.file_size > 0:
            ratio = zi.file_size / max(1, zi.compress_size)
            if ratio > C.MAX_COMPRESSION_RATIO:
                errors.append(f"compression ratio exceeds 50:1 on file {name}: {ratio:.2f}:1")

    if total_uncompressed > C.MAX_TOTAL_UNCOMPRESSED_BYTES:
        errors.append(f"total uncompressed size exceeds 100 MB limit: {total_uncompressed} bytes")
    if total_uncompressed > 0 and total_compressed > 0:
        total_ratio = total_uncompressed / max(1, total_compressed)
        if total_ratio > C.MAX_COMPRESSION_RATIO:
            errors.append(f"archive total compression ratio exceeds 50:1: {total_ratio:.2f}:1")
    return errors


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
    """本机侧 inline/落包内容强校验：50 顶层键、字符串化 null、回显 app_id/country 一致性。"""
    errors: list[str] = []
    canon = C.canonical_tool_name(tool_name)
    p = _params_dict(params)

    if not isinstance(payload, dict):
        return [f"payload root must be a JSON object for {canon}"]

    for hit in _find_stringified_nulls(payload):
        errors.append(hit)

    if canon == "sensortower-get-sub-app-details":
        missing = [k for k in C.DETAIL_REQUIRED_KEYS if k not in payload]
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
            if not C.is_valid_unified_publisher_id(exp_pub) and str(exp_pub).isdigit():
                errors.append("publisher-apps requested publisher_id is non-hex native numeric id")
    elif canon == "sensortower-get-app-performance-metrics":
        if not isinstance(payload.get("data"), list):
            errors.append("metrics payload missing list 'data'")
    elif canon in ("sensortower-get-top-apps", "sensortower-search-entities"):
        pass
    else:
        if canon in C.FORBIDDEN_TOOLS:
            errors.append(f"forbidden tool payload: {canon}")
        elif canon not in C.CORE_ALLOWED_TOOLS:
            errors.append(f"tool not in core whitelist: {canon}")
    return errors


def _resolve_allowed_tools(work_order: dict[str, Any] | None, allowed_tools: Any) -> set[str]:
    if allowed_tools is not None:
        return {C.canonical_tool_name(t) for t in allowed_tools}
    if work_order:
        pol = work_order.get("policy") or {}
        wo_allowed = pol.get("allowed_tools") or work_order.get("allowed_tools")
        if wo_allowed is not None:
            return {C.canonical_tool_name(t) for t in wo_allowed}
    return set(C.CORE_ALLOWED_TOOLS)


def _move_to_quarantine(zip_path: Path, quarantine_dir: Path, reasons: list[str], bundle_sha256: str) -> Path:
    quarantine_dir.mkdir(parents=True, exist_ok=True)
    base_name = zip_path.name or "bundle.zip"
    dest = quarantine_dir / base_name
    idx = 1
    while dest.exists():
        dest = quarantine_dir / f"{base_name}.q{idx}"
        idx += 1
    if zip_path.exists():
        shutil.move(str(zip_path), str(dest))
    reason_file = quarantine_dir / (dest.name + ".reasons.txt")
    reason_file.write_text(
        "bundle_sha256=" + bundle_sha256 + "\n" + "\n".join(reasons) + "\n",
        encoding="utf-8",
    )
    return dest


def write_verified_members(contents: dict[str, bytes], dest_dir: str | Path) -> None:
    """按内存中已验真的字节写盘（不调用 extractall），逐文件校验解析路径不越界。"""
    dest_root = Path(dest_dir).resolve()
    dest_root.mkdir(parents=True, exist_ok=True)
    for rel, data in contents.items():
        ok, why = _is_safe_relpath(rel)
        if not ok:
            raise ValueError(f"refuse unsafe relative path: {rel} ({why})")
        parts = PurePosixPath(rel).parts
        target = (dest_root / Path(*parts)).resolve()
        if not target.is_relative_to(dest_root):
            raise ValueError(f"path escapes destination root: {rel}")
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(data)


def verify_bundle(
    zip_path: str | Path,
    *,
    work_order: dict[str, Any] | None = None,
    allowed_tools: Any = None,
    quarantine_dir: str | Path | None = None,
    move_to_quarantine: bool = True,
    extract_to_dir: str | Path | None = None,
) -> VerifyResult:
    """执行完整验包；失败按需整包移入 quarantine/，成功可安全落盘到 extract_to_dir。"""
    zp = Path(zip_path)
    reasons: list[str] = []
    raw_zip = zp.read_bytes()
    bundle_sha256 = sha256_bytes(raw_zip)
    result = VerifyResult(
        ok=False,
        bundle_sha256=bundle_sha256,
        zip_path=str(zp),
    )

    contents: dict[str, bytes] = {}
    manifest: dict[str, Any] | None = None
    ledger_rows: list[dict[str, Any]] = []

    try:
        with zipfile.ZipFile(io.BytesIO(raw_zip)) as zf:
            infos = zf.infolist()
            zip_errors = _check_zip_infos(infos)
            reasons.extend(zip_errors)

            # 仅在结构安全（无穿越/链接/炸弹/坏扩展名）时读取成员到内存
            structural_bad = any(
                (
                    "unsafe path" in r
                    or "symlink" in r
                    or "reparse" in r
                    or "special file" in r
                    or "extension not in whitelist" in r
                    or "exceeds 10 MB" in r
                    or "exceeds 100 MB" in r
                    or "compression ratio" in r
                    or "duplicate zip member" in r
                )
                for r in zip_errors
            )
            if not structural_bad:
                for zi in infos:
                    if zi.is_dir() or zi.filename.endswith("/"):
                        continue
                    try:
                        contents[zi.filename] = zf.read(zi)
                    except Exception as exc:
                        reasons.append(f"failed reading zip member {zi.filename}: {exc}")
            else:
                # 结构已判死，后续清单/凭据检查无意义，直接失败
                contents = {}
    except zipfile.BadZipFile:
        reasons.append("not a valid zip archive (BadZipFile)")
    except Exception as exc:
        reasons.append(f"zip open error: {type(exc).__name__}: {exc}")

    if not contents and not reasons:
        reasons.append("archive has no files (missing bundle_manifest.json / calls_ledger.jsonl)")

    if contents:
        # 1) 凭据特征扫描全部文件
        for name, data in contents.items():
            for label, pat in C.CREDENTIAL_PATTERN_SPECS:
                m = re.search(pat, data)
                if m:
                    reasons.append(f"credential leak pattern '{label}' found in {name}")

        # 2) bundle_manifest.json 与文件集 / 字节 / SHA-256 100% 匹配
        if C.MANIFEST_FILENAME not in contents:
            reasons.append("missing bundle_manifest.json at zip root")
        else:
            try:
                manifest_obj = json.loads(contents[C.MANIFEST_FILENAME].decode("utf-8"))
                if not isinstance(manifest_obj, dict):
                    reasons.append("bundle_manifest.json root must be an object")
                else:
                    manifest = manifest_obj
            except Exception as exc:
                reasons.append(f"bundle_manifest.json invalid JSON/UTF-8: {exc}")

        if manifest is not None:
            result.manifest = manifest
            if manifest.get("schema_version") != C.BUNDLE_MANIFEST_SCHEMA_VERSION:
                reasons.append(f"manifest schema_version must be {C.BUNDLE_MANIFEST_SCHEMA_VERSION}")
            for req in ("batch_id", "run_id", "stage", "files"):
                if req not in manifest:
                    reasons.append(f"manifest missing field: {req}")

            if work_order is not None:
                if work_order.get("batch_id") is not None and manifest.get("batch_id") != work_order.get("batch_id"):
                    reasons.append(f"manifest batch_id {manifest.get('batch_id')} != work_order {work_order.get('batch_id')}")
                if work_order.get("run_id") is not None and manifest.get("run_id") != work_order.get("run_id"):
                    reasons.append(f"manifest run_id {manifest.get('run_id')} != work_order {work_order.get('run_id')}")

            mfiles = manifest.get("files")
            mfile_map: dict[str, dict[str, Any]] = {}
            if not isinstance(mfiles, list):
                reasons.append("manifest files must be a list")
                mfiles = []
            for item in mfiles:
                if not isinstance(item, dict) or not item.get("relpath"):
                    reasons.append("manifest files item missing relpath")
                    continue
                rel = item["relpath"]
                if rel in mfile_map:
                    reasons.append(f"duplicate relpath in manifest files: {rel}")
                mfile_map[rel] = item

            if C.MANIFEST_FILENAME in mfile_map:
                reasons.append("bundle_manifest.json must not list itself in manifest files")

            actual_non_manifest = set(contents.keys()) - {C.MANIFEST_FILENAME}
            missing_from_zip = sorted(set(mfile_map.keys()) - actual_non_manifest)
            extra_in_zip = sorted(actual_non_manifest - set(mfile_map.keys()))
            for rel in missing_from_zip:
                reasons.append(f"manifest file missing from zip: {rel}")
            for rel in extra_in_zip:
                reasons.append(f"zip file not listed in manifest (tamper/untracked): {rel}")

            for rel in sorted(set(mfile_map.keys()) & actual_non_manifest):
                data = contents[rel]
                finfo = mfile_map[rel]
                exp_bytes = finfo.get("bytes")
                exp_sha = str(finfo.get("sha256") or "").lower()
                if exp_bytes != len(data):
                    reasons.append(f"bytes mismatch for {rel}: manifest {exp_bytes} vs actual {len(data)}")
                actual_sha = sha256_bytes(data)
                if exp_sha != actual_sha:
                    reasons.append(f"sha256 mismatch for {rel}: manifest {exp_sha[:16]}... vs actual {actual_sha[:16]}...")

            # 3) calls_ledger.jsonl 校验
            if C.LEDGER_FILENAME not in contents:
                reasons.append("missing calls_ledger.jsonl")
            else:
                try:
                    ledger_text = contents[C.LEDGER_FILENAME].decode("utf-8")
                except Exception as exc:
                    ledger_text = ""
                    reasons.append(f"calls_ledger.jsonl invalid UTF-8: {exc}")
                line_no = 0
                for line in ledger_text.splitlines():
                    line_no += 1
                    if not line.strip():
                        continue
                    try:
                        row = json.loads(line)
                    except Exception as exc:
                        reasons.append(f"calls_ledger.jsonl line {line_no} invalid JSON: {exc}")
                        continue
                    if not isinstance(row, dict):
                        reasons.append(f"calls_ledger.jsonl line {line_no} is not an object")
                        continue
                    ledger_rows.append(row)

                seqs: list[int] = []
                raw_paths: list[str] = []
                ledger_raw_set: set[str] = set()
                allow_set = _resolve_allowed_tools(work_order, allowed_tools)

                for idx, row in enumerate(ledger_rows, start=1):
                    for f in C.LEDGER_REQUIRED_FIELDS:
                        if f not in row:
                            reasons.append(f"ledger row {idx} missing field {f}")
                    cs = row.get("call_seq")
                    if isinstance(cs, bool) or not isinstance(cs, int):
                        reasons.append(f"ledger row {idx} call_seq must be integer, got {cs!r}")
                    else:
                        seqs.append(cs)

                    rrun = row.get("run_id")
                    if manifest is not None and manifest.get("run_id") is not None and rrun != manifest.get("run_id"):
                        reasons.append(f"ledger call_seq={cs} run_id {rrun} != manifest run_id {manifest.get('run_id')}")

                    outcome = row.get("outcome")
                    if outcome not in ("ok", "error"):
                        reasons.append(f"ledger call_seq={cs} outcome must be ok|error, got {outcome!r}")

                    cm = row.get("capture_mode")
                    if cm is not None and cm not in C.CAPTURE_MODES:
                        reasons.append(f"ledger call_seq={cs} invalid capture_mode {cm!r}")

                    raw_name = row.get("raw_relpath")
                    if not isinstance(raw_name, str) or not raw_name.startswith("raw/") or not _is_safe_relpath(raw_name)[0]:
                        reasons.append(f"ledger call_seq={cs} invalid raw_relpath: {raw_name!r}")
                    else:
                        raw_paths.append(raw_name)
                        ledger_raw_set.add(raw_name)
                        if isinstance(cs, int) and not PurePosixPath(raw_name).name.startswith(f"{cs:04d}_"):
                            reasons.append(f"ledger raw filename must start with {cs:04d}_: {raw_name}")
                        if raw_name in contents:
                            rdata = contents[raw_name]
                            if row.get("raw_bytes") != len(rdata):
                                reasons.append(f"ledger raw_bytes mismatch for {raw_name}")
                            if str(row.get("raw_sha256") or "").lower() != sha256_bytes(rdata):
                                reasons.append(f"ledger raw_sha256 mismatch for {raw_name}")
                            mf_entry = mfile_map.get(raw_name)
                            if mf_entry is not None and mf_entry.get("call_seq") is not None and isinstance(cs, int):
                                if int(mf_entry["call_seq"]) != cs:
                                    reasons.append(f"manifest files call_seq mismatch for {raw_name}")
                        else:
                            reasons.append(f"ledger raw_relpath not in zip: {raw_name}")

                    canon_tool = C.canonical_tool_name(str(row.get("tool_name") or ""))
                    if canon_tool in C.FORBIDDEN_TOOLS:
                        reasons.append(f"ledger call_seq={cs} uses forbidden tool {canon_tool}")
                    elif canon_tool not in allow_set:
                        reasons.append(f"ledger call_seq={cs} tool_name {canon_tool} not in allowed_tools whitelist")

                    # inline / JSON 内容强校验（outcome == ok）
                    if outcome == "ok" and isinstance(raw_name, str) and raw_name in contents and raw_name.lower().endswith(".json"):
                        rbytes = contents[raw_name]
                        try:
                            rtext = rbytes.decode("utf-8")
                        except Exception:
                            rtext = ""
                            reasons.append(f"raw file {raw_name} not valid UTF-8")
                        if rtext:
                            try:
                                payload = json.loads(rtext)
                            except Exception as exc:
                                payload = None
                                reasons.append(f"raw file {raw_name} invalid JSON: {exc}")
                            if payload is not None:
                                for err in validate_inline_payload(payload, canon_tool, row.get("params_json")):
                                    reasons.append(f"inline check failed on {raw_name}: {err}")
                    elif outcome == "error":
                        # 报错原文必须可解码文本；分类仅校验与调用方记录不冲突，由 ingest 统一落账
                        if isinstance(raw_name, str) and raw_name in contents:
                            _ = error_text_to_str(contents[raw_name])

                if len(raw_paths) != len(set(raw_paths)):
                    reasons.append("multiple ledger rows reference the same raw/ file (not 1:1)")
                zip_raw_files = {n for n in contents if n.startswith("raw/")}
                orphan_raw = sorted(zip_raw_files - ledger_raw_set)
                for rel in orphan_raw:
                    reasons.append(f"raw/ file not referenced by any ledger row: {rel}")

                if seqs and sorted(seqs) != list(range(1, len(seqs) + 1)):
                    reasons.append(f"call_seq must be contiguous from 1 (0001..{len(seqs):04d}) with no gaps/dupes, got {sorted(seqs)}")

                if manifest is not None:
                    calls_total = manifest.get("calls_total")
                    calls_ok = manifest.get("calls_ok")
                    calls_error = manifest.get("calls_error")
                    n_ok = sum(1 for r in ledger_rows if r.get("outcome") == "ok")
                    n_err = sum(1 for r in ledger_rows if r.get("outcome") == "error")
                    if calls_total is not None and int(calls_total) != len(ledger_rows):
                        reasons.append(f"manifest calls_total {calls_total} != ledger rows {len(ledger_rows)}")
                    if calls_ok is not None and int(calls_ok) != n_ok:
                        reasons.append(f"manifest calls_ok {calls_ok} != ledger ok {n_ok}")
                    if calls_error is not None and int(calls_error) != n_err:
                        reasons.append(f"manifest calls_error {calls_error} != ledger error {n_err}")

                if work_order is not None and work_order.get("budget_cap_calls") is not None:
                    cap = int(work_order["budget_cap_calls"])
                    if len(ledger_rows) > cap:
                        reasons.append(f"ledger calls {len(ledger_rows)} exceed work_order budget_cap_calls {cap}")

    result.ledger = ledger_rows
    result.ok = not reasons
    result.reasons = reasons

    if not result.ok:
        if move_to_quarantine:
            qdir = Path(quarantine_dir) if quarantine_dir is not None else (zp.resolve().parent / "quarantine")
            qpath = _move_to_quarantine(zp, qdir, reasons, bundle_sha256)
            result.quarantine_path = str(qpath)
        return result

    if extract_to_dir is not None:
        write_verified_members(contents, extract_to_dir)
        result.extracted_dir = str(Path(extract_to_dir).resolve())
    return result


def main(argv: list[str] | None = None) -> int:
    import argparse

    parser = argparse.ArgumentParser(prog="st_rvd.verifier", description="ST bundle verifier (offline)")
    sub = parser.add_subparsers(dest="command", required=True)
    vb = sub.add_parser("verify-bundle", help="verify bundle zip and optionally ingest on pass")
    vb.add_argument("zip_path")
    vb.add_argument("--quarantine-dir", default=None)
    vb.add_argument("--work-order", default=None, help="path to work_order.json")
    vb.add_argument("--extract-to", default=None)
    vb.add_argument("--db", default=None, help="if set, ingest into SQLite only when verification passes")
    vb.add_argument("--raw-archive-dir", default=None)

    args = parser.parse_args(argv)
    if args.command == "verify-bundle":
        wo = None
        if args.work_order:
            wo = json.loads(Path(args.work_order).read_text(encoding="utf-8"))
        if args.db:
            from .ingest import verify_and_ingest

            res = verify_and_ingest(
                args.zip_path,
                args.db,
                work_order=wo,
                raw_archive_dir=args.raw_archive_dir,
                quarantine_dir=args.quarantine_dir,
            )
            print(json.dumps({k: v for k, v in res.items() if k != "manifest"}, ensure_ascii=False, default=str))
            return 0 if res.get("ok") else 2

        vr = verify_bundle(
            args.zip_path,
            work_order=wo,
            quarantine_dir=args.quarantine_dir,
            extract_to_dir=args.extract_to,
        )
        print(
            json.dumps(
                {
                    "ok": vr.ok,
                    "bundle_sha256": vr.bundle_sha256,
                    "reasons": vr.reasons,
                    "quarantine_path": vr.quarantine_path,
                },
                ensure_ascii=False,
            )
        )
        return 0 if vr.ok else 2
    return 2


if __name__ == "__main__":
    sys.exit(main())
