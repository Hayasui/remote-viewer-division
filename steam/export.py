"""Deterministic, lossless table exports for an isolated local Steam sample."""
from __future__ import annotations

import csv
import re
import shutil
import sqlite3
import tempfile
import time
from dataclasses import dataclass
from datetime import date
from itertools import groupby
from operator import itemgetter
from pathlib import Path

from . import PROTOCOL, PROTOCOL_AUTH, ALLOWED_PROTOCOLS, RUN, SCHEMA
from . import ledger as L
from . import model as M
from . import package as B
from . import protocol as P

OUTPUT = L.BASE / "交付" / "Steam_本机小样_20261222"
DB = "steam.sqlite"
DICTIONARY = "字段字典.md"
MANIFEST = "manifest.json"
DETACHED = "SHA256.txt"
TABLES = {
    "games": ("全部已准入 AppID，含软件疑点与留存记录", "appid"),
    "default_games": ("日常只读入口，隔离官方类型全为非游戏软件的疑点", "appid"),
    "admissions": ("首次准入证据，插入后禁止修改或删除", "appid"),
    "registry": ("随机样本和独立锚点并集的最新状态，全目录在原包", "appid"),
    "aliases": ("保留目录与详情名称，改名不删旧名", "appid,origin,name"),
    "details": ("最新有效详情及验型证据，含未准入的已验型项", "appid"),
    "texts": ("三个英文字段独立留存，保留原值和可检索文本", "appid,field"),
    "companies": ("官方开发商及发行商分角色保序", "appid,role,ordinal"),
    "classifications": ("官方 genres 和 categories 分开保序", "appid,kind,ordinal"),
    "tags": ("用户标签历史和当前状态，按有效名次读", "appid,active DESC,tag_rank,tag"),
    "reviews": ("每个 AppID 每种语言最后一次有效评论统计", "appid,language"),
    "review_state": ("把最新尝试和最后好值并列，失败与真零不同", "appid,language"),
    "stage_status": ("单品请求的末次尝试与最近成功指针", "appid,stage,arg"),
    "observations": ("输入摘要与逐次决策，防重复，不存月度评论曲线", "batch_id,cohort,appid"),
    "requests": ("每个已占用请求序号的脱敏取证索引，包括失败和重试", "batch_id,seq"),
    "batches": ("本机样本的数据版本、协议与不可变原包", "batch_id"),
    "gaps": ("未解决的失败、未启动以及入库后缺失的英文字段", "appid,stage,arg"),
}
GAPS_SQL = """
CREATE VIEW gaps AS
  SELECT appid,stage,arg,status,failure,checked_at,batch_id,seq,last_good_at
    FROM stage_status WHERE status!='OK'
  UNION ALL
  SELECT a.appid,'text',fields.field,'MISSING','NO_CURRENT_TEXT',d.checked_at,d.batch_id,
         d.seq,t.verified_at
    FROM admissions a JOIN details d USING(appid)
    CROSS JOIN (SELECT 'short_description' AS field UNION ALL SELECT 'about_the_game'
                UNION ALL SELECT 'detailed_description') fields
    LEFT JOIN texts t ON t.appid=a.appid AND t.field=fields.field
   WHERE t.appid IS NULL OR t.missing_latest=1;
"""
LABELS = {
    "appid": "Steam 整数 AppID。仅 requests 的 catalog 行为输入游标，零代表首页",
    "name": "官方名称，按所在表为游戏名、别名或公司名",
    "directory_name": "官方目录原名，空白与未见分开",
    "catalog_seq": "目录证据序号", "catalog_row": "页内序位，从 1 起",
    "last_modified": "官方目录修改时间，Unix 秒。不能据此跳过复扫",
    "price_change_number": "官方目录价格变更编号，零不代表免费",
    "first_seen_at": "首次有效观测时间", "last_seen_at": "最近一次实际见到的时间",
    "checked_at": "本行对应的核验时间", "last_check": "本 AppID 本次检查末项时间",
    "last_detail": "详情最近成功时间", "html_status": "英文页本次状态，空为无记录",
    "tags_verified_at": "最近一次标签成功时间，未成功留空",
    "batch_id": "关联 batches.batch_id，原文版本键", "cohort": "random 为随机样本，anchor_start 和 anchor_end 为独立锚点，catalog 为目录",
    "store_url": "按 AppID 构造的英文商店页链接", "route": "本次评论判断，all、english、schinese、rescan 或 unknown",
    "type_gate": "详情验型结果，eligible 为合格，未查与未知分开",
    "decision": "本次处置，admitted 首入，retained 留存，below_threshold 暂未过线，其他见下方",
    "next_queue": "update 存量，new 新项，rescan 复扫，excluded 有证据排除。失败另见 gaps",
    "catalog_present": "最近一次含完整目录的批次是否见到该 AppID，1 见到，0 未见，空为尚未做过完整目录对比。未见只作疑似下架信号",
    "catalog_absent_since": "首次在完整目录中未见到的时间，重新出现时清空",
    "catalog_batch_id": "该行目录字段（directory_name、catalog_seq、catalog_row）真正来自哪一批的目录页或目录快照，catalog_seq 与 catalog_row 指向该批原包内的目录请求与页内序位；空为尚未取得目录信息",
    "first_route": "首次过线渠道，全语言优先，其次英语、简中",
    "first_all": "首次全语言总评数（条）", "first_english": "首次英语总评数（条）",
    "first_schinese": "首次简中总评数（条）", "first_batch": "首次准入或首次见标签的批次",
    "first_cohort": "首次准入的样本组", "first_at": "首次具备评论和验型准入证据的时间",
    "first_evidence": "JSON，三语好值及各自时间、序号与详情准入证据。补齐时间可晚于准入时间",
    "first_seq": "标签首见请求序号", "origin": "名称来源 directory 或 appdetails",
    "app_type": "appdetails.type 原值", "coming_soon": "官方未发行标记，1 是，0 否，空未知",
    "release_raw": "英语发售日原串", "release_iso": "可确定的日历日期 YYYY-MM-DD，无法解析为空",
    "required_age": "官方年龄要求原值转文本", "age_evidence": "地区分级、内容描述符及命中字段路径 JSON",
    "adult_signal": "年龄要求至少 18 岁，或地区 rating 明示 18 / 18+ 记 1。空非全年龄结论",
    "early_access": "官方 genres 含 Early Access 记 1，无此类型记 0，缺类型留空",
    "name_anomaly": "空白或标题末尾命中 Demo、DLC、Soundtrack、Playtest 记 1，只提示",
    "software_suspect": "官方 genres 非空且全部命中下列软件清单为 1，仅隔离默认视图",
    "seq": "本批请求序号，关联 requests.seq，未尝试为空", "arg": "评论语言、详情语言、目录页类型或缺失字段",
    "stage": "catalog 目录、review 评论、detail 详情、html 商店页或 text 正文缺口",
    "attempt": "同一任务的尝试次数，1 初次，2 唯一重试",
    "status": "按表使用 OK、NO_REVIEWS、RETRY、NOT_STARTED、MISSING",
    "failure": "错误码，成功为空，失败不推断为零或下架",
    "last_good_at": "此阶段最后一次有效时间，空表示未获好值",
    "last_good_batch": "最近好值的批次", "last_good_seq": "最近好值的请求序号",
    "language": "all 全语言、english 英语、schinese 简体中文",
    "total": "query_summary.total_reviews，单位条", "positive": "正评条数",
    "negative": "负评条数", "positive_rate": "正评除以总评，范围 0–1，零评论留空",
    "measured_at": "最近一次有效评论统计时间", "count_state": "OK 或 NO_REVIEWS，未取得数据留空",
    "attempt_state": "最新请求状态，与历史好值分别查看",
    "field": "原文键 short_description、about_the_game 或 detailed_description",
    "raw_html": "appdetails 对应字段原串，不执行其中标记", "plain_text": "去标签、解实体、保留段落的文本",
    "source_pointer": "原始 JSON 字段路径，以斜线分隔，配合批次和 seq 定位",
    "verified_at": "该字段最后成功时间", "missing_latest": "最近详情失败或本字段缺失为 1，保留旧值",
    "role": "developers 开发商或 publishers 发行商", "ordinal": "同类数组内原顺序，从 1 起",
    "kind": "genres 或 categories", "official_id": "官方分类 ID 转文本", "label": "官方分类描述",
    "tag": "英文页用户标签", "tag_rank": "可见顺序，从 1 到 20，失效时为最后所见名次",
    "active": "最近一次成功解析仍见为 1，已消失为 0。失败不会清空旧值",
    "observed_at": "同一批次、样本组和 AppID 各请求的末次时间",
    "input_sha256": "按规范化 JSON 计算的本次观测 SHA-256",
    "http": "HTTP 状态，无应答留空", "finished_at": "读取完成或失败时间",
    "wire_bytes": "读取的响应体字节数，未读取为空", "wire_sha256": "原始响应体 SHA-256，未读取为空",
    "member": "归档内取证文件名，失败为空", "member_sha256": "归档成员 SHA-256，失败为空",
    "source": "来源 Steam", "schema_version": "本机小样结构版本，不代表正式发布接口",
    "protocol": "B0 采集参数版本", "source_commit": "本次真实采集器 Git 提交号",
    "archive_sha256": "整份原包 SHA-256", "started_at": "单次采集预算开始时间",
    "stopped_at": "本次采集结束时间", "outcome": "采集停止原因，DONE 表示任务处理完，仍须查看失败",
}


def dictionary(db):
    sections = [
        "# Steam 本机小样字段字典",
        "",
        f"结构版本 `{SCHEMA}`，采集协议 `{PROTOCOL}`。仅限本机复核，未作正式跨项目发布。",
        "",
        "## 怎么查",
        "",
        "- 从 default_games 按 appid 查游戏。games 包括软件疑点，registry 包括未过线条目。",
        "- 英文原文从 texts 读。batch_id 与 seq 联到 requests，member 指向归档中的响应，"
        "source_pointer 定位到 JSON 字段。plain_text 的字符位置从 0 起，右端不含，按 Unicode 码点计。",
        "- 要求 English 的接口仍可能返回其他语言。未翻译、未按语种自动删文，非空覆盖率不代表语种纯度。",
        "- 评论为 B0 口径。评论归档只存三个 query_summary 计数，wire_sha256 对应接收的原响应，"
        "member_sha256 对应保留的计数投影。正文和作者未入包。商店摘要不参与准入。",
        "- 分类与标签分别见 classifications 和 tags。查有效标签须加 active=1，按 tag_rank 升序，"
        "同时检查 stage_status 最新状态。年龄信号不是成人内容的完整判定。",
        "- 本地软件疑点清单为 " + "、".join(sorted(M.SOFTWARE)) + "。仅基于英文 genres，人工复核前保留原记录。",
        "- 未达条件可复扫。non_game 和 pre_2010 有排除证据，unreleased 与 date_unknown 延后，"
        "review_unknown 和 detail_unknown 未能确定，not_started 尚未尝试。重定向未推断具体原因。",
        "- CSV 使用 UTF-8 BOM、逗号、双引号、CRLF。首行为字段名，含换行字段须用 CSV 解析器。"
        "空值用字面量 `\\N`，文本若以反斜线开头则额外前置一条反斜线，空字符串仍为空串。"
        "保留外部原文，表格软件导入时将文本列指定为文本并关闭公式求值。",
        "- 所有带时刻的字段均为 UTC ISO 8601，除单列的目录 Unix 秒。"
        "关系以 appid、批次和序号为准，不能按同名合并。",
        "- game_fts 是 FTS5 派生索引，rowid 等于 appid，覆盖名称、别名、三段正文、两类官方分类与有效标签。"
        "默认检索联接 default_games。不导出 FTS 内部影子表。",
        "",
    ]
    if M._schema(db) in M.CAPABILITY_SCHEMAS:
        sections[0] = "# Steam 累积库字段字典"
        sections[2] = (f"结构版本 `{M._schema(db)}`，采集协议 `{PROTOCOL}`。多批分片原包按批准顺序合入，"
                       "仅限本机复核，未作正式跨项目发布。")
        sections[-1:-1] = [
            "- 多批累积库保留全部分片原包的批次与请求。回查原文按 batch_id 与 seq 定位到对应分片原包，"
            "不能只查第一个包。manifest.json 的 included_batches 按合入顺序记录每片的 batch_id、"
            "相对归档路径、archive_sha256 与期间。",
            "- catalog_present 与 catalog_absent_since 只在含完整目录（存在无错误的目录 tail 尝试）的批次合入后更新。"
            "1 为最近一次完整目录见到，0 为之后未见，空为尚未做过完整目录对比。"
            "未见只作疑似下架信号，不删库，不改准入或队列。",
            "- catalog_batch_id 记录该行 directory_name、catalog_seq、catalog_row 真正来自哪一批的目录页或目录快照；"
            "catalog_seq 与 catalog_row 须配合 catalog_batch_id 回查该批原包，不能与 registry.batch_id 混用。"
            "纯分片序列与混合基线序列统一按完整目录批次时间顺序投影目录字段。",
        ]
    # Pure b0.1 databases keep byte-identical dictionary output; databases that
    # contain an rv-s1-b0.2 batch get an added protocol explanation only.
    proto_values = ({r[0] for r in db.execute("SELECT DISTINCT protocol FROM batches")}
                    if M._schema(db) in M.CAPABILITY_SCHEMAS else {PROTOCOL})
    has_auth = bool(proto_values - {PROTOCOL})
    if has_auth:
        sections[2] = (
            f"结构版本 `{M._schema(db)}`，混合采集协议（batches.protocol 逐批为 "
            f"rv-s1-b0.1 匿名主干或 rv-s1-b0.2 本机登录态补采；含 rv-s1-b0.2 批次的 series "
            f"顶层 manifest protocol 为 mixed）。多批分片原包按批准顺序合入，仅限本机复核，"
            "未作正式跨项目发布。")
        sections[-1:-1] = [
            "- protocol 取值说明：rv-s1-b0.1 为原匿名采集协议（存原始 HTML 或评论计数投影）；"
            "rv-s1-b0.2 为本机登录态标签补采协议（仅 html 阶段，存 html_tags_only 标签投影，"
            "不入原始网页与 Cookie）；manifest 顶层 protocol 在纯匿名系列为 rv-s1-b0.1、"
            "在含 b0.2 批次的混合系列为 mixed。steam.sqlite 仍为 rv-steam-local-3，导出列不变。",
        ]
    for table, (desc, order) in TABLES.items():
        sections.extend([f"## {table}", "", desc + "。", "", f"导出排序为 `{order}`。", "",
                         "|字段|SQLite 类型|主键序位|说明|", "|---|---|---:|---|"])
        for info in db.execute(f"PRAGMA table_info({table})"):
            _, name, kind, _, _, pk = info
            label = LABELS[name]
            if has_auth and name == "protocol":
                label = ("采集协议版本：本表逐批取 rv-s1-b0.1（匿名主干）或 rv-s1-b0.2"
                         "（登录态 html 标签补采）")
            sections.append(f"|{name}|{kind or '视图表达式'}|{pk or ''}|{label}|")
        sections.append("")
    return "\n".join(sections).encode("utf-8")


def cell(value):
    if value is None:
        return r"\N"
    if isinstance(value, str) and value.startswith("\\"):
        return "\\" + value
    return str(value)


def table_rows(db, table):
    order = TABLES[table][1]
    cur = db.execute(f"SELECT * FROM {table} ORDER BY {order}")
    yield [column[0] for column in cur.description]
    for row in cur:
        yield [cell(v) for v in row]


def write_table(db, table, path):
    count = 0
    with path.open("x", encoding="utf-8-sig", newline="") as stream:
        writer = csv.writer(stream, quoting=csv.QUOTE_ALL, lineterminator="\r\n")
        for row in table_rows(db, table):
            writer.writerow(row)
            count += 1
    return count - 1


def csv_matches(db, table, path):
    csv.field_size_limit(32 * 1024**2)
    with path.open("r", encoding="utf-8-sig", newline="") as stream:
        data = csv.reader(stream, strict=True)
        count = 0
        for row in table_rows(db, table):
            P.require(next(data, None) == row, "CSV_ROW_" + table)
            count += 1
        P.require(next(data, None) is None, "CSV_EXTRA_" + table)
    return count - 1


def open_ro(path):
    uri = path.resolve().as_uri() + "?mode=ro&immutable=1"
    db = sqlite3.connect(uri, uri=True)
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA query_only=ON")
    # Read-only tuning only; it never changes stored bytes or query results.
    db.execute("PRAGMA cache_size=-131072")
    db.execute("PRAGMA mmap_size=536870912")
    db.execute("PRAGMA temp_store=MEMORY")
    db.execute("PRAGMA threads=4")
    return db


def rows_digest(db):
    import hashlib
    values = {}
    for table in TABLES:
        h = hashlib.sha256()
        for row in table_rows(db, table):
            h.update(P.packed(row) + b"\n")
        values[table] = h.hexdigest()
    return values


def check_lineage(db, bundle):
    """Trace the frozen admission, current metadata and directory row to physical inputs."""
    expected = {s["appid"] for s in bundle.samples}
    P.require({r[0] for r in db.execute("SELECT appid FROM registry")} == expected, "SAMPLE_IDS")
    for row in db.execute("SELECT * FROM registry"):
        item = bundle.catalog.get(row["appid"], {})
        for key, source in (("directory_name", "name"), ("catalog_seq", "seq"),
                            ("catalog_row", "position"), ("last_modified", "last_modified"),
                            ("price_change_number", "price_change_number")):
            P.require(row[key] == item.get(source), "DIRECTORY_PROOF")
    for item in db.execute("SELECT * FROM requests ORDER BY seq"):
        attempt = bundle.attempts[item["seq"] - 1]
        P.require(all(item[k] == attempt[k] for k in ("seq", "cohort", "appid", "stage",
                  "arg", "http", "wire_bytes")) and item["failure"] == attempt["error"] and
                  item["member"] == attempt["artifact"] and item["member_sha256"] == attempt["sha256"]
                  and item["finished_at"] == P.iso(attempt["finished"])
                  and item["wire_sha256"] == attempt["wire_sha"] and
                  item["attempt"] == attempt["try_no"], "REQUEST_PROOF")
    for row in db.execute("SELECT * FROM admissions"):
        evidence = P.parse_json(row["first_evidence"].encode())
        appid = row["appid"]
        P.require(row["first_batch"] == RUN and set(evidence) <= {*P.LANGS, "detail"} and
                  {"all", "detail"} <= set(evidence), "FIRST_PROOF")
        for key, source in evidence.items():
            attempt = bundle.attempts[source["seq"] - 1]
            P.require(attempt["appid"] == appid and attempt["cohort"] == row["first_cohort"]
                      and P.iso(attempt["finished"]) == source["at"] and not attempt["error"],
                      "FIRST_REF")
            data = bundle.body(attempt)
            if key == "detail":
                detail = P.details(data, appid)
                P.require(attempt["stage"] == "detail" and detail["type"] == "game" and
                          source["release"] == detail["release_date"] and
                          P.type_gate(detail, date.fromisoformat(source["at"][:10])) == "eligible",
                          "FIRST_TYPE")
            else:
                counts = P.summary(data)
                P.require(attempt["stage"] == "review" and attempt["arg"] == key and
                          counts == source["counts"] and counts["total_reviews"] == row["first_"+key],
                          "FIRST_COUNTS")
        totals = [row["first_"+k] for k in P.LANGS]
        P.require(all((k in evidence) == (n is not None) for k, n in zip(P.LANGS, totals)) and
                  row["first_route"] == P.admission(*totals) and row["first_at"] ==
                  max(evidence[k]["at"] for k in ("detail", "all", row["first_route"])),
                  "FIRST_ROUTE")
    for r in db.execute("SELECT * FROM details JOIN admissions USING(appid)"):
        appid = r["appid"]
        d = P.details(bundle.body(bundle.attempts[r["seq"] - 1]), appid)
        for key in ("developers", "publishers"):
            names = [tuple(x) for x in db.execute("""SELECT ordinal,name FROM companies
                      WHERE appid=? AND role=? ORDER BY ordinal""", (appid, key))]
            P.require(names == list(enumerate(d.get(key) or [], 1)), "COMPANY_PROOF")
        for key in ("genres", "categories"):
            labels = [tuple(x) for x in db.execute("""SELECT ordinal,official_id,label FROM classifications
                       WHERE appid=? AND kind=? ORDER BY ordinal""", (appid, key))]
            P.require(labels == [(i, str(x["id"]), x["description"])
                                 for i, x in enumerate(d.get(key, []), 1)], "CLASSIFICATION_PROOF")


def check_links(db, bundle):
    P.require(db.execute("PRAGMA integrity_check").fetchone()[0] == "ok", "SQLITE_INTEGRITY")
    P.require(not db.execute("PRAGMA foreign_key_check").fetchall(), "SQLITE_FOREIGN_KEY")
    P.require(db.execute("SELECT count(*) FROM requests").fetchone()[0] == len(bundle.attempts),
              "REQUEST_SIZE")
    P.require(db.execute("SELECT count(*) FROM observations").fetchone()[0] == len(bundle.samples),
              "OBSERVATION_SIZE")
    P.require(db.execute("SELECT count(*) FROM registry").fetchone()[0] ==
              len({s["appid"] for s in bundle.samples}), "REGISTRY_SIZE")
    P.require(db.execute("SELECT count(*) FROM admissions").fetchone()[0] ==
              db.execute("SELECT count(*) FROM games").fetchone()[0], "GAME_SIZE")
    P.require(not db.execute("""SELECT appid FROM review_state WHERE count_state='NO_REVIEWS'
                              AND (total!=0 OR positive_rate IS NOT NULL)""").fetchone(), "ZERO")
    P.require(not db.execute("""SELECT appid FROM admissions WHERE
                    first_route='all' AND first_all<200 OR
                    first_route='english' AND coalesce(first_english,0)<100 OR
                    first_route='schinese' AND coalesce(first_schinese,0)<100""").fetchone(),
              "BAD_ADMISSION")
    check_lineage(db, bundle)
    for t in db.execute("SELECT * FROM texts"):
        r = bundle.attempts[t["seq"]-1]
        P.require(r["appid"] == t["appid"] and r["stage"] == "detail" and not r["error"],
                  "TEXT_REF")
        doc = P.details(bundle.body(r), t["appid"])
        P.require(doc.get(t["field"]) == t["raw_html"] and
                  t["plain_text"] == M.plain(t["raw_html"]) and
                  t["source_pointer"] == f"/{t['appid']}/data/{t['field']}", "TEXT_EVIDENCE")
    for r in db.execute("SELECT * FROM reviews"):
        row = bundle.attempts[r["seq"]-1]
        P.require(row["stage"] == "review" and row["appid"] == r["appid"] and
                  row["arg"] == r["language"] and P.summary(bundle.body(row)) ==
                  dict(total_reviews=r["total"], total_positive=r["positive"],
                       total_negative=r["negative"]), "COUNTS_EVIDENCE")
    for r in db.execute("SELECT * FROM tags WHERE active=1"):
        row = bundle.attempts[r["seq"]-1]
        P.require(row["appid"] == r["appid"] and row["stage"] == "html", "TAG_REF")
    for r in db.execute("""SELECT appid,last_good_seq FROM stage_status
                            WHERE stage='html' AND last_good_seq IS NOT NULL"""):
        row = bundle.attempts[r["last_good_seq"]-1]
        actual = [(x[0], x[1]) for x in db.execute("""SELECT tag_rank,tag FROM tags
                   WHERE appid=? AND active=1 ORDER BY tag_rank""", (r["appid"],))]
        P.require(actual == list(enumerate(P.store_tags(bundle.body(row), r["appid"]), 1)),
                  "TAGS_EVIDENCE")
    indexed = (tuple(row) for row in db.execute("SELECT rowid,* FROM game_fts ORDER BY rowid"))
    P.require(list(indexed) == list(M.index_rows(db)), "FTS_CONTENTS")
    return {k: db.execute(f"SELECT count(*) FROM {k}").fetchone()[0] for k in TABLES}


def file_record(path, root, count, kind):
    return dict(file=path.relative_to(root).as_posix(), bytes=path.stat().st_size,
                sha256=B.file_sha(path), rows=count, kind=kind)


def make_db(path, bundle):
    P.require(not path.exists(), "EXISTING_DATABASE")
    db = sqlite3.connect(path)
    try:
        db.execute("PRAGMA synchronous=FULL")
        M.build(db, bundle)
        db.execute(GAPS_SQL)
        db.commit()
        return check_links(db, bundle)
    finally:
        db.close()


def _expected_files():
    return {DB, DICTIONARY, "benchmark.json"} | {f"csv/{name}.csv" for name in TABLES}


def prepare(root, bundle, code_commit, metrics):
    P.require(not root.exists(), "OUTPUT_EXISTS")
    root.mkdir()
    csv_dir = root / "csv"
    csv_dir.mkdir()
    counts = make_db(root / DB, bundle)
    inventory = [file_record(root / DB, root, counts["games"], "SQLite; rows=games")]
    db = open_ro(root / DB)
    try:
        (root / DICTIONARY).write_bytes(dictionary(db))
        inventory.append(file_record(root / DICTIONARY, root, len(TABLES), "table_dictionary"))
        (root / "benchmark.json").write_bytes(P.packed(metrics))
        inventory.append(file_record(root / "benchmark.json", root, 1, "benchmark"))
        for table in TABLES:
            path = csv_dir / f"{table}.csv"
            n = write_table(db, table, path)
            P.require(n == counts[table], "EXPORT_COUNT")
            inventory.append(file_record(path, root, n, "csv"))
        table_hashes = rows_digest(db)
    finally:
        db.close()
    metadata = dict(source="Steam", task="local-only-sample", batch=RUN, schema=SCHEMA,
                    protocol=PROTOCOL, parameters="index/attempts.jsonl",
                    source_commit=bundle.manifest["script_commit"], build_commit=code_commit,
                    period=bundle.manifest["period"], generated_at=P.iso(time.time()),
                    archive=B.BUNDLE.relative_to(L.BASE).as_posix(), archive_sha256=bundle.sha256,
                    records=counts, logical_sha256=table_hashes, files=inventory,
                    scope="Local benchmark only. No formal acceptance or release.")
    (root / MANIFEST).write_bytes(P.packed(metadata))
    checksum = B.file_sha(root / MANIFEST)
    (root / DETACHED).write_text(f"{checksum}  {MANIFEST}\n", encoding="utf-8", newline="\n")
    return checksum


def audit(root, bundle, expected_manifest=None, *, metrics=None):
    P.require(root.is_dir(), "SAMPLE_MISSING")
    actual = {p.relative_to(root).as_posix() for p in root.rglob("*") if p.is_file()}
    P.require(actual == _expected_files() | {MANIFEST, DETACHED}, "SAMPLE_FILES")
    P.require(all((root / f).resolve() == root.resolve() / f for f in actual), "LINK")
    checksum = B.file_sha(root / MANIFEST)
    P.require((root / DETACHED).read_text(encoding="utf-8").split() == [checksum, MANIFEST]
              and (expected_manifest is None or expected_manifest == checksum), "MANIFEST_HASH")
    m = P.parse_json((root / MANIFEST).read_bytes())
    P.require(m["source"] == "Steam" and m["task"] == "local-only-sample" and
              m["schema"] == SCHEMA and m["batch"] == RUN and m["protocol"] == PROTOCOL and
              m["archive_sha256"] == bundle.sha256 and m["period"] == bundle.manifest["period"]
              and m["source_commit"] == bundle.manifest["script_commit"], "SAMPLE_VERSION")
    records = {f["file"]: f for f in m["files"]}
    P.require(len(records) == len(m["files"]) and set(records) == _expected_files(),
              "SAMPLE_INVENTORY")
    for name, item in records.items():
        path = root / name
        P.require(path.stat().st_size == item["bytes"] and B.file_sha(path) == item["sha256"],
                  "FILE_HASH_" + name)
    if metrics is not None:
        P.require((root / "benchmark.json").read_bytes() == P.packed(metrics), "METRICS")
    db = open_ro(root / DB)
    try:
        counts = check_links(db, bundle)
        P.require(counts == m["records"] and rows_digest(db) == m["logical_sha256"],
                  "LOGICAL_HASH")
        P.require(records[DB]["rows"] == counts["games"] and
                  records[DICTIONARY]["rows"] == len(TABLES) and
                  records["benchmark.json"]["rows"] == 1, "METADATA_COUNTS")
        P.require((root / DICTIONARY).read_bytes() == dictionary(db), "DICTIONARY")
        for table in TABLES:
            key = f"csv/{table}.csv"
            P.require(csv_matches(db, table, root / key) == records[key]["rows"] == counts[table],
                      "CSV_SIZE_" + table)
    finally:
        db.close()
    return m


def make_sample(bundle, code_commit, metrics, target=OUTPUT):
    """Build in scratch. No partial directory can be mistaken for a finished sample."""
    P.require(not target.exists(), "ALREADY_BUILT")
    target.parent.mkdir(parents=True, exist_ok=True)
    stage = Path(tempfile.mkdtemp(prefix="S2_", dir=L.BASE / "_scratch")) / "sample"
    sha = prepare(stage, bundle, code_commit, metrics)
    audit(stage, bundle, sha, metrics=metrics)
    stage.rename(target)
    stage.parent.rmdir()
    return sha


def rebuild(root, bundle, manifest):
    with tempfile.TemporaryDirectory(prefix="S2_replay_", dir=L.BASE / "_scratch") as tmp:
        copy = Path(tmp) / DB
        counts = make_db(copy, bundle)
        db = open_ro(copy)
        try:
            P.require(counts == manifest["records"] and rows_digest(db) == manifest["logical_sha256"],
                      "REBUILD")
            for table in TABLES:
                csv_matches(db, table, root / "csv" / f"{table}.csv")
            P.require((root / DICTIONARY).read_bytes() == dictionary(db), "REBUILD_DICTIONARY")
        finally:
            db.close()
        return dict(logical_tables=len(TABLES), sqlite_sha256=B.file_sha(copy),
                    byte_identical=B.file_sha(copy) == B.file_sha(root / DB))


# ---------------------------------------------------------------------------
# Cumulative schema-v2 database from ordered v2 shards, optionally preceded by
# the one signed S1-local archive. The original v1 evidence stays unchanged.
# The legacy single-batch functions above are untouched and never call this path.
# ---------------------------------------------------------------------------

SERIES_SCHEMA = M.SCHEMA_V3
SERIES_TASK = "local-only-series"
SERIES_FORMAT = "steam-series-manifest-1"
SERIES_ID_PREFIX = "steam-series-"
SERIES_MANIFEST_KEYS = frozenset((
    "source", "task", "series_format", "schema", "protocol", "series_id", "build_commit",
    "generated_at", "period", "included_batches", "records", "logical_sha256", "files",
    "scope"))
BATCH_RECORD_KEYS = frozenset((
    "batch_id", "archive", "archive_sha256", "archive_bytes", "period", "mode",
    "script_commit", "config_sha256", "concurrency", "shard_id", "shard_index",
    "shard_total", "plan_sha256", "schema"))
# SERIES_FORMAT stays "steam-series-manifest-1" (minimal change). Pure b0.1
# manifests use BATCH_RECORD_KEYS and top-level protocol rv-s1-b0.1 (byte-identical
# to legacy output). Manifests containing any rv-s1-b0.2 batch use top-level
# protocol "mixed" and add per-batch "protocol" via BATCH_RECORD_MIXED_KEYS.
BATCH_RECORD_MIXED_KEYS = BATCH_RECORD_KEYS | {"protocol"}


def _series_expected_files():
    return {DB, DICTIONARY} | {f"csv/{name}.csv" for name in TABLES}


def _archive_ref(path):
    resolved = Path(path).resolve()
    try:
        return resolved.relative_to(L.BASE.resolve()).as_posix()
    except ValueError:
        return resolved.as_posix()


# Pinned in Steam_本机批次回执_20261222.md. Never take this value from a CLI argument.
S1_SHA256 = "6c3cc965154d74237fc7c3414df05dc10249241ff4e73fce22b4862eae8eca0d"


@dataclass
class _S1Baseline(B.Evidence):
    path: Path

    @property
    def batch_id(self):
        return self.manifest["batch"]

    def close(self):
        # v1 is fully read into memory and holds no open ZIP handle.
        self.bodies.clear()
        self.catalog.clear()


def open_s1_baseline():
    """Only the pinned S1 sample can seed a mixed series. Re-run all v1 checks."""
    P.require(B.BUNDLE.is_file(), "ARCHIVE_MISSING")
    P.require(B.file_sha(B.BUNDLE) == S1_SHA256, "ARCHIVE_HASH")
    evidence = B.load_pinned(S1_SHA256)
    P.require(evidence.control["status"] == "DONE", "S1_INCOMPLETE")
    return _S1Baseline(**vars(evidence), path=B.BUNDLE)


def _series_inputs(bundles):
    items = list(bundles)
    P.require(bool(items), "SERIES_EMPTY")
    for index, bundle in enumerate(items):
        manifest = bundle.manifest
        if isinstance(bundle, _S1Baseline):
            P.require(index == 0 and len(items) > 1, "S1_POSITION")
            P.require(bundle.path == B.BUNDLE and bundle.sha256 == S1_SHA256, "ARCHIVE_HASH")
            P.require(manifest.get("format") == B.FORMAT_V1 and bundle.batch_id == RUN
                      and bundle.control["status"] == "DONE", "S1_BASELINE")
        else:
            P.require(isinstance(manifest, dict) and manifest.get("format") == B.FORMAT_V2,
                      "SERIES_V2_ONLY")
    return items


def _bundle_batch_id(bundle):
    manifest = bundle.manifest
    batch = bundle.batch_id if isinstance(bundle, _S1Baseline) else manifest.get("batch_id")
    P.require(isinstance(batch, str) and bool(batch) and batch == bundle.control.get("run"),
              "BATCH_ID")
    return batch


def _bundle_protocol(bundle):
    """Verified per-batch protocol shared by control row and bundle manifest."""
    keys = bundle.control.keys()
    proto = bundle.control["protocol"] if "protocol" in keys else PROTOCOL
    P.require(proto in ALLOWED_PROTOCOLS and
              bundle.manifest.get("protocol", proto) == proto, "PROTOCOL")
    return proto


def _series_top_protocol(bundles):
    items = list(bundles)
    for b in items:
        _bundle_protocol(b)
    return "mixed" if any(_bundle_protocol(b) != PROTOCOL for b in items) else PROTOCOL


def series_id(bundles):
    """Stable release identity from ordered batches and their protocol labels.

    Pure rv-s1-b0.1 series hash ``[[batch_id, sha256], ...]`` exactly as legacy.
    Mixed series include each batch's protocol in every tuple element so two
    different protocol assignments never yield the same series identity.
    """
    items = _series_inputs(bundles)
    top = _series_top_protocol(items)
    pairs = []
    for bundle in items:
        P.require(isinstance(bundle.sha256, str) and bool(re.fullmatch("[0-9a-f]{64}", bundle.sha256)),
                  "ARCHIVE_HASH")
        if top == "mixed":
            pairs.append([_bundle_batch_id(bundle), bundle.sha256, _bundle_protocol(bundle)])
        else:
            pairs.append([_bundle_batch_id(bundle), bundle.sha256])
    return SERIES_ID_PREFIX + P.digest(P.packed(pairs))[:16]


def series_target(release_id, base=None):
    """Default versioned release directory: ``交付/Steam_累积_<series_id>``."""
    P.require(isinstance(release_id, str) and
              bool(re.fullmatch(r"steam-series-[0-9a-f]{16}", release_id)), "SERIES_ID")
    root = L.BASE if base is None else Path(base)
    return root / "交付" / f"Steam_累积_{release_id}"


def _ordered_bundles(bundles):
    """Validate input formats, unique batch ids and non-overlapping chronological order."""
    ordered, seen = [], {}
    for bundle in _series_inputs(bundles):
        batch = _bundle_batch_id(bundle)
        P.require(isinstance(bundle.sha256, str) and
                  bool(re.fullmatch("[0-9a-f]{64}", bundle.sha256)), "ARCHIVE_HASH")
        path = Path(bundle.path)
        P.require(path.is_file(), "ARCHIVE_MISSING")
        P.require(B.file_sha(path) == bundle.sha256, "ARCHIVE_HASH")
        P.require(batch not in seen, "BATCH_CONFLICT")
        seen[batch] = bundle
        ordered.append(bundle)
    for previous, current in zip(ordered, ordered[1:]):
        P.require(float(current.control["started"]) >= float(previous.control["stopped"]),
                  "OUT_OF_ORDER")
    return ordered, seen


def _verified_series(bundles):
    """Reopen every original with its own verifier before checking the release."""
    fresh = []
    try:
        for bundle in _series_inputs(bundles):
            if isinstance(bundle, _S1Baseline):
                fresh.append(open_s1_baseline())
                continue
            path = Path(bundle.path)
            P.require(path.is_file(), "ARCHIVE_MISSING")
            fresh.append(B.verify_bundle(path, bundle.sha256))
        return _ordered_bundles(fresh)
    except BaseException:
        for reader in fresh:
            reader.close()
        raise


def _batch_record(bundle, include_protocol=False):
    manifest, control = bundle.manifest, bundle.control
    if isinstance(bundle, _S1Baseline):
        # The legacy archive never had a v2 plan, config or shard identity.
        rec = dict(batch_id=bundle.batch_id, archive=_archive_ref(bundle.path),
                   archive_sha256=bundle.sha256, archive_bytes=bundle.path.stat().st_size,
                   period=manifest["period"], mode=manifest["task"],
                   script_commit=manifest["script_commit"], config_sha256=None,
                   concurrency=1, shard_id=None, shard_index=None, shard_total=None,
                   plan_sha256=None, schema=manifest["sample_schema"])
    else:
        rec = dict(batch_id=manifest["batch_id"], archive=_archive_ref(bundle.path),
                   archive_sha256=bundle.sha256, archive_bytes=Path(bundle.path).stat().st_size,
                   period=[P.iso(control["started"]), P.iso(control["stopped"])],
                   mode=manifest["mode"], script_commit=manifest["script_commit"],
                   config_sha256=manifest["config_sha256"], concurrency=manifest["concurrency"],
                   shard_id=manifest["shard_id"], shard_index=manifest["shard_index"],
                   shard_total=manifest["shard_total"], plan_sha256=manifest["plan_sha256"],
                   schema=SERIES_SCHEMA)
    if include_protocol:
        rec["protocol"] = _bundle_protocol(bundle)
    return rec


def _compare_batches(stored, expected, *, include_protocol=False):
    P.require(isinstance(stored, list) and len(stored) == len(expected), "SERIES_BATCHES")
    keys = BATCH_RECORD_MIXED_KEYS if include_protocol else BATCH_RECORD_KEYS
    for left, right in zip(stored, expected):
        P.require(isinstance(left, dict) and set(left) == keys and
                  left.get("batch_id") == right["batch_id"], "SERIES_BATCHES")
        P.require(left.get("archive_sha256") == right["archive_sha256"], "BATCH_CONFLICT")
        P.require(left == right, "SERIES_BATCHES")


def _check_batches(db, bundle_map):
    rows = db.execute("""SELECT batch_id,source,schema_version,protocol,source_commit,
                                archive_sha256,started_at,stopped_at,outcome
                         FROM batches ORDER BY batch_id""").fetchall()
    P.require({row["batch_id"] for row in rows} == set(bundle_map), "SERIES_BATCHES")
    for row in rows:
        bundle = bundle_map[row["batch_id"]]
        control, manifest = bundle.control, bundle.manifest
        proto = _bundle_protocol(bundle)
        header = (row["batch_id"], "Steam", SERIES_SCHEMA, proto, manifest["script_commit"],
                  bundle.sha256, P.iso(control["started"]), P.iso(control["stopped"]),
                  control["status"])
        P.require(tuple(row) == header, "BATCH_CONFLICT")


def _link_attempt(indexes, batch_id, seq, code):
    P.require(isinstance(batch_id, str) and batch_id in indexes, code)
    P.require(type(seq) is int and seq in indexes[batch_id], code)
    return indexes[batch_id][seq]


def _complete_catalog(bundle):
    """F5: the directory is complete iff a successful ``catalog/tail`` attempt exists.

    The batch outcome (DONE/COUNT/TIME/CHECK/...) no longer decides completeness: a batch
    that confirmed the tail and then stopped early still carries a complete catalog. A
    ``fetch_catalog=1`` batch whose tail never succeeded is incomplete and is skipped
    without aborting the series.
    """
    if isinstance(bundle, _S1Baseline):
        return True
    if bundle.control.get("fetch_catalog") != 1:
        return False
    return any(attempt["stage"] == "catalog" and attempt["arg"] == "tail" and
               not attempt["error"] and attempt.get("finished") is not None
               for attempt in bundle.attempts)


def _project_catalogs(db, ordered):
    """F5/D1: unified directory projection, structurally identical to the audit check.

    Runs for pure v2 and mixed ``--s1-baseline`` series alike, after every bundle has
    been applied, walking all ordered bundles chronologically:

    * complete catalog batch: snapshot presence/absence (``apply_catalog_snapshot``) and
      project its catalog listing onto every registered AppID;
    * incomplete catalog batch (``fetch_catalog=1`` without a successful tail, or a
      plain batch without directory fetch): presence/absence is never touched, but when
      it fetched catalog pages its own sampled AppIDs still receive the directory fields
      and ``catalog_batch_id`` from that later listing, in time order.

    ``_check_directory_sources`` mirrors exactly these two branches.
    """
    registered = [r[0] for r in db.execute("SELECT appid FROM registry ORDER BY appid")]
    registered_set = set(registered)
    for bundle in ordered:
        batch = _bundle_batch_id(bundle)
        snapshot = _complete_catalog(bundle)
        if snapshot:
            M.apply_catalog_snapshot(db, batch, P.iso(bundle.control["stopped"]), bundle.catalog)
            targets = registered
        else:
            targets = sorted({s["appid"] for s in bundle.samples} & registered_set)
        if not bundle.catalog:
            continue
        times = {r["seq"]: P.iso(r["finished"]) for r in bundle.attempts
                 if r["stage"] == "catalog" and not r["error"]}
        with db:
            for appid in targets:
                item = bundle.catalog.get(appid)
                if item is None:
                    continue
                stamp = times[item["seq"]]
                db.execute("""UPDATE registry SET directory_name=?,catalog_seq=?,catalog_row=?,
                              last_modified=coalesce(?,last_modified),
                              price_change_number=coalesce(?,price_change_number),
                              first_seen_at=min(first_seen_at,?),catalog_batch_id=?
                              WHERE appid=?""",
                           (item["name"], item["seq"], item["position"], item.get("last_modified"),
                            item.get("price_change_number"), stamp, batch, appid))
                if item["name"].strip():
                    db.execute("""INSERT INTO aliases VALUES(?,?,'directory',?,?,?,?)
                                  ON CONFLICT(appid,name,origin) DO UPDATE SET
                                  first_seen_at=min(aliases.first_seen_at,excluded.first_seen_at),
                                  last_seen_at=excluded.last_seen_at,batch_id=excluded.batch_id,
                                  seq=excluded.seq
                                  WHERE excluded.last_seen_at >= aliases.last_seen_at""",
                               (appid, item["name"], stamp, stamp, batch, item["seq"]))


def _check_directory_sources(db, bundles):
    """Reconcile each directory field, its source batch and the first absence.

    F5: audited identically for pure v2 and ``--s1-baseline`` series against the ordered
    original pages: ``catalog_present`` / ``catalog_absent_since`` / ``catalog_batch_id``
    are checked for every registry row, not only in mixed mode.
    """
    bundles = list(bundles)
    fields = ("name", "seq", "position", "last_modified", "price_change_number")
    registered = {r[0] for r in db.execute("SELECT appid FROM registry")}
    sampled = {}
    expected, presence, sources = {}, {}, {}
    for bundle in bundles:
        batch = _bundle_batch_id(bundle)
        snapshot = _complete_catalog(bundle)
        if snapshot:
            sampled[batch] = registered
        else:
            sampled.setdefault(batch, {s["appid"] for s in bundle.samples})
        for appid in sampled[batch]:
            item = bundle.catalog.get(appid)
            if snapshot:
                if item is not None:
                    presence[appid] = (1, None)
                elif presence.get(appid) == (1, None):
                    presence[appid] = (0, P.iso(bundle.control["stopped"]))
            if item is not None:
                values = expected.setdefault(appid, {})
                values.update((k, item[k]) for k in fields if item.get(k) is not None)
                sources[appid] = batch
    for row in db.execute("""SELECT appid,directory_name,catalog_seq,catalog_row,
                              last_modified,price_change_number,catalog_present,
                              catalog_absent_since,catalog_batch_id
                              FROM registry ORDER BY appid"""):
        values = expected.get(row[0], {})
        P.require(tuple(row)[1:6] == tuple(values.get(k) for k in fields), "DIRECTORY_PROOF")
        P.require(tuple(row)[6:8] == presence.get(row[0], (None, None)), "DIRECTORY_PROOF")
        P.require(row[8] == sources.get(row[0]), "DIRECTORY_PROOF")


def _detail_lists(history, first, bundle_map, indexes, appid, latest):
    """Find the last usable list for each field since first admission, with its source."""
    result = {}
    for batch, seq in reversed(history):
        data = latest if (batch, seq) == history[-1] else P.details(
            bundle_map[batch].body(indexes[batch][seq]), appid)
        for key in ("developers", "publishers", "genres", "categories"):
            values = data.get(key)
            if key in result or not values:
                continue
            if key in ("developers", "publishers"):
                if not isinstance(values, list) or not all(isinstance(v, str) for v in values):
                    continue
                result[key] = [(i, v, batch, seq) for i, v in enumerate(values, 1)]
            else:
                result[key] = [(i, str(v["id"]), v["description"], batch, seq)
                               for i, v in enumerate(values, 1)]
        if len(result) == 4 or (batch, seq) == first:
            break
    return result


def _check_texts(db, bundle_map, indexes):
    """F7b: verify current texts by ``(appid, batch_id, seq)`` group.

    The three text fields of one detail observation share the same source page, so the
    body is read and parsed exactly once per detail instead of once per field.
    """
    rows = db.execute("SELECT * FROM texts ORDER BY appid,batch_id,seq,field")
    for (appid, batch, seq), group in groupby(rows, itemgetter("appid", "batch_id", "seq")):
        attempt = _link_attempt(indexes, batch, seq, "TEXT_REF")
        P.require(attempt["appid"] == appid and attempt["stage"] == "detail" and
                  not attempt["error"], "TEXT_REF")
        stamp = P.iso(attempt["finished"])
        doc = P.details(bundle_map[batch].body(attempt), appid)
        for t in group:
            P.require(t["verified_at"] == stamp, "TEXT_REF")
            P.require(doc.get(t["field"]) == t["raw_html"] and
                      t["plain_text"] == M.plain(t["raw_html"]) and
                      t["source_pointer"] == f"/{t['appid']}/data/{t['field']}", "TEXT_EVIDENCE")


def check_lineage_series(db, bundle_map):
    """Trace every stored reference to its physical input in the owning shard archive.

    ``bundle_map`` maps each ``batch_id`` to its verified lazy shard reader. Requests,
    admissions evidence, details, texts, reviews, tags, aliases and stage pointers are
    all looked up by ``(batch_id, seq)`` instead of a single bundle's attempt list.
    """
    P.require(isinstance(bundle_map, dict) and bool(bundle_map), "SERIES_EMPTY")
    P.require(set(bundle_map) == {_bundle_batch_id(b) for b in bundle_map.values()},
              "SERIES_BATCHES")
    indexes, detail_history, first_details = {}, {}, {}
    batch_order = {batch: order for order, batch in enumerate(bundle_map)}
    for batch, bundle in bundle_map.items():
        table = {}
        for attempt in bundle.attempts:
            P.require(attempt["seq"] not in table, "ATTEMPT_SEQUENCE")
            table[attempt["seq"]] = attempt
            if attempt["stage"] == "detail" and not attempt["error"]:
                detail_history.setdefault(attempt["appid"], []).append((batch, attempt["seq"]))
        indexes[batch] = table
    # F10.1: concurrent attempts of one batch finish out of seq order. The model keeps the
    # observation with the latest completion time, so the latest detail is the last in
    # (batch order, finished, seq) order, not the highest seq.
    for history in detail_history.values():
        history.sort(key=lambda item: (batch_order[item[0]],
                                       indexes[item[0]][item[1]]["finished"], item[1]))
    _check_batches(db, bundle_map)

    _check_directory_sources(db, bundle_map.values())

    # F7b: count first, then stream the requests cursor row by row instead of loading
    # every historical request into a list in memory.
    expected_requests = sum(len(bundle.attempts) for bundle in bundle_map.values())
    P.require(db.execute("SELECT count(*) FROM requests").fetchone()[0] == expected_requests,
              "REQUEST_SIZE")
    seen_requests = set()
    for item in db.execute("SELECT * FROM requests ORDER BY batch_id,seq"):
        batch = item["batch_id"]
        attempt = _link_attempt(indexes, batch, item["seq"], "REQUEST_PROOF")
        key = (batch, item["seq"])
        P.require(key not in seen_requests, "REQUEST_PROOF")
        seen_requests.add(key)
        P.require(all(item[k] == attempt[k] for k in ("seq", "cohort", "appid", "stage",
                  "arg", "http", "wire_bytes")) and item["failure"] == attempt["error"] and
                  item["attempt"] == attempt["try_no"] and
                  item["member"] == attempt["artifact"] and
                  item["member_sha256"] == attempt["sha256"] and
                  item["finished_at"] == P.iso(attempt["finished"]) and
                  item["wire_sha256"] == attempt["wire_sha"], "REQUEST_PROOF")
    P.require(len(seen_requests) == expected_requests, "REQUEST_SIZE")

    for row in db.execute("SELECT * FROM admissions ORDER BY appid"):
        evidence = P.parse_json(row["first_evidence"].encode())
        appid = row["appid"]
        P.require(isinstance(evidence, dict) and set(evidence) <= {*P.LANGS, "detail"} and
                  {"all", "detail"} <= set(evidence) and row["first_batch"] in bundle_map,
                  "FIRST_PROOF")
        for key, source in evidence.items():
            P.require(isinstance(source, dict) and "at" in source, "FIRST_REF")
            source_batch = source.get("batch_id", row["first_batch"])
            P.require(source_batch in bundle_map, "FIRST_REF")
            attempt = _link_attempt(indexes, source_batch, source.get("seq"), "FIRST_REF")
            P.require(attempt["appid"] == appid and not attempt["error"] and
                      P.iso(attempt["finished"]) == source["at"], "FIRST_REF")
            if source_batch == row["first_batch"]:
                P.require(attempt["cohort"] == row["first_cohort"], "FIRST_REF")
            data = bundle_map[source_batch].body(attempt)
            if key == "detail":
                first_details[appid] = (source_batch, source["seq"])
                detail = P.details(data, appid)
                P.require(attempt["stage"] == "detail" and detail["type"] == "game" and
                          source.get("gate") == "eligible" and
                          source["release"] == detail["release_date"] and
                          P.type_gate(detail, date.fromisoformat(source["at"][:10])) == "eligible",
                          "FIRST_TYPE")
            else:
                counts = P.summary(data)
                P.require(attempt["stage"] == "review" and attempt["arg"] == key and
                          counts == source["counts"] and counts["total_reviews"] == row["first_" + key],
                          "FIRST_COUNTS")
        totals = [row["first_" + k] for k in P.LANGS]
        P.require(all((k in evidence) == (n is not None) for k, n in zip(P.LANGS, totals)) and
                  row["first_route"] == P.admission(*totals) and row["first_at"] ==
                  max(evidence[k]["at"] for k in ("detail", "all", row["first_route"])),
                  "FIRST_ROUTE")

    for r in db.execute("""SELECT d.*, a.appid AS admitted FROM details d
                           LEFT JOIN admissions a ON a.appid=d.appid ORDER BY d.appid"""):
        appid = r["appid"]
        attempt = _link_attempt(indexes, r["batch_id"], r["seq"], "DETAIL_REF")
        P.require(attempt["appid"] == appid and attempt["stage"] == "detail" and
                  not attempt["error"], "DETAIL_REF")
        P.require(r["checked_at"] == P.iso(attempt["finished"]), "DETAIL_REF")
        d = P.details(bundle_map[r["batch_id"]].body(attempt), appid)
        rel = d.get("release_date") if isinstance(d.get("release_date"), dict) else {}
        parsed = P.parse_release(rel.get("date"))
        P.require(r["app_type"] == d["type"] and r["release_raw"] == rel.get("date") and
                  r["release_iso"] == (parsed.isoformat() if parsed else None), "DETAIL_PROOF")
        if r["admitted"] is None:
            continue
        history = detail_history[appid]
        P.require(history[-1] == (r["batch_id"], r["seq"]), "DETAIL_REF")
        expected = _detail_lists(history, first_details[appid], bundle_map, indexes, appid, d)
        for key in ("developers", "publishers"):
            names = [tuple(x) for x in db.execute("""SELECT ordinal,name,batch_id,seq FROM companies
                      WHERE appid=? AND role=? ORDER BY ordinal""", (appid, key))]
            P.require(names == expected.get(key, []), "COMPANY_PROOF")
        for key in ("genres", "categories"):
            labels = [tuple(x) for x in db.execute("""SELECT ordinal,official_id,label,batch_id,seq
                       FROM classifications
                       WHERE appid=? AND kind=? ORDER BY ordinal""", (appid, key))]
            P.require(labels == expected.get(key, []), "CLASSIFICATION_PROOF")

    _check_texts(db, bundle_map, indexes)

    for r in db.execute("SELECT * FROM reviews ORDER BY appid,language"):
        attempt = _link_attempt(indexes, r["batch_id"], r["seq"], "COUNTS_EVIDENCE")
        P.require(attempt["stage"] == "review" and attempt["appid"] == r["appid"] and
                  attempt["arg"] == r["language"] and not attempt["error"], "COUNTS_EVIDENCE")
        P.require(r["measured_at"] == P.iso(attempt["finished"]), "COUNTS_EVIDENCE")
        P.require(P.summary(bundle_map[r["batch_id"]].body(attempt)) ==
                  dict(total_reviews=r["total"], total_positive=r["positive"],
                       total_negative=r["negative"]), "COUNTS_EVIDENCE")

    for s in db.execute("SELECT * FROM stage_status ORDER BY appid,stage,arg"):
        P.require(s["batch_id"] in bundle_map, "STATUS_REF")
        if s["status"] == "NOT_STARTED":
            P.require(s["seq"] is None and s["failure"] == "NOT_STARTED", "STATUS_REF")
        else:
            attempt = _link_attempt(indexes, s["batch_id"], s["seq"], "STATUS_REF")
            P.require(attempt["appid"] == s["appid"] and attempt["stage"] == s["stage"] and
                      attempt["arg"] == s["arg"] and
                      s["checked_at"] == P.iso(attempt["finished"]), "STATUS_REF")
            P.require((s["status"] == "OK") == (not attempt["error"]), "STATUS_REF")
            P.require(s["failure"] == attempt["error"], "STATUS_REF")
        if s["last_good_seq"] is not None:
            good = _link_attempt(indexes, s["last_good_batch"], s["last_good_seq"], "STATUS_REF")
            P.require(good["appid"] == s["appid"] and good["stage"] == s["stage"] and
                      good["arg"] == s["arg"] and not good["error"] and
                      s["last_good_at"] == P.iso(good["finished"]), "STATUS_REF")
        else:
            P.require(s["last_good_batch"] is None and s["last_good_at"] is None, "STATUS_REF")

    # Parse the same source page once per group, including historical inactive tags.
    rows = db.execute("SELECT * FROM tags ORDER BY appid,batch_id,seq")
    for (appid, batch, seq), group in groupby(rows, itemgetter("appid", "batch_id", "seq")):
        attempt = _link_attempt(indexes, batch, seq, "TAG_REF")
        P.require(attempt["appid"] == appid and attempt["stage"] == "html" and
                  not attempt["error"], "TAG_REF")
        stamp = P.iso(attempt["finished"])
        tags = P.html_tags_for_protocol(_bundle_protocol(bundle_map[batch]),
                                        bundle_map[batch].body(attempt), appid)
        for r in group:
            P.require(r["last_seen_at"] == stamp and r["tag"] in tags, "TAG_REF")
    # F10.2: only admitted titles own tag rows; an unadmitted title whose HTML was
    # fetched through retry_gap has a good stage_status but no tags, so restrict the
    # evidence loop to admissions exactly like the tags table itself.
    for r in db.execute("""SELECT s.appid,s.last_good_batch,s.last_good_seq FROM stage_status s
                            JOIN admissions a ON a.appid=s.appid
                            WHERE s.stage='html' AND s.last_good_batch IS NOT NULL
                              AND s.last_good_seq IS NOT NULL ORDER BY s.appid"""):
        attempt = _link_attempt(indexes, r["last_good_batch"], r["last_good_seq"], "TAGS_EVIDENCE")
        actual = [(x[0], x[1]) for x in db.execute("""SELECT tag_rank,tag FROM tags
                   WHERE appid=? AND active=1 ORDER BY tag_rank""", (r["appid"],))]
        good_bundle = bundle_map[r["last_good_batch"]]
        P.require(actual == list(enumerate(
            P.html_tags_for_protocol(_bundle_protocol(good_bundle),
                                     good_bundle.body(attempt), r["appid"]), 1)),
            "TAGS_EVIDENCE")

    for r in db.execute("SELECT * FROM aliases ORDER BY appid,origin,name"):
        P.require(r["batch_id"] in bundle_map and r["origin"] in ("directory", "appdetails"),
                  "ALIAS_REF")
        bundle = bundle_map[r["batch_id"]]
        if r["origin"] == "appdetails":
            attempt = _link_attempt(indexes, r["batch_id"], r["seq"], "ALIAS_REF")
            P.require(attempt["appid"] == r["appid"] and attempt["stage"] == "detail" and
                      not attempt["error"] and r["last_seen_at"] == P.iso(attempt["finished"]) and
                      r["first_seen_at"] <= r["last_seen_at"], "ALIAS_REF")
            data = P.details(bundle.body(attempt), r["appid"])
            P.require(data.get("name") == r["name"], "ALIAS_REF")
        else:
            item = bundle.catalog.get(r["appid"])
            attempt = indexes[r["batch_id"]].get(r["seq"]) if r["seq"] is not None else None
            P.require(item is not None and item.get("name") == r["name"] and
                      r["seq"] == item.get("seq") and attempt is not None and
                      attempt["stage"] == "catalog" and not attempt["error"] and
                      r["last_seen_at"] == P.iso(attempt["finished"]) and
                      r["first_seen_at"] <= r["last_seen_at"], "ALIAS_REF")

    for r in db.execute("SELECT DISTINCT batch_id FROM observations ORDER BY batch_id"):
        P.require(r["batch_id"] in bundle_map, "OBSERVATION_REF")


def check_links_series(db, bundle_map):
    """Structural and cross-package lineage checks for a cumulative schema-v2 database."""
    P.require(isinstance(bundle_map, dict) and bool(bundle_map), "SERIES_EMPTY")
    P.require(M._schema(db) == SERIES_SCHEMA, "SERIES_SCHEMA")
    P.require(db.execute("PRAGMA integrity_check").fetchone()[0] == "ok", "SQLITE_INTEGRITY")
    P.require(not db.execute("PRAGMA foreign_key_check").fetchall(), "SQLITE_FOREIGN_KEY")
    expected_ids, expected_obs, expected_requests = set(), 0, 0
    for bundle in bundle_map.values():
        expected_ids.update(s["appid"] for s in bundle.samples)
        expected_obs += len({(s["cohort"], s["appid"]) for s in bundle.samples})
        expected_requests += len(bundle.attempts)
    P.require({r[0] for r in db.execute("SELECT appid FROM registry")} == expected_ids,
              "SERIES_REGISTRY_IDS")
    P.require(db.execute("SELECT count(*) FROM requests").fetchone()[0] == expected_requests,
              "REQUEST_SIZE")
    P.require(db.execute("SELECT count(*) FROM observations").fetchone()[0] == expected_obs,
              "OBSERVATION_SIZE")
    P.require(db.execute("SELECT count(*) FROM registry").fetchone()[0] == len(expected_ids),
              "REGISTRY_SIZE")
    P.require(db.execute("SELECT count(*) FROM admissions").fetchone()[0] ==
              db.execute("SELECT count(*) FROM games").fetchone()[0], "GAME_SIZE")
    P.require(not db.execute("""SELECT appid FROM review_state WHERE count_state='NO_REVIEWS'
                              AND (total!=0 OR positive_rate IS NOT NULL)""").fetchone(), "ZERO")
    P.require(not db.execute("""SELECT appid FROM admissions WHERE
                    first_route='all' AND first_all<200 OR
                    first_route='english' AND coalesce(first_english,0)<100 OR
                    first_route='schinese' AND coalesce(first_schinese,0)<100""").fetchone(),
              "BAD_ADMISSION")
    check_lineage_series(db, bundle_map)
    indexed = (tuple(row) for row in db.execute("SELECT rowid,* FROM game_fts ORDER BY rowid"))
    P.require(list(indexed) == list(M.index_rows(db)), "FTS_CONTENTS")
    return {k: db.execute(f"SELECT count(*) FROM {k}").fetchone()[0] for k in TABLES}


def make_series_db(path, bundles):
    """Create a cumulative schema-v2 database from ordered verified archives."""
    ordered, bundle_map = _ordered_bundles(bundles)
    path = Path(path)
    P.require(not path.exists(), "EXISTING_DATABASE")
    db = sqlite3.connect(path)
    try:
        db.execute("PRAGMA synchronous=FULL")
        M.initialize(db, schema=SERIES_SCHEMA)
        for bundle in ordered:
            M.apply_bundle(db, bundle, reindex_after=False)
        # F5: one unified projection for pure v2 and mixed --s1-baseline series alike.
        _project_catalogs(db, ordered)
        M.reindex(db)
        with db:
            db.execute(GAPS_SQL)
        db.commit()
        return check_links_series(db, bundle_map)
    finally:
        db.close()


def prepare_series(root, ordered, bundle_map, code_commit):
    root = Path(root)
    P.require(not root.exists(), "OUTPUT_EXISTS")
    root.mkdir()
    csv_dir = root / "csv"
    csv_dir.mkdir()
    counts = make_series_db(root / DB, ordered)
    inventory = [file_record(root / DB, root, counts["games"], "SQLite; rows=games")]
    db = open_ro(root / DB)
    try:
        (root / DICTIONARY).write_bytes(dictionary(db))
        inventory.append(file_record(root / DICTIONARY, root, len(TABLES), "table_dictionary"))
        for table in TABLES:
            path = csv_dir / f"{table}.csv"
            n = write_table(db, table, path)
            P.require(n == counts[table], "EXPORT_COUNT")
            inventory.append(file_record(path, root, n, "csv"))
        table_hashes = rows_digest(db)
    finally:
        db.close()
    metadata = dict(
        source="Steam", task=SERIES_TASK, series_format=SERIES_FORMAT, schema=SERIES_SCHEMA,
        protocol=_series_top_protocol(ordered), series_id=series_id(ordered), build_commit=code_commit,
        generated_at=P.iso(time.time()),
        period=[P.iso(ordered[0].control["started"]), P.iso(ordered[-1].control["stopped"])],
        included_batches=[_batch_record(b, include_protocol=(_series_top_protocol(ordered) == "mixed"))
                          for b in ordered], records=counts,
        logical_sha256=table_hashes, files=inventory,
        scope="Local multi-batch accumulation only. No formal acceptance or release.")
    (root / MANIFEST).write_bytes(P.packed(metadata))
    checksum = B.file_sha(root / MANIFEST)
    (root / DETACHED).write_text(f"{checksum}  {MANIFEST}\n", encoding="utf-8", newline="\n")
    return checksum


def build_series(bundles, target_dir, code_commit):
    """Build a versioned cumulative release in staging, audit it, then move it into place.

    An existing target directory is never overwritten (``ALREADY_BUILT``).
    """
    P.require(isinstance(code_commit, str) and bool(re.fullmatch("[0-9a-f]{40}", code_commit)),
              "BUILD_COMMIT")
    ordered, bundle_map = _ordered_bundles(bundles)
    target = Path(target_dir)
    P.require(not target.exists(), "ALREADY_BUILT")
    target.parent.mkdir(parents=True, exist_ok=True)
    staging_root = Path(tempfile.mkdtemp(prefix="S4_series_", dir=target.parent))
    stage = staging_root / "series"
    try:
        sha = prepare_series(stage, ordered, bundle_map, code_commit)
        # F7b: release the first set of v2 shard ZIP handles before the independent audit
        # reopens every archive; closed BundleReaders stay reusable (lazy reopen).
        bundle_map = None
        for reader in ordered:
            if not isinstance(reader, _S1Baseline):
                reader.close()
        audit_series(stage, ordered, sha)
        stage.rename(target)
    except BaseException:
        shutil.rmtree(staging_root, ignore_errors=True)
        raise
    shutil.rmtree(staging_root, ignore_errors=True)
    return sha


def audit_series(target_dir, bundles, expected_manifest=None):
    """Independently audit a cumulative release against fresh streaming shard verification."""
    root = Path(target_dir)
    P.require(root.is_dir(), "SERIES_MISSING")
    ordered, bundle_map = _verified_series(bundles)
    try:
        actual = {p.relative_to(root).as_posix() for p in root.rglob("*") if p.is_file()}
        P.require(actual == _series_expected_files() | {MANIFEST, DETACHED}, "SERIES_FILES")
        P.require(all((root / f).resolve() == root.resolve() / f for f in actual), "LINK")
        checksum = B.file_sha(root / MANIFEST)
        P.require((root / DETACHED).read_text(encoding="utf-8").split() == [checksum, MANIFEST]
                  and (expected_manifest is None or expected_manifest == checksum),
                  "MANIFEST_HASH")
        m = P.parse_json((root / MANIFEST).read_bytes())
        P.require(isinstance(m, dict) and set(m) == SERIES_MANIFEST_KEYS, "SERIES_VERSION")
        top_protocol = _series_top_protocol(ordered)
        P.require(m["source"] == "Steam" and m["task"] == SERIES_TASK and
                  m["series_format"] == SERIES_FORMAT and m["schema"] == SERIES_SCHEMA and
                  m["protocol"] == top_protocol, "SERIES_VERSION")
        P.require(isinstance(m["build_commit"], str) and
                  bool(re.fullmatch("[0-9a-f]{40}", m["build_commit"])), "SERIES_VERSION")
        _compare_batches(m["included_batches"],
                         [_batch_record(b, include_protocol=(top_protocol == "mixed"))
                          for b in ordered], include_protocol=(top_protocol == "mixed"))
        P.require(m["series_id"] == series_id(ordered), "SERIES_VERSION")
        P.require(m["period"] == [P.iso(ordered[0].control["started"]),
                                  P.iso(ordered[-1].control["stopped"])], "SERIES_PERIOD")
        records = {f["file"]: f for f in m["files"]}
        P.require(len(records) == len(m["files"]) and
                  set(records) == _series_expected_files(), "SERIES_INVENTORY")
        for name, item in records.items():
            path = root / name
            P.require(path.stat().st_size == item["bytes"] and
                      B.file_sha(path) == item["sha256"], "FILE_HASH_" + name)
        db = open_ro(root / DB)
        try:
            counts = check_links_series(db, bundle_map)
            P.require(counts == m["records"] and rows_digest(db) == m["logical_sha256"],
                      "LOGICAL_HASH")
            P.require(records[DB]["rows"] == counts["games"] and
                      records[DICTIONARY]["rows"] == len(TABLES), "METADATA_COUNTS")
            P.require((root / DICTIONARY).read_bytes() == dictionary(db), "DICTIONARY")
            for table in TABLES:
                key = f"csv/{table}.csv"
                P.require(csv_matches(db, table, root / key) == records[key]["rows"] ==
                          counts[table], "CSV_SIZE_" + table)
        finally:
            db.close()
        return m
    finally:
        for reader in ordered:
            reader.close()


def rebuild_series(target_dir, bundles, manifest=None):
    """Rebuild the cumulative database from an empty file and compare to the release."""
    root = Path(target_dir)
    ordered, _ = _ordered_bundles(bundles)
    if manifest is None:
        P.require((root / MANIFEST).is_file(), "SERIES_MISSING")
        manifest = P.parse_json((root / MANIFEST).read_bytes())
    P.require(isinstance(manifest, dict) and set(manifest) == SERIES_MANIFEST_KEYS and
              manifest.get("schema") == SERIES_SCHEMA and
              manifest.get("series_format") == SERIES_FORMAT, "SERIES_VERSION")
    top_protocol = _series_top_protocol(ordered)
    P.require(manifest.get("protocol") == top_protocol, "SERIES_VERSION")
    P.require(manifest["series_id"] == series_id(ordered), "SERIES_VERSION")
    _compare_batches(manifest["included_batches"],
                     [_batch_record(b, include_protocol=(top_protocol == "mixed"))
                      for b in ordered], include_protocol=(top_protocol == "mixed"))
    scratch = L.BASE / "_scratch"
    scratch.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="S4_replay_", dir=scratch) as tmp:
        copy = Path(tmp) / DB
        counts = make_series_db(copy, ordered)
        db = open_ro(copy)
        try:
            P.require(counts == manifest["records"] and
                      rows_digest(db) == manifest["logical_sha256"], "REBUILD")
            for table in TABLES:
                csv_matches(db, table, root / "csv" / f"{table}.csv")
            P.require((root / DICTIONARY).read_bytes() == dictionary(db), "REBUILD_DICTIONARY")
        finally:
            db.close()
        sqlite_sha = B.file_sha(copy)
        return dict(logical_tables=len(TABLES), sqlite_sha256=sqlite_sha,
                    byte_identical=sqlite_sha == B.file_sha(root / DB))
