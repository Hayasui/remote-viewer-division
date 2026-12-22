# Steam 本机小样使用说明

本批为 `steam-local-20261222`，协议 `rv-s1-b0.1`，本机样本结构 `rv-steam-local-1`。只用于本机复核。全量、更新周期、正式发布接口和人签验收都未定。开工依据见 [签认与 R4](过程记录/阶段一规格_20261221.md)，本批进度和真实提交见 [回执](过程记录/Steam_本机批次回执_20261222.md)。

## 查找原文

从项目根目录使用 Windows PowerShell 运行下列离线命令。本次环境为 Python 3.15.2 和 SQLite 3.53.4，使用标准库和 FTS5，无需安装依赖。

```powershell
python -I -B -X utf8 steam/verify.py find --term "farm" --limit 5
python -I -B -X utf8 steam/verify.py audit
python -I -B -X utf8 steam/verify.py rebuild
python -I -B -X utf8 steam/verify.py metrics
python -I -B -X utf8 -m unittest discover -s tests -v
```

- `find` 先核本机包，再在默认游戏视图内搜索三段英文正文。按字面单词或短语查找，每个字段返回首处命中。结果有 AppID、字段、左右文、字符范围、批次、请求序号、JSON 路径和上次有效时间。字符范围以清洗后的 Unicode 码点从 0 起算，右端不含。界面语言请求为英文，未断言每段都是英文。
- `audit` 校验 ZIP、逐项参数、证据、批次清单、CSV、字典、SQLite、索引和定位。可用 `--archive-sha` 与 `--manifest-sha` 指定回执中的摘要，独立核对旁置摘要。出现 STOP 或非零退出码时保持现场，检查错误码，禁止沿用异常包。
- `rebuild` 完成上述核对后，从原包另建临时库，重放同一组观测并断言零新增，重建 FTS，再比全部表、CSV 和文件摘要。结束后移除自己的临时副本。原库保持不变。索引查找计时不含前置验包耗时。
- `metrics` 只读取归档，给出每阶段和每种评论语言的实测值、工时情景及重抽样读数。单元测试仅使用合成输入与临时目录。
- 如果只有归档并需要单独恢复，先核回执的 ZIP 摘要和源代码版本。仅在项目的正式小样路径不存在时，`python -I -B -X utf8 steam/verify.py build` 可从该归档生成一份隔离小样。已存在任何同名交付目录即拒绝覆盖。日常验证使用 `rebuild`。

## 文件与回查链

|文件|用途|
|---|---|
|[独立 SQLite](交付/Steam_本机小样_20261222/steam.sqlite)|只读查询主入口。默认游戏视图是 default_games，全部已准入游戏在 games|
|[分表 CSV](交付/Steam_本机小样_20261222/csv/) 和 [字段字典](交付/Steam_本机小样_20261222/字段字典.md)|含全部业务表和常用视图。UTF-8 BOM，空值为字面量 `\N`，含换行的文本须按标准 CSV 读取|
|[交付清单](交付/Steam_本机小样_20261222/manifest.json) 和 [实测指标](交付/Steam_本机小样_20261222/benchmark.json)|版本、文件、字节、SHA-256、行数、逻辑摘要、缺口、工时输入|
|[只读原包](归档/steam-local-20261222/steam-local-20261222.zip)|包含 manifest.json、目录原页、B0 计数投影、详情原响应、成功英文页、任务、样本与逐次脱敏请求。侧边 SHA256.txt 独立校验整包|
|`_scratch/steam-local-20261222/`|原始账本 ledger.sqlite、raw、events 及进程锁。一次性标记在其上一级。恢复和审计均不得删改或重置|

每个字段从 `texts.batch_id, texts.seq` 联接 `requests`，按 `member` 读原包成员并核 `member_sha256`。以 `source_pointer` 定位原始 JSON 内的英文 HTML。要回查历史名称或标签，使用各自的批次、序号以及首次见到与最后见到时间。评论保留总、正、负三项原始计数和接收报文摘要。评论正文、作者、请求头及错误页未保存，无法从计数复原原始整份评论报文。

## 只读 SQL 示例

用 SQLite 的只读模式打开小样。以下查询不会访问网络。

```sql
SELECT g.appid, g.name, t.field, t.verified_at, t.source_pointer, q.member,
       q.member_sha256, t.plain_text
FROM default_games AS g
JOIN texts AS t USING (appid)
JOIN requests AS q ON q.batch_id = t.batch_id AND q.seq = t.seq
WHERE g.appid = 413150 AND t.field = 'short_description';

SELECT g.appid, g.name, snippet(game_fts, -1, '[', ']', ' … ', 18) AS hit
FROM game_fts JOIN default_games AS g ON g.appid = game_fts.rowid
WHERE game_fts MATCH '{short_description about_the_game detailed_description} : "farm"'
ORDER BY rank LIMIT 5;

SELECT appid, stage, arg, status, failure, last_good_at
FROM gaps ORDER BY appid, stage, arg;

SELECT first_route, COUNT(*) AS admitted
FROM games WHERE first_cohort = 'random' GROUP BY first_route;
```

锚点首尾复查按 cohort 区分，同一 AppID 只保留一个游戏主键。估计候选率必须从 `observations WHERE cohort='random'` 按随机样本计算。历史目录修改时间只作证据，不能替代评论复扫。年龄、名称异常和抢先体验只作提示，软件疑点隔离默认视图。失败不清空最后好值，核 `stage_status` 和 `gaps` 判断时效。

## 施工边界与异常处理

本次唯一联网入口是固定授权的 `steam/collect.py`。目录鉴权只在本机进程内读取，直接向官方目录服务发送专用 HTTPS 请求头。其余请求匿名，不跟随跳转。只读进度命令为 `python -I -B -X utf8 steam/collect.py status`。关闭后剩余次数不结转，禁止再启。不得用删除账本、复制程序、回滚代码或修改系统时间重新取得预算。

封存仅在试跑终态、原采集源码未变、原包目标不存在时由本批施工执行。压缩包校验通过才从 .part 改为正式原包文件名。小样先在 _scratch 独立位置建库、校验、导出，全部通过才移入本机交付目录。异常暂存件予以隔离，原包与已验结果禁止覆盖。代码回退仅按回执选择已验证版本，数据回退单独按归档摘要执行，二者均不得触发联网。

## v2 分片与多批累积库（离线）

**首批原包接入（B6.1）**。默认仍按顺序接收 v2 分片。若要把首批原包作为基线，在 `build-series`、`audit-series` 和 `rebuild-series` 三条命令中都加 `--s1-baseline`，其余 `--archive` 仅列后续 v2 包，至少一份。不要把首批 ZIP 再传入 `--archive`。原包按已签 SHA-256 和原 v1 规则复验，不转换、不改写。新目标须为独立目录。

混合库保留每个原包的真实批号，首批无分片编号、配置摘要及计划摘要，清单中相应字段为空。完整目录按时间顺序与所有实际采样 ID 核对，目录名称可早于第一次采样。回查时按 `aliases` 中 `origin='directory'` 的批号和序号找目录页。未见保留旧值，不能据此判下架。首次准入证据显式保留原批号。

以下命令属于 B2–B4 的 v2 分片与多批系列工具，全部在本机离线运行，不访问网络、不读取凭据，也不改动原始账本与已有归档。执行前要求 git 工作树干净，输出中的 `script_commit` 是当场读取的真实 `git rev-parse HEAD`，不再写死旧提交号。旧命令 `seal`、`metrics`、`build`、`audit`、`rebuild`、`find` 与 `交付/Steam_本机小样_20261222/` 的用法和输出保持不变；下方新命令与旧小样互不影响。

```powershell
# 1. 计划：按目录 AppID 切全量分片，或检查一份已有 plan.json；加 --db 可产出增量/补采清单
python -I -B -X utf8 steam/verify.py plan --catalog plans\catalog_ids.json --shard-size 5000 --prefix full --out-dir plans
python -I -B -X utf8 steam/verify.py plan --plan plans\full-001.json
python -I -B -X utf8 steam/verify.py plan --db 交付\Steam_累积_<series_id>\steam.sqlite --catalog plans\catalog_ids.json --batch-id incremental --out-dir plans

# 2. 封存单个 v2 分片原包（只新建；已有同名目标或索引冲突即拒绝）
python -I -B -X utf8 steam/verify.py seal-shard --ledger _scratch\<batch_id> --target 归档\<batch_id>\<batch_id>.zip --index 归档\<batch_id>\<batch_id>.shards.jsonl

# 3. 校验单个 v2 分片并输出并发与吞吐指标
python -I -B -X utf8 steam/verify.py metrics-shard --archive 归档\<batch_id>\<batch_id>.zip

# 4. 多批累积：按时间顺序传入分片原包，建库、写清单、输出发布目录；已有目录拒绝覆盖
python -I -B -X utf8 steam/verify.py build-series --archive 归档\<batch1>\<batch1>.zip --archive 归档\<batch2>\<batch2>.zip --target 交付\Steam_累积_<series_id>

# 5. 独立审计（重新流式验每个分片并核对累积库、血缘、清单与全部 CSV/字典）
python -I -B -X utf8 steam/verify.py audit-series --archive 归档\<batch1>\<batch1>.zip --archive 归档\<batch2>\<batch2>.zip --target 交付\Steam_累积_<series_id>

# 6. 从空库按同一批有序分片重建，并与发布清单、CSV、字典与 SQLite 比对
python -I -B -X utf8 steam/verify.py rebuild-series --archive 归档\<batch1>\<batch1>.zip --archive 归档\<batch2>\<batch2>.zip --target 交付\Steam_累积_<series_id>
```

- `plan`：`--catalog` 指向 JSON 数组的 AppID 清单。默认按 `--shard-size` 切连续分片，`--seeds 1,2,4 --size <每组数量>` 生成 1/2/4 路基准抽样单，`--db` 读取上一版只读 SQLite 生成 `update`/`rescan`/`new` 与可选 `retry_gap` 清单。`--out-dir` 只新建计划文件，同名文件已存在即 `PLAN_EXISTS`；`--plan <文件>` 只校验规范 JSON 并回显摘要与条数。
- `seal-shard`：把已关闭的 v2 账本流式封为一个 `steam-batch-evidence-2` 分片 ZIP，并写 `<zip>.sha256` 侧边摘要与可追加索引。可加 `--shard-id`、`--shard-index`、`--shard-total`、`--index`、`--shard-limit`。目标、侧边摘要或临时 `.part` 已存在时报 `ALREADY_SEALED`，不覆盖、不留下半成品。
- `metrics-shard`：独立流式验包后输出该分片的并发档位、实测峰值并发、重叠次数、分通道有效响应率与错误计数。可加 `--archive-sha` 钉住整包摘要。
- `build-series`：按 `--archive` 出现顺序合入各分片原包。每个分片是独立批次，`batch_id` 必须唯一且时间不重叠；乱序报 `OUT_OF_ORDER`，同 `batch_id` 异摘要报 `BATCH_CONFLICT`。产物先在同级临时目录建库、逐表核对、独立审计，全部通过后才改名为目标目录；目标目录已存在报 `ALREADY_BUILT`，失败会清理临时件且不留下目标目录。未指定 `--target` 时默认写入 `交付\Steam_累积_<series_id>\`，`<series_id>` 形如 `steam-series-` 加 16 位十六进制，由有序的 `batch_id` 与 `archive_sha256` 稳定推导，同一组归档重复构建得到同一标识。本机施工与离线测试一律显式给临时目标，不写真实 `交付` 目录。
- 累积库结构为 `rv-steam-local-2`：在旧 `rv-steam-local-1` 基础上为 `registry` 增加可空列 `catalog_present` 与 `catalog_absent_since`，仅在合入含完整目录且终态 `DONE` 的批次后保守更新，未见只作疑似下架信号，不删库不改准入。`manifest.json` 记录 `schema`、`build_commit`、`series_id`、有序 `included_batches`（每项含 `batch_id`、相对归档路径 `archive`、`archive_sha256`、整包字节数、`period`、`mode`、`script_commit`、`config_sha256`、`shard_id`、分片序号与总数、`plan_sha256` 等）、各表行数 `records`、逻辑摘要 `logical_sha256` 与文件清单；`SHA256.txt` 旁置校验清单本身。发布目录包含 `steam.sqlite`、`字段字典.md`、`manifest.json`、`SHA256.txt` 与 `csv/` 下 17 份 CSV。
- `audit-series`：重新流式验每个分片原包，逐项核对 `batches`、`requests`、`admissions.first_evidence`、`details`、`companies`、`classifications`、`texts`、`reviews`、`tags`、`aliases`、`stage_status` 与 `observations` 的引用：每条记录都按自身 `(batch_id, seq)` 回到所属分片包核对原文、摘要与字段，不用单包序号猜测。随后核对全部表逻辑摘要、SQLite 完整性、FTS 内容、字典、CSV 逐行与清单文件哈希。`--manifest-sha` 可钉住清单摘要。分片缺失、乱序、摘要不符、清单或文件被改动分别以 `SERIES_BATCHES`、`OUT_OF_ORDER`、`BATCH_CONFLICT`、`MANIFEST_HASH`、`FILE_HASH_*`、`LOGICAL_HASH` 等错误码拒绝。
- `rebuild-series`：先执行与 `audit-series` 相同的独立审计，再在 `_scratch` 临时目录用同一批分片从空库重建，核对全部表逻辑摘要、17 份 CSV 逐行、字段字典与 SQLite 文件摘要，输出 `rebuilt.logical_tables`、`rebuilt.sqlite_sha256` 与 `rebuilt.byte_identical`；结束后自动移除临时副本，不改发布目录。
- 新命令成功时向标准输出打印一行规范 JSON 并退出 0；任何拒收打印 `STOP <错误码>` 并退出 2，现场保持原样。旧小样核验仍按上文 `audit`、`rebuild`、`metrics`、`find` 与固定双摘要执行。全量规模离线压测默认跳过，需要时显式设 `RV_RUN_SCALE_OFFLINE=1` 再运行单元测试，产物只写 `_scratch` 临时目录并自动清理。
