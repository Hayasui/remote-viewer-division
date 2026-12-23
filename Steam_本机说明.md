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

混合库保留每个原包的真实批号，首批无分片编号、配置摘要及计划摘要，清单中相应字段为空。完整目录的判定与投影不再区分是否带 `--s1-baseline`：凡存在无错误 `stage='catalog' AND arg='tail'` 尝试的批次（含混合基线首批，以及尾目录已确认但后续阶段撞 `CHECK`/`COUNT`/`TIME` 的非 `DONE` 批次）都按时间顺序参与目录投影与目录在位更新；`fetch_catalog=1` 但 tail 未成功的批次视为不完整目录：不调用目录在位快照、不改 `catalog_present`/`catalog_absent_since`，也不会让序列崩盘；但若它已抓到部分目录页，其自身采样 AppID（即使与此前完整目录批重叠）仍按时间顺序取该较晚目录页的 `directory_name`、`catalog_seq`、`catalog_row`、`last_modified`、`price_change_number` 与 `catalog_batch_id`，旧完整目录不会把这些新值倒写覆盖。投影与 `_check_directory_sources` 审计对完整/不完整两类分支完全同构。完整目录与所有已登记行按时间顺序核对，目录名称可早于第一次采样。回查目录字段以 `registry.catalog_batch_id` 与该行 `catalog_seq`、`catalog_row` 为准，指向该批原包目录页；`aliases` 中 `origin='directory'` 的批号和序号同样可回查目录页。未见保留旧值，不能据此判下架。首次准入证据显式保留原批号。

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

# 7. 严格离线结算滞留的未关闭账本（不联网、不读凭据、不要求授权窗口），再按需 seal-shard
python -I -B -X utf8 steam/verify.py close-abandoned --ledger _scratch\<batch_id>
```

- `plan`：`--catalog` 指向 JSON 数组的 AppID 清单。默认按 `--shard-size` 切连续分片，`--seeds 1,2,4 --size <每组数量>` 生成 1/2/4 路基准抽样单，`--db` 读取上一版只读 SQLite 生成 `update`/`rescan`/`new` 与可选 `retry_gap` 清单。`--db` 时可加 `--cohort update|rescan|new` 与 `--shard-size N` 按队列分别切片：产出有序标准 `rv-steam-plan-1` 子计划（`<batch_id>-<cohort>-<NNN>`，ordinal 从 1 起，顶层 `shards` 数组，此时 `incremental` 为 null），缺省仍为旧合并计划且输出形状不变；非法参数报 `COHORT`/`SHARD_SIZE`。`--out-dir` 只新建计划文件：写盘前先预检本次要写出的全部目标路径（合并计划、全部切片子计划、`retry_gap` 计划以及全量/阶梯/基准多计划），任一目标已存在即在写出第一份文件前报 `PLAN_EXISTS`，不留部分计划；`plan_incremental` 产出后统一校验合并计划、全部子计划与 `retry_gap` 的 `batch_id` 两两不重复，显式 `--retry-batch-id`（或默认 `<batch_id>-gaps`）与子计划/合并计划批号冲突时报 `BATCH_CONFLICT`，同样不写出任何文件。`--cohort`、`--shard-size`、`--gap-filter` 与自定义 `--retry-batch-id` 可同时使用。写盘预检另把全部目标文件名按 `os.path.normcase` 折合后判重（阶段 5D）：Windows 等大小写不敏感文件系统上仅字母大小写不同的两个目标（如切片子计划 `inc-update-001.json` 与自定义 `retry_batch_id="INC-UPDATE-001"` 的 `INC-UPDATE-001.json`）在写出第一份文件前即报 `BATCH_CONFLICT`，目录不留半成品；折合后不冲突的大小写差异批号照常按各自原样文件名写出。`--plan <文件>` 做完整结构校验（规范 JSON、字段、cohort、序号连续性、AppID 唯一、汇总字段，含 `retry_gap` 与 `bench`）并回显摘要与条数，拒收码与 `collect.py` 的计划校验一致。
- `seal-shard`：把已关闭的 v2 账本流式封为一个 `steam-batch-evidence-2` 分片 ZIP，并写 `<zip>.sha256` 侧边摘要与可追加索引。侧边摘要按 `<64位小写sha256>`＋两个空格＋完整归档文件名＋换行写出（`package.sidecar_bytes`），文件名内部空格原样保留。可加 `--shard-id`、`--shard-index`、`--shard-total`、`--index`、`--shard-limit`。目标、侧边摘要或临时 `.part` 已存在时报 `ALREADY_SEALED`，不覆盖、不留下半成品。计划摘要非空时优先读取并校验账本目录内写一次的 `plan.json`，缺失时才回退 `cfg.plan_path` 的外部计划文件。验包对 `rv-steam-plan-1` 计划同时做完整结构校验，并逐行核对计划 `items` 与 `index/sample.jsonl` 的 `(cohort, ordinal, appid, force_full, target_stages)` 等价（按多重集合比较），不一致报 `PLAN_MISMATCH`。
- `metrics-shard`：独立流式验包后输出该分片的并发档位、实测峰值并发、重叠次数、分通道有效响应率与错误计数。可加 `--archive-sha` 钉住整包摘要。`concurrency` 块的 `batch_seconds`、`span_seconds` 与各通道 `span_seconds` 已扣除多 worker 间的暂停间隔（与 `estimate.pause_overlaps` 同口径），新增 `pause_seconds` 单列；`active_seconds` 等既有字段保留。错误按类拆分：`item_failed`、`item_error_counts`、`item_failure_ratio` 只统计单品阶段（`stage != "catalog"`）的 `HTTP_302`、`HTTP_404`、`DETAIL_UNAVAILABLE`，`system_failed` 为其余失败，`errors`/`error_counts` 仍为全量。另新增只读片间闸门汇总键（不改旧键）：`executed_jobs` 为 `state != 'queued'` 的任务数；`residual_system_jobs` 为终态 `failed`/`wait` 且（无末次尝试，或末次尝试为 `catalog` 阶段，或末次尝试错误不属于 `ITEM_ERRORS`）的任务数（重试成功或恢复成功的 `ok` 不计，停批仍未恢复的 `INTERRUPTED` 计入，单品异常任务不计；`catalog` 阶段即使错误码是 `HTTP_302`/`HTTP_404` 也计入），`residual_system_ratio = residual_system_jobs / executed_jobs`；`html_attempts` 为 `stage='html'` 的尝试数，`html_302` 为其中 `error='HTTP_302'` 的尝试数，`html_302_ratio = html_302 / html_attempts`；`store_item_failure_ratio = item_failed / lanes.store.attempts`（store 通道含 `detail` 与 `html`）；阶段 5A 另增只读键 `non_302_item_failure_ratio = (item_failed - html_302) / lanes.store.attempts`，用于把非 302 单品异常监控与 `html_302` 解耦。分母为 0 时比率为空，旧键名称与公式不变。`system_failed` 是尝试级「非单品失败」计数（含已恢复重试与 `INTERRUPTED`），不能替代任务级 `residual_system_ratio` 作系统残余失败率闸门。
- `close-abandoned`：严格离线结算滞留账本，不联网、不读凭据、不检查授权时间窗。对状态未关闭的 v2 账本在独占锁内先恢复（无事件文件的在途尝试记为 `INTERRUPTED`，`finished` 钳位到不晚于 `control.deadline` 且不早于该尝试 `started`），再按 `halt_reason` 保留已落盘的终态：已落盘 401/403/429 或阻断类错误的账本以 `BLOCKED` 关闭（优先于其他一切终态）；否则账本中已有 `CLOCK_INVERSION` 记录的（阶段 5C 起在途完成时刻早于自身预留起点时落盘）以 `CLOCK` 关闭；否则已触发系统连错、目录二次失败或单品熔断的以 `CHECK` 关闭；以上都没有才以 `TIME` 关闭。以上终态均使其可直接 `seal-shard` 并通过 `verify_bundle`。结算时刻不取命令当刻墙钟，而取 `settled = max(min(now, deadline), last_wall, max(workers.ended))`（无已结束 worker 时用 `started`；其中 `deadline`/`last_wall` 取自 `restore` 提交已落盘孤儿事件后的最新 `control` 行，避免墙钟倒拨时 `stopped` 早于孤儿事件 `finished`）作为新 worker 的起止与 `control.stopped`，因此晚结算不会晚于下一分片开始、也不会把人工延迟计入 `batch_seconds`。返回 JSON 附 `settled`。已关闭账本原样返回 `changed=false`；没有该批次的 `marker` 也能结算，`marker` 不被改动。
- `build-series`：按 `--archive` 出现顺序合入各分片原包。每个分片是独立批次，`batch_id` 必须唯一且时间不重叠；乱序报 `OUT_OF_ORDER`，同 `batch_id` 异摘要报 `BATCH_CONFLICT`。产物先在同级临时目录建库、逐表核对、独立审计，全部通过后才改名为目标目录；目标目录已存在报 `ALREADY_BUILT`，失败会清理临时件且不留下目标目录。未指定 `--target` 时默认写入 `交付\Steam_累积_<series_id>\`，`<series_id>` 形如 `steam-series-` 加 16 位十六进制，由有序的 `batch_id` 与 `archive_sha256` 稳定推导，同一组归档重复构建得到同一标识。本机施工与离线测试一律显式给临时目标，不写真实 `交付` 目录。
- 累积库结构为 `rv-steam-local-3`：在 `rv-steam-local-2`（`registry` 的 `catalog_present`、`catalog_absent_since`）基础上再增加可空列 `catalog_batch_id`，记录该行 `directory_name`、`catalog_seq`、`catalog_row` 真正来自哪一批的目录页或目录快照，消除跨批 `(batch_id, catalog_seq)` 错指与空白目录名断链；空白目录名不写 `aliases` 但仍保留来源批号。`catalog_present` 仅在合入目录完整（存在无错误 tail 尝试）的批次后保守更新，未见只作疑似下架信号，不删库不改准入。`rv-steam-local-2` 与 `rv-steam-local-1` 库结构仍可被读取与校验，v1 旧小样命令与输出不变；冻结交付的 `交付\Steam_累积验证_20261222\` 是 `9fceaed` 基线的 `rv-steam-local-2` 产物，不拿新代码复跑或覆盖。`manifest.json` 记录 `schema`、`build_commit`、`series_id`、有序 `included_batches`（每项含 `batch_id`、相对归档路径 `archive`、`archive_sha256`、整包字节数、`period`、`mode`、`script_commit`、`config_sha256`、`shard_id`、分片序号与总数、`plan_sha256` 等）、各表行数 `records`、逻辑摘要 `logical_sha256` 与文件清单；`SHA256.txt` 旁置校验清单本身。发布目录包含 `steam.sqlite`、`字段字典.md`、`manifest.json`、`SHA256.txt` 与 `csv/` 下 17 份 CSV。
- `audit-series`：重新流式验每个分片原包，逐项核对 `batches`、`requests`、`admissions.first_evidence`、`details`、`companies`、`classifications`、`texts`、`reviews`、`tags`、`aliases`、`stage_status` 与 `observations` 的引用：每条记录都按自身 `(batch_id, seq)` 回到所属分片包核对原文、摘要与字段，不用单包序号猜测。随后核对全部表逻辑摘要、SQLite 完整性、FTS 内容、字典、CSV 逐行与清单文件哈希。`--manifest-sha` 可钉住清单摘要。分片缺失、乱序、摘要不符、清单或文件被改动分别以 `SERIES_BATCHES`、`OUT_OF_ORDER`、`BATCH_CONFLICT`、`MANIFEST_HASH`、`FILE_HASH_*`、`LOGICAL_HASH` 等错误码拒绝。
- `rebuild-series`：先执行与 `audit-series` 相同的独立审计，再在 `_scratch` 临时目录用同一批分片从空库重建，核对全部表逻辑摘要、17 份 CSV 逐行、字段字典与 SQLite 文件摘要，输出 `rebuilt.logical_tables`、`rebuilt.sqlite_sha256` 与 `rebuilt.byte_identical`；结束后自动移除临时副本，不改发布目录。
- **阶段 5A 新增归档输入与摘要约定（2026-12-23）**：`build-series`/`audit-series`/`rebuild-series` 支持 `--archive-list <文件>`（一行一个归档，忽略空行与 `#` 开头整行，不做行内注释剥离，相对路径相对清单所在目录解析），与 `--archive` 互斥（混用报 `ARCHIVE_ARGS`），顺序即系列顺序；缺清单/不可读报 `ARCHIVE_LIST`。`open_v2_archive` 对每个 v2 归档要求显式摘要（单档 `--archive-sha`）或同名 `.sha256` 侧边文件，两者都缺报 `ARCHIVE_DIGEST`（不再静默自算放过）；侧边摘要按封包端约定解析（`package.parse_sidecar`：64 位小写十六进制摘要、恰好两个空格、完整文件名，可选一个结尾换行，文件名内部空格原样保留），`metrics-shard` 与 `build-series`/`audit-series`/`rebuild-series` 经 `--archive` 或 `--archive-list` 读取含空格文件名的合法归档时用同一约定；侧边非 UTF-8、分隔符或摘要格式错、空文件名、文件名与归档 basename 不符统一报 `DETACHED_HASH`；多档同时给单个 `--archive-sha` 报 `ARCHIVE_ARGS`。
- **阶段 5B 新增纯目录快照批与静态阶梯切片（2026-12-23）**：`batch.MODES` 增 `mode="catalog"`：必须 `fetch_catalog=true`、`include_anchors=false`、`plan_path=null`、`plan_sha256=null`（违反 `CONFIG_CATALOG`）；无计划、无 `plan.json`、0 个 sample/业务 job，只跑 `catalog/page`→`tail` 自然 `DONE`；`seal-shard`/`verify_bundle`/`metrics-shard`/`report.metrics` 可读，目录快照批可与正常 v2 分片按时间序 `build-series`/`audit-series`/`rebuild-series` 兼容（自身不写业务表，只经既有目录投影提供 `directory_*`/`catalog_batch_id`/`catalog_present`），含样本或非目录 job 分别按 `COHORT`/`MISSING_OR_EXTRA_JOB` 拒收；阶段 5C 起 `collect.run_batch` 在持有独占锁、核验配置之后与恢复/首次调度之前对 catalog 账本再执行同一约束（`ledger.require_catalog_only`：`sample` 必须为空，全部 `jobs` 必须是 `cohort='catalog'`、`stage='catalog'`、`arg` 为 `page` 或 `tail`、AppID 为非负整数的合法目录任务，否则分别拒跑 `COHORT`/`MISSING_OR_EXTRA_JOB`，`transport` 调用为零、账本状态保持原样），`ledger.reserve` 按 `jobs` 表权威行再核验当前任务的 `stage`/`cohort`/`arg`（catalog 模式下不合法即 `MISSING_OR_EXTRA_JOB`，不产生预留）。`steam.plan.parse_ladder("0.05:1200,0.25:2000,0.65:3000,1.0:4500")` 与 `plan_ladder_shards(catalog_ids, ladder, *, batch_prefix="ladder")` 按排序去重目录、以精确有理数 `ceil(N×upper_fraction)` 分带，每带按自身 `appids_per_shard` 切为标准 `rv-steam-plan-1` `kind=mode="shard"` 子计划（全局 `batch_id="<prefix>-<NNN>"`、`shard_index/shard_total/shard_size/catalog_total/count/first_appid/last_appid` 及 `ladder_index/ladder_band_total/ladder_upper_fraction`）；`verify.py plan --catalog <json> --ladder "..." [--prefix] [--out-dir]` 输出 `kind="ladder-shards"` 与 `plans` 摘要（给 `--out-dir` 时写出计划文件），错误码 `LADDER_FORMAT`/`LADDER_FRACTION`/`LADDER_SIZE`/`LADDER_CONFLICT`；缺省 `--shard-size`/`--db` 路径与输出形状不变。`protocol.StorePage` 文档注释已按实际行为校正（不滤可见性、`+` 无特殊排除、仅 `popular_tags` div 内 `<a class="app_tag">`、最多前 20 个非空、重复由 `store_tags` 拒收），解析逻辑未改。
- 新命令成功时向标准输出打印一行规范 JSON 并退出 0；任何拒收打印 `STOP <错误码>` 并退出 2，现场保持原样。旧小样核验仍按上文 `audit`、`rebuild`、`metrics`、`find` 与固定双摘要执行。全量规模离线压测默认跳过，需要时显式设 `RV_RUN_SCALE_OFFLINE=1` 再运行单元测试，产物只写 `_scratch` 临时目录并自动清理。

## B7 前离线修补的采集口径（2026-12-22 阶段 2 默认值）

以下只作用于 v2 账本在线采集与验包，v1 旧小样路径不变；阈值均为工程默认值，**可在 B7 授权单调整**。

- **单品异常与系统故障分离**：`ledger.ITEM_ERRORS = ("HTTP_302", "HTTP_404", "DETAIL_UNAVAILABLE")`，只适用于单品阶段（`stage != "catalog"`）。目录请求（`stage == "catalog"`）仍按原规则：首次失败进入 30 秒后唯一重试，第二次目录尝试仍失败即 `CHECK`；目录 302 不因本条而改变。
- **单品异常一次即终态**：单品阶段命中上述三类错误时 `try_no=1` 即把任务置 `failed`，不进入 `wait`/`due`，不做 30 秒后的第二次自动重试，不增加 `pending`。仍不跟随跳转，事件只记固定错误码，继续**不记录 302 `Location`**，不新增脱敏路径字段。
- **独立单品熔断**：`ledger.ITEM_BREAKER_CONSECUTIVE = 8`。同一批内按完成顺序（`finished DESC, seq DESC`）连续 8 次单品异常即 `CHECK`。一次成功或任何非单品异常的完成（含系统错误、5xx、传输错误）打断该连续计数；`INTERRUPTED` 不参与该计数（既不计数也不打断；在混合并发分片中 `review` 连续成功也会打断全局连错，单通道 302 飙升由片间 `html_302_ratio` 闸门兜底）。验包对新账本按新口径核对任务状态：单次单品异常对应的任务为 `failed`；同时向后兼容未升版 `steam-batch-evidence-2` 的旧 v2 原包（如 B5 c2/c4、B6-C）：`try_no=1` 单品异常且 `job.state='wait'` 的历史归档仍可通过验包，但 `DONE` 不得含 `wait`、`pending` 必须精确等于 `queued+wait` 等一致性检查保持不变，新采集仍写 `failed`。
- **系统故障连续 3 错**：`halt_reason` 统计连续 3 错时排除本地 `INTERRUPTED` 结算与单品异常；401/403/429 与 `CHALLENGE`、`SECRET_GUARD`、`TLS`、`CREDENTIAL`、`INTERNAL` 仍立即 `BLOCKED`；传输、超时与 5xx 等其余系统错误连续 3 次仍 `CHECK`。
- **并发阻断竞态（阶段 5D 加锁与完成时刻钳位）**：`work_batch` 内以 `collect._DispatchGuard` 把共享 `threading.Event`（`stop_dispatch`）与共享高水位 `max_reserved`（本批已发布的最新预留起点）放在同一把 `threading.Lock` 下；锁只包住临界区，不跨传输调用，并发请求仍并行。主线程在同一临界区内检查 `stop_dispatch`、取 `started`、核验 `dispatch_floor`（墙钟低于下限即跳出本波次，不调用 `reserve`）并更新 `max_reserved = max(max_reserved, started)`，出锁后才 `reserve` 与提交；置位后不再 `reserve`，保证所有已发请求的 `started` 不晚于阻断完成时刻。工作线程收到 401/403/429 或 `BLOCK_ERRORS` 类错误（含异常路径的 `CHALLENGE`/`TLS`/`CREDENTIAL`/`INTERNAL` 等）时在同一把锁内先置位 `stop_dispatch`、再取完成时间，并取 `completed = max(time.time(), max_reserved)`（向上钳位到已发布预留高水位；预留起点均取自刚通过窗口检查的 `started`，钳位后的 `finished <= deadline` 仍成立）：**真实阻断码（`http=429`、`error='HTTP_429'` 或阻断类错误码）原样落盘，不再因回拨使完成时刻早于自身预留起点而改写成 `CLOCK_INVERSION`**；并发 ≥2 时较早请求的阻断完成时刻因此不早于任何已发布预留的 `started`，账本可正常 `seal-shard` 并通过 `verify_bundle`（不再报 `REQUEST_AFTER_BLOCK`），`halt_reason` 仍先判 `BLOCKED`，`metrics-shard` 的 `rate_limited`、`first_block_at` 保留真实阻断读数。非阻断结果（200 与非阻断类错误）完成时刻早于自身预留起点的仍按 `CLOCK_INVERSION` 结算。若某工作线程在阻断前已被预留并提交、但真正进入传输前发现该事件已置位，则**不再发起外部请求**，直接按崩溃恢复同形的本地结算记一条 `error='INTERRUPTED'`、`http` 为空、无响应体、无 `Location`（首次尝试任务回 `wait` 可重试，第二次则 `failed`），完成时刻早于自身预留起点时只钳位到该起点，仍可正常封包与验包；该记录不计入系统连错与单品熔断。
- **未开始不毁旧状态**：`NOT_STARTED`（任务排队但从未发送）在 v2/v3 库中不覆盖既有 `stage_status`，不把存量游戏 `texts.missing_latest` 置 1，不把已有 `registry` 行的 route/type_gate/decision/next_queue 降级；首次出现的未开始项仍记 `decision='not_started'`、`next_queue='new'`，`plan_incremental` 会把仍在目录内的这类行重新并入 `new` 队列。
- **片间闸门不在在线循环**：系统残余失败率 ≤1%、HTML 302/单品失败率 ≤10%、磁盘与封包指标属阶段 4 的离线检查，不写进 `collect.py`。以上阈值只在 `steam/ledger.py` 常量与本说明维护，调整时同步单测。
- **v2 墙钟回拨容忍与证据时间顺序（阶段 5A，5C 修订，5D 补充）**：生产 v2 账本仅当墙钟比 `last_wall` 回拨超过 `ledger.CLOCK_TOLERANCE = 5.0` 秒或单调钟倒走才判 `CLOCK`。v2 有效剩余时间统一为 `min(deadline - wall, window_s - (mono - mono0))`（`deadline = started + window_s`，`window_s` 已在建批时被 `valid_until` 截短），调度、`reserve`、`get_once` 发送前检查与硬定时器都用这一口径：授权截止时间截短窗口，墙钟前跳跨过 `reserve_seconds` 或 `deadline` 即按 `TIME` 停批。`last_wall` 为只升不降的高水位（`reserve` 与 `finish` 都取 `max`）；派发要求当前墙钟不早于批次起点、当前 worker 起点与 `last_wall`（`ledger.dispatch_floor`）：`work_batch` 在墙钟低于该下限时等待而不预留，`reserve` 直接以 `CLOCK` 拒绝；该下限等待只在仍有在途请求或待办任务（`inflight` 非空或 `pending > 0`）时生效（阶段 5D）：任务已清空且 `pending == 0` 时循环不再等墙钟追平，直接进入收尾判断（`mode=="sample" and fetch_catalog` 的 anchor 补样分支，或正常收尾 `DONE`），回拨后既不空等也不会因等待跨过 `reserve_seconds` 把本应 `DONE` 的批次拖成 `TIME`。`worker_start` 不早于批次起点与 `last_wall`（阶段 5D：回拨后 `resume` 的 worker 起点钳位到二者较大值，使 `report.metrics` 的 `resume[].pause_seconds` 不为负）；`worker_stop` 写入的 `ended` 与 `control.stopped` 不早于 worker 起点及 `last_wall`。在途的非阻断请求完成时墙钟早于该尝试自身 `started` 的倒序不记为成功证据：`attempt` 丢弃响应体、`result` 与传输摘要，按预留起点落一条零长度 `error='CLOCK_INVERSION'` 异常记录（无 `artifact`/`bytes`/`sha256`，任务回可重试 `wait` 或 `failed`），`halt_reason` 随即以 `CLOCK` 停批；本地 `INTERRUPTED` 结算若早于自身预留起点只钳位到该起点并保留 `INTERRUPTED` 语义；真实阻断类结果按上条「并发阻断竞态」保留原错误码并钳位到预留高水位，不改写成 `CLOCK_INVERSION`；`finish` 对 v2 拒绝 `finished` 早于尝试 `started` 或批次 `started` 的事件（`TIME_ORDER`，拒收时不写入任何行）。旧 v1 S1-local 账本保持原 1 ms 严格行为不变。
- **合批写入的原子边界（阶段 5C）**：`model.apply_bundle` 在调用 `register` 之前显式开启最外层事务（`BEGIN IMMEDIATE`），覆盖已登记登记表（该路径 `register` 只读）、全部观察的嵌套 `SAVEPOINT` 与可选 `reindex_after` 的 FTS 刷新：任何一步失败（包括数据库约束/触发器拒绝后续观察或索引刷新失败）整次调用回滚，先前已提交的观察与登记既不被回退也不被污染，也不留下部分分片；独立 `model.apply` 与 `model.reindex` 仍各自提交。
