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
