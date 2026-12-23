# Codex CLI 独立审核回执 · 阶段 5 · gpt-6.3-astra · high · 2026-12-23

> 由 `codex_worker.py --purpose review --deep` 调度；原始 JSON 见 `receipt_codex_high.json`，信封见 `raw_envelope.json`；以下正文为原件字段逐字转写，未改字。
> model=`gpt-6.3-astra` reasoning=`high` sandbox=`read-only` timeout=`1200s` run_id=`20261223T061244Z_e33f9229_r1` started=`2026-12-23T06:12:44Z` ended=`2026-12-23T06:16:03Z` eligible_for_prod_closure=`True`

**verdict**：`changes_required`

## summary

阶段 5 暂不宜整体验收。主要阻断为 v2 墙钟前跳可突破绝对授权截止时间、已登记批次补放时整片回滚失效，以及 catalog 恢复执行前缺少业务任务隔离检查。允许并行起草 6A 授权单，修复阻断并补齐离线回归后再提交用户签认。十档验速和现实体检主要读数成立，但验速规模未达标，不能据此确定全量排期。高段非英文回退 4.13% 应保留标红并由用户裁决。真实目录联网与 210k 全量验证可分别纳入后续授权探针和分段验收。维持 A1、B1、C1、D1 的工程方向。

## findings

### S5-01｜v2 剩余时间计算遗漏绝对授权截止时间｜severity=high blocking=True
- location: steam/ledger.py:315-349；steam/collect.py:89-90,434-438,624-631；steam/package.py:800-804；tests/test_production_collect.py:1136-1142
- evidence: 最小输入为 started=1000、mono0=500、配置窗口 600 秒、valid_until=1100、reserve=45，有效窗口为 100 秒。运行中墙钟前跳至 1101、单调钟为 510 时，left 仍返回 90，check_limits 返回 None，发送前检查也能通过。此时授权已过期，验包随后会因 TIME_BUDGET 或 GRANT_WINDOW 拒收。现有测试甚至明确要求墙钟只余 27 秒时仍允许调度。
- fix: 保留 5 秒回拨容忍，统一将 v2 有效剩余时间计算为 min(deadline-wall, window_s-(mono-mono0))，同时用于调度、预留、实际发送前检查和硬计时器。补测 valid_until 截短窗口、墙钟前跳跨过 reserve_seconds 和跨过 deadline 的情形，修正现有前跳测试预期。

### S5-02｜已登记批次补放缺失观察时无法保证整片原子回滚｜severity=high blocking=True
- location: steam/model.py:283-295,471-491,738-757；tests/test_incremental_series.py:706-746
- evidence: 先提交 register 和三条观察中的第一条，再执行 apply_bundle，并令第三条写入失败。register 在已有批次路径只执行 SELECT，with db 本身不会开启 SQLite 事务，第二条观察的 SAVEPOINT 因而成为最外层事务，RELEASE 时已经提交，第三条失败无法撤销第二条。现有测试仅覆盖首次登记，且在第二次 apply 进入真实保存点之前抛错。reindex_after 目前也在外层提交之后执行。
- fix: 在 register 之前显式建立覆盖整片的事务或外层 SAVEPOINT，并在异常时回滚整个作用域。保留独立 apply 的提交语义。增加已登记且部分观察存在的补放失败测试，使用真实数据库约束或触发器令后续观察写入失败。明确 reindex_after 的提交边界，若承诺整个调用原子化，应将索引刷新也纳入同一事务。

### S5-03｜catalog 批次在恢复调度前未验证零样本与纯目录任务约束｜severity=high blocking=True
- location: steam/collect.py:615-635；steam/ledger.py:375-412,675-712,715-762；steam/package.py:732-737；tests/test_scale_offline.py:1685-1701
- evidence: 正常 begin_batch 确实只创建目录任务。但对该账本调用现有 L.add_sample(db,'shard',[101]) 并提交后，配置摘要和 marker 均不变。run_batch 的恢复检查不会拒绝新增业务行，pick_many 和 reserve 仍可派发 review/all。当前 COHORT/MISSING_OR_EXTRA_JOB 防线位于封包验包阶段，发现问题时请求已可能发出。现有负例仅验证封包拒收。
- fix: 在 run_batch 持有独占锁并核验配置后、首次调度前，针对 catalog 检查 sample 为空且所有 jobs 均为合法目录任务。在 reserve 再检查当前任务的 stage、cohort 和 arg，阻止业务请求。增加污染账本恢复测试，断言注入 transport 的业务调用数为零。

### S5-04｜容忍小幅回拨后仍可能产生不可验收的时间记录｜severity=medium blocking=True
- location: steam/ledger.py:324-326,342-344,760-761,807,953-959；steam/collect.py:137-154,640；steam/package.py:624-627,800-804；tests/test_production_collect.py:1124-1132
- evidence: 现有测试允许 started=1000 时在 wall=995 继续运行。若 worker 已于 1000 启动，此时预留会写入 started=995，并把 last_wall 降至 995，违反验包所要求的批次和 worker 起点。另一最小情形是请求于 1010 开始，墙钟回拨 2 秒后于 1008.5 返回，attempt 直接记录该完成时间，验包必报 TIME_BUDGET。
- fix: 区分回拨容忍与证据时间顺序约束。保留 last_wall 高水位，禁止在墙钟早于批次或当前 worker 起点时派发。对在途完成时间倒序建立明确的异常停批及证据处理规则，不能把不可验包记录当正常成功。补测小幅回拨后的 reserve、finish、worker_stop、close-abandoned 和 seal_shard 全链。

### S5-05｜增量切片与显式 retry_gap 批号可冲突并留下部分计划｜severity=medium blocking=False
- location: steam/plan.py:470-493；steam/verify.py:257-272；tests/test_plan_ingest.py:888-958,1000-1044
- evidence: 历史库包含一款已准入且有 html 缺口的游戏，传入 batch_id='inc'、cohort='update'、shard_size=1、gap_filter={'stage':'html'}、retry_batch_id='inc-update-001'，两份计划会取得相同批号。CLI 先写子计划，再写补采计划时触发 PLAN_EXISTS，已有文件使同目录重试继续失败。
- fix: 生成计划后统一校验合并计划、全部子计划和 retry_gap 的 batch_id 唯一性。写入前预检全部目标路径，遇冲突在写出第一份文件前拒绝。补测 cohort、shard_size、gap_filter 和自定义 retry_batch_id 同时使用的情形。

### S5-06｜含空格的合法归档文件名无法通过自身侧边摘要校验｜severity=medium blocking=False
- location: steam/verify.py:66-76；steam/package.py:1241-1247,1325-1329；Steam_本机说明.md:108
- evidence: 以 'batch 01.zip' 为目标封包时，seal_shard 会合法写出摘要及完整文件名。open_v2_archive 对侧边全文调用 split()，得到三个字段，因 len(parts) != 2 报 DETACHED_HASH。多档清单又不能用单个显式摘要替代各自侧边。
- fix: 按封包端约定解析摘要和完整文件名，保留文件名内部空格，并统一处理侧边编码及格式错误。增加含空格文件名的 seal-shard、metrics-shard 和 archive-list 往返测试。

### S5-07｜302 体检报告混淆明细行数、分段比例与单片守卫触发条件｜severity=low blocking=False
- location: 过程记录/Steam_阶段5B现实数据形态体检报告_20261223.md:55-57,131；过程记录/Steam_阶段5B验收回执_20261223.md:43；过程记录/Steam_阶段4复盘裁决_20261223.md:22；_scratch/阶段5_20261223/reality_audit/http302_cases.csv:1-15；_scratch/阶段5_20261223/reality_audit/summary.json:1304-1314,1395-1402
- evidence: CSV 有 49 条数据行，其中 B6-C 的三款重复出现于 S1。仅按 adult_signal 判断时，低段合计为 2/6，B7 s1 单片为 2/3。两个比例都超过 20%，但数量均不足已登记的至少 3 款条件，不能据此断言正式单片守卫会误停。采用 age_gate_any 后历史零触发的结论成立。
- fix: 将明细说明改为 49 条批次与 AppID 组合、46 个全历史去重 AppID、57 次尝试。分别说明分段敏感性和单片双条件判定，删除仅凭这两款就会触发正式暂停守卫的表述。

## coverage

### reviewed
- steam/ 全部 11 个模块，重点核对事务与重放、目录投影、证据回查、Reader 生命周期、时间预算、调度与验包约束、增量及阶梯计划、指标公式和 CLI 参数。
- tests/ 全部 8 个测试文件的相关用例及阶段 5 新增回归。worktree_head 替换限于测试，BundleReader.body 计数包装调用真实读取实现。
- 阶段 5A、5B 验收回执及两份独立测试日志，分别记录 121、132 项测试，均 OK 且跳过 1 项。
- Steam_本机说明.md、阶段 4 复盘裁决、Neon 工程咨询回执、极小验证授权单及 Cookie 回执。固定六个 302 样本两臂均未获标签，对照成功，26 次请求符合所列预算。
- 现实体检报告、summary.json 与 13 份 CSV。交叉核对 842 页及 14,152 条标签、894 次成功详情、57 次 302、46 个不同 AppID、10/754 全库回退、5/121 高段回退、9 条媒体无文字缺口与 705 处定位记录。
- 十档验速附件与体检归档清单的批号、摘要及总请求数一致。三项耗时为 113.226、60.906、102.125 秒，重建结果记录 17 表一致、SQLite 字节一致。

### unreviewed
- 真实 catalog 联网启动、真实约 210k 全目录与约 75 片生产运行、阶段 6A 及后续联网执行。
- 原始 ZIP、临时 SQLite、Cookie 探针原始日志及浏览器采样的独立重放。

### limitations
- 遵守只读、禁命令、禁联网与禁读凭据边界。代码结论来自当前工作树静态审阅，未执行 Git 差异核验、单测或故障注入，所列最小复现为静态推导。
- 十档实测仅覆盖 858 款准入和 14,327 次请求，未达到 5,000 款和 25,000 次请求门槛，附件也未提供同规模改造前对照与峰值内存。28k 合成压测按设计跳过，现有结果仅支持该规模的功能与耗时判断。
- 体检正文分母来自 754 款临时验证库，区别于十档验速的 858 款。旧选择器比较采用标准库复刻，低段 S1 仅 58 款，均不宜外推全量。

## open_questions

- 〔待核〕用户是否将任一分片明显非英文回退率超过 3% 定为暂停复盘线，或允许分段披露后继续？建议 6A 两片分别报款数、字段数、媒体无文字缺口和正文重复率。
- 〔待核〕原定真实归档验速规模门槛是否允许顺延至后续已授权批次积累足量证据时补验？建议此前仅制定探针验收节奏，暂不锁定全量审计频率与排期。
