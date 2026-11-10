# RZAI 与 Microstructure 监测器

两个独立检测器只消费 Redis，不会向 PPro8 发起额外订阅。

## 启动

在项目根目录安装依赖：`py -m pip install -r requirements-detectors.txt`。
数据库连接使用 `DB_HOST/DB_PORT/DB_NAME/DB_USER/DB_PASSWORD`，默认本机 PostgreSQL，数据库 `ppro8_market_data`。
使用现有账号及其实际密码；也可通过各程序的 `--db-*` 参数配置。

```powershell
py -m rzai_scanner.live --file BL.txt --interval 1 --db
py -m microstructure.engine --file BL.txt --profile absorption --db
py -m microstructure.engine --file BL.txt --profile split --db
```

`py start_all.py` 现在默认启动原有 10 项及上述 3 个监测进程，共 13 项。
`--rzai-file BL.txt`、`--microstructure-file BL.txt` 可分别指定白名单。
`--no-rzai`、`--no-microstructure` 分别关闭对应监测器。
Hub 仍需单独启动。新监测器要求重启更新后的 Hub，以取得逐笔附带的报价时间。

未指定 `--db` 时使用本地 SQLite，仍会持久化，不是无状态运行。
可用 `--state-file path.sqlite3` 指定文件。不同回放、不同配置使用不同文件，避免混入实时状态。
同一检测器和 Profile 不要同时启动多份；吸收和拆单可独立并行运行。

## 数据与证据

- Redis 输入为 `ppro8:tos:{symbol}`，首次从保留流起点消费，随后恢复独立 Stream 游标。
- `trade_id` 优先使用输入字段；缺少时用 Redis Stream ID，不用同价同量去重。
- 成交时间使用 `market_time`，或 CSV 中明确提供的 `event_time`，不以接收时间猜测毫秒成交簇。
- `--tz` 默认 `Asia/Shanghai`，必须与 PPro8 的 MarketTime 设置一致；不能仅根据股票市场猜时区。
- 批内按成交时间和成交 ID 排序。跨批迟到数据跳过并计入 `late`，不修改已归档事件；因此严重乱序数据应导出 CSV 排序回放核对。
- 非法 Tick 跳过并计入 `invalid`；无有效行情时间不会触发检测。
- 每笔簇成员必须有自己的有效 Bid/Ask，价格在闭区间内。
- Hub 的 `bid_market_time` 和 `ask_market_time` 分别记录两侧报价更新的 MarketTime。
  Hub 按成交 MarketTime，从当时已经收到的 L1 中分别选择不晚于成交的最新两侧报价，
  避免较晚的 L1 先到、较早的成交后到时误用未来报价。每只股票每侧最多保留 256 次更新；
  若需要的历史已被淘汰，按缺少证据处理。跨午夜按收包日期附近的 MarketTime 日期匹配。
  Hub 的 `--market-tz` 默认 `Asia/Shanghai`，应与检测器 `--tz` 及 PPro8 配置一致。
  两侧报价时间均不得晚于成交；当前实现不设置报价年龄上限。
  缺少时间字段或只有未来报价，均按证据不足跳过，不读取最新 L1 Hash 代替历史盘口。
- 这是 Hub 收包时保存的历史报价证据，不是完整交易所 L1 历史重建；网络乱序可能造成漏报。
- `side` 使用簇最后一笔，`side_source` 保留为 feed 或 unknown，不推断机构意图。
- 证据 `raw_ticks` 最大 100 条，超过时保留前 50 + 后 50，并设置 `truncated`。

## RZAI 规则

1. WAKEUP：`[t-1800,t-5)` 成交量不超过 500，`[t-5,t]` 不少于 300。
2. PRICE_JUMP：最近 60 秒首末价涨幅至少 1%，且相邻成交最大向上单跳至少 0.5%。
3. FIXED_LOT：5ms、最多 10 笔原始成交、同价同量至少 5 笔、股数至少 50、总噪声最多 1 笔；
   或不超过 5 股的小单后出现至少 3 笔相同股数的大于 5 股成交。
   小单前缀模式的时间/笔数范围原方案未固定，此实现保守沿用 5ms/10 笔。
4. VOLUME_BURST：当前 `[t-300,t]` 成交量除以前面不重叠的 `[t-3900,t-300)` 历史总量 / 12，至少 10 倍。
   历史均值为零时不通过，不视为无限倍。

必须先通过 1 再检测 2，通过 2 后独立检测 3、4；2 通过的同一 Tick 可回扫事件起点后的历史证据。
所有阶段首次通过时间与证据成交时间分开保存。3、4 的先后不会导致 stage 倒退。
1 通过后的 TTL 默认 300 秒；2 通过后 TTL 默认 900 秒，不因新证据续期。
FINAL 和 EXPIRED 后冷却默认 300 秒。参数分别为 `--stage1-ttl`、`--stage2-ttl`、`--episode-cooldown-sec`。
空轮询也检查到期；补读历史流时按行情时间处理，避免用当前墙钟把历史事件提前过期。

从第一笔可用 Tick 开始建立历史覆盖：不足 30 分钟不触发 WAKEUP，不足 65 分钟不判断爆量。
这会保守地延迟启动后的信号，避免把缺失的历史误当作安静行情。
日切时关闭前日活动事件，重新积累日内历史。

## Microstructure 规则

- ABSORPTION 默认最大跨度 3000ms，至少 5 笔，总噪声最多 1 笔，无额外笔数上限。
- SPLIT 默认最大跨度 50ms，至少 5 笔，总噪声最多 1 笔，最多 10 笔原始成交。
- `--window-ms`、`--min-count`、`--min-size` 可调整配置，默认最小股数 1。
- 同价同量、时间跨度、成交笔数、噪声和逐笔报价过滤同时满足才输出。
- 同一持续簇的扩展输出 UPDATE，过期输出 EXPIRED；滑动窗口内的重叠后缀沿用原首笔锚点。

## 自动建表与恢复

指定 `--db` 时自动创建 `market_data` 及 5 张表：

| 程序 | 表 |
| --- | --- |
| RZAI | `rzai_state`、`rzai_event`、`rzai_final` |
| Microstructure | `microstructure_state`、`microstructure_event` |

两种 Profile 共享 Microstructure 表，通过 profile 字段隔离。
state 包含可查询的 symbol/profile/trade_date/status/stage 及完整恢复 payload。
event 包含 kind/event_time（Unix 秒）及证据 payload；payload 为 JSON 文本。
state、游标、append-only event 以及 FINAL 在同一事务中提交，重复事件键由唯一约束忽略。
重启恢复配置、历史 Tick、阶段首次时间、冷却和游标；配置不一致时拒绝复用 checkpoint。
PostgreSQL 中没有配置自动删除历史事件。状态历史在内存及 checkpoint 中按检测时间窗保留，
RZAI 最多保留约 70 分钟 Tick，活跃股票较多时需要关注内存、磁盘及轮询吞吐。
Redis 裁剪前已丢失的历史不能凭空恢复。

## CSV 回放

`--tick-map` 在本实现中表示含标准字段的 CSV 文件，不是列名映射配置。
必需列为 `symbol,trade_id,price,size,ts,market_time`（可用 `event_time` 替换 `market_time`）。
`ts` 为接收时间 Unix 秒，`event_time` 可为 Unix 秒或 ISO 日期时间。
Microstructure 还需 `bid,ask,bid_market_time,ask_market_time`，或用 `quote_time` 表示两侧共同的报价时间。
`side,side_source,trade_date` 可选。仅处理白名单内股票。

```powershell
py -m microstructure.engine --file BL.txt --profile split --tick-map ticks.csv --trade-date 2026-10-21 --state-file replay-split.sqlite3
py -m rzai_scanner.live --file BL.txt --tick-map ticks.csv --trade-date 2026-10-21 --state-file replay-rzai.sqlite3
```

回放按股票分组、按成交时间和 ID 排序；大文件会读入内存。
实时 stream 被拆成多批时，只保证批内排序，跨批迟到数据按上述规则跳过。

JSON 分块导出可先用以下命令核查旧版最新报价匹配与历史报价匹配的差异，生成
`audit.json`、可供 `--tick-map` 使用的 `ticks.csv` 和 `symbols.txt`：

```powershell
py audit_microstructure_replay.py D:\replay_exports\export_LITZ.BL_2026-10-27 --output logs\litz_microstructure_audit
```

核查工具使用默认检测阈值，逐笔按收包顺序重建可用 L1，再按成交时间重放。
它不写实时 Redis 或 PostgreSQL；导出中的 session/event_seq 用作合成成交 ID，不能当作
原 Redis trade_id 回填生产表。新 Hub 不会自动修正既有 Stream 或已落库信号。

## 验证

`py -m unittest discover -s tests -p test_tos_detectors.py -v`

覆盖阈值边界、噪声、笔数窗口、逐笔报价、方向、证据截断、串行门控、零历史均值、
TTL、不重复 FINAL、冷却、SQLite 重启和重复/迟到 Tick。
模式检测结果代表符合成交特征，不是对交易者意图或未来收益的确认。
