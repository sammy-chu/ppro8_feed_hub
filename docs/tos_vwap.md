# TOS 实时 VWAP

默认启动模式现为数据库分钟K线及三层状态，请以 [分钟K线模式说明](vwap_kline.md) 为准。以下为 `--source tos` 旧逐笔模式的说明。

## 市场状态指标

页面区分“确认中”和“过渡状态”：只有候选为平衡/向上失衡/向下失衡且条件持续不足60秒时显示“确认中”。未满足三类条件的 transition 根据指标显示“偏多整理”“偏空整理”“双向整理”或“多空分歧”，并在判定依据列展示未满足的条件。这些是过渡状态的说明标签，没有修改分类阈值，也不强行将价格在VWAP上方等同于向上失衡。

页面新增价格偏离 Z、标准化斜率 S（每分钟）、观察窗口上方/下方占比、VWAP 有效穿越次数、±1σ 内占比、条件持续秒数、有效样本数及市场状态。

实际 TOS 成交按 hub 的 ts 每 5 秒桶最多取首个有效样本；无成交不补点。每个样本与当时的 VWAP/σ 比较，穿越缓冲为 `max(0.1σ, tick_size)`。默认 tick_size=0.01，可用 `--tick-size` 调整；同一列表应使用合适的价格单位。缓冲区内为中性，上方/下方占比分母均为全部有效样本，两者不一定合计 100%。穿越统计忽略中性点，仅在上、下侧实际切换时计数。

Z=`(采样成交价−同期VWAP)/同期σ`；S=`同期VWAP斜率/同期σ`。默认观察最近 900 秒（15 分钟），至少 24 个真实采样点、跨度至少窗口的 80%（默认720秒），相邻采样空档不超过 120 秒，并且 σ>0、斜率可用。与原5分钟严格筛选相比，允许较稀疏的真实成交，不补点。

初始分类阈值（未经历史回测）：

| 状态 | 条件 |
| --- | --- |
| 向上失衡 | S≥0.03，上方占比≥80%，Z≥0.3 |
| 向下失衡 | S≤−0.03，下方占比≥80%，Z≤−0.3 |
| 平衡 | abs(S)≤0.02，上方占比35%–65%，穿越≥3次，±1σ内占比≥60% |
| 过渡/待确认 | 其他情况，或候选条件持续不足60秒 |
| 数据不足 | 样本不足、σ为0、斜率不可用、窗口外，或最近采样超过配置过期时间（默认120秒）未更新 |

所有分类均需候选条件连续维持至少 60 秒后确认，页面的“条件持续”表示该候选条件持续的时间。默认至少需约12分钟有效观察，再加候选条件的60秒确认。升级前只有5分钟历史时会继续积累，不能凭空补齐过去样本。悬停状态查看原因。它识别价格趋势形态，不代表主动买卖盘失衡。

采样历史及候选状态随原 Redis Hash 一起持久化，重启续算、会话切换重置。旧 VWAP 累计值保留，新增指标从升级后的真实成交开始预热。页面原有基础指标完整过滤和每页100只继续生效；新增指标预热期间、状态缺失、采样过期或窗口外的股票在接口端过滤，不再传到页面。仅返回平衡、向上失衡、向下失衡及过渡状态。Z/S 为最近采样成交口径，最新价列仍是 L1 优先口径，时间可能略有不同。

## 实时页面

运行 `python tos_vwap.py --file BL.txt`（或双击 `start_tos_vwap.bat`）后，访问 http://127.0.0.1:8792 。程序同时负责计算和提供本地页面，无需另起服务。通过 `--web-port` 修改端口，默认仅监听本机。

页面每秒刷新，展示股票、最新价、当前窗口累计成交量、VWAP、VWAP 斜率、标准差 σ 和窗口日期，支持搜索、点击列标题排序及展开六条 Bands。接口只返回当前窗口内所有指标及六条 Bands 均为有效有限数值、成交量和价格为正、标准差非负且 bands_status 为 ready 的股票，0 斜率和 0 标准差仍正常显示。缺少斜率样本、旧版方差缺失和旧窗口记录均隐藏。此处“完整”仅指指标齐全，不保证历史成交无缺失。每页最多渲染 100 只，搜索和排序覆盖所有符合条件股票。最新价优先使用 L1 的 last 字段，没有 L1 时使用窗口内最后一笔有效成交价；悬停查看时间。

VWAP 斜率为约 60 秒内 `(当前 VWAP − 历史 VWAP) × 60 / 间隔秒数`，单位价格/分钟；按成交的 hub 时间采样，每秒保留一个点。至少需要 60 秒样本，历史参考点间隔超过 120 秒时不计算。状态随 Redis checkpoint 保存，换会话重置。窗口外不更新斜率。

日志仅保留启动、数据完整性提示和错误，不再打印计算结果或 HTTP 请求访问记录。Redis 或页面连接失败时页面明确提示，并保留上次显示数据。

同时计算成交量加权总体标准差（不使用样本标准差或逐笔等权标准差）：

`σ = sqrt(Σ[size × (price − VWAP)²] / Σsize)`

六条 Bands 为 `VWAP ± k × σ`（k = 1、2、3）。以窗口内所有有效逐笔成交为样本，不使用滚动窗口或历史时刻的 VWAP 序列。使用 Decimal 和加权 Welford 增量算法保存方差状态，重启后可继续累计。

Redis 新增字段：`sigma`、`variance`、`upper_1sigma`、`upper_2sigma`、`upper_3sigma`、`lower_1sigma`、`lower_2sigma`、`lower_3sigma`、`bands_status`。`weighted_m2`、`variance_mean` 为续算所需内部状态。单一成交价格的标准差为 0。所有指标沿用北京时间 09:00（含）至 17:00（不含）窗口；窗口外成交不改变指标。

升级兼容：旧累计值只有成交额和成交量，不能还原标准差。旧会话 VWAP 继续保留，Bands 显示 N/A，`bands_status=unavailable_legacy_state`；下一会话从首笔开始自动计算，状态为 `ready`。如需现在开始计算 Bands，可使用新的结果前缀，例如 `python tos_vwap.py --file BL.txt --result-prefix ppro8:vwap:bands:0900-1700`，此时 VWAP 和 Bands 一起从当前 Stream 保留数据重算，不能补齐已截断历史。

运行独立消费者，不向 PPro8 发订阅命令，不改变现有 hub。先启动 hub 并确保列表中的股票已订阅 TOS。

```powershell
pip install redis tzdata
python tos_vwap.py --file BL.txt
```

默认每 0.5 秒读取 `ppro8:tos:{symbol}`，VWAP = Σ(price × size) / Σsize，使用 Decimal 累计。仅计入正数、有限的价格和数量；包含盘前盘后，不过滤成交 condition，不处理撤单及更正。

默认 OVERNIGHT 会话为北京时间每日 09:00（含）至当日 17:00（不含），仅累计此窗口内的成交，17:00 后保留当天结果，次日 09:00 起重新累计。session_date 为起点的北京时间日期。启动只累计当前会话；时间依据 `ts`（hub 接收时间）。可通过 `--timezone`、`--session-start-hour` 和 `--session-end-hour` 修改，同一结果 key 不允许混用配置。没有新成交时保留上次结果，读取方应检查 session_date 和 last_ts。

结果、累计额和游标一起原子保存为 Redis Hash `ppro8:vwap:overnight:0900-1700:{symbol}`，与旧版美东零点口径隔离，重启从保存的游标续算；多实例用 WATCH 避免同一条重复累计。Redis 自身需要持久化才能在 Redis 重启后保留这些状态。

```powershell
redis-cli HGETALL ppro8:vwap:overnight:0900-1700:AAPL.NQ
```

主要字段：vwap、volume、notional、trades、session_date、first_ts、last_ts、last_price、cursor、updated_at、timezone、coverage。

**数据完整性：** hub 默认只保留每只股票 2000 笔。首次启动只能累计当前保留数据；消费者落后或停机期间 Stream 被截断也会丢成交。因此 coverage 始终为 `available_stream_only`，不能据此声称是完整全天 VWAP。需要全天 VWAP 时须从当日首笔前持续运行、确保消费速度及 Stream 容量足够，或另行接入完整历史回填。

连接参数：`--redis-host`、`--redis-port`、`--redis-db`、`--redis-password`、`--key-prefix`；支持 REDIS_HOST / REDIS_PORT / REDIS_PASSWORD 环境变量。其他参数：`--interval`、`--batch-size`。Ctrl+C 安全退出。

窗口变更使用新的结果 key，避免混入旧版 24 小时窗口的累计值。新窗口首次启动仍只能读取 Stream 保留的历史，不能自动补齐缺失成交。

## 状态窗口参数（当前默认值）

- `--state-window-minutes 15`：状态观察窗口；可设30、60等，至少5分钟。
- `--state-min-samples 24`：窗口内最少真实采样点，另需时间跨度达到窗口80%。
- `--state-max-gap 120`：相邻采样最大空档（秒）。
- `--state-stale-seconds 120`：最新采样过期时间（秒）。

例：`python tos_vwap.py --file BL.txt --state-window-minutes 30`。
这些参数只影响状态采样和有效性筛选；仍以09:00–17:00累计VWAP、σ和约60秒VWAP斜率判断方向，没有改成滚动VWAP。原方向分类阈值及60秒确认时间不变。有效样本数减少不等于降低缺失数据要求：没有基础指标的股票仍隐藏。

Redis新增窗口元数据 `regime_window_secs`、`regime_min_samples`、`regime_max_gap_secs`、`regime_stale_secs`，穿越次数使用 `crossings_window`。旧 `crossings_5m` 字段仅作为兼容别名，其内容也随配置窗口变化，读取方应改用新字段。修改配置后会重置候选确认计时，但保留已有采样历史，按新窗口裁剪并重新验证。
