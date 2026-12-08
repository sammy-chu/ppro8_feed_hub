# 实时 AMT 特征服务（单品种验证版）

## BL.txt 多品种计算与独立页面

```powershell
cd D:\Program\ppro8_feed_hub
# 已配置 AMT_DATABASE_URL 时沿用；否则沿用项目 DB_* 环境变量及本机默认连接。
python amt_dashboard.py --file BL.txt --port 8089
```

也可双击 `start_amt_dashboard.bat`。页面地址为 http://127.0.0.1:8089 ，只监听本机。支持完整名单、搜索、状态筛选、成交量/价值区外占比排序、分页及点击股票查看 TPO 和完整特征。名单在启动时读取，修改 BL.txt 后需重启。默认市场时区 America/New_York、价格档 0.01，可通过 `--market-timezone` / `--tick-size` 修改；价格档是 Profile 的分析粒度，低价股若需更细结构应单独配置运行，不表示交易所统一最小报价单位。

多品种服务批量发现名单中现有 Stream，每 30 秒发现新增源；缺少源的股票显示“暂无数据”，不会主动操作订阅。每 100 个品种批量读取，目标每秒完成一轮，页面每 2 秒读取一次并显示实际整轮耗时，不能把此目标作为全市场吞吐承诺。窗口仍按每笔成交更新，计算 Profile/TPO 时扫描窗口。

已有单品种进程持有数据库锁时，页面复用其 Redis 快照，30 秒检查一次所有权；原进程退出后自动接管。多品种快照 TTL 120 秒，页面会在快照超过 15 秒或成交接收超过 60 秒时标为陈旧。积压采用批次开始时的 Stream 尾 ID 检查，`backlog_pending` 为布尔值，`backlog` 的 0/1 只是状态标记，`backlog_exact=false`，不是剩余条数。新增成交可能在下一轮才被读取。

多品种 checkpoint 默认每 30 秒保存一次，结束分钟或出现事件时立即把该品种的状态、分钟、事件事务提交。崩溃后从配套状态与游标重放未提交的记录，若保留范围不足则重新预热；Redis 形成中快照可能领先于最近 checkpoint。Ctrl+C 正常停止时保存所有已加载窗口。数据库/Redis 错误会停止计算并在页面显示错误，需排查日志后重启。

控制台每 30 秒报告名单/Stream/本进程/外部进程数量。自动后台启动时日志位于 `logs/amt_dashboard.err.log`。所有股票的历史仍写入相同三张表，通过 prefix+symbol 隔离。

独立进程，只读 Hub 的 TOS Stream，不发送订阅命令。不包含交易信号、主动成交方向推断或盈利评价。依赖现有 `requirements-detectors.txt`。

PowerShell 启动示例（时区和最小价格单位必须按实际品种配置）：

```powershell
$env:AMT_DATABASE_URL = 'postgresql://USER:PASSWORD@localhost:5432/ppro8_market_data'
python amt_feature_service.py --symbol AAPL.NQ --tick-size 0.01 --market-timezone America/New_York
```

Redis 可用 `REDIS_URL` 或 `--redis-url` 配置，默认本机 DB 0。输出键为 `ppro8:amt:latest:AAPL.NQ`，JSON，10 秒过期；页面读取时仍应检查 `observed_at` 和 `quality.ready`。本版未修改页面或现有启动器，未实际启动生产订阅或服务。

## 时间和计算口径

- `ts` 是 Hub 接收时间；`market_time` 是市场事件时间，两者原样对应到状态中的 `r`、`e`。所有输出时间均为 Unix 秒。无完整日期的市场时间按指定市场时区取距离接收时间最近的一天；无法解析的记录拒收，不回退到接收时间。该规则不适用于跨天延迟数据，跨天历史导入必须提供完整日期。
- 10 秒/60 秒成交统计按事件时间 `(asof-window, asof]`，同时要求接收时间不晚于 asof。60 秒价格变化是窗口首末成交价差，振幅是最高减最低，VWAP 偏离是末价减 VWAP，均为价格单位；无成交输出空值，不造平盘线。
- 60 分钟 Volume Profile 以 `tick-size` 四舍五入分档。POC 同量取低价；价值区从 POC 向相邻有成交档扩展，优先量大的一侧，同量取低价，直到覆盖至少 70% 成交量。无成交价格档不增加成交量，VAH/VAL 是入选价格的极值。
- 迁移量相对于上一已保存分钟的 Profile。TPO 的键为市场事件时间所在的 Unix 半小时起点，值为出现过成交的整数价格档（乘 tick-size 得到价格）；只保留滚动 60 分钟内的成交证据，边缘半小时可能不完整，不代表连续停留时间。
- 突破参考区来自上一已结束分钟。尚未突破时每分钟刷新，发生突破后冻结，直到某个有成交分钟的末价返回区间。区间外成交量占比取最近 60 秒；连续收盘数和突破/返回事件仅按有成交分钟判断，空分钟既不增加也不重置。返回耗时精度为一分钟。本版不识别分钟内突破并返回的事件。
- 每笔更新窗口；每轮读一批，积压时立即继续追赶，无积压时约每秒发布。Profile、TPO 暂以窗口扫描计算，面向单品种验证，尚无吞吐量承诺。

## 持久化与恢复

服务自动创建三张 PostgreSQL 表（需建表权限）：

| 表 | 内容 |
| --- | --- |
| `amt_checkpoint` | 配置版本、Stream 游标、带源 ID 的完整滚动成交、质量计数、冻结区间与事件状态 |
| `amt_minutes` | 每分钟不可变的观察时点特征，主键 `(name,boundary)` |
| `amt_events` | 突破、返回、POC 迁移、Stream 缺口事件 |

游标、状态、分钟和事件在同一个事务提交。崩溃后从 PostgreSQL checkpoint 恢复窗口；已处理源 ID 不重复计入。提交后再发布 Redis，发布失败可重启恢复；不能将 Redis 最新值当作持久历史。配置变化会拒绝复用旧 checkpoint。数据库 advisory lock 防止同一个 prefix+symbol 双进程写入。

首次启动只读取 Stream 当前保留的数据，并完整预热 60 分钟；不把现有 `tos_trades` 表直接视为可靠恢复源，因为旧 writer 没保存原始 Stream ID 和 Hub 接收时间，且重启可能重复写入。本版 PostgreSQL 历史加载使用自己保存的 checkpoint；不支持从旧成交表补齐截断部分。需要完整逐笔历史回补时，应先改造历史归档以保留这些字段并设计去重接口。

恢复游标落在 Stream 首条记录之前时，保守记录可能截断缺口，重新预热 60 分钟。源数据静默不会自动判定为丢包；数据年龄超过 60 秒时 `ready=false`。积压通过兼容旧版 Redis 的分页 `XRANGE` 统计，积压未清空不结束新分钟。Stream 的中间记录被人为删除或传输前丢失无法单靠 Stream ID 检出，当前 gap 指的是可检测的保留区间丢失。

每分钟保存接收时间截止于分钟边界的特征；迟到记录不修订已保存分钟，只影响后续快照。分钟表是“当时可知”的研究样本，不是最终重算事件时间行情。恢复后若有停机时段，补写的分钟受 checkpoint/Stream 完整性限制，必须结合质量字段过滤。初次启动不补写启动前分钟。

质量还包括累计拒收数、累计迟到比例（接收比事件晚超过 3 秒）、窗口内有效报价比例（有限且 `0<bid<=ask`）；报价有效仅指结构有效，不证明新鲜或与成交同步。ready 只是预热、年龄、积压检查通过，不是市场数据完整性的保证。

## 验证与后续研究

```powershell
python -m unittest discover -s tests -p test_amt_feature_service.py -v
```

已覆盖纯计算和 JSON checkpoint 往返。生产前仍需在测试 Redis/PostgreSQL 上验证 kill/restart、事务失败、Stream 截断及积压追赶，并测量 CPU、内存和端到端延迟；本版未做实盘连通和负载验收。

先积累分钟记录，再按时间切分训练/验证区间，使用严格晚于观察时点的收益标签，比较无特征基线并过滤未预热/缺口/陈旧样本。当前实现不声称任何特征具有预测能力。
