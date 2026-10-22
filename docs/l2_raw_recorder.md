# L2 原始消息文件录制

由 `ppro8_feed_hub.py` 调用 `l2_raw_recorder.py`，不需要单独启动模块。
在现有 Hub 命令后追加参数（先停止旧 Hub，避免重复订阅）：

```powershell
python ppro8_feed_hub.py --file BL.txt --l2-raw-symbol ACN.BL
```

保留原 Hub 的其他连接和订阅参数。多个股票可重复指定 `--l2-raw-symbol`。
默认关闭录制；`--l2-raw-output` 可指定输出根目录。
默认位置为 Hub 脚本旁 `market_archive/YYYY-MM-DD/ACN.BL/l2_raw_HH_<session>.jsonl`。
上海时区按接收时间分日、分小时；进程重启使用新会话文件，不覆盖历史。
Hub 持续运行时会自动录制后续日期，不在午夜停止。

每条已解码的 L2 消息独立保存一行，包含 `raw` 原始行（不含行分隔符）、
`fields` 字符串字段、UTC 接收时间、epoch 纳秒时间、会话 ID 及会话内序号。
接收时间取自 Hub 回调入口，并非网卡收包时间。
不按价格/数量去重；数量为零及数值解析失败的 L2 消息仍会保存。
这不是字节级 UDP 抓包；消息必须能识别出 `Symbol` 和 `Message=L2`。

有界队列满时等待写入线程，不静默丢弃；持续磁盘拥塞仍可能造成上游 UDP 丢包。
约每 0.5 秒 flush/fsync，正常停止时写完队列并刷盘。
强制结束或断电可能丢失队列/尚未刷盘数据，最后一行可能不完整；新会话不追加旧文件。
写盘失败会记录 ERROR 并通过 Hub 主循环健康检查退出，不能承诺异常时完整保存。

`record_market_streams.py` 只负责 TOS 的 Redis Stream 归档，不再采样 L2 Hash。
以前生成的 `l2_hash.jsonl` 是历史快照文件，保留但不会继续追加。
TOS 命令：`python record_market_streams.py --symbol ACN.BL`（上海日期结束时停止）。

验证：`python -m unittest discover -s tests -p test_l2_raw_recorder.py -v`


## 全名单 L2＋TOS 接收端录制

在现有 Hub 启动命令后追加 `--record-all`，例如：

```powershell
python ppro8_feed_hub.py --file BL.txt --file TR.txt --record-all
```

该模式为合并去重后的全部名单股票启用 L1/L2/TOS 完整订阅，活跃股票仍优先，
其余股票也会排队订阅。API 失败仍使用原有重试机制。应提前启动，订阅完成之前
无法保存尚未接收到的历史数据。未指定该参数时保留现有活跃股票订阅策略；
旧的 `--l2-raw-symbol` 仍只录制指定股票 L2。

录制器在启动订阅线程前初始化，L2 和 TOS 均在数值解析及 Redis 写入之前保存。
TOS 保存 Type 非 0 的注册快照及无效数值消息，不去重；Redis 仍只写原有实时有效成交。
所以原始 TOS 条数不等于实时成交笔数，回放转换时需根据 fields.Type 筛选。

文件结构（日期、小时均为北京时间，自动跨日轮转）：

```text
market_archive/YYYY-MM-DD/SYMBOL/l2_raw_HH_SESSION.jsonl
market_archive/YYYY-MM-DD/SYMBOL/tos_raw_HH_SESSION.jsonl
market_archive/YYYY-MM-DD/coverage_SESSION.json
```

两类消息共用会话 ID 和会话内事件序号；序号表示回调入队顺序，不是交易所全局顺序。
received_ns 是接收回调入口时间，同一回调内的消息共用时间，fields 保留原始市场时间。
重启后创建新会话文件，不覆盖旧数据。

覆盖报告在启动时、每 10 秒和正常关闭后原子更新。每个日期、股票、通道包含：

- accepted：成功加入录制队列的原始消息条数。
- written：后台写入文件缓冲的条数，不代表每条均已 fsync。
- first_received_ns / last_received_ns：当天本会话首末接收时间，无消息为 null。
- configured / subscription_error：订阅管理器的当前配置状态和最近错误。
- status：received、configured_no_messages 或 not_configured。

summary 按通道汇总预期股票数、配置股票数、收到消息股票数和条数；报告还含队列深度、
会话起始时间、更新时间、recording/closed/error 状态及录制错误。
多个会话的报告应合并分析，不能只取当天最后一份。跨日历史报告中的 configured 是
报告生成时的配置状态，并非历史订阅成功时间；它不能证明当天全时段订阅成功。
没有消息不能直接判定丢包，也不能据此承诺完整盘口或全天无缺口。
异常强杀留下的 recording 报告可通过更新时间识别为陈旧会话。

默认队列容量 100000、打开文件上限 512，可通过 `--record-queue-size` 和
`--record-max-open-files` 调整。仍使用单写入线程；大范围交错更新可能造成文件切换、
刷盘和队列积压，应实测忙时吞吐。队列满会阻塞回调，上游 UDP 仍可能丢包。
写盘失败通过主循环健康检查触发退出；磁盘完全不可写时覆盖报告也可能无法更新。

本功能只补齐原始采集和覆盖统计，尚不生成播放器数据包或完整初始盘口。
验证：

```powershell
python -m unittest discover -s tests -p test_l2_raw_recorder.py -v
python -m unittest discover -s tests -p test_hub_subscriptions.py -v
```


## 全量录制写盘优化与接收队列诊断

`--record-all` 默认使用 `--record-shards 32`：每个通道按股票代码稳定哈希到 32 个文件分片，
避免数万股票交错更新时不断淘汰文件句柄及 fsync。数据仍逐条包含 symbol、fields、raw、
received_ns 和 event_seq，覆盖统计仍逐股生成。新路径为：

```text
market_archive/YYYY-MM-DD/_shards/l2_raw_HH_partNNN_SESSION.jsonl
market_archive/YYYY-MM-DD/_shards/tos_raw_HH_partNNN_SESSION.jsonl
```

默认同小时两个通道共至多 64 个分片文件，小时和会话仍独立轮转。
历史逐股文件不迁移、不删除。`--record-shards 0` 可恢复逐股目录，但全量模式下可能有大量
文件切换开销。仅指定 `--l2-raw-symbol` 的模式继续使用逐股文件。
刷盘只处理上次刷盘后实际写入过的打开文件，避免对空闲文件重复 fsync。

coverage 报告新增 storage（布局及分片数量）与 transport（按 UDP 端口的接收统计）。
transport 中 queue_size 是当前待消费包数，dropped 是该监听器启动以来因队列满明确丢弃的
包数；并非逐股事件数，也不包括操作系统或网络中已丢失的数据。transport 为当前运行快照，
不按历史日期拆分。零 dropped 不能证明上游无丢包。

接收端压力告警每端口每类最多每 5 秒一次，累计 dropped 仍逐包计数；客户端日志不再
向根 logger 重复传播。80% 告警只证明消费落后；queue full 或 dropped 增长才证明应用
接收队列已丢弃包。应同时观察录制 queue_depth、accepted/written 差值与 transport，
不能只根据告警变少判断积压解决。
