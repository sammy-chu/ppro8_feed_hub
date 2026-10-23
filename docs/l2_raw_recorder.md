> 当前默认录制后端已切换为独立进程 IPC。首次切换与日常操作见 [独立录制说明](independent_recording.md)。本文件下方 JSONL、分片及刷盘参数说明主要适用于 `--record-backend local`。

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

两类消息共用会话 ID 和会话内事件序号；序号表示会话内事件编号分配顺序，不是交易所全局顺序；跨股票物理写入顺序可能与编号不同。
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


## 按端口定位消费阻塞

重启新版 Hub 后，coverage.transport 增加 callback_count、callback_errors、
callback_total_ms、callback_max_ms、stage_total_ms、stage_max_ms。
阶段包括 record_total、record_lock_wait、record_queue_wait、book_buffer_lock_wait、
redis_batch_total 和 redis_execute（L2/L1 Redis pipeline）。计时按消费线程独立归属到端口；
定时刷 Redis 的后台线程不计入端口回调耗时。所有值为本监听器生命周期累计值或最大值，
不是单个报告周期值，也不是 P95/P99。阶段存在包含关系，不能直接相加。
record_total 包含录制锁等待、入队等待以及事件构造；redis_batch_total 包含命令构造与 execute。
record_queue_wait 包含 queue.put 本身的耗时，未满时也可能非零。

只读诊断脚本自动选取最近更新的覆盖报告并计算同窗口增量：

```powershell
python diagnose_receive_queues.py --interval 10 --samples 6
python diagnose_receive_queues.py --interval 10 --samples 6 --ports 7382 7432
```

不指定 ports 时列出本窗口新增丢弃最多、队列最大的前 10 个端口。
recv_s、processed_s 单位为包/秒；dropped 为本窗口新增丢弃包数。
各阶段 ms_per_callback 是本窗口该阶段累计耗时除以回调尝试次数，不是单次 Redis 调用耗时。
callback_max_session_ms 为整个监听会话的历史最大值。report_age_s 用来识别陈旧报告；
报告没更新则不重复计算，切换会话后重新建立基线。

判读：录制锁等待占比高应检查生产者竞争；录制队列等待高且队列持续接近容量应检查写盘；
redis_execute 占比较高表示同步 Redis 操作阻塞消费；其他耗时大还可能来自解析、线程调度
或未计时部分，不能直接推断为 CPU 解析瓶颈。高 received/processed 差值与 dropped 同时
增长说明端口无法跟上。诊断记录本身有计时开销，不代替真实忙时容量验证。


## 接收入口锁竞争修复

诊断中出现录制队列几乎为空、accepted/written 已追平，但多个端口 record_lock_wait
占据绝大部分回调耗时的情况。旧实现把时间转换、事件构造、入队和统计更新全部放在同一
生产者锁内；高并发下会产生全局竞争及线程饥饿，不能用空录制队列排除该阻塞。

录制入口现按股票哈希使用 256 个锁分区，同股消息仍在同一入口串行入队；事件构造移到
入口锁外。全局锁仅分配唯一 event_seq；队列等待和统计更新不再持有全局序号锁。
coverage 仅复制统计快照，不再获取生产者锁。close 等待全部在途入口退出后关闭并写完队列。
跨股票编号分配顺序与物理入队顺序可能不同，重放不能假定各分片全局编号单调；应按股票
合并、使用接收时间及编号作稳定排序，不能将编号解释为交易所序号。

诊断新增 record_sequence_wait（极短的全局编号锁等待）与 record_stats_wait（统计锁等待）。
record_lock_wait 现在表示股票入口分区锁等待，与旧会话的全局入口锁等待含义有变化。
全局统计锁和单写盘线程仍可能在更大负载下成为限制，因此仍需忙时验证。


## 写入队列满载：批量写入与刷盘诊断

活跃 feed 全部配置后，如果 queue_depth 持续等于容量、record_queue_wait 明显增大，
且接收队列总积压持续增长，则录制消费端跟不上，入口分区锁也会因满队列等待而被拖住。
这与录制队列为空时的旧全局入口锁竞争不同。

写入线程现在每轮最多取 --record-batch-size 条（默认 2048），按目标文件聚合后一次 write，
逐股 written 计数也按批更新，减少逐条文件调用与统计锁操作。空闲时不会等待攒满整批。
同股同通道的文件顺序保留，正常停止写完队列和在途批次。

--record-flush-interval 控制数据文件 fsync 间隔，默认仍为 0.5 秒。若需要减小频繁刷盘开销，
可显式设为 2 秒；这会扩大异常断电或强杀时尚未刷盘数据的风险窗口，且不保证 2 秒内
必然写完（还取决于队列积压和磁盘耗时）。文件淘汰和正常关闭仍刷盘。

coverage.writer 新增 batches、serialize_ms、write_ms、fsync_ms、fsync_count 累计值，以及
inflight（已取出但尚未完成写入的批内事件数）。queue_depth 不包括 inflight。
诊断脚本输出 writer_delta 同窗口增量：若 fsync_ms 接近窗口墙钟时长，刷盘明显限制写线程；
serialize_ms 高应检查 JSON 编码及 CPU；write_ms 高应检查文件写入和磁盘。
这些统计不覆盖所有线程开销，不能当作完整性能剖析。
