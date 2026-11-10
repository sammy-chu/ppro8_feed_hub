# 实时回放包录制器

`realtime_replay_recorder.py` 是独立的 Hub IPC 消费程序，不连接 PPro8、不订阅股票、不访问 Redis，不修改 Hub。输出兼容现有播放器的 `manifest.json` 和 JSON 分块，不需要收盘后再扫描全日 SQLite 导出。

## 启动与切换

### 同时保存原始 SQLite 和回放包

使用 worker 的双写模式，只启动一个录制进程：

```powershell
python market_recording_worker.py --symbol-file BL.txt --symbol-file TR.txt --replay-output D:\ReplayDATA
```

也可双击项目目录的 `start_dual_recording.bat`，默认使用 `BL.txt`、`TR.txt`，原始库存放于原有 `market_archive/BL` 和 `market_archive/TR`，回放包写入项目下 `ReplayDATA`。命令行可覆盖输出，例如 `start_dual_recording.bat --replay-output D:\ReplayDATA`。

切换前正常停止旧的 worker 和独立实时回放录制器，再启动双写 worker，Hub 保持运行。不要再单独启动实时回放录制器。新模式由同一个 worker 接收 Hub 事件，不增加订阅或第二个 IPC 客户端；未指定 `--replay-output` 时仍只保存原始 SQLite。

BL/TR 按现有白名单分库；回放输出保存该 Hub 的全部事件，每股票/日期/会话一个包。股票同时在两个名单中时，原始库分别保存，回放包只保存一份。两边提交顺序为：所有原始分库提交成功 → 回放待写队列提交成功 → ACK。跨库不是单一原子事务；任意步骤失败则不发送 ACK，Hub 重发后各目标按序号去重。后台 JSON 发布失败会中断双写并触发重连，不会静默降级为只写原始库；已提交待写队列可恢复。

可用参数为 `--replay-timezone +08:00`、`--replay-chunk-seconds 60`、`--replay-max-events 20000`、`--replay-flush-interval 60`、`--replay-max-pending 50000`。输出根目录锁由 worker 持有到退出，防止与独立回放录制器同时写同一目录。启动时先连接 Hub，再在后台恢复该回放目录其他旧会话的待写数据；正常停止时完成当前会话待写发布。

双写从切换后 Hub 交付的事件开始，不会自动补导此前原始 SQLite 中已确认的历史数据；历史仍使用离线导出工具。原始库 coverage 报告统计原始提交，不表示对应 JSON 已发布；ACK 表示两份持久化提交均已完成，JSON 可能稍后生成。保留同一输出目录以继续去重和恢复。

### 仅保存实时回放包

现有 Hub 的 IPC 接口只支持一个录制客户端。先正常停止 `market_recording_worker.py`，再运行新程序，不要让两个录制程序竞争连接。保持 Hub 运行即可切换，但切换时间必须在 Hub 有界内存缓冲承受范围内。未启用 IPC 的 Hub 需要先按项目原有方式启用 `--record-backend ipc` 和相应录制选项。

双击 `start_realtime_replay_recorder.bat`，默认输出到项目下 `ReplayDATA`。也可以运行：

```powershell
python realtime_replay_recorder.py --output D:\ReplayDATA
```

参数：`--port 18786`、`--timezone +08:00`、`--chunk-seconds 60`、`--max-events 20000`、`--flush-interval 60`、`--max-pending 50000`。负时区写为 `--timezone=-04:00`。日期是该固定时区的接收自然日，不是交易所交易日；固定时区不自动切换夏令时。

录制器持续重连。Ctrl+C 正常停止并完成待写回放包。不要在同一 Hub 会话内更改输出目录或分块/时区设置。日志 `Connected to Hub recording bridge` 表示已连接；`Replay chunks published` 表示本轮发布完成。Hub 的 `hub_recording_status.json` 可查看 acked、queue_depth、dropped；新程序不会更新旧 worker 的 coverage 报告。

## 输出与播放

```text
ReplayDATA/
  .recorder.lock
  .recorder/HUB_SESSION.sqlite3     待写队列、检查点、最近源端状态
  YYYY-MM-DD/
    SYMBOL_YYYY-MM-DD_HUB_SESSION/
      manifest.json
      chunk_EVENT_SEQUENCE.json
```

每股票、接收日期、Hub 会话独立成包；重连同一会话继续写同一个包，Hub 重启后新会话另起包。目录中的特殊字符使用 UTF-8 十六进制编码，例如 `AAC+.BL` 对应 `AAC_2B.BL`，manifest 和事件中的股票代码保持原样。文件名不用于解释股票代码。

播放器的「加载本地回放包」选择包含 manifest 的股票子目录。录制中可以读取已发布分块，但页面不会自动追踪新分块；录制结束后重新加载可读取最终清单。只有无效/被排除事件的股票可能有空清单，不能播放。

## 持久化与恢复

事件先进入 SQLite WAL + synchronous=FULL 待写队列，事务提交后才向 Hub ACK。独立发布线程生成分块，分块和 manifest 都先写临时文件、flush/fsync，再替换正式文件；随后同一事务保存盘口/L1 检查点、发布游标并减少未发布计数；整轮完成后再分小事务清理已发布的物理队列记录。文件发布失败不删除待写事件，重启按确定性的事件序号文件名重放，避免重复计数。数据库保存每会话最高已提交序号，Hub 丢 ACK 重发的旧事件不会重复入队。

SQLite 是可复用的待写空间和状态，不是第二份全天原始数据库；删除行后数据库文件通常不会立即缩小，而会复用空闲页。`max-pending` 是触发发布的阈值，不是硬磁盘上限。磁盘写入跟不上时队列会增长。保留 `.recorder` 及 WAL，不能只复制主数据库；不要在录制未完成前删除检查点。进程级输出目录锁阻止两个新录制器同时写同一根目录。

启动时优先连接 Hub，当前会话由发布线程继续处理；其他旧会话在后台恢复，默认延迟一秒开始。当前会话待写数量达到 `max-pending` 的四分之一时（默认 12500 条），历史恢复在分块之间暂停，积压下降后继续。历史恢复失败会单独报错并保留队列，不阻止实时录制；未连接 Hub 时不会开始后台恢复。也可不连接 Hub，仅恢复：

```powershell
python realtime_replay_recorder.py --output D:\ReplayDATA --recover-only
```

事件按 Hub 事件序号保存。同股同日收到时间轻微回退时，为播放器提供不递减的 `received_ns`，原始时间保留为 `original_received_ns`，并计入 `timestamp_regressions`。正常时间不会改动。L2 零数量删除盘口；L1 部分更新保留另一侧；分块携带初始盘口和 L1。每日、每会话从空盘口开始，不能声称初始盘口完整。非 Type=0 TOS 排除，无效事件计数后不写播放事件。

## 限制与验证

### 高负载发布优化

待写数量使用与事件入队、发布游标提交同事务更新的计数，不再每 0.25 秒扫描整张待写表。旧待写库启动时会自动初始化此计数。每轮发布固定一个最高事件序号，按股票包成批处理该轮数据，新到事件留到下一轮，避免不停追逐新消息、反复生成很小的分块。这意味着股票之间的发布顺序是按本轮最早待写事件选包，再处理该包本轮的数据，并非严格逐条全局排序；单包仍按序号保存。

发布日志现在显示实际处理的事件数、股票包数、耗时和剩余待写数量，例如 `Replay published: ... events=... packages=... elapsed=... pending=...`。空轮次不再打印“已发布”。累计 dropped 与 UDP 队列仍需通过 Hub 报告判断，发布日志不代表上游完整。

输出为未压缩 JSON；JSON 解析、盘口检查点和不断增长的清单有开销。尚未完成数千股票整日压测，不应把小样本验证视为实盘吞吐保证。发布线程与接收线程分离，避免常规 JSON 写入直接阻塞 IPC ACK；磁盘耗尽和数据库竞争仍可能导致重连。Hub 原有缓冲是有界、易失的，上游丢失和 Hub 溢出无法由本程序补回。

原始字符串、非实时 TOS 等不会永久保留在回放包中；需要完整原始审计时继续使用原 SQLite 录制方案。单个 Hub 接口不能同时接两个独立消费者，本程序也不自动启动、停止或修改现有录制进程。

测试：`python -m unittest discover -s tests -p test_realtime_replay_recorder.py`，覆盖恢复、丢 ACK 去重、发布后崩溃、日期/会话重置、盘口/L1 连续性、时间回退、无效事件和与离线导出逐事件对账。

正常录制模式不会再等待旧会话全部恢复才连接 Hub。旧版本若仍卡在启动恢复阶段，需要正常停止该 worker 并以相同命令、相同输出目录重启；Hub 可保持运行。不要删除 `.recorder` 来绕过恢复。`--recover-only` 仍会同步恢复全部旧会话，不适合替代实时录制启动命令。

### 待写库并发与清理优化

实时入队与回放发布使用同一个待写库，写事务由进程内协调器串行调度，优先让实时入队提交；JSON 转换、文件写入和状态序列化放在写锁之外。SQLite busy timeout 为 30 秒，用于处理短时外部锁/磁盘抖动，不作为持续积压的解决办法。

发布游标 `processed_seq`、盘口/L1 检查点和逻辑未发布计数在同一事务提交。整轮所有股票都完成后，按连续事件序号每最多 2048 条清理物理队列，在小事务之间允许实时入队。这样避免每只股票对分散数据库页面做大批删除。崩溃发生在发布游标提交之后、物理清理之前时，重启跳过这些已发布事件并完成清理，不重复生成清单条目或累加计数。

因此 `pending` 表的物理行数在清理前可能大于日志中的未发布 `pending`，这是已发布行暂未清理的结果。保留原有数据库与 WAL，自动兼容旧库；不要手动删除队列记录或计数。

发布日志新增 `timings`：`scan_s` 为本轮枚举、`read_s` 为读取及状态解析、`json_s` 为 JSON 文件生成与同步、`checkpoint_s` 为发布游标提交、`cleanup_s` 为物理清理。各阶段不覆盖全部 Python 转换耗时，可与整轮 `elapsed` 一起判断瓶颈。修复需重启 worker 生效，Hub 无需再次重启。
