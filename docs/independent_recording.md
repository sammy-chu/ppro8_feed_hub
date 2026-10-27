# 独立录制进程：一次切换，之后不再为录制重启订阅

本次只分离文件录制。Hub 继续拥有 PPro8 订阅、UDP 接收、现有解析与 Redis 更新；
独立进程完全不调用 PPro8，也不订阅股票、不读写 Redis。

```text
PPro8 -> Hub 接收回调 -> 原有 Redis 更新
                  |
                  +-> 有界内存交接缓冲 -> 本机 TCP -> 独立录制进程
                            ^                         |
                            +--- SQLite 提交后 ACK ---+
```

## 首次切换

先在项目目录的另一个 PowerShell 窗口启动录制进程，它会等待 Hub：

```powershell
python market_recording_worker.py
```

正常停止旧 Hub，等待退出，再用原来的连接/订阅参数启动新版 Hub：

```powershell
python ppro8_feed_hub.py --file BL.txt --record-all --record-backend ipc
```

`ipc` 是当前默认后端，显式指定有助于辨认部署。只运行一个 Hub、一个录制进程。
这次切换需要重启一次 Hub；没有向已经运行的旧进程热注入接口。
之后修改录制、覆盖报告或导出程序，只重启录制窗口中的进程即可，Hub 保持运行。

录制端成功连接应出现 `Connected to Hub recording bridge`；Hub 应出现
`Independent recording bridge listening on 127.0.0.1:18786`。
Hub 端口被占用会在订阅线程启动前报错，不会悄悄连接到其他服务。

## 日常重启录制程序

1. 在录制进程窗口按 Ctrl+C，等待其退出。
2. 立即用同一条 `python market_recording_worker.py` 命令启动。
3. Hub 窗口不操作，不停止订阅；检查 `connected=true`，`acked` 继续增长，交接队列回落。

同一 Hub 会话继续使用同一个归档文件。已提交但 ACK 丢失的批次会重发，SQLite 按事件序号
去重，覆盖统计也不会重复累加。未提交的事务在进程退出/崩溃后由 SQLite 恢复，再重发入库。
保持 `--output` 指向同一个目录，不能在同一 Hub 会话中换目录后把两份不完整归档当作全集。

## 归档与报告

默认根目录为 Hub / worker 脚本旁的 `market_archive`：

```text
market_archive/
  hub_recording_status.json             Hub 当前交接状态（每约 10 秒）
  recording_worker_status.json          录制进程最近状态
  ipc_sessions/
    HUB_SESSION.sqlite3                原始事件的正式归档
    HUB_SESSION.sqlite3-wal            SQLite 运行中的事务日志（可能存在）
    HUB_SESSION.sqlite3-shm            SQLite 共享内存辅助文件（可能存在）
  YYYY-MM-DD/
    coverage_HUB_SESSION.json           当天逐股覆盖报告（每约 10 秒）
```

归档使用 SQLite WAL + `synchronous=FULL`，事件与覆盖计数在同一事务中提交，提交成功后
才 ACK。ACK 不表示市场上游完整，仅表示该批已收到的事件已提交到本机持久化数据库。
不要在运行时只复制 `.sqlite3` 而丢弃 WAL；备份应使用 SQLite backup API，或正常停止
录制进程后再处理数据库及辅助文件。现有 JSONL 历史不迁移、不删除，新格式尚未直接接入 HTML。

`events` 表：`seq`（主键）、`symbol`、`feed`、`received_ns`、`raw`、`fields_json`、
`source_port`。接收时间由 Hub 回调提供，端口来自消费线程上下文；直接调用录制 API 的事件
可能没有端口。数据库对应一个 Hub 会话；唯一身份是 `(Hub 会话 ID, seq)`。
`coverage` 表按北京时间日期、股票、通道维护已提交条数和首末接收时间。
`metadata` 表保存会话、股票全集、订阅配置、接收端统计和最近的交接缺口信息。

### L1 原始消息录制

`--record-all` 同时录制 `l1`、`l2`、`tos`。Hub 在解析数值、更新 Redis 之前，
将收到的 `Message=L1` 和 `Message=L1DB` 文本交给录制通道，统一存为 `feed='l1'`；
`raw` 保留原始消息行，`fields_json` 保留原字段（包括 Message、市场时间和无效数值）。
`received_ns` 是 Hub 回调接收时间，与数据库写入时间不同。只指定 `--l2-raw-symbol`
而不启用 `--record-all` 时，仍只录制 L2。

无需 ALTER TABLE 或新建 L1 表：现有 `events`、`coverage` 的 feed 是自由文本。
本次升级必须正常停止并重启 Hub，使新会话握手包含 l1；Worker 启动命令不变。
旧会话仍可读取，历史未录制的 L1 不会补回。此功能不修改 Redis，也不录制 GetLv1 HTTP 响应。

可在新会话数据库中核查：

```sql
SELECT feed, COUNT(*) FROM events GROUP BY feed;
SELECT seq, symbol, received_ns, raw, fields_json
FROM events WHERE feed='l1' AND symbol='ASST.BL'
ORDER BY received_ns, seq LIMIT 20;
```

独立模式覆盖报告为 schema_version=2。`accepted` / `written` / `persisted` 均表示
数据库中已提交且去重后的事件数；不能拿它们的相等证明 Hub 没有积压。
应同时看 `bridge.accepted`、`bridge.acked`、`bridge.queue_depth`、`bridge.dropped`。
报告中的 bridge 是最近从 Hub 收到的快照，可能滞后；Hub 根目录状态也是约 10 秒更新。

## 状态诊断

```powershell
python diagnose_receive_queues.py --interval 10 --samples 30
```

脚本会同时打印根目录 `hub_handoff`，即使录制端停止、覆盖报告不再更新，也能看到：

- `connected`：录制端是否已完成握手。
- `accepted`：Hub 成功放入交接缓冲的累计事件数。
- `acked`：Hub 已收到持久化确认的累计事件数。
- `queue_depth`：尚未确认的事件数，包括正在传输或已提交但 ACK 尚未返回的数据。
- `buffer_bytes`：保守估算的缓冲预算占用，不是实际进程内存测量。
- `dropped`：交接缓冲超限明确丢弃的原始事件数，与 UDP 包丢弃计数分开。
- `last_ack_at`：最近成功确认时间。

`gap_ranges` 在 Hub 状态和归档 metadata 中保留最近最多 1000 段交接丢弃序号范围、
接收时间和原因；累计 dropped 不截断。端口队列的 dropped 仍指接收线程丢弃的 UDP 包，
不能与原始事件数直接相加。接收回调新增 `record_ipc_lock_wait` 和 `record_total` 耗时。

## 缓冲与故障边界

Hub 默认缓冲上限为 `--record-queue-size 100000` 条，同时受
`--record-buffer-mb 128` 的估算预算限制，以先达到者为准。
录制端断线、重启或磁盘故障时，Hub 不等待文件写入，继续接收与订阅；未确认事件保留在内存。
缓冲超限后明确丢弃新事件并记缺口、周期性报警，不把订阅进程卡在满队列上。

缓冲能覆盖的停机时间取决于当前消息速率、消息大小和已有积压，不能承诺固定多少秒。
Hub 崩溃或断电会丢失尚未持久化的内存数据。本次不实现 Hub 磁盘 spool、上游补传或无限停机恢复。
主机和 UDP 上游原本已丢失的数据也不能补回。

正常关闭 Hub 时，先停止监听，再最多等待 `--record-drain-timeout 10` 秒完成交接。
应保持录制进程运行，等 Hub 退出后再关闭录制进程。超时仍未确认的数量会记录为 ERROR 和
最终状态；不能将它全部认定为已归档或全部认定为未归档（可能有提交成功但 ACK 丢失的批次）。
现有接收队列关闭行为不在本步中改造，尚未进入接收回调的包不属于交接缓冲的恢复范围。

TCP 仅绑定 127.0.0.1；本协议面向可信的同机进程，不应通过端口转发暴露到其他主机。

## 参数与兼容

- Hub `--record-ipc-port 18786`；worker `--port 18786`，两端必须一致。
- Hub `--l2-raw-output PATH` 控制交接状态路径；worker `--output PATH` 控制归档和覆盖报告。
  建议两端使用同一绝对路径，否则诊断脚本需额外查看 Hub 状态路径。
- Hub `--record-batch-size` 在 IPC 模式控制最多每批发送事件数，上限 512。
- worker `--report-interval 10`、`--retry-interval 1` 可独立调整，无需重启 Hub。
- `--record-shards`、`--record-flush-interval`、`--record-max-open-files` 仅用于旧 local 后端；
  SQLite 独立后端按事务提交，不使用这些 JSONL 参数。
- 若临时需要旧版录制：`--record-backend local`，其余 JSONL 参数按原有方式生效。
  切换后端属于 Hub 配置变化，需要重启 Hub。
- `--record-all` 仍完整订阅全部名单；只传 `--l2-raw-symbol` 仍只录制指定股票的 L2。

## 验证

```powershell
python -m unittest discover -s tests -p test_recording_ipc.py -v
python -m unittest discover -s tests -p test_l2_raw_recorder.py -v
python -m unittest discover -s tests -p test_callback_diagnostics.py -v
python -m unittest discover -s tests -p test_hub_subscriptions.py -v
```

测试覆盖真实子进程终止/重启、提交后 ACK 丢失的重发去重、提交失败不确认、缓冲条数及预算
限制、错误 ACK、会话不变和覆盖统计恢复。它们不替代本机真实忙时吞吐验收。
