# 大股票池的订阅与补订

启动命令不变，可同时录制指定股票的原始 L2：

```powershell
python ppro8_feed_hub.py --file BL.txt --l2-raw-symbol ACN.BL
```

先停止旧 Hub，再启动本工作区版本；不要同时运行两个 Hub。

## 端口

统一调度器根据去重后的股票数和 `--group-size` 分配两个互不重叠的范围。
默认 17,286 只、每组 100 只：每类 173 个批次，TOS 范围 7000–7272
（包含 100 个备用端口），L2/L1 从 7273 起，最高不超过 65535。
端口占用时只在本类范围内尝试其他端口。单次最多尝试 100 次，失败批次保留待补订。
端口耗尽或启动失败不会向未成功绑定的端口发送 SetOutput。

## 结果与重试

统一协调器绑定监听端口，固定工作线程池执行订阅，默认 4 个工作线程。
每线程复用独立的 requests.Session，停止并排空工作后关闭连接池；不在线程间共享 Session。
同一股票同一行情类型由一个任务依次执行 Register → SetOutput，两步不会并发或倒序。
不同股票/行情类型可以并发。同一配置项不会重复排队或同时执行。
仅在工作线程有空位时派发任务，不预提交大量任务，保证新提升股票能及时执行。
所有工作线程共用请求速率门控，网络等待不占用门控锁。
每个股票的 TOS、L1、L2 单独记录 Register 与 SetOutput 的结果。
只有两步均被 API 接受，才计入 configured；这不等同于已收到行情。
检查客户端 success 及响应中可识别的显式错误；未知响应格式仍需根据实际协议完善。

失败项进入延迟队列，到期后按原优先级重新竞争执行，不等待全市场首轮结束。
Register 成功则保留结果，仅重试 SetOutput；成功项不重复执行。
监听失败按批次延迟重试，达到上限后标记失败，不让整个批次反复绑定端口。

参数：

| 参数 | 默认 | 含义 |
| --- | --- | --- |
| `--subscription-retries` | 3 | 单个配置项额外补订次数 |
| `--subscription-workers` | 4 | 固定订阅工作线程数 |
| `--subscription-report-interval` | 5 | 异步进度报告间隔秒数 |
| `--subscription-retry-delay` | 5 | 单项失败后的补订等待秒数 |
| `--subscription-request-interval` | 0.01 | 两次订阅客户端方法调用之间的最小秒数 |
| `--subscription-report` | 脚本旁 logs/subscription_status.json | 完整结果和失败清单 |

客户端单次 HTTP 方法内部已有网络错误重试；间隔参数控制调度器方法调用，
不代替客户端内部网络重试策略。GetLv1 轮询不受这个订阅限速控制。

独立报告线程启动时、约每 5 秒及正常结束时原子写入报告。快照完成后释放状态锁，
JSON 序列化、磁盘写入及 fsync 不阻塞订阅线程。报告写入异常会停止订阅并记录错误。
schema_version=3：报告只保存汇总、批次股票/端口映射、执行中任务和实际失败项，
不再为每个尚未处理的任务重复写详细状态，未尝试项也不再计入 failures。
summary 包括 total/configured/pending/registered/attempted/failed/in_progress；
failures 包含 API 调用失败的股票、类型、阶段、尝试次数，端口绑定错误在 batches 中。
结束状态为 finished / incomplete / stopped，调度器异常为 failed。
补订次数耗尽后保留失败记录，不无限重试；需要更多补订可调整参数。
本次状态只在进程内续用；重启 Hub 会重新执行全部订阅，不会从旧报告恢复。
Redis hub:symbols 仍代表请求订阅的股票集合，实际配置结果以报告为准。

停止时先等待订阅调度器结束，再关闭监听，避免停止后又启动新的监听器。
没有收到数据的股票可能仅暂时没有成交/盘口更新，不能只凭静默判定失败。

验证：`python -m unittest discover -s tests -p test_hub_subscriptions.py -v`

## 动态优先级

P0 为 --l2-raw-symbol 指定股票，P1 为有效 lv1 快照 volume > 0 的股票，P2 为其余股票。
同等级保留 BL.txt 顺序，同一股票按 TOS、L2、L1 顺序派发（完成次序可因并发不同）。
优先级改变只影响尚未派发的任务，正在执行和已成功项不重新入队。
P1 本次进程内只升不降；默认每 9 个 P1 任务穿插 1 个 P2，防止普通股票一直等待。
P0 就绪任务先派发；延迟补订未到期时不阻塞其他等级。

股票分组和计划端口根据 BL.txt 固定，优先级不会改变映射。
计划端口占用时只从预留备用区选择，避免抢占另一个尚未启动批次的计划端口。

Hub 清理 Redis 前缓存有效活跃名单（仅排序线索），清理后每 30 秒由独立线程重新读取。
从 Redis 批量 HMGET ts/volume，拒绝缺失、过期、未来时间戳、无效或非正成交量。
无可用快照时退回 P0 + BL.txt 顺序；刷新失败保留已知优先级，并在报告中显示错误。
活跃读取使用独立 Redis 连接池，单次连接/读超时 5 秒，避免占用行情写入连接。

新增参数：

| 参数 | 默认 | 含义 |
| --- | --- | --- |
| --subscription-active-refresh | 30 | 活跃名单刷新秒数 |
| --subscription-active-stale | 120 | 快照有效秒数 |
| --subscription-active-burst | 9 | 每派发多少个 P1 穿插一个 P2 |

报告 priority_summary 按 P0/P1/P2 展示 total/configured/pending/retry_waiting/exhausted；
activity_updated_at 为最近成功读取时间，active_symbols_count 为本次累计提升依据股票数。
recent_configured_per_second 和 estimated_pending_seconds 基于相邻报告估算；
未成功项包含耗尽重试项，因此不能把估算视为全部成功的承诺。
round 在新版中表示已经发生的最高额外尝试序号，不再表示全市场轮次。
