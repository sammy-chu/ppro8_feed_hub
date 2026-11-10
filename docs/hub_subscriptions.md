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
schema_version=4：报告保存汇总、批次股票/端口映射、执行中任务和实际失败项，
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

默认减少全量订阅：普通股票仅 Register L1，注册请求被接受后才进入 GetLv1 查询；
累计成交量大于 0 后补齐 Register TOS/L2 和 SetOutput TOS/L2/L1。
已注册的 L1 不重复 Register。指定 `--l2-raw-symbol` 的重点股票保留优先完整订阅。
TR 的注册、查询与推送仍遵守北京时间 14:50 门槛。

`--record-all` 仅控制录制所有收到的 L1/L2/TOS，不再开启普通股票的全量推送；原命令可直接沿用。
仅在确需全量推送时显式添加 `--subscribe-all`，会恢复高请求量行为。
刚开始成交的股票在下一次快照轮询、活跃刷新及订阅执行完成前可能漏掉最初行情。
报告 subscription_mode 为 active/all；L1 仅注册查询不计入录制覆盖报告的推送配置成功。
summary.configured 仍包含已完成的 L1 查询注册；普通股 TOS/L2 保持待激活，因此总 feed 进度无需达到 100%。

P0 为 --l2-raw-symbol 指定股票，P1 为有效 lv1 快照 volume > 0 的股票，P2 为其余股票。
同等级按最近获取的累计成交量降序排列，成交量相同按合并白名单原始顺序；
同一股票按 TOS、L2、L1 顺序派发（完成次序可因并发不同）。BL/TR 按原始成交量直接比较。
优先级改变只影响尚未派发的任务，正在执行和已成功项不重新入队。
P1 本次进程内只升不降；默认每 9 个 P1 任务穿插 1 个 P2，防止普通股票一直等待。
P0 就绪任务先派发；延迟补订未到期时不阻塞其他等级。

股票分组和计划端口根据 BL.txt 固定，优先级不会改变映射。
计划端口占用时只从预留备用区选择，避免抢占另一个尚未启动批次的计划端口。

Hub 清理 Redis 前缓存有效活跃名单（仅排序线索），清理后每 30 秒由独立线程重新读取。
从 Redis 批量 HGET volume，过滤缺失、无效、非有限值及非正成交量；沿用现有快照规则，不校验时间戳。
每次刷新会更新成交量并重排就绪任务；已经提交或完成的任务不因排名变化而重复订阅。
无可用快照时退回 P0 + BL.txt 顺序；刷新失败保留已知优先级，并在报告中显示错误。
活跃读取使用独立 Redis 连接池，单次连接/读超时 5 秒，避免占用行情写入连接。

新增参数：

| 参数 | 默认 | 含义 |
| --- | --- | --- |
| --subscription-active-refresh | 30 | 活跃名单刷新秒数 |
| --subscription-active-burst | 9 | 每派发多少个 P1 穿插一个 P2 |

报告 priority_summary 按 P0/P1/P2 展示 total/configured/pending/retry_waiting/exhausted；
activity_updated_at 为最近成功读取时间，active_symbols_count 为本次累计提升依据股票数。
recent_configured_per_second 和 estimated_pending_seconds 基于相邻报告估算；
未成功项包含耗尽重试项，因此不能把估算视为全部成功的承诺。
round 在新版中表示已经发生的最高额外尝试序号，不再表示全市场轮次。

## TR 开放时间

默认北京时间每天 14:50 起允许 `.TR` 股票 Register、SetOutput 和 GetLv1 查询。
此前 TR 任务保持等待，既不消耗失败重试次数，也不阻塞 BL；指定优先股票也遵守此时间门槛。
14:50 后启动时立即开放。已经完成的订阅不会在午夜自动退订或每天重复注册。
首次开放时如果没有成交量快照，先按现有优先级和白名单顺序处理；
GetLv1 获取数据后，在下一次活跃刷新时按成交量重排尚未派发任务。
开始提交请求不代表 PProApi 已经执行生效。

`--tr-subscription-start HH:MM` 可覆盖默认时间；使用 `00:00` 可取消当日时间限制。
原启动命令不需要添加参数。时间按固定北京时间 UTC+08:00 判断，不依赖电脑时区。
报告新增 tr_subscription_start、subscription_timezone、waiting_for_market_open（等待开放的 feed 任务数）
及 active_sort；启动日志也会打印时间和排序规则。

## 实时订阅查询页

双击项目根目录 `start_subscription_monitor.bat`，或运行 `python subscription_monitor.py`，
浏览器打开 `http://127.0.0.1:8096`。关闭该服务不会停止 Hub；服务只监听本机。
可用 `--port`、`--report`、`--archive-root` 覆盖默认端口与报告路径。

页面每 5 秒读取本地报告，支持股票搜索、BL/TR 和状态筛选、成交量排序、分页及 CSV 导出。
查询服务不调用 PProApi，也不访问 Redis。报告超过 30 秒未更新时显示历史快照提示，
连接失败时保留旧结果并标明错误。

v4 批次新增 feed_states，各 feed 用十六进制位图保存 configured、registered、waiting、register_only。
第 i 位对应该批次 symbols[i]；这使部分完成批次也能精确展示逐股状态，避免逐任务重复保存大量明细。
新增 active_volumes 提供活跃股排序依据。仅注册查询的 L1 不算完成实时推送配置。

旧版报告继续可读，但未保存的逐股状态显示待确认，不展示推测的精确完成数量；
重启新版 Hub 后自动使用完整信息。成交量排序与活跃筛选在旧报告下不可用。
可用且新鲜的录制覆盖报告提供各 feed 最近收包时间；无报告则接收状态未知。
页面的“已收过”仅表示当前选中的录制报告有接收记录，不保证行情此刻仍在更新。
