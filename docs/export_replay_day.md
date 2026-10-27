# 股票每日离线回放包导出

导出器先读取每个库的小型 `coverage` 统计表，按股票及接收时间范围跳过无关库；自动发现股票也优先使用该表。时间比较使用 `first_ns` / `last_ns`，兼容跨午夜会话和自定义时区。统计与事件在同一只读事务中读取，不修改源库。没有可用统计或统计为空的旧库回退到事件扫描；有重叠统计只代表候选，最终仍按事件时间精确过滤。相关大库无索引时仍需扫描，可通过 `--source` 指定确切库进一步限定范围。

## 多股票、日期范围批量导出

指定日期的全部股票（从该日期内的 L2/TOS 数据自动发现）：

```powershell
python export_replay_day.py --source market_archive/ipc_sessions --all-symbols --date 2026-10-23 --output D:\replay_exports\all_2026-10-23
```

`--all-symbols` 与 `--symbol` 二选一，也可搭配日期范围。默认在终端显示股票发现、源库扫描、已读取行数、写出行数及股票/日期包的完成数量和百分比；长时间数据库扫描约每两秒报告一次状态。扫描阶段无法预先知道总行数，显示活动状态；写出阶段显示行数进度。最终 JSON 汇总写入 stdout，进度写入 stderr，可用 `--quiet` 关闭。全部股票模式即使只有一只股票也使用批量目录结构。

```powershell
python export_replay_day.py --source market_archive/ipc_sessions --symbol SOXL.BL TSLA.BL NVDA.BL --start-date 2026-10-20 --end-date 2026-10-23 --output D:\replay_exports\batch_2026-10-20_2026-10-23
```

日期范围包含首尾两天。`--symbol` 支持空格分隔、逗号分隔或重复指定；股票代码自动转大写并去重。多只股票同一天可使用 `--symbol SOXL.BL TSLA.BL --date 2026-10-23`。`--date` 与 `--start-date/--end-date` 二选一，起止日期必须同时提供。

批量输出根目录下，每个股票每天生成独立目录，例如 `SOXL.BL_2026-10-23/manifest.json`，可单独加载回放。根目录的 `batch_manifest.json` 记录成功包和无有效数据而跳过的组合（包括周末或无录制日期）；全部无数据时只生成汇总文件。批量根目录必须不存在，任何其他错误都会清理本次暂存结果。单股票配合 `--date` 仍直接输出到指定目录，与旧命令兼容；使用日期范围即使仅一天也生成批量目录。

批量模式逐股票、逐日期扫描源库，范围越大耗时越长；时区和分块参数对所有包统一生效。

新录制库文件名格式为 `2026-10-23_040000_BJT_<session_id>.sqlite3`，前缀表示 Hub 会话开始的北京时间，不是数据仅包含的日期。会话跨午夜仍写入同一库，实际覆盖日期以库内 `coverage` 表为准。旧版 `<session_id>.sqlite3` 继续追加，不自动重命名；重启 worker 不会拆分已有会话。目录导出同时兼容两种名称。不要在录制过程中手动重命名 SQLite 或其 WAL/SHM 文件。

命令在仓库根目录执行：

```powershell
python export_replay_day.py --source market_archive/ipc_sessions --symbol SOXL.BL --date 2026-10-23 --output D:\replay_exports\SOXL.BL_2026-10-23
```

--source 可以是数据库或目录，可重复指定；目录递归发现 *.sqlite3。源库只读，不要求索引，不修改 Hub。大库无索引时离线扫描可能耗时，多个源库依次取得各自的一致读事务，不代表同一个全局快照；建议在当天录制结束后导出。

日期默认北京时间接收日期 [00:00, 次日00:00)，不是交易所 Date 字段。美股跨午夜应明确选择接收日期口径，例如 `--timezone=-04:00`；固定偏移不自动处理夏令时。真正按交易所交易日筛选属于后续功能，不能把北京时间自然日称为完整美股交易日。

输出目录必须不存在，不覆盖旧包。默认每块最多 60 秒或 20000 条有效事件，可通过 --chunk-seconds / --max-events 调整。

- manifest.json：股票、日期口径、数据源、各会话观测首末时间、计数、分块清单及质量说明。
- chunk_00000.json 等：initial_book、session_id、start_ns、last_ns、ordered_events（盘口和成交联合排序，保留纳秒时间和会话内事件序号）。

记录按 received_ns、session_id、seq 排序；跨会话同纳秒使用 session_id 作确定性顺序，不代表真实先后。相同 session_id/seq 的相同原始行去重，内容冲突立即失败；不同会话不会按价格数量删除成交。

会话变化清空盘口，标为 partial；重叠会话保留全部记录，可能重复计算真实成交，不保证合并后统计无重复。manifest 的会话首末时间用于人工检查可能的中断，不将静默自动认定为录制丢失。日期前盘口不回填，初始完整性恒为 false。

先在临时目录归并和生成分块，再发布最终目录；失败清理暂存目录。磁盘归并避免将全天事件全部放进内存。旧 HTML 当前不能直接导入该回放包，页面加载 manifest 和按块读取是下一项功能。

验证：`python -m unittest discover -s tests -p 'test_*replay*.py'` 共 32 个测试通过；新增测试覆盖跨库、同会话副本去重、日期结束排除、分块盘口种子、会话切换重置、禁止覆盖及失败不发布。尚未完成真实全天跨库对账。

## 页面加载本地回放包

启动 replay_local_server.py 后刷新页面，点击顶部「加载本地回放包」，选择包含 manifest.json 的整个目录，例如 D:\replay_exports\SOXL.BL_2026-10-23。浏览器可能要求确认读取所选文件夹，确认后点击播放。也可直接用浏览器打开 public/sqlite-replay.html，本地包播放不依赖 catalog/API（目录查询失败提示不影响本地包读取）。

页面逐块读取并预取下一块；每块使用包内 initial_book，会话切换保持导出器的盘口重置语义。成交累计量跨块延续，成交列表与进度条仍只展示当前块。刷新或重新选择包会从头开始。缺失分块在首次加载时提示，分块内容损坏在读取时暂停提示。文件内容仅在用户选择的本地文件夹中读取，不上传。

测试：node tests/check_package_player.cjs（文件夹加载、预取、会话重置、累计量），node tests/check_chunk_player.cjs（在线分块兼容）。本轮未执行真实回放包的浏览器操作验证。
# L1 事件流

导出默认包含数据库中 `feed='l1'` 的事件，无需增加命令参数，也无需修改数据库。
`ordered_events` 中的 L1 保存接收时间、归档序号、买卖报价等解析值及原始 `fields`。
L1/L1DB 均使用 `feed='l1'`，不计入 L2 档位或成交量。
日期与时间轴按 Hub `received_ns` 对齐，不使用 MarketTime 或外部数据库的写入时间。
无效数字计入 `counts.l1_invalid`，成功导出计入 `counts.l1_exported`。

各分块的 `initial_l1` 为同会话此前最新的合并状态（单侧更新保留另一侧报价），
会话切换时清空，不回填日期开始前的 L1。新版页面自动使用包内 L1，并保留旧包的外部 L1 导入。
输出文件夹已存在时不会覆盖，可指定新的输出路径，例如 `CWENE.TR_2026-10-26_with_L1`。
