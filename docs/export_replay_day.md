# 单股全天离线回放包导出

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
