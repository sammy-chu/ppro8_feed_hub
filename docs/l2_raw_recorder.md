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
