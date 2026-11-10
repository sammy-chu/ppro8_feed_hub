# LITZ.BL 2026-10-27 检测核查

输入：`D:\replay_exports\export_LITZ.BL_2026-10-27`，412 个 chunk，
603 笔 TOS、7,397 条 L1、310,847 条 L2。六份粘贴附件相同，共 7 条事件。
下列时间均为 Asia/Shanghai 的成交 MarketTime；簇数以 CLUSTER_DETECTED 计，
不把 CONFIRMED、EXTENDED、EXPIRED 重复算作新簇。

## 结论

旧 Hub 附带收包时最新 L1，可能晚于延迟到达的成交。检测器正确拒绝未来报价，
但 Hub 丢失较早的有效报价，造成可恢复的漏检。按收包顺序重建旧逻辑后，
再按成交时间重放，精确复现附件的 7 条生命周期事件。

| Profile | 原检测簇数 | 修复后簇数 | 原生命周期事件数 | 修复后生命周期事件数 |
| --- | ---: | ---: | ---: | ---: |
| split | 1 | 2 | 2 | 6 |
| absorption | 2 | 4 | 5 | 12 |

有效且位于价差内的逐笔报价从 447 笔增至 485 笔；缺失/未来报价从 51 笔降至 0 笔。
价差外成交从 105 笔变为 118 笔：一部分原先的未来报价，在匹配历史后仍不满足价差条件。

| 首次检测时间 | 价格 × 股数 | Profile | 核查结果 |
| --- | --- | --- | --- |
| 14:13:34.784 | 29.22 × 50 | split / absorption | 恢复漏检；后续分别达到 7 / 8 笔 |
| 14:34:16.964 | 29.35 × 50 | split / absorption | 原有信号保留，5 笔 |
| 15:52:24.404 | 29.24 × 50 | absorption | 原有信号保留，后续达到 6 笔 |
| 15:52:40.449 | 29.24 × 50 | absorption | 恢复漏检，5 笔、96ms |

14:13:34.784 的部分成交原先附带 14:13:34.955 的 L1，被判为未来报价。
当时已经收到的 14:13:32.687 报价为 29.20 / 29.30，覆盖 29.22 成交价。
15:52:40.432、40.449 的成交原先附带 15:52:40.583 报价；此前
15:52:36.289 的 29.17 / 29.24 报价可合法支持这组 absorption。

## 仍被排除的候选

- 13:33:02.096 起的 29.12 × 50 同价同量成交：历史 L1 为 29.13 / 29.22，
  成交价低于 Bid。即使达到笔数和时间阈值，也不满足现行逐笔报价规则。
- 15:52:23.589 起的 29.24 × 50 早期成交：最新报价为未来的 15:52:23.685，
  回退后此前 Ask 为 29.23，成交价高于 Ask。因此不能把这一段修复为 split。
  23.753 之后的合法后缀继续形成原有 absorption。
- 15:52:40 的簇跨度 96ms，超过 split 的 50ms；恢复 absorption 不意味着也应恢复 split。

## 修复与复现

`detection_common/quote_history.py` 按每侧 MarketTime 选择当时已收到的历史报价，
支持单侧更新、L1 乱序、同一时间更新的收包顺序及跨午夜匹配。
`ppro8_feed_hub.py` 在写 TOS Stream 前使用此历史匹配；检测阈值与未来报价拒绝规则保持原值。
每只股票每侧最多保留 256 次报价更新，超出缓存的延迟成交仍可能缺少证据。

```powershell
py audit_microstructure_replay.py D:\replay_exports\export_LITZ.BL_2026-10-27 --output logs\litz_microstructure_audit
py -m microstructure.engine --file logs\litz_microstructure_audit\symbols.txt --profile split --tick-map logs\litz_microstructure_audit\ticks.csv --state-file logs\litz_microstructure_audit\split.sqlite3
py -m microstructure.engine --file logs\litz_microstructure_audit\symbols.txt --profile absorption --tick-map logs\litz_microstructure_audit\ticks.csv --state-file logs\litz_microstructure_audit\absorption.sqlite3
```

完整证据位于生成的 `logs/litz_microstructure_audit/audit.json`。回放使用合成成交 ID，
不是原 Redis ID；仅用于独立核查，不自动回填生产库。导出覆盖存在会话间空档，
本结论仅适用于提供的 603 笔成交，不能证明全天所有成交均完整。

生效需要重启更新后的 Hub；既有 Stream 和生产信号不会自动补算。

## 验证结果

- `test_quote_history.py` 3 项、`test_tos_detectors.py` 18 项、`test_l2_raw_recorder.py`
  16 项，共 37 项通过；包括真实 Hub 回调路径中延迟成交的报价选择。
- 实际 `microstructure.engine` CSV 回放：两种 profile 各处理 603 笔，
  `late=0`、`invalid=0`；split 输出 6 条事件，absorption 输出 12 条事件。
- 两种 profile 使用原 checkpoint 再次运行均未新增事件。
- 修改的 Python 文件编译及 `git diff --check` 通过。
