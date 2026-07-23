# S5 双重过滤策略开发计划

**目标**：在 `gap_surge_detector.py` 中新增 S5-双重过滤策略，解决低流动性品种（如 LRCX.BL）的误报问题。

**核心思路**：同时满足两个条件才触发：
- 条件A：滚动窗口成交量 ≥ max(基准均量 × N倍, 绝对量下限)
- 条件B：当前价突破过去 N 分钟历史最高价 + margin

---

## 背景：当前问题

| 误报时间 | 策略 | 为什么误报 | 当时量 | 当时价 vs 历史高 |
|---------|------|-----------|--------|----------------|
| 08:32 | S4-VWAP突破 | 基准量≈0，229手看起来是5.6x | 229手/60s | 351.42 ≈ 当日高点 |
| 08:34 | S2-成交量爆发 | 基准量≈0，218手看起来是8.4x | 218手/30s | 351.42，没突破新高 |
| 09:15 | S3-买方扫单 | 买占100%但价格350，低于开盘高 | 255手买 | 350.36 < 351.80 |
| 11:59 | S1-价格动量 | 正常波动$1.18就触发 | 1041手/min | 355.40，历史高355.xx |
| **13:00** | **无** | **真实事件，无策略触发** | **3857手/min** | **355.85→361，明显突破** |

S5 的两个条件可以同时过滤掉前4个误报，并在 13:00 正确触发。

---

## Step 1：添加 S5 参数

**要做什么**

在 `gap_surge_detector.py` 的参数区（S4 参数之后）添加 S5 的 6 个命令行参数。

**修改文件**：`gap_surge_detector.py`

**找到位置**：
```python
# S4: VWAP突破
parser.add_argument('--s4-vwap-dev', ...
...
parser.add_argument('--s4-window', ...

# 调试
parser.add_argument('--debug-direction', ...
```

**插入代码**（在 S4 参数块和 `# 调试` 之间）：
```python
# S5: 双重过滤（低流动性品种专用）
# 条件A：滚动量 >= max(基准均量 × multiplier, min_abs_vol)
# 条件B：当前价 >= 过去 lookback 分钟最高价 + margin
parser.add_argument('--s5-lookback',      type=int,   default=60,   help='S5 价格高点回望分钟数（默认60）')
parser.add_argument('--s5-margin',        type=float, default=0.5,  help='S5 突破历史高点所需最小幅度$（默认0.5）')
parser.add_argument('--s5-vol-window',    type=int,   default=30,   help='S5 成交量统计窗口秒（默认30）')
parser.add_argument('--s5-multiplier',    type=float, default=10.0, help='S5 成交量相对基准倍数（默认10x）')
parser.add_argument('--s5-min-abs-vol',   type=int,   default=500,  help='S5 窗口内最小绝对成交量（默认500手）')
parser.add_argument('--s5-baseline-mins', type=int,   default=20,   help='S5 基准均量计算分钟数（默认20）')
```

**如何验证**：
```bash
python gap_surge_detector.py --help
```

**DoD**：`--help` 输出中能看到 `--s5-lookback`、`--s5-margin`、`--s5-vol-window`、`--s5-multiplier`、`--s5-min-abs-vol`、`--s5-baseline-mins` 六个参数。

**Git**：
```bash
git add gap_surge_detector.py
git commit -m "feat: add S5 DualFilter CLI parameters"
```

---

## Step 2：实现 S5_DualFilter 类

**要做什么**

在 `S4_VwapBreakout` 类结束之后、`# 4. 回测引擎` 注释之前，插入 `S5_DualFilter` 类。

**修改文件**：`gap_surge_detector.py`

**找到位置**：
```python
        vol_ratio = win_vol / expected
        if dev_pct >= args.s4_vwap_dev and vol_ratio >= args.s4_vol_multiplier:
            self.state.trigger(ts, price,
                f"VWAP={day_vwap:.2f} 偏离={dev_pct:.2f}% "
                f"窗口量={win_vol} {vol_ratio:.1f}x")


# ══════════════════════════════════════════════════════════════
# 4. 回测引擎
```

**在 S4 类结束后、`# 4. 回测引擎` 之前插入**：
```python

class S5_DualFilter:
    """双重过滤策略（低流动性品种专用）。
    必须同时满足：
      条件A — 滚动 vol_window 秒内成交量 >= max(基准均量×multiplier, min_abs_vol)
      条件B — 当前价 >= 过去 lookback 分钟最高价 + margin
    两条件缺一不可，彻底消除低流动性误报。
    """
    def __init__(self):
        self.win_buf:  deque = deque()   # (ts, size) 量窗口
        self.base_buf: deque = deque()   # (ts, size) 基准窗口
        self.high_buf: deque = deque()   # (ts, price) 历史高点窗口
        self.state = AlertState('S5-双重过滤')

    def feed(self, ts, price, size, side, active):
        # 记录 prior_high（当前 tick 入 buf 之前的最高价）
        cutoff_high = ts - datetime.timedelta(minutes=args.s5_lookback)
        while self.high_buf and self.high_buf[0][0] < cutoff_high:
            self.high_buf.popleft()
        prior_high = max((x[1] for x in self.high_buf), default=0.0)
        self.high_buf.append((ts, price))

        self.win_buf.append((ts, size))
        self.base_buf.append((ts, size))
        cutoff_win  = ts - datetime.timedelta(seconds=args.s5_vol_window)
        cutoff_base = ts - datetime.timedelta(minutes=args.s5_baseline_mins)
        while self.win_buf  and self.win_buf[0][0]  < cutoff_win:  self.win_buf.popleft()
        while self.base_buf and self.base_buf[0][0] < cutoff_base: self.base_buf.popleft()

        if not active or self.state.alerted:
            return

        # 条件B：价格突破历史高点 + margin
        if prior_high <= 0 or price < prior_high + args.s5_margin:
            return

        # 条件A-1：绝对量下限
        win_vol = sum(x[1] for x in self.win_buf)
        if win_vol < args.s5_min_abs_vol:
            return

        # 条件A-2：相对基准倍数
        if len(self.base_buf) >= 2:
            base_dur = (self.base_buf[-1][0] - self.base_buf[0][0]).total_seconds()
            if base_dur > 0:
                base_per_sec = sum(x[1] for x in self.base_buf) / base_dur
                expected = base_per_sec * args.s5_vol_window
                if expected > 0 and (win_vol / expected) < args.s5_multiplier:
                    return

        self.state.trigger(ts, price,
            f"突破={prior_high:.2f}+{args.s5_margin}={prior_high+args.s5_margin:.2f} "
            f"窗口{args.s5_vol_window}s量={win_vol}(≥{args.s5_min_abs_vol}) "
            f"≥{args.s5_multiplier}x")
```

**如何验证**：
```bash
python -c "import gap_surge_detector"
```
无报错即可（此时 S5 还没接入回测，只验证语法）。

**DoD**：`python -c "import gap_surge_detector"` 无 SyntaxError / NameError。

**Git**：
```bash
git add gap_surge_detector.py
git commit -m "feat: implement S5_DualFilter class"
```

---

## Step 3：将 S5 接入回测引擎

**要做什么**

在 `run_backtest` 函数的 `strategies` 列表里加入 `S5_DualFilter()`。

**修改文件**：`gap_surge_detector.py`

**找到位置**：
```python
    strategies = [
        S1_PriceMomentum(),
        S2_VolumeSurge(),
        S3_BuySweep(),
        S4_VwapBreakout(),
    ]
```

**改为**：
```python
    strategies = [
        S1_PriceMomentum(),
        S2_VolumeSurge(),
        S3_BuySweep(),
        S4_VwapBreakout(),
        S5_DualFilter(),
    ]
```

**如何验证**：
```bash
python gap_surge_detector.py --tos TOS_LRCX.BL_2026-07-15.csv --event-time 13:00:00
```

观察输出：
- 进度条由 `已预警=N/4` 变为 `已预警=N/5`
- 报告表格出现 `S5-双重过滤` 行
- S5 不应在 13:00 之前触发（如触发，说明参数需要调整）

**DoD**：
1. 运行不报错
2. 报告中出现 `S5-双重过滤` 行
3. S5 触发时间晚于或等于 13:00:00（若早于 13:00 触发，执行 Step 4 调参）

**Git**：
```bash
git add gap_surge_detector.py
git commit -m "feat: register S5_DualFilter in backtest engine"
```

---

## Step 4：更新报告参数摘要

**要做什么**

在 `print_report` 函数末尾的参数摘要区加上 S5 的参数输出。

**修改文件**：`gap_surge_detector.py`

**找到位置**：
```python
    print(f"  S4 VWAP突破:  偏离≥{args.s4_vwap_dev}%  成交量≥{args.s4_vol_multiplier}x  窗口={args.s4_window}s")
    print(f"  预热: {args.warmup_mins}min\n")
```

**改为**：
```python
    print(f"  S4 VWAP突破:  偏离≥{args.s4_vwap_dev}%  成交量≥{args.s4_vol_multiplier}x  窗口={args.s4_window}s")
    print(f"  S5 双重过滤:  突破高点+${args.s5_margin}(回望{args.s5_lookback}min)  "
          f"量窗口={args.s5_vol_window}s  ≥{args.s5_multiplier}x且≥{args.s5_min_abs_vol}手  基准={args.s5_baseline_mins}min")
    print(f"  预热: {args.warmup_mins}min\n")
```

**如何验证**：
```bash
python gap_surge_detector.py --tos TOS_LRCX.BL_2026-07-15.csv --event-time 13:00:00
```

查看报告末尾，能看到 S5 参数行。

**DoD**：报告 `── 策略参数 ──` 区域出现 `S5 双重过滤:` 一行，参数值与命令行一致。

**Git**：
```bash
git add gap_surge_detector.py
git commit -m "feat: add S5 params to report summary"
```

---

## Step 5：调参验证（如 S5 在 13:00 前触发）

若 Step 3 发现 S5 仍有误报，用以下命令调参：

```bash
# 提高绝对量下限（默认500，可试800）
python gap_surge_detector.py --tos TOS_LRCX.BL_2026-07-15.csv --event-time 13:00:00 \
  --s5-min-abs-vol 800

# 提高突破幅度（默认$0.5，可试$1.0）
python gap_surge_detector.py --tos TOS_LRCX.BL_2026-07-15.csv --event-time 13:00:00 \
  --s5-margin 1.0

# 两者同时提高
python gap_surge_detector.py --tos TOS_LRCX.BL_2026-07-15.csv --event-time 13:00:00 \
  --s5-min-abs-vol 800 --s5-margin 1.0 --s5-multiplier 15
```

**参数调整参考表**（基于分析数据）：

| 参数 | 默认值 | 理由 |
|------|--------|------|
| `--s5-min-abs-vol` | 500 | 13:00 事件30s量≈2000手，500是安全下限 |
| `--s5-margin` | 0.5 | 正常波动<$0.3，$0.5可过滤噪声 |
| `--s5-multiplier` | 10 | 事件量是均量30x，10x留有余量 |
| `--s5-lookback` | 60 | 回望1小时，避免盘初极低基准 |

**DoD**：
1. S5 不在 08:30-12:59 任何时间触发
2. S5 在 13:00 附近（±60秒内）触发
3. `领先事件` 列显示正值（S5 在事件前或事件触发时报警）

---

## 完成后的预期输出

```
策略                     预警时间           价格      领先事件      距高点
-------------------- ------------------ -------- ------------ ----------
S1-价格动量          11:59:00.444       355.40   +3659.6s     +12.70
S2-成交量爆发        08:34:33.995       351.42   +15926.0s    +16.68
S3-买方扫单          09:15:28.597       350.36   +13471.4s    +17.74
S4-VWAP突破          08:32:35.505       351.42   +16044.5s    +16.68
S5-双重过滤          13:00:xx.xxx       355.xx   +xx.xs       +xx.xx   ← 只在事件时触发
```

---

## 文件变更汇总

| 步骤 | 修改位置 | 行数变化 |
|------|---------|---------|
| Step 1 | 参数区 S4 之后 | +7 行 |
| Step 2 | S4 类结束后 | +40 行 |
| Step 3 | `run_backtest` strategies 列表 | +1 行 |
| Step 4 | `print_report` 参数摘要 | +2 行 |

**只修改 `gap_surge_detector.py` 一个文件，共约 +50 行。**
