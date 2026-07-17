# Top 30 机会 K线图批量绘制 — MVP 开发步骤 
 
## 概述 
 
创建 `plot_top30_klines.py`，从 events CSV 读取 Top 30 机会，从 DB 获取全天 K 线，绘制带区间标注的 K 线图并保存为 PNG。 
 
--- 
 
## Step 1: 脚本骨架 — 读取 CSV 并输出 Top 30 列表 
 
### 要做什么 
 
创建 `plot_top30_klines.py`，仅实现参数解析和 CSV 读取逻辑。 
 
**新建文件：** `plot_top30_klines.py` 
 
```python 
""" 
批量绘制 Top 30 机会的 K 线图 
""" 
import os 
import argparse 
import pandas as pd 
 
parser = argparse.ArgumentParser(description='绘制 Top30 机会 K线图') 
parser.add_argument('--events-csv', type=str, required=True, help='events CSV 文件路径') 
parser.add_argument('--top-n', type=int, default=30, help='取前N条') 
parser.add_argument('--output-dir', type=str, default='./kline_charts/', help='输出目录') 
parser.add_argument('--start-time', type=str, default='08:00', help='K线起始时间') 
parser.add_argument('--end-time', type=str, default='16:00', help='K线结束时间') 
args = parser.parse_args() 
 
 
def load_top_opportunities(csv_path: str, top_n: int) -> pd.DataFrame: 
    """读取 events CSV，按 opportunity_score 降序，每个 (symbol, trade_date) 取最高分。""" 
    df = pd.read_csv(csv_path) 
 
    # 仅保留验证通过的信号 
    df = df[df['v_validated'] == True].copy() 
 
    # 按 opportunity_score 降序 
    df = df.sort_values('opportunity_score', ascending=False) 
 
    # 每个 (symbol, trade_date) 取最高分 
    df = df.drop_duplicates(subset=['symbol', 'trade_date'], keep='first') 
 
    # 再按 score 排序取 top_n 
    df = df.head(top_n).reset_index(drop=True) 
    return df 
 
 
def main(): 
    top = load_top_opportunities(args.events_csv, args.top_n) 
    print(f"Top {len(top)} 机会:") 
    print(f"{'#':<4}{'Symbol':<12}{'Date':<14}{'Time':<8}{'VA':<20}{'Score'}") 
    print("-" * 60) 
    for i, row in top.iterrows(): 
        print(f"{i+1:<4}{row['symbol']:<12}{row['trade_date']:<14}" 
              f"{row['confirmed_time']:<8}" 
              f"${row['va_low']:.2f}-${row['va_high']:.2f}" 
              f"({row['range_width']:.2f})  " 
              f"{row['opportunity_score']:.1f}") 
 
 
if __name__ == '__main__': 
    main() 
``` 
 
### 如何验证 
 
```bash 
cd f:\TradingPlatform\ppro8-feed-hub 
python plot_top30_klines.py --events-csv range_arb_v2_2026-06-24_2026-07-13_events.csv 
``` 
 
### DoD 
 
- 脚本无报错运行 
- 输出表格包含 ≤30 行（symbol, date, confirmed_time, VA范围, score） 
- 结果按 opportunity_score 降序排列 
 
### Git 
 
```bash 
git add plot_top30_klines.py 
git commit -m "feat: step1 - parse events CSV and list top 30" 
``` 
 
--- 
 
## Step 2: 连接数据库获取单只股票 K 线 
 
### 要做什么 
 
在 `plot_top30_klines.py` 中添加 `fetch_kline()` 函数，并在 main 中对第一条记录做测试查询。 
 
**修改文件：** `plot_top30_klines.py`，在 `load_top_opportunities` 之后添加： 
 
```python 
import psycopg2 
 
DB_CONFIG = { 
    'host':     os.getenv('DB_HOST', 'localhost'), 
    'port':     int(os.getenv('DB_PORT', '5432')), 
    'dbname':   os.getenv('DB_NAME', 'ppro8_market_data'), 
    'user':     os.getenv('DB_USER', 'postgres'), 
    'password': os.getenv('DB_PASSWORD', 'postgres'), 
    'connect_timeout': 30, 
} 
 
 
def fetch_kline(symbol: str, trade_date: str, start_time: str, end_time: str) -> pd.DataFrame: 
    """从 DB 获取指定股票全天 1 分钟 K 线，返回 mplfinance 兼容 DataFrame。""" 
    conn = psycopg2.connect(**DB_CONFIG) 
    sql = """ 
        SELECT bar_time, open, high, low, close, volume 
        FROM market_data.minute_bars 
        WHERE trade_date = %s 
          AND symbol = %s 
          AND bar_time >= %s::timestamp 
          AND bar_time <= %s::timestamp 
          AND synthetic = 'f' 
        ORDER BY bar_time 
    """ 
    params = [trade_date, symbol, 
              f"{trade_date} {start_time}:00", 
              f"{trade_date} {end_time}:00"] 
    df = pd.read_sql(sql, conn, params=params) 
    conn.close() 
 
    if df.empty: 
        return df 
 
    df['bar_time'] = pd.to_datetime(df['bar_time']) 
    df.set_index('bar_time', inplace=True) 
    df = df.rename(columns={'open': 'Open', 'high': 'High', 'low': 'Low', 
                            'close': 'Close', 'volume': 'Volume'}) 
    df = df.astype(float) 
    return df 
``` 
 
**修改 `main()` 末尾添加测试：** 
 
```python 
    # 测试: 获取第一条记录的K线 
    first = top.iloc[0] 
    print(f"\n测试获取 K线: {first['symbol']} {first['trade_date']}") 
    kdf = fetch_kline(first['symbol'], first['trade_date'], 
                      args.start_time, args.end_time) 
    print(f"  获取 {len(kdf)} 条K线, 时间: {kdf.index[0]} ~ {kdf.index[-1]}") 
``` 
 
### 如何验证 
 
```bash 
python plot_top30_klines.py --events-csv range_arb_v2_2026-06-24_2026-07-13_events.csv 
``` 
 
### DoD 
 
- 成功连接 DB，无连接错误 
- 打印出 K 线行数（预期 > 0）和时间范围 
- DataFrame 列名为 Open/High/Low/Close/Volume，index 为 DatetimeIndex 
 
### Git 
 
```bash 
git add plot_top30_klines.py 
git commit -m "feat: step2 - fetch kline from DB" 
``` 
 
--- 
 
## Step 3: 绘制单张 K 线图（带区间标注） 
 
### 要做什么 
 
添加 `plot_one()` 函数，对第一条记录生成一张测试 PNG。 
 
**修改文件：** `plot_top30_klines.py`，添加： 
 
```python 
import mplfinance as mpf 
import matplotlib.pyplot as plt 
from datetime import datetime 
 
 
def plot_one(df: pd.DataFrame, symbol: str, trade_date: str, 
             va_low: float, va_high: float, confirmed_time: str, 
             score: float, output_path: str): 
    """绘制带区间标注的 K 线图并保存。""" 
    if df.empty: 
        print(f"  [SKIP] {symbol} {trade_date}: 无数据") 
        return False 
 
    # 区间水平线 
    hlines = dict(hlines=[va_low, va_high], 
                  colors=['blue', 'red'], 
                  linewidths=[1.5, 1.5], 
                  linestyle='--') 
 
    # confirmed_time 垂直线 
    vlines_list = [] 
    try: 
        ct = pd.Timestamp(f"{trade_date} {confirmed_time}:00") 
        if ct in df.index or (df.index[0] <= ct <= df.index[-1]): 
            vlines_list.append(ct) 
    except Exception: 
        pass 
 
    vlines = dict(vlines=vlines_list, colors=['green'], 
                  linewidths=[2], linestyle='-') if vlines_list else {} 
 
    title = f"{symbol} | {trade_date} | Score={score:.0f} | VA=${va_low:.2f}-${va_high:.2f}" 
 
    kwargs = dict( 
        type='candle', 
        volume=True, 
        title=title, 
        style='charles', 
        figsize=(20, 8), 
        hlines=hlines, 
        savefig=output_path, 
    ) 
    if vlines: 
        kwargs['vlines'] = vlines 
 
    mpf.plot(df, **kwargs) 
    plt.close('all') 
    return True 
``` 
 
**修改 `main()` 末尾，替换测试部分：** 
 
```python 
    # 测试: 绘制第一条 
    first = top.iloc[0] 
    print(f"\n测试绘图: {first['symbol']} {first['trade_date']}") 
    kdf = fetch_kline(first['symbol'], first['trade_date'], 
                      args.start_time, args.end_time) 
    os.makedirs(args.output_dir, exist_ok=True) 
    out_path = os.path.join(args.output_dir, f"01_{first['symbol']}_{first['trade_date']}.png") 
    ok = plot_one(kdf, first['symbol'], first['trade_date'], 
                  first['va_low'], first['va_high'], 
                  first['confirmed_time'], first['opportunity_score'], out_path) 
    if ok: 
        print(f"  已保存: {out_path}") 
``` 
 
### 如何验证 
 
```bash 
python plot_top30_klines.py --events-csv range_arb_v2_2026-06-24_2026-07-13_events.csv 
# 查看输出文件 
dir kline_charts\*.png 
``` 
 
### DoD 
 
- `kline_charts/` 下生成一张 PNG 
- 图片包含 K 线蜡烛图 + 成交量 
- 区间上下沿有蓝/红虚线标注 
- confirmed_time 有绿色竖线标注 
- 标题包含 symbol、日期、score、VA 范围 
 
### Git 
 
```bash 
git add plot_top30_klines.py 
git commit -m "feat: step3 - plot single kline chart with VA annotation" 
``` 
 
--- 
 
## Step 4: 批量循环 — 生成全部 Top 30 
 
### 要做什么 
 
将 main() 中的测试代码替换为完整循环逻辑。 
 
**修改文件：** `plot_top30_klines.py`，`main()` 函数最终版： 
 
```python 
def main(): 
    top = load_top_opportunities(args.events_csv, args.top_n) 
    print(f"Top {len(top)} 机会，开始绘制 K 线图...") 
    print(f"输出目录: {args.output_dir}\n") 
 
    os.makedirs(args.output_dir, exist_ok=True) 
 
    success = 0 
    failed = 0 
 
    for i, row in top.iterrows(): 
        rank = i + 1 
        sym = row['symbol'] 
        date = row['trade_date'] 
        print(f"  [{rank}/{len(top)}] {sym} {date} (score={row['opportunity_score']:.0f})...", end=' ') 
 
        try: 
            kdf = fetch_kline(sym, date, args.start_time, args.end_time) 
            out_path = os.path.join(args.output_dir, 
                                    f"{rank:02d}_{sym.replace('.', '_')}_{date}.png") 
            ok = plot_one(kdf, sym, date, 
                          row['va_low'], row['va_high'], 
                          str(row['confirmed_time']), 
                          row['opportunity_score'], out_path) 
            if ok: 
                print("OK") 
                success += 1 
            else: 
                print("SKIP (no data)") 
                failed += 1 
        except Exception as e: 
            print(f"FAIL: {e}") 
            failed += 1 
 
    print(f"\n完成! 成功: {success}, 失败: {failed}") 
    print(f"图表保存在: {os.path.abspath(args.output_dir)}") 
``` 
 
### 如何验证 
 
```bash 
python plot_top30_klines.py --events-csv range_arb_v2_2026-06-24_2026-07-13_events.csv 
dir kline_charts\*.png /b | find /c /v "" 
``` 
 
### DoD 
 
- 脚本完整运行，打印进度 [1/30]...[30/30] 
- `kline_charts/` 下生成约 30 张 PNG（部分可能因数据缺失跳过） 
- 单只失败不影响其余标的 
- 最终打印成功/失败统计 
 
### Git 
 
```bash 
git add plot_top30_klines.py 
git commit -m "feat: step4 - batch plot all top 30 kline charts" 
``` 
 
--- 
 
## 完整文件结构 
 
``` 
ppro8-feed-hub/ 
├── plot_top30_klines.py          # 新建 (本次开发) 
├── kline_charts/                  # 输出目录 (自动创建) 
│   ├── 01_SMR_BL_2026-07-03.png 
│   ├── 02_SMR_BL_2026-06-30.png 
│   └── ... 
├── range_arb_v2_2026-06-24_2026-07-13_events.csv  # 输入 
└── ... 
``` 
 
## 依赖 
 
```bash 
pip install mplfinance psycopg2-binary pandas matplotlib 
```