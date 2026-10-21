"""
绘制区间套利回测结果中所有标的的K线图
从 DB 加载1分钟K线, 过滤synthetic, 用 mplfinance 绘制蜡烛图+成交量
标注区间上下沿(水平虚线)
"""

import os
import psycopg2
import pandas as pd
import mplfinance as mpf

TRADE_DATE = '2026-07-10'
OUT_DIR = 'range_arb_kline_charts'
os.makedirs(OUT_DIR, exist_ok=True)

DB_CONFIG = {
    'host': os.getenv('DB_HOST', 'localhost'),
    'port': int(os.getenv('DB_PORT', '5432')),
    'dbname': os.getenv('DB_NAME', 'ppro8_market_data'),
    'user': os.getenv('DB_USER', 'postgres'),
    'password': os.getenv('DB_PASSWORD', 'postgres'),
    'connect_timeout': 30,
}

# 回测结果: (symbol, win_start, win_end, range_low, range_high)
RESULTS = [
    ("ALAB.BL", "14:05", "14:27", 415.9, 420.3),
    ("AMAT.BL", "14:52", "15:23", 581.0, 584.5),
    ("ARM.BL", "14:20", "14:36", 329.2, 332.1),
    ("ASML.BL", "13:30", "13:46", 1814.2, 1819.7),
    ("KORU.BL", "13:43", "14:18", 550.6, 555.1),
    ("LITE.BL", "13:53", "14:14", 780.0, 784.5),
    ("MU.BL", "13:08", "13:51", 981.5, 984.4),
    ("SNDK.BL", "13:36", "13:47", 1836.9, 1844.6),
    ("WDC.BL", "13:44", "14:03", 573.3, 577.7),
    ("MUU.BL", "13:14", "14:05", 744.1, 749.5),
    ("AMD.BL", "14:04", "14:41", 545.8, 547.8),
    ("COHR.BL", "14:56", "15:22", 321.1, 322.8),
    ("DELL.BL", "13:53", "14:05", 447.0, 450.3),
    ("JLHL.BL", "15:48", "16:00", 21.6, 23.1),
    ("SMH.BL", "14:54", "15:13", 603.6, 605.2),
    ("GEV.BL", "13:54", "14:05", 1075.3, 1077.7),
    ("LRCX.BL", "15:00", "15:15", 350.1, 351.9),
    ("TSM.BL", "14:45", "14:55", 438.5, 440.0),
    ("ACMR.BL", "15:08", "15:18", 102.0, 103.8),
    ("AVGO.BL", "14:09", "14:19", 398.0, 399.5),
    ("META.BL", "15:02", "15:13", 636.1, 637.6),
    ("SOXX.BL", "13:03", "13:16", 580.4, 582.0),
    ("CRDO.BL", "14:14", "14:28", 266.4, 268.2),
    ("NBIS.BL", "14:19", "14:29", 213.6, 215.2),
    ("GLW.BL", "15:07", "15:17", 191.1, 193.1),
    ("MRVL.BL", "14:25", "14:35", 240.3, 242.1),
]

def main():
    symbols = [r[0] for r in RESULTS]
    print(f"从DB加载 {len(symbols)} 只股票K线 ({TRADE_DATE})...")

    conn = psycopg2.connect(**DB_CONFIG)
    sql = """
        SELECT symbol, bar_time, open, high, low, close, volume, synthetic
        FROM market_data.minute_bars
        WHERE trade_date = %s AND symbol = ANY(%s)
        ORDER BY symbol, bar_time
    """
    df = pd.read_sql(sql, conn, params=[TRADE_DATE, symbols])
    conn.close()
    print(f"加载 {len(df)} 条K线\n")

    for symbol, win_start, win_end, range_low, range_high in RESULTS:
        sym_df = df[df['symbol'] == symbol].copy()
        if sym_df.empty:
            print(f"  - {symbol} 无数据")
            continue

        # 与 plot_kline.py 相同逻辑: 过滤synthetic, 设置index
        sym_df['bar_time'] = pd.to_datetime(sym_df['bar_time'])
        sym_df = sym_df[sym_df['synthetic'] != True].copy()
        if 'synthetic' in sym_df.columns:
            sym_df = sym_df[sym_df['synthetic'].astype(str).isin(['f', 'False', '0', 'false'])].copy()
        sym_df.set_index('bar_time', inplace=True)
        sym_df = sym_df[['open', 'high', 'low', 'close', 'volume']].rename(columns={
            'open': 'Open', 'high': 'High', 'low': 'Low', 'close': 'Close', 'volume': 'Volume'
        })
        sym_df = sym_df.astype(float)
        sym_df = sym_df[sym_df['Volume'] > 0]

        if sym_df.empty:
            print(f"  - {symbol} 过滤后无数据")
            continue

        # 区间上下沿水平线
        hlines = dict(hlines=[range_low, range_high],
                      colors=['blue', 'red'], linestyle='--', linewidths=0.8)

        title = f'{symbol} {TRADE_DATE} 1min | Range ${range_low:.1f}-${range_high:.1f} | {win_start}-{win_end}'
        out_path = os.path.join(OUT_DIR, f"{symbol.replace('.', '_')}.png")

        mpf.plot(sym_df, type='candle', volume=True, title=title,
                 style='charles', figsize=(20, 8), hlines=hlines,
                 savefig=out_path)
        print(f"  ✓ {symbol} -> {out_path}")

    print(f"\n完成! 图表在 {OUT_DIR}/")

if __name__ == '__main__':
    main()
