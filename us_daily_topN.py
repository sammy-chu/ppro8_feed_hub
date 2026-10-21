"""
美股日涨跌幅 Top 200 —— TradingView Screener API
=====================================================
数据源：TradingView 官方 screener API
字段：change（日涨跌幅%）、change_abs（日涨跌额）

运行时机：北京时间 05:30 左右（美东 17:30，常规盘收盘后 1.5 小时）
         此时收盘价已最终确认，盘后刚开始还没偏离太远

输出：两个 CSV 文件
  - daily_gainers_{美东日期}.csv   日涨幅榜 Top 200
  - daily_losers_{美东日期}.csv    日跌幅榜 Top 200

依赖：pip install tradingview-screener pandas
"""

from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import pandas as pd
from tradingview_screener import Query, Column


# ────────────────────────────────────────────
# 字段定义
# ────────────────────────────────────────────
COLUMNS = [
    "name",              # 股票代码
    "description",       # 公司名
    "exchange",          # 交易所
    "close",             # 收盘价（盘中时为最新价）
    "change",            # 日涨跌幅 %  ← 核心
    "change_abs",        # 日涨跌额    ← 核心
    "open",              # 今开
    "high",              # 今日最高
    "low",               # 今日最低
    "volume",            # 成交量
    "Value.Traded",      # 成交额
    "market_cap_basic",  # 市值
    "sector",            # 行业
    "gap",               # 开盘跳空%
]

COL_NAMES_CN = {
    "name":              "代码",
    "description":       "公司名",
    "exchange":          "交易所",
    "close":             "收盘价",
    "change":            "日涨跌幅%",
    "change_abs":        "日涨跌额",
    "open":              "开盘价",
    "high":              "最高",
    "low":               "最低",
    "volume":            "成交量",
    "Value.Traded":      "成交额",
    "market_cap_basic":  "市值",
    "sector":            "行业",
    "gap":               "开盘跳空%",
}


def fetch_top(direction: str = "gainers", top_n: int = 200) -> pd.DataFrame:
    """获取日涨幅/跌幅榜 Top N"""
    query = (
        Query()
        .select(*COLUMNS)
        .where(
            Column("type") == "stock",           # 只要股票，排除 ETF/基金
            Column("change").not_empty(),        # 必须有涨跌幅数据
            Column("close") >= 3,                # 过滤低价股，股价 >= $3
            Column("volume") > 100_000,          # 过滤低流动性（日成交量 > 10万股）
        )
        .order_by("change", ascending=(direction == "losers"))
        .limit(top_n)
    )
    total, df = query.get_scanner_data()
    print(f"  TradingView 候选数：{total}，本次取：{len(df)}")
    return df


def postprocess(df: pd.DataFrame) -> pd.DataFrame:
    """整理列名、加排名"""
    if "ticker" in df.columns:
        df = df.drop(columns=["ticker"])
    df = df.rename(columns=COL_NAMES_CN)
    ordered = [c for c in COL_NAMES_CN.values() if c in df.columns]
    df = df[ordered]
    df.insert(0, "排名", range(1, len(df) + 1))
    return df


def save(gainers: pd.DataFrame, losers: pd.DataFrame,
         out_dir: str = "./us_daily") -> tuple[Path, Path]:
    """保存为两个 CSV"""
    out = Path(out_dir); out.mkdir(parents=True, exist_ok=True)

    # 按美东日期命名
    et_date = datetime.now(ZoneInfo("America/New_York")).strftime("%Y-%m-%d")

    gainers_path = out / f"daily_gainers_{et_date}.csv"
    losers_path  = out / f"daily_losers_{et_date}.csv"

    gainers.to_csv(gainers_path, index=False, encoding="utf-8-sig")
    losers.to_csv(losers_path,   index=False, encoding="utf-8-sig")

    return gainers_path, losers_path


if __name__ == "__main__":
    bj = datetime.now(ZoneInfo("Asia/Shanghai"))
    et = datetime.now(ZoneInfo("America/New_York"))
    print(f"北京时间：{bj:%Y-%m-%d %H:%M:%S}")
    print(f"美东时间：{et:%Y-%m-%d %H:%M:%S}")
    print("美股常规盘：美东 09:30 ~ 16:00\n")

    print("[1/2] 拉取日涨幅榜 Top 200 ...")
    gainers = postprocess(fetch_top("gainers", 200))

    print("\n[2/2] 拉取日跌幅榜 Top 200 ...")
    losers = postprocess(fetch_top("losers", 200))

    # 预览
    preview = ["排名", "代码", "公司名", "收盘价", "日涨跌幅%",
               "日涨跌额", "成交量", "市值"]
    preview = [c for c in preview if c in gainers.columns]

    print("\n=== 日涨幅榜 Top 10 ===")
    print(gainers[preview].head(10).to_string(index=False))
    print("\n=== 日跌幅榜 Top 10 ===")
    print(losers[preview].head(10).to_string(index=False))

    g_path, l_path = save(gainers, losers)
    print(f"\n✓ 涨幅榜已保存：{g_path}")
    print(f"✓ 跌幅榜已保存：{l_path}")
