"""
土耳其股市（BIST / Borsa İstanbul）日涨跌幅 Top N —— TradingView Screener API
==============================================================================
数据源：TradingView 官方 screener API（scanner.tradingview.com/turkey/scan）
      通过 Query().set_markets("turkey") 切换到土耳其市场。

字段：change（日涨跌幅%）、change_abs（日涨跌额），价格单位为土耳其里拉 TRY。

说明：
  - BIST 常规交易时段：土耳其当地时间 10:00 ~ 18:00（Europe/Istanbul）。
  - BIST 设有每日 ±10% 涨跌停限制，因此涨/跌幅榜前列常出现 change ≈ ±10。
  - 该接口不提供土耳其市场的盘前/盘后数据（premarket_* / postmarket_* 均为空），
    故本脚本只做常规盘日涨跌幅榜，没有盘后版本。

输出：两个 CSV 文件（按土耳其当地日期命名）
  - bist_daily_gainers_{当地日期}.csv   日涨幅榜 Top N
  - bist_daily_losers_{当地日期}.csv    日跌幅榜 Top N

依赖：pip install tradingview-screener pandas
"""

import sys
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import pandas as pd
from tradingview_screener import Query, Column


# 保证在 Windows GBK 控制台下也能正常输出中文与 ✓ 等字符
if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
if hasattr(sys.stderr, "reconfigure"):
    sys.stderr.reconfigure(encoding="utf-8", errors="replace")


# 土耳其市场配置
MARKET = "turkey"
LOCAL_TZ = ZoneInfo("Europe/Istanbul")
OUT_DIR_DEFAULT = "./turkey_daily"

# 过滤阈值（价格单位：土耳其里拉 TRY）
MIN_CLOSE_TRY = 1.0        # 过滤极低价股，收盘价 >= 1 TRY
MIN_VOLUME = 100_000       # 过滤低流动性，日成交量 > 10 万股


# ────────────────────────────────────────────
# 字段定义
# ────────────────────────────────────────────
COLUMNS = [
    "name",              # 股票代码
    "description",       # 公司名
    "exchange",          # 交易所（BIST）
    "close",             # 收盘价（盘中时为最新价，TRY）
    "change",            # 日涨跌幅 %  ← 核心
    "change_abs",        # 日涨跌额    ← 核心
    "open",              # 今开
    "high",              # 今日最高
    "low",               # 今日最低
    "volume",            # 成交量
    "Value.Traded",      # 成交额（TRY）
    "market_cap_basic",  # 市值
    "sector",            # 行业
    "gap",               # 开盘跳空%
    "currency",          # 货币（TRY）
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
    "currency":          "货币",
}


def fetch_top(direction: str = "gainers", top_n: int = 200) -> pd.DataFrame:
    """获取土耳其市场日涨幅/跌幅榜 Top N"""
    query = (
        Query()
        .set_markets(MARKET)                      # ← 切换到土耳其市场 (BIST)
        .select(*COLUMNS)
        .where(
            Column("type") == "stock",            # 只要股票，排除 ETF/基金
            Column("change").not_empty(),         # 必须有涨跌幅数据
            Column("close") >= MIN_CLOSE_TRY,     # 过滤极低价股（TRY）
            Column("volume") > MIN_VOLUME,        # 过滤低流动性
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
         out_dir: str = OUT_DIR_DEFAULT) -> tuple[Path, Path]:
    """保存为两个 CSV"""
    out = Path(out_dir); out.mkdir(parents=True, exist_ok=True)

    # 按土耳其当地日期命名
    local_date = datetime.now(LOCAL_TZ).strftime("%Y-%m-%d")

    gainers_path = out / f"bist_daily_gainers_{local_date}.csv"
    losers_path  = out / f"bist_daily_losers_{local_date}.csv"

    gainers.to_csv(gainers_path, index=False, encoding="utf-8-sig")
    losers.to_csv(losers_path,   index=False, encoding="utf-8-sig")

    return gainers_path, losers_path


if __name__ == "__main__":
    bj = datetime.now(ZoneInfo("Asia/Shanghai"))
    tr = datetime.now(LOCAL_TZ)
    print(f"北京时间：{bj:%Y-%m-%d %H:%M:%S}")
    print(f"土耳其时间：{tr:%Y-%m-%d %H:%M:%S}")
    print("BIST 常规盘：土耳其当地 10:00 ~ 18:00\n")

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
