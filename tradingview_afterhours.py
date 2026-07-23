"""
美股盘后涨跌幅 Top 200 —— TradingView Screener API 版
======================================================
数据源：TradingView 官方 screener API (scanner.tradingview.com/america/scan)
      这是 TradingView 网页版背后的真实接口，数据和 TradingView 网页完全一致。

优点：
  - 官方接口、稳定、公开（无需登录、无需 API key）
  - 字段定义清晰（postmarket_change、postmarket_close、postmarket_volume）
  - 能直接按「盘后涨跌幅」排序并分页拉取
  - 免费（受 TradingView 免费档限制，通常够用）

运行时机：北京时间早上（美股盘后刚结束，约 08:00-10:00）

依赖：pip install tradingview-screener pandas
"""

from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import pandas as pd
from tradingview_screener import Query, Column


# ────────────────────────────────────────────
# 关键字段（TradingView 官方字段名，无需猜）
# ────────────────────────────────────────────
#   postmarket_change       盘后涨跌幅（%）  ← 你要的核心字段
#   postmarket_close        盘后价
#   postmarket_change_abs   盘后涨跌额
#   postmarket_volume       盘后成交量
#   close                   收盘价（常规盘最后成交价）
#   change                  日涨跌幅（%）
#   volume                  日成交量
#   market_cap_basic        市值
#   name / description      股票代码 / 公司名
#   exchange                交易所（NASDAQ/NYSE/AMEX）

COLUMNS = [
    "name",                 # 股票代码
    "description",          # 公司名
    "exchange",             # 交易所
    "close",                # 常规收盘价
    "change",               # 日涨跌幅 %
    "volume",               # 日成交量
    "postmarket_close",     # 盘后价
    "postmarket_change",    # 盘后涨跌幅 %  ← 核心
    "postmarket_change_abs",# 盘后涨跌额
    "postmarket_volume",    # 盘后成交量
    "market_cap_basic",     # 市值
    "sector",               # 行业板块
]

COLUMN_NAMES_CN = {
    "name":                  "代码",
    "description":           "公司名",
    "exchange":              "交易所",
    "close":                 "收盘价",
    "change":                "日涨跌幅%",
    "volume":                "日成交量",
    "postmarket_close":      "盘后价",
    "postmarket_change":     "盘后涨跌幅%",
    "postmarket_change_abs": "盘后涨跌额",
    "postmarket_volume":     "盘后成交量",
    "market_cap_basic":      "市值",
    "sector":                "行业",
}


def fetch_top(direction: str = "gainers", top_n: int = 200) -> pd.DataFrame:
    """
    获取盘后涨跌榜

    direction: "gainers" 涨幅榜 / "losers" 跌幅榜
    top_n:     取前 N 只
    """
    # 过滤条件：盘后涨跌幅必须非空（排除盘后无交易的股票）
    # 同时过滤掉盘后成交量过小的（小流动性造成的虚假大涨跌）
    query = (
        Query()
        .select(*COLUMNS)
        .where(
            Column("postmarket_change").not_empty(),
            Column("postmarket_volume") > 1000,   # 盘后至少 1000 股成交量
            Column("close") >= 3,                  # 过滤低价股，收盘价 >= $3
            Column("type") == "stock",             # 只要股票，排除 ETF/基金
        )
        .order_by(
            "postmarket_change",
            ascending=(direction == "losers"),
        )
        .limit(top_n)
    )

    total, df = query.get_scanner_data()
    print(f"  TradingView 返回候选数：{total}，本次取：{len(df)}")
    return df


def postprocess(df: pd.DataFrame) -> pd.DataFrame:
    """整理列名、加排名、中文表头"""
    # ticker 列是类似 "NASDAQ:AAPL" 的格式，单独拆出来
    if "ticker" in df.columns:
        df = df.drop(columns=["ticker"])

    # 重命名
    df = df.rename(columns=COLUMN_NAMES_CN)

    # 保留列顺序
    ordered_cols = [c for c in COLUMN_NAMES_CN.values() if c in df.columns]
    df = df[ordered_cols]

    # 加排名
    df.insert(0, "排名", range(1, len(df) + 1))
    return df


def save(gainers: pd.DataFrame, losers: pd.DataFrame,
         out_dir: str = "./us_afterhours_tv") -> tuple[Path, Path]:
    """保存为两个 CSV 文件：涨幅榜、跌幅榜"""
    out = Path(out_dir); out.mkdir(parents=True, exist_ok=True)

    # 按美东日期命名（保证"昨日盘后"归到正确日期）
    et_date = datetime.now(ZoneInfo("America/New_York")).strftime("%Y-%m-%d")

    gainers_path = out / f"afterhours_gainers_{et_date}.csv"
    losers_path  = out / f"afterhours_losers_{et_date}.csv"

    # encoding="utf-8-sig" 加 BOM，Excel 打开 CSV 不会中文乱码
    gainers.to_csv(gainers_path, index=False, encoding="utf-8-sig")
    losers.to_csv(losers_path,   index=False, encoding="utf-8-sig")

    return gainers_path, losers_path


# ────────────────────────────────────────────
# 主流程
# ────────────────────────────────────────────
if __name__ == "__main__":
    bj_now = datetime.now(ZoneInfo("Asia/Shanghai"))
    et_now = datetime.now(ZoneInfo("America/New_York"))
    print(f"北京时间：{bj_now.strftime('%Y-%m-%d %H:%M:%S')}")
    print(f"美东时间：{et_now.strftime('%Y-%m-%d %H:%M:%S')}")
    print("美股盘后时段：美东 16:00 ~ 20:00\n")

    print("[1/2] 拉取盘后涨幅榜 Top 200 ...")
    g_raw = fetch_top("gainers", 200)
    gainers = postprocess(g_raw)

    print("\n[2/2] 拉取盘后跌幅榜 Top 200 ...")
    l_raw = fetch_top("losers", 200)
    losers = postprocess(l_raw)

    # 预览
    preview_cols = ["排名", "代码", "公司名", "收盘价", "盘后价",
                    "盘后涨跌幅%", "盘后成交量", "市值"]
    preview_cols = [c for c in preview_cols if c in gainers.columns]

    print("\n=== 盘后涨幅榜 Top 10 ===")
    print(gainers[preview_cols].head(10).to_string(index=False))
    print("\n=== 盘后跌幅榜 Top 10 ===")
    print(losers[preview_cols].head(10).to_string(index=False))

    gainers_path, losers_path = save(gainers, losers)
    print(f"\n✓ 涨幅榜已保存：{gainers_path}")
    print(f"✓ 跌幅榜已保存：{losers_path}")
