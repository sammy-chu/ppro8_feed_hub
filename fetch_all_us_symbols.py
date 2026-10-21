from __future__ import annotations

import csv
import json
import time
import urllib.error
import urllib.request
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

BASE_DIR = Path(__file__).resolve().parent
OUTPUT_DIR = BASE_DIR / "us_daily"
PAGE_SIZE = 1000                 # TradingView 单次建议不超过 1000~2000 条
MAX_RETRIES = 3
RETRY_DELAY = 2                  # 秒

SCANNER_URL = "https://scanner.tradingview.com/america/scan"
HEADERS = {
    "Content-Type": "application/json",
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/124.0.0.0 Safari/537.36"
    ),
}


def fetch_page(start: int, end: int) -> dict:
    """请求一页扫描结果。start/end 为半开区间 [start, end)。"""
    payload = {
        "filter": [
            # 只保留股票类型；如果希望包含 ETF 等，可以注释或修改这一行
            {"left": "type", "operation": "equal", "right": "stock"},
        ],
        "options": {"lang": "en"},
        "columns": ["name"],
        "sort": {"sortBy": "name", "sortOrder": "asc"},
        "range": [start, end],
    }
    body = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(
        SCANNER_URL, data=body, headers=HEADERS, method="POST"
    )

    last_error: Exception | None = None
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            with urllib.request.urlopen(req, timeout=30) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except (urllib.error.URLError, TimeoutError, json.JSONDecodeError) as exc:
            last_error = exc
            if attempt < MAX_RETRIES:
                time.sleep(RETRY_DELAY * attempt)
    raise RuntimeError(f"请求失败，已重试 {MAX_RETRIES} 次：{last_error}")


def extract_symbol(raw: str) -> str | None:
    """TradingView 返回的 s 字段形如 'NASDAQ:AAPL'，取冒号后的纯代码。"""
    if not raw:
        return None
    symbol = raw.split(":", 1)[-1].strip().upper()
    # 过滤掉空值和异常字符，保留字母、数字、点、短横线（BRK.B 等）
    symbol = "".join(ch for ch in symbol if ch.isalnum() or ch in ".-")
    return symbol or None


def fetch_all_symbols() -> list[str]:
    """分页获取全市场代码，去重后返回排序列表。"""
    symbols: set[str] = set()
    start = 0
    total_count: int | None = None

    while True:
        end = start + PAGE_SIZE
        data = fetch_page(start, end)

        if total_count is None:
            total_count = data.get("totalCount", 0)
            print(f"TradingView 返回美股标的约 {total_count} 条")

        rows = data.get("data", [])
        if not rows:
            break

        for item in rows:
            raw_symbol = item.get("s", "")
            symbol = extract_symbol(raw_symbol)
            if symbol:
                symbols.add(symbol)

        fetched = len(rows)
        print(f"  已获取 {start} ~ {start + fetched - 1}，累计去重 {len(symbols)} 个")
        start += fetched

        if total_count is not None and start >= total_count:
            break
        if fetched < PAGE_SIZE:
            # 最后一页不足 PAGE_SIZE，说明已经取完
            break

    return sorted(symbols)


def write_csv(symbols: list[str]) -> Path:
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    et_date = datetime.now(ZoneInfo("America/New_York")).strftime("%Y-%m-%d")
    out_path = OUTPUT_DIR / f"all_us_symbols_{et_date}.csv"

    with out_path.open("w", encoding="utf-8-sig", newline="") as fh:
        writer = csv.writer(fh)
        writer.writerow(["symbol"])          # 表头兼容你现有的 find_symbol_column
        for symbol in symbols:
            writer.writerow([symbol])

    return out_path


def main() -> int:
    symbols = fetch_all_symbols()
    if not symbols:
        print("未获取到任何代码，请检查网络或 TradingView 接口状态")
        return 1
    out_path = write_csv(symbols)
    print(f"已写入 {len(symbols)} 个代码到 {out_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())