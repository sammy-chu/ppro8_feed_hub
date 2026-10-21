from __future__ import annotations

import csv
import os
import subprocess
import sys
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo


BASE_DIR = Path(__file__).resolve().parent
BLUE_CSV = BASE_DIR / "csv_pool" / "blue.csv"
LOG_DIR = BASE_DIR / "logs"
OUTPUT_DIRS = [
    BASE_DIR / "us_daily",
    BASE_DIR / "us_afterhours_tv",
]
SCRIPTS = [
    BASE_DIR / "fetch_all_us_symbols.py",
    BASE_DIR / "us_daily_topN.py",
    BASE_DIR / "tradingview_afterhours.py",
]

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
if hasattr(sys.stderr, "reconfigure"):
    sys.stderr.reconfigure(encoding="utf-8", errors="replace")


def log(message: str) -> None:
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    line = f"[{stamp}] {message}"
    print(line)
    with (LOG_DIR / "daily_stock_tasks.log").open("a", encoding="utf-8") as fh:
        fh.write(line + "\n")


def run_script(script: Path) -> None:
    log(f"Running {script.name}")
    env = os.environ.copy()
    env["PYTHONIOENCODING"] = "utf-8"
    env["PYTHONUTF8"] = "1"
    result = subprocess.run(
        [sys.executable, str(script)],
        cwd=str(BASE_DIR),
        env=env,
        text=True,
        capture_output=True,
        encoding="utf-8",
        errors="replace",
    )
    if result.stdout:
        log(result.stdout.rstrip())
    if result.stderr:
        log(result.stderr.rstrip())
    result.check_returncode()


def normalize_symbol(value: str) -> str | None:
    symbol = value.strip().upper()
    if not symbol:
        return None
    if ":" in symbol:
        symbol = symbol.split(":", 1)[1]
    if "." in symbol:
        symbol = symbol.split(".", 1)[0]
    symbol = "".join(ch for ch in symbol if ch.isalnum() or ch in "-_")
    return f"{symbol}.BL" if symbol else None


def read_existing_symbols() -> set[str]:
    if not BLUE_CSV.exists():
        return set()
    with BLUE_CSV.open("r", encoding="utf-8-sig", newline="") as fh:
        return {line.strip().upper() for line in fh if line.strip()}


def collect_symbols_from_csv(path: Path) -> set[str]:
    symbols: set[str] = set()
    with path.open("r", encoding="utf-8-sig", newline="") as fh:
        rows = list(csv.reader(fh))
    if not rows:
        return symbols

    first_row = [cell.strip() for cell in rows[0]]
    header_names = {"代码", "浠ｇ爜", "name", "symbol", "ticker", "code"}
    header_lower = {c.lower() for c in header_names}
    is_header = any(cell.lower() in header_lower for cell in first_row)

    if is_header:
        symbol_idx = next(
            (i for i, cell in enumerate(first_row) if cell.lower() in header_lower),
            1 if len(first_row) > 1 else 0,
        )
        data_rows = rows[1:]
    else:
        symbol_idx = 0
        data_rows = rows

    for row in data_rows:
        if len(row) > symbol_idx:
            symbol = normalize_symbol(row[symbol_idx])
            if symbol:
                symbols.add(symbol)
    return symbols


def collect_today_output_symbols() -> set[str]:
    et_date = datetime.now(ZoneInfo("America/New_York")).strftime("%Y-%m-%d")
    symbols: set[str] = set()
    for output_dir in OUTPUT_DIRS:
        for csv_path in output_dir.glob(f"*_{et_date}.csv"):
            before = len(symbols)
            symbols.update(collect_symbols_from_csv(csv_path))
            log(f"Read {len(symbols) - before} symbols from {csv_path}")
    return symbols


def append_missing_symbols(symbols: set[str]) -> int:
    existing = read_existing_symbols()
    missing = sorted(symbol for symbol in symbols if symbol not in existing)
    if not missing:
        log("No new symbols to append.")
        return 0

    BLUE_CSV.parent.mkdir(parents=True, exist_ok=True)
    needs_newline = BLUE_CSV.exists() and BLUE_CSV.stat().st_size > 0
    if needs_newline:
        with BLUE_CSV.open("rb") as fh:
            fh.seek(-1, 2)
            needs_newline = fh.read(1) not in {b"\n", b"\r"}

    with BLUE_CSV.open("a", encoding="utf-8", newline="") as fh:
        if needs_newline:
            fh.write("\n")
        for symbol in missing:
            fh.write(symbol + "\n")

    log(f"Appended {len(missing)} new symbols to {BLUE_CSV}")
    return len(missing)


def main() -> int:
    failures: list[str] = []
    for script in SCRIPTS:
        try:
            run_script(script)
        except subprocess.CalledProcessError as exc:
            failures.append(f"{script.name} exited with {exc.returncode}")
            log(f"WARNING: {failures[-1]}; continuing with any CSV files already generated.")
    symbols = collect_today_output_symbols()
    log(f"Collected {len(symbols)} unique symbols from today's outputs.")
    append_missing_symbols(symbols)
    return 1 if failures and not symbols else 0


if __name__ == "__main__":
    raise SystemExit(main())
