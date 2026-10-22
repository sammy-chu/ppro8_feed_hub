"""
价差内成交打印器
=================
从 Redis 读取 L1 报价 (bid/ask) 和 TOS 成交流，
检测并打印成交价落在 [bid, ask] 区间内的成交记录，
同时写入 PostgreSQL。

数据流:
    ppro8_feed_hub.py → Redis
        ppro8:l1:{symbol}   Hash   {bid, ask, last, ts}
        ppro8:tos:{symbol}  Stream {price, size, ts, market_time, condition, tick, mmid, side}
    本程序 → 增量读取 TOS，筛选 price ∈ [bid, ask]
         → 打印 + 写入 PostgreSQL intra_spread_trades

默认自动发现 hub 订阅的全部股票，也可用 --file / --symbol 指定白名单。
启动时自动跳到 TOS Stream 末尾，只打印启动之后的新成交。

用法:
    python intra_spread_trade_printer.py --watch 1
    python intra_spread_trade_printer.py --file BL.txt --watch 2
    python intra_spread_trade_printer.py --symbol PKX.BL --watch 1
    python intra_spread_trade_printer.py --symbol AAPL.BL --no-color > trades.txt

依赖:
    pip install redis psycopg2-binary
    需要 ppro8_feed_hub.py 已在运行并写入同一 Redis 实例。

环境变量 (可选，覆盖默认值):
    DB_HOST / DB_PORT / DB_NAME / DB_USER / DB_PASSWORD
    REDIS_HOST / REDIS_PORT / REDIS_PASSWORD
"""

import os
import sys
import time
import signal
import argparse
import datetime
import threading
from typing import Dict, List, Optional

try:
    import redis
except ImportError:
    print("错误: 未找到 redis 库。pip install redis")
    sys.exit(1)

try:
    import psycopg2
    HAS_PSYCOPG2 = True
except ImportError:
    HAS_PSYCOPG2 = False
    print("警告: 未找到 psycopg2，DB 写入将跳过。pip install psycopg2-binary")

# ══════════════════════════════════════════════════════════════════
# 1. 参数
# ══════════════════════════════════════════════════════════════════

parser = argparse.ArgumentParser(description='价差内成交打印器（读 Redis + 写 DB）')
grp = parser.add_mutually_exclusive_group()
grp.add_argument('--file',   type=str,        help='股票白名单 txt 文件')
grp.add_argument('--symbol', type=str, nargs='+', help='股票代码（空格分隔）')
# 都不给则自动发现 hub:symbols

parser.add_argument('--suffix',   type=str, default='',
                    help='自动追加后缀，如 .BL（仅 --symbol / --file 模式生效）')
parser.add_argument('--redis-host',     type=str, default=os.getenv('REDIS_HOST', '127.0.0.1'))
parser.add_argument('--redis-port',     type=int, default=int(os.getenv('REDIS_PORT', '6379')))
parser.add_argument('--redis-db',       type=int, default=0)
parser.add_argument('--redis-password', type=str, default=os.getenv('REDIS_PASSWORD', None))
parser.add_argument('--key-prefix',     type=str, default='ppro8')

parser.add_argument('--watch',    type=float, default=0,
                    help='刷新间隔秒（0=单次打印，>0=持续刷新）')
parser.add_argument('--no-color', action='store_true', help='禁用 ANSI 颜色')
parser.add_argument('--max-per-symbol', type=int, default=50,
                    help='每只股票每轮最多打印条数（默认 50）')
parser.add_argument('--symbols-refresh-interval', type=float, default=60.0,
                    help='自动发现模式下刷新股票列表的间隔秒（默认 60）')

# DB
parser.add_argument('--db-host', type=str, default=os.getenv('DB_HOST', 'localhost'),
                    help='PostgreSQL 地址（默认 DB_HOST 环境变量，否则 localhost）')
parser.add_argument('--table', type=str, default='market_data.intra_spread_trades',
                    help='写入表名（含 schema，默认 market_data.intra_spread_trades）')

args = parser.parse_args()

PFX       = args.key_prefix
USE_COLOR = not args.no_color and sys.stdout.isatty()
AUTO_DISCOVER = not args.file and not args.symbol
PROGRAM_START = time.time()

# ══════════════════════════════════════════════════════════════════
# 2. 颜色工具
# ══════════════════════════════════════════════════════════════════

class C:
    RESET  = '\033[0m'
    BOLD   = '\033[1m'
    DIM    = '\033[2m'
    RED    = '\033[91m'
    GREEN  = '\033[92m'
    YELLOW = '\033[93m'
    CYAN   = '\033[96m'
    WHITE  = '\033[97m'
    GRAY   = '\033[90m'


def c(text: str, *codes: str) -> str:
    if not USE_COLOR:
        return text
    return ''.join(codes) + text + C.RESET


# ══════════════════════════════════════════════════════════════════
# 3. Redis
# ══════════════════════════════════════════════════════════════════

_r: Optional[redis.Redis] = None


def get_redis() -> redis.Redis:
    global _r
    if _r is None:
        _r = redis.Redis(
            host=args.redis_host, port=args.redis_port,
            db=args.redis_db, password=args.redis_password,
            decode_responses=True, socket_timeout=3,
        )
    return _r


# ══════════════════════════════════════════════════════════════════
# 4. 股票列表
# ══════════════════════════════════════════════════════════════════

def _apply_suffix(sym: str) -> str:
    sfx = args.suffix
    if not sfx:
        return sym
    return sym if sym.upper().endswith(sfx.upper()) else sym + sfx


def load_fixed_symbols() -> List[str]:
    if args.symbol:
        return [_apply_suffix(s.upper()) for s in args.symbol]
    path = args.file
    if not os.path.exists(path):
        print(f"错误: 文件不存在: {path}"); sys.exit(1)
    for enc in ('utf-8-sig', 'utf-8', 'gbk'):
        try:
            with open(path, 'r', encoding=enc) as f:
                return [
                    _apply_suffix(line.strip().split(',')[0].strip().upper())
                    for line in f
                    if line.strip() and not line.startswith('#')
                ]
        except UnicodeDecodeError:
            continue
    print(f"错误: 无法识别文件编码: {path}"); sys.exit(1)


def discover_symbols_from_hub() -> List[str]:
    try:
        syms = get_redis().smembers(f"{PFX}:hub:symbols")
        return sorted(syms) if syms else []
    except Exception as e:
        print(f"警告: 读取 hub:symbols 失败: {e}")
        return []


# ══════════════════════════════════════════════════════════════════
# 5. 数据拉取：L1 + TOS 增量（只拿启动后的成交）
# ══════════════════════════════════════════════════════════════════

_tos_cursors: Dict[str, str] = {}
_cursors_lock = threading.Lock()


def _next_stream_id(last_id: str) -> str:
    """返回 last_id 之后的下一个 Stream ID。

    Redis 5.x 不支持 XRANGE 的 `(` 排他区间（6.2 才引入），
    因此通过递增游标的方式等价实现“读取该 ID 之后的新增数据”。
    """
    if last_id == '0':
        return '0'
    ms, seq = last_id.split('-', 1)
    ms = int(ms)
    seq = int(seq)
    if seq < 0xFFFFFFFFFFFFFFFF:
        return f"{ms}-{seq + 1}"
    return f"{ms + 1}-0"


def seed_cursors_to_now(symbols: List[str]):
    r = get_redis()
    BATCH = 200
    for start in range(0, len(symbols), BATCH):
        batch = symbols[start:start + BATCH]
        pipe = r.pipeline(transaction=False)
        for sym in batch:
            pipe.xrevrange(f"{PFX}:tos:{sym}", max='+', min='-', count=1)
        try:
            results = pipe.execute()
        except Exception:
            continue
        with _cursors_lock:
            for sym, entries in zip(batch, results):
                if entries:
                    _tos_cursors[sym] = entries[0][0]


def fetch_l1_and_trades(symbols: List[str]) -> Dict[str, dict]:
    r = get_redis()
    BATCH = 200
    out: Dict[str, dict] = {}

    for start in range(0, len(symbols), BATCH):
        batch = symbols[start:start + BATCH]

        with _cursors_lock:
            cursors = {s: _tos_cursors.get(s, '0') for s in batch}

        pipe = r.pipeline(transaction=False)
        for sym in batch:
            pipe.hgetall(f"{PFX}:l1:{sym}")
            last_id = cursors[sym]
            if last_id == '0':
                pipe.xrange(f"{PFX}:tos:{sym}", min='-', max='+',
                            count=args.max_per_symbol)
            else:
                pipe.xrange(f"{PFX}:tos:{sym}", min=_next_stream_id(last_id), max='+',
                            count=args.max_per_symbol)
        try:
            results = pipe.execute()
        except Exception as e:
            print(f"Redis pipeline 失败: {e}")
            continue

        new_cursors: Dict[str, str] = {}

        for i, sym in enumerate(batch):
            l1_raw  = results[i * 2]
            tos_raw = results[i * 2 + 1]

            def _f(d, k):
                v = (d or {}).get(k)
                try:
                    return float(v) if v else 0.0
                except Exception:
                    return 0.0

            bid = _f(l1_raw, 'bid')
            ask = _f(l1_raw, 'ask')

            trades = []
            if tos_raw:
                for entry_id, fields in tos_raw:
                    try:
                        price = float(fields.get('price', 0) or 0)
                        size  = int(fields.get('size', 0) or 0)
                        ts    = float(fields.get('ts', 0) or 0)
                        trade_bid = float(fields.get('bid', 0) or 0)
                        trade_ask = float(fields.get('ask', 0) or 0)
                    except (ValueError, TypeError):
                        continue

                    if ts < PROGRAM_START:
                        new_cursors[sym] = entry_id
                        continue

                    trades.append({
                        'id':          entry_id,
                        'price':       price,
                        'size':        size,
                        'ts':          ts,
                        'side':        fields.get('side', ''),
                        'condition':   fields.get('condition', ''),
                        'tick':        fields.get('tick', ''),
                        'mmid':        fields.get('mmid', ''),
                        'market_time': fields.get('market_time', ''),
                        'bid':         trade_bid,
                        'ask':         trade_ask,
                    })
                new_cursors[sym] = tos_raw[-1][0]

            out[sym] = {
                'bid':    bid,
                'ask':    ask,
                'ts':     _f(l1_raw, 'ts'),
                'trades': trades,
            }

        if new_cursors:
            with _cursors_lock:
                _tos_cursors.update(new_cursors)

    return out


# ══════════════════════════════════════════════════════════════════
# 6. PostgreSQL
# ══════════════════════════════════════════════════════════════════

DB_CONFIG = {
    'host':     args.db_host,
    'port':     int(os.getenv('DB_PORT', '5432')),
    'dbname':   os.getenv('DB_NAME',     'ppro8_market_data'),
    'user':     os.getenv('DB_USER',     'postgres'),
    'password': os.getenv('DB_PASSWORD', 'postgres'),
    'connect_timeout': 10,
}

_db_conn = None
_db_fail_until = 0.0  # 节流: 连续失败时不再刷屏


def _split_table(table: str):
    if '.' in table:
        s, n = table.split('.', 1)
    else:
        s, n = 'public', table
    return s, n


CREATE_TABLE_SQL = """
CREATE SCHEMA IF NOT EXISTS {schema};

CREATE TABLE IF NOT EXISTS {schema}.{table} (
    id              BIGSERIAL     PRIMARY KEY,
    symbol          VARCHAR(20)   NOT NULL,
    tos_entry_id    VARCHAR(40)   NOT NULL,
    price           NUMERIC(14,6) NOT NULL,
    size            INTEGER       NOT NULL,
    bid             NUMERIC(14,6) NOT NULL,
    ask             NUMERIC(14,6) NOT NULL,
    spread_abs      NUMERIC(14,6) NOT NULL,
    spread_bps      NUMERIC(12,4) NOT NULL,
    side            VARCHAR(10),
    condition       VARCHAR(50),
    tick            VARCHAR(10),
    mmid            VARCHAR(20),
    trade_ts        TIMESTAMPTZ   NOT NULL,
    quote_ts        TIMESTAMPTZ,
    detected_at     TIMESTAMPTZ   NOT NULL DEFAULT NOW(),
    UNIQUE (symbol, tos_entry_id)
);

CREATE INDEX IF NOT EXISTS idx_istrades_symbol_ts
    ON {schema}.{table} (symbol, trade_ts DESC);
CREATE INDEX IF NOT EXISTS idx_istrades_detected
    ON {schema}.{table} (detected_at DESC);

-- 修复字段长度
ALTER TABLE {schema}.{table} ALTER COLUMN side TYPE VARCHAR(10);
ALTER TABLE {schema}.{table} ALTER COLUMN condition TYPE VARCHAR(50);
"""

INSERT_SQL = """
INSERT INTO {schema}.{table}
    (symbol, tos_entry_id, price, size, bid, ask, spread_abs, spread_bps,
     side, condition, tick, mmid, trade_ts, quote_ts, detected_at)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (symbol, tos_entry_id) DO NOTHING
"""


def get_db_conn():
    global _db_conn, _db_fail_until
    if not HAS_PSYCOPG2:
        return None

    if _db_conn is not None:
        try:
            if not _db_conn.closed:
                _db_conn.cursor().execute('SELECT 1')
                return _db_conn
        except Exception:
            try:
                _db_conn.close()
            except Exception:
                pass
            _db_conn = None

    if time.time() < _db_fail_until:
        return None

    try:
        _db_conn = psycopg2.connect(**DB_CONFIG)
        _db_conn.autocommit = False
        print(f"[DB] 连接成功: {DB_CONFIG['host']}:{DB_CONFIG['port']}/{DB_CONFIG['dbname']}")
        return _db_conn
    except Exception as e:
        print(f"[DB] 连接失败(60秒内不再重试): {e}")
        _db_fail_until = time.time() + 60
        return None


def ensure_table():
    conn = get_db_conn()
    if conn is None:
        return
    schema, table = _split_table(args.table)
    try:
        with conn.cursor() as cur:
            cur.execute(CREATE_TABLE_SQL.format(schema=schema, table=table))
        conn.commit()
        print(f"[DB] 表已就绪: {schema}.{table}")
    except Exception as e:
        print(f"[DB] 建表失败: {e}")
        conn.rollback()


def clear_table():
    """启动时清空数据表中的历史记录"""
    conn = get_db_conn()
    if conn is None:
        return
    schema, table = _split_table(args.table)
    try:
        with conn.cursor() as cur:
            cur.execute(f"TRUNCATE TABLE {schema}.{table} RESTART IDENTITY;")
        conn.commit()
        print(f"[DB] 已清空历史记录: {schema}.{table}")
    except Exception as e:
        print(f"[DB] 清空历史记录失败: {e}")
        conn.rollback()


# ══════════════════════════════════════════════════════════════════
# 7. 打印
# ══════════════════════════════════════════════════════════════════

try:
    _TW = os.get_terminal_size().columns
except Exception:
    _TW = 100


def _fmt_ts(ts: float) -> str:
    if ts <= 0:
        return '--:--:--'
    return datetime.datetime.fromtimestamp(ts).strftime('%H:%M:%S')


def _fmt_market_time(val: str) -> str:
    if not val:
        return ''
    try:
        ts = float(val)
        return datetime.datetime.fromtimestamp(ts).strftime('%H:%M:%S')
    except (ValueError, TypeError):
        return val


def insert_one_trade(row: dict) -> bool:
    """即时写入单条成交记录，不等待批量提交。"""
    conn = get_db_conn()
    if conn is None:
        return False
    schema, table = _split_table(args.table)
    spread_abs = row['ask'] - row['bid']
    spread_bps = spread_abs / row['bid'] * 10000 if row['bid'] > 0 else 0
    trade_ts = datetime.datetime.fromtimestamp(
        row['trade_ts'], tz=datetime.timezone.utc
    ) if row['trade_ts'] > 0 else None
    quote_ts = datetime.datetime.fromtimestamp(
        row['quote_ts'], tz=datetime.timezone.utc
    ) if row.get('quote_ts', 0) > 0 else None
    try:
        with conn.cursor() as cur:
            cur.execute(
                INSERT_SQL.format(schema=schema, table=table),
                (row['symbol'], row['tos_entry_id'], row['price'], row['size'],
                 row['bid'], row['ask'], spread_abs, spread_bps,
                 row.get('side') or None,
                 row.get('condition') or None,
                 row.get('tick') or None,
                 row.get('mmid') or None,
                 trade_ts, quote_ts,
                 datetime.datetime.now(datetime.timezone.utc)),
            )
        conn.commit()
        return True
    except Exception as e:
        try:
            conn.rollback()
        except Exception:
            pass
        print(f"  [DB] INSERT 失败: {e}")
        return False


def print_and_insert(sym: str, book: dict) -> int:
    """打印价差内成交，每条即时写入 DB。返回写入条数。"""
    l1_ts  = book['ts']
    trades = book['trades']

    in_spread = [t for t in trades if t['price'] > 0 and t.get('bid', 0) > 0 and t.get('ask', 0) > 0
                 and t['bid'] < t['price'] < t['ask']]

    if not in_spread:
        return 0

    print()
    print(c('┌' + '─' * (_TW - 2) + '┐', C.CYAN))
    title = (f"{sym}  "
             f"价差内成交 {len(in_spread)} 笔")
    print(c('│', C.CYAN) + c(f" {title}", C.BOLD + C.WHITE)
          + ' ' * (max(0, _TW - len(title) - 3)) + c('│', C.CYAN))
    print(c('├' + '─' * (_TW - 2) + '┤', C.CYAN))

    hdr = (f"  {'时间':<10} {'价格':>10} {'量':>8} "
           f"{'方向':>5} {'条件':>6} {'Tick':>6} {'做市商'}")
    print(c('│', C.CYAN) + c(hdr, C.DIM)
          + ' ' * (max(0, _TW - len(hdr) - 3)) + c('│', C.CYAN))
    print(c('│', C.CYAN) + c('  ' + '─' * (min(75, _TW - 4)), C.GRAY)
          + ' ' * (max(0, _TW - 80)) + c('│', C.CYAN))

    inserted = 0

    for t in in_spread:
        t_bid = t['bid']
        t_ask = t['ask']
        market_t = _fmt_market_time(t['market_time']) or _fmt_ts(t['ts'])
        if t_bid > 0 and t_ask > 0 and t_ask != t_bid:
            pos = (t['price'] - t_bid) / (t_ask - t_bid)
        else:
            pos = 0.5

        if pos < 0.33:
            price_color = C.GREEN
        elif pos < 0.67:
            price_color = C.YELLOW
        else:
            price_color = C.RED

        side = t['side'] or '-'
        cond = t['condition'] or '-'
        tick = t['tick'] or '-'
        mmid = t['mmid'] or '-'
        price_str = f"{t['price']:>10.4f}"

        row = (f"  {market_t:<10} "
               f"{c(price_str, price_color)} "
               f"{t['size']:>8,} "
               f"{side:>5} "
               f"{cond:>6} "
               f"{tick:>6} "
               f"{mmid}")
        print(c('│', C.CYAN) + row
              + ' ' * (max(0, _TW - len(row) - 2)) + c('│', C.CYAN))

        # 即时写入 DB
        ok = insert_one_trade({
            'symbol':       sym,
            'tos_entry_id': t['id'],
            'price':        t['price'],
            'size':         t['size'],
            'bid':          t_bid,
            'ask':          t_ask,
            'trade_ts':     t['ts'],
            'quote_ts':     l1_ts,
            'side':         t['side'],
            'condition':    t['condition'],
            'tick':         t['tick'],
            'mmid':         t['mmid'],
        })
        if ok:
            inserted += 1
            print(c(f"  [DB] ✓", C.DIM))

    print(c('└' + '─' * (_TW - 2) + '┘', C.CYAN))
    return inserted


def print_all(results: Dict[str, dict], symbols: List[str], elapsed: float,
              mode: str):
    now_str = datetime.datetime.now().strftime('%Y-%m-%d %H:%M:%S')

    total_trades = sum(len(r['trades']) for r in results.values())
    in_spread_total = sum(
        sum(1 for t in r['trades']
            if t['price'] > 0 and t.get('bid', 0) > 0 and t.get('ask', 0) > 0
            and t['bid'] < t['price'] < t['ask'])
        for r in results.values()
    )

    print(c('═' * _TW, C.CYAN))
    header = (f"  价差内成交  {now_str}  "
              f"{len(symbols)} 只 ({mode})  "
              f"TOS {total_trades}笔  命中 {in_spread_total}笔  "
              f"耗时 {elapsed*1000:.0f}ms")
    print(c(header, C.BOLD + C.WHITE))
    print(c('═' * _TW, C.CYAN))

    printed = 0
    inserted = 0
    for sym in symbols:
        book = results.get(sym)
        if book is None:
            continue
        if not book['trades']:
            continue
        has_match = any(
            t['price'] > 0 and t.get('bid', 0) > 0 and t.get('ask', 0) > 0
            and t['bid'] < t['price'] < t['ask']
            for t in book['trades']
        )
        if has_match:
            printed += 1
            inserted += print_and_insert(sym, book)

    if printed == 0:
        print(c(f"\n  本轮无价差内成交", C.GRAY))

    if args.watch > 0:
        print(c(f"\n  [每 {args.watch}s 刷新  Ctrl+C 退出]", C.GRAY))


# ══════════════════════════════════════════════════════════════════
# 8. 主循环
# ══════════════════════════════════════════════════════════════════

_stop = threading.Event()


def _handle_signal(signum, _frame):
    _stop.set()


signal.signal(signal.SIGTERM, _handle_signal)
signal.signal(signal.SIGINT,  _handle_signal)

_current_symbols: List[str] = []
_symbols_lock = threading.Lock()
_symbols_mode = ""


def _symbols_refresh_loop():
    while not _stop.is_set():
        syms = discover_symbols_from_hub()
        if syms:
            with _symbols_lock:
                global _current_symbols
                _current_symbols = syms
        _stop.wait(args.symbols_refresh_interval)


def main():
    global _symbols_mode

    try:
        get_redis().ping()
    except Exception as e:
        print(f"错误: Redis 连接失败 ({args.redis_host}:{args.redis_port}): {e}")
        sys.exit(1)

    if AUTO_DISCOVER:
        symbols = discover_symbols_from_hub()
        if not symbols:
            print("错误: 未指定 --file/--symbol，且 Redis hub:symbols 为空。"
                  "请确认 ppro8_feed_hub.py 正在运行。")
            sys.exit(1)
        _symbols_mode = "自动发现"
        _current_symbols[:] = symbols
        refresh_thread = threading.Thread(
            target=_symbols_refresh_loop, daemon=True, name='SymbolsRefresh')
        refresh_thread.start()
    else:
        symbols = load_fixed_symbols()
        if not symbols:
            print("错误: 股票列表为空"); sys.exit(1)
        _symbols_mode = "白名单"
        _current_symbols[:] = symbols

    seed_cursors_to_now(symbols)
    start_str = _fmt_ts(PROGRAM_START)
    print(f"程序启动于 {start_str}，只打印此后的成交")
    print(f"模式: {_symbols_mode}，{len(symbols)} 只股票")

    # 建表
    ensure_table()
    # clear_table() # 修复：不要每次启动都清空历史数据

    def get_symbols() -> List[str]:
        with _symbols_lock:
            return list(_current_symbols)

    def run_once():
        syms = get_symbols()
        if not syms:
            return
        t0      = time.monotonic()
        results = fetch_l1_and_trades(syms)
        elapsed = time.monotonic() - t0
        if args.watch > 0 and USE_COLOR:
            print('\033[2J\033[H', end='')
        print_all(results, syms, elapsed, _symbols_mode)

    if args.watch <= 0:
        run_once()
    else:
        while not _stop.is_set():
            run_once()
            _stop.wait(args.watch)


if __name__ == '__main__':
    main()
