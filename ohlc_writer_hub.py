"""
PPro8 OHLC 定时写入程序 (Redis 消费版)

不再直接向 PPro8 发送 Register/GetLv1 请求 —— PPro8 的订阅相关命令
(Register/SetOutput/Deregister)只用 symbol+feedtype 定位、协议里没有
客户端标识字段，多个进程并发调用时无法确认服务端是否按调用者隔离状态。
为避免这类潜在冲突，全局只有 ppro8_feed_hub.py 一个进程对 PPro8
发订阅命令，本程序改为只读 Redis 里 hub 已经轮询好的 GetLv1 快照
(key: ppro8:lv1:{symbol})。

通过 Redis 读取 Open/High/Low/Last/PrevClose/Volume/Change，
每轮定时 UPSERT 到 market_data.ohlc_snapshot 表（每只股票保留最新一行）。
同时打印终端摘要。

用法:python ohlc_writer_hub.py --file BL.txt --interval 10
    python ohlc_writer_hub.py --file BL.txt
    python ohlc_writer.py --file BL.txt --interval 30
    python ohlc_writer.py --file bluefull.csv --interval 60
    python ohlc_writer.py --file bluefull.csv --no-intraday-vol   # 不写分时成交量

环境变量（DB连接）:
    DB_HOST / DB_PORT / DB_NAME / DB_USER / DB_PASSWORD
环境变量（Redis连接，也可用 --redis-* 参数覆盖）:
    REDIS_HOST / REDIS_PORT / REDIS_PASSWORD

依赖:
    pip install redis psycopg2-binary
    需要 ppro8_feed_hub.py 已经在运行，并写入同一个 Redis 实例/前缀。
"""

import sys
import os
import time
import signal
import argparse
import datetime
from typing import Optional
from market_schema import ensure_market_tables

try:
    import redis
    HAS_REDIS = True
except ImportError:
    HAS_REDIS = False
    print("错误: 未找到 redis 库，无法读取行情数据。pip install redis")

try:
    import psycopg2
    import psycopg2.extras
    HAS_PSYCOPG2 = True
except ImportError:
    HAS_PSYCOPG2 = False



# ══════════════════════════════════════════════
# 1. 参数解析
# ══════════════════════════════════════════════

parser = argparse.ArgumentParser(description='PPro8 OHLC 定时写入程序(Redis消费版)')
parser.add_argument('symbols',      nargs='*',              help='股票代码')
parser.add_argument('--file',       type=str, default=None, help='从文件读取代码 (CSV/TXT)')
parser.add_argument('--interval',   type=int, default=30,   help='刷新间隔秒数 (默认: 30)')
parser.add_argument('--table',      type=str, default='market_data.ohlc_snapshot',
                    help='目标表 (默认: market_data.ohlc_snapshot)')
parser.add_argument('--no-print',   action='store_true',    help='不打印终端摘要')
parser.add_argument('--once',           action='store_true',    help='只运行一次后退出')
parser.add_argument('--no-truncate-on-start', action='store_true',
                    help='启动时不清空 ohlc_snapshot 表(默认每次启动会先 TRUNCATE 该表)')
parser.add_argument('--market-open-hour', type=int, default=8,
                    help='开盘时间(本机时间,24小时制小时数,默认8)，早于此时间不写库，只查询打印')
parser.add_argument('--intraday-vol-table', type=str,
                    default='market_data.daily_intraday_vol',
                    help='分时成交量目标表 (默认: market_data.daily_intraday_vol)')
parser.add_argument('--no-intraday-vol', action='store_true',
                    help='禁用分时成交量写入')
# Redis 连接(读取 ppro8_feed_hub.py 写入的行情快照)
parser.add_argument('--redis-host',     type=str, default=os.getenv('REDIS_HOST', '127.0.0.1'))
parser.add_argument('--redis-port',     type=int, default=int(os.getenv('REDIS_PORT', '6379')))
parser.add_argument('--redis-db',       type=int, default=0)
parser.add_argument('--redis-password', type=str, default=os.getenv('REDIS_PASSWORD', None))
parser.add_argument('--key-prefix',     type=str, default='ppro8', help='Redis key 前缀(需与hub一致)')
parser.add_argument('--stale-secs',     type=float, default=120.0,
                    help='lv1快照超过此秒数视为过期数据(默认120s，应大于hub的lv1-interval)')
args = parser.parse_args()

# ── 根据 --file 文件名自动推断表后缀 ──────────────────────────────
# 例如 --file TR.txt → 后缀 "_tr"，表名变为 ohlc_snapshot_tr / daily_intraday_vol_tr / daily_summary_tr
# BL.txt 或未指定文件时不加后缀（保持默认行为）
_TABLE_SUFFIX = ''
if args.file:
    _base = os.path.splitext(os.path.basename(args.file))[0].upper()
    if _base != 'BL':
        _TABLE_SUFFIX = f'_{_base.lower()}'
        # 仅当用户没有手动指定 --table 时才自动追加后缀
        if args.table == 'market_data.ohlc_snapshot':
            args.table = f'market_data.ohlc_snapshot{_TABLE_SUFFIX}'
        if args.intraday_vol_table == 'market_data.daily_intraday_vol':
            args.intraday_vol_table = f'market_data.daily_intraday_vol{_TABLE_SUFFIX}'

DB_CONFIG = {
    'host':     os.getenv('DB_HOST',     'localhost'),
    'port':     int(os.getenv('DB_PORT', '5432')),
    'dbname':   os.getenv('DB_NAME',     'ppro8_market_data'),
    'user':     os.getenv('DB_USER',     'postgres'),
    'password': os.getenv('DB_PASSWORD', 'postgres'),
    'connect_timeout': 10,
    'options':  '-c search_path=market_data',
}

PFX = args.key_prefix

_redis_client: Optional['redis.Redis'] = None

def get_redis() -> Optional['redis.Redis']:
    global _redis_client
    if not HAS_REDIS:
        return None
    if _redis_client is None:
        _redis_client = redis.Redis(
            host=args.redis_host, port=args.redis_port, db=args.redis_db,
            password=args.redis_password, decode_responses=True,
        )
    return _redis_client



# ══════════════════════════════════════════════
# 2. 终端颜色
# ══════════════════════════════════════════════

class C:
    RESET   = '\033[0m'
    BOLD    = '\033[1m'
    RED     = '\033[91m'
    GREEN   = '\033[92m'
    YELLOW  = '\033[93m'
    CYAN    = '\033[96m'
    WHITE   = '\033[97m'
    GREY    = '\033[90m'

def _ts() -> str:
    return datetime.datetime.now().strftime('%H:%M:%S')

def is_market_open() -> bool:
    """本机时间是否已到开盘时间(--market-open-hour，默认8点)。
    用本机 datetime.now()，不做时区转换——和分时成交量表里用北京时间判断
    是两套独立的口径，按需自行保证本机时区与交易时区一致。"""
    return datetime.datetime.now().hour >= args.market_open_hour


# ══════════════════════════════════════════════
# 3. 读取股票列表
# ══════════════════════════════════════════════

def load_symbols_from_file(filepath: str) -> list[str]:
    for enc in ('utf-8-sig', 'utf-8', 'utf-16', 'gbk', 'iso-8859-1'):
        try:
            with open(filepath, 'r', encoding=enc) as f:
                syms = []
                for line in f:
                    sym = line.strip().split(',')[0].strip()
                    if sym and not sym.startswith('#'):
                        syms.append(sym)
            return syms
        except UnicodeDecodeError:
            continue
    return []

def get_symbol_list() -> list[str]:
    symbols = list(args.symbols)
    if args.file:
        if not os.path.exists(args.file):
            print(f"{C.RED}文件不存在: {args.file}{C.RESET}")
            sys.exit(1)
        file_syms = load_symbols_from_file(args.file)
        symbols.extend(file_syms)
        print(f"{C.GREY}[{_ts()}] 从文件读取 {len(file_syms)} 只: {args.file}{C.RESET}")
    if not symbols:
        print(f"{C.RED}未指定股票代码，请用 --file BL.txt 或直接传入代码{C.RESET}")
        sys.exit(1)
    seen, result = set(), []
    for s in symbols:
        if s not in seen:
            seen.add(s)
            result.append(s)
    return result


# ══════════════════════════════════════════════
# 4. 从 Redis 读取 GetLv1 快照(由 ppro8_feed_hub.py 写入)
# ══════════════════════════════════════════════
# 不再自己调用 Register/GetLv1 —— 这些命令只有 ppro8_feed_hub.py 一个
# 进程会发,本程序只读 Redis 里已经写好的快照(ppro8:lv1:{symbol})。

def check_hub_alive() -> bool:
    """检查 ppro8_feed_hub.py 心跳,提示数据是否仍在被更新。"""
    r = get_redis()
    if r is None:
        return False
    try:
        hb = r.get(f"{PFX}:hub:heartbeat")
        if hb is None:
            return False
        age = time.time() - float(hb)
        return age < args.stale_secs
    except Exception:
        return False

def fetch_ohlc(symbol: str, raw: Optional[dict]) -> Optional[dict]:
    """把 Redis Hash 里的原始字段(open/high/low/last/close/volume/ts)
    转换成下游写库逻辑需要的字段名(open_price/high_price/.../prev_close)。
    raw 为 None 或数据过期时返回 None(等价于原版"查询失败")。
    """
    from hub_subscriptions import snapshot_today
    if not raw or not snapshot_today(raw):
        return None
    try:
        ts = float(raw.get('ts', 0) or 0)
    except (ValueError, TypeError):
        ts = 0
    if ts <= 0 or (time.time() - ts) > args.stale_secs:
        return None   # 数据过期,可能 hub 没在订阅这只股票,或 hub 已停止更新

    def _f(key) -> Optional[float]:
        v = raw.get(key)
        try: return float(v) if v not in (None, '', '0') else None
        except (ValueError, TypeError): return None

    def _i(key) -> Optional[int]:
        v = raw.get(key)
        try: return int(float(v)) if v not in (None, '') else None
        except (ValueError, TypeError): return None

    open_p  = _f('open')
    high_p  = _f('high')
    low_p   = _f('low')
    last_p  = _f('last')
    close_p = _f('close')
    volume  = _i('volume')

    change_pct = None
    change_amt = None
    if last_p is not None and close_p and close_p > 0:
        change_amt = last_p - close_p
        change_pct = change_amt / close_p * 100

    return {
        'symbol':           symbol,
        'open_price':       open_p,
        'high_price':       high_p,
        'low_price':        low_p,
        'last_price':       last_p,
        'prev_close':       close_p,
        'volume':           volume,
        'change_pct':       change_pct,
        'change_amt':       change_amt,
        # hub 当前不写 tick/currency/instrument_state,GetLv1 没有这些字段
        # 时下游逻辑也能正常工作(均有 .get(..,'') 兜底)
        'tick':             '',
        'currency':         '',
        'instrument_state': '',
    }

def fetch_all(symbols: list[str]) -> tuple[list[dict], list[str]]:
    """用一次 pipeline 批量 HGETALL 所有股票的 lv1 快照,替代原来逐个 HTTP 请求。"""
    r = get_redis()
    if r is None:
        return [], list(symbols)

    raws: dict = {}
    try:
        pipe = r.pipeline(transaction=False)
        for sym in symbols:
            pipe.hgetall(f"{PFX}:lv1:{sym}")
        results_raw = pipe.execute()
        raws = dict(zip(symbols, results_raw))
    except Exception as e:
        print(f"{C.RED}[{_ts()}] Redis 批量读取失败: {e}{C.RESET}")
        return [], list(symbols)

    results, errors = [], []
    for sym in symbols:
        data = fetch_ohlc(sym, raws.get(sym))
        if data:
            results.append(data)
        else:
            errors.append(sym)
    return results, errors


# ══════════════════════════════════════════════
# 5. 数据库连接（长连接 + 自动重连）
# ══════════════════════════════════════════════

_db_conn = None

def get_db_conn():
    global _db_conn
    if _db_conn is not None:
        try:
            if not _db_conn.closed:
                with _db_conn.cursor() as cur:
                    cur.execute('SELECT 1')
                return _db_conn
        except Exception:
            try: _db_conn.close()
            except Exception: pass
            _db_conn = None

    if not HAS_PSYCOPG2:
        print(f"{C.RED}错误: psycopg2 未安装，无法写入数据库{C.RESET}")
        print(f"  请运行: pip install psycopg2-binary")
        return None
    try:
        _db_conn = psycopg2.connect(**DB_CONFIG)
        _db_conn.autocommit = False
        # 每条 SQL 最多等 30s，防止被其他进程的锁卡住整个主循环
        with _db_conn.cursor() as cur:
            cur.execute("SET statement_timeout = '30s'")
        _db_conn.commit()
        print(f"{C.GREY}[{_ts()}] DB 连接成功: {DB_CONFIG['host']}:{DB_CONFIG['port']}/{DB_CONFIG['dbname']}{C.RESET}")
        return _db_conn
    except Exception as e:
        print(f"{C.RED}[{_ts()}] DB 连接失败: {e}{C.RESET}")
        return None


# ══════════════════════════════════════════════
# 6. 自动建表
# ══════════════════════════════════════════════

CREATE_TABLE_SQL = """
CREATE SCHEMA IF NOT EXISTS market_data;

CREATE TABLE IF NOT EXISTS {table} (
    symbol              VARCHAR(30)     NOT NULL,
    open_price          DECIMAL(20, 8),
    high_price          DECIMAL(20, 8),
    low_price           DECIMAL(20, 8),
    last_price          DECIMAL(20, 8),
    prev_close          DECIMAL(20, 8),
    volume              BIGINT,
    change_pct          DECIMAL(10, 4),
    change_amt          DECIMAL(20, 8),
    tick                VARCHAR(5)      DEFAULT '',
    currency            VARCHAR(10)     DEFAULT '',
    instrument_state    VARCHAR(50)     DEFAULT '',
    updated_at          TIMESTAMPTZ     NOT NULL DEFAULT NOW(),
    trade_date          DATE            NOT NULL DEFAULT CURRENT_DATE,
    PRIMARY KEY (symbol)
);

CREATE INDEX IF NOT EXISTS idx_ohlc_snapshot_updated_at
    ON {table} (updated_at DESC);
CREATE INDEX IF NOT EXISTS idx_ohlc_snapshot_change_pct
    ON {table} (change_pct DESC);
"""

def ensure_table(conn):
    try:
        with conn.cursor() as cur:
            cur.execute(CREATE_TABLE_SQL.format(table=args.table))
        conn.commit()
        print(f"{C.GREY}[{_ts()}] 表已就绪: {args.table}{C.RESET}")
    except Exception as e:
        conn.rollback()
        print(f"{C.RED}[{_ts()}] 建表失败: {e}{C.RESET}")


def truncate_table(conn):
    """每次程序启动时清空 ohlc_snapshot 表，避免残留上次运行/已下线代码的过期行。
    使用 DELETE FROM 而非 TRUNCATE，避免被其他 SELECT 查询（如 Dashboard）的读锁阻塞导致启动卡死。
    用 --no-truncate-on-start 可关闭此行为。"""
    if not conn:
        return
    try:
        with conn.cursor() as cur:
            cur.execute(f"DELETE FROM {args.table}")
        conn.commit()
        print(f"{C.YELLOW}[{_ts()}] 已清空表: {args.table}{C.RESET}")
    except Exception as e:
        conn.rollback()
        print(f"{C.RED}[{_ts()}] 清空表失败: {e}{C.RESET}")


# ══════════════════════════════════════════════
# 6b. 分时成交量写入 (daily_intraday_vol)
#
# 每轮 run_once 完成后，从已拿到的 results 中提取 volume>0 的股票，
# UPSERT 到 daily_intraday_vol 当前分钟档。
# 不额外查数据库，零开销复用当轮数据。
# ══════════════════════════════════════════════

INTRADAY_CREATE_SQL = """
CREATE TABLE IF NOT EXISTS {table} (
    symbol      TEXT    NOT NULL,
    trade_date  DATE    NOT NULL,
    minute_time TIME    NOT NULL,
    period_vol  NUMERIC,
    PRIMARY KEY (symbol, trade_date, minute_time)
);
CREATE INDEX IF NOT EXISTS idx_daily_intraday_vol_date
    ON {table} (trade_date, symbol);
"""

INTRADAY_UPSERT_SQL = """
    INSERT INTO {table}
        (symbol, trade_date, minute_time, period_vol)
    SELECT
        unnest(%s::text[]),
        %s::date,
        date_trunc('minute', NOW() AT TIME ZONE 'Asia/Shanghai')::time,
        unnest(%s::bigint[])
    ON CONFLICT (symbol, trade_date, minute_time)
    DO UPDATE SET period_vol = EXCLUDED.period_vol
"""

_intraday_table_ready = False

def ensure_intraday_table(conn):
    global _intraday_table_ready
    if _intraday_table_ready:
        return
    tbl = args.intraday_vol_table
    try:
        # 只建表，不建索引（表已存在时索引 DDL 可能等锁卡住）
        create_only = f"""
            CREATE TABLE IF NOT EXISTS {tbl} (
                symbol      TEXT  NOT NULL,
                trade_date  DATE  NOT NULL,
                minute_time TIME  NOT NULL,
                period_vol  NUMERIC,
                PRIMARY KEY (symbol, trade_date, minute_time)
            )
        """
        with conn.cursor() as cur:
            cur.execute(create_only)
        conn.commit()
        _intraday_table_ready = True
        print(f"{C.GREY}[{_ts()}] 分时成交量表已就绪: {tbl}{C.RESET}")
    except Exception as e:
        conn.rollback()
        print(f"{C.RED}[{_ts()}] 分时成交量建表失败: {e}{C.RESET}")

def write_intraday_vol(conn, results: list[dict]) -> int:
    """
    从当轮 results 中提取 volume>0 的股票，写入 daily_intraday_vol 当前分钟档。
    仅在北京时间 08:00-17:00 内写入。
    返回写入条数。
    """
    if not conn or not results:
        return 0

    HKT = datetime.timezone(datetime.timedelta(hours=8))
    now_bj  = datetime.datetime.now(HKT)
    bj_mins = now_bj.hour * 60 + now_bj.minute
    if bj_mins < 8 * 60 or bj_mins >= 17 * 60:
        return 0

    trade_date = now_bj.strftime('%Y-%m-%d')

    # 只取有成交量的股票
    active = [(d['symbol'], int(d['volume'])) for d in results
              if d.get('volume') and d['volume'] > 0]
    if not active:
        return 0

    symbols = [r[0] for r in active]
    volumes = [r[1] for r in active]

    try:
        ensure_intraday_table(conn)
        with conn.cursor() as cur:
            cur.execute(
                INTRADAY_UPSERT_SQL.format(table=args.intraday_vol_table),
                (symbols, trade_date, volumes),
            )
        conn.commit()
        return len(symbols)
    except Exception as e:
        try:
            conn.rollback()
        except Exception:
            pass
        print(f"{C.RED}[{_ts()}] 分时成交量写入失败: {e}{C.RESET}")
        return 0


# ══════════════════════════════════════════════
# 7. UPSERT 写入
#
#  策略：
#   - prev_close 只在首次写入（不覆盖当日已有值）
#     用 COALESCE(excluded, existing) 保护昨收价
#   - open_price/high/low/last/volume/change/tick/updated_at 每次覆盖
# ══════════════════════════════════════════════

UPSERT_SQL = """
INSERT INTO {table} (
    symbol, open_price, high_price, low_price, last_price,
    prev_close, volume, change_pct, change_amt,
    tick, currency, instrument_state, updated_at, trade_date
) VALUES %s
ON CONFLICT (symbol) DO UPDATE SET
    open_price       = EXCLUDED.open_price,
    high_price       = EXCLUDED.high_price,
    low_price        = EXCLUDED.low_price,
    last_price       = EXCLUDED.last_price,
    prev_close       = CASE
                           WHEN {table}.trade_date < EXCLUDED.trade_date
                           THEN EXCLUDED.prev_close
                           ELSE COALESCE({table}.prev_close, EXCLUDED.prev_close)
                       END,
    volume           = CASE WHEN EXCLUDED.volume > 0 THEN EXCLUDED.volume ELSE {table}.volume END,
    change_pct       = EXCLUDED.change_pct,
    change_amt       = EXCLUDED.change_amt,
    tick             = EXCLUDED.tick,
    currency         = EXCLUDED.currency,
    instrument_state = EXCLUDED.instrument_state,
    updated_at       = EXCLUDED.updated_at,
    trade_date       = EXCLUDED.trade_date
"""

def write_to_db(conn, results: list[dict]) -> tuple[int, float]:
    """批量 UPSERT，返回 (写入条数, 耗时秒)"""
    if not results:
        return 0, 0.0

    now = datetime.datetime.now(datetime.timezone.utc)
    today = datetime.date.today()

    values = []
    for d in results:
        # 成交量为 0 或 None 时跳过，不写入数据库
        if not d.get('volume') or d['volume'] <= 0:
            continue
        values.append((
            d['symbol'],
            d.get('open_price'),
            d.get('high_price'),
            d.get('low_price'),
            d.get('last_price'),
            d.get('prev_close'),
            d.get('volume'),
            d.get('change_pct'),
            d.get('change_amt'),
            d.get('tick', ''),
            d.get('currency', ''),
            d.get('instrument_state', ''),
            now,
            today,
        ))

    t0 = time.monotonic()
    try:
        with conn.cursor() as cur:
            psycopg2.extras.execute_values(
                cur,
                UPSERT_SQL.format(table=args.table),
                values,
                page_size=500,
            )
        conn.commit()
        elapsed = time.monotonic() - t0
        return len(values), elapsed
    except Exception as e:
        conn.rollback()
        print(f"{C.RED}[{_ts()}] DB写入失败: {e}{C.RESET}")
        # 尝试重连
        global _db_conn
        try: conn.close()
        except Exception: pass
        _db_conn = None
        return 0, 0.0


# ══════════════════════════════════════════════
# 7b. 同步更新 daily_summary open/high/low/total_volume
# ══════════════════════════════════════════════

UPDATE_DAILY_SUMMARY_SQL = """
    INSERT INTO market_data.daily_summary""" + _TABLE_SUFFIX + """ (
        symbol, open_price, high_price, low_price, close_price, total_volume, trade_date, update_time
    )
    SELECT
        unnest(%s::text[])    AS symbol,
        unnest(%s::numeric[]) AS open_price,
        unnest(%s::numeric[]) AS high_price,
        unnest(%s::numeric[]) AS low_price,
        unnest(%s::numeric[]) AS close_price,
        unnest(%s::bigint[])  AS volume,
        unnest(%s::date[])    AS trade_date,
        NOW() AT TIME ZONE 'UTC' AS update_time
    ON CONFLICT (symbol, trade_date)
    DO UPDATE SET
        open_price   = EXCLUDED.open_price,
        high_price   = EXCLUDED.high_price,
        low_price    = EXCLUDED.low_price,
        close_price  = EXCLUDED.close_price,
        total_volume = EXCLUDED.total_volume,
        update_time  = EXCLUDED.update_time
"""

def update_daily_summary(conn, results: list[dict]) -> tuple[int, float]:
    """将本轮 ohlc 数据同步更新到 daily_summary 的 open/high/low/close/total_volume/update_time，返回 (更新条数, 耗时秒)"""
    if not conn or not results:
        return 0, 0.0

    today = datetime.date.today()

    # 参考 OHLC 写入，只要有成交量就更新
    valid = [
        d for d in results
        if d.get('volume') and d['volume'] > 0
    ]
    if not valid:
        return 0, 0.0

    symbols      = [d['symbol']          for d in valid]
    open_prices  = [d.get('open_price')  for d in valid]
    high_prices  = [d.get('high_price')  for d in valid]
    low_prices   = [d.get('low_price')   for d in valid]
    close_prices = [d.get('last_price')  for d in valid]  # 日内使用最新价(last_price)作为close_price
    volumes      = [d['volume']          for d in valid]
    trade_dates  = [today]               * len(valid)

    t0 = time.monotonic()
    try:
        with conn.cursor() as cur:
            cur.execute("SET LOCAL statement_timeout = '30s'")   # 给写入单独放宽超时
            cur.execute(UPDATE_DAILY_SUMMARY_SQL, (
                symbols, open_prices, high_prices, low_prices, close_prices, volumes, trade_dates
            ))
            updated = cur.rowcount
        conn.commit()
        elapsed = time.monotonic() - t0
        return updated, elapsed
    except Exception as e:
        try:
            conn.rollback()
        except Exception:
            pass
        print(f"{C.GREY}[{_ts()}] daily_summary 更新跳过(锁冲突或超时，下轮重试): {e}{C.RESET}")
        return 0, 0.0


# ══════════════════════════════════════════════
# 8. 终端打印
# ══════════════════════════════════════════════

def print_summary(results: list[dict], total: int,
                  fetch_elapsed: float, db_written: int, db_elapsed: float,
                  round_num: int, intraday_written: int = 0, ds_updated: int = 0):
    active   = sum(1 for d in results if d.get('volume') and d['volume'] > 0)
    gainers  = sum(1 for d in results if (d.get('change_pct') or 0) > 0)
    losers   = sum(1 for d in results if (d.get('change_pct') or 0) < 0)
    now_str  = datetime.datetime.now().strftime('%Y-%m-%d %H:%M:%S')

    print(f"\n{C.BOLD}{C.CYAN}{'═'*72}{C.RESET}")
    print(f"{C.BOLD}  OHLC Round#{round_num}  {now_str}{C.RESET}")
    intraday_str = f"  分时写入{intraday_written}只" if intraday_written else ""
    ds_str       = f"  DS更新{ds_updated}条"        if ds_updated       else ""
    print(f"  查询{total}只  成功{len(results)}只  有成交{active}只  "
          f"查询耗时{fetch_elapsed:.1f}s  "
          f"OHLC写入{db_written}条/{db_elapsed:.2f}s{intraday_str}{ds_str}")
    print(f"  {C.GREEN}涨{gainers}只{C.RESET}  "
          f"{C.RED}跌{losers}只{C.RESET}  "
          f"{C.GREY}平{len(results)-gainers-losers}只{C.RESET}")
    print(f"{C.BOLD}{C.CYAN}{'═'*72}{C.RESET}")

    if not results:
        return

    # 按涨幅排序显示
    sorted_r = sorted(results, key=lambda d: d.get('change_pct') or 0, reverse=True)

    # 涨跌 Top5
    gainers_list = [d for d in sorted_r if (d.get('change_pct') or 0) > 0][:5]
    losers_list  = [d for d in reversed(sorted_r) if (d.get('change_pct') or 0) < 0][:5]

    def _row(d):
        pct = d.get('change_pct')
        color = C.GREEN if (pct or 0) >= 0 else C.RED
        sign  = '+' if (pct or 0) >= 0 else ''
        pct_s = f"{sign}{pct:.2f}%" if pct is not None else 'N/A'
        last  = f"{d['last_price']:.4f}" if d.get('last_price') else 'N/A'
        vol   = d.get('volume') or 0
        vol_s = f"{vol/1_000_000:.1f}M" if vol >= 1_000_000 else f"{vol/1_000:.0f}K" if vol >= 1000 else str(vol)
        return f"  {color}{d['symbol']:<14} Last={last:<10} {pct_s:<9} Vol={vol_s}{C.RESET}"

    if gainers_list:
        print(f"\n{C.GREEN}  ▲ 涨幅 Top5:{C.RESET}")
        for d in gainers_list: print(_row(d))

    if losers_list:
        print(f"\n{C.RED}  ▼ 跌幅 Top5:{C.RESET}")
        for d in losers_list: print(_row(d))

    print()


# ══════════════════════════════════════════════
# 9. 主循环
# ══════════════════════════════════════════════

_running = True

def _handle_signal(sig, frame):
    global _running
    if not _running:
        # 二次 Ctrl+C 强制退出
        print(f"\n{C.RED}[{_ts()}] 强制退出{C.RESET}")
        import os
        os._exit(1)
    print(f"\n{C.YELLOW}[{_ts()}] 收到退出信号，等待当前轮完成后停止...{C.RESET}")
    _running = False

signal.signal(signal.SIGINT,  _handle_signal)
signal.signal(signal.SIGTERM, _handle_signal)


def run_once(symbols: list[str], conn, round_num: int):
    # 1. 批量查询 PPro8
    t0 = time.monotonic()
    print(f"{C.GREY}[{_ts()}] Round#{round_num} 查询 {len(symbols)} 只...{C.RESET}", end='\r')
    results, errors = fetch_all(symbols)
    fetch_elapsed = time.monotonic() - t0

    market_open = is_market_open()

    # 2. 写入 ohlc_snapshot
    db_written, db_elapsed = 0, 0.0
    if market_open and conn and results:
        db_written, db_elapsed = write_to_db(conn, results)

    # 3. 同步更新 daily_summary open/high/low/total_volume（每轮与 ohlc_snapshot 同步写入）
    ds_updated, ds_elapsed = 0, 0.0
    if market_open and conn and results:
        ds_updated, ds_elapsed = update_daily_summary(conn, results)

    # 4. 写入分时成交量
    intraday_written = 0
    if market_open and not args.no_intraday_vol and conn and results:
        intraday_written = write_intraday_vol(conn, results)

    if not market_open:
        print(f"{C.GREY}[{_ts()}] 本机时间未到 {args.market_open_hour} 点，跳过写库（仅查询/打印）{C.RESET}")

    # 5. 打印
    if not args.no_print:
        print_summary(results, len(symbols), fetch_elapsed,
                      db_written, db_elapsed, round_num,
                      intraday_written=intraday_written,
                      ds_updated=ds_updated)
    else:
        print(f"[{_ts()}] Round#{round_num}  成功{len(results)}/{len(symbols)}只  "
              f"OHLC写入{db_written}条  DS更新{ds_updated}条  分时写入{intraday_written}只  "
              f"查询{fetch_elapsed:.1f}s  写入{db_elapsed:.2f}s")

    if errors:
        print(f"{C.GREY}  查询失败: {', '.join(errors[:10])}"
              f"{'...' if len(errors) > 10 else ''}{C.RESET}")


def main():
    print(f"{C.CYAN}{C.BOLD}")
    print("  PPro8 OHLC 定时写入程序 (Redis 消费版)")
    print(f"  Redis:    {args.redis_host}:{args.redis_port}/{args.redis_db}  前缀={PFX}")
    print(f"  DB:       {DB_CONFIG['host']}:{DB_CONFIG['port']}/{DB_CONFIG['dbname']}")
    print(f"  表:       {args.table}")
    print(f"  刷新间隔: {args.interval}s")
    print(f"{C.RESET}")

    # 读取股票列表
    symbols = get_symbol_list()
    print(f"{C.GREY}[{_ts()}] 监控股票: {len(symbols)} 只{C.RESET}")

    # 验证 Redis 连接
    print(f"{C.GREY}[{_ts()}] 连接 Redis {args.redis_host}:{args.redis_port} ...{C.RESET}")
    r = get_redis()
    if r is None:
        print(f"{C.RED}未安装 redis 库，无法运行{C.RESET}")
        sys.exit(1)
    try:
        r.ping()
    except Exception as e:
        print(f"{C.RED}无法连接 Redis: {e}{C.RESET}")
        sys.exit(1)
    print(f"{C.GREY}[{_ts()}] Redis 连接成功{C.RESET}")

    # 检查 ppro8_feed_hub.py 是否在运行(本程序的数据来源)
    if check_hub_alive():
        print(f"{C.GREY}[{_ts()}] 检测到 ppro8_feed_hub 心跳正常{C.RESET}")
    else:
        print(f"{C.YELLOW}警告: 未检测到 ppro8_feed_hub 心跳，"
              f"行情数据可能为空或已过期。请确认 ppro8_feed_hub.py 正在运行，"
              f"且 --redis-host/--key-prefix 与本程序一致。{C.RESET}")

    # 初始化 DB
    conn = get_db_conn()
    if conn:
        ensure_market_tables(conn, daily_suffix=_TABLE_SUFFIX)
        ensure_table(conn)
        if not args.no_truncate_on_start:
            truncate_table(conn)
        if not args.no_intraday_vol:
            ensure_intraday_table(conn)
    else:
        print(f"{C.YELLOW}警告: DB 连接失败，仅打印终端（不写库）{C.RESET}")

    round_num = 0

    if args.once:
        round_num += 1
        conn = get_db_conn()
        run_once(symbols, conn, round_num)
        return

    # 主循环
    while _running:
        round_num += 1
        conn = get_db_conn()   # 每轮都检查连接健康
        run_once(symbols, conn, round_num)

        if not _running:
            break

        # 等待下一轮（可被信号中断）
        for _ in range(args.interval):
            if not _running:
                break
            time.sleep(1)

    # 关闭
    global _db_conn
    if _db_conn:
        try: _db_conn.close()
        except Exception: pass

    print(f"{C.CYAN}[{_ts()}] 已停止，共运行 {round_num} 轮{C.RESET}\n")


if __name__ == '__main__':
    main()
