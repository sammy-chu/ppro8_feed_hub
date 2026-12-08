import os, sys, time, signal, logging, argparse, threading
from datetime import datetime, date

try:
    import psycopg2, psycopg2.extras
except ImportError:
    print("错误: pip install psycopg2-binary")
    sys.exit(1)

try:
    import redis
except ImportError:
    print("错误: pip install redis")
    sys.exit(1)

p = argparse.ArgumentParser(description='BL市场一分钟 K 线长影线形态检测')
p.add_argument('--file', type=str, default=os.path.join(os.path.dirname(os.path.abspath(__file__)), 'BL.txt'), help='BL股票白名单 (默认脚本目录下的 BL.txt)')
p.add_argument('--interval', type=float, default=5.0, help='轮询间隔')
p.add_argument('--lookback', type=int, default=1200, help='回看秒数(获取基准波动)')
p.add_argument('--min-baseline', type=int, default=3, help='最少需要几根历史K线')
p.add_argument('--min-range', type=float, default=0, help='当前K线最小绝对振幅限制')
p.add_argument('--range-mult', type=float, default=2.0, help='当前振幅是历史平均振幅的多少倍')
p.add_argument('--shadow-ratio', type=float, default=0.45, help='单侧影线占整个振幅的比例阈值')
p.add_argument('--body-ratio', type=float, default=0.55, help='实体占整个振幅的比例上限(超过则不视为针脚)')
p.add_argument('--truncate-on-start', action='store_true', help='启动时清空表')
p.add_argument('--market-open-hour', type=int, default=0, help='开始检测的本地小时 (默认0=全天检测)')
p.add_argument('--bar-secs', type=int, default=60, help='单根K线秒数(默认60=1分钟)')
p.add_argument('--grace-secs', type=float, default=3.0, help='迟到成交容忍窗口秒(过后才关账)')
# Redis (分钟K线由 ppro8:tos:{symbol} 逐笔成交实时合成, 与 tos_trades_writer 同源)
p.add_argument('--redis-host', type=str, default=os.getenv('REDIS_HOST', '127.0.0.1'))
p.add_argument('--redis-port', type=int, default=int(os.getenv('REDIS_PORT', '6379')))
p.add_argument('--redis-db', type=int, default=0)
p.add_argument('--redis-password', type=str, default=os.getenv('REDIS_PASSWORD', None))
p.add_argument('--key-prefix', type=str, default='ppro8', help='Redis key 前缀')
p.add_argument('--backfill-secs', type=int, default=1800, help='启动时回溯多少秒的逐笔以建立回看窗口')
args = p.parse_args()

PFX = args.key_prefix
# 回看窗口秒数: lookback + 1根bar 冗余 (对齐原 SQL 的 lookback+60)
WINDOW_SECS = args.lookback + args.bar_secs
# 每只股票在内存里最多保留的已关账bar数
MAX_BARS = max(8, args.lookback // max(1, args.bar_secs) + 4)

DB_CONFIG = {
    'host': os.getenv('DB_HOST', 'localhost'),
    'port': int(os.getenv('DB_PORT', '5432')),
    'dbname': os.getenv('DB_NAME', 'ppro8_market_data'),
    'user': os.getenv('DB_USER', 'postgres'),
    'password': os.getenv('DB_PASSWORD', 'postgres'),
    'connect_timeout': 10
}

logging.basicConfig(level=logging.INFO, stream=sys.stdout,
                    format='%(asctime)s [%(threadName)s] [%(levelname)s] %(message)s')
logger = logging.getLogger('kline_pin_alert_bl')

_stop = threading.Event()
def _sig(s, _f):
    logger.info("收到退出信号")
    _stop.set()
signal.signal(signal.SIGINT, _sig)
signal.signal(signal.SIGTERM, _sig)

_conn = None
_db_lock = threading.Lock()

def get_db_conn():
    global _conn
    with _db_lock:
        if _conn is not None:
            try:
                if not _conn.closed:
                    with _conn.cursor() as c: c.execute('SELECT 1')
                    return _conn
            except Exception:
                try: _conn.close()
                except Exception: pass
                _conn = None
        try:
            _conn = psycopg2.connect(**DB_CONFIG)
            _conn.autocommit = False
            logger.info("DB 连接成功: %s/%s", DB_CONFIG['host'], DB_CONFIG['dbname'])
            return _conn
        except Exception as e:
            logger.error("DB 连接失败: %s", e)
            return None

# ── Redis: 分钟K线由 ppro8:tos 逐笔实时合成 ───────────────────────
from tos_bar_feed import TosBarFeed

_redis_client = None
def get_redis():
    global _redis_client
    if _redis_client is None:
        _redis_client = redis.Redis(
            host=args.redis_host, port=args.redis_port, db=args.redis_db,
            password=args.redis_password, decode_responses=True,
            socket_keepalive=True,
        )
    return _redis_client

_feed = None   # TosBarFeed 实例, 在 main 中初始化

CREATE_SQL = """
CREATE SCHEMA IF NOT EXISTS market_data;
CREATE TABLE IF NOT EXISTS market_data.kline_pin_alert_bl (
    symbol TEXT NOT NULL,
    trade_date DATE NOT NULL,
    bar_time TIMESTAMPTZ NOT NULL,
    pin_type TEXT NOT NULL,
    open NUMERIC, high NUMERIC, low NUMERIC, close NUMERIC, volume BIGINT,
    bar_range NUMERIC, body NUMERIC, upper_shadow NUMERIC, lower_shadow NUMERIC,
    body_ratio NUMERIC, upper_ratio NUMERIC, lower_ratio NUMERIC,
    range_mult NUMERIC, avg_prev_range NUMERIC,
    vol_ratio NUMERIC, avg_prev_vol NUMERIC,
    prev_close NUMERIC, shadow_len NUMERIC,
    detected_at TIMESTAMPTZ DEFAULT NOW(),
    PRIMARY KEY (symbol, trade_date, bar_time)
);
"""

# 兼容已存在的旧表: 补齐新增列 + 旧列名重命名 (幂等)
ALTER_SQL = """
ALTER TABLE market_data.kline_pin_alert_bl ADD COLUMN IF NOT EXISTS vol_ratio NUMERIC;
ALTER TABLE market_data.kline_pin_alert_bl ADD COLUMN IF NOT EXISTS avg_prev_vol NUMERIC;
ALTER TABLE market_data.kline_pin_alert_bl ADD COLUMN IF NOT EXISTS prev_close NUMERIC;
DO $$
BEGIN
  -- 早期版本曾用 shadow_pct (百分比口径), 现改为影线绝对长度 shadow_len
  -- 情况1: shadow_pct 存在且 shadow_len 不存在 -> 重命名迁移
  IF EXISTS (SELECT 1 FROM information_schema.columns
             WHERE table_schema='market_data' AND table_name='kline_pin_alert_bl'
               AND column_name='shadow_pct')
     AND NOT EXISTS (SELECT 1 FROM information_schema.columns
             WHERE table_schema='market_data' AND table_name='kline_pin_alert_bl'
               AND column_name='shadow_len') THEN
    ALTER TABLE market_data.kline_pin_alert_bl RENAME COLUMN shadow_pct TO shadow_len;
  END IF;
  -- 情况2: 两者并存 (中途迁移残留) -> 清理已废弃的 shadow_pct
  IF EXISTS (SELECT 1 FROM information_schema.columns
             WHERE table_schema='market_data' AND table_name='kline_pin_alert_bl'
               AND column_name='shadow_pct')
     AND EXISTS (SELECT 1 FROM information_schema.columns
             WHERE table_schema='market_data' AND table_name='kline_pin_alert_bl'
               AND column_name='shadow_len') THEN
    ALTER TABLE market_data.kline_pin_alert_bl DROP COLUMN shadow_pct;
  END IF;
  IF EXISTS (SELECT 1 FROM information_schema.columns
             WHERE table_schema='market_data' AND table_name='kline_pin_alert_bl'
               AND column_name='range') THEN
    ALTER TABLE market_data.kline_pin_alert_bl RENAME COLUMN "range" TO bar_range;
  END IF;
  IF EXISTS (SELECT 1 FROM information_schema.columns
             WHERE table_schema='market_data' AND table_name='kline_pin_alert_bl'
               AND column_name='created_at') THEN
    ALTER TABLE market_data.kline_pin_alert_bl RENAME COLUMN created_at TO detected_at;
  END IF;
END $$;
ALTER TABLE market_data.kline_pin_alert_bl ADD COLUMN IF NOT EXISTS shadow_len NUMERIC;
"""

def ensure_table_exists(conn):
    with conn.cursor() as c:
        c.execute(CREATE_SQL)
        c.execute(ALTER_SQL)
    conn.commit()
    logger.info("目标表就绪: market_data.kline_pin_alert_bl")

def clear_table(conn):
    with conn.cursor() as c:
        c.execute("TRUNCATE TABLE market_data.kline_pin_alert_bl")
    conn.commit()
    logger.info("表已清空 (truncate-on-start)")

def _detect_one(sym, bars, full_bars=None):
    if len(bars) < 2: return None
    cur = bars[-1]
    if cur.get('synthetic', False): return None
    
    o, h, l, c = cur['open'], cur['high'], cur['low'], cur['close']
    rng = h - l
    if rng <= 0 or (args.min_range > 0 and rng < args.min_range): return None
    
    prev_ranges = [(b['high'] - b['low']) for b in bars[:-1]
                   if (not b.get('synthetic', False)) and (b['high'] - b['low']) > 0]

    # 兜底: 窗口内非零振幅bar不足 min_baseline 时, 向更早的已关账bar扩容
    # (窗口边缘bar会随 lookback 窗口滚动被挤出, 平静期易凑不满基准)
    if len(prev_ranges) < args.min_baseline and full_bars:
        seen = {b['_bs'] for b in bars}
        for b in full_bars:
            if (b['_bs'] not in seen and not b.get('synthetic', False)
                    and (b['high'] - b['low']) > 0):
                prev_ranges.append(b['high'] - b['low'])
                seen.add(b['_bs'])
    
    if len(prev_ranges) < args.min_baseline: return None

    # 中位数基准: 对单根脉冲免疫 (均值会被脉冲 bar 抬高, 导致紧随其后的 K 线漏检)
    _ps = sorted(prev_ranges)
    _n = len(_ps)
    avg_range = _ps[_n // 2] if _n % 2 else (_ps[_n // 2 - 1] + _ps[_n // 2]) / 2.0
    if avg_range <= 0: return None
    
    range_mult = rng / avg_range
    if range_mult < args.range_mult: return None

    # 量比: 当前bar成交量 / 基准(前序真实bar)平均成交量
    prev_vols = [b.get('volume', 0) for b in bars[:-1]
                 if not b.get('synthetic', False)]
    avg_prev_vol = (sum(prev_vols) / len(prev_vols)) if prev_vols else 0.0
    cur_vol = cur.get('volume', 0) or 0
    vol_ratio = (cur_vol / avg_prev_vol) if avg_prev_vol > 0 else None
    
    body  = abs(c - o)
    upper = h - max(o, c)
    lower = min(o, c) - l
    upper_ratio = upper / rng
    lower_ratio = lower / rng
    body_ratio  = body / rng

    # 实体过大则不视为针脚
    if body_ratio >= args.body_ratio:
        return None

    if lower_ratio >= args.shadow_ratio:
        pin = 'hammer'
        long_shadow = lower          # 锤子线取下影线
    elif upper_ratio >= args.shadow_ratio:
        pin = 'shooting_star'
        long_shadow = upper          # 射击之星取上影线
    else:
        return None

    # 记录: 长影线绝对长度 (锤子线下影/射击之星上影) + 前一根收盘价 (便于复核)
    prev_close = bars[-2]['close']
    shadow_len = round(long_shadow, 6)
        
    return {
        'symbol': sym, 'trade_date': cur['trade_date'], 'bar_time': cur['bar_time'],
        'pin_type': pin, 'open': o, 'high': h, 'low': l, 'close': c, 'volume': cur.get('volume', 0),
        'range': round(rng, 6), 'body': round(body, 6),
        'upper_shadow': round(upper, 6), 'lower_shadow': round(lower, 6),
        'body_ratio': round(body_ratio, 4), 'upper_ratio': round(upper_ratio, 4),
        'lower_ratio': round(lower_ratio, 4), 'range_mult': round(range_mult, 3),
        'avg_prev_range': round(avg_range, 6),
        'vol_ratio': round(vol_ratio, 3) if vol_ratio is not None else None,
        'avg_prev_vol': round(avg_prev_vol, 2),
        'prev_close': prev_close,
        'shadow_len': shadow_len
    }

from collections import defaultdict
import psycopg2.extras

INSERT_SQL = """
INSERT INTO market_data.kline_pin_alert_bl (
    symbol, trade_date, bar_time, pin_type, open, high, low, close, volume,
    bar_range, body, upper_shadow, lower_shadow, body_ratio, upper_ratio, lower_ratio,
    range_mult, avg_prev_range, vol_ratio, avg_prev_vol,
    prev_close, shadow_len
) VALUES %s
ON CONFLICT (symbol, trade_date, bar_time) DO NOTHING
"""

_alerted = set()
_alerted_lock = threading.Lock()
_stats = defaultdict(int)

def _insert(hits):
    if not hits: return
    
    new_hits = []
    with _alerted_lock:
        for h in hits:
            key = (h['symbol'], h['trade_date'], h['bar_time'])
            if key not in _alerted:
                _alerted.add(key)
                new_hits.append(h)
                
    if not new_hits: return
    
    values = [
        (h['symbol'], h['trade_date'], h['bar_time'], h['pin_type'],
         h['open'], h['high'], h['low'], h['close'], h['volume'],
         h['range'], h['body'], h['upper_shadow'], h['lower_shadow'],
         h['body_ratio'], h['upper_ratio'], h['lower_ratio'],
         h['range_mult'], h['avg_prev_range'], h['vol_ratio'], h['avg_prev_vol'],
         h['prev_close'], h['shadow_len'])
        for h in new_hits
    ]
    
    conn = get_db_conn()
    if conn is None: return
    try:
        with conn.cursor() as cur:
            psycopg2.extras.execute_values(cur, INSERT_SQL, values, page_size=100)
        conn.commit()
        
        for h in new_hits:
            _stats['alerts'] += 1
            vr = h['vol_ratio']
            logger.warning("HIT %s | date=%s time=%s | type=%s vol=%s 振幅倍数%.1fx 量比%s | 实体%.2f 影线比例%.2f 影线长度%.2f 前收%.2f",
                           h['symbol'], h['trade_date'], h['bar_time'], h['pin_type'],
                           h['volume'], h['range_mult'],
                           ('%.1fx' % vr) if vr is not None else 'NA',
                           h['body_ratio'],
                           h['lower_ratio'] if h['pin_type'] == 'hammer' else h['upper_ratio'],
                           h['shadow_len'],
                           h['prev_close'])
    except Exception as e:
        logger.error("写入告警失败: %s", e)
        conn.rollback()
        with _alerted_lock:
            for h in new_hits:
                key = (h['symbol'], h['trade_date'], h['bar_time'])
                _alerted.discard(key)

def load_symbols():
    if not os.path.exists(args.file):
        logger.error("白名单文件不存在: %s", args.file)
        sys.exit(1)
    for enc in ('utf-8-sig', 'utf-8', 'gbk'):
        try:
            with open(args.file, 'r', encoding=enc) as f:
                syms = [
                    line.strip().split(',')[0].strip().upper()
                    for line in f
                    if line.strip() and not line.startswith('#')
                ]
            logger.info("白名单: %s  %d 只", args.file, len(syms))
            return syms
        except UnicodeDecodeError:
            continue
    logger.error("无法识别白名单文件编码: %s", args.file)
    sys.exit(1)

def market_open() -> bool:
    return datetime.now().hour >= args.market_open_hour

def _heartbeat():
    while not _stop.is_set():
        _stop.wait(30)
        if not _stop.is_set():
            logger.info("心跳: 触发累计 %s", dict(_stats))

def scan_once(symbols):
    _feed.poll()
    hits = []
    for sym in symbols:
        bars = _feed.recent_bars(sym, within_secs=WINDOW_SECS)
        full = _feed.get_closed_bars(sym)
        if len(bars) < 2:
            continue
        hit = _detect_one(sym, bars, full)
        if hit:
            hits.append(hit)
        # 延迟复核: 上一根bar可能因基准被脉冲污染而漏检,
        # 用全量历史(含其后新bar)的成熟基准再检测一次, _alerted 按 bar 去重
        if len(bars) >= 3:
            cur2 = bars[-2]
            prev2 = [b for b in full if b['_bs'] != cur2['_bs']]
            hit2 = _detect_one(sym, prev2 + [cur2], full)
            if hit2:
                hits.append(hit2)
    _insert(hits)

def main():
    conn = get_db_conn()
    if conn is None: sys.exit(1)
    try:
        ensure_table_exists(conn)
    except Exception as e:
        logger.error("建表失败: %s", e)
        sys.exit(1)
    
    if args.truncate_on_start:
        clear_table(conn)
        
    symbols = load_symbols()

    # 验证 Redis 连接
    try:
        get_redis().ping()
        logger.info("Redis 连接成功: %s:%d/%d  前缀=%s",
                    args.redis_host, args.redis_port, args.redis_db, PFX)
    except Exception as e:
        logger.error("Redis 连接失败: %s", e)
        sys.exit(1)

    # 检查 hub 心跳
    try:
        hb = get_redis().get(f"{PFX}:hub:heartbeat")
        if hb is not None and (time.time() - float(hb)) < 30:
            logger.info("检测到 ppro8_feed_hub 心跳正常")
        else:
            logger.warning("未检测到 ppro8_feed_hub 心跳, 逐笔数据可能为空或已过期")
    except Exception:
        pass

    # 初始化 TOS → K线聚合器, 并做一次启动回补
    global _feed
    _feed = TosBarFeed(get_redis(), symbols, key_prefix=PFX,
                       bar_secs=args.bar_secs, grace_secs=args.grace_secs,
                       max_bars=MAX_BARS, backfill_secs=args.backfill_secs)
    _feed.poll()
    logger.info("TOS回补完成: 累计成交%d条, 已关账K线%d根, 覆盖%d只 (回看窗口%ds)",
                _feed.stats['entries'], _feed.stats['bars_closed'],
                _feed.covered_symbols(), WINDOW_SECS)

    threading.Thread(target=_heartbeat, daemon=True, name='HB').start()
    
    logger.info("启动: lookback=%d range_mult=%.1f shadow_ratio=%.2f body_ratio=%.2f  %.1fs 一轮 (数据源 ppro8:tos)",
                args.lookback, args.range_mult, args.shadow_ratio, args.body_ratio, args.interval)
                
    while not _stop.is_set():
        t0 = time.monotonic()
        if market_open():
            try: scan_once(symbols)
            except Exception as e: logger.error("scan_once 异常: %s", e)
        _stop.wait(max(0.0, args.interval - (time.monotonic() - t0)))
        
    logger.info("已停止。")

if __name__ == '__main__':
    main()
