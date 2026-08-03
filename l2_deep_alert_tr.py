"""
l2_deep_alert_tr.py — TR 深档大单检测(契约需求四)
纯读 market_data.l2_order_book_tr,判定 depth>=6(第6层及更远) & 该层挂单量>=4000手,
UPSERT 到独立表 market_data.l2_deep_alert_tr。每次启动清空目标表。
本进程独占该表,与 l2_alert_writer_hub 的 l2_active_orders_tr 完全隔离,互不影响。
比值(vol/前5档均量)不再作为硬性条件,仅作参考记录; 需要时用 --ratio>0 重新启用。
依赖: pip install psycopg2-binary redis
"""
import os, sys, time, signal, logging, argparse, threading
from collections import defaultdict
from datetime import datetime
try:
    import psycopg2, psycopg2.extras
except ImportError:
    print("错误: pip install psycopg2-binary"); sys.exit(1)
try:
    import redis
except ImportError:
    redis = None  # 可选,只用来读心跳

p = argparse.ArgumentParser(description='TR 深档大单检测(契约需求四)')
p.add_argument('--file',        type=str,   required=True, help='TR 白名单 txt')
p.add_argument('--interval',    type=float, default=1.0,   help='评估间隔秒')
p.add_argument('--freshness',   type=float, default=5.0,   help='盘口快照新鲜度秒')
p.add_argument('--depth-min',   type=int,   default=6,     help='起始档位(含),第6层及更远')
p.add_argument('--depth-max',   type=int,   default=100,   help='最大档位(含),放大以覆盖更深档')
p.add_argument('--min-vol',     type=int,   default=4000,  help='单档最小挂单量(手),达到即告警')
p.add_argument('--ratio',       type=float, default=0.0,   help='深档量/前5档均量 阈值(0=禁用,仅按绝对挂单量)')
p.add_argument('--miss-rounds', type=int,   default=300,   help='连续N轮未见即删除(1轮≈interval)')
p.add_argument('--table',       type=str,   default='market_data.l2_deep_alert_tr')
p.add_argument('--src-table',   type=str,   default='market_data.l2_order_book_tr')
p.add_argument('--market-open-hour', type=int, default=14, help='TR 本地开盘小时,早于此不评估')
p.add_argument('--redis-host',  type=str, default=os.getenv('REDIS_HOST','127.0.0.1'))
p.add_argument('--redis-port',  type=int, default=int(os.getenv('REDIS_PORT','6379')))
p.add_argument('--redis-password', type=str, default=os.getenv('REDIS_PASSWORD', None))
p.add_argument('--key-prefix',  type=str, default='ppro8')
args = p.parse_args()

DB_CONFIG = {'host': os.getenv('DB_HOST','localhost'), 'port': int(os.getenv('DB_PORT','5432')),
             'dbname': os.getenv('DB_NAME','ppro8_market_data'),
             'user': os.getenv('DB_USER','postgres'), 'password': os.getenv('DB_PASSWORD','postgres'),
             'connect_timeout': 10}

logging.basicConfig(level=logging.INFO, stream=sys.stdout,
    format='%(asctime)s [%(threadName)s] [%(levelname)s] %(message)s', datefmt='%Y-%m-%d %H:%M:%S')
logger = logging.getLogger('l2_deep_tr')
_stop = threading.Event()
def _sig(s,_f): logger.info("信号 %s,退出", signal.Signals(s).name); _stop.set()
signal.signal(signal.SIGINT, _sig); signal.signal(signal.SIGTERM, _sig)

def load_symbols():
    if not os.path.exists(args.file):
        logger.error("白名单不存在: %s", args.file); sys.exit(1)
    for enc in ('utf-8-sig','utf-8','gbk'):
        try:
            with open(args.file, encoding=enc) as f:
                syms=[l.strip().split(',')[0].strip().upper() for l in f
                      if l.strip() and not l.startswith('#')]
            logger.info("白名单: %s  %d 只", args.file, len(syms)); return syms
        except UnicodeDecodeError: continue
    logger.error("编码识别失败"); sys.exit(1)

_conn=None; _db_lock=threading.Lock()
def get_db_conn():
    global _conn
    with _db_lock:
        if _conn is not None:
            try:
                with _conn.cursor() as c: c.execute('SELECT 1')
                return _conn
            except Exception:
                try: _conn.close()
                except Exception: pass
                _conn=None
        try:
            _conn=psycopg2.connect(**DB_CONFIG); _conn.autocommit=False
            logger.info("DB 连接成功"); return _conn
        except Exception as e:
            logger.error("DB 连接失败: %s", e); return None

def ensure_table_exists(conn):
    """本进程独占该表,直接 CREATE IF NOT EXISTS。字段与 l2_active_orders_tr 保持兼容,
    便于将来若需要合表或前端切换只读源。"""
    _tbl_short = args.table.split('.')[-1]
    with conn.cursor() as c:
        c.execute(f"""
            CREATE SCHEMA IF NOT EXISTS market_data;
            CREATE TABLE IF NOT EXISTS {args.table} (
                stock_code   TEXT        NOT NULL,
                alert_type   TEXT        NOT NULL,   -- 'bid' / 'ask'
                price        NUMERIC     NOT NULL,
                volume       INTEGER     NOT NULL,
                depth        SMALLINT    NOT NULL,
                price_ratio  NUMERIC,
                median_vol   NUMERIC,
                first_seen   TIMESTAMPTZ NOT NULL,
                last_seen    TIMESTAMPTZ NOT NULL,
                alive_rounds INTEGER     NOT NULL DEFAULT 1,
                trade_date   DATE        NOT NULL DEFAULT CURRENT_DATE,
                PRIMARY KEY (stock_code, alert_type, price)
            );
            CREATE INDEX IF NOT EXISTS idx_{_tbl_short}_date
                ON {args.table} (trade_date);
            CREATE INDEX IF NOT EXISTS idx_{_tbl_short}_vol
                ON {args.table} (trade_date, volume DESC);
        """)
    conn.commit()
    logger.info("目标表就绪: %s", args.table)

def clear_table(conn):
    """每次启动清空目标表(全表),并重置内存状态。"""
    try:
        with conn.cursor() as c:
            c.execute(f"TRUNCATE TABLE {args.table}")
        conn.commit()
    except Exception as e:
        # 无 TRUNCATE 权限时回退 DELETE 全表
        conn.rollback()
        logger.warning("TRUNCATE 失败(%s),回退 DELETE 全表", e)
        try:
            with conn.cursor() as c:
                c.execute(f"DELETE FROM {args.table}")
            conn.commit()
        except Exception as e2:
            logger.error("DELETE 全表失败: %s", e2); conn.rollback(); return
    with _active_lock:
        _active.clear()
    logger.info("启动已清空目标表: %s", args.table)

def market_open() -> bool:
    return datetime.now().hour >= args.market_open_hour

_active = {}
_active_lock = threading.Lock()
_stats = defaultdict(int)

def _heartbeat():
    while not _stop.is_set():
        _stop.wait(30)
        if _stop.is_set(): break
        with _active_lock:
            active_n = len(_active)
        logger.info("心跳: active=%d  cumulative=%s", active_n, dict(_stats))

UPSERT_SQL = f"""
INSERT INTO {args.table} (
    stock_code, alert_type, price, volume, depth,
    price_ratio, median_vol, first_seen, last_seen,
    alive_rounds, trade_date
) VALUES %s
ON CONFLICT (stock_code, alert_type, price) DO UPDATE SET
    volume       = EXCLUDED.volume,
    depth        = EXCLUDED.depth,
    price_ratio  = EXCLUDED.price_ratio,
    median_vol   = EXCLUDED.median_vol,
    last_seen    = EXCLUDED.last_seen,
    alive_rounds = EXCLUDED.alive_rounds
"""

FETCH_SQL_TMPL = """
WITH latest AS (
    SELECT symbol, MAX(snapshot_at) AS ts
    FROM {src}
    WHERE symbol = ANY(%s)
      AND snapshot_at >= NOW() - (%s || ' seconds')::interval
    GROUP BY symbol
)
SELECT b.symbol, b.side, b.level, b.price, b.volume
FROM {src} b JOIN latest l
  ON b.symbol=l.symbol AND b.snapshot_at=l.ts
WHERE b.side IN ('bid','ask') AND b.level <= %s
"""

def _fetch_books(symbols):
    conn = get_db_conn()
    if conn is None: return {}
    sql = FETCH_SQL_TMPL.format(src=args.src_table)
    try:
        with conn.cursor() as cur:
            cur.execute(sql, (symbols, str(int(args.freshness)), args.depth_max))
            rows = cur.fetchall()
        conn.commit()
    except Exception as e:
        logger.error("拉盘口失败: %s", e); conn.rollback(); return {}
    # {sym: {'bid':{lvl:(price,vol)}, 'ask':{lvl:(price,vol)}}}
    book = defaultdict(lambda: {'bid':{}, 'ask':{}})
    for sym, side, lvl, price, vol in rows:
        try:
            book[sym][side][int(lvl)] = (float(price or 0), float(vol or 0))
        except (TypeError, ValueError):
            continue
    return book

def _detect(book):
    """返回 list[dict]: {symbol,side,price,volume,depth,price_ratio,median_vol}

    需求: 买/卖盘口第6层及更远(depth>=depth_min) 且 该层挂单量>=min_vol(默认4000手) 即告警。
    比值(vol/前5档均量)不再作为硬性条件, 仅作参考字段; 当 --ratio>0 时才启用为附加过滤。
    """
    out = []
    for sym, bk in book.items():
        for side in ('bid', 'ask'):
            lv = bk[side]
            # 前5档均量: 仅用于参考字段(median_vol/price_ratio), 缺失不影响深档判定
            top5 = [lv[i][1] for i in range(1, 6) if i in lv and lv[i][1] > 0]
            avg5 = (sum(top5) / len(top5)) if top5 else 0.0
            for d, (price, vol) in lv.items():
                if d < args.depth_min or d > args.depth_max:
                    continue
                if price <= 0 or vol < args.min_vol:
                    continue
                ratio = (vol / avg5) if avg5 > 0 else 0.0
                if args.ratio > 0 and ratio < args.ratio:   # 默认 ratio=0 -> 不启用比值过滤
                    continue
                out.append({'symbol':sym,'side':side,'price':price,'volume':int(vol),
                            'depth':d,'price_ratio':round(ratio,2),'median_vol':round(avg5,1)})
    return out

def _upsert(hits):
    if not hits: return
    now = datetime.now()
    rows = []
    with _active_lock:
        for h in hits:
            k = (h['symbol'], h['side'], h['price'])
            st = _active.get(k)
            if st is None:
                st = {'first_seen': now, 'alive_rounds': 1, 'miss_rounds': 0}
                _active[k] = st
            else:
                st['alive_rounds'] += 1
                st['miss_rounds']  = 0
            rows.append((h['symbol'], h['side'], h['price'], h['volume'], h['depth'],
                         h['price_ratio'], h['median_vol'],
                         st['first_seen'], now, st['alive_rounds']))
    conn = get_db_conn()
    if conn is None: return
    try:
        with conn.cursor() as c:
            psycopg2.extras.execute_values(c, UPSERT_SQL, rows,
                template="(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,CURRENT_DATE)",
                page_size=500)
        conn.commit()
        _stats['upsert'] += len(rows)
        logger.info("UPSERT %d 条", len(rows))
    except Exception as e:
        logger.error("UPSERT 失败: %s", e); conn.rollback()

def _prune(hit_keys):
    """扫完后,对不在 hit_keys 的 key +1 miss;超过阈值就删除并出库。"""
    now = datetime.now()
    to_delete = []
    with _active_lock:
        for k, st in list(_active.items()):
            if k in hit_keys:
                continue
            st['miss_rounds'] += 1
            if st['miss_rounds'] >= args.miss_rounds:
                to_delete.append(k)
                _active.pop(k, None)
    if not to_delete: return
    conn = get_db_conn()
    if conn is None: return
    syms   = [k[0] for k in to_delete]
    sides  = [k[1] for k in to_delete]
    prices = [k[2] for k in to_delete]
    try:
        with conn.cursor() as c:
            c.execute(f"""
                DELETE FROM {args.table}
                WHERE trade_date = CURRENT_DATE
                  AND (stock_code, alert_type, price) IN (
                      SELECT s, d, p
                      FROM unnest(%s::text[], %s::text[], %s::numeric[]) AS t(s,d,p)
                  )
            """, (syms, sides, prices))
        conn.commit()
        _stats['prune'] += len(to_delete)
        logger.info("清理 %d 条(miss>=%d)", len(to_delete), args.miss_rounds)
    except Exception as e:
        logger.error("清理失败: %s", e); conn.rollback()

def scan_once(symbols):
    all_hits = []
    for i in range(0, len(symbols), 300):
        chunk = symbols[i:i+300]
        book = _fetch_books(chunk)
        all_hits.extend(_detect(book))
    if all_hits:
        for h in all_hits[:20]:              # 先只打前 20,避免刷屏
            logger.warning("HIT %s %s d%d px=%s vol=%s ratio=%sx avg5=%s",
                           h['symbol'], h['side'], h['depth'], h['price'],
                           h['volume'], h['price_ratio'], h['median_vol'])
        logger.info("命中 %d 条(仅打印,未落库)", len(all_hits))
    
    _upsert(all_hits)
    hit_keys = {(h['symbol'], h['side'], h['price']) for h in all_hits}
    _prune(hit_keys)

def main():
    symbols = load_symbols()
    conn = get_db_conn()
    if conn is None: sys.exit(1)
    try:
        ensure_table_exists(conn)
    except Exception as e:
        logger.error("目标表建表失败 %s: %s", args.table, e)
        sys.exit(1)
    clear_table(conn)          # 每次启动清空目标表
    threading.Thread(target=_heartbeat, daemon=True, name='HB').start()
    logger.info("骨架启动,%.1fs 一轮", args.interval)
    while not _stop.is_set():
        t0 = time.monotonic()
        if market_open():
            try: scan_once(symbols)
            except Exception as e: logger.error("scan_once 异常: %s", e)
        _stop.wait(max(0.0, args.interval - (time.monotonic() - t0)))
    logger.info("已停止。")

if __name__ == '__main__':
    main()