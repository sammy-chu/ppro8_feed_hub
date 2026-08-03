"""
l2_deep_alert_tr.py — TR 深档大单检测(契约需求四)
纯读 market_data.l2_order_book_tr,判定 depth>=6 & vol>=200 & vol/avg(1..5)>=20,
UPSERT 到 market_data.l2_active_orders_tr。不改任何现有采集/告警。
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
p.add_argument('--depth-min',   type=int,   default=6,     help='起始档位(含)')
p.add_argument('--depth-max',   type=int,   default=10,    help='最大档位(含)')
p.add_argument('--min-vol',     type=int,   default=200,   help='单档最小挂单量(手)')
p.add_argument('--ratio',       type=float, default=20.0,  help='深档量/前5档均量 阈值')
p.add_argument('--miss-rounds', type=int,   default=300,   help='连续N轮未见即删除(1轮≈interval)')
p.add_argument('--table',       type=str,   default='market_data.l2_active_orders_tr')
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
    with conn.cursor() as c:
        c.execute(f"SELECT 1 FROM {args.table} LIMIT 1")
    conn.commit()
    logger.info("目标表就绪: %s", args.table)

def market_open() -> bool:
    return datetime.now().hour >= args.market_open_hour

def scan_once(symbols):
    # B2 里填充
    logger.info("scan tick (skeleton)  symbols=%d  open=%s", len(symbols), market_open())

def main():
    symbols = load_symbols()
    conn = get_db_conn()
    if conn is None: sys.exit(1)
    try:
        ensure_table_exists(conn)
    except Exception as e:
        logger.error("表 %s 不存在或不可查: %s", args.table, e)
        logger.error("请先运行: python l2_alert_writer_hub.py --file TR.txt --market tr  (只需跑一次建表)")
        sys.exit(1)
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