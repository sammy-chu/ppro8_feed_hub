"""
尾盘拉升实时检测 (Tail Rally Alert · Redis TOS 逐笔, 收线前触发)
================================================================
在 BIST 连续竞价收盘前的尾盘时段, 检测"正在形成中"的急速拉升阳线,
在该分钟收线之前告警(目标提前量 >=20s)。

数据源: Redis ppro8:tos:{sym} (主) + ppro8:l1 (Step7) + ppro8:l2 (Step7, 只记录)
        纯读 Redis, 不碰 PPro8 (注册资源由 ppro8_feed_hub 独占)。

时间基准: 分钟分桶与尾盘窗口一律用 TOS 的 market_time('HH:MM:SS.fff', 交易所
        本地时间), 零时区换算。缺失时回退本地墙钟经 --tz 换算, 并计数。
"""
import os, sys, time, signal, logging, argparse, threading
from collections import defaultdict, deque
from datetime import datetime, date

try:
    from zoneinfo import ZoneInfo
except ImportError:
    print("需要 Python 3.9+ 的 zoneinfo"); sys.exit(1)

try:
    import psycopg2, psycopg2.extras
except ImportError:
    print("错误: pip install psycopg2-binary"); sys.exit(1)

try:
    import redis
except ImportError:
    print("错误: pip install redis"); sys.exit(1)

# ══════════════════════════════════════════════
# 参数
# ══════════════════════════════════════════════
p = argparse.ArgumentParser(description='尾盘拉升实时检测(逐笔, 收线前触发)')
p.add_argument('--file', type=str, required=True, help='白名单')
p.add_argument('--interval', type=float, default=1.0, help='轮询间隔秒(默认1)')
# ── 尾盘时段 ──
p.add_argument('--tz', type=str, default='Europe/Istanbul', help='市场本地时区(仅 market_time 缺失时用)')
p.add_argument('--session-close', type=str, default='18:00', help='连续竞价收盘 HH:MM(交易所时间)')
p.add_argument('--tail-start-min', type=float, default=30.0, help='收盘前多少分钟开始检测')
p.add_argument('--tail-grace-min', type=float, default=5.0, help='收盘后宽限分钟(容忍时钟/延迟)')
p.add_argument('--print-thresholds', action='store_true', help='打印全部生效阈值后继续')
# Redis
p.add_argument('--redis-host', type=str, default=os.getenv('REDIS_HOST', '127.0.0.1'))
p.add_argument('--redis-port', type=int, default=int(os.getenv('REDIS_PORT', '6379')))
p.add_argument('--redis-db', type=int, default=0)
p.add_argument('--redis-password', type=str, default=os.getenv('REDIS_PASSWORD', None))
p.add_argument('--key-prefix', type=str, default='ppro8', help='Redis key 前缀')
args = p.parse_args()

PFX = args.key_prefix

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
logger = logging.getLogger('tail_rally_alert')

_stop = threading.Event()
def _sig(s, _f):
    logger.info("收到退出信号")
    _stop.set()
signal.signal(signal.SIGINT, _sig)
signal.signal(signal.SIGTERM, _sig)

# ══════════════════════════════════════════════
# DB
# ══════════════════════════════════════════════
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

# ══════════════════════════════════════════════
# Redis
# ══════════════════════════════════════════════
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

# ══════════════════════════════════════════════
# 尾盘时段门 (交易所时间, 零时区风险)
# ══════════════════════════════════════════════
TZ = ZoneInfo(args.tz)

def _hhmm_to_secs(s: str) -> int:
    h, m = s.strip().split(':')
    return int(h) * 3600 + int(m) * 60

CLOSE_SECS = _hhmm_to_secs(args.session_close)
TAIL_FROM  = CLOSE_SECS - args.tail_start_min * 60.0
TAIL_TO    = CLOSE_SECS + args.tail_grace_min * 60.0

_mt_fallback = [0]      # market_time 缺失、回落本地时钟的次数

def parse_mt_secs(mt: str) -> float:
    """'HH:MM:SS.fff' -> 日内秒数(0~86400)。失败返回 -1.0。
    移植自 cm_market_recorder._parse_market_time_to_order。"""
    if not mt:
        return -1.0
    try:
        parts = mt.split('.')
        tp = parts[0].split(':')
        if len(tp) < 3:
            return -1.0
        s = int(tp[0]) * 3600 + int(tp[1]) * 60 + int(tp[2])
        if len(parts) > 1 and parts[1]:
            s += float('0.' + parts[1])
        return float(s)
    except (ValueError, TypeError, IndexError):
        return -1.0

def local_mkt_secs(now_ts: float) -> float:
    """本地 epoch -> 市场本地时间的日内秒数(仅 market_time 缺失时用)。"""
    d = datetime.fromtimestamp(now_ts, TZ)
    return d.hour * 3600 + d.minute * 60 + d.second + d.microsecond / 1e6

def market_secs(mt_secs: float, now_ts: float) -> float:
    """统一取交易所日内秒数：market_time 优先，缺失回退墙钟并计数。"""
    if mt_secs >= 0:
        return mt_secs
    _mt_fallback[0] += 1
    return local_mkt_secs(now_ts)

def in_tail_window(mt_secs: float, now_ts: float) -> bool:
    return TAIL_FROM <= market_secs(mt_secs, now_ts) <= TAIL_TO

# ══════════════════════════════════════════════
# 统计与心跳
# ══════════════════════════════════════════════
_stats = defaultdict(int)

def _heartbeat():
    while not _stop.is_set():
        _stop.wait(30)
        if not _stop.is_set():
            logger.info("心跳: 累计逐笔%d 触发%d", _stats['entries'], _stats['alerts'])

# ══════════════════════════════════════════════
# 主循环
# ══════════════════════════════════════════════
def load_symbols():
    if not os.path.exists(args.file):
        logger.error("白名单文件不存在: %s", args.file)
        sys.exit(1)
    for enc in ('utf-8-sig', 'utf-8', 'gbk'):
        try:
            with open(args.file, 'r', encoding=enc) as f:
                syms = [line.strip().split(',')[0].strip().upper()
                        for line in f if line.strip() and not line.startswith('#')]
            logger.info("白名单: %s  %d 只", args.file, len(syms))
            return syms
        except UnicodeDecodeError:
            continue
    logger.error("无法识别白名单文件编码: %s", args.file)
    sys.exit(1)

def main():
    conn = get_db_conn()
    if conn is None: sys.exit(1)
    symbols = load_symbols()
    try:
        get_redis().ping()
    except Exception as e:
        logger.error("Redis 连接失败: %s", e); sys.exit(1)
    try:
        hb = get_redis().get(f"{PFX}:hub:heartbeat")
        if hb is None or (time.time() - float(hb)) >= 30:
            logger.warning("未检测到 ppro8_feed_hub 心跳, 逐笔数据可能为空或已过期")
    except Exception:
        logger.warning("心跳读取异常, 视为未检测到")
    if args.print_thresholds:
        logger.info("当前生效阈值:")
        for k, v in sorted(vars(args).items()):
            if 'password' not in k:
                logger.info("  %-22s = %s", k, v)
    threading.Thread(target=_heartbeat, daemon=True, name='HB').start()
    logger.info("启动: 尾盘窗口 %s ~ %s (收盘 %s) | %.1fs一轮",
                datetime.fromtimestamp(0, TZ).strftime('%H:%M:%S') and _secs_to_hhmm(TAIL_FROM),
                _secs_to_hhmm(TAIL_TO), args.session_close, args.interval)
    while not _stop.is_set():
        t0 = time.monotonic()
        try:
            logger.info("尾盘窗口内=%s (交易所时间 %s)",
                        in_tail_window(-1.0, time.time()),
                        datetime.now(TZ).strftime('%H:%M:%S'))
        except Exception as e:
            logger.error("scan 异常: %s", e)
        _stop.wait(max(0.0, args.interval - (time.monotonic() - t0)))

def _secs_to_hhmm(s: float) -> str:
    s = int(s) % 86400
    return f"{s // 3600:02d}:{s % 3600 // 60:02d}"

if __name__ == '__main__':
    main()
