"""
实时矩形区间扫描器 — Redis Stream 消费版

从 ppro8:bars Stream 实时消费K线数据，检测矩形区间形成和突破。
不轮询DB，延迟秒级。

用法:
    python rect_scanner_live.py
    python rect_scanner_live.py --min-duration 15 --min-bar-coverage 0.30
"""

import os, sys, time, signal, threading, datetime, json
from collections import defaultdict, deque

if sys.stdout.encoding != 'utf-8':
    sys.stdout.reconfigure(encoding='utf-8', line_buffering=True)

import numpy as np
import pandas as pd
import redis
import psycopg2
from psycopg2.extras import DictCursor
import argparse

# ══════════════════════════════════════════════
# 1. 参数
# ══════════════════════════════════════════════

parser = argparse.ArgumentParser(description='实时矩形扫描器 (Redis Stream)')
parser.add_argument('--redis-host', type=str, default=os.getenv('REDIS_HOST', '127.0.0.1'))
parser.add_argument('--redis-port', type=int, default=int(os.getenv('REDIS_PORT', '6379')))
parser.add_argument('--redis-db', type=int, default=0)
parser.add_argument('--redis-password', type=str, default=os.getenv('REDIS_PASSWORD', None))
parser.add_argument('--key-prefix', type=str, default='ppro8')
parser.add_argument('--scan-interval', type=int, default=60, help='矩形检测间隔秒(默认60)')
parser.add_argument('--start-time', type=str, default='08:00')
parser.add_argument('--end-time', type=str, default='16:00')
parser.add_argument('--min-duration', type=int, default=10)
parser.add_argument('--min-inlier-pct', type=float, default=0.80)
parser.add_argument('--max-breach', type=int, default=2)
parser.add_argument('--init-window', type=int, default=5)
parser.add_argument('--min-range', type=float, default=0.10)
parser.add_argument('--min-active-bars', type=int, default=20)
parser.add_argument('--min-touches', type=int, default=2)
parser.add_argument('--min-alternations', type=int, default=2)
parser.add_argument('--max-day-volume', type=int, default=0, help='全天最大成交量(0=不限)')
parser.add_argument('--backfill', action='store_true', help='启动时从DB加载当天已有K线')
args = parser.parse_args()

PFX = args.key_prefix

# ══════════════════════════════════════════════
# 2. 全局状态
# ══════════════════════════════════════════════

running = True

# 内存K线缓存: symbol → list of bar dicts (按时间顺序)
# 每根bar: {'bar_time': datetime, 'open': float, 'high': float, 'low': float,
#            'close': float, 'volume': int, 'synthetic': bool}
bars_cache = defaultdict(list)  # symbol → [bar, bar, ...]
bars_lock = threading.Lock()

# 已检测到的矩形信号: (symbol, rect_start) → signal_dict
seen_signals = {}
signals_lock = threading.Lock()

# 本轮有新bar到达的股票集合
dirty_symbols = set()
dirty_lock = threading.Lock()

# Redis连接对象 (用于Publish)
redis_pub_client = None

def signal_handler(sig, frame):
    global running
    print("\n🛑 Stopping...", flush=True)
    running = False
    threading.Timer(5, lambda: os._exit(0)).start()

signal.signal(signal.SIGINT, signal_handler)


# ══════════════════════════════════════════════
# 3. DB工具函数
# ══════════════════════════════════════════════

def get_db_connection():
    return psycopg2.connect(
        host=os.getenv('DB_HOST', 'localhost'),
        port=int(os.getenv('DB_PORT', '5432')),
        dbname=os.getenv('DB_NAME', 'ppro8_market_data'),
        user=os.getenv('DB_USER', 'postgres'),
        password=os.getenv('DB_PASSWORD', 'postgres')
    )

def ensure_table_exists():
    conn = get_db_connection()
    cur = conn.cursor()
    sql = """
    CREATE TABLE IF NOT EXISTS market_data.rect_signals (
        id SERIAL PRIMARY KEY,
        symbol VARCHAR(20) NOT NULL,
        trade_date DATE NOT NULL,
        rect_start TIMESTAMP NOT NULL,
        rect_end TIMESTAMP NOT NULL,
        duration_min INT,
        upper_price NUMERIC(12,4),
        lower_price NUMERIC(12,4),
        range_width NUMERIC(12,4),
        active_bars INT,
        inlier_pct NUMERIC(5,4),
        bar_coverage NUMERIC(5,4),
        high_touches INT,
        low_touches INT,
        alternations INT,
        total_volume BIGINT,
        detected_at TIMESTAMP DEFAULT NOW(),
        updated_at TIMESTAMP DEFAULT NOW(),
        status VARCHAR(20) DEFAULT 'active',
        break_direction VARCHAR(4),
        break_price NUMERIC(12,4),
        break_time TIMESTAMP,
        UNIQUE(symbol, trade_date, rect_start)
    );
    """
    try:
        cur.execute(sql)
        conn.commit()
    except Exception as e:
        conn.rollback()
        print(f"❌ Table creation error: {e}")
    finally:
        cur.close()
        conn.close()

def upsert_signal(conn, symbol, trade_date, r):
    """写入/更新信号到DB，所有值转Python原生类型。"""
    cur = conn.cursor()
    sql = """
        INSERT INTO market_data.rect_signals (
            symbol, trade_date, rect_start, rect_end, duration_min,
            upper_price, lower_price, range_width, active_bars,
            inlier_pct, bar_coverage, high_touches, low_touches,
            alternations, total_volume, updated_at
        ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,NOW())
        ON CONFLICT (symbol, trade_date, rect_start)
        DO UPDATE SET rect_end=EXCLUDED.rect_end, duration_min=EXCLUDED.duration_min,
            active_bars=EXCLUDED.active_bars, inlier_pct=EXCLUDED.inlier_pct,
            bar_coverage=EXCLUDED.bar_coverage, total_volume=EXCLUDED.total_volume,
            updated_at=NOW()
    """
    params = (
        symbol, trade_date, r['start_time'], r['end_time'],
        int(r['duration_min']), float(r['upper']), float(r['lower']),
        float(r['range_width']), int(r['active_bar_count']),
        float(r['inlier_pct']), float(r['bar_coverage']),
        int(r['high_touches']), int(r['low_touches']),
        int(r['alternations']), int(r['total_volume'])
    )
    try:
        cur.execute(sql, params)
        conn.commit()
    except Exception as e:
        print(f"❌ DB Upsert Error for {symbol}: {e}")
        conn.rollback()
    finally:
        cur.close()

def update_signal_breakout(conn, symbol, trade_date, rect_start, break_dir, break_price, break_time):
    cur = conn.cursor()
    try:
        cur.execute("""
            UPDATE market_data.rect_signals
            SET status='broken', break_direction=%s, break_price=%s, break_time=%s, updated_at=NOW()
            WHERE symbol=%s AND trade_date=%s AND rect_start=%s
        """, (break_dir, break_price, break_time, symbol, trade_date, rect_start))
        conn.commit()
    except Exception as e:
        print(f"❌ Breakout update error: {e}")
        conn.rollback()
    finally:
        cur.close()


# ══════════════════════════════════════════════
# 4. 启动时回填当天已有K线(可选)
# ══════════════════════════════════════════════

def backfill_from_db():
    """从DB加载当天所有已有K线到 bars_cache。"""
    trade_date = datetime.date.today()
    conn = get_db_connection()
    try:
        sql = """
            SELECT symbol, bar_time, open, high, low, close, volume, synthetic
            FROM market_data.minute_bars
            WHERE trade_date = %s
              AND bar_time::time >= %s::time
              AND bar_time::time <= %s::time
            ORDER BY symbol, bar_time
        """
        cur = conn.cursor()
        cur.execute(sql, (trade_date, args.start_time + ':00', args.end_time + ':00'))
        rows = cur.fetchall()
        cur.close()

        count = 0
        for sym, bar_time, o, h, l, c, vol, synthetic in rows:
            bar = {
                'bar_time': bar_time,
                'open': float(o), 'high': float(h), 'low': float(l), 'close': float(c),
                'volume': int(vol), 'synthetic': synthetic
            }
            with bars_lock:
                bars_cache[sym].append(bar)
            count += 1

        with bars_lock:
            n_symbols = len(bars_cache)
        print(f"✅ 回填完成: {count} 根K线, {n_symbols} 只股票")
    except Exception as e:
        print(f"❌ 回填失败: {e}")
    finally:
        conn.close()


# ══════════════════════════════════════════════
# 5. Redis Stream 消费线程
# ══════════════════════════════════════════════

def redis_consumer_loop():
    """阻塞消费 ppro8:bars Stream，将新K线追加到内存缓存。"""
    stream_key = f"{PFX}:bars"
    r = redis.Redis(host=args.redis_host, port=args.redis_port, db=args.redis_db,
                    password=args.redis_password, decode_responses=True)

    # 从最新位置开始（只读新消息）
    cursor = '$'

    print(f"📡 订阅 Redis Stream: {stream_key}")

    while running:
        try:
            # 阻塞等待，最多1秒
            entries = r.xread({stream_key: cursor}, block=1000, count=500)
        except Exception as e:
            if running:
                print(f"❌ Redis XREAD error: {e}")
                time.sleep(2)
            continue

        if not entries:
            continue

        for stream_name, messages in entries:
            for msg_id, fields in messages:
                cursor = msg_id

                sym = fields.get('symbol', '')
                synthetic = fields.get('synthetic', 'false') == 'true'

                try:
                    bar = {
                        'bar_time': datetime.datetime.fromisoformat(fields['bar_time']),
                        'open': float(fields['open']),
                        'high': float(fields['high']),
                        'low': float(fields['low']),
                        'close': float(fields['close']),
                        'volume': int(fields['volume']),
                        'synthetic': synthetic,
                    }
                except (KeyError, ValueError):
                    continue

                with bars_lock:
                    bars_cache[sym].append(bar)

                with dirty_lock:
                    dirty_symbols.add(sym)


# ══════════════════════════════════════════════
# 6. 矩形检测逻辑（复用 rect_scanner.py）
# ══════════════════════════════════════════════

def calc_tolerance(price, range_width):
    return max(0.05, range_width * 0.10, price * 0.001)

def detect_rectangles_from_bars(bars_list, args):
    """从内存bar列表检测矩形，返回结果列表。"""
    if len(bars_list) < args.min_duration:
        return []

    # 转为numpy数组
    highs = np.array([b['high'] for b in bars_list], dtype=np.float64)
    lows = np.array([b['low'] for b in bars_list], dtype=np.float64)
    volumes = np.array([b['volume'] for b in bars_list], dtype=np.float64)
    times = [b['bar_time'] for b in bars_list]
    n = len(bars_list)

    mid_price = (highs.max() + lows.min()) / 2
    if mid_price <= 0:
        return []

    rectangles = []
    i = 0

    while i <= n - args.min_duration:
        init_end = min(i + args.init_window, n)
        upper = float(np.median(highs[i:init_end]))
        lower = float(np.median(lows[i:init_end]))
        range_width = upper - lower
        mid = (upper + lower) / 2
        if mid <= 0 or range_width < args.min_range:
            i += 1
            continue

        tol = calc_tolerance(mid, range_width)
        segment_highs = highs[i:]
        segment_lows = lows[i:]
        high_excess = segment_highs - (upper + tol)
        low_excess = (lower - tol) - segment_lows

        inlier_mask = (high_excess <= 0) & (low_excess <= 0)
        minor_mask = ~inlier_mask & (high_excess <= tol) & (low_excess <= tol)
        major_mask = ~inlier_mask & ~minor_mask

        major_cumsum = np.cumsum(major_mask)
        cutoff_positions = np.where(major_cumsum > args.max_breach)[0]
        end_rel = cutoff_positions[0] - 1 if len(cutoff_positions) > 0 else len(segment_highs) - 1

        if end_rel < 0:
            i += 1
            continue

        end_idx = i + end_rel
        total_bars = end_rel + 1
        inlier_count = int(inlier_mask[:end_rel + 1].sum())
        inlier_pct = inlier_count / total_bars

        if total_bars >= args.min_duration and inlier_pct >= args.min_inlier_pct:
            cand_vols = volumes[i:end_idx + 1]
            active_mask = cand_vols > 0
            active_bar_count = int(np.sum(active_mask))

            if active_bar_count < args.min_active_bars:
                i += 1
                continue

            cand_highs = segment_highs[:end_rel + 1]
            cand_lows = segment_lows[:end_rel + 1]
            act_highs = cand_highs[active_mask]
            act_lows = cand_lows[active_mask]

            # 触碰检测
            touch_band = max(tol, range_width * 0.15)
            high_zone = upper - touch_band
            low_zone = lower + touch_band
            high_touches = low_touches = alternations = 0
            was_at_high = was_at_low = False
            last_touch_side = 0

            for h, l in zip(act_highs, act_lows):
                at_high = (h >= high_zone)
                at_low = (l <= low_zone)
                if at_high and not was_at_high:
                    high_touches += 1
                    if last_touch_side == -1: alternations += 1
                    last_touch_side = 1
                if at_low and not was_at_low:
                    low_touches += 1
                    if last_touch_side == 1: alternations += 1
                    last_touch_side = -1
                was_at_high = at_high
                was_at_low = at_low

            if high_touches < args.min_touches or low_touches < args.min_touches or alternations < args.min_alternations:
                i += 1
                continue

            # bar_coverage
            act_ranges = act_highs - act_lows
            bar_coverage = float(np.mean(act_ranges)) / range_width if range_width > 0 else 0

            start_ts = times[i]
            end_ts = times[end_idx]
            duration = int((end_ts - start_ts).total_seconds() / 60) + 1

            rectangles.append({
                'start_time': start_ts,
                'end_time': end_ts,
                'duration_min': duration,
                'active_bar_count': active_bar_count,
                'upper': round(upper, 4),
                'lower': round(lower, 4),
                'range_width': round(range_width, 4),
                'inlier_pct': round(inlier_pct, 4),
                'high_touches': high_touches,
                'low_touches': low_touches,
                'alternations': alternations,
                'bar_coverage': round(bar_coverage, 3),
                'total_volume': int(np.sum(cand_vols))
            })
            i = end_idx + 1
        else:
            i += 1

    return rectangles


# ══════════════════════════════════════════════
# 7. 扫描 + 突破检测主循环
# ══════════════════════════════════════════════

def scan_loop():
    """每scan_interval秒，对dirty_symbols做矩形检测和突破检测。"""
    db_conn = get_db_connection()
    trade_date = datetime.date.today()

    # 启动时先做一次全量扫描(如果有回填数据)
    if args.backfill:
        print("[扫描] 对回填数据做初始全量扫描...")
        with bars_lock:
            all_syms = list(bars_cache.keys())
        _do_scan(all_syms, trade_date, db_conn, is_initial=True)
        print(f"[扫描] 初始扫描完成，追踪 {sum(1 for s in seen_signals.values() if s['status']=='active')} 个active信号")

    last_scan = time.time()

    while running:
        time.sleep(1)

        # 每 scan_interval 秒扫描一次
        if time.time() - last_scan < args.scan_interval:
            continue
        last_scan = time.time()

        # 取出dirty symbols
        with dirty_lock:
            symbols_to_scan = list(dirty_symbols)
            dirty_symbols.clear()

        if not symbols_to_scan:
            now = datetime.datetime.now()
            active_count = sum(1 for s in seen_signals.values() if s['status'] == 'active')
            print(f"[{now.strftime('%H:%M:%S')}] 无新数据. Active: {active_count}", flush=True)
            continue

        _do_scan(symbols_to_scan, trade_date, db_conn, is_initial=False)

        # 突破检测
        _check_breakouts(trade_date, db_conn)

        # 日期翻转
        new_date = datetime.date.today()
        if new_date != trade_date:
            trade_date = new_date
            with bars_lock:
                bars_cache.clear()
            with signals_lock:
                seen_signals.clear()
            print(f"🔄 日期翻转: {trade_date}")


def _do_scan(symbols, trade_date, db_conn, is_initial=False):
    """对指定股票做矩形检测。"""
    for sym in symbols:
        with bars_lock:
            sym_bars = bars_cache.get(sym, [])
            if not sym_bars:
                continue
            sym_bars_copy = sym_bars[:]  # 浅拷贝避免持锁太久

        # max-day-volume 过滤
        if args.max_day_volume > 0:
            day_vol = sum(b['volume'] for b in sym_bars_copy)
            if day_vol > args.max_day_volume:
                continue

        rects = detect_rectangles_from_bars(sym_bars_copy, args)

        for r in rects:
            key = (sym, r['start_time'])
            with signals_lock:
                if key not in seen_signals:
                    prefix = "🔵 INIT" if is_initial else "🟢 NEW"
                    print(f"{prefix}: {sym} {r['start_time'].strftime('%H:%M')}-{r['end_time'].strftime('%H:%M')} "
                          f"${r['lower']:.2f}-${r['upper']:.2f} cov={r['bar_coverage']:.2f}", flush=True)
                    seen_signals[key] = {
                        'symbol': sym,
                        'trade_date': trade_date,
                        'rect_start': r['start_time'],
                        'rect_end': r['end_time'],
                        'upper_price': r['upper'],
                        'lower_price': r['lower'],
                        'range_width': r['range_width'],
                        'status': 'active'
                    }
                    upsert_signal(db_conn, sym, trade_date, r)
                    if redis_pub_client:
                        try:
                            redis_pub_client.publish('rect:events', json.dumps({ 
                                'type': 'new', 
                                'symbol': sym, 
                                'start_time': r['start_time'].isoformat(), 
                                'end_time': r['end_time'].isoformat(), 
                                'upper': r['upper'], 
                                'lower': r['lower'], 
                                'range_width': r['range_width'], 
                                'duration_min': r['duration_min'], 
                                'bar_coverage': r['bar_coverage'], 
                                'active_bars': r['active_bar_count'], 
                                'timestamp': datetime.datetime.now().isoformat() 
                            }))
                        except Exception as e:
                            print(f"❌ Redis Publish Error (new): {e}")
                else:
                    # 矩形延长
                    old = seen_signals[key]
                    if r['end_time'] > old['rect_end']:
                        old['rect_end'] = r['end_time']
                        upsert_signal(db_conn, sym, trade_date, r)


def _check_breakouts(trade_date, db_conn):
    """对所有active信号，检查最新bar是否突破边界。"""
    with signals_lock:
        active_sigs = [(k, s) for k, s in seen_signals.items() if s['status'] == 'active']

    for key, sig in active_sigs:
        sym = sig['symbol']
        with bars_lock:
            sym_bars = bars_cache.get(sym, [])
            if not sym_bars:
                continue
            latest = sym_bars[-1]

        upper = float(sig['upper_price'])
        lower = float(sig['lower_price'])
        rw = upper - lower
        tol = calc_tolerance(upper, rw)

        if latest['high'] > upper + tol:
            with signals_lock:
                sig['status'] = 'broken'
            print(f"⚠️ BREAK UP: {sym} @ {latest['high']:.2f} ({latest['bar_time'].strftime('%H:%M')})", flush=True)
            update_signal_breakout(db_conn, sym, trade_date, sig['rect_start'], 'up', latest['high'], latest['bar_time'])
            if redis_pub_client:
                try:
                    redis_pub_client.publish('rect:events', json.dumps({ 
                        'type': 'break', 
                        'symbol': sym, 
                        'direction': 'up', 
                        'break_price': latest['high'], 
                        'break_time': latest['bar_time'].isoformat(), 
                        'timestamp': datetime.datetime.now().isoformat() 
                    }))
                except Exception as e:
                    print(f"❌ Redis Publish Error (break_up): {e}")
        elif latest['low'] < lower - tol:
            with signals_lock:
                sig['status'] = 'broken'
            print(f"⚠️ BREAK DN: {sym} @ {latest['low']:.2f} ({latest['bar_time'].strftime('%H:%M')})", flush=True)
            update_signal_breakout(db_conn, sym, trade_date, sig['rect_start'], 'down', latest['low'], latest['bar_time'])
            if redis_pub_client:
                try:
                    redis_pub_client.publish('rect:events', json.dumps({ 
                        'type': 'break', 
                        'symbol': sym, 
                        'direction': 'down', 
                        'break_price': latest['low'], 
                        'break_time': latest['bar_time'].isoformat(), 
                        'timestamp': datetime.datetime.now().isoformat() 
                    }))
                except Exception as e:
                    print(f"❌ Redis Publish Error (break_down): {e}")


# ══════════════════════════════════════════════
# 8. 入口
# ══════════════════════════════════════════════

def main():
    global redis_pub_client
    print(f"{'='*60}")
    print(f"  实时矩形扫描器 (Redis Stream消费版)")
    print(f"  Redis: {args.redis_host}:{args.redis_port}  Stream: {PFX}:bars")
    print(f"  检测间隔: {args.scan_interval}s")
    print(f"  参数: dur≥{args.min_duration} inlier≥{args.min_inlier_pct:.0%} "
          f"breach≤{args.max_breach} max_day_volume≤{args.max_day_volume}")
    print(f"{'='*60}")

    ensure_table_exists()
    
    # 初始化 Redis Publish 客户端
    try:
        redis_pub_client = redis.Redis(host=args.redis_host, port=args.redis_port, db=args.redis_db,
                                       password=args.redis_password, decode_responses=True)
        redis_pub_client.ping()
        print("✅ Redis Publish Client connected.")
    except Exception as e:
        print(f"❌ Redis Publish Client connection failed: {e}")
        redis_pub_client = None

    if args.backfill:
        print("[启动] 从DB回填当天K线...")
        backfill_from_db()

    # 启动Redis消费线程
    consumer_thread = threading.Thread(target=redis_consumer_loop, daemon=True, name='RedisConsumer')
    consumer_thread.start()

    # 主线程做扫描循环
    try:
        scan_loop()
    except Exception as e:
        print(f"❌ Fatal: {e}")
    finally:
        print("退出。")

if __name__ == '__main__':
    main()
