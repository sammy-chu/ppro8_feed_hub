import argparse
import os
import sys
import time
import logging
import math
from collections import deque, defaultdict
from datetime import datetime, timedelta
from market_schema import ensure_market_tables

try:
    import psycopg2
    from psycopg2.extras import execute_values
except ImportError:
    print("Please install psycopg2: pip install psycopg[binary]")
    sys.exit(1)

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

UPSERT_SQL = """
INSERT INTO market_data.minute_indicators (
    symbol, trade_date, bar_time, close, volume, synthetic,
    tr, atr10, atr30, ma_atr15, atr_day5, atr_day5_pct, slope10,
    log_return, hv10, ma_hv15, vol10, vol60,
    hh10, ll10, range10, upper10, lower10, count_upper10, count_lower10,
    hh20, ll20, mid20, up_count20, dn_count20, publish_status
) VALUES %s
ON CONFLICT (symbol, trade_date, bar_time)
DO UPDATE SET
    close = EXCLUDED.close,
    volume = EXCLUDED.volume,
    synthetic = EXCLUDED.synthetic,
    tr = EXCLUDED.tr,
    atr10 = EXCLUDED.atr10,
    atr30 = EXCLUDED.atr30,
    ma_atr15 = EXCLUDED.ma_atr15,
    atr_day5 = EXCLUDED.atr_day5,
    atr_day5_pct = EXCLUDED.atr_day5_pct,
    slope10 = EXCLUDED.slope10,
    log_return = EXCLUDED.log_return,
    hv10 = EXCLUDED.hv10,
    ma_hv15 = EXCLUDED.ma_hv15,
    vol10 = EXCLUDED.vol10,
    vol60 = EXCLUDED.vol60,
    hh10 = EXCLUDED.hh10,
    ll10 = EXCLUDED.ll10,
    range10 = EXCLUDED.range10,
    upper10 = EXCLUDED.upper10,
    lower10 = EXCLUDED.lower10,
    count_upper10 = EXCLUDED.count_upper10,
    count_lower10 = EXCLUDED.count_lower10,
    hh20 = EXCLUDED.hh20,
    ll20 = EXCLUDED.ll20,
    mid20 = EXCLUDED.mid20,
    up_count20 = EXCLUDED.up_count20,
    dn_count20 = EXCLUDED.dn_count20,
    publish_status = 'PENDING',
    updated_at = now();
"""

def clean_float(v):
    if v is None:
        return None
    if math.isnan(v) or math.isinf(v):
        return None
    return float(v)

def get_last_n(dq, n):
    start = len(dq) - n
    if start < 0: start = 0
    return list(islice(dq, start, None))

class IndicatorState:
    def __init__(self, symbol):
        self.symbol = symbol
        self.bars = deque(maxlen=80)
        self.tr_values = deque(maxlen=30)
        self.atr10_values = deque(maxlen=15)
        self.log_returns = deque(maxlen=10)
        self.hv10_values = deque(maxlen=15)
        self.last_processed_bar_time = None
        self.current_trade_date = None

    def reset_for_trade_date(self, trade_date):
        """
        切换到新的交易日。
        分钟级指标全部清空。
        ATR_DAY5 不在这里保存，因此不会受到影响。
        """
        self.bars.clear()
        self.tr_values.clear()
        self.atr10_values.clear()
        self.log_returns.clear()
        self.hv10_values.clear()
        self.last_processed_bar_time = None
        self.current_trade_date = trade_date

    def prepare_trade_date(self, trade_date):
        """
        返回值：
        True  -> 可以处理该交易日数据
        False -> 消息属于旧交易日，应忽略
        """
        if self.current_trade_date is None:
            self.current_trade_date = trade_date
            return True

        if trade_date == self.current_trade_date:
            return True

        if trade_date > self.current_trade_date:
            logger.info(
                "Resetting intraday state: symbol=%s old_date=%s new_date=%s",
                self.symbol,
                self.current_trade_date,
                trade_date,
            )
            self.reset_for_trade_date(trade_date)
            return True

        logger.warning(
            "Ignoring stale bar: symbol=%s bar_date=%s state_date=%s",
            self.symbol,
            trade_date,
            self.current_trade_date,
        )
        return False

    def calculate_indicators(self, bar, atr_day5_map):
        """
        仅计算指标并返回状态更新负载，绝不修改当前滑动窗口（纯函数性质）。
        """
        trade_date = bar["trade_date"]
        if self.current_trade_date != trade_date:
            raise RuntimeError(
                f"IndicatorState date mismatch: "
                f"symbol={self.symbol}, "
                f"state_date={self.current_trade_date}, "
                f"bar_date={trade_date}"
            )
            
        prev_close = self.bars[-1]['close'] if len(self.bars) > 0 else None
        
        h = bar['high']
        l = bar['low']
        c = bar['close']
        v = bar['volume']
        
        # 1. TR
        if prev_close is not None:
            tr = max(h - l, abs(h - prev_close), abs(l - prev_close))
        else:
            tr = h - l
            
        # 2. ATR
        current_trs = list(self.tr_values)
        current_trs.append(tr)
        if len(current_trs) > 30:
            current_trs = current_trs[-30:]
            
        atr10 = sum(current_trs[-10:]) / 10.0 if len(current_trs) >= 10 else None
        atr30 = sum(current_trs[-30:]) / 30.0 if len(current_trs) >= 30 else None
        
        current_atr10s = list(self.atr10_values)
        if atr10 is not None:
            current_atr10s.append(atr10)
            if len(current_atr10s) > 15:
                current_atr10s = current_atr10s[-15:]
                
        ma_atr15 = sum(current_atr10s[-15:]) / 15.0 if len(current_atr10s) >= 15 else None
        
        # 3. SLOPE10
        slope10 = None
        if len(self.bars) >= 9:
            closes = [b['close'] for b in get_last_n(self.bars, 9)] + [c]
            sum_y = sum(closes)
            sum_xy = sum((i+1)*closes[i] for i in range(10))
            slope10 = (10 * sum_xy - 55 * sum_y) / 825.0
            
        # 4. Log Return
        log_return = None
        if prev_close is not None and prev_close > 0 and c > 0:
            log_return = math.log(float(c) / float(prev_close))
            
        current_lrs = list(self.log_returns)
        if log_return is not None:
            current_lrs.append(log_return)
            if len(current_lrs) > 10:
                current_lrs = current_lrs[-10:]
                
        # 5. HV
        hv10 = None
        if len(current_lrs) >= 10:
            lrs_10 = current_lrs[-10:]
            mean_r = sum(lrs_10) / 10.0
            variance = sum((r - mean_r)**2 for r in lrs_10) / 9.0 # n-1
            hv10 = math.sqrt(variance) if variance > 0 else 0.0
            
        current_hv10s = list(self.hv10_values)
        if hv10 is not None:
            current_hv10s.append(hv10)
            if len(current_hv10s) > 15:
                current_hv10s = current_hv10s[-15:]
                
        ma_hv15 = sum(current_hv10s[-15:]) / 15.0 if len(current_hv10s) >= 15 else None
        
        # 6. VOL
        vol10 = None
        vol60 = None
        if len(self.bars) >= 9:
            vols = [b['volume'] for b in get_last_n(self.bars, 9)] + [v]
            vol10 = sum(vols) / 10.0
        if len(self.bars) >= 59:
            vols = [b['volume'] for b in get_last_n(self.bars, 59)] + [v]
            vol60 = sum(vols) / 60.0
            
        # 7. 10分钟区间
        hh10 = ll10 = range10 = upper10 = lower10 = count_upper10 = count_lower10 = None
        if len(self.bars) >= 9:
            recent9 = get_last_n(self.bars, 9)
            highs = [b['high'] for b in recent9] + [h]
            lows = [b['low'] for b in recent9] + [l]
            closes = [b['close'] for b in recent9] + [c]
            
            hh10 = max(highs)
            ll10 = min(lows)
            range10 = hh10 - ll10
            upper10 = ll10 + range10 * 0.7
            lower10 = ll10 + range10 * 0.3
            
            count_upper10 = sum(1 for cx in closes if cx > upper10)
            count_lower10 = sum(1 for cx in closes if cx < lower10)
            
        # 8. 20分钟区间
        hh20 = ll20 = mid20 = up_count20 = dn_count20 = None
        if len(self.bars) >= 19:
            recent19 = get_last_n(self.bars, 19)
            highs = [b['high'] for b in recent19] + [h]
            lows = [b['low'] for b in recent19] + [l]
            closes = [b['close'] for b in recent19] + [c]
            
            hh20 = max(highs)
            ll20 = min(lows)
            mid20 = ll20 + (hh20 - ll20) * 0.5
            
            up_count20 = sum(1 for cx in closes if cx > mid20)
            dn_count20 = sum(1 for cx in closes if cx < mid20)
            
        atr_day5 = atr_day5_map.get(self.symbol)
        atr_day5_pct = None
        if atr_day5 is not None and c > 0:
            atr_day5_pct = (atr_day5 / c) * 100
            
        indicators = {
            'symbol': self.symbol,
            'trade_date': bar['trade_date'],
            'bar_time': bar['bar_time'],
            'close': clean_float(c),
            'volume': clean_float(v),
            'synthetic': bar['synthetic'],
            'tr': clean_float(tr),
            'atr10': clean_float(atr10),
            'atr30': clean_float(atr30),
            'ma_atr15': clean_float(ma_atr15),
            'atr_day5': clean_float(atr_day5),
            'atr_day5_pct': clean_float(atr_day5_pct),
            'slope10': clean_float(slope10),
            'log_return': clean_float(log_return),
            'hv10': clean_float(hv10),
            'ma_hv15': clean_float(ma_hv15),
            'vol10': clean_float(vol10),
            'vol60': clean_float(vol60),
            'hh10': clean_float(hh10),
            'll10': clean_float(ll10),
            'range10': clean_float(range10),
            'upper10': clean_float(upper10),
            'lower10': clean_float(lower10),
            'count_upper10': count_upper10,
            'count_lower10': count_lower10,
            'hh20': clean_float(hh20),
            'll20': clean_float(ll20),
            'mid20': clean_float(mid20),
            'up_count20': up_count20,
            'dn_count20': dn_count20
        }
        
        state_updates = {
            'bar': bar,
            'tr': tr,
            'atr10': atr10,
            'log_return': log_return,
            'hv10': hv10
        }
        
        return indicators, state_updates

    def apply_state(self, state_updates):
        """
        在数据库 Commit 成功后，才调用此方法将状态真正应用到内存滑动窗口。
        """
        self.bars.append(state_updates['bar'])
        if state_updates['tr'] is not None:
            self.tr_values.append(state_updates['tr'])
        if state_updates['atr10'] is not None:
            self.atr10_values.append(state_updates['atr10'])
        if state_updates['log_return'] is not None:
            self.log_returns.append(state_updates['log_return'])
        if state_updates['hv10'] is not None:
            self.hv10_values.append(state_updates['hv10'])
        self.last_processed_bar_time = state_updates['bar']['bar_time']



import json
import threading
import signal
from itertools import islice
from concurrent.futures import ThreadPoolExecutor, as_completed
import copy

def get_active_trade_date(conn):
    with conn.cursor() as cursor:
        cursor.execute("""
            SELECT MAX(trade_date)
            FROM market_data.minute_bars
        """)
        row = cursor.fetchone()

    if not row or row[0] is None:
        return datetime.now().date() # fallback
    return row[0]

def reset_output_table_if_stale(conn, reset_age_minutes):
    """
    盘前自愈：让 market_data.minute_indicators 只保留当日数据。

    判据（重启安全，避免误删当天数据）：
      - 表为空                                   -> 不动
      - 表中最新一行 bar_time 已"很旧"(>= reset_age_minutes 分钟)
        说明是隔夜/新交易日首次启动，昨天的数据还留着 -> TRUNCATE 整表
      - 表中最新一行是近期数据                     -> 判定为盘中重启，保留当日数据，不动

    TRUNCATE 会为表和所有索引重建全新空文件，一并清除膨胀与潜在的索引页损坏，
    是元数据级操作、瞬间完成（远快于 DELETE，也不产生死元组）。
    reset_age_minutes <= 0 可关闭该功能。
    """
    if not reset_age_minutes or reset_age_minutes <= 0:
        logger.info("Daily pre-open reset disabled (daily_reset_age_minutes<=0).")
        return

    try:
        with conn.cursor() as cur:
            cur.execute("SELECT max(bar_time) FROM market_data.minute_indicators;")
            newest = cur.fetchone()[0]
        conn.commit()  # 结束当前只读事务，便于随后切换 autocommit
    except Exception as e:
        conn.rollback()
        logger.warning("Pre-open reset check failed, skipping reset: %r", e)
        return

    if newest is None:
        logger.info("minute_indicators is empty; no pre-open reset needed.")
        return

    age = datetime.now() - newest
    if age < timedelta(minutes=reset_age_minutes):
        logger.info(
            "Newest indicator row is only %s old (< %d min); treating as intraday restart, keeping data.",
            age, reset_age_minutes,
        )
        return

    logger.info(
        "Newest indicator row is %s old (>= %d min) -> new trading session detected. "
        "TRUNCATE minute_indicators (clears prior day, bloat & index corruption).",
        age, reset_age_minutes,
    )
    conn.autocommit = True
    try:
        with conn.cursor() as cur:
            cur.execute("SET lock_timeout = '30s';")
            cur.execute("TRUNCATE TABLE market_data.minute_indicators;")
            cur.execute("SET lock_timeout = 0;")  # 恢复默认，避免影响主循环写入
        logger.info("Pre-open TRUNCATE completed; table reset to empty.")
    except Exception as e:
        logger.error("Pre-open TRUNCATE failed (continuing without reset): %r", e)
    finally:
        conn.autocommit = False

def parse_trade_date(fields, bar_time):
    raw_trade_date = fields.get("trade_date")
    if raw_trade_date:
        raw_trade_date = str(raw_trade_date).strip()
        for fmt in ("%Y-%m-%d", "%Y%m%d", "%y%m%d"):
            try:
                return datetime.strptime(raw_trade_date, fmt).date()
            except ValueError:
                continue
        logger.warning(f"Unsupported trade_date format: {raw_trade_date}, falling back to bar_time")

    return bar_time.date()

def run_calculator_redis(args):
    _stop_event = threading.Event()

    def _handle_signal(sig, frame):
        logger.info("Received stop signal. Exiting gracefully...")
        _stop_event.set()
        sys.exit(1)

    signal.signal(signal.SIGINT, _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)

    symbols = []
    if os.path.exists(args.file):
        with open(args.file, 'r') as f:
            for line in f:
                sym = line.strip().split(',')[0].strip().upper()
                if sym and not sym.startswith('#'):
                    symbols.append(sym)
    if not symbols:
        logger.error(f"No symbols found in file: {args.file}")
        sys.exit(1)
        
    logger.info(f"Connecting to DB: {args.db_host}:{args.db_port}/{args.db_name}")
    conn = psycopg2.connect(
        host=args.db_host, port=args.db_port, dbname=args.db_name,
        user=args.db_user, password=args.db_pass
    )
    conn.autocommit = False
    ensure_market_tables(conn, minute_bars=True, minute_indicators=True)
    with conn.cursor() as cur:
        cur.execute("SET statement_timeout = '120s';")
    conn.commit()
    
    import redis
    r_client = redis.Redis(
        host=args.redis_host, port=args.redis_port, db=args.redis_db,
        password=args.redis_password, decode_responses=True
    )
    
    # 获取所有白名单股票昨天的 ATR_DAY5
    logger.info("Fetching yesterday's ATR_DAY5 from daily_summary...")
    atr_day5_map = {}
    with conn.cursor() as cursor:
        cursor.execute("""
            WITH recent_days AS (
                SELECT symbol, trade_date, high_price, low_price, close_price,
                       ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY trade_date DESC) AS rn
                FROM market_data.daily_summary
                WHERE symbol = ANY(%s)
                  AND high_price IS NOT NULL
                  AND low_price IS NOT NULL
                  AND close_price IS NOT NULL
            ),
            last6 AS (
                SELECT * FROM recent_days WHERE rn <= 6
            ),
            calc_prev_close AS (
                SELECT symbol, trade_date, high_price, low_price, close_price, rn,
                       LAG(close_price) OVER (PARTITION BY symbol ORDER BY trade_date) AS prev_close
                FROM last6
            ),
            calc_tr AS (
                SELECT symbol, trade_date, rn,
                       CASE
                           WHEN prev_close IS NULL THEN high_price - low_price
                           ELSE GREATEST(
                               high_price - low_price,
                               ABS(high_price - prev_close),
                               ABS(low_price - prev_close)
                           )
                       END AS tr
                FROM calc_prev_close
            ),
            calc_atr AS (
                SELECT symbol,
                       AVG(tr) AS atr_day5,
                       COUNT(tr) AS days_counted
                FROM calc_tr
                WHERE rn <= 5
                GROUP BY symbol
            )
            SELECT symbol, atr_day5
            FROM calc_atr
            WHERE days_counted = 5;
        """, (symbols,))
        
        for row in cursor.fetchall():
            atr_day5_map[row[0]] = float(row[1])
            
    logger.info(f"Loaded ATR_DAY5 for {len(atr_day5_map)} symbols.")
    
    stream_key = "ppro8:bars"
    try:
        r_client.xgroup_create(stream_key, args.redis_group, id='0', mkstream=True)
        logger.info(f"Created consumer group {args.redis_group} for stream {stream_key}")
    except redis.exceptions.ResponseError as e:
        if "BUSYGROUP" not in str(e):
            raise
            
    states = {sym: IndicatorState(sym) for sym in symbols}
    active_trade_date = get_active_trade_date(conn)
    logger.info(f"Active intraday trade date: {active_trade_date}")
    for state in states.values():
        state.reset_for_trade_date(active_trade_date)

    # 盘前自愈：新交易日首次启动时清空输出表（重启安全，见函数说明）
    reset_output_table_if_stale(conn, args.daily_reset_age_minutes)

    # Warmup
    logger.info(f"Starting Warmup from minute_bars (Parallel fetching with LIMIT 80) for trade_date={active_trade_date}...")
    
    def warmup_worker(chunk_symbols, batch_id):
        logger.info(f"FETCH START batch={batch_id} symbols={len(chunk_symbols)}")
        worker_conn = psycopg2.connect(
            host=args.db_host, port=args.db_port, dbname=args.db_name,
            user=args.db_user, password=args.db_pass
        )
        try:
            with worker_conn.cursor() as cursor:
                cursor.execute("""
                    SELECT b.symbol, b.trade_date, b.bar_time, b.open, b.high, b.low, b.close, b.volume, b.synthetic
                    FROM unnest(%s::text[]) AS s(sym)
                    CROSS JOIN LATERAL (
                        SELECT mb.symbol, mb.trade_date, mb.bar_time, mb.open, mb.high, mb.low, mb.close, mb.volume, mb.synthetic
                        FROM market_data.minute_bars mb
                        WHERE mb.symbol = s.sym AND mb.trade_date = %s
                        ORDER BY mb.bar_time DESC
                        LIMIT 80
                    ) b
                    ORDER BY b.symbol, b.bar_time ASC;
                """, (chunk_symbols, active_trade_date))
                rows = cursor.fetchall()
                logger.info(f"FETCH END batch={batch_id} rows={len(rows)}")
                
                for r in rows:
                    sym = r[0]
                    bar = {
                        'trade_date': r[1], 'bar_time': r[2], 'open': float(r[3]),
                        'high': float(r[4]), 'low': float(r[5]), 'close': float(r[6]),
                        'volume': float(r[7]), 'synthetic': r[8]
                    }
                    if not states[sym].prepare_trade_date(bar['trade_date']):
                        continue
                    _, state_upd = states[sym].calculate_indicators(bar, atr_day5_map)
                    states[sym].apply_state(state_upd)
                logger.info(f"CALC END batch={batch_id}")
        finally:
            worker_conn.close()

    chunk_size = 500
    chunks = [symbols[i:i + chunk_size] for i in range(0, len(symbols), chunk_size)]
    
    with ThreadPoolExecutor(max_workers=8) as executor:
        futures = [executor.submit(warmup_worker, chunk, i+1) for i, chunk in enumerate(chunks)]
        for future in as_completed(futures):
            try:
                future.result()
            except Exception as exc:
                logger.error(f"Warmup batch generated an exception: {exc}")

    logger.info("Warmup completed. Starting Redis consumer loop...")
    
    def _publish_to_redis_loop():
        # separate connection for the publisher thread
        pub_conn = psycopg2.connect(
            host=args.db_host, port=args.db_port, dbname=args.db_name,
            user=args.db_user, password=args.db_pass
        )
        pub_conn.autocommit = True
        
        pub_redis = redis.Redis(
            host=args.redis_host, port=args.redis_port, db=args.redis_db,
            password=args.redis_password, decode_responses=True
        )
        
        target_stream = "ppro8:market:indicator_stream"
        
        while not _stop_event.is_set():
            try:
                with pub_conn.cursor(cursor_factory=psycopg2.extras.DictCursor) as cur:
                    # fetch pending records
                    cur.execute("""
                        SELECT symbol, trade_date, bar_time, close, volume, synthetic,
                               tr, atr10, atr30, ma_atr15, atr_day5, atr_day5_pct, slope10, log_return, hv10, ma_hv15, vol10, vol60,
                               hh10, ll10, range10, upper10, lower10, count_upper10, count_lower10,
                               hh20, ll20, mid20, up_count20, dn_count20
                        FROM market_data.minute_indicators
                        WHERE publish_status = 'PENDING'
                          AND trade_date >= CURRENT_DATE - 1
                        ORDER BY bar_time ASC, symbol ASC LIMIT 5000
                        FOR UPDATE SKIP LOCKED
                    """)
                    rows = cur.fetchall()
                    
                    if not rows:
                        # also handle FAILED or stuck PROCESSING (e.g. older than 5 mins)
                        cur.execute("""
                            UPDATE market_data.minute_indicators
                            SET publish_status = 'PENDING'
                            WHERE publish_status = 'PROCESSING'
                              AND updated_at < now() - interval '5 minutes'
                        """)
                        time.sleep(1)
                        continue
                        
                    # Extract composite primary keys to mark as processing/published
                    # since we don't have an 'id' column
                    update_values = [(row['symbol'], row['trade_date'], row['bar_time']) for row in rows]
                    
                    # mark as processing
                    execute_values(cur, """
                        UPDATE market_data.minute_indicators
                        SET publish_status = 'PROCESSING', updated_at = now()
                        FROM (VALUES %s) AS v(s_sym, s_td, s_bt)
                        WHERE symbol = v.s_sym AND trade_date = v.s_td::date AND bar_time = v.s_bt::timestamp
                    """, update_values)
                    
                    # publish
                    pipe = pub_redis.pipeline()
                    for row in rows:
                        payload = {}
                        # Generate a synthetic indicator_id since we don't have an 'id' column
                        payload['indicator_id'] = f"{row['symbol']}_{int(row['bar_time'].timestamp())}"
                        for k, v in row.items():
                            if v is not None:
                                if isinstance(v, datetime):
                                    payload[k] = v.isoformat()
                                elif isinstance(v, bool):
                                    payload[k] = str(v).lower()
                                else:
                                    payload[k] = str(v)
                        pipe.xadd(target_stream, payload, maxlen=args.indicator_stream_maxlen)
                    
                    pipe.execute()
                    
                    # mark as published
                    execute_values(cur, """
                        UPDATE market_data.minute_indicators
                        SET publish_status = 'PUBLISHED', updated_at = now()
                        FROM (VALUES %s) AS v(s_sym, s_td, s_bt)
                        WHERE symbol = v.s_sym AND trade_date = v.s_td::date AND bar_time = v.s_bt::timestamp
                    """, update_values)
                    
            except Exception as e:
                logger.error(f"Error in publish thread: {e}")
                time.sleep(5)
                
        pub_conn.close()

    pub_thread = threading.Thread(target=_publish_to_redis_loop, daemon=True)
    pub_thread.start()

    
    processed_bars_count = 0
    written_indicators_count = 0
    last_status_time = time.time()
    last_hb_time = time.time()
    last_bar_time = None
    
    def process_messages(messages):
        nonlocal processed_bars_count, written_indicators_count, last_bar_time
        to_insert = []
        shadow_states = {}
        msg_ids_to_ack = []
        
        parsed_messages = []
        for msg_id, fields in messages:
            sym = fields.get('symbol')
            if not sym or sym not in states:
                msg_ids_to_ack.append(msg_id)
                continue
                
            try:
                bt_str = fields['bar_time']
                if bt_str.endswith('Z'):
                    bt_str = bt_str[:-1] + '+00:00'
                bt = datetime.fromisoformat(bt_str)
                td = parse_trade_date(fields, bt)
                
                parsed_messages.append((sym, bt, td, msg_id, fields))
            except Exception as e:
                logger.error(f"Error parsing message {msg_id} for {sym}: {e}")
                msg_ids_to_ack.append(msg_id)
                
        parsed_messages.sort(key=lambda item: (item[0], item[1]))
        
        for sym, bt, td, msg_id, fields in parsed_messages:
            try:
                state = shadow_states.get(sym)
                if state is None:
                    state = copy.deepcopy(states[sym])
                    shadow_states[sym] = state
                    
                if not state.prepare_trade_date(td):
                    msg_ids_to_ack.append(msg_id)
                    continue
                    
                if state.last_processed_bar_time is not None and bt <= state.last_processed_bar_time:
                    msg_ids_to_ack.append(msg_id)
                    continue
                    
                bar = {
                    'trade_date': td, 'bar_time': bt,
                    'open': float(fields['open']), 'high': float(fields['high']),
                    'low': float(fields['low']), 'close': float(fields['close']),
                    'volume': float(fields['volume']),
                    'synthetic': str(fields.get('synthetic', 'false')).lower() == 'true'
                }
                
                indicator_row, state_upd = state.calculate_indicators(bar, atr_day5_map)
                state.apply_state(state_upd)
                
                to_insert.append((
                    indicator_row['symbol'], indicator_row['trade_date'], indicator_row['bar_time'],
                    indicator_row['close'], indicator_row['volume'], indicator_row['synthetic'],
                    indicator_row['tr'], indicator_row['atr10'], indicator_row['atr30'],
                    indicator_row['ma_atr15'], indicator_row['atr_day5'], indicator_row['atr_day5_pct'], indicator_row['slope10'],
                    indicator_row['log_return'], indicator_row['hv10'], indicator_row['ma_hv15'],
                    indicator_row['vol10'], indicator_row['vol60'],
                    indicator_row['hh10'], indicator_row['ll10'], indicator_row['range10'],
                    indicator_row['upper10'], indicator_row['lower10'],
                    indicator_row['count_upper10'], indicator_row['count_lower10'],
                    indicator_row['hh20'], indicator_row['ll20'], indicator_row['mid20'],
                    indicator_row['up_count20'], indicator_row['dn_count20'], 'PENDING'
                ))
                msg_ids_to_ack.append(msg_id)
                processed_bars_count += 1
                last_bar_time = bt
            except Exception as e:
                logger.error(f"Error processing message {msg_id} for {sym}: {e}")
                
        if not to_insert:
            if msg_ids_to_ack:
                r_client.xack(stream_key, args.redis_group, *msg_ids_to_ack)
            return
            
        try:
            with conn.cursor() as cursor:
                execute_values(cursor, UPSERT_SQL, to_insert, page_size=1000)
            conn.commit()
            
            for sym, shadow_state in shadow_states.items():
                states[sym] = shadow_state
                
            written_indicators_count += len(to_insert)
            if msg_ids_to_ack:
                r_client.xack(stream_key, args.redis_group, *msg_ids_to_ack)
        except psycopg2.Error as e:
            conn.rollback()
            logger.error(f"DB Error during UPSERT, rolling back and skipping ACK: {e}")
            raise

    # Pending Message Recovery
    logger.info("Processing pending messages...")
    while not _stop_event.is_set():
        try:
            res = r_client.xreadgroup(args.redis_group, args.redis_consumer, {stream_key: '0'}, count=args.batch_size)
            if not res or not res[0][1]:
                break
            logger.info(f"Found {len(res[0][1])} pending messages for our consumer.")
            process_messages(res[0][1])
        except psycopg2.Error:
            time.sleep(5)
        except Exception as e:
            logger.error(f"Error reading pending messages: {e}")
            break

    # Claim others' pending messages > 5 mins
    logger.info("Claiming idle pending messages...")
    while not _stop_event.is_set():
        try:
            pending_info = r_client.xpending_range(stream_key, args.redis_group, min='-', max='+', count=100, idle=300000)
            if not pending_info:
                break
            msg_ids = [p['message_id'] for p in pending_info]
            if msg_ids:
                claimed = r_client.xclaim(stream_key, args.redis_group, args.redis_consumer, min_idle_time=300000, message_ids=msg_ids)
                if claimed:
                    logger.info(f"Claimed {len(claimed)} idle pending messages.")
                    process_messages(claimed)
                else:
                    break
            else:
                break
        except Exception as e:
            logger.error(f"Error claiming idle messages: {e}")
            break

    logger.info("Entering main loop...")
    while not _stop_event.is_set():
        try:
            res = r_client.xreadgroup(args.redis_group, args.redis_consumer, {stream_key: '>'}, count=args.batch_size, block=5000)
            if res and res[0][1]:
                process_messages(res[0][1])
                
            now_time = time.time()
            if now_time - last_status_time >= args.status_interval:
                logger.info(f"Status -> Processed: {processed_bars_count}, Written: {written_indicators_count}, Last Bar Time: {last_bar_time}")
                last_status_time = now_time
                
            if now_time - last_hb_time >= 10:
                r_client.set("ppro8:indicator:heartbeat", json.dumps({
                    "consumer": args.redis_consumer,
                    "last_bar_time": str(last_bar_time) if last_bar_time else "",
                    "processed": processed_bars_count,
                    "timestamp": now_time
                }))
                last_hb_time = now_time
                
        except redis.exceptions.ConnectionError as e:
            logger.error(f"Redis ConnectionError: {e}")
            # 原地无限重试 Redis 连接，不抛出异常以免导致 DB 断开和重新 Warmup
            while not _stop_event.is_set():
                time.sleep(5)
                try:
                    logger.info("Attempting to reconnect to Redis...")
                    r_client.ping()
                    logger.info("Successfully reconnected to Redis.")
                    break
                except Exception:
                    continue
        except psycopg2.Error as e:
            logger.error(f"DB Error: {e}")
            _stop_event.set()
            raise
        except KeyboardInterrupt:
            _stop_event.set()
            break
            
    logger.info("Main loop exited.")


def main():
    parser = argparse.ArgumentParser(description="Minute Indicator Calculator (Redis Consumer)")
    parser.add_argument("--file", required=True, help="Whitelist file (e.g., BL.txt)")
    parser.add_argument("--batch-size", type=int, default=1000, help="Batch size for writing to DB")
    parser.add_argument("--db-host", default=os.getenv("DB_HOST", "localhost"))
    parser.add_argument("--db-port", default=os.getenv("DB_PORT", "5432"))
    parser.add_argument("--db-name", default=os.getenv("DB_NAME", "ppro8_market_data"))
    parser.add_argument("--db-user", default=os.getenv("DB_USER", "postgres"))
    parser.add_argument("--db-pass", default=os.getenv("DB_PASSWORD", "postgres"))
    
    parser.add_argument("--redis-host", default=os.getenv("REDIS_HOST", "127.0.0.1"))
    parser.add_argument("--redis-port", type=int, default=int(os.getenv("REDIS_PORT", "6379")))
    parser.add_argument("--redis-db", type=int, default=0)
    parser.add_argument("--redis-password", default=os.getenv("REDIS_PASSWORD", None))
    parser.add_argument("--redis-group", default="indicator_group")
    parser.add_argument("--redis-consumer", default="worker1")
    parser.add_argument("--indicator-stream-maxlen", type=int, default=50000)
    
    parser.add_argument("--status-interval", type=int, default=60, help="Status print interval")
    parser.add_argument("--daily-reset-age-minutes", type=int, default=180, 
                        help="盘前自愈：若 minute_indicators 最新数据早于该分钟数，启动时 TRUNCATE 整表（新交易日首启）。<=0 关闭。")
    
    args = parser.parse_args()
    
    # Check if run_calculator_redis returned naturally or was interrupted
    try:
        run_calculator_redis(args)
    except KeyboardInterrupt:
        logger.info("Process interrupted by user.")
    except Exception as e:
        logger.error(f"Critical error: {e}")

if __name__ == "__main__":
    main()
