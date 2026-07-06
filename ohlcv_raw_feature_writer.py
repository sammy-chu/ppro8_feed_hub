import psycopg2
import logging
import os
from datetime import datetime, timezone

logging.basicConfig(level=logging.INFO, format='%(asctime)s [%(name)s] %(message)s')
logger = logging.getLogger("OHLCVRawFeatureWriter")

UPSERT_OHLCV_SQL = """
INSERT INTO market_data.ohlcv_1m (symbol, bucket, open_price, high_price, low_price, close_price, volume, trade_count, vwap, updated_at)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, NOW())
ON CONFLICT (symbol, bucket) DO UPDATE SET
    high_price = GREATEST(market_data.ohlcv_1m.high_price, EXCLUDED.high_price),
    low_price = LEAST(market_data.ohlcv_1m.low_price, EXCLUDED.low_price),
    close_price = EXCLUDED.close_price,
    volume = EXCLUDED.volume,
    trade_count = EXCLUDED.trade_count,
    vwap = EXCLUDED.vwap,
    updated_at = NOW()
"""

UPSERT_FEATURES_SQL = """
INSERT INTO market_data.raw_features_1m (
    symbol, bucket, close_price, tr, atr10, atr30, ma_atr15,
    vol10, vol60, slope_c_10, hv10, ma_hv15, updated_at
)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, NOW())
ON CONFLICT (symbol, bucket) DO UPDATE SET
    close_price = EXCLUDED.close_price,
    tr = EXCLUDED.tr,
    atr10 = EXCLUDED.atr10,
    atr30 = EXCLUDED.atr30,
    ma_atr15 = EXCLUDED.ma_atr15,
    vol10 = EXCLUDED.vol10,
    vol60 = EXCLUDED.vol60,
    slope_c_10 = EXCLUDED.slope_c_10,
    hv10 = EXCLUDED.hv10,
    ma_hv15 = EXCLUDED.ma_hv15,
    updated_at = NOW()
"""

def write_ohlcv_batch(conn, bars: list):
    if not bars:
        return
    with conn.cursor() as cur:
        for bar in bars:
            cur.execute(UPSERT_OHLCV_SQL, (
                bar.symbol, bar.bucket, bar.open_price, bar.high_price,
                bar.low_price, bar.close_price, bar.volume, bar.trade_count, bar.vwap
            ))
    conn.commit()
    logger.info('[OHLCVWriter] upserted %d bars', len(bars))

def write_features_batch(conn, features: list):
    if not features:
        return
    with conn.cursor() as cur:
        for f in features:
            cur.execute(UPSERT_FEATURES_SQL, (
                f['symbol'], f['bucket'], f['close_price'],
                f.get('tr'), f.get('atr10'), f.get('atr30'), f.get('ma_atr15'),
                f.get('vol10'), f.get('vol60'), f.get('slope_c_10'),
                f.get('hv10'), f.get('ma_hv15')
            ))
    conn.commit()
    logger.info('[RawFeatureWriter] upserted %d feature rows', len(features))

if __name__ == '__main__':
    from ohlcv_aggregator import Bar1m
    
    # 简单的本地测试逻辑，使用环境变量获取 DB 连接，若无则跳过
    db_url = os.environ.get("DATABASE_URL")
    if db_url:
        try:
            conn = psycopg2.connect(db_url)
            
            # 造一条测试数据
            bar = Bar1m(
                symbol='TEST.BL',
                bucket=datetime(2026, 7, 6, 9, 30, tzinfo=timezone.utc),
                open_price=100.0,
                high_price=105.0,
                low_price=95.0,
                close_price=102.0,
                volume=5000,
                trade_count=10,
                total_pv=500000.0
            )
            
            print("Writing initial bar...")
            write_ohlcv_batch(conn, [bar])
            
            # 测试 upsert
            bar_update = Bar1m(
                symbol='TEST.BL',
                bucket=datetime(2026, 7, 6, 9, 30, tzinfo=timezone.utc),
                open_price=100.0,  # 通常开盘价不变，但这由聚合器保证
                high_price=108.0,  # 新高
                low_price=90.0,    # 新低
                close_price=106.0, # 新收
                volume=8000,       # 新增量
                trade_count=15,
                total_pv=800000.0
            )
            print("Writing updated bar to test UPSERT...")
            write_ohlcv_batch(conn, [bar_update])
            
            # 验证结果
            with conn.cursor() as cur:
                cur.execute("SELECT high_price, low_price, close_price, volume FROM market_data.ohlcv_1m WHERE symbol='TEST.BL'")
                row = cur.fetchone()
                print(f"Result from DB: High={row[0]}, Low={row[1]}, Close={row[2]}, Volume={row[3]}")
                assert float(row[0]) == 108.0
                assert float(row[1]) == 90.0
                assert float(row[2]) == 106.0
                assert row[3] == 8000
                print("UPSERT logic verified successfully!")
                
            conn.close()
        except Exception as e:
            print(f"DB test failed: {e}")
    else:
        print("DATABASE_URL not set, skipping live DB test. Code compiled successfully.")
