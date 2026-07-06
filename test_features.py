from raw_feature_calculator import RawFeatureCalculator
from ohlcv_aggregator import Bar1m
from datetime import datetime, timezone, timedelta

def test_features():
    calc = RawFeatureCalculator()
    base_time = datetime(2026, 7, 6, 9, 30, tzinfo=timezone.utc)
    
    last_features = None
    
    # 推入 15 根构造好的 1m K线
    for i in range(15):
        bar = Bar1m(
            symbol='AAPL.BL',
            bucket=base_time + timedelta(minutes=i),
            open_price=100.0 + i,
            high_price=102.0 + i,
            low_price=99.0 + i,
            close_price=101.0 + i,
            volume=1000 + i*100,
            trade_count=10,
            total_pv=0.0
        )
        last_features = calc.add_bar(bar)
        
        # 验证第一根K线时返回 None
        if i == 0:
            assert last_features is None, "Expected None when less than 2 bars are provided"

    print("Last Features at bar 15:")
    for k, v in last_features.items():
        print(f"  {k}: {v}")
    
    # DoD 验证
    assert last_features is not None
    assert last_features['atr10'] is not None, "ATR10 should not be None"
    assert last_features['vol10'] is not None, "VOL10 should not be None"
    assert last_features['slope_c_10'] is not None, "SLOPE_C_10 should not be None"
    
    # 需要至少 11 根 K 线（10 个 return）才能算 HV10，这里有 15 根所以应该有值
    assert last_features['hv10'] is not None, "HV10 should not be None"
    
    # 验证未达到 30 / 60 根的情况
    assert last_features['atr30'] is None, "ATR30 should be None"
    assert last_features['vol60'] is None, "VOL60 should be None"
    
    print("\nDoD verification passed successfully!")
    print("- 数据不足时安全返回 None")
    print("- 达到 10 根时，ATR10、VOL10、SLOPE_C_10 有值")
    print("- 未达到 30 根时，ATR30 为 None")

if __name__ == '__main__':
    test_features()
