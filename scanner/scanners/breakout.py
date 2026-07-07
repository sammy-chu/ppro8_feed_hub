from .base import BaseScanner

class BreakoutScanner(BaseScanner):
    name = "BREAKOUT"
    version = "v1.3"
    
    def evaluate(self, ind: dict) -> dict:
        def _get_float(key):
            val = ind.get(key)
            if val in (None, 'None', ''):
                return None
            try:
                return float(val)
            except (ValueError, TypeError):
                return None
                
        def _get_int(key):
            val = ind.get(key)
            if val in (None, 'None', ''):
                return None
            try:
                return int(float(val))
            except (ValueError, TypeError):
                return None
                
        # required fields
        atr10 = _get_float('atr10')
        atr30 = _get_float('atr30')
        slope10 = _get_float('slope10')
        close = _get_float('close')
        hv10 = _get_float('hv10')
        ma_hv15 = _get_float('ma_hv15')
        vol10 = _get_float('vol10')
        vol60 = _get_float('vol60')
        atr_day5 = _get_float('atr_day5')
        ma_atr15 = _get_float('ma_atr15')
        upper_touch = _get_int('count_upper10')
        lower_touch = _get_int('count_lower10')
        up_count20 = _get_int('up_count20')
        dn_count20 = _get_int('dn_count20')
        
        # Check data validity
        missing_fields = []
        for k, v in [
            ('atr10', atr10), ('atr30', atr30), ('slope10', slope10), ('close', close),
            ('hv10', hv10), ('ma_hv15', ma_hv15), ('vol10', vol10), ('vol60', vol60),
            ('atr_day5', atr_day5), ('ma_atr15', ma_atr15), 
            ('count_upper10', upper_touch), ('count_lower10', lower_touch),
            ('up_count20', up_count20), ('dn_count20', dn_count20)
        ]:
            if v is None:
                missing_fields.append(k)
                
        data_quality = {
            'valid': len(missing_fields) == 0,
            'missing_fields': missing_fields,
            'warmup_ok': len(missing_fields) == 0
        }
        
        # Fast fail on critical zero/negative values that indicate bad warmup or missing history
        invalid_values = any(
            v is not None and v <= 0 
            for v in [atr10, atr30, close, ma_hv15, vol60, atr_day5, ma_atr15]
        )
        if invalid_values:
            data_quality['valid'] = False
            data_quality['reason'] = 'zero_or_negative_critical_values'

        conds = {}
        
        # Only evaluate if data is fully valid
        if data_quality['valid']:
            # 1. ATR Compression
            atr_ratio = atr10 / atr30
            conds['atr_compression'] = {
                'passed': atr_ratio < 0.5,
                'actual': round(atr_ratio, 4),
                'threshold': '<0.5',
                'formula': 'atr10 / atr30'
            }
            
            # 2. Daily Volatility Space
            daily_vol_ratio = atr_day5 / close
            conds['daily_volatility'] = {
                'passed': daily_vol_ratio > 0.02,
                'actual': round(daily_vol_ratio, 4),
                'threshold': '>0.02',
                'formula': 'atr_day5 / close'
            }
            
            # 3. ATR Not Expanded
            atr_expansion = atr10 / ma_atr15
            conds['atr_not_expanded'] = {
                'passed': atr_expansion < 1.3,
                'actual': round(atr_expansion, 4),
                'threshold': '<1.3',
                'formula': 'atr10 / ma_atr15'
            }
            
            # 4. Normalized Slope
            norm_slope = abs(slope10 / close)
            conds['normalized_slope_flat'] = {
                'passed': norm_slope < 0.0005,
                'actual': round(norm_slope, 6),
                'threshold': '<0.0005',
                'formula': 'abs(slope10 / close)'
            }
            
            # 5. HV Compression
            hv_ratio = hv10 / ma_hv15
            conds['hv_compression'] = {
                'passed': hv_ratio < 0.5,
                'actual': round(hv_ratio, 4),
                'threshold': '<0.5',
                'formula': 'hv10 / ma_hv15'
            }
            
            # 6. Volume Compression
            vol_ratio = vol10 / vol60
            conds['volume_compression'] = {
                'passed': 0.3 <= vol_ratio <= 0.7,
                'actual': round(vol_ratio, 4),
                'threshold': '0.3-0.7',
                'formula': 'vol10 / vol60'
            }
            
            # 7. Range Touch
            conds['range_touch'] = {
                'passed': upper_touch >= 2 and lower_touch >= 2,
                'actual': f"upper:{upper_touch}, lower:{lower_touch}",
                'threshold': 'upper>=2, lower>=2',
                'formula': 'count_upper10, count_lower10'
            }
            
            # 8. Distribution Balance
            conds['distribution_balance'] = {
                'passed': up_count20 >= 6 and dn_count20 >= 6,
                'actual': f"up:{up_count20}, dn:{dn_count20}",
                'threshold': 'up>=6, dn>=6',
                'formula': 'up_count20, dn_count20'
            }
            
            passed_count = sum(1 for x in conds.values() if x['passed'])
            score = int((passed_count / len(conds)) * 100)
        else:
            score = 0
            
        conds['data_quality'] = data_quality
        return {
            'score': score,
            'conditions': conds
        }
