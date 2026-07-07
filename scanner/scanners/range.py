from .base import BaseScanner

class RangeScanner(BaseScanner):
    name = "RANGE"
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
                
        atr10 = _get_float('atr10')
        atr30 = _get_float('atr30')
        slope10 = _get_float('slope10')
        close = _get_float('close')
        hh20 = _get_float('hh20')
        ll20 = _get_float('ll20')
        up_count20 = _get_int('up_count20')
        dn_count20 = _get_int('dn_count20')
        
        # Check data validity
        missing_fields = []
        for k, v in [
            ('atr10', atr10), ('atr30', atr30), ('slope10', slope10), ('close', close),
            ('hh20', hh20), ('ll20', ll20), ('up_count20', up_count20), ('dn_count20', dn_count20)
        ]:
            if v is None:
                missing_fields.append(k)
                
        data_quality = {
            'valid': len(missing_fields) == 0,
            'missing_fields': missing_fields,
            'warmup_ok': len(missing_fields) == 0
        }
        
        invalid_values = any(
            v is not None and v <= 0 
            for v in [atr10, atr30, close]
        )
        if invalid_values:
            data_quality['valid'] = False
            data_quality['reason'] = 'zero_or_negative_critical_values'

        conds = {}
        
        if data_quality['valid']:
            # 1. ATR Stable (not expanding wildly)
            atr_ratio = atr10 / atr30
            conds['atr_stable'] = {
                'passed': atr_ratio <= 1.1,
                'actual': round(atr_ratio, 4),
                'threshold': '<=1.1',
                'formula': 'atr10 / atr30'
            }
            
            # 2. Normalized Slope
            norm_slope = abs(slope10 / close)
            conds['normalized_slope_flat'] = {
                'passed': norm_slope < 0.0005,
                'actual': round(norm_slope, 6),
                'threshold': '<0.0005',
                'formula': 'abs(slope10 / close)'
            }
            
            # 3. Range Narrow
            range_pct = (hh20 - ll20) / close
            conds['range_narrow'] = {
                'passed': range_pct < 0.02,
                'actual': round(range_pct, 4),
                'threshold': '<0.02',
                'formula': '(hh20 - ll20) / close'
            }
            
            # 4. Bounds Balanced
            bounds_diff = abs(up_count20 - dn_count20)
            conds['bounds_balanced'] = {
                'passed': bounds_diff <= 2,
                'actual': bounds_diff,
                'threshold': '<=2',
                'formula': 'abs(up_count20 - dn_count20)'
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
