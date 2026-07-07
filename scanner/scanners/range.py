from .base import BaseScanner

class RangeScanner(BaseScanner):
    name = "RANGE"
    version = "v1.4"
    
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
                
        # Required core fields
        atr10 = _get_float('atr10')
        atr30 = _get_float('atr30')
        slope10 = _get_float('slope10')
        close = _get_float('close')
        hh20 = _get_float('hh20')
        ll20 = _get_float('ll20')
        
        # Optional structural fields
        up_count20 = _get_int('up_count20')
        dn_count20 = _get_int('dn_count20')
        
        # Check data validity
        required_missing = []
        for k, v in [
            ('atr10', atr10), ('atr30', atr30), ('slope10', slope10), ('close', close),
            ('hh20', hh20), ('ll20', ll20)
        ]:
            if v is None:
                required_missing.append(k)
                
        optional_missing = []
        for k, v in [
            ('up_count20', up_count20), ('dn_count20', dn_count20)
        ]:
            if v is None:
                optional_missing.append(k)
                
        data_quality = {
            'valid': len(required_missing) == 0,
            'required_missing': required_missing,
            'optional_missing': optional_missing,
            'warmup_ok': len(required_missing) == 0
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
            # 1. ATR Stable (Weight: 25)
            atr_ratio = atr10 / atr30
            conds['atr_stable'] = {
                'passed': atr_ratio <= 1.1,
                'actual': round(atr_ratio, 4),
                'threshold': '<=1.1',
                'formula': 'atr10 / atr30',
                'weight': 25
            }
            
            # 2. Normalized Slope (Weight: 25)
            norm_slope = abs(slope10 / close)
            conds['normalized_slope_flat'] = {
                'passed': norm_slope < 0.0005,
                'actual': round(norm_slope, 6),
                'threshold': '<0.0005',
                'formula': 'abs(slope10 / close)',
                'weight': 25
            }
            
            # 3. Range Narrow (Weight: 25)
            range_pct = (hh20 - ll20) / close
            conds['range_narrow'] = {
                'passed': range_pct < 0.02,
                'actual': round(range_pct, 4),
                'threshold': '<0.02',
                'formula': '(hh20 - ll20) / close',
                'weight': 25
            }
            
            # 4. Bounds Balanced (Weight: 25)
            if up_count20 is not None and dn_count20 is not None:
                bounds_diff = abs(up_count20 - dn_count20)
                conds['bounds_balanced'] = {
                    'passed': bounds_diff <= 2,
                    'actual': bounds_diff,
                    'threshold': '<=2',
                    'formula': 'abs(up_count20 - dn_count20)',
                    'weight': 25
                }
            
            base_score = sum(x['weight'] for x in conds.values() if x['passed'])
            score = int(min(base_score, 100))
        else:
            score = 0
        
        conds['data_quality'] = data_quality
        return {
            'score': score,
            'conditions': conds
        }
