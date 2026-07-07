from .base import BaseScanner

class RangeScanner(BaseScanner):
    name = "RANGE"
    version = "v1.1"
    
    def evaluate(self, ind: dict) -> dict:
        try:
            atr10 = float(ind['atr10']) if ind.get('atr10') not in (None, 'None') else None
            atr30 = float(ind['atr30']) if ind.get('atr30') not in (None, 'None') else None
            slope10 = float(ind['slope10']) if ind.get('slope10') not in (None, 'None') else None
            close = float(ind['close']) if ind.get('close') not in (None, 'None') else None
            hh20 = float(ind['hh20']) if ind.get('hh20') not in (None, 'None') else None
            ll20 = float(ind['ll20']) if ind.get('ll20') not in (None, 'None') else None
            up_count20 = int(ind['up_count20']) if ind.get('up_count20') not in (None, 'None') else None
            dn_count20 = int(ind['dn_count20']) if ind.get('dn_count20') not in (None, 'None') else None
        except (ValueError, TypeError):
            return {'score': 0, 'conditions': {}}
            
        if any(x is None for x in [atr10, atr30, slope10, close, hh20, ll20, up_count20, dn_count20]):
            return {'score': 0, 'conditions': {}}
            
        if close <= 0 or atr30 <= 0:
            return {'score': 0, 'conditions': {}}
            
        conds = {}
        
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
        
        return {
            'score': score,
            'conditions': conds
        }
