from .base import BaseScanner

class RangeScanner(BaseScanner):
    name = "RANGE"
    version = "v1.0"
    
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
            
        if close <= 0:
            return {'score': 0, 'conditions': {}}
            
        conds = {
            'atr_stable': atr10 <= atr30 * 1.1, # Not expanding wildly
            'normalized_slope_flat': abs(slope10 / close) < 0.0005,
            'range_narrow': (hh20 - ll20) / close < 0.02, # Range within 2% of price
            'bounds_balanced': abs(up_count20 - dn_count20) <= 2
        }
        
        score = int((sum(conds.values()) / 4.0) * 100)
        
        return {
            'score': score,
            'conditions': conds
        }
