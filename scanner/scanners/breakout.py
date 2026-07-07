from .base import BaseScanner

class BreakoutScanner(BaseScanner):
    name = "BREAKOUT"
    version = "v1.0"
    
    def evaluate(self, ind: dict) -> dict:
        try:
            # required fields
            atr10 = float(ind['atr10']) if ind.get('atr10') not in (None, 'None') else None
            atr30 = float(ind['atr30']) if ind.get('atr30') not in (None, 'None') else None
            slope10 = float(ind['slope10']) if ind.get('slope10') not in (None, 'None') else None
            close = float(ind['close']) if ind.get('close') not in (None, 'None') else None
            hv10 = float(ind['hv10']) if ind.get('hv10') not in (None, 'None') else None
            ma_hv15 = float(ind['ma_hv15']) if ind.get('ma_hv15') not in (None, 'None') else None
            vol10 = float(ind['vol10']) if ind.get('vol10') not in (None, 'None') else None
            vol60 = float(ind['vol60']) if ind.get('vol60') not in (None, 'None') else None
        except (ValueError, TypeError):
            return {'score': 0, 'conditions': {}}
            
        if any(x is None for x in [atr10, atr30, slope10, close, hv10, ma_hv15, vol10, vol60]):
            return {'score': 0, 'conditions': {}}
            
        if close <= 0:
            return {'score': 0, 'conditions': {}}
            
        conds = {
            'atr_compression': atr10 < atr30,
            'normalized_slope_flat': abs(slope10 / close) < 0.0005,
            'hv_compression': hv10 < ma_hv15,
            'volume_compression': vol10 < vol60
        }
        
        score = int((sum(conds.values()) / 4.0) * 100)
        
        return {
            'score': score,
            'conditions': conds
        }
