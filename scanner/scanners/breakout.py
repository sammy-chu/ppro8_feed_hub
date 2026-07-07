from .base import BaseScanner

class BreakoutScanner(BaseScanner):
    name = "BREAKOUT"
    version = "v1.1"
    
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
            
        if close <= 0 or atr30 <= 0 or ma_hv15 <= 0 or vol60 <= 0:
            return {'score': 0, 'conditions': {}}
            
        conds = {}
        
        # 1. ATR Compression
        atr_ratio = atr10 / atr30
        conds['atr_compression'] = {
            'passed': atr_ratio < 1.0,
            'actual': round(atr_ratio, 4),
            'threshold': '<1.0',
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
        
        # 3. HV Compression
        hv_ratio = hv10 / ma_hv15
        conds['hv_compression'] = {
            'passed': hv_ratio < 1.0,
            'actual': round(hv_ratio, 4),
            'threshold': '<1.0',
            'formula': 'hv10 / ma_hv15'
        }
        
        # 4. Volume Compression
        vol_ratio = vol10 / vol60
        conds['volume_compression'] = {
            'passed': vol_ratio < 1.0,
            'actual': round(vol_ratio, 4),
            'threshold': '<1.0',
            'formula': 'vol10 / vol60'
        }
        
        passed_count = sum(1 for x in conds.values() if x['passed'])
        score = int((passed_count / len(conds)) * 100)
        
        return {
            'score': score,
            'conditions': conds
        }
