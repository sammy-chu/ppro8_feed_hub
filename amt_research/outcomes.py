"""Observation-time trade-price paths, never synthetic execution fills."""
import math


def coverage(state, start, end):
    left=max(start,state['coverage_start'] if state.get('coverage_start') is not None else end)
    right=min(end,state['covered_through'] if state.get('covered_through') is not None else start)
    if right<=left:
        return 0.
    intervals=[(max(left,a),min(right,b)) for a,b in state.get('gaps',[]) if b>left and a<right]
    if state.get('missing_since') is not None:
        intervals.append((max(left,state['missing_since']),right))
    merged=[]
    for a,b in sorted(intervals):
        if b<=a:
            continue
        if merged and a<=merged[-1][1]:
            merged[-1]=(merged[-1][0],max(b,merged[-1][1]))
        else:
            merged.append((a,b))
    return max(0.,min(1.,(right-left-sum(b-a for a,b in merged))/(end-start)))


def calculate(sample, points, state, horizon, now, max_staleness=30., barrier_bps=25.):
    start=sample['available_at']
    end=start+horizon
    result=dict(outcome_status='PENDING',coverage_ratio=None,details={})
    if now<end:
        return result
    result['coverage_ratio']=coverage(state,start,end)
    result['details']['outcome_version']='m4.1.1'
    quality=sample['data_quality']
    if not quality.get('ready'):
        result['outcome_status']='INVALID'
        result['details']['reason']='event_data_quality_not_ready'
        return result
    valid=sorted((p for p in points if start<=p['r']<=end and p['e']>=start and p['e']<=p['r']+5 and p['r']-p['e']<=max_staleness
                  and math.isfinite(p['p']) and p['p']>0),key=lambda p:(p['r'],tuple(map(int,p['id'].split(':')[-1].split('-')))))
    if not valid:
        result.update(outcome_status='PARTIAL',details=dict(reason='no_fresh_post_availability_trades'))
        return result
    entry,last=valid[0],valid[-1]
    complete=result['coverage_ratio']>=1-1e-8 and entry['r']-start<=max_staleness and end-last['r']<=max_staleness
    result['outcome_status']='COMPLETE' if complete else 'PARTIAL'
    p0=entry['p']
    raw=(last['p']/p0-1)*10000
    d=sample['direction']
    moves=[d*(p['p']/p0-1)*10000 for p in valid]
    best=max(range(len(moves)),key=moves.__getitem__)
    worst=min(range(len(moves)),key=moves.__getitem__)
    context=sample.get('frozen_context',{})
    box=context.get('reference_range') or {}
    lo,hi=box.get('low'),box.get('high')
    val,vah=sample.get('reference_val'),sample.get('reference_vah')
    poc=sample.get('reference_poc')
    def reach(target):
        if target is None:
            return None
        return any(p['p']<=target if p0>=target else p['p']>=target for p in valid)
    inside=[p for p in valid if val is not None and vah is not None and val<=p['p']<=vah]
    inside_range=[p for p in valid if lo is not None and hi is not None and lo<=p['p']<=hi]
    break_sign=1 if sample['event_type'].endswith('_up') else -1 if sample['event_type'].endswith('_down') else d
    boundary=hi if break_sign==1 else lo
    opposite=val if break_sign==1 else vah
    target=next((p for p,v in zip(valid,moves) if v>=barrier_bps),None) if d else None
    risk=next((p for p,v in zip(valid,moves) if v<=-barrier_bps),None) if d else None
    first='target' if target and (not risk or valid.index(target)<valid.index(risk)) else 'risk' if risk else 'neither' if d else None
    result.update(start_price=p0,end_price=last['p'],forward_return_bps=raw,signed_return_bps=raw*d if d else None,
        mfe_bps=max(0.,moves[best]) if d else None,mae_bps=max(0.,-moves[worst]) if d else None,
        time_to_mfe_seconds=valid[best]['r']-entry['r'] if d else None,
        time_to_mae_seconds=valid[worst]['r']-entry['r'] if d else None,
        hit_reference_poc=reach(poc),hit_opposite_va=reach(opposite),
        return_to_value=bool(inside) if val is not None and vah is not None else None,
        time_to_return_seconds=inside[0]['r']-start if inside else None,
        breakout_extension_bps=max(0.,max(break_sign*(p['p']-boundary)/p0*10000 for p in valid)) if boundary is not None else None,
        details=dict(outcome_version='m4.1.1',entry_at=entry['r'],entry_delay_seconds=entry['r']-start,end_at=last['r'],end_staleness_seconds=end-last['r'],
                     points=len(valid),first_passage=first,barrier_bps=barrier_bps,
                     target_at=target['r'] if target else None,risk_at=risk['r'] if risk else None,
                     outside_auction_trade_fraction=1-len(inside_range)/len(valid) if lo is not None and hi is not None else None,
                     return_to_auction_range=bool(inside_range) if lo is not None and hi is not None else None,
                     time_to_return_to_auction_range=inside_range[0]['r']-start if inside_range else None,
                     time_outside_value=None,time_outside_reason='trade_records_do_not_measure_continuous_dwell',
                     reference_kind='volume_profile_for_value_targets;auction_range_for_extension',session_calendar_verified=False,
                     execution_price='first_fresh_observed_trade_not_a_guaranteed_fill'))
    return result
