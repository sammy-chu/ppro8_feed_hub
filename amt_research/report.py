from collections import Counter,defaultdict
from datetime import datetime,timezone
from .statistics import summarize

MODELS={'R01':('acceptance_up','acceptance_down'),'R02':('failed_breakout_up','failed_breakout_down'),
        'R03':('rejection_up','rejection_down'),'R04':('poc_migration',)}


def report(db,prefix,model='R01',cohort='all'):
    from psycopg2.extras import RealDictCursor
    types=MODELS.get(model,MODELS['R01'])
    with db.cursor(cursor_factory=RealDictCursor) as c:
        c.execute('''SELECT s.sample_id,s.symbol,s.event_type,s.direction,s.session_type,s.trading_date,s.parent_event_id,
            s.event_price,s.feature_snapshot,s.frozen_context,o.* FROM amt_event_samples s
            JOIN amt_event_outcomes o USING(sample_id) WHERE s.event_type=ANY(%s)
            AND left(s.feed_name,length(%s))=%s''',(list(types),prefix+':',prefix+':'))
        rows=[dict(r) for r in c.fetchall()]
        c.execute('''SELECT count(*) AS n FROM amt_event_samples WHERE left(feed_name,length(%s))=%s''',(prefix+':',prefix+':'))
        total=c.fetchone()['n']
        c.execute('SELECT status,count(*) AS n FROM amt_research_collected GROUP BY status')
        collection={r['status']:r['n'] for r in c.fetchall()}
        c.execute('''SELECT cs.event_sample_id,o.horizon_seconds,o.forward_return_bps FROM amt_control_samples cs
            JOIN amt_event_outcomes o ON o.sample_id=cs.control_sample_id WHERE o.outcome_status='COMPLETE' ''')
        controls={(r['event_sample_id'],r['horizon_seconds']):r['forward_return_bps'] for r in c.fetchall()}
    dates=sorted({str(r['trading_date']) for r in rows})
    split=max(1,int(len(dates)*.75)) if len(dates)>=4 else None
    train=set(dates[:split]) if split else set(dates)
    test=set(dates[split:]) if split else set()
    if cohort=='oos':
        rows=[r for r in rows if str(r['trading_date']) in test]
    elif cohort=='train':
        rows=[r for r in rows if str(r['trading_date']) in train]
    result=dict(model=model,cohort=cohort,total_samples=total,collection=collection,
        event_samples=len({r['sample_id'] for r in rows}),status_counts=dict(Counter(r['outcome_status'] for r in rows)),
        auction_families=len({r['parent_event_id'] or str(r['sample_id']) for r in rows}),
        generated_at=datetime.now(timezone.utc).isoformat(),date_count=len(dates),
        oos_dates=sorted(test),train_dates=sorted(train),horizons=[],groups={},
        limitations=['只统计 COMPLETE；收益基于观察到的成交价，不是保证可成交价。',
            'available_at 为研究采集器首次看到已提交事件的时间；信号或采集延迟超过60秒的样本无效。',
            '对照仅实现同股票、同时段的先前非事件网格样本匹配；不是随机试验。',
            '未实现普通突破、放量突破和同期市场/行业基准；尚不能归因于AMT的增量预测能力。',
            'Session Close、交易日历、停牌识别、新平衡/价值迁移结果标签及完整特征消融尚未实现。',
            '不足5个日期不输出置信区间；多组检验未做显著性校正，不宣称统计优势。'])
    complete=[r for r in rows if r['outcome_status']=='COMPLETE']
    for horizon in sorted({r['horizon_seconds'] for r in rows}):
        selected=[r for r in complete if r['horizon_seconds']==horizon]
        stats=summarize(selected)
        paired=[]
        for r in selected:
            control=controls.get((r['sample_id'],horizon))
            if control is not None and r['signed_return_bps'] is not None:
                paired.append(dict(r,signed_return_bps=r['signed_return_bps']-r['direction']*control))
        stats.update(horizon_seconds=horizon,matched_difference=summarize(paired))
        for field in ('hit_reference_poc','hit_opposite_va','return_to_value'):
            known=[r[field] for r in selected if r[field] is not None]
            stats[field]=sum(known)/len(known) if known else None
            stats[field+'_n']=len(known)
        result['horizons'].append(stats)
    selected=[r for r in complete if r['horizon_seconds']==1800]
    for dimension in ('symbol','trading_date','session_type','event_type','outside_volume','migration_source','price_bucket'):
        groups=defaultdict(list)
        for r in selected:
            if dimension=='outside_volume':
                ratio=r['feature_snapshot'].get('research_auction',{}).get('outside_volume_fraction')
                key='unknown' if ratio is None else f'{min(4,int(ratio*5))*20}–{min(4,int(ratio*5))*20+20}%'
            elif dimension=='migration_source':
                key=r['frozen_context'].get('migration_source') or 'unknown'
            elif dimension=='price_bucket':
                p=r['event_price']; key='<1' if p<1 else '1–5' if p<5 else '5–20' if p<20 else '20–100' if p<100 else '>=100'
            else:
                key=str(r[dimension])
            groups[key].append(r)
        result['groups'][dimension]=[dict(key=key,**summarize(group,300)) for key,group in sorted(groups.items())]
    values=[r['signed_return_bps'] for r in selected if r['signed_return_bps'] is not None]
    edges=[-100,-50,-20,0,20,50,100]
    bins=[0]*8
    for v in values:
        bins[sum(v>=edge for edge in edges)]+=1
    result['distribution_30m']=dict(edges_bps=edges,counts=bins)
    return result
