from collections import defaultdict
import random
import statistics


def summarize(rows, bootstrap_iterations=1000):
    values=[r['signed_return_bps'] for r in rows if r.get('signed_return_bps') is not None]
    if not values:
        return dict(n=0,mean=None,median=None,positive_rate=None,ci95=None,days=0)
    days=defaultdict(list)
    for row in rows:
        if row.get('signed_return_bps') is not None:
            days[str(row['trading_date'])].append(row['signed_return_bps'])
    clusters=[(sum(v),len(v)) for v in days.values()]
    interval=None
    if len(clusters)>=5:
        rng=random.Random(42)
        estimates=[]
        for _ in range(bootstrap_iterations):
            selected=rng.choices(clusters,k=len(clusters))
            estimates.append(sum(x[0] for x in selected)/sum(x[1] for x in selected))
        estimates.sort()
        interval=[estimates[int(.025*len(estimates))],estimates[min(len(estimates)-1,int(.975*len(estimates)))]]
    mfe=[r['mfe_bps'] for r in rows if r.get('mfe_bps') is not None]
    mae=[r['mae_bps'] for r in rows if r.get('mae_bps') is not None]
    return dict(n=len(values),mean=statistics.mean(values),median=statistics.median(values),
        positive_rate=sum(v>0 for v in values)/len(values),ci95=interval,days=len(days),
        mean_mfe=statistics.mean(mfe) if mfe else None,mean_mae=statistics.mean(mae) if mae else None,
        costs={str(cost):statistics.mean(values)-cost for cost in (0,5,10,20)},
        ci_method='trading-date cluster bootstrap; >=5 dates required',
        zeros=sum(v==0 for v in values))
