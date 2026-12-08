"""Replay completed 5m OHLC CSV into causal AMT states and event JSONL."""
import argparse
import csv
from datetime import datetime
import json
import math
from pathlib import Path
from amt_market_state import AuctionMachine, Parameters


def replay(source, destination, parameters=None):
    machine=AuctionMachine(parameters=parameters)
    count=events_count=0
    previous=None
    if Path(source).resolve()==Path(destination).resolve():
        raise ValueError('input and output paths must differ')
    with open(source,encoding='utf-8-sig',newline='') as src, open(destination,'w',encoding='utf-8') as dst:
        for row in csv.DictReader(src):
            try:
                end=float(row['end'])
            except ValueError:
                dt=datetime.fromisoformat(row['end'])
                if dt.tzinfo is None:
                    raise ValueError('ISO end must include a UTC offset')
                end=dt.timestamp()
            if not math.isfinite(end) or end%300 or previous is not None and end<=previous:
                raise ValueError('end must be unique, ascending, and on a 5m boundary')
            b=dict(end=int(end), **{k:float(row[k]) for k in ('open','high','low','close')})
            if not all(math.isfinite(b[k]) and b[k]>0 for k in ('open','high','low','close')) or not b['low']<=min(b['open'],b['close'])<=max(b['open'],b['close'])<=b['high']:
                raise ValueError('invalid OHLC')
            events=machine.on_bar(b)
            dst.write(json.dumps(dict(bar=b,state=machine.snapshot(),events=events),ensure_ascii=False)+'\n')
            previous=end
            count+=1
            events_count+=len(events)
    return dict(bars=count,events=events_count)


if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--input',required=True,help='CSV columns: end,open,high,low,close; one symbol')
    p.add_argument('--output',required=True)
    p.add_argument('--config')
    args=p.parse_args()
    params=Parameters(**json.loads(Path(args.config).read_text(encoding='utf-8-sig'))) if args.config else Parameters()
    print(json.dumps(replay(args.input,args.output,params)))
