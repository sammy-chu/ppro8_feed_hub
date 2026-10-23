"""Read-only SQLite archive -> lightweight HTML player JSON. Range is [start,end)."""
import argparse
from collections import Counter
from datetime import datetime
import json
import math
from pathlib import Path
import sqlite3


def timestamp(value):
    dt = datetime.fromisoformat(value)
    if dt.tzinfo is None:
        raise ValueError('时间必须带时区，例如 2026-10-23T08:00:00+08:00')
    return int(dt.timestamp() * 1_000_000_000)


def export(database, symbol, start, end, output):
    if end <= start:
        raise ValueError('end 必须晚于 start')
    counts = Counter()
    events, trades = [], []
    with sqlite3.connect(Path(database).resolve().as_uri() + '?mode=ro', uri=True) as db:
        db.execute('PRAGMA query_only=ON')
        db.execute('BEGIN')
        metadata = {k: json.loads(v) for k, v in db.execute('SELECT key,value FROM metadata')}
        rows = db.execute('''SELECT seq,feed,received_ns,fields_json FROM events
            WHERE symbol=? AND received_ns>=? AND received_ns<? AND feed IN ('l2','tos')
            ORDER BY received_ns,seq''', (symbol, start, end))
        for seq, feed, ns, raw in rows:
            counts[feed + '_input'] += 1
            f = json.loads(raw)
            base = dict(event_seq=seq, received_ns=str(ns), recv=f'{ns//10**9}.{ns%10**9:09d}',
                        recv_ts_ms=ns//10**6, symbol=symbol)
            try:
                price = float(f['Price'])
                size = float(f['Volume' if feed == 'l2' else 'Size'])
                if not math.isfinite(price) or not math.isfinite(size) or price <= 0 or size < 0:
                    raise ValueError('invalid price/size')
                if feed == 'l2':
                    if f['Side'] not in ('A', 'B'):
                        raise ValueError('invalid side')
                    events.append(dict(base, side=f['Side'], price=price, volume=size,
                                       mmid=f.get('Mmid', ''), seq=seq,
                                       source_sequence=f.get('SequenceNumber')))
                elif f.get('Type') == '0':
                    trades.append(dict(base, ts_ms=ns//10**6, price=price, size=size,
                                       mmid=f.get('Mmid', ''), market_time=f.get('MarketTime'),
                                       condition=f.get('Condition'), type=f['Type']))
                else:
                    counts['tos_excluded_type_' + str(f.get('Type'))] += 1
            except (KeyError, ValueError, TypeError):
                counts[feed + '_invalid'] += 1
        coverage = [dict(zip(('day','symbol','feed','count','first_ns','last_ns'), r))
                    for r in db.execute('SELECT * FROM coverage WHERE symbol=?', (symbol,))]
    if not events:
        raise ValueError('指定范围内没有有效 L2 数据')
    report = dict(symbol=symbol, start_ns=str(start), end_ns=str(end), counts=dict(counts),
                  initial_book_complete=False, coverage=coverage, source_metadata=metadata,
                  warnings=['从空盘口应用区间内增量，初始盘口不完整；不回填区间前盘口。',
                            '仅 Type=0 成交计入；注册快照及未知类型排除，不按价格数量去重真实成交。',
                            'coverage 与源元数据用于检查录制状态；消息静默和全局 seq 跳号不能证明单股缺口。',
                            '页面按毫秒合并显示，文件以 received_ns、event_seq 保留原始顺序。'])
    folder = Path(output)
    folder.mkdir(parents=True, exist_ok=True)
    for name, payload in [('book.json', dict(symbol=symbol, partial=True, events=events)),
                          ('trades.json', dict(symbol=symbol, trades=trades)),
                          ('report.json', report)]:
        (folder/name).write_text(json.dumps(payload, ensure_ascii=False, separators=(',', ':')), encoding='utf-8')
    return report


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--db', required=True)
    p.add_argument('--symbol', required=True)
    p.add_argument('--start', required=True)
    p.add_argument('--end', required=True)
    p.add_argument('--output', required=True)
    a = p.parse_args()
    report = export(a.db, a.symbol.upper(), timestamp(a.start), timestamp(a.end), a.output)
    print(json.dumps(report['counts']))

if __name__ == '__main__':
    main()
