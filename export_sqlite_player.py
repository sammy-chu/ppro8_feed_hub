"""Read-only SQLite archive -> lightweight HTML player JSON. Range is [start,end)."""
import argparse
from datetime import datetime
import json
from pathlib import Path
import sqlite3

from replay_data import query_replay


def timestamp(value):
    dt = datetime.fromisoformat(value)
    if dt.tzinfo is None:
        raise ValueError('时间必须带时区，例如 2026-10-23T08:00:00+08:00')
    return int(dt.timestamp() * 1_000_000_000)


def _legacy_event(payload):
    """把共享格式适配回旧 HTML 播放器所需的字段（补 recv、整数 seq）。"""
    out = dict(payload)
    ns = int(out['received_ns'])
    out['recv'] = f'{ns//10**9}.{ns%10**9:09d}'
    out['event_seq'] = int(out['event_seq'])
    out['seq'] = out['event_seq']
    return out


def _legacy_trade(payload):
    out = dict(payload)
    ns = int(out['received_ns'])
    out['recv'] = f'{ns//10**9}.{ns%10**9:09d}'
    out['event_seq'] = int(out['event_seq'])
    return out


def export(database, symbol, start, end, output):
    if end <= start:
        raise ValueError('end 必须晚于 start')
    with sqlite3.connect(Path(database).resolve().as_uri() + '?mode=ro', uri=True) as db:
        db.execute('PRAGMA query_only=ON')
        db.execute('BEGIN')
        metadata = {k: json.loads(v) for k, v in db.execute('SELECT key,value FROM metadata')}
        result = query_replay(db, symbol, start, end)
        coverage = [dict(zip(('day', 'symbol', 'feed', 'count', 'first_ns', 'last_ns'), r))
                    for r in db.execute('SELECT * FROM coverage WHERE symbol=?', (symbol,))]
    events = [_legacy_event(e) for e in result['events']]
    trades = [_legacy_trade(t) for t in result['trades']]
    if not events:
        raise ValueError('指定范围内没有有效 L2 数据')
    report = dict(symbol=symbol, start_ns=str(start), end_ns=str(end), counts=result['counts'],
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
