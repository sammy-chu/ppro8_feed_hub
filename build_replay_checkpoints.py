"""生成盘口检查点侧车文件（离线，在查询副本上运行）。

按股票顺序读取 L2，每隔固定时间保存一次盘口状态，供回放服务加速
初始盘口重建，避免反复读取、转换几十万条历史增量。
"""
import argparse
import json
import sqlite3
from pathlib import Path

from replay_data import apply_l2_to_book, CHECKPOINT_VERSION

CHECKPOINT_INTERVAL_NS = 60 * 1_000_000_000


def _read_metadata(db, key):
    row = db.execute("SELECT value FROM metadata WHERE key=?", (key,)).fetchone()
    return json.loads(row[0]) if row else None


def build_checkpoints(db_path, out_dir, symbol=None, interval_ns=CHECKPOINT_INTERVAL_NS):
    db_path = Path(db_path)
    out_dir = Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    db = sqlite3.connect(db_path.resolve().as_uri() + '?mode=ro', uri=True)
    try:
        hello = _read_metadata(db, 'hello')
        archive_id = hello.get('session_id') if isinstance(hello, dict) else hello
        archive_id = archive_id or db_path.stem
        copy_created_at = _read_metadata(db, 'copy_created_at')

        if symbol:
            symbols = [symbol]
        else:
            symbols = [r[0] for r in db.execute(
                "SELECT DISTINCT symbol FROM coverage WHERE feed='l2' ORDER BY symbol")]

        for sym in symbols:
            _build_symbol(db, archive_id, copy_created_at, sym, out_dir, interval_ns)
    finally:
        db.close()


def _build_symbol(db, archive_id, copy_created_at, symbol, out_dir, interval_ns):
    book = {}
    checkpoints = []
    next_cp_ns = None

    rows = db.execute(
        '''SELECT received_ns, seq, fields_json FROM events
           WHERE symbol=? AND feed='l2'
           ORDER BY received_ns, seq''',
        (symbol,))

    for received_ns, seq, fields_json in rows:
        apply_l2_to_book(book, fields_json)
        if next_cp_ns is None:
            next_cp_ns = received_ns + interval_ns
        if received_ns >= next_cp_ns:
            checkpoints.append({
                'last_received_ns': str(received_ns),
                'last_seq': str(seq),
                'book': [
                    {'side': side, 'price': price, 'volume': volume, 'mmid': mmid}
                    for (side, price, mmid), volume in sorted(book.items())
                ],
            })
            next_cp_ns = received_ns + interval_ns

    if not checkpoints:
        return None

    data = {
        'checkpoint_version': CHECKPOINT_VERSION,
        'archive_id': archive_id,
        'copy_created_at': copy_created_at,
        'symbol': symbol,
        'interval_ns': interval_ns,
        'checkpoints': checkpoints,
    }
    out_path = out_dir / f'{symbol}.json'
    out_path.write_text(json.dumps(data, ensure_ascii=False), encoding='utf-8')
    return out_path


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--db', required=True)
    p.add_argument('--out', required=True)
    p.add_argument('--symbol', default=None)
    p.add_argument('--interval', type=int, default=60)
    args = p.parse_args()
    build_checkpoints(args.db, args.out, args.symbol, args.interval * 1_000_000_000)
    print(json.dumps({'checkpoints_dir': args.out}))


if __name__ == '__main__':
    main()
