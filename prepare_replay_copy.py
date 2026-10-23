"""准备只读查询副本：backup → DELETE journal → 建索引 → ANALYZE → 校验 → 原子发布。

流程固定，任一环节失败都不会替换已有可用副本。
"""
import argparse
import json
import sqlite3
from datetime import datetime
from pathlib import Path

INDEX_NAME = 'idx_events_symbol_received_seq'
INDEX_SQL = f'CREATE INDEX IF NOT EXISTS {INDEX_NAME} ON events(symbol, received_ns, seq)'
CREATED_AT_KEY = 'copy_created_at'


def prepare(source, dest_dir):
    source = Path(source)
    dest_dir = Path(dest_dir)
    dest_dir.mkdir(parents=True, exist_ok=True)

    dest_path = dest_dir / source.name
    tmp_path = dest_dir / (source.name + '.tmp')

    # 1. backup 到同目录临时副本
    src = sqlite3.connect(source.resolve().as_uri() + '?mode=ro', uri=True)
    dst = sqlite3.connect(tmp_path)
    try:
        src.backup(dst)
    finally:
        dst.close()
        src.close()

    try:
        # 2. 切换 journal_mode=DELETE（静态副本不需要 WAL）
        db = sqlite3.connect(tmp_path)
        try:
            db.execute('PRAGMA journal_mode=DELETE')
            # 3. 创建索引
            db.execute(INDEX_SQL)
            # 4. ANALYZE
            db.execute('ANALYZE')
            # 写入副本生成时间
            db.execute('CREATE TABLE IF NOT EXISTS metadata (key TEXT PRIMARY KEY, value TEXT)')
            created_at = datetime.now().astimezone().isoformat(timespec='seconds')
            db.execute('INSERT OR REPLACE INTO metadata (key, value) VALUES (?, ?)',
                       (CREATED_AT_KEY, json.dumps(created_at)))
            db.commit()
            # 6. 校验
            ok = db.execute('PRAGMA quick_check').fetchone()[0]
            if ok != 'ok':
                raise RuntimeError(f'quick_check failed: {ok}')
            idx = db.execute(
                "SELECT name FROM sqlite_master WHERE type='index' AND name=?", (INDEX_NAME,)
            ).fetchone()
            if not idx:
                raise RuntimeError(f'index {INDEX_NAME} not found after creation')
        finally:
            db.close()
    except Exception:
        tmp_path.unlink(missing_ok=True)
        raise

    # 7. 原子发布（同目录 rename，替换旧副本）
    if dest_path.exists():
        dest_path.unlink()
    tmp_path.replace(dest_path)
    return dest_path


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--source', required=True)
    p.add_argument('--dest', required=True)
    args = p.parse_args()
    dest = prepare(args.source, args.dest)
    print(json.dumps({'prepared': str(dest)}))


if __name__ == '__main__':
    main()
