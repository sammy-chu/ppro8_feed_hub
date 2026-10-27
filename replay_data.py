"""SQLite 归档的只读回放查询与转换（无文件副作用）。

本模块只把 events 表中的原始行转成内存对象，不写任何文件。
查询区间采用半开区间 [start_ns, end_ns)。
"""
from collections import Counter
from datetime import datetime, timedelta, timezone
import json
import math
from pathlib import Path
import sqlite3
import time

# 错误示例最多保留的条数，避免把巨量坏行全部塞进响应。
MAX_ERROR_EXAMPLES = 20


class ExcludedTos(Exception):
    """TOS 消息不是实时成交（Type != '0'），属于按类型排除而非数据损坏。"""

    def __init__(self, type_value):
        super().__init__(f'TOS type {type_value!r} excluded from replay')
        self.type_value = type_value


class ReplayLimitError(Exception):
    """查询超出事件上限或超时；调用方应提示缩小范围，而非静默截断。"""


def parse_time(value):
    """解析带时区的 ISO 时间，返回纳秒整数（整数 timedelta，避免浮点误差）。"""
    dt = datetime.fromisoformat(value)
    if dt.tzinfo is None:
        raise ValueError('时间必须带时区，例如 2026-10-23T08:00:00+08:00')
    epoch = datetime(1970, 1, 1, tzinfo=timezone.utc)
    return (dt - epoch) // timedelta(microseconds=1) * 1000


def convert_event(symbol, seq, feed, received_ns, fields_json):
    """把一行原始 events 记录转换成 ('l1'|'l2'|'tos', payload)。

    身份字段统一用字符串，避免 JavaScript 整数精度损失；source_sequence
    单独保留上游序号，与归档事件序号 event_seq 分开。

    非实时 TOS 抛 ExcludedTos；坏 JSON、非有限/非法数字、缺字段、非法方向
    抛 ValueError/KeyError/TypeError。
    """
    base = {
        'received_ns': str(received_ns),
        'event_seq': str(seq),
        'recv_ts_ms': received_ns // 1_000_000,
        'symbol': symbol,
    }
    fields = json.loads(fields_json)
    if feed == 'l1':
        quote = {}
        for name, aliases in {
            'bid': ('BidPrice', 'Bid'), 'ask': ('AskPrice', 'Ask'),
            'bid_size': ('BidSize',), 'ask_size': ('AskSize',),
            'last': ('LastPrice', 'Last'), 'volume': ('Volume',),
        }.items():
            key = next((key for key in aliases if key in fields), None)
            if key is None:
                continue
            value = fields[key]
            if value is None or value == '':
                quote[name] = None
            else:
                value = float(value)
                if not math.isfinite(value) or value < 0:
                    raise ValueError('invalid L1 ' + name)
                quote[name] = value
        if not quote:
            raise ValueError('L1 has no quote fields')
        return 'l1', dict(base, **quote, fields=fields,
                          market_time=fields.get('MarketTime'), message=fields.get('Message', 'L1'))
    price = float(fields['Price'])
    size = float(fields['Volume'] if feed == 'l2' else fields['Size'])
    if not math.isfinite(price) or not math.isfinite(size) or price <= 0 or size < 0:
        raise ValueError('invalid price/size')
    if feed == 'l2':
        side = fields['Side']
        if side not in ('A', 'B'):
            raise ValueError(f'invalid side {side!r}')
        return 'l2', dict(
            base, side=side, price=price, volume=size,
            mmid=fields.get('Mmid', ''),
            source_sequence=fields.get('SequenceNumber'),
        )
    type_value = fields.get('Type')
    if type_value == '0':
        return 'tos', dict(
            base, ts_ms=received_ns // 1_000_000, price=price, size=size,
            mmid=fields.get('Mmid', ''), market_time=fields.get('MarketTime'),
            condition=fields.get('Condition'), type=type_value,
        )
    raise ExcludedTos(type_value)


def query_replay(connection, symbol, start_ns, end_ns, max_events=None, timeout_s=None):
    """查询 [start_ns, end_ns) 内的盘口与成交，返回内存对象。

    max_events 限制原始事件总数；timeout_s 设置查询超时。超限抛
    ReplayLimitError，绝不静默截断。

    返回 {'events': [...], 'trades': [...], 'counts': {...},
          'error_examples': [...]}。
    """
    if end_ns <= start_ns:
        raise ValueError('end must be later than start')
    counts = Counter()
    events, trades, error_examples = [], [], []
    processed = 0
    handler_set = False
    if timeout_s is not None:
        deadline = time.monotonic() + timeout_s

        def _abort():
            return 1 if time.monotonic() > deadline else 0

        connection.set_progress_handler(_abort, 1000)
        handler_set = True
    try:
        rows = connection.execute(
            '''SELECT seq, feed, received_ns, fields_json FROM events
               WHERE symbol=? AND received_ns>=? AND received_ns<? AND feed IN ('l2','tos')
               ORDER BY received_ns, seq''',
            (symbol, start_ns, end_ns),
        )
        for seq, feed, received_ns, fields_json in rows:
            processed += 1
            if max_events is not None and processed > max_events:
                raise ReplayLimitError(f'播放区间事件数超过上限 {max_events}')
            counts[feed + '_input'] += 1
            try:
                kind, payload = convert_event(symbol, seq, feed, received_ns, fields_json)
            except ExcludedTos as exc:
                counts['tos_excluded_type_' + str(exc.type_value)] += 1
            except (KeyError, ValueError, TypeError) as exc:
                counts[feed + '_invalid'] += 1
                if len(error_examples) < MAX_ERROR_EXAMPLES:
                    error_examples.append({
                        'event_seq': str(seq),
                        'feed': feed,
                        'error': type(exc).__name__,
                        'reason': str(exc)[:200],
                    })
            else:
                if kind == 'l2':
                    events.append(payload)
                else:
                    trades.append(payload)
    except sqlite3.OperationalError as exc:
        if 'interrupted' in str(exc):
            raise ReplayLimitError('查询超时') from exc
        raise
    finally:
        if handler_set:
            connection.set_progress_handler(None, 0)
    return {
        'events': events,
        'trades': trades,
        'counts': dict(counts),
        'error_examples': error_examples,
    }


CHECKPOINT_VERSION = 1


def apply_l2_to_book(book, fields_json):
    """解析并应用一条 L2 增量到 book（dict，key=(side, price, mmid)）。返回 True 表示应用。"""
    try:
        fields = json.loads(fields_json)
        side = fields['Side']
        if side not in ('A', 'B'):
            return False
        price = float(fields['Price'])
        volume = float(fields['Volume'])
        if not math.isfinite(price) or not math.isfinite(volume) or price <= 0 or volume < 0:
            return False
        mmid = fields.get('Mmid', '')
    except (KeyError, ValueError, TypeError):
        return False
    key = (side, price, mmid)
    if volume == 0:
        book.pop(key, None)
    else:
        book[key] = volume
    return True


def _load_checkpoint(checkpoint_dir, archive_id, copy_created_at, symbol, start_ns):
    """读取 start_ns 之前最近的检查点，返回 {'book','last_received_ns','last_seq'} 或 None。"""
    path = Path(checkpoint_dir) / f'{symbol}.json'
    if not path.exists():
        return None
    try:
        data = json.loads(path.read_text(encoding='utf-8'))
    except (OSError, ValueError):
        return None
    try:
        if (not isinstance(data, dict) or
                data.get('checkpoint_version') != CHECKPOINT_VERSION or
                data.get('symbol') != symbol or
                not archive_id or not copy_created_at or
                data.get('archive_id') != archive_id or
                data.get('copy_created_at') != copy_created_at):
            return None
        best = None
        best_key = None
        for cp in data['checkpoints']:
            key = (int(cp['last_received_ns']), int(cp['last_seq']))
            if key[0] < start_ns and (best_key is None or key > best_key):
                best, best_key = cp, key
        if best is None:
            return None
        book = {}
        for q in best['book']:
            side, price, volume = q['side'], float(q['price']), float(q['volume'])
            mmid = q.get('mmid', '')
            if (side not in ('A', 'B') or not isinstance(mmid, str) or
                    not math.isfinite(price) or not math.isfinite(volume) or
                    price <= 0 or volume <= 0):
                return None
            book[(side, price, mmid)] = volume
        return {'book': book, 'last_received_ns': best_key[0], 'last_seq': best_key[1]}
    except (KeyError, TypeError, ValueError, OverflowError):
        return None


def build_initial_book(connection, symbol, start_ns, max_events=None, timeout_s=None,
                       checkpoint_dir=None, archive_id=None):
    """重建 start_ns 之前的盘口状态，返回 (initial_book, rebuild_count, used_checkpoint)。

    若提供 checkpoint_dir，优先读取 start_ns 之前最近的检查点，仅补放其后的增量。
    受 max_events/timeout_s 约束，超限抛 ReplayLimitError，不假装完整。
    """
    book = {}
    processed = 0
    used_checkpoint = False
    start_after = None

    if checkpoint_dir:
        copy_created_at = None
        try:
            row = connection.execute("SELECT value FROM metadata WHERE key='copy_created_at'").fetchone()
            if row:
                copy_created_at = json.loads(row[0])
        except Exception:
            copy_created_at = None
        cp = _load_checkpoint(checkpoint_dir, archive_id, copy_created_at, symbol, start_ns)
        if cp:
            book = cp['book']
            start_after = (cp['last_received_ns'], cp['last_seq'])
            used_checkpoint = True

    handler_set = False
    if timeout_s is not None:
        deadline = time.monotonic() + timeout_s

        def _abort():
            return 1 if time.monotonic() > deadline else 0

        connection.set_progress_handler(_abort, 1000)
        handler_set = True
    try:
        if start_after:
            last_ns, last_seq = start_after
            rows = connection.execute(
                '''SELECT received_ns, seq, fields_json FROM events
                   WHERE symbol=? AND received_ns<? AND feed='l2'
                     AND (received_ns > ? OR (received_ns = ? AND seq > ?))
                   ORDER BY received_ns, seq''',
                (symbol, start_ns, last_ns, last_ns, last_seq))
        else:
            rows = connection.execute(
                '''SELECT received_ns, seq, fields_json FROM events
                   WHERE symbol=? AND received_ns<? AND feed='l2'
                   ORDER BY received_ns, seq''',
                (symbol, start_ns))
        for received_ns, seq, fields_json in rows:
            processed += 1
            if max_events is not None and processed > max_events:
                raise ReplayLimitError(f'历史补放事件数超过上限 {max_events}')
            apply_l2_to_book(book, fields_json)
    except sqlite3.OperationalError as exc:
        if 'interrupted' in str(exc):
            raise ReplayLimitError('初始盘口重建超时') from exc
        raise
    finally:
        if handler_set:
            connection.set_progress_handler(None, 0)
    initial_book = [
        {'side': side, 'price': price, 'volume': volume, 'mmid': mmid}
        for (side, price, mmid), volume in sorted(book.items())
    ]
    return initial_book, processed, used_checkpoint


def _scan_archive(path):
    """读取单个库的 coverage 聚合，返回该会话的目录描述。"""
    db = sqlite3.connect(path.resolve().as_uri() + '?mode=ro', uri=True)
    try:
        rows = db.execute('''SELECT day, symbol, feed, count, first_ns, last_ns
                             FROM coverage ORDER BY day, symbol, feed''').fetchall()
        session_id = None
        copy_created_at = None
        try:
            hello_row = db.execute("SELECT value FROM metadata WHERE key='hello'").fetchone()
            if hello_row:
                session_id = json.loads(hello_row[0]).get('session_id')
            created_row = db.execute("SELECT value FROM metadata WHERE key='copy_created_at'").fetchone()
            if created_row:
                copy_created_at = json.loads(created_row[0])
        except Exception:
            session_id = None
    finally:
        db.close()
    if not session_id:
        session_id = path.stem
    # 按 (day, symbol) 聚合；同一 symbol 跨 feed 合并首末时间并去重 feed。
    symbols_map = {}
    days_set = set()
    for day, symbol, feed, _count, first_ns, last_ns in rows:
        days_set.add(day)
        entry = symbols_map.setdefault((day, symbol), {'first_ns': first_ns, 'last_ns': last_ns, 'feeds': set()})
        entry['first_ns'] = min(entry['first_ns'], first_ns)
        entry['last_ns'] = max(entry['last_ns'], last_ns)
        entry['feeds'].add(feed)
    symbols = [
        {'day': day, 'symbol': symbol, 'first_ns': str(v['first_ns']), 'last_ns': str(v['last_ns']),
         'feeds': sorted(v['feeds'])}
        for (day, symbol), v in sorted(symbols_map.items())
    ]
    return {'id': session_id, 'days': sorted(days_set), 'symbols': symbols, 'copy_created_at': copy_created_at}


def list_archives(root):
    """扫描 root 下的 *.sqlite3，返回各会话的 coverage 聚合与单库错误。

    不遍历 events 表；单个库损坏只进入 errors，不影响其他库。
    返回 {'archives': [...], 'errors': [...]}。
    """
    archives = []
    errors = []
    for path in sorted(Path(root).glob('*.sqlite3')):
        try:
            archives.append(_scan_archive(path))
        except Exception as exc:
            errors.append({'archive': path.name, 'error': f'{type(exc).__name__}: {exc}'})
    return {'archives': archives, 'errors': errors}
