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
    """把一行原始 events 记录转换成 ('l2'|'tos', payload)。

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
                raise ReplayLimitError(f'事件数超过上限 {max_events}')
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


def build_initial_book(connection, symbol, start_ns, max_events=None, timeout_s=None):
    """重建 start_ns 之前的盘口状态，返回 (initial_book, rebuild_count)。

    initial_book 为 [{side, price, volume, mmid}] 列表（volume=0 的删除已应用）。
    受 max_events/timeout_s 约束，超限抛 ReplayLimitError，不假装完整。
    """
    book = {}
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
            '''SELECT received_ns, fields_json FROM events
               WHERE symbol=? AND received_ns<? AND feed='l2'
               ORDER BY received_ns, seq''',
            (symbol, start_ns),
        )
        for received_ns, fields_json in rows:
            processed += 1
            if max_events is not None and processed > max_events:
                raise ReplayLimitError(f'初始盘口重建事件数超过上限 {max_events}')
            try:
                fields = json.loads(fields_json)
                side = fields['Side']
                if side not in ('A', 'B'):
                    continue
                price = float(fields['Price'])
                volume = float(fields['Volume'])
                if not math.isfinite(price) or not math.isfinite(volume) or price <= 0 or volume < 0:
                    continue
                mmid = fields.get('Mmid', '')
            except (KeyError, ValueError, TypeError):
                continue
            key = (side, price, mmid)
            if volume == 0:
                book.pop(key, None)
            else:
                book[key] = volume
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
    return initial_book, processed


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
