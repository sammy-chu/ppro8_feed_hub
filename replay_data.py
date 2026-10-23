"""SQLite 归档的只读回放查询与转换（无文件副作用）。

本模块只把 events 表中的原始行转成内存对象，不写任何文件。
查询区间采用半开区间 [start_ns, end_ns)。
"""
from collections import Counter
import json
import math

# 错误示例最多保留的条数，避免把巨量坏行全部塞进响应。
MAX_ERROR_EXAMPLES = 20


class ExcludedTos(Exception):
    """TOS 消息不是实时成交（Type != '0'），属于按类型排除而非数据损坏。"""

    def __init__(self, type_value):
        super().__init__(f'TOS type {type_value!r} excluded from replay')
        self.type_value = type_value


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


def query_replay(connection, symbol, start_ns, end_ns):
    """查询 [start_ns, end_ns) 内的盘口与成交，返回内存对象。

    返回 {'events': [...], 'trades': [...], 'counts': {...},
          'error_examples': [...]}。
    """
    if end_ns <= start_ns:
        raise ValueError('end must be later than start')
    counts = Counter()
    events, trades, error_examples = [], [], []
    rows = connection.execute(
        '''SELECT seq, feed, received_ns, fields_json FROM events
           WHERE symbol=? AND received_ns>=? AND received_ns<? AND feed IN ('l2','tos')
           ORDER BY received_ns, seq''',
        (symbol, start_ns, end_ns),
    )
    for seq, feed, received_ns, fields_json in rows:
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
    return {
        'events': events,
        'trades': trades,
        'counts': dict(counts),
        'error_examples': error_examples,
    }
