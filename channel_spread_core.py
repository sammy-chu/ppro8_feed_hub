"""Pure calculation of the best bid/ask and spreads between L2 channels."""
from decimal import Decimal, InvalidOperation
from itertools import combinations


def best_quotes(raw, side, l1_price=None):
    if side not in ('bid', 'ask'):
        raise ValueError('side must be bid or ask')
    best = {}
    for field, value in raw.items():
        try:
            price_text, mmid = field.split('|', 1)
            mmid = mmid.strip().upper()
            parts = value.split(',')
            price = Decimal(price_text)
            size = int(parts[0])
            if not mmid or mmid.startswith('+++') or not price.is_finite() or price <= 0 or size <= 0:
                continue
            if l1_price is not None and ((side == 'bid' and price > l1_price) or
                                         (side == 'ask' and price < l1_price)):
                continue
            recv = parts[4] if len(parts) > 4 and parts[4] else None
        except (ValueError, InvalidOperation, AttributeError, IndexError):
            continue
        old = best.get(mmid)
        if old is None or (price > old['price'] if side == 'bid' else price < old['price']):
            best[mmid] = {'price': price, 'size': size, 'recv': recv}
    return best


def compare(symbol, side, quotes, minimum=Decimal('0.10')):
    rows = []
    for a, b in combinations(sorted(quotes), 2):
        qa, qb = quotes[a], quotes[b]
        spread = abs(qa['price'] - qb['price'])
        if spread >= minimum:
            rows.append({'symbol': symbol, 'side': side,
                         'channel_a': a, 'price_a': str(qa['price']),
                         'size_a': qa['size'], 'recv_a': qa['recv'],
                         'channel_b': b, 'price_b': str(qb['price']),
                         'size_b': qb['size'], 'recv_b': qb['recv'],
                         'spread': str(spread)})
    return rows
