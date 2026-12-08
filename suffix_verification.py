"""Resume slow L1 suffix checks after the confirmed whitelist is configured."""
import logging
import math
import xml.etree.ElementTree as ET
from pathlib import Path
from urllib.parse import urlencode
from recording_ipc import atomic_json
from hub_subscriptions import response_ok
from ppro8_models import FeedType, RegisterRequest

LOG = logging.getLogger(__name__)


def has_quote(text, symbol):
    try:
        root = ET.fromstring(text)
        if any((n.text or '').lower() == 'false' for n in root.iter('Success')):
            return False
        node = root if root.tag == 'Level1Data' else root.find('.//Level1Data')
        if node is None or node.get('Symbol', symbol).upper() != symbol:
            return False
        for key in ('BidPrice', 'AskPrice', 'LastPrice'):
            try:
                value = float(node.get(key, '0'))
                if math.isfinite(value) and value > 0:
                    return True
            except (ValueError, TypeError):
                continue
        return False
    except (ValueError, TypeError, ET.ParseError):
        return False


def run_verification(client, subscriptions, stop, source, output):
    import json
    source, output = Path(source), Path(output)
    bases = list(dict.fromkeys(s.strip().upper() for s in source.read_text(encoding='utf-8-sig').splitlines() if s.strip()))
    state = dict(schema_version=1, state='waiting_for_confirmed_subscriptions', results={})
    if output.exists():
        state['results'] = json.loads(output.read_text(encoding='utf-8'))['results']
    atomic_json(output, state)
    while not stop.is_set():
        coverage = [t for t in subscriptions.coverage_snapshot()
                    if t['symbol'].rsplit('.', 1)[-1] in ('NQ', 'AM', 'NY')]
        if coverage and all(t['output'] for t in coverage):
            break
        stop.wait(5)
    if stop.is_set():
        return
    state['state'] = 'verifying'
    session = client.open_thread_http_session()
    try:
        for base in bases:
            previous = state['results'].get(base, {})
            if previous.get('status') == 'confirmed':
                continue
            candidates = []
            errors = {}
            for suffix in ('NQ', 'AM', 'NY'):
                if stop.is_set():
                    return
                symbol = base + '.' + suffix
                state['current_symbol'] = symbol
                atomic_json(output, state)
                registered = client.register_feed(RegisterRequest(symbol, FeedType.L1))
                if not response_ok(registered):
                    errors[symbol] = 'registration_not_accepted'
                    continue
                valid = False
                for delay in (2, 5, 15):
                    if stop.wait(delay):
                        return
                    response = client._http_get('GetLv1?' + urlencode({'symbol': symbol}))
                    if response.success and has_quote(response.content, symbol):
                        valid = True
                        break
                if valid:
                    candidates.append(symbol)
                else:
                    errors[symbol] = 'no_valid_quote_after_retries'
            status = 'confirmed' if len(candidates) == 1 else 'conflict' if candidates else 'unresolved'
            state['results'][base] = dict(status=status, candidates=candidates, errors=errors)
            atomic_json(output, state)
            confirmed = [v['candidates'][0] for v in state['results'].values() if v['status'] == 'confirmed']
            output.with_suffix('.confirmed.txt').write_text(''.join(s+'\n' for s in confirmed), encoding='utf-8')
            LOG.info('[后缀验证] %s: %s %s (%d/%d)', base, status, candidates, len(state['results']), len(bases))
        state['state'] = 'pass_complete'
        state.pop('current_symbol', None)
        atomic_json(output, state)
    except Exception as exc:
        state['state'] = 'failed'
        state['error'] = str(exc)
        atomic_json(output, state)
        LOG.exception('Suffix verification stopped; progress saved')
    finally:
        session.close()
