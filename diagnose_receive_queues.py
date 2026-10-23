"""Read coverage reports only; compare UDP callback throughput and timing."""
import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import time


def compare(before, after, seconds):
    rows = []
    for port, current in after.items():
        if current is None:
            continue
        previous = before.get(port) or {}
        count = current.get('callback_count', 0) - previous.get('callback_count', 0)
        def delta(key):
            return current.get(key, 0) - previous.get(key, 0)
        stages = current.get('stage_total_ms', {})
        old_stages = previous.get('stage_total_ms', {})
        row = dict(port=port, queue=current.get('queue_size', 0),
                   recv_s=round(delta('received') / seconds, 1),
                   processed_s=round(delta('processed') / seconds, 1),
                   dropped=delta('dropped'), callback_errors=delta('callback_errors'),
                   callback_avg_ms=round(delta('callback_total_ms') / count, 3) if count else None,
                   callback_max_session_ms=round(current.get('callback_max_ms', 0), 3))
        for key in ('record_total', 'record_ipc_lock_wait', 'record_lock_wait', 'record_sequence_wait', 'record_stats_wait', 'record_queue_wait',
                    'book_buffer_lock_wait', 'redis_batch_total', 'redis_execute'):
            row[key + '_ms_per_callback'] = round((stages.get(key, 0) - old_stages.get(key, 0)) / count, 3) if count else None
        rows.append(row)
    return sorted(rows, key=lambda row: (row['dropped'], row['queue'], row['recv_s'], row['callback_avg_ms'] or 0), reverse=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--root', default=str(Path(__file__).resolve().parent / 'market_archive'))
    parser.add_argument('--interval', type=float, default=10)
    parser.add_argument('--samples', type=int, default=6)
    parser.add_argument('--ports', nargs='*', type=int)
    args = parser.parse_args()
    if args.interval < 1 or args.samples < 2:
        parser.error('interval >= 1 and samples >= 2 required')
    previous = None
    for _ in range(args.samples):
        try:
            hub_status = json.loads((Path(args.root) / 'hub_recording_status.json').read_text(encoding='utf-8'))
            print(json.dumps(dict(hub_handoff={key: hub_status.get(key) for key in
                             ('session_id', 'updated_at', 'state', 'connected', 'queue_depth', 'buffer_bytes',
                              'accepted', 'acked', 'dropped', 'last_ack_at')}), ensure_ascii=False), flush=True)
        except (OSError, ValueError):
            pass
        try:
            path = max(Path(args.root).glob('*/coverage_*.json'), key=lambda p: p.stat().st_mtime)
            report = json.loads(path.read_text(encoding='utf-8'))
            stamp = datetime.fromisoformat(report['updated_at'].replace('Z', '+00:00'))
            print(json.dumps(dict(report=str(path), state=report['state'], updated_at=report['updated_at'],
                                  report_age_s=round((datetime.now(timezone.utc)-stamp).total_seconds(), 1),
                                  recorder_queue=report['queue_depth'],
                                  summary=report.get('summary', {}), writer=report.get('writer', {}),
                                  bridge=report.get('bridge', {}),
                                  transport_totals={key: sum((v or {}).get(key, 0) for v in report.get('transport', {}).values())
                                                    for key in ('received', 'processed', 'dropped', 'queue_size')}), ensure_ascii=False), flush=True)
            if previous and previous['session_id'] == report['session_id']:
                seconds = (stamp-datetime.fromisoformat(previous['updated_at'].replace('Z', '+00:00'))).total_seconds()
                if seconds > 0:
                    rows = compare(previous.get('transport', {}), report.get('transport', {}), seconds)
                    writer_delta = {key: round(report.get('writer', {}).get(key, 0) - previous.get('writer', {}).get(key, 0), 3)
                                    for key in ('batches', 'serialize_ms', 'write_ms', 'fsync_ms', 'fsync_count')}
                    print(json.dumps(dict(window_seconds=round(seconds, 3), writer_delta=writer_delta,
                                          dropped_delta_all=sum(r['dropped'] for r in rows),
                                          callback_errors_delta_all=sum(r['callback_errors'] for r in rows),
                                          ports_with_queue=sum(r['queue'] > 0 for r in rows),
                                          max_queue=max((r['queue'] for r in rows), default=0))), flush=True)
                    if args.ports:
                        present = {int(r['port']) for r in rows}
                        missing = sorted(set(args.ports) - present)
                        if missing:
                            print(json.dumps(dict(requested_ports_missing=missing,
                                                  meaning='Not present in this report; no timing evidence for these ports. Check current subscription port mapping.')), flush=True)
                    rows = [r for r in rows if int(r['port']) in args.ports] if args.ports else rows[:10]
                    for row in rows:
                        print(json.dumps(row, ensure_ascii=False), flush=True)
                else:
                    print('Report unchanged; waiting for the next coverage update.', flush=True)
            else:
                print('Baseline captured; session changes reset the comparison.', flush=True)
            if previous is None or previous['session_id'] != report['session_id'] or seconds > 0:
                previous = report
        except (OSError, ValueError, KeyError) as exc:
            print(f'Cannot read report: {exc}', flush=True)
        if _ + 1 < args.samples:
            time.sleep(args.interval)


if __name__ == '__main__':
    main()
