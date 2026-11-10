"""Export symbols and reception dates across SQLite archives to replay packages."""
import argparse
from collections import Counter
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import re
import shutil
import sqlite3
import sys
import tempfile
import time

from replay_data import convert_event, ExcludedTos, parse_time


class NoValidEvents(ValueError):
    pass


def coverage_candidates(db, start, end, symbol=None):
    """Return candidate symbols, or None when legacy coverage is unavailable.

    Recorder coverage is committed atomically with events. Compare nanoseconds
    rather than coverage.day, which always uses Beijing time regardless of the
    export timezone. Call within the same read transaction as the event query.
    """
    try:
        if not db.execute('SELECT 1 FROM coverage LIMIT 1').fetchone():
            return None
        sql = """SELECT DISTINCT symbol FROM coverage
                 WHERE count>0 AND last_ns>=? AND first_ns<?
                 AND feed IN ('l1','l2','tos')"""
        params = [start, end]
        if symbol is not None:
            sql += ' AND symbol=?'
            params.append(symbol)
        return {row[0] for row in db.execute(sql, params)}
    except sqlite3.OperationalError:
        # Older or externally prepared archives may have no usable summary.
        return None


def export_day(sources, output, symbol, day, offset='+08:00', chunk_seconds=60, max_events=20000,
               progress=None):
    if chunk_seconds <= 0 or max_events <= 0:
        raise ValueError('chunk limits must be positive')
    symbol = symbol.upper().strip()
    if not symbol:
        raise ValueError('symbol required')
    if not re.fullmatch(r'[+-](?:0\d|1[0-4]):[0-5]\d', offset):
        raise ValueError('timezone must be a fixed offset such as +08:00')
    date = datetime.strptime(day, '%Y-%m-%d')
    start = parse_time(day + 'T00:00:00' + offset)
    end = parse_time((date+timedelta(days=1)).strftime('%Y-%m-%d')+'T00:00:00'+offset)
    output = Path(output).resolve()
    if output.exists():
        raise FileExistsError(output)
    output.parent.mkdir(parents=True, exist_ok=True)
    staging = Path(tempfile.mkdtemp(prefix='.day-export-', dir=output.parent))
    counts = Counter()
    sessions = {}
    merge = sqlite3.connect(staging/'merge.sqlite3')
    try:
        merge.execute('CREATE TABLE rows(session TEXT,seq INTEGER,ns INTEGER,feed TEXT,fields TEXT,PRIMARY KEY(session,seq))')
        source_paths = sorted({Path(p).resolve() for p in sources})
        scanned = 0
        last_report = time.monotonic()
        def heartbeat():
            nonlocal last_report
            if progress and time.monotonic() - last_report >= 2:
                progress(f'{symbol} {day}: scanning/merging, {scanned:,} matching rows read')
                last_report = time.monotonic()
            return 0
        merge.set_progress_handler(heartbeat, 100000)
        for index, source in enumerate(source_paths, 1):
            if progress:
                progress(f'{symbol} {day}: source [{index}/{len(source_paths)}] {source.name}')
            db = sqlite3.connect(source.as_uri()+'?mode=ro', uri=True)
            db.set_progress_handler(heartbeat, 100000)
            try:
                db.execute('BEGIN')
                candidates = coverage_candidates(db, start, end, symbol)
                if candidates is not None and not candidates:
                    if progress:
                        progress(f'{symbol} {day}: skipped {source.name} (coverage: no matching symbol/time)')
                    continue
                row = db.execute("SELECT value FROM metadata WHERE key='hello'").fetchone()
                session = json.loads(row[0])['session_id'] if row else source.stem
                sessions.setdefault(session, {'files': [], 'first_ns': None, 'last_ns': None})['files'].append(str(source))
                for seq, ns, feed, fields in db.execute('''SELECT seq,received_ns,feed,fields_json FROM events
                    WHERE symbol=? AND received_ns>=? AND received_ns<? AND feed IN ('l1','l2','tos')''', (symbol,start,end)):
                    scanned += 1
                    heartbeat()
                    old = merge.execute('SELECT ns,feed,fields FROM rows WHERE session=? AND seq=?',(session,seq)).fetchone()
                    if old is not None:
                        if old != (ns,feed,fields):
                            raise ValueError(f'conflicting archive identity: {session}/{seq}')
                        counts['duplicate_archive_rows'] += 1
                        continue
                    merge.execute('INSERT INTO rows VALUES (?,?,?,?,?)',(session,seq,ns,feed,fields))
                    info=sessions[session]
                    info['first_ns']=ns if info['first_ns'] is None else min(info['first_ns'],ns)
                    info['last_ns']=ns if info['last_ns'] is None else max(info['last_ns'],ns)
            finally:
                db.close()
        merge.commit()
        if progress:
            progress(f'{symbol} {day}: sorting {scanned:,} rows (building index)...')
        merge.execute('CREATE INDEX ordered ON rows(ns,session,seq)')
        chunks=[]; book={}; l1=None; active=None; chunk=None
        total = merge.execute('SELECT COUNT(*) FROM rows').fetchone()[0]
        if progress:
            progress(f'{symbol} {day}: writing {total:,} merged rows')
        def snapshot():
            return [dict(side=k[0],price=k[1],mmid=k[2],volume=v) for k,v in sorted(book.items())]
        def flush():
            nonlocal chunk
            if chunk is None:
                return
            name=f'chunk_{len(chunks):05d}.json'
            (staging/name).write_text(json.dumps(chunk,ensure_ascii=False,allow_nan=False),encoding='utf-8')
            chunks.append(dict(file=name,session_id=chunk['session_id'],start_ns=chunk['start_ns'],
                               last_ns=chunk['last_ns'],event_count=len(chunk['ordered_events'])))
            chunk=None
        for processed, (session,seq,ns,feed,fields) in enumerate(merge.execute('SELECT session,seq,ns,feed,fields FROM rows ORDER BY ns,session,seq'), 1):
            if progress and (processed % 20000 == 0 or processed == total or time.monotonic()-last_report >= 2):
                progress(f'{symbol} {day}: rows [{processed:,}/{total:,}] {processed/total:.1%}, {len(chunks)} chunks written')
                last_report = time.monotonic()
            try:
                kind,payload=convert_event(symbol,seq,feed,ns,fields)
            except ExcludedTos as exc:
                counts['tos_excluded']+=1
                continue
            except (ValueError,TypeError,KeyError):
                counts[feed+'_invalid']+=1
                continue
            # A session switch is an explicit reset, including overlapping sessions.
            if active!=session:
                flush();book={};l1=None;active=session
            if chunk and (ns-int(chunk['start_ns'])>=chunk_seconds*10**9 or len(chunk['ordered_events'])>=max_events):
                flush()
            if chunk is None:
                chunk=dict(schema_version=1,symbol=symbol,session_id=session,partial=True,
                           start_ns=str(ns),initial_book=snapshot(),initial_l1=l1,ordered_events=[])
            payload['session_id']=session
            chunk['ordered_events'].append(dict(feed=kind,**payload));chunk['last_ns']=str(ns)
            counts[kind+'_exported']+=1
            if kind=='l1':
                # L1 messages may update only one side. Carry the known opposite side.
                l1=dict(l1 or {}, **payload)
            if kind=='l2':
                key=(payload['side'],payload['price'],payload['mmid'])
                if payload['volume']==0: book.pop(key,None)
                else: book[key]=payload['volume']
        flush()
        if not chunks:
            raise NoValidEvents('no valid events for symbol/date')
        manifest=dict(schema_version=1,symbol=symbol,date=day,date_timezone=offset,
            date_basis='received_time',start_ns=str(start),end_ns=str(end),counts=dict(counts),
            sessions=sessions,chunks=chunks,initial_book_complete=False,
            warnings=['Date filters reception time, not exchange trading-date fields.',
                'Session switches reset the book; overlap is retained and may double-count real trades.',
                'Only identical session/seq archive rows are deduplicated; conflicting identities fail.',
                'Session coverage endpoints indicate observed coverage, not proof of loss or continuity.',
                'Initial book starts empty at date boundary; no prior-day backfill.',
                'Only TOS Type=0 is exported as trades; other types excluded.',
                'L1 events use Hub received_ns; initial_l1 carries same-session state before each chunk.'])
        (staging/'manifest.json').write_text(json.dumps(manifest,ensure_ascii=False,indent=2),encoding='utf-8')
        merge.close();(staging/'merge.sqlite3').unlink()
        staging.rename(output)
        if progress:
            progress(f'{symbol} {day}: published {output} ({len(chunks)} chunks)')
        return manifest
    except BaseException:
        merge.close();shutil.rmtree(staging);raise


def discover_symbols(sources, start_day, end_day, offset='+08:00', progress=None):
    start = parse_time(start_day+'T00:00:00'+offset)
    end = parse_time((datetime.strptime(end_day, '%Y-%m-%d')+timedelta(days=1)).strftime('%Y-%m-%d')+'T00:00:00'+offset)
    symbols = set()
    paths = sorted({Path(p).resolve() for p in sources})
    for index, source in enumerate(paths, 1):
        if progress:
            progress(f'Discovering symbols [{index}/{len(paths)}]: {source.name}')
        db = sqlite3.connect(source.as_uri()+'?mode=ro', uri=True)
        last_report = time.monotonic()
        def heartbeat():
            nonlocal last_report
            if progress and time.monotonic() - last_report >= 2:
                progress(f'Discovering symbols [{index}/{len(paths)}]: scanning {source.name}...')
                last_report = time.monotonic()
            return 0
        db.set_progress_handler(heartbeat, 100000)
        try:
            db.execute('BEGIN')
            candidates = coverage_candidates(db, start, end)
            if candidates is not None:
                symbols.update(s for s in candidates if s)
                continue
            symbols.update(row[0] for row in db.execute(
                "SELECT DISTINCT symbol FROM events WHERE received_ns>=? AND received_ns<? AND feed IN ('l1','l2','tos') AND symbol IS NOT NULL AND symbol!=''",
                (start, end)))
        finally:
            db.close()
    if progress:
        progress(f'Discovered {len(symbols)} symbols')
    return sorted(symbols)


def export_batch(sources, output, symbols, start_day, end_day, offset='+08:00',
                 chunk_seconds=60, max_events=20000, progress=None):
    start = datetime.strptime(start_day, '%Y-%m-%d')
    end = datetime.strptime(end_day, '%Y-%m-%d')
    if start > end:
        raise ValueError('start-date must not be after end-date')
    sources = list(sources)
    if symbols is None:
        symbols = discover_symbols(sources, start_day, end_day, offset, progress)
    symbols = list(dict.fromkeys(s.upper().strip() for s in symbols))
    if any(not re.fullmatch(r'[A-Z0-9][A-Z0-9._+\-]*', s) for s in symbols):
        raise ValueError('symbols must start with a letter or digit and contain only letters, digits, dots, underscores, plus signs or hyphens')
    sources = list(sources)
    output = Path(output).resolve()
    if output.exists():
        raise FileExistsError(output)
    output.parent.mkdir(parents=True, exist_ok=True)
    staging = Path(tempfile.mkdtemp(prefix='.batch-export-', dir=output.parent))
    result = dict(packages=[], skipped=[])
    try:
        day = start
        total = ((end-start).days+1)*len(symbols)
        completed = 0
        while day <= end:
            date = day.strftime('%Y-%m-%d')
            for symbol in symbols:
                if progress:
                    progress(f'Package [{completed+1}/{total}]: {symbol} {date}')
                name = f'{symbol}_{date}'
                try:
                    manifest = export_day(sources, staging/name, symbol, date, offset,
                                          chunk_seconds, max_events, progress)
                except NoValidEvents:
                    result['skipped'].append(dict(symbol=symbol, date=date, reason='no valid events'))
                    completed += 1
                    if progress:
                        progress(f'[{completed}/{total}] {completed/total:.1%}: skipped {name} (no valid events)')
                    continue
                result['packages'].append(dict(symbol=symbol, date=date, directory=name,
                                               chunks=len(manifest['chunks']), counts=manifest['counts']))
                completed += 1
                if progress:
                    progress(f'[{completed}/{total}] {completed/total:.1%}: completed {name}')
            day += timedelta(days=1)
        (staging/'batch_manifest.json').write_text(
            json.dumps(result, ensure_ascii=False, indent=2), encoding='utf-8')
        staging.rename(output)
        return result
    except BaseException:
        shutil.rmtree(staging)
        raise


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--source',action='append',required=True,help='SQLite file or directory; repeatable')
    selection = p.add_mutually_exclusive_group(required=True)
    selection.add_argument('--all-symbols', action='store_true', help='Discover all symbols with data in the requested dates')
    selection.add_argument('--symbol', action='append', nargs='+',
                   help='One or more symbols; repeatable, comma-separated also accepted')
    dates = p.add_mutually_exclusive_group(required=True)
    dates.add_argument('--date', help='Single reception date YYYY-MM-DD')
    dates.add_argument('--start-date', help='First reception date YYYY-MM-DD (inclusive)')
    p.add_argument('--end-date', help='Last reception date YYYY-MM-DD (inclusive)')
    p.add_argument('--timezone',default='+08:00',help='Reception-date offset; use --timezone=-04:00')
    p.add_argument('--output',required=True)
    p.add_argument('--chunk-seconds',type=int,default=60)
    p.add_argument('--max-events',type=int,default=20000)
    p.add_argument('--quiet', action='store_true', help='Hide progress on stderr')
    a=p.parse_args();sources=[]
    if bool(a.start_date) != bool(a.end_date):
        p.error('--start-date and --end-date must be supplied together')
    symbols = list(dict.fromkeys(s.strip().upper() for group in (a.symbol or [])
                                for value in group for s in value.split(',') if s.strip()))
    if not symbols and not a.all_symbols:
        p.error('at least one symbol required')
    progress = None if a.quiet else lambda message: print(message, file=sys.stderr, flush=True)
    if progress:
        progress(f'Starting export: script={Path(__file__).resolve()}, output={Path(a.output).resolve()}')
    for value in a.source:
        path=Path(value)
        if progress:
            progress(f'Finding SQLite files: {path.resolve()}')
        for source in (path.rglob('*.sqlite3') if path.is_dir() else [path]):
            sources.append(source)
            if progress:
                progress(f'Found source [{len(sources)}]: {source}')
    if not sources: p.error('no SQLite files found')
    if progress:
        progress(f'Source discovery complete: {len(sources)} files. Preparing export...')
    if len(symbols) == 1 and a.date and not a.all_symbols:
        result=export_day(sources,a.output,symbols[0],a.date,a.timezone,a.chunk_seconds,a.max_events,progress)
        print(json.dumps(dict(output=a.output,chunks=len(result['chunks']),counts=result['counts'])))
    else:
        result=export_batch(sources,a.output,None if a.all_symbols else symbols,a.start_date or a.date,
                            a.end_date or a.date,a.timezone,a.chunk_seconds,a.max_events,progress)
        print(json.dumps(dict(output=a.output,**result)))

if __name__=='__main__':
    main()
