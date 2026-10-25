"""Export one symbol/date across SQLite archives to a bounded JSON replay package."""
import argparse
from collections import Counter
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import re
import shutil
import sqlite3
import tempfile

from replay_data import convert_event, ExcludedTos, parse_time


def export_day(sources, output, symbol, day, offset='+08:00', chunk_seconds=60, max_events=20000):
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
        for source in sorted({Path(p).resolve() for p in sources}):
            db = sqlite3.connect(source.as_uri()+'?mode=ro', uri=True)
            try:
                db.execute('BEGIN')
                row = db.execute("SELECT value FROM metadata WHERE key='hello'").fetchone()
                session = json.loads(row[0])['session_id'] if row else source.stem
                sessions.setdefault(session, {'files': [], 'first_ns': None, 'last_ns': None})['files'].append(str(source))
                for seq, ns, feed, fields in db.execute('''SELECT seq,received_ns,feed,fields_json FROM events
                    WHERE symbol=? AND received_ns>=? AND received_ns<? AND feed IN ('l2','tos')''', (symbol,start,end)):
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
        merge.execute('CREATE INDEX ordered ON rows(ns,session,seq)')
        chunks=[]; book={}; active=None; chunk=None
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
        for session,seq,ns,feed,fields in merge.execute('SELECT session,seq,ns,feed,fields FROM rows ORDER BY ns,session,seq'):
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
                flush();book={};active=session
            if chunk and (ns-int(chunk['start_ns'])>=chunk_seconds*10**9 or len(chunk['ordered_events'])>=max_events):
                flush()
            if chunk is None:
                chunk=dict(schema_version=1,symbol=symbol,session_id=session,partial=True,
                           start_ns=str(ns),initial_book=snapshot(),ordered_events=[])
            payload['session_id']=session
            chunk['ordered_events'].append(dict(feed=kind,**payload));chunk['last_ns']=str(ns)
            counts[kind+'_exported']+=1
            if kind=='l2':
                key=(payload['side'],payload['price'],payload['mmid'])
                if payload['volume']==0: book.pop(key,None)
                else: book[key]=payload['volume']
        flush()
        if not chunks:
            raise ValueError('no valid events for symbol/date')
        manifest=dict(schema_version=1,symbol=symbol,date=day,date_timezone=offset,
            date_basis='received_time',start_ns=str(start),end_ns=str(end),counts=dict(counts),
            sessions=sessions,chunks=chunks,initial_book_complete=False,
            warnings=['Date filters reception time, not exchange trading-date fields.',
                'Session switches reset the book; overlap is retained and may double-count real trades.',
                'Only identical session/seq archive rows are deduplicated; conflicting identities fail.',
                'Session coverage endpoints indicate observed coverage, not proof of loss or continuity.',
                'Initial book starts empty at date boundary; no prior-day backfill.',
                'Only TOS Type=0 is exported as trades; other types excluded.'])
        (staging/'manifest.json').write_text(json.dumps(manifest,ensure_ascii=False,indent=2),encoding='utf-8')
        merge.close();(staging/'merge.sqlite3').unlink()
        staging.rename(output)
        return manifest
    except BaseException:
        merge.close();shutil.rmtree(staging);raise


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--source',action='append',required=True,help='SQLite file or directory; repeatable')
    p.add_argument('--symbol',required=True)
    p.add_argument('--date',required=True)
    p.add_argument('--timezone',default='+08:00',help='Reception-date offset; use --timezone=-04:00')
    p.add_argument('--output',required=True)
    p.add_argument('--chunk-seconds',type=int,default=60)
    p.add_argument('--max-events',type=int,default=20000)
    a=p.parse_args();sources=[]
    for value in a.source:
        path=Path(value)
        sources.extend(path.rglob('*.sqlite3') if path.is_dir() else [path])
    if not sources: p.error('no SQLite files found')
    result=export_day(sources,a.output,a.symbol,a.date,a.timezone,a.chunk_seconds,a.max_events)
    print(json.dumps(dict(output=a.output,chunks=len(result['chunks']),counts=result['counts'])))

if __name__=='__main__':
    main()
