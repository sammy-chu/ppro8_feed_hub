"""AMT M4: independent event collector, path tracker and research dashboard."""
import argparse
from http.server import BaseHTTPRequestHandler
import json
import logging
import os
from pathlib import Path
import signal
import threading
import time
from urllib.parse import urlsplit,parse_qs

from amt_dashboard import database_connect,LocalServer
from amt_research.store import Store
from amt_research.tracker import poll_paths
from amt_research.report import report,MODELS
from amt_research.models import VERSION

LOG=logging.getLogger('amt-research')
ROOT=Path(__file__).resolve().parent


def run_worker(args,stop,status):
    import redis
    db=database_connect()
    store=Store(db,args.prefix)
    store.initialize()
    r=redis.Redis.from_url(args.redis_url,decode_responses=True,socket_timeout=15)
    with db.cursor() as c:
        c.execute('SELECT pg_try_advisory_lock(hashtext(%s))',('amt_research:'+args.prefix,))
        if not c.fetchone()[0]:
            raise RuntimeError('another research worker owns this feed')
        c.execute('INSERT INTO amt_research_runs(version,parameters,status) VALUES (%s,%s,%s) RETURNING run_id',
                  (VERSION,json.dumps(dict(prefix=args.prefix,horizons=[60,180,300,600,900,1800,3600],entry_staleness=30,barrier_bps=25)),'RUNNING'))
        run_id=c.fetchone()[0]
    db.commit()
    next_report=0
    try:
        while not stop.is_set():
            started=time.monotonic()
            try:
                collected=store.collect()
                names=store.active_names()
                poll_paths(store,r,names,time.time(),args.market_timezone)
                finalized=store.finalize(time.time())
                store.match_controls()
                status.update(state='running',updated_at=time.time(),collected_last_cycle=collected,tracked_symbols=len(names),
                              finalized_last_cycle=finalized,error=None,run_id=run_id,cycle_seconds=time.monotonic()-started)
                with db.cursor() as c:
                    c.execute('''INSERT INTO amt_research_results VALUES (%s,%s,%s)
                        ON CONFLICT(run_id,result_key) DO UPDATE SET result=excluded.result''',(run_id,'collector_status',json.dumps(status)))
                db.commit()
                if time.time()>=next_report:
                    for model in MODELS:
                        summary=report(db,args.prefix,model)
                        with db.cursor() as c:
                            c.execute('''INSERT INTO amt_research_results VALUES (%s,%s,%s)
                                ON CONFLICT(run_id,result_key) DO UPDATE SET result=excluded.result''',(run_id,model,json.dumps(summary)))
                    db.commit()
                    LOG.info('run %s: collected %s, tracking %s symbols, due %s',run_id,collected,len(names),finalized)
                    next_report=time.time()+60
            except Exception:
                db.rollback()
                LOG.exception('Research cycle failed; durable checkpoints retained')
                status.update(state='error',error='研究计算失败，请查看日志',updated_at=time.time())
            if args.once:
                break
            stop.wait(max(.1,args.interval-(time.monotonic()-started)))
    finally:
        with db.cursor() as c:
            c.execute('UPDATE amt_research_runs SET finished_at=clock_timestamp(),status=%s WHERE run_id=%s',
                      ('ERROR' if status.get('state')=='error' else 'STOPPED',run_id))
        db.commit()
        db.close()


def make_handler(prefix,status):
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            url=urlsplit(self.path)
            if url.path in ('/','/research.html'):
                body=(ROOT/'public'/'amt-research.html').read_bytes()
                mime='text/html; charset=utf-8'
            elif url.path=='/api/research':
                params=parse_qs(url.query)
                model=params.get('model',['R01'])[0]
                cohort=params.get('cohort',['all'])[0]
                if model not in MODELS or cohort not in ('all','train','oos'):
                    self.send_error(400)
                    return
                try:
                    db=database_connect()
                    try:
                        payload=report(db,prefix,model,cohort)
                    finally:
                        db.close()
                    body=json.dumps(dict(payload,worker=dict(status)),ensure_ascii=False).encode()
                except Exception:
                    LOG.exception('Research report failed')
                    self.send_error(503,'Research report unavailable')
                    return
                mime='application/json; charset=utf-8'
            else:
                self.send_error(404)
                return
            self.send_response(200)
            self.send_header('Content-Type',mime)
            self.send_header('Cache-Control','no-store')
            self.send_header('Content-Length',str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        def log_message(self,*_):
            pass
    return Handler


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--prefix',default='ppro8')
    p.add_argument('--redis-url',default=os.getenv('REDIS_URL','redis://localhost:6379/0'))
    p.add_argument('--market-timezone',default='America/New_York')
    p.add_argument('--interval',type=float,default=5)
    p.add_argument('--port',type=int,default=8091)
    p.add_argument('--once',action='store_true',help='Run one collection/tracking cycle, without HTTP')
    args=p.parse_args()
    if args.interval<=0:
        p.error('interval must be positive')
    logging.basicConfig(level=logging.INFO,format='%(asctime)s %(levelname)s %(message)s')
    status=dict(state='starting',updated_at=None,error=None)
    stop=threading.Event()
    if args.once:
        run_worker(args,stop,status)
        print(json.dumps(status,ensure_ascii=False))
        if status.get('state')=='error':
            raise SystemExit(1)
        return
    server=LocalServer(('127.0.0.1',args.port),make_handler(args.prefix,status))
    def work():
        try:
            run_worker(args,stop,status)
        except Exception:
            LOG.exception('Research worker stopped')
            status.update(state='error',error='研究进程停止，请查看日志')
    thread=threading.Thread(target=work,name='amt-research')
    def shutdown(*_):
        stop.set()
        threading.Thread(target=server.shutdown,daemon=True).start()
    signal.signal(signal.SIGINT,shutdown)
    signal.signal(signal.SIGTERM,shutdown)
    thread.start()
    LOG.info('AMT M4 http://127.0.0.1:%s',args.port)
    try:
        server.serve_forever(poll_interval=.5)
    finally:
        stop.set();thread.join();server.server_close()


if __name__=='__main__':
    main()
