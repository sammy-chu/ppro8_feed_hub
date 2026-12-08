"""Refresh TR volumes without restarting Hub. Hub alone registers/sets outputs.

Usage: python refresh_tr_subscriptions.py
Only GetLv1 is sent here. Received snapshots are stored in Redis for Hub's
periodic activity loader. Configuration acceptance does not prove UDP reception.
"""
import argparse
import json
import os
from pathlib import Path
import signal
import time
import uuid

from recording_ipc import atomic_json
from volume_query_stats import parse_volume_snapshot

ROOT = Path(__file__).resolve().parent


def read_json(path):
    return json.loads(Path(path).read_text(encoding='utf-8-sig'))


def fresh_report(path):
    report = read_json(path)
    if abs(time.time()-float(report.get('updated_at',0))) > 30:
        raise RuntimeError('Hub 报告过期，请确认 Hub 正在运行')
    return report


def restore_control(path, token, previous):
    current = read_json(path)
    if current.get('tr_refresh_owner') != token:
        return False
    current.pop('tr_refresh_owner',None)
    # Respect a manual resume performed while the refresh was running.
    if current.get('pause_lv1_polling') is True:
        current['pause_lv1_polling'] = previous
    atomic_json(path,current)
    return True


def refresh(args):
    import requests
    import redis
    from hub_subscriptions import subscription_allowed

    report = fresh_report(args.report)
    if not subscription_allowed('CHECK.TR',report.get('tr_subscription_start','14:50')):
        raise RuntimeError('TR 尚未到开放时间，未修改 Hub 控制')
    config = report.get('request_control') or {}
    if not config.get('control_file'):
        raise RuntimeError('Hub 未启用控制文件')
    if config.get('pause_subscriptions'):
        raise RuntimeError('新增订阅处于手动暂停状态，请先在页面恢复')
    control = Path(config['control_file'])
    original = read_json(control) if control.exists() else {
        k:bool(config.get(k)) for k in ('pause_subscriptions','pause_lv1_polling')}
    if original.get('pause_lv1_polling') or original.get('tr_refresh_owner'):
        raise RuntimeError('成交量轮询已暂停或其他补查正在运行，未修改控制')
    symbols = list(dict.fromkeys(line.strip().split(',')[0].upper()
                    for line in args.file.read_text(encoding='utf-8-sig').splitlines()
                    if line.strip() and not line.lstrip().startswith('#')))
    if not symbols or any(not s.endswith('.TR') for s in symbols):
        raise ValueError('股票文件必须只包含 TR 股票')
    r = redis.Redis(host=args.redis_host,port=args.redis_port,db=args.redis_db,
                    password=args.redis_password,decode_responses=True,
                    socket_timeout=5,socket_connect_timeout=5)
    r.ping()  # Validate before changing live controls.
    token = uuid.uuid4().hex
    session_id = report.get('recording_session_id')
    result = dict(started_at=time.time(),total=len(symbols),updated=0,positive=0,failed=0,errors=[])
    restored = False
    try:
        atomic_json(control,dict(original,pause_lv1_polling=True,tr_refresh_owner=token))
        deadline=time.monotonic()+30
        while not fresh_report(args.report)['request_control'].get('pause_lv1_polling'):
            if time.monotonic()>deadline:
                raise RuntimeError('Hub 未确认暂停，停止补查')
            time.sleep(.5)
        print('Hub 已确认暂停常规成交量轮询；行情接收、录制和订阅继续运行。',flush=True)
        time.sleep(6)  # Let in-flight requests settle; no new ordinary polling starts.
        with requests.Session() as session:
            for index,symbol in enumerate(symbols,1):
                deadline=time.monotonic()+60
                while True:
                    current=read_json(control)
                    if current.get('tr_refresh_owner')!=token or not current.get('pause_lv1_polling'):
                        raise RuntimeError('控制设置已被修改，停止补查')
                    report=fresh_report(args.report)
                    if report.get('recording_session_id')!=session_id:
                        raise RuntimeError('Hub 会话改变，停止补查')
                    config=report['request_control'];queue=config.get('queue')
                    if config.get('pause_subscriptions'):
                        raise RuntimeError('用户暂停了订阅，停止补查')
                    if queue is not None and not config.get('queue_stale') and queue.get('PProApi',0)<500 and not config.get('automatic_pause'):
                        break
                    if time.monotonic()>deadline:
                        raise RuntimeError('API 队列未恢复，停止补查')
                    time.sleep(1)
                start=time.monotonic()
                try:
                    response=session.get(args.api_url.rstrip('/')+'/GetLv1',params={'symbol':symbol},timeout=5)
                    response.raise_for_status()
                    data=parse_volume_snapshot(response.text)
                    r.hset(args.key_prefix+':lv1:'+symbol,mapping=data)
                    result['updated']+=1
                    result['positive']+=int(data['volume']>0)
                except Exception as exc:
                    result['failed']+=1
                    result['errors'].append(dict(symbol=symbol,error=str(exc)[:240]))
                if index%100==0 or index==len(symbols):
                    print(f"进度 {index}/{len(symbols)}，更新 {result['updated']}，有成交 {result['positive']}，失败 {result['failed']}",flush=True)
                time.sleep(max(0,1/args.rate-(time.monotonic()-start)))
        result['state']='completed'
    except BaseException:
        result['state']='interrupted'
        raise
    finally:
        try:
            restored=restore_control(control,token,bool(original.get('pause_lv1_polling',False)))
        finally:
            result.update(updated_at=time.time(),control_restored=restored)
            atomic_json(args.result,result)
            print('已恢复常规轮询设置。' if restored else '未恢复控制，请检查页面暂停开关（控制可能已由其他操作修改）。',flush=True)
            print('结果报告：'+str(args.result),flush=True)
    return result


def main():
    parser=argparse.ArgumentParser(description='不重启 Hub，补查 TR 成交量并触发活跃订阅')
    parser.add_argument('--file',type=Path,default=ROOT/'TR.txt')
    parser.add_argument('--report',type=Path,default=ROOT/'logs/subscription_status.json')
    parser.add_argument('--result',type=Path,default=ROOT/'logs/tr_refresh_once_result.json')
    parser.add_argument('--api-url',default='http://127.0.0.1:8080')
    parser.add_argument('--rate',type=float,default=5,help='补查请求/秒，范围0.1至5')
    parser.add_argument('--redis-host',default=os.getenv('REDIS_HOST','127.0.0.1'))
    parser.add_argument('--redis-port',type=int,default=int(os.getenv('REDIS_PORT','6379')))
    parser.add_argument('--redis-db',type=int,default=0)
    parser.add_argument('--redis-password',default=os.getenv('REDIS_PASSWORD'))
    parser.add_argument('--key-prefix',default='ppro8')
    args=parser.parse_args()
    if not .1 <= args.rate <= 5:
        parser.error('--rate 必须在0.1至5之间')
    # OS releases this lock on process exit, including an unexpected crash.
    import msvcrt
    lock_path=args.report.with_name('tr_refresh.lock')
    lock_path.parent.mkdir(parents=True,exist_ok=True)
    with lock_path.open('a+b') as lock:
        if lock.tell() == 0:
            lock.write(b'0');lock.flush()
        lock.seek(0)
        try:
            msvcrt.locking(lock.fileno(),msvcrt.LK_NBLCK,1)
        except OSError:
            parser.exit(1,'另一个 TR 补查程序正在运行。\n')
        try:
            def stop(*_):raise KeyboardInterrupt()
            signal.signal(signal.SIGTERM,stop)
            result=refresh(args)
            if result['failed']:
                parser.exit(2,'部分股票补查失败，详情见结果报告。\n')
        except KeyboardInterrupt:
            parser.exit(130,'补查已中止。\n')
        except Exception as exc:
            parser.exit(1,f'补查失败：{exc}\n')


if __name__=='__main__':
    main()
