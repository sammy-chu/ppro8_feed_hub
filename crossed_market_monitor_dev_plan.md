# Crossed Market Monitor 开发步骤 
 
 ## 概述 
 新建 `crossed_market_monitor.py`，高频轮询 Redis 检测 bid > ask 股票，终端告警 + 写入 PostgreSQL。 
 
 --- 
 
 ## Step 1: 脚本框架 + Redis 连接 
 
 ### 要做什么 
 创建 `f:\TradingPlatform\ppro8-feed-hub\crossed_market_monitor.py`，包含： 
 - 参数解析（--file, --interval, --redis-host/port/db/password, --key-prefix） 
 - 白名单加载（复用 l1_quote_writer.py 的 load_symbols 逻辑） 
 - Redis 连接 + ping 验证 
 - 信号处理（Ctrl+C 优雅退出） 
 - 主循环骨架（每 interval 秒轮询一次，暂时只打印 "轮询中..."） 
 
 ### 代码片段 
 
 ```python 
 """ 
 Crossed Market Monitor — 实时监测 bid > ask 股票 
 数据来源: Redis ppro8:l1:{symbol} Hash (由 ppro8_feed_hub.py 写入) 
 """ 
 
 import os 
 import sys 
 import time 
 import signal 
 import argparse 
 import datetime 
 from typing import Optional 
 
 try: 
     import redis 
     HAS_REDIS = True 
 except ImportError: 
     HAS_REDIS = False 
     print("错误: pip install redis") 
     sys.exit(1) 
 
 # ── 参数 ── 
 parser = argparse.ArgumentParser(description='Crossed Market Monitor (bid > ask)') 
 parser.add_argument('--file',           type=str, required=True, help='股票白名单 txt') 
 parser.add_argument('--interval',       type=float, default=0.2, help='轮询间隔秒(默认0.2)') 
 parser.add_argument('--redis-host',     type=str, default=os.getenv('REDIS_HOST', '127.0.0.1')) 
 parser.add_argument('--redis-port',     type=int, default=int(os.getenv('REDIS_PORT', '6379'))) 
 parser.add_argument('--redis-db',       type=int, default=0) 
 parser.add_argument('--redis-password', type=str, default=os.getenv('REDIS_PASSWORD', None)) 
 parser.add_argument('--key-prefix',     type=str, default='ppro8') 
 args = parser.parse_args() 
 
 PFX = args.key_prefix 
 _stop = False 
 
 def _handle_signal(signum, _frame): 
     global _stop 
     _stop = True 
 
 signal.signal(signal.SIGINT, _handle_signal) 
 signal.signal(signal.SIGTERM, _handle_signal) 
 
 def _ts() -> str: 
     return datetime.datetime.now().strftime('%H:%M:%S') 
 
 # ── 白名单 ── 
 def load_symbols() -> list: 
     path = args.file 
     if not os.path.exists(path): 
         print(f"白名单文件不存在: {path}") 
         sys.exit(1) 
     for enc in ('utf-8-sig', 'utf-8', 'gbk'): 
         try: 
             with open(path, 'r', encoding=enc) as f: 
                 syms = [ 
                     line.strip().split(',')[0].strip().upper() 
                     for line in f 
                     if line.strip() and not line.startswith('#') 
                 ] 
             print(f"白名单: {path}  {len(syms)} 只") 
             return syms 
         except UnicodeDecodeError: 
             continue 
     print(f"无法识别编码: {path}") 
     sys.exit(1) 
 
 # ── Redis ── 
 _redis_client: Optional[redis.Redis] = None 
 
 def get_redis() -> redis.Redis: 
     global _redis_client 
     if _redis_client is None: 
         _redis_client = redis.Redis( 
             host=args.redis_host, port=args.redis_port, db=args.redis_db, 
             password=args.redis_password, decode_responses=True, 
         ) 
     return _redis_client 
 
 # ── 主循环 ── 
 def main(): 
     symbols = load_symbols() 
     r = get_redis() 
     try: 
         r.ping() 
         print(f"[{_ts()}] Redis 连接成功") 
     except Exception as e: 
         print(f"[{_ts()}] Redis 连接失败: {e}") 
         sys.exit(1) 
 
     print(f"[{_ts()}] 监测中，间隔 {args.interval}s，按 Ctrl+C 停止...") 
     round_num = 0 
     while not _stop: 
         round_num += 1 
         print(f"[{_ts()}] 第{round_num}轮轮询 {len(symbols)} 只") 
         time.sleep(args.interval) 
 
     print(f"\n[{_ts()}] 已停止") 
 
 if __name__ == '__main__': 
     main() 
 ``` 
 
 ### 如何验证 
 
 ```powershell 
 cd f:\TradingPlatform\ppro8-feed-hub 
 python crossed_market_monitor.py --file BL.txt --interval 1 
 ``` 
 
 ### DoD 
 - 启动后打印白名单数量、Redis 连接成功 
 - 每秒打印一轮轮询日志 
 - Ctrl+C 优雅退出，打印"已停止" 
 
 ### Git 
 
 ```powershell 
 git add crossed_market_monitor.py 
 git commit -m "feat: crossed market monitor - step1 框架+Redis连接" 
 ``` 
 
 --- 
 
 ## Step 2: 实现 crossed market 检测 + 终端告警 
 
 ### 要做什么 
 在主循环中批量读取 Redis L1 数据，检测 bid > ask，状态变化时打印告警。 
 
 ### 代码片段（替换主循环部分） 
 
 ```python 
 # ── 检测状态 ── 
 # key: symbol, value: {'since': float, 'bid': float, 'ask': float} 
 _crossed_state = {} 
 
 def fetch_and_check(r: redis.Redis, symbols: list): 
     """批量读取 L1，检测 bid > ask，状态变化时打印。""" 
     try: 
         pipe = r.pipeline(transaction=False) 
         for sym in symbols: 
             pipe.hgetall(f"{PFX}:l1:{sym}") 
         raws = pipe.execute() 
     except Exception as e: 
         print(f"[{_ts()}] Redis 读取失败: {e}") 
         return 
 
     now = time.time() 
     currently_crossed = set() 
 
     for sym, raw in zip(symbols, raws): 
         if not raw: 
             continue 
         try: 
             bid = float(raw['bid']) if raw.get('bid') else None 
             ask = float(raw['ask']) if raw.get('ask') else None 
         except (ValueError, TypeError): 
             continue 
         if bid is None or ask is None: 
             continue 
 
         if bid > ask: 
             currently_crossed.add(sym) 
             if sym not in _crossed_state: 
                 # 新出现 crossed 
                 _crossed_state[sym] = {'since': now, 'bid': bid, 'ask': ask} 
                 spread = bid - ask 
                 print(f"[{_ts()}] ⚠ CROSSED: {sym:<6}  " 
                       f"bid={bid:.4f}  ask={ask:.4f}  spread={spread:+.4f}") 
 
     # 检查恢复 
     recovered = [s for s in _crossed_state if s not in currently_crossed] 
     for sym in recovered: 
         info = _crossed_state.pop(sym) 
         duration = now - info['since'] 
         print(f"[{_ts()}] ✓ RECOVERED: {sym:<6}  持续 {duration:.1f}s") 
 
 # ── 主循环(替换 Step 1 的) ── 
 def main(): 
     symbols = load_symbols() 
     r = get_redis() 
     try: 
         r.ping() 
         print(f"[{_ts()}] Redis 连接成功") 
     except Exception as e: 
         print(f"[{_ts()}] Redis 连接失败: {e}") 
         sys.exit(1) 
 
     print(f"[{_ts()}] 监测 {len(symbols)} 只，间隔 {args.interval}s，Ctrl+C 停止...") 
     while not _stop: 
         fetch_and_check(r, symbols) 
         time.sleep(args.interval) 
 
     # 退出汇总 
     if _crossed_state: 
         print(f"\n[{_ts()}] 退出时仍有 {len(_crossed_state)} 只 crossed:") 
         for sym, info in _crossed_state.items(): 
             print(f"  {sym}  bid={info['bid']:.4f}  ask={info['ask']:.4f}  " 
                   f"持续 {time.time() - info['since']:.1f}s") 
     print(f"[{_ts()}] 已停止") 
 
 if __name__ == '__main__': 
     main() 
 ``` 
 
 ### 如何验证 
 
 ```powershell 
 # 终端1: 确保 ppro8_feed_hub.py 在运行 
 # 终端2: 
 python crossed_market_monitor.py --file BL.txt --interval 0.2 
 ``` 
 
 手动模拟（如果盘中没有 crossed 情况）： 
 ```powershell 
 # 终端3: 手动写一个 crossed 数据到 Redis 
 python -c "import redis; r=redis.Redis(decode_responses=True); r.hset('ppro8:l1:TEST', mapping={'bid':'10.05','ask':'10.02','last':'10.03','ts':'1700000000'})" 
 ``` 
 
 确认监测脚本打印 `⚠ CROSSED: TEST`，然后修复： 
 ```powershell 
 python -c "import redis; r=redis.Redis(decode_responses=True); r.hset('ppro8:l1:TEST', mapping={'bid':'10.01','ask':'10.02','last':'10.03','ts':'1700000001'})" 
 ``` 
 
 确认打印 `✓ RECOVERED: TEST`。 
 
 ### DoD 
 - 检测到 bid > ask 时打印 `⚠ CROSSED` 告警（含 symbol, bid, ask, spread） 
 - 恢复时打印 `✓ RECOVERED`（含持续时间） 
 - 同一股票持续 crossed 不重复刷屏 
 - 退出时打印仍在 crossed 的股票汇总 
 
 ### Git 
 
 ```powershell 
 git add crossed_market_monitor.py 
 git commit -m "feat: crossed market monitor - step2 检测逻辑+终端告警" 
 ``` 
 
 --- 
 
 ## Step 3: PostgreSQL 写入 
 
 ### 要做什么 
 - 添加 DB 连接参数（复用环境变量模式） 
 - 建表 `market_data.crossed_market_alert` 
 - crossed 时 INSERT，recovered 时 UPDATE 
 
 ### 代码片段（新增部分） 
 
 ```python 
 try: 
     import psycopg2 
     import psycopg2.extras 
     HAS_PSYCOPG2 = True 
 except ImportError: 
     HAS_PSYCOPG2 = False 
     print("警告: pip install psycopg2-binary (DB写入不可用)") 
 
 # 参数新增 
 parser.add_argument('--table', type=str, default='market_data.crossed_market_alert') 
 
 DB_CONFIG = { 
     'host':     os.getenv('DB_HOST', 'localhost'), 
     'port':     int(os.getenv('DB_PORT', '5432')), 
     'dbname':   os.getenv('DB_NAME', 'ppro8_market_data'), 
     'user':     os.getenv('DB_USER', 'postgres'), 
     'password': os.getenv('DB_PASSWORD', 'postgres'), 
     'connect_timeout': 10, 
 } 
 
 CREATE_TABLE_SQL = """ 
 CREATE SCHEMA IF NOT EXISTS market_data; 
 CREATE TABLE IF NOT EXISTS {table} ( 
     id            BIGSERIAL PRIMARY KEY, 
     symbol        VARCHAR(20) NOT NULL, 
     bid           NUMERIC(20,8) NOT NULL, 
     ask           NUMERIC(20,8) NOT NULL, 
     spread        NUMERIC(20,8) NOT NULL, 
     detected_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(), 
     recovered_at  TIMESTAMPTZ, 
     duration_sec  NUMERIC(10,2) 
 ); 
 CREATE INDEX IF NOT EXISTS idx_crossed_symbol_detected 
     ON {table} (symbol, detected_at DESC); 
 """ 
 
 _db_conn = None 
 
 def get_db_conn(): 
     global _db_conn 
     if _db_conn is not None: 
         try: 
             if not _db_conn.closed: 
                 _db_conn.cursor().execute('SELECT 1') 
                 return _db_conn 
         except Exception: 
             try: _db_conn.close() 
             except: pass 
             _db_conn = None 
     if not HAS_PSYCOPG2: 
         return None 
     try: 
         _db_conn = psycopg2.connect(**DB_CONFIG) 
         _db_conn.autocommit = True 
         return _db_conn 
     except Exception as e: 
         print(f"[{_ts()}] DB 连接失败: {e}") 
         return None 
 
 def ensure_table(conn): 
     try: 
         with conn.cursor() as cur: 
             cur.execute(CREATE_TABLE_SQL.format(table=args.table)) 
         print(f"[{_ts()}] 表已就绪: {args.table}") 
     except Exception as e: 
         print(f"[{_ts()}] 建表失败: {e}") 
 
 # _crossed_state 改为存 db_id 以便 UPDATE 
 # key: symbol, value: {'since': float, 'bid': float, 'ask': float, 'db_id': int|None} 
 
 def db_insert_crossed(conn, sym: str, bid: float, ask: float, spread: float) -> Optional[int]: 
     if conn is None: 
         return None 
     try: 
         with conn.cursor() as cur: 
             cur.execute( 
                 f"INSERT INTO {args.table} (symbol, bid, ask, spread) " 
                 f"VALUES (%s, %s, %s, %s) RETURNING id", 
                 (sym, bid, ask, spread) 
             ) 
             return cur.fetchone()[0] 
     except Exception as e: 
         print(f"[{_ts()}] DB INSERT 失败: {e}") 
         return None 
 
 def db_update_recovered(conn, db_id: int, duration: float): 
     if conn is None or db_id is None: 
         return 
     try: 
         with conn.cursor() as cur: 
             cur.execute( 
                 f"UPDATE {args.table} SET recovered_at=NOW(), duration_sec=%s WHERE id=%s", 
                 (round(duration, 2), db_id) 
             ) 
     except Exception as e: 
         print(f"[{_ts()}] DB UPDATE 失败: {e}") 
 ``` 
 
 然后在 `fetch_and_check` 中： 
 - 新 crossed 时调用 `db_insert_crossed`，存 db_id 到 `_crossed_state[sym]['db_id']` 
 - recovered 时调用 `db_update_recovered` 
 
 ### 如何验证 
 
 ```powershell 
 python crossed_market_monitor.py --file BL.txt --interval 0.2 
 ``` 
 
 手动触发 crossed 后查询 DB： 
 ```powershell 
 psql -U postgres -d ppro8_market_data -c "SELECT * FROM market_data.crossed_market_alert ORDER BY detected_at DESC LIMIT 5;" 
 ``` 
 
 ### DoD 
 - crossed 事件写入 DB，含 symbol/bid/ask/spread/detected_at 
 - recovered 后该行被 UPDATE，recovered_at 和 duration_sec 有值 
 - DB 不可用时不影响终端告警功能（降级运行） 
 
 ### Git 
 
 ```powershell 
 git add crossed_market_monitor.py 
 git commit -m "feat: crossed market monitor - step3 PostgreSQL写入" 
 ``` 
 
 --- 
 
 ## Step 4: 统计汇总 
 
 ### 要做什么 
 - 新增 `--summary-interval` 参数（默认 30s） 
 - 每 N 秒打印一次：当前 crossed 数量、本次运行总检测次数 
 - 退出时打印总结 
 
 ### 代码片段 
 
 ```python 
 parser.add_argument('--summary-interval', type=float, default=30.0, help='汇总打印间隔秒') 
 
 # 在主循环中 
 _total_crossed_count = 0 
 _last_summary = time.time() 
 
 # fetch_and_check 中新 crossed 时: 
 _total_crossed_count += 1 
 
 # 主循环每轮末尾: 
 if time.time() - _last_summary >= args.summary_interval: 
     print(f"[{_ts()}] 📊 汇总: 当前crossed={len(_crossed_state)}  " 
           f"累计检测={_total_crossed_count}次") 
     _last_summary = time.time() 
 ``` 
 
 ### 如何验证 
 
 ```powershell 
 python crossed_market_monitor.py --file BL.txt --interval 0.2 --summary-interval 10 
 ``` 
 
 等 10 秒后看到汇总打印。 
 
 ### DoD 
 - 每 summary-interval 秒打印一次统计 
 - 退出时打印总结统计 
 - 不影响已有功能 
 
 ### Git 
 
 ```powershell 
 git add crossed_market_monitor.py 
 git commit -m "feat: crossed market monitor - step4 统计汇总" 
 ``` 
 
 --- 
 
 ## 最终文件清单 
 
 | 文件 | 操作 | 
 |------|------| 
 | `crossed_market_monitor.py` | 新建 | 
 | `ppro8_feed_hub.py` | 不修改 | 
 | `l1_quote_writer.py` | 不修改 | 
 
 ## 使用方式 
 
 ```powershell 
 python crossed_market_monitor.py --file BL.txt 
 python crossed_market_monitor.py --file BL.txt --interval 0.1 --summary-interval 60 
 ```