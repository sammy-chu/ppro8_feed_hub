# 开发步骤 - 订单簿回放 Web 版 (l2_book_replay_api.py + 前端页面)

## 目标

Web 版历史订单簿回放:后端 Flask 一次性返回区间全部帧 JSON,浏览器端按相邻帧真实时间差 ×
倍速播放,支持播放/暂停/单步/拖动进度/倍速。纯读 `market_data.l2_order_book_tr`,
不写任何表、不碰 Redis/PPro8。

## 架构

```
浏览器 public/l2-book-replay.html  ──GET /api/replay/symbols──▶ 填充下拉
                                   ──GET /api/replay/frames──▶ 一次性拿全部帧
                                   浏览器端 setTimeout 控制播放/拖动/倍速
后端 l2_book_replay_api.py (Flask, 端口 8090)  纯读
PostgreSQL market_data.l2_order_book_tr
```

## 涉及文件（均为新增）
- `l2_book_replay_api.py`（后端服务）
- `public/l2-book-replay.html`（前端单页）
- 不改动任何现有文件

## 决定
- 独立服务、独立端口 8090（与 K 线服务解耦）
- 预加载整段为 JSON，浏览器端播放
- 绑 `0.0.0.0` 无鉴权（仅限可信内网）——⚠️ 该端口无认证，勿暴露到公网
- DB 默认 `DB_HOST=localhost`（TR 表所在库），与 CLI 版一致

---

## Step 0 — Git 准备

**要做什么**
```bash
cd f:\TradingPlatform\ppro8-feed-hub
git status
git checkout -b feat/l2-book-replay-web
```
**如何验证**：`git branch --show-current` 显示 `feat/l2-book-replay-web`。
**DoD**：干净状态、已在新分支；失败可 `git checkout main && git branch -D feat/l2-book-replay-web`。

---

## Step 1 — 后端骨架 + /health

**要做什么**
新建 `l2_book_replay_api.py`：

```python
#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
l2_book_replay_api.py — 历史订单簿回放 Web 服务
纯读 market_data.l2_order_book_tr，返回区间全部帧 JSON + 静态回放页面。
端点:
    GET /  /replay                    回放页面
    GET /api/replay/symbols[?date=]   股票列表
    GET /api/replay/frames?symbol&start&end&levels
    GET /health
用法: python l2_book_replay_api.py --port 8090
依赖: pip install flask psycopg2-binary
⚠️ 绑 0.0.0.0 无鉴权，仅限可信内网。
"""
import os, sys, json, argparse
from datetime import datetime, date
from decimal import Decimal
from typing import List, Dict

try:
    import psycopg2, psycopg2.extras
except ImportError:
    print("错误: pip install psycopg2-binary"); sys.exit(1)
try:
    from flask import Flask, request
except ImportError:
    print("错误: pip install flask"); sys.exit(1)

parser = argparse.ArgumentParser(description='历史订单簿回放 Web 服务')
parser.add_argument('--host', type=str, default='0.0.0.0')
parser.add_argument('--port', type=int, default=8090)
parser.add_argument('--debug', action='store_true')
parser.add_argument('--table', type=str, default='market_data.l2_order_book_tr')
parser.add_argument('--max-frames', type=int, default=20000, help='单次请求最大帧数保护')
parser.add_argument('--db-host', type=str, default=os.getenv('DB_HOST', 'localhost'))
parser.add_argument('--db-port', type=int, default=int(os.getenv('DB_PORT', '5432')))
parser.add_argument('--db-name', type=str, default=os.getenv('DB_NAME', 'ppro8_market_data'))
parser.add_argument('--db-user', type=str, default=os.getenv('DB_USER', 'postgres'))
parser.add_argument('--db-pass', type=str, default=os.getenv('DB_PASSWORD', 'postgres'))
api_args = parser.parse_args()

DB_CONFIG = {'host': api_args.db_host, 'port': api_args.db_port, 'dbname': api_args.db_name,
             'user': api_args.db_user, 'password': api_args.db_pass, 'connect_timeout': 10}
TABLE = api_args.table
app = Flask(__name__, static_folder='public', static_url_path='/public')

def get_conn():
    try:
        conn = psycopg2.connect(**DB_CONFIG); conn.autocommit = True; return conn
    except Exception as e:
        app.logger.warning("DB 连接失败: %s", e); return None

def _json_serial(obj):
    if isinstance(obj, (datetime, date)): return obj.isoformat()
    if isinstance(obj, Decimal): return float(obj)
    raise TypeError(f"Type {type(obj)} not serializable")

def _json(payload, status=200):
    return app.response_class(json.dumps(payload, default=_json_serial),
                              status=status, mimetype='application/json')

@app.route('/health')
def health():
    conn = get_conn(); ok = conn is not None
    if conn: conn.close()
    return _json({'status': 'ok' if ok else 'degraded', 'db': ok,
                  'table': TABLE, 'time': datetime.now().isoformat()})

if __name__ == '__main__':
    print(f"L2 Book Replay API on {api_args.host}:{api_args.port}  "
          f"DB={DB_CONFIG['host']}/{DB_CONFIG['dbname']}  table={TABLE}")
    app.run(host=api_args.host, port=api_args.port, debug=api_args.debug, threaded=True)
```

**如何验证**
```bash
python -m py_compile l2_book_replay_api.py
python l2_book_replay_api.py --port 8090
# 另开一个终端:
curl http://127.0.0.1:8090/health
```
**DoD**：编译通过；`/health` 返回 `{"status":"ok","db":true,...}`（db 为 true 说明连上了正确的库）。

---

## Step 2 — /api/replay/symbols

**要做什么**
在入口 `if __name__` 之前加：
```python
@app.route('/api/replay/symbols')
def symbols():
    d = request.args.get('date')  # 可选 'YYYY-MM-DD'；默认当天，避免全表扫描
    conn = get_conn()
    if conn is None: return _json({'error': 'DB connection failed'}, 503)
    try:
        with conn.cursor() as cur:
            if d:
                cur.execute(f"SELECT DISTINCT symbol FROM {TABLE} "
                            f"WHERE snapshot_at::date = %s ORDER BY symbol", (d,))
            else:
                cur.execute(f"SELECT DISTINCT symbol FROM {TABLE} "
                            f"WHERE snapshot_at::date = CURRENT_DATE ORDER BY symbol")
            syms = [r[0] for r in cur.fetchall()]
    except Exception as e:
        return _json({'error': f'query failed: {e}'}, 500)
    finally:
        conn.close()
    return _json({'symbols': syms, 'count': len(syms)})
```

**如何验证**
```bash
curl "http://127.0.0.1:8090/api/replay/symbols"
curl "http://127.0.0.1:8090/api/replay/symbols?date=2026-07-27"
```
**DoD**：返回 `{"symbols":[...],"count":N}`；带 date 时为该日有数据的股票。默认只扫当天分区，不会全表扫。

---

## Step 3 — /api/replay/frames（含帧数保护）

**要做什么**
加载与分帧函数 + 端点：
```python
def load_frames(conn, symbol, start, end, levels) -> List[Dict]:
    sql = (f"SELECT snapshot_at, side, level, price, volume, mmid_count, l1_bid, l1_ask "
           f"FROM {TABLE} WHERE symbol=%s AND snapshot_at BETWEEN %s AND %s "
           f"AND level <= %s ORDER BY snapshot_at, side, level")
    frames: List[Dict] = []; cur_ts = None; frame = None
    with conn.cursor() as cur:
        cur.execute(sql, (symbol, start, end, levels))
        for ts, side, lv, price, vol, mmids, l1b, l1a in cur:
            if ts != cur_ts:
                frame = {'ts': ts.isoformat(),
                         'l1_bid': float(l1b) if l1b is not None else None,
                         'l1_ask': float(l1a) if l1a is not None else None,
                         'bids': [], 'asks': []}
                frames.append(frame); cur_ts = ts
            row = {'level': int(lv), 'price': float(price),
                   'vol': int(vol), 'mmid_count': int(mmids)}
            (frame['bids'] if side == 'bid' else frame['asks']).append(row)
    for f in frames:
        f['bids'].sort(key=lambda r: r['level'])
        f['asks'].sort(key=lambda r: r['level'])
    return frames

@app.route('/api/replay/frames')
def frames():
    symbol = (request.args.get('symbol') or '').strip().upper()
    start = request.args.get('start'); end = request.args.get('end')
    levels = request.args.get('levels', 10, type=int)
    if not symbol or not start or not end:
        return _json({'error': 'symbol, start, end are required'}, 400)
    conn = get_conn()
    if conn is None: return _json({'error': 'DB connection failed'}, 503)
    try:
        with conn.cursor() as cur:
            cur.execute(f"SELECT count(DISTINCT snapshot_at) FROM {TABLE} "
                        f"WHERE symbol=%s AND snapshot_at BETWEEN %s AND %s",
                        (symbol, start, end))
            n = cur.fetchone()[0]
        if n == 0:
            return _json({'symbol': symbol, 'count': 0, 'frames': []})
        if n > api_args.max_frames:
            return _json({'error': f'帧数 {n} 超过上限 {api_args.max_frames}，请缩小时间范围'}, 413)
        data = load_frames(conn, symbol, start, end, levels)
    except Exception as e:
        return _json({'error': f'query failed: {e}'}, 500)
    finally:
        conn.close()
    return _json({'symbol': symbol, 'count': len(data), 'frames': data})
```

**如何验证**
```bash
curl "http://127.0.0.1:8090/api/replay/frames?symbol=AKBNK.TR&start=2026-07-27%2014:00:00&end=2026-07-27%2014:02:00&levels=10"
```
**DoD**：返回 `{"count":N,"frames":[{ts,l1_bid,l1_ask,bids:[...],asks:[...]}...]}`；超大区间返回 413 + 提示；空区间返回 `count:0`。帧数与 SQL 一致。

---

## Step 4 — 页面路由 + 前端骨架

**要做什么**
1. 后端加路由：
```python
@app.route('/')
@app.route('/replay')
def replay_page():
    return app.send_static_file('l2-book-replay.html')
```
2. 新建 `public/l2-book-replay.html`（先放最小骨架，验证能被服务）：
```html
<!DOCTYPE html>
<html lang="zh"><head><meta charset="utf-8"><title>订单簿回放</title></head>
<body>
  <h3>订单簿回放</h3>
  <div id="status"></div>
  <script>
    fetch('/health').then(r=>r.json())
      .then(j=>document.getElementById('status').textContent = 'health: '+JSON.stringify(j));
  </script>
</body></html>
```

**如何验证**：浏览器打开 `http://127.0.0.1:8090/`，页面显示 health JSON。
**DoD**：页面被 Flask 正确返回，且前端能成功调后端接口（跨端/同源验证通过）。

---

## Step 5 — 前端：加载表单 + 拉帧 + 静态渲染 + 手动控制

**要做什么**
把 `public/l2-book-replay.html` 替换为完整页面（本步先实现加载、渲染、单步、拖动；**自动播放放到 Step 6**）：
```html
<!DOCTYPE html>
<html lang="zh"><head><meta charset="utf-8"><title>订单簿回放</title>
<style>
  body{font-family:Consolas,monospace;background:#0d1117;color:#e6edf3;margin:0;padding:10px}
  #controls,#playbar{margin-bottom:8px}
  input,select,button{background:#161b22;color:#e6edf3;border:1px solid #30363d;padding:3px 6px}
  #header{margin:6px 0;font-weight:bold}
  .row{display:flex;align-items:center;gap:8px;height:16px;line-height:16px;white-space:pre}
  .ask{color:#ff7b72}.bid{color:#7ee787}.mid{color:#8b949e;margin:4px 0}
  .bar{display:inline-block;height:11px}.bar-ask{background:#da3633}.bar-bid{background:#238636}
  #seek{width:420px;vertical-align:middle}
</style></head>
<body>
  <div id="controls">
    symbol <select id="symbol"></select>
    start <input id="start" size="20" placeholder="2026-07-27 14:00:00">
    end <input id="end" size="20" placeholder="2026-07-27 14:02:00">
    levels <input id="levels" type="number" value="10" style="width:52px">
    <button id="load">加载</button>
    <span id="status"></span>
  </div>
  <div id="playbar">
    <button id="play">▶</button>
    <button id="stepBack">⏮</button>
    <button id="stepFwd">⏭</button>
    speed <select id="speed"><option>1</option><option>2</option><option selected>5</option><option>10</option></select>x
    <input id="seek" type="range" min="0" value="0">
    <span id="frameInfo"></span>
  </div>
  <div id="header"></div>
  <div id="ladder"></div>
<script>
let frames = [], idx = 0, maxVol = 1;
const $ = id => document.getElementById(id);
const setStatus = s => $('status').textContent = s;

async function loadSymbols(){
  try{
    const j = await (await fetch('/api/replay/symbols')).json();
    $('symbol').innerHTML = (j.symbols||[]).map(s=>`<option>${s}</option>`).join('');
  }catch(e){ setStatus('symbols 加载失败'); }
}
async function loadFrames(){
  const sym=$('symbol').value, start=$('start').value, end=$('end').value, levels=$('levels').value||10;
  if(!sym||!start||!end){ setStatus('请填 symbol/start/end'); return; }
  setStatus('加载中...');
  const url=`/api/replay/frames?symbol=${encodeURIComponent(sym)}&start=${encodeURIComponent(start)}&end=${encodeURIComponent(end)}&levels=${levels}`;
  const j = await (await fetch(url)).json();
  if(j.error){ setStatus('错误: '+j.error); return; }
  frames = j.frames||[];
  if(!frames.length){ setStatus('区间内无数据'); return; }
  maxVol = 1;
  for(const f of frames){ for(const b of f.bids) maxVol=Math.max(maxVol,b.vol);
                          for(const a of f.asks) maxVol=Math.max(maxVol,a.vol); }
  idx = 0; $('seek').max = frames.length-1; $('seek').value = 0;
  setStatus(`载入 ${frames.length} 帧`); render();
}
function bar(vol,cls){ const w=Math.round(180*vol/maxVol);
  return `<span class="bar ${cls}" style="width:${w}px"></span>`; }
function fmt(n,w){ return String(n).padStart(w); }
function render(){
  const f = frames[idx]; if(!f) return;
  const spread=(f.l1_ask!=null&&f.l1_bid!=null)?(f.l1_ask-f.l1_bid).toFixed(4):'-';
  $('header').innerHTML = `${$('symbol').value}　${f.ts}　帧 ${idx+1}/${frames.length}　spread=${spread}`;
  let h='';
  for(const a of f.asks.slice().reverse())
    h+=`<div class="row ask">ASK ${fmt(a.level,2)} ${a.price.toFixed(4)} ${fmt(a.vol,8)} (${a.mmid_count}) ${bar(a.vol,'bar-ask')}</div>`;
  h+=`<div class="mid">──  L1 ${f.l1_bid??'-'} / ${f.l1_ask??'-'}　spread ${spread}  ──</div>`;
  for(const b of f.bids)
    h+=`<div class="row bid">BID ${fmt(b.level,2)} ${b.price.toFixed(4)} ${fmt(b.vol,8)} (${b.mmid_count}) ${bar(b.vol,'bar-bid')}</div>`;
  $('ladder').innerHTML = h;
  $('seek').value = idx; $('frameInfo').textContent = `${idx+1}/${frames.length}`;
}
$('load').onclick = loadFrames;
$('stepFwd').onclick = ()=>{ if(idx<frames.length-1){idx++;render();} };
$('stepBack').onclick = ()=>{ if(idx>0){idx--;render();} };
$('seek').oninput = e=>{ idx=parseInt(e.target.value)||0; render(); };
loadSymbols();
</script>
</body></html>
```

**如何验证**
浏览器打开 `http://127.0.0.1:8090/`：选股票、填 start/end、点"加载"→ 显示阶梯；拖动进度条/点单步 → 阶梯随帧变化。抽一帧与 Step 3 的 curl JSON 核对数据一致。

**DoD**：能加载并渲染阶梯（ASK 在上、BID 在下、价差正确、量条比例合理）；单步、拖动进度可用；错误/空区间有提示。

---

## Step 6 — 前端：自动播放引擎（真实间隔 + 倍速）

**要做什么**
在 `<script>` 里追加播放逻辑，并把 play 按钮接上：
```javascript
let playing=false, timer=null;
function scheduleNext(){
  if(!playing) return;
  if(idx >= frames.length-1){ stop(); return; }
  const speed = parseFloat($('speed').value)||1;
  let dt = (new Date(frames[idx+1].ts) - new Date(frames[idx].ts))/1000/speed;
  dt = Math.max(0, Math.min(dt, 5));          // maxGap=5s，截断长空档
  timer = setTimeout(()=>{ idx++; render(); scheduleNext(); }, dt*1000);
}
function play(){ if(playing||!frames.length) return;
  if(idx>=frames.length-1) idx=0;             // 播完再点从头开始
  playing=true; $('play').textContent='⏸'; scheduleNext(); }
function stop(){ playing=false; $('play').textContent='▶'; if(timer){clearTimeout(timer);timer=null;} }

$('play').onclick = ()=> playing?stop():play();
// 单步/拖动时若在播放，先停下
['stepFwd','stepBack'].forEach(id=>{ const old=$(id).onclick; $(id).onclick=()=>{stop();old();}; });
$('seek').addEventListener('input', stop);
```

**如何验证**
加载数据后点 ▶：阶梯按真实节奏推进；切 speed(1/5/10) 节奏明显变化；▶/⏸ 可切换；播放中拖动进度会暂停；播到末尾自动停。

**DoD**：自动播放按相邻帧真实时间差×倍速推进；暂停/继续/倍速/拖动协同正常；长空档被 5s 截断。

---

## Step 7 — 打磨与边界

**要做什么**
- 数字/价格右对齐美观（已用 padStart）；`price.toFixed` 位数可按需调。
- 边界确认不崩：空区间、单帧（无 next，`scheduleNext` 直接 stop）、单边缺失（bids/asks 为空，循环跳过）。
- 时区说明：页面标注 `snapshot_at 为 UTC`；start/end 也按 UTC 理解（或后续加本地转换）。
- 后端启动横幅打印 DB/table/端口，便于确认连对了库。

**如何验证**：分别试空区间、极短区间(单帧)、正常区间；确认无 JS 报错(F12 控制台干净)、无后端异常。
**DoD**：三类边界均不报错；时区提示可见；控制台无错误。

---

## Step 8 — 提交

**要做什么**
```bash
python -m py_compile l2_book_replay_api.py
git add l2_book_replay_api.py public/l2-book-replay.html
git commit -m "feat: 新增订单簿回放Web(l2_book_replay_api + 前端页面,预加载+浏览器端播放)"
```
**如何验证**：`git log --oneline -1` 有提交；`git status` 干净。
**DoD**：编译通过、页面可完整回放；已提交；未改动任何现有文件；`start_all.py` 未改（按需手动运行）。

**交付后运行**
```bash
python l2_book_replay_api.py --port 8090
# 浏览器: http://<本机IP>:8090/
```

---

## 失败回滚
两个新增文件、后端只读一张表、不写数据、不连 Redis/PPro8，对现有系统零影响。任一步失败：
```bash
git checkout -- l2_book_replay_api.py public/l2-book-replay.html
# 或
git checkout main && git branch -D feat/l2-book-replay-web
```

## 注意点
- ⚠️ 端口 8090 无鉴权且绑 0.0.0.0，仅限可信内网，勿暴露公网。
- `DB_HOST` 必须指向有 `l2_order_book_tr` 的库（TR 表在 localhost），可用环境变量覆盖。
- `--max-frames`(默认20000) 防止一次拉取过大 JSON；整段交易日建议分段回放。
- 只能回放已落库部分（book 采样约 1 秒一帧、仅记录 L1 中间价 ±3%/$5 内前 N 档）。
- 时间戳为 UTC，前端与传参都按 UTC；如需本地时区可后续加 `--tz`/前端转换。
