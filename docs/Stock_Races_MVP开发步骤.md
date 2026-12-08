# Stock Races 股票竞速排行榜：MVP 开发步骤

## 1. 目标与范围

在现有 PPro8 → Redis 行情链路上，增加一个独立的当日涨幅竞速榜：读取 BL 白名单，每 5 秒计算一次，展示前 20 名的最新价、涨幅、上一次完整股票池排名及变化，并提供位置过渡动画。MVP 不增加 PPro8 订阅、不写 PostgreSQL、不保存跨进程排名历史。

**现有依据：** `ppro8_feed_hub.py` 将 GetLv1 数据写入 `ppro8:lv1:{symbol}`；`volume_query_stats.py` 将 `ClosePrice` 解析成 `close`、使用 Unix 秒写入 `ts`；`ohlc_writer_hub.py` 将 `close` 作为前收盘价计算涨幅。Dashboard 是 Vite + React + TypeScript。务必用实际行情核对 ClosePrice 的业务含义，尤其是盘前、盘后和交易日切换。

**重要限制：** Hub 使用 HSET 更新非空字段，缺失字段不会清除旧值，`ts` 也不证明每个字段都在本次更新；因此 MVP 依赖上游快照字段完整，不能声称逐字段新鲜或交易日一致。订阅轮询可能慢于 5 秒，5 秒只是榜单计算频率，不保证行情 5 秒更新。排名仅覆盖白名单中数据有效的股票，不能代表全市场。

## 2. Git 与环境准备

### 要做什么

当前工作区已有未提交和未跟踪文件，**不要执行 `git reset --hard`、`git clean`、覆盖或 stash 他人工作**。建议由当前 HEAD 建立独立 worktree；它不会自动包含主工作区未提交的修改，开发前应核对所需 Hub 修改是否已合入基线。若必须依赖未提交修改，先由使用者选择如何保存和移植，不能静默丢弃。

在 PowerShell 中执行：

```powershell
git status --short
git log -1 --oneline
git worktree add -b codex/stock-races-mvp ..\ppro8_stock_races HEAD
Set-Location ..\ppro8_stock_races
git status --short
python --version
node --version
npm --version
```

之后每步开始前运行 `git status --short`。每步通过验证后只提交该步文件；若失败，先检查 `git diff`，在确认该 worktree 中只有本步骤的变更后，可对**该步骤的指定文件**执行 `git restore -- <文件>`，新建文件手动检查后再删除。已提交步骤可用新提交修复；不要对共享工作区进行全局重置。

### 如何验证

`git status --short` 无输出；`git branch --show-current` 为 `codex/stock-races-mvp`。确认独立目录与预期基线一致。

### DoD

独立工作区干净，原工作区改动保留；Python、Node 可用。每一步的提交均以干净工作区开始。

## 3. 步骤一：核对真实数据契约

### 要做什么

先确认 Redis 地址、白名单格式、价格和时间字段；只读检查，不修改运行中的 Hub。将下方股票代码替换成实际白名单中的代码。

```powershell
Get-Content BL.txt -TotalCount 5
redis-cli -h 127.0.0.1 -p 6379 HGETALL 'ppro8:lv1:AAPL.BL'
redis-cli -h 127.0.0.1 -p 6379 GET 'ppro8:hub:heartbeat'
```

确认 `last`、`close`、`volume`、`ts` 的实际含义、单位和更新间隔；核对 `close` 在盘前/盘中/盘后及跨交易日是否为期望的前收盘价。核对 `BL.txt` 的每行格式；下文代码按“每行首个空白分隔字段是代码，支持空行及 # 注释”读取。如果实际格式不同，应先修改读取函数并验证。Redis 不在本机时替换地址；认证使用环境提供的安全配置，勿将密码写进命令历史或文档。

### 如何验证

连续多次读取同一个真实标的，检查 `ts`、价格和成交量；对照 PPro8 界面检查 `close` 和涨幅。确认主机时间准确。

### DoD

确认字段和白名单格式适用；否则先解决数据契约，不进入实盘榜单验证。该步骤不修改代码，无需提交。

## 4. 步骤二：实现纯排名计算

### 要做什么

新增 `stock_races.py`。先只实现与 Redis、Web 无关的函数：接收完整股票池快照、当前时间、上一轮全量排名，输出最新完整排名。前一轮没有的标记 `NEW`；全量排序后才截取 Top N，避免从榜外进入时错误地显示 `NEW`。

```python
# stock_races.py
import math


def finite_number(value):
    try:
        n = float(value)
        return n if math.isfinite(n) else None
    except (TypeError, ValueError, OverflowError):
        return None


def rank_quotes(quotes, now, previous, stale_seconds=120):
    """quotes: {symbol: Redis hash}; previous: {symbol: full rank}."""
    valid = []
    for symbol, raw in quotes.items():
        last = finite_number(raw.get('last'))
        close = finite_number(raw.get('close'))
        ts = finite_number(raw.get('ts'))
        if last is None or close is None or ts is None:
            continue
        if last <= 0 or close <= 0 or ts <= 0:
            continue
        # 容忍 5 秒时钟偏差；更远的未来时间视为异常。
        if now - ts > stale_seconds or ts - now > 5:
            continue
        change = (last - close) / close * 100
        if not math.isfinite(change):
            continue
        valid.append((symbol, last, change, ts))
    valid.sort(key=lambda item: (-item[2], item[0]))
    result = []
    for rank, (symbol, last, change, ts) in enumerate(valid, 1):
        old = previous.get(symbol)
        result.append({
            'rank': rank, 'previous_rank': old,
            'rank_change': old - rank if old is not None else None,
            'symbol': symbol, 'last': last, 'value': change,
            'quote_time': ts,
        })
    return result
```

新增 `tests/test_stock_races.py`：

```python
import unittest
from stock_races import rank_quotes


class RankTests(unittest.TestCase):
    def test_order_and_previous_full_rank(self):
        quotes = {
            'B': {'last': '11', 'close': '10', 'ts': '1000'},
            'A': {'last': '11', 'close': '10', 'ts': '1000'},
            'C': {'last': '12', 'close': '10', 'ts': '1000'},
        }
        rows = rank_quotes(quotes, 1000, {'C': 30, 'A': 1})
        self.assertEqual([r['symbol'] for r in rows], ['C', 'A', 'B'])
        self.assertEqual(rows[0]['rank_change'], 29)
        self.assertIsNone(rows[2]['rank_change'])

    def test_invalid_and_stale(self):
        quotes = {
            'ZERO': {'last': '1', 'close': '0', 'ts': '1000'},
            'NAN': {'last': 'nan', 'close': '1', 'ts': '1000'},
            'OLD': {'last': '1', 'close': '1', 'ts': '800'},
            'FUTURE': {'last': '1', 'close': '1', 'ts': '1006'},
            'MISSING': {'last': '1'},
        }
        self.assertEqual(rank_quotes(quotes, 1000, {}), [])


if __name__ == '__main__':
    unittest.main()
```

### 如何验证

```powershell
python -m unittest discover -s tests -p test_stock_races.py -v
git diff --check
git status --short
```

### DoD

测试通过；排序和相同涨幅时的代码排序稳定；无效价格、非有限数和过期数据被排除。提交：

```powershell
git add stock_races.py tests/test_stock_races.py
git commit -m "Add stock race ranking calculation"
```

## 5. 步骤三：读取 Redis 并提供 API

### 要做什么

在 `stock_races.py` 末尾追加以下代码。MVP 使用独立 Flask 服务，内存中保存当前快照及上次**完整**排名；后台线程每 5 秒刷新，HTTP 请求只读取快照。单进程运行，服务重启后排名变化重新开始。Redis 失败时保留上一次快照并标记错误，不把旧数据冒充新结果。

```python
import argparse
import os
from pathlib import Path
import threading
import time
from datetime import datetime, timezone

import redis
from flask import Flask, jsonify


def read_symbols(path):
    symbols = set()
    for line in Path(path).read_text(encoding='utf-8-sig').splitlines():
        line = line.split('#', 1)[0].strip()
        if line:
            symbols.add(line.split()[0])
    return sorted(symbols)


def create_app(client, symbols, prefix='ppro8', interval=5, stale=120, limit=20):
    app = Flask(__name__)
    lock = threading.Lock()
    state = {'status': 'starting', 'generated_at': None, 'items': [],
             'universe_count': len(symbols), 'valid_count': 0,
             'interval_seconds': interval, 'error': None}
    previous = {}

    def refresh_once():
        nonlocal previous
        pipe = client.pipeline(transaction=False)
        for symbol in symbols:
            pipe.hgetall(f'{prefix}:lv1:{symbol}')
        values = pipe.execute()
        now = time.time()
        rows = rank_quotes(dict(zip(symbols, values)), now, previous, stale)
        previous = {row['symbol']: row['rank'] for row in rows}
        snapshot = {
            'status': 'ok', 'generated_at': datetime.fromtimestamp(now, timezone.utc).isoformat(),
            'items': rows[:limit], 'universe_count': len(symbols),
            'valid_count': len(rows), 'interval_seconds': interval, 'error': None,
        }
        with lock:
            state.update(snapshot)

    def loop():
        while True:
            try:
                refresh_once()
            except Exception:
                app.logger.exception('Stock race refresh failed')
                with lock:
                    state.update(status='error', error='行情读取失败，请检查服务日志')
            time.sleep(interval)

    @app.get('/api/stock-races')
    def races():
        with lock:
            snapshot = dict(state)
        return jsonify(snapshot), (503 if snapshot['status'] == 'error' else 200)

    @app.get('/health')
    def health():
        with lock:
            status = state['status']
        return jsonify(status=status), (200 if status == 'ok' else 503)

    return app, loop


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--file', default='BL.txt')
    parser.add_argument('--host', default='127.0.0.1')
    parser.add_argument('--port', type=int, default=8091)
    parser.add_argument('--redis-host', default=os.getenv('REDIS_HOST', '127.0.0.1'))
    parser.add_argument('--redis-port', type=int, default=int(os.getenv('REDIS_PORT', '6379')))
    parser.add_argument('--redis-db', type=int, default=0)
    parser.add_argument('--prefix', default='ppro8')
    parser.add_argument('--interval', type=float, default=5)
    parser.add_argument('--stale', type=float, default=120)
    parser.add_argument('--limit', type=int, default=20)
    args = parser.parse_args()
    if args.interval <= 0 or args.stale <= 0 or args.limit <= 0:
        parser.error('interval, stale and limit must be positive')
    symbols = read_symbols(args.file)
    if not symbols:
        parser.error('股票列表为空')
    client = redis.Redis(host=args.redis_host, port=args.redis_port, db=args.redis_db,
                         password=os.getenv('REDIS_PASSWORD'), decode_responses=True,
                         socket_connect_timeout=3, socket_timeout=3)
    app, loop = create_app(client, symbols, args.prefix, args.interval, args.stale, args.limit)
    threading.Thread(target=loop, daemon=True, name='stock-races-refresh').start()
    app.run(host=args.host, port=args.port, debug=False, use_reloader=False)


if __name__ == '__main__':
    main()
```

安装 Flask 和 redis 到项目使用的 Python 环境：`python -m pip install flask redis`。默认只监听本机；不要将 Flask 开发服务器直接暴露公网。白名单只在启动时读取，变更后重启服务。上述排序使用 `lv1` 的 `last`，不是逐笔成交事件驱动。

### 如何验证

在独立终端启动：

```powershell
python stock_races.py --file BL.txt --port 8091
```

worktree 内若没有 `BL.txt`，通过 `--file` 指向原工作区实际文件；该文件只读。另开终端：

```powershell
curl.exe -i http://127.0.0.1:8091/health
curl.exe -s http://127.0.0.1:8091/api/stock-races
```

等待至少一个刷新周期，确认 `status=ok`、`generated_at` 更新、`valid_count` 合理，逐项对照涨幅和实际报价。暂时断开**测试 Redis**验证返回 503、旧时间戳保留，恢复后确认自动恢复；不要停止生产 Redis 做实验。

### DoD

API 每周期输出有效排名；刷新失败可见、恢复后正常；无数据时返回空列表而非虚构数值。测试与 `git diff --check` 通过。提交：

```powershell
git add stock_races.py
git commit -m "Serve stock race snapshots"
```

## 6. 步骤四：接入 Dashboard 静态榜单

### 要做什么

修改 `dashboard/vite.config.ts` 的 `defineConfig`，增加开发代理（保留原有 React 插件）：

```ts
export default defineConfig({
  plugins: [react()],
  server: {
    proxy: { '/api/stock-races': 'http://127.0.0.1:8091' },
  },
})
```

新增 `dashboard/src/StockRaces.tsx`：

```tsx
import { useEffect, useState } from 'react';

type Item = { symbol: string; rank: number; previous_rank: number | null;
  rank_change: number | null; last: number; value: number; quote_time: number };
type Snapshot = { status: string; generated_at: string | null; universe_count: number;
  valid_count: number; items: Item[]; error: string | null };

export default function StockRaces() {
  const [data, setData] = useState<Snapshot | null>(null);
  const [error, setError] = useState('');
  useEffect(() => {
    let active = true;
    const controller = new AbortController();
    async function load() {
      try {
        const res = await fetch('/api/stock-races', { signal: controller.signal, cache: 'no-store' });
        const body: Snapshot = await res.json();
        if (active) {
          setData(body);
          setError(res.ok && body.status === 'ok' ? '' : (body.error || '榜单准备中'));
        }
      } catch {
        if (active) setError('无法连接竞速服务');
      }
    }
    void load();
    const timer = window.setInterval(() => void load(), 5000);
    return () => { active = false; controller.abort(); window.clearInterval(timer); };
  }, []);
  return <main style={{ padding: 24, fontFamily: 'sans-serif' }}>
    <h1>股票涨幅竞速榜</h1>
    <p>按前收盘价计算 · 股票池 {data?.universe_count ?? 0} · 有效 {data?.valid_count ?? 0}</p>
    <p>榜单时间：{data?.generated_at ? new Date(data.generated_at).toLocaleString() : '等待数据'}</p>
    {error && <p role="alert">{error}</p>}
    {!error && data?.items.length === 0 && <p>暂无有效行情</p>}
    <table><thead><tr><th>排名</th><th>变化</th><th>股票</th><th>最新价</th><th>涨幅</th><th>行情时间</th></tr></thead>
      <tbody>{data?.items.map(item => <tr key={item.symbol}>
        <td>{item.rank}</td><td>{item.rank_change === null ? 'NEW' : item.rank_change > 0 ? `↑${item.rank_change}` : item.rank_change < 0 ? `↓${-item.rank_change}` : '—'}</td>
        <td>{item.symbol}</td><td>{item.last.toFixed(2)}</td><td>{item.value.toFixed(2)}%</td>
        <td>{new Date(item.quote_time * 1000).toLocaleTimeString()}</td>
      </tr>)}</tbody></table>
  </main>;
}
```

在 `dashboard/src/App.tsx` 顶部增加 `import StockRaces from './StockRaces';`；在组件 `return` 前增加：

```tsx
if (window.location.pathname === '/stock-races') return <StockRaces />;
```

现有 K 线页面继续使用 `/`。该方式只依赖 Vite 开发服务器的 SPA 回退；部署时需另行配置静态路由回退和 `/api/stock-races` 反向代理。

### 如何验证

保持步骤三 API 运行，在 Dashboard 目录执行：

```powershell
Set-Location dashboard
npm ci
npm run build
npm run dev
```

浏览器打开 Vite 终端输出的地址并访问 `/stock-races`；确认 `/` 原 K 线页面仍可打开。停止竞速 API 后确认页面出现错误，再重启确认自动恢复。

### DoD

页面显示与 API 一致的前 20 名、榜单时间、行情时间、有效股票数量；空数据和错误可见；构建通过；原页面可访问。回到仓库根目录提交：

```powershell
Set-Location ..
git add dashboard/vite.config.ts dashboard/src/App.tsx dashboard/src/StockRaces.tsx
git commit -m "Display stock race leaderboard"
```

## 7. 步骤五：添加排名移动动画

### 要做什么

保留上一步的数据获取与错误处理。将 `StockRaces.tsx` 的 `<table>...</table>` 替换为按 `item.rank` 定位的列表。固定高度让浏览器对 `transform` 做过渡；使用股票代码作为 key。第一版对离榜行直接移除，不承诺淡出动画。

```tsx
<div className="race-list" style={{ height: (data?.items.length ?? 0) * 48 }}>
  {data?.items.map(item => <div className="race-row" key={item.symbol}
    style={{ transform: `translateY(${(item.rank - 1) * 48}px)` }}>
    <span>{item.rank}</span>
    <span>{item.rank_change === null ? 'NEW' : item.rank_change > 0 ? `↑${item.rank_change}` : item.rank_change < 0 ? `↓${-item.rank_change}` : '—'}</span>
    <strong>{item.symbol}</strong>
    <span>{item.last.toFixed(2)}</span><span>{item.value.toFixed(2)}%</span>
    <span>{new Date(item.quote_time * 1000).toLocaleTimeString()}</span>
  </div>)}
</div>
```

新增 `dashboard/src/stock-races.css`，并在 `StockRaces.tsx` 顶部引入 `import './stock-races.css';`：

```css
.race-list { position: relative; max-width: 900px; }
.race-row {
  position: absolute; top: 0; left: 0; right: 0; height: 44px;
  display: grid; grid-template-columns: 50px 60px 1fr 100px 100px 120px;
  align-items: center; gap: 8px; padding: 0 12px;
  box-sizing: border-box; background: #fff; border-bottom: 1px solid #ddd;
  transition: transform 700ms ease;
}
@media (prefers-reduced-motion: reduce) { .race-row { transition: none; } }
```

### 如何验证

```powershell
Set-Location dashboard
npm run build
npm run dev
```

访问 `/stock-races`。在隔离测试环境中构造两轮顺序不同的 Redis 快照，确认同一股票行移动到新位置、名次变化正确。不要向生产 Redis 的行情键写入测试数据。可使用独立 Redis DB、独立 `--prefix` 和临时白名单，并在测试后删除**明确列出的测试键**。

### DoD

现有股票名次变化时有平滑移动；新股票显示 NEW；行情时间与数据一致；开启减少动态效果时无动画；构建通过。提交：

```powershell
Set-Location ..
git add dashboard/src/StockRaces.tsx dashboard/src/stock-races.css
git commit -m "Animate stock race ranking changes"
```

## 8. 步骤六：端到端验收

### 要做什么

使用实际只读行情检查数据、展示和异常恢复，并记录订阅数量、有效数量和观察到的快照更新间隔。检查跨交易日时 `close` 和 `ts` 是否符合业务口径。若上游字段可能残留，页面不能标注为已验证的实时前收盘价。

### 如何验证

```powershell
python -m unittest discover -s tests -p test_stock_races.py -v
python -m py_compile stock_races.py
npm --prefix dashboard run build
git diff --check
git status --short
curl.exe -i http://127.0.0.1:8091/health
curl.exe -s http://127.0.0.1:8091/api/stock-races
```

浏览器检查榜单、数据时间、排行变化、空状态以及 API 中断恢复。对至少三只股票手算 `(last-close)/close*100`，与页面比较；对比完整有效池确认 Top 20 顺序。重启 API 后确认名次变化重新显示 NEW，符合 MVP 约定。

### DoD

测试和构建通过，实际数据口径已核对，API 失败不伪装成新数据，前端能恢复；工作区干净。验收结果及发现的问题写入提交记录或项目任务记录，不要虚构吞吐和延迟指标。

## 9. MVP 后续迭代

- **优先修正数据质量：** 上游为每个字段记录更新时间和交易日，或以完整快照原子替换并明确缺字段语义；确认后再提高实时性承诺。
- **排名历史：** 使用 Redis Stream 保存带时间戳的完整有效池排名，按时间和容量裁剪；设计重启及交易日切换策略。
- **扩展榜单：** 1 分钟涨速、5 分钟成交量、排名跃升；先定义窗口覆盖及缺失值策略。
- **产品化：** 配置价格、成交量过滤，分页及多股票池；部署时使用生产 WSGI 服务及反向代理，增加认证、监控与负载测试。
