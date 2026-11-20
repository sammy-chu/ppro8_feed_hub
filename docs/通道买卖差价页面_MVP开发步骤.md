# 通道买一与卖一差价页面：MVP 开发步骤

## 目标和边界

在 `https://api.ppro8monitor.com/` 增加一个页面，扫描 `BL.txt` 中的股票，展示不同通道的买一价之间、卖一价之间的绝对差价，默认门槛为 0.10。买一是每个通道的**最高有效买价**，卖一是每个通道的**最低有效卖价**；每个方向独立比较，不比较买价与卖价。相同价格也属于有效报价。数量为 Redis 原始数量，不自行换算单位。

MVP 使用一个独立 Python 服务：后台定时扫描 Redis，内存中保存最近一次**完整扫描**的快照；同一个服务提供页面和 JSON API。网页每秒拉取快照。部署时由现有网站反向代理到该服务。无需数据库、WebSocket、交易接口或修改 Hub 订阅。多用户访问不会增加 Redis 全量扫描次数。

**前提和限制：** Hub 已订阅目标股票的 L2。默认订阅策略可能不会为全部白名单股票提供 L2；页面只能展示当前 Redis 中可用的通道。Hub 的盘口可能保留旧数据：单条报价的接收时间老不一定代表报价失效，而 Hub 心跳正常也不能证明每只股票仍有新行情。MVP 显示 Hub 心跳和报价接收时间，不自动删除旧报价，也不宣称实时有效。Redis 使用多个批次读取，整个结果不是原子市场快照。`recv` 是 Hub 接收时间，部分旧格式可能没有此字段。

当前终端程序 `channel_ask_spread_monitor.py` 只处理卖盘，可复用其 `load_symbols`、比较函数与 Redis 连接配置；该文件在当前工作区可能尚未被 Git 跟踪，独立 worktree 不会自动包含它。网站线上部署方式尚未确认，不假设 `chart-api` 就是域名的实际后端。

## 步骤 0：建立干净的开发环境

### 要做什么

先保存当前状态信息，建立独立 worktree，不改动当前工作区已有文件。下面路径和分支名可按实际情况调整；分支已存在时换一个名称。注意 `BL.txt`、终端程序和现有 Hub 的未提交修改可能不在 HEAD 中，不能假定 worktree 自动带有它们；先核对，按用户授权保留和移植所需文件，不要静默覆盖。

```powershell
git status --short
git log -1 --oneline
git worktree add -b codex/channel-spread-mvp ..\ppro8_channel_spread HEAD
Set-Location ..\ppro8_channel_spread
git status --short
python --version
python -m pip show redis
Test-Path BL.txt
Test-Path channel_ask_spread_monitor.py
```

每一步开始时确认 `git status --short` 干净；完成后只提交本步骤文件。失败时先查看 `git status --short` 和 `git diff`，确认变更仅属于当前步骤后，用 `git restore -- <本步骤已跟踪文件>` 丢弃该步骤修改；确认无须保留后才删除该步骤新建文件。**不要在共享工作区执行 `git reset --hard` 或 `git clean`，也不要重置已提交步骤。**

### 如何验证

`git branch --show-current` 显示新分支，`git status --short` 无输出；确认独立目录具备所需基础文件及 `redis` Python 包。若要在本机运行验证，单独指定真实 `BL.txt` 的绝对路径即可，不要求将数据文件提交。

### DoD

开发目录干净，原有工作未受影响，依赖和待移植文件清楚。

## 步骤 1：核对真实数据及部署路径

### 要做什么

只读核对 Redis 和 `BL.txt`；选择实际已订阅的股票，并分别查看两个方向。密码通过环境或安全配置提供，不放在文档、提交和命令历史中。

```powershell
Get-Content .\BL.txt -TotalCount 5
redis-cli HGETALL 'ppro8:l2:ADI.BL:bids'
redis-cli HGETALL 'ppro8:l2:ADI.BL:asks'
redis-cli GET 'ppro8:hub:heartbeat'
```

项目中 Hub 的 key 为 `ppro8:l2:{symbol}:bids|asks`，field 为 `价格|MMID`，value 为 `volume,seq,localtime,markettime,recv`，撤单通过删除 field 表示；核对现场是否一致。确认 Redis 地址、数据库编号、前缀、服务运行账户、白名单路径、访问权限和 L2 覆盖范围。核对线上域名实际指向的服务器及代理配置、TLS 和认证方式，并确认该服务器是否能安全访问行情端服务。无法确认时只完成本地开发，不猜测线上配置。

### 如何验证

在 PPro8 与 Redis 中对照同一股票的至少两个通道；记录数量单位、时间格式、缺失值及是否存在 `+++` 汇总项。记录线上站点和行情服务的网络关系及实际配置文件位置。

### DoD

实际数据契约与部署入口明确；有可用于后续验证的测试股票。无数据时先解决订阅或连接问题，不把空结果视作成功。

## 步骤 2：实现双方向报价和差价计算

### 要做什么

新建 `channel_spread_core.py`，把计算逻辑与网络、界面分离。价格用 `Decimal`，按通道名称排序后生成不重复组合；价格、数量无效或通道为汇总项时跳过。不要用 `float` 计算门槛。下面是核心实现，可直接作为起点：

```python
from decimal import Decimal, InvalidOperation
from itertools import combinations


def best_quotes(raw, side):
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
```

新增 `tests/test_channel_spread_core.py`：覆盖同一通道多档时买高卖低、三通道产生三组、0.10 边界、零数量和非法价格、`+++`、缺少通道、缺少 `recv`，以及买卖方向不混合。保留现有终端程序行为；此步不改变它。

### 如何验证

```powershell
python -m unittest discover -s tests -p test_channel_spread_core.py -v
python -m unittest discover -s tests -p test_channel_ask_spread_monitor.py -v
```

第二条仅在该终端程序及其测试已移植到 worktree 时执行。可用图中卖盘模拟：BRUC 375.30、BLUE 375.38、MOON 375.57；门槛 0.10 时，保留 BLUE/MOON 0.19 和 BRUC/MOON 0.27，不保留 BRUC/BLUE 0.08。

### DoD

测试通过；买一、卖一和阈值结果正确，原有终端行为未改变。提交：`git add channel_spread_core.py tests/test_channel_spread_core.py`，然后 `git commit -m "feat: calculate channel bid and ask spreads"`。

## 步骤 3：实现后台扫描和完整快照

### 要做什么

新增 `channel_spread_service.py`。启动时使用现有 `load_symbols` 规则读取 `BL.txt`（若终端程序不在基线，将读取函数独立移入 core 并覆盖 UTF-8 BOM、GBK、空行、注释、逗号首列和去重测试）。使用 `redis.Redis(..., decode_responses=True, socket_timeout=3, socket_connect_timeout=3)`，每 1 秒扫描一次，每批最多 200 股票，用 `pipeline(transaction=False)` 对每只股票分别 `HGETALL` bids、asks；同时读取 `ppro8:hub:heartbeat`。提供 `--file`、`--interval`、`--redis-host`、`--redis-port`、`--redis-db`、`--key-prefix` 参数和环境变量密码。只创建一个扫描线程。

关键流程如下；锁保护快照替换，HTTP 请求只读取快照，不访问 Redis：

```python
# 伪代码：每轮先构建局部对象，所有批次成功后才替换公开快照
rows, bid_missing, ask_missing = [], 0, 0
for batch in batches(symbols, 200):
    pipe = redis_client.pipeline(transaction=False)
    for symbol in batch:
        pipe.hgetall(f'{prefix}:l2:{symbol}:bids')
        pipe.hgetall(f'{prefix}:l2:{symbol}:asks')
    data = pipe.execute()
    for i, symbol in enumerate(batch):
        for side, raw in [('bid', data[2*i]), ('ask', data[2*i+1])]:
            quotes = best_quotes(raw, side)
            # 记录各方向通道不足两家的股票数量
            if len(quotes) < 2:
                if side == 'bid': bid_missing += 1
                else: ask_missing += 1
            rows.extend(compare(symbol, side, quotes))
# heartbeat 单独读取，None 表示未知或已过期；不能据此断言逐条报价新鲜
heartbeat = redis_client.get(f'{prefix}:hub:heartbeat')
# 再加上 started_at、completed_at（UTC ISO 8601）、耗时、股票数和上述统计，
# 在锁内一次性替换快照；按 Decimal(row['spread']) 降序排序。
```

`--interval` 必须是有限正数。扫描失败时保留上一份完整快照，但立刻设置 `status=error` 和错误信息；没有成功快照时不能伪造空的成功结果。扫描中断或异常不可发布半成品。以单调时钟计算扫描耗时和等待间隔，扫描超过间隔时立即进入下一轮，显示实际耗时。停止时能安全结束线程和关闭 Redis。

新增 `tests/test_channel_spread_service.py`，用模拟 Redis 验证分批顺序、空盘口计数、双方向结果、第二批失败不覆盖旧快照、首次失败状态；另测配置错误。禁止测试依赖真实生产 Redis。

### 如何验证

```powershell
python -m unittest discover -s tests -p test_channel_spread_service.py -v
python -m unittest discover -s tests -p test_channel_spread_core.py -v
```

本地连接真实 Redis 时，先仅用包含一两只已订阅股票的临时文件运行，并对照步骤 1 的盘口。不得关闭或重启生产 Redis 来做异常测试。

### DoD

后台每轮产生完整快照；测试覆盖失败时保留旧快照及标记错误；无请求触发额外全量扫描。提交本步骤代码与测试。

## 步骤 4：提供只读 JSON API

### 要做什么

在 `channel_spread_service.py` 使用标准库 `ThreadingHTTPServer` 增加 `GET /api/channel-spreads`。默认仅监听 `127.0.0.1:8765`，可配置 `--host` 和 `--port`；不暴露 Redis 密码及内部异常堆栈。返回 UTF-8 JSON 和 `Cache-Control: no-store`。

协议示例（价格和差价是十进制字符串，时间为 UTC ISO 8601；`recv_*` 原样返回 Hub 时间戳字符串或 null）：

```json
{"status":"ok","error":null,"started_at":"2026-11-20T10:00:00Z","completed_at":"2026-11-20T10:00:01Z","duration_ms":800,"hub_heartbeat_epoch":"1795168800.0","symbol_count":100,"bid_missing":5,"ask_missing":4,"min_spread":"0.10","rows":[{"symbol":"ADI.BL","side":"ask","channel_a":"BRUC","price_a":"375.30","size_a":61,"recv_a":null,"channel_b":"MOON","price_b":"375.57","size_b":8,"recv_b":null,"spread":"0.27"}]}
```

尚未完成首次扫描返回 HTTP 503、`status=starting`；扫描失败返回 HTTP 503、`status=error` 并附上一份完整旧快照（如存在），以便页面明确标识旧数据；成功返回 HTTP 200。未知路径返回 404。固定服务端最低门槛 0.10，前端只能筛选更高门槛；不要暗示页面可显示低于 0.10 的结果。

新增 API 测试：在本机临时端口启动服务，用模拟快照验证 200、503、JSON、编码、无缓存、404，不依赖真实 Redis。

### 如何验证

```powershell
python -m unittest discover -s tests -p test_channel_spread_service.py -v
python channel_spread_service.py --file .\BL.txt --host 127.0.0.1 --port 8765
# 在另一个 PowerShell 窗口：
curl.exe -i http://127.0.0.1:8765/api/channel-spreads
```

### DoD

成功、启动中和失败状态均符合协议；一秒内多次请求不触发多次扫描；API 不暴露敏感配置。提交本步骤代码与测试。

## 步骤 5：添加网页

### 要做什么

新增 `public/channel-spreads.html`；服务增加 `GET /channel-spreads` 路由读取该文件并设置 `text/html; charset=utf-8`。使用同源绝对路径 `/api/channel-spreads`，每秒请求一次，避免请求重叠。显示：连接状态、最近完整扫描时间及耗时、Hub 心跳、扫描股票数、各方向数据不足数；表格列为股票、方向、通道 A、价格 A、数量 A、通道 B、价格 B、数量 B、差价及两个报价接收时间。

提供股票搜索、方向（全部/买一/卖一）、通道筛选、最小差价输入（最低 0.10），默认按差价降序。页面须区分无符合结果、尚未完成扫描、服务异常和显示旧快照；报价接收时间未知显示“未知”。筛选数据通过 `textContent` 构造 DOM，不把股票或通道文本插入 `innerHTML`。前端请求示意：

```javascript
let busy = false;
async function refresh() {
  if (busy) return;
  busy = true;
  try {
    const response = await fetch('/api/channel-spreads', {cache: 'no-store'});
    const snapshot = await response.json();
    // 不论 200 或 503 均先显示 status、error、completed_at；
    // 503 的旧快照必须标为过期，不能显示为正常。
    render(snapshot, response.ok);
  } catch (error) {
    showDisconnected(String(error)); // 保留已显示数据并标记连接中断
  } finally { busy = false; }
}
refresh();
setInterval(refresh, 1000);
```

浏览器只显示服务端已筛选的 ≥0.10 结果。必要时价格排序转换为数值仅用于显示排序，不用于后端精确门槛判断；不得把报价时间当成扫描时间。

### 如何验证

```powershell
curl.exe -i http://127.0.0.1:8765/channel-spreads
```

浏览器访问 `http://127.0.0.1:8765/channel-spreads`，用可控测试数据核对买卖方向、0.10 门槛、搜索和排序；停止本地测试服务确认连接中断提示，恢复后确认状态恢复。模拟空结果和 503 旧快照，确认状态文案不同。

### DoD

页面可读、每秒刷新、筛选正确；异常和旧数据清晰可见。提交 HTML、服务路由及相关测试。

## 步骤 6：联调与性能检查

### 要做什么

先用少量已订阅股票对照 PPro8，再使用完整 `BL.txt`。逐一核对同一股票两个方向各通道的最佳价、数量及差价。观察扫描耗时、Redis 负载和结果行数；统计显示无两通道数据的股票，但不推断缺失原因。若完整扫描超过 1 秒，先调大 `--interval`，页面显示真实扫描时间，不承诺每秒行情更新。若结果太多，再评估分页，MVP 不先增加复杂度。

### 如何验证

```powershell
python -m unittest discover -s tests -p test_channel_spread*.py -v
curl.exe -s http://127.0.0.1:8765/api/channel-spreads
```

浏览器核对至少一只同时有两个以上买方通道和卖方通道的股票；对比 Redis 原始字段。监测多浏览器同时打开时扫描次数是否仍由后台频率决定。

### DoD

两侧计算与原始行情一致；扫描耗时可接受；空数据和服务异常不会伪装成实时结果。修复后提交，开始下一步前保持工作区干净。

## 步骤 7：接入网站并验收

### 要做什么

先确认网站实际运行主机、反向代理软件和配置文件，以及行情服务与网站之间的安全网络路径。若同机且已使用 Nginx，可在**现有 server 块**中参考以下片段；这不是对当前线上架构的断言：

```nginx
location = /channel-spreads {
    proxy_pass http://127.0.0.1:8765/channel-spreads;
}
location = /api/channel-spreads {
    proxy_pass http://127.0.0.1:8765/api/channel-spreads;
    proxy_set_header Host $host;
}
```

若跨机器，使用现有安全内网或受控隧道连接服务；不要将 Redis 直接暴露公网。沿用网站现有认证与访问策略。在实际入口页增加链接，具体文件以线上部署确认结果为准；不要盲目修改 `dashboard/index.html` 或 `chart-api/main.py`。按现有部署机制设置服务开机启动、工作目录、白名单绝对路径、环境变量和日志。配置先备份并按实际平台测试；不要把密码提交 Git。

### 如何验证

```powershell
curl.exe -i https://api.ppro8monitor.com/channel-spreads
curl.exe -i https://api.ppro8monitor.com/api/channel-spreads
```

若实际使用 Nginx，在配置所在服务器执行 `nginx -t`，成功后按照现有运维流程平滑重载。浏览器通过 HTTPS 打开页面，核对入口、数据、刷新、认证、错误状态以及两个方向。通过代理访问 503 时应保留 JSON 响应，不被代理错误页替换。验证服务重启后能恢复数据；确认依赖服务出错时旧数据被标记。

### DoD

线上入口可访问，买卖两侧结果与行情一致；失败可见，重启可恢复，权限符合现有网站策略。部署配置和代码按现有流程审查与提交；保留回退方式：移除新增路由和入口并停止独立服务，不影响 Hub 或其他页面。
