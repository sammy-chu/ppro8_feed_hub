# SQLite 本地回放 MVP 开发步骤

日期：2026-10-23。本文是开发计划，不代表功能已实现。所有代码片段均为实现参考；不修改 Hub 或录制进程。

## 目标和边界

用户打开 http://127.0.0.1:18787/，选择录制会话、股票和时间，点击加载，同步回放盘口和成交。第一版一次仅加载一个数据库、一个股票、最多 10 分钟；日期和股票从 coverage 获取，不扫描全部 events。会话在页面明确显示，避免同一天多个数据库被错误拼接。

MVP 暂不做：全天播放、跨会话合并、自动实时追播、检查点缓存、数据库结构迁移、分块预取。先复用现有播放器，但明确其毫秒内事件被合并显示的限制。数据量上限仍须设置，不能仅限制分钟数。

## 当前基础与文件规划

- `D:\Program\ppro8_feed_hub\export_sqlite_player.py`：已有只读查询和格式转换，但查询、转换、写文件耦合；初始盘口从空开始。
- `D:\Program\ppro8_feed_hub\market_recording_worker.py`：定义 events、coverage、metadata；本轮不改。
- `D:\Program\轻量重播\VEEA.BL_L2_player.html`：现有页面；原文件保留，复制到仓库后开发。
- 新增 `replay_data.py`：转换、目录发现、范围查询、初始盘口重建。
- 新增 `replay_local_server.py`：标准库 HTTP 服务，只绑定本机。
- 新增 `public/sqlite-replay.html`：独立页面，继承原播放器。
- 新增 `tests/test_sqlite_replay.py`：小型 SQLite fixture 和有意义的边界验证。
- 新增 `docs/sqlite_replay_usage.md`：最终使用说明。

以下命令均在 PowerShell、仓库根目录执行。`python` 指可用的 Python 3；若 PATH 没有 Python，使用安装路径或 `& '完整路径\python.exe'`。curl 使用 `curl.exe`，避免 PowerShell 别名差异。

## 步骤 0：建立可回退的干净基线

### 要做什么

当前仓库存在多项已修改和未跟踪文件，不能直接 reset。先检查并由开发者确认这些改动归属，使用明确文件列表提交现有工作；不把数据库、导出数据、凭据加入 Git。若不能提交现有工作，使用独立 worktree，并将本计划依赖的已审查文件纳入其基线。

```powershell
git status --short
git diff --stat
# 确认并保存现有工作之后，再创建开发分支
git switch -c codex/sqlite-replay-mvp
git status --porcelain
```

每个功能开始前要求 `git status --porcelain` 无输出。通过验证后，只暂存该功能的明确文件并提交；随后再做下一个功能。

失败回退流程：先用 `git diff` 检查，只恢复本步骤未提交的明确文件。新增文件先用 `git clean -n -- 明确文件` 预览，再定向清理。仅当确认全部未提交工作都是本步骤产生且可丢弃，才执行 `git reset --hard HEAD`；禁止无差别 `git clean -fd`。已提交功能使用 `git revert <commit>`，不改写共享历史。

### 如何验证

```powershell
git status --porcelain
git log -1 --oneline
```

### DoD

现有工作已保存；开发分支存在；工作区干净；有可识别的基线提交。

## 步骤 1：提取无文件副作用的数据转换

### 要做什么

新增 replay_data.py，将现有转换拆成 `convert_event(row)` 和 `query_replay(connection, symbol, start_ns, end_ns)`。原 export() 改为调用公共函数后写文件，保持 CLI 参数不变。

SQL 保持参数绑定和半开区间：

```python
rows = db.execute('''
    SELECT seq, feed, received_ns, fields_json FROM events
    WHERE symbol=? AND received_ns>=? AND received_ns<?
      AND feed IN ('l2','tos')
    ORDER BY received_ns, seq
''', (symbol, start_ns, end_ns))
```

转换规则：L2 映射 Side、Price、Volume、Mmid；保留零数量删除。TOS 暂沿用 Type="0" 实时成交规则，其他类型分组计数排除；正式验收前用现有协议定义或实际注册样本核对类型含义，不能把所有非零类型直接宣称为注册快照。不按价格、数量去重真实成交。JSON 损坏、无效数字和缺字段计数并跳过，保留有限数量错误示例。

```python
base = {
    'received_ns': str(ns),  # 避免 JavaScript 整数精度损失
    'event_seq': str(seq),
    'recv_ts_ms': ns // 1_000_000,
    'symbol': symbol,
}
```

统一 API 身份字段使用字符串；播放器需要的 seq 可在适配层处理。source_sequence 与归档事件序号分开，不能用一个序号替代另一个的业务语义。时间解析使用带时区 ISO 时间和整数 timedelta，避免 float timestamp 在边界产生纳秒误差。

### 如何验证

新增 unittest fixture：同一 received_ns 的多个事件按 seq 排列；start 包含、end 排除；零量删除保留；相同价格数量的两笔实时成交均保留；非实时 TOS 排除；坏 JSON 和 NaN 被统计。

```powershell
python -m unittest discover -s tests -p test_sqlite_replay.py -v
python export_sqlite_player.py --help
```

### DoD

查询函数返回内存对象且不写文件；旧 CLI 仍可生成 book/trades/report；上述边界用例通过。提交：`refactor: share SQLite replay conversion`。

## 步骤 2：仅实现录制目录发现

### 要做什么

在 replay_data.py 添加 `list_archives(root)`，只扫描配置目录中的 *.sqlite3。使用 coverage 聚合日期、股票、feed、首末接收时间；读取 metadata 的会话标识。列表不返回全部 metadata 和所有订阅，防止响应膨胀。

```python
with sqlite3.connect(path.resolve().as_uri() + '?mode=ro', uri=True) as db:
    rows = db.execute('''SELECT day,symbol,feed,count,first_ns,last_ns
                         FROM coverage ORDER BY day,symbol,feed''').fetchall()
```

每个库分配服务器内部 archive_id；后续请求只能使用该 ID，不能让客户端传任意数据库路径。单个库损坏时返回该库错误，其余库仍可列出。文件消失或尚未建表应返回可解释状态。

### 如何验证

fixture 创建两个库和一个损坏库；调用 list_archives，检查股票、日期、时间范围和错误隔离。运行步骤 1 的测试命令。

### DoD

不遍历 events 便能列出可选范围；多会话不混合；损坏单库不影响其他库。提交：`feat: discover recording archives`。

## 步骤 3：仅提供本地健康检查与静态页面

### 要做什么

新增 replay_local_server.py，使用 ThreadingHTTPServer。复制原 HTML 到 public/sqlite-replay.html，暂不改变播放器逻辑。只提供 `/`、`/api/health`，其他路径返回 404；避免将整个工作目录暴露为静态目录。

```python
from http.server import ThreadingHTTPServer, BaseHTTPRequestHandler

# Handler.do_GET 中精确匹配路由，并显式输出 Content-Type、Content-Length。
# JSON 使用 allow_nan=False；捕获异常后返回 JSON 错误，不向客户端暴露堆栈。
server = ThreadingHTTPServer(('127.0.0.1', args.port), Handler)
server.serve_forever()
```

CLI 参数：`--recordings`、`--port`，默认录制目录 market_archive/ipc_sessions、端口 18787。页面和 API 同源，不开放通配 CORS；检查 Host，拒绝不受信任的主机名。

### 如何验证

```powershell
python replay_local_server.py --recordings market_archive/ipc_sessions --port 18787
# 另开终端
curl.exe -i http://127.0.0.1:18787/api/health
curl.exe -i http://127.0.0.1:18787/unknown
```

浏览器访问 http://127.0.0.1:18787/，确认原页面正常显示。

### DoD

health 返回 200 JSON；页面返回 200 HTML；未知路径 404；只监听 127.0.0.1；原 HTML 不变。提交：`feat: serve replay page locally`。

## 步骤 4：仅增加目录查询 API

### 要做什么

增加 `GET /api/catalog`，调用步骤 2。响应建议：

```json
{"archives":[{"id":"session-id","days":["2026-10-23"],"symbols":[{"symbol":"AMD.BL","first_ns":"1792713600000000000","last_ns":"1792713900000000000","feeds":["l2","tos"]}]}],"errors":[]}
```

响应时间范围是接收时间；日期 day 遵循录制库的北京时间定义。页面暂不改。

### 如何验证

```powershell
curl.exe -s http://127.0.0.1:18787/api/catalog
```

与 fixture 的 coverage 行逐项对照，空目录返回空数组。

### DoD

真实目录可列出；空目录正常；路径不外泄；单库故障不使整个接口 500。提交：`feat: expose replay catalog`。

## 步骤 5：仅增加短时间回放 API

### 要做什么

增加 `GET /api/replay?archive=...&symbol=...&start=...&end=...`。返回一个同时包含 events、trades、report 的对象，暂不回填区间前盘口。

```json
{"schema_version":1,"symbol":"AMD.BL","partial":true,"events":[],"trades":[],"report":{"initial_book_complete":false,"warnings":[]}}
```

每个请求单独创建只读连接；在同一短事务中获取事件和报告。不得复用跨线程 SQLite connection，不采用 immutable=1 读取正在写入的 WAL 库。

校验：archive 白名单、股票属于会话、时区必填、start < end、最多 10 分钟。设置总事件上限（初值 50000）和查询超时（初值 10 秒），超限返回 413/503 及缩小范围提示，不能静默截断。SQLite progress handler 可用于中止过长查询；不在录制库上建索引。无记录返回明确的 404 empty_range；有成交无 L2 时返回部分盘口说明，不丢弃成交。

```powershell
curl.exe -s -G http://127.0.0.1:18787/api/replay --data-urlencode "archive=从catalog复制" --data-urlencode "symbol=AMD.BL" --data-urlencode "start=2026-10-23T08:00:00+08:00" --data-urlencode "end=2026-10-23T08:05:00+08:00" -o replay-response.json
```

### 如何验证

对 fixture 验证返回条数、成交量、时间边界和稳定顺序；请求未知 archive、无时区、超过 10 分钟分别验证 4xx；模拟超时验证服务仍可接受 health 请求。用真实五分钟数据比较原导出工具的有效事件数。

### DoD

一个请求取得盘口、成交和精简质量报告；不生成临时导出文件；超限可控；不包含巨量原始 metadata。提交：`feat: query a bounded replay interval`。

## 步骤 6：仅增加页面选择器

### 要做什么

修改 public/sqlite-replay.html，在头部增加会话、日期、可搜索股票、开始和结束时间。页面加载时读取 catalog；选择会话/日期后筛选股票，默认起点为有效覆盖开始，终点不超过 5 分钟及覆盖末尾。日期显示北京时间，构造请求时显式附加 +08:00。

```html
<select id="archiveSelect" aria-label="录制会话"></select>
<select id="daySelect" aria-label="录制日期"></select>
<input id="symbolSelect" list="recordedSymbols" aria-label="股票">
<datalist id="recordedSymbols"></datalist>
<input id="rangeStart" type="datetime-local" step="0.001">
<input id="rangeEnd" type="datetime-local" step="0.001">
<button id="loadRange">加载回放</button>
```

用 textContent 填入股票和状态；加载按钮本步骤暂禁用。保留手动导入。

### 如何验证

浏览器访问 `/`，切换会话、日期，搜索 AMD；测试空目录、没有 TOS、目录请求失败。

### DoD

选项与 catalog 一致；时间范围可编辑且默认合理；错误有可见提示；尚未触发回放请求。提交：`feat: select recorded replay ranges`。

## 步骤 7：仅接通一键加载

### 要做什么

加载按钮请求 replay，成功后一次调用现有 load(doc)，不再分别导入盘口和成交。

```javascript
const params = new URLSearchParams({archive, symbol, start, end});
const response = await fetch('/api/replay?' + params, {signal: controller.signal});
const doc = await response.json();
if (!response.ok) throw new Error(doc.error?.message || '加载失败');
load(doc);
```

增加 AbortController 或请求版本号，避免旧请求覆盖新选择。请求期间按钮禁用并显示状态；失败保留当前回放。单独显示报告中的部分盘口、排除 TOS 数量和数据覆盖说明。

原 rawData() 对 recv 的 Number 排序不能保障纳秒精度；改用 BigInt(received_ns)，同纳秒以 BigInt(event_seq) 排序。旧导入格式无这些字段时走原兼容分支。页面内部仍按毫秒生成快照，界面明确说明“同毫秒合并显示”。

### 如何验证

浏览器加载 AMD 五分钟：盘口和成交同时出现；播放、暂停、拖动、切换股票正常；连续发起两次加载只显示最新结果。另验证旧 CSV/JSON 导入仍可用。

### DoD

无需手工导出或导入即可播放；错误可恢复；原导入功能可用；纳秒排序不经过浮点转换。提交：`feat: load replay data from local service`。

## 步骤 8：仅回填区间初始盘口

### 要做什么

在 replay_data.py 查询同一会话、同一股票 start 之前的 L2，按 received_ns、seq 应用到字典，再输出 initial_book。只重建该会话已录到的状态，不宣称上游完整；把会话起点、重建事件数写入报告。重建也受事件上限与超时约束，超限明确失败，不能假装完整。

```python
key = (side, price, mmid)
if volume == 0:
    book.pop(key, None)
else:
    book[key] = volume
# 查询区间为 received_ns < start，start 上的事件仍只在主范围应用一次。
```

播放器 rawData() 先将 initial_book 填入 book，并在 start_ms 建立基准快照，再应用 events；支持事件为空但 initial_book 有数据的区间。initial_book 完整性维持 false，除非将来获得明确完整快照证据。

### 如何验证

fixture：起点前挂单、起点后零量删除；起点恰好新增；只有成交没有 L2 的区间。比较“从会话起点播放到 T 的盘口”和“从 T 加载得到的初始盘口”，应一致（初始盘口指 T 事件应用之前）。

### DoD

起点前有效挂单不再丢失；边界事件不重复；无前史时有说明；重建不会无限运行。提交：`feat: seed replay with recorded book state`。

## 步骤 9：仅完成端到端验收与使用说明

### 要做什么

新增 docs/sqlite_replay_usage.md，写明启动、打开页面、选择数据、停止服务、数据限制和报错含义。不要将真实大文件加入 Git。

固定一个库的只读快照用于可重复计数，避免录制中 coverage 更新导致对账漂移。以 AMD.BL 08:00–08:05 为首个候选，若超限缩短至一分钟，不能直接调大上限掩盖性能问题。

### 如何验证

```powershell
python -m unittest discover -s tests -p test_sqlite_replay.py -v
python replay_local_server.py --recordings market_archive/ipc_sessions
curl.exe -s http://127.0.0.1:18787/api/health
```

浏览器验收：选择股票并加载、连续播放五分钟、暂停前后时间一致、跳转后盘口一致、成交累计量与有效 Type=0 数量求和一致；切换股票后不残留旧成交；录制进程持续运行时查询正常。记录响应耗时、事件数和页面内存；若页面长时间无响应则缩小限制，性能优化另开功能。

### DoD

上述验收结果写入使用文档，标明具体数据区间和已知限制；Hub 与录制配置无需变更；每个功能有独立提交；工作区干净。提交：`docs: verify and document local replay MVP`。

## MVP 完成后再排期

1. 只有当重建超时成为实际瓶颈，再增加独立侧车缓存及盘口检查点，不修改正在写入的源数据库。
2. 只有当短段可正确对账，再改播放器为增量状态＋稀疏检查点，降低快照内存占用。
3. 然后增加分块查询、预取、取消和随机跳转，每项分别提交验收。
4. 最后处理多会话连续播放：不能简单合并 seq；必须定义会话边界、重复录制和跨会话盘口重置规则。
