

````markdown
# Task 6 · 前端接入 open-stock · MVP 开发文档

> 目标：`https://api.ppro8monitor.com/` 上的所有前端页面，点击股票 symbol → 交易员本机 PPro8 弹出对应 StockWindow。
>
> 手段：每台交易员机器装一份 Node.js 桥接（`open-stock-bridge`），绑 `127.0.0.1:28080`，用管理员身份跑，收到 HTTP 请求后 spawn PowerShell 执行 `open-stock.ps1`，等待结果并把 ps1 的成败精确回传给前端。

---

## 开发原则

- **MVP**：每步只解决一个最小问题，跑通 → 提交 → 下一步
- **一步一验证**：每步末尾必须能 curl / 浏览器 / 命令行看到"成了"
- **Git 兜底**：每步开始前工作区必须 clean，无法定位就 `git reset --hard` 回上一步
- **零回归**：现有 `market-monitor/src/server.js`、其它 API、其它页面在整个 Task 6 里零改动

## 路径约定

| 组件 | 位置 |
|---|---|
| 桥接项目 | `f:\TradingPlatform\market-monitor\YUQIWAN\Live\open-stock-bridge\` |
| PS 脚本（已存在） | `f:\TradingPlatform\market-monitor\YUQIWAN\Live\open-stock.ps1` |
| 前端共享脚本 | `f:\TradingPlatform\market-monitor\market-monitor\public\js\open-stock.js` |
| 前端页面 | `f:\TradingPlatform\market-monitor\market-monitor\public\*.html` |

## 关键约定

| 项 | 值 | 备注 |
|---|---|---|
| 桥接端口 | `28080` | 环境变量 `BRIDGE_PORT` 可覆盖 |
| PS1 超时 | `20000ms` | 环境变量 `PS1_TIMEOUT_MS` 可覆盖；ps1 内部有 30s 死线，20s 覆盖正常路径 |
| CORS 白名单 | `https://api.ppro8monitor.com` | 环境变量 `ALLOWED_ORIGIN` 逗号分隔多值 |
| 交易所参数 | 固定 `b`（BL 市场） | 前端硬编码 |
| Symbol 后缀处理 | 前端剥掉 `.BL` 后缀 | `exchange=b` 已经指定了市场，symbol 只需纯 ticker |
| 权限要求 | **必须以管理员身份运行** | 否则看不到 PPro8 CommandLine |

---

## Step 0 · 前置检查（5 分钟）

**要做什么**
```powershell
node --version    # 期望 >= v20.0.0
npm --version

# 手动跑一次 ps1 确认引擎可用
powershell -ExecutionPolicy Bypass -File "f:\TradingPlatform\market-monitor\YUQIWAN\Live\open-stock.ps1" -Symbol AAPL
```

**DoD**
- Node ≥ 20
- 管理员 PowerShell 跑 ps1 能弹出 AAPL StockWindow

**失败**：先修好 Node / PPro8 / ps1，别进下面任何一步

---

## Step 1 · 桥接骨架 + `/health`（15 分钟）

**要做什么**

1. 建目录并初始化 git
   ```powershell
   cd f:\TradingPlatform\market-monitor\YUQIWAN\Live
   mkdir open-stock-bridge
   cd open-stock-bridge
   git init
   ```

2. 新建 `package.json`
   ```json
   {
     "name": "open-stock-bridge",
     "version": "0.1.0",
     "private": true,
     "main": "server.js",
     "scripts": {
       "start": "node server.js",
       "test": "node --test test/"
     },
     "dependencies": {
       "express": "^4.19.2"
     },
     "engines": {
       "node": ">=20"
     }
   }
   ```

3. 新建 `server.js`
   ```javascript
   'use strict';

   const express = require('express');

   const app = express();
   const PORT = Number(process.env.BRIDGE_PORT || 28080);
   const HOST = '127.0.0.1';
   const VERSION = '0.1.0';

   app.get('/health', (req, res) => {
     res.json({ ok: true, version: VERSION });
   });

   if (require.main === module) {
     app.listen(PORT, HOST, () => {
       console.log(`open-stock-bridge v${VERSION} listening on http://${HOST}:${PORT}`);
     });
   }

   module.exports = app;
   ```

4. 新建 `test/health.test.js`
   ```javascript
   'use strict';

   const { test } = require('node:test');
   const assert = require('node:assert');
   const http = require('node:http');
   const app = require('../server');

   function startServer() {
     return new Promise(resolve => {
       const s = app.listen(0, '127.0.0.1', () => resolve(s));
     });
   }

   function get(server, path) {
     return new Promise((resolve, reject) => {
       const port = server.address().port;
       http.get(`http://127.0.0.1:${port}${path}`, res => {
         let body = '';
         res.on('data', c => body += c);
         res.on('end', () => resolve({ status: res.statusCode, body: JSON.parse(body) }));
       }).on('error', reject);
     });
   }

   test('GET /health returns ok + version', async (t) => {
     const server = await startServer();
     t.after(() => server.close());
     const res = await get(server, '/health');
     assert.equal(res.status, 200);
     assert.equal(res.body.ok, true);
     assert.match(res.body.version, /^\d+\.\d+\.\d+$/);
   });
   ```

5. 新建 `.gitignore`
   ```
   node_modules/
   npm-debug.log
   ```

6. 安装并测试
   ```powershell
   npm install
   npm test
   ```

**验证**
```powershell
node server.js
# 期望日志：open-stock-bridge v0.1.0 listening on http://127.0.0.1:28080

# 另一个终端：
curl http://127.0.0.1:28080/health
# 期望：{"ok":true,"version":"0.1.0"}

netstat -an | findstr 28080
# 期望：只看到 127.0.0.1:28080，绝不能是 0.0.0.0:28080
```

**DoD**
- `npm test` 全绿（1 用例）
- `/health` 返回 200 + JSON
- 只绑 127.0.0.1

**提交**
```powershell
git add .
git commit -m "step1: bridge skeleton + /health"
```

---

## Step 2 · `POST /open-stock`（等结果型）+ ps1 结果解析（35 分钟）

**要做什么**

1. 在 `server.js` 的 `express` require 下面加：
   ```javascript
   const { spawn } = require('child_process');
   const path = require('path');
   ```

2. 在常量区（`VERSION` 后）加：
   ```javascript
   const PS_SCRIPT = path.resolve(__dirname, '..', 'open-stock.ps1');
   const PS1_TIMEOUT_MS = Number(process.env.PS1_TIMEOUT_MS || 20000);
   const SYMBOL_RE = /^[A-Za-z0-9.\-]{1,12}$/;
   const EXCHANGE_RE = /^[A-Za-z]$/;

   const PS1_HINTS = {
     1: 'PPro8 未启动或 session_suffix 找不到',
     3: '参数不合法（ps1 内部校验失败）',
     4: 'PPro8 会话失效，请重启 PPro8',
     5: 'PPro8 窗口无响应（30s 内未就绪）',
     7: 'PPro8 界面元素找不到（UIA 失败）',
   };

   function parsePs1Result(stdout, exitCode) {
     const successLine = /SUCCESS - symbol loaded/.test(stdout);
     const titleMatch = stdout.match(/Title\(after\): '([^']*)'/);
     const title = titleMatch ? titleMatch[1] : null;

     if (exitCode === 0 && successLine) {
       return { ok: true, title };
     }
     if (exitCode === 0) {
       return {
         ok: false,
         error: 'title_unchanged',
         hint: '标题未变化，填单可能失败',
         title,
       };
     }
     return {
       ok: false,
       error: 'ps1_failed',
       exit_code: exitCode,
       hint: PS1_HINTS[exitCode] || `未知错误 (exit ${exitCode})`,
     };
   }
   ```

3. 在 `/health` 路由**之前**加：
   ```javascript
   app.use(express.json({ limit: '1kb' }));
   ```

4. 在 `/health` 路由**之后**加 `/open-stock` 路由：
   ```javascript
   app.post('/open-stock', async (req, res) => {
     const body = req.body || {};
     const symbol = typeof body.symbol === 'string' ? body.symbol.trim() : '';
     const exchange = typeof body.exchange === 'string' && body.exchange ? body.exchange : 'b';

     if (!SYMBOL_RE.test(symbol)) return res.status(400).json({ error: 'invalid_symbol' });
     if (!EXCHANGE_RE.test(exchange)) return res.status(400).json({ error: 'invalid_exchange' });

     const args = [
       '-ExecutionPolicy', 'Bypass',
       '-NoProfile',
       '-File', PS_SCRIPT,
       '-Symbol', symbol.toUpperCase(),
       '-ExchangeSearch', exchange,
     ];

     const startedAt = Date.now();
     let child;
     try {
       child = spawn('powershell.exe', args, {
         stdio: ['ignore', 'pipe', 'pipe'],
         windowsHide: true,
       });
     } catch (err) {
       console.error(`[open-stock] spawn failed: ${err.message}`);
       return res.status(500).json({ ok: false, error: 'spawn_failed', message: err.message });
     }

     let stdout = '', stderr = '';
     child.stdout.on('data', d => stdout += d.toString());
     child.stderr.on('data', d => stderr += d.toString());

     const outcome = await new Promise(resolve => {
       const timer = setTimeout(() => {
         try { child.kill('SIGKILL'); } catch (_) {}
         resolve({ timeout: true });
       }, PS1_TIMEOUT_MS);
       child.on('close', code => { clearTimeout(timer); resolve({ code }); });
       child.on('error', err => { clearTimeout(timer); resolve({ spawnError: err.message }); });
     });

     const elapsedMs = Date.now() - startedAt;

     if (outcome.timeout) {
       console.warn(`[open-stock] symbol=${symbol} TIMEOUT after ${elapsedMs}ms`);
       return res.status(504).json({
         ok: false, error: 'timeout',
         hint: `ps1 超过 ${PS1_TIMEOUT_MS / 1000}s 未返回`,
         elapsed_ms: elapsedMs,
         log: stdout.slice(-500),
       });
     }
     if (outcome.spawnError) {
       return res.status(500).json({ ok: false, error: 'spawn_error', message: outcome.spawnError });
     }

     const parsed = parsePs1Result(stdout, outcome.code);
     console.log(`[open-stock] symbol=${symbol} exit=${outcome.code} elapsed=${elapsedMs}ms ok=${parsed.ok}`);

     if (parsed.ok) {
       return res.json({ ok: true, symbol: symbol.toUpperCase(), title: parsed.title, elapsed_ms: elapsedMs });
     }
     return res.status(parsed.error === 'ps1_failed' ? 502 : 500).json({
       ...parsed,
       symbol: symbol.toUpperCase(),
       elapsed_ms: elapsedMs,
       log: stdout.slice(-500),
       stderr: stderr.slice(-500),
     });
   });
   ```

5. 把 `parsePs1Result` 挂到 exports 便于测试。在 `module.exports = app;` 后追加：
   ```javascript
   module.exports.parsePs1Result = parsePs1Result;
   ```

6. 在 ps1 顶部加一行注释（可选但强烈建议）：
   ```powershell
   # ⚠️ 以下两行输出被 open-stock-bridge 用作成功信号，请勿修改：
   #   "SUCCESS - symbol loaded"
   #   "Title(after): '<title>'"
   ```

7. 新建 `test/open-stock.test.js`（校验层测试）
   ```javascript
   'use strict';

   const { test } = require('node:test');
   const assert = require('node:assert');
   const http = require('node:http');
   const app = require('../server');

   function startServer() {
     return new Promise(resolve => {
       const s = app.listen(0, '127.0.0.1', () => resolve(s));
     });
   }

   function post(server, path, body) {
     return new Promise((resolve, reject) => {
       const port = server.address().port;
       const payload = JSON.stringify(body);
       const req = http.request({
         host: '127.0.0.1', port, path, method: 'POST',
         headers: { 'Content-Type': 'application/json', 'Content-Length': Buffer.byteLength(payload) },
       }, res => {
         let buf = '';
         res.on('data', c => buf += c);
         res.on('end', () => resolve({ status: res.statusCode, body: JSON.parse(buf || '{}') }));
       });
       req.on('error', reject);
       req.write(payload);
       req.end();
     });
   }

   test('POST /open-stock rejects invalid symbol', async (t) => {
     const server = await startServer();
     t.after(() => server.close());
     const res = await post(server, '/open-stock', { symbol: 'AAPL; rm -rf /' });
     assert.equal(res.status, 400);
     assert.equal(res.body.error, 'invalid_symbol');
   });

   test('POST /open-stock rejects invalid exchange', async (t) => {
     const server = await startServer();
     t.after(() => server.close());
     const res = await post(server, '/open-stock', { symbol: 'AAPL', exchange: 'XX' });
     assert.equal(res.status, 400);
     assert.equal(res.body.error, 'invalid_exchange');
   });

   test('POST /open-stock rejects missing symbol', async (t) => {
     const server = await startServer();
     t.after(() => server.close());
     const res = await post(server, '/open-stock', {});
     assert.equal(res.status, 400);
   });
   ```

8. 新建 `test/parse-ps1.test.js`（纯函数测试，快、无依赖）
   ```javascript
   'use strict';

   const { test } = require('node:test');
   const assert = require('node:assert');
   const { parsePs1Result } = require('../server');

   test('parsePs1Result: happy path (exit 0 + SUCCESS + title)', () => {
     const stdout = `
   HWND: 999
   SetValue: AAPL
   Title(after): 'AAPL - Apple Inc.'
   SUCCESS - symbol loaded
   `;
     const r = parsePs1Result(stdout, 0);
     assert.equal(r.ok, true);
     assert.equal(r.title, 'AAPL - Apple Inc.');
   });

   test('parsePs1Result: exit 0 but title unchanged', () => {
     const stdout = `Title(after): 'Stock Window'\nTitle unchanged - submit may have failed.\n`;
     const r = parsePs1Result(stdout, 0);
     assert.equal(r.ok, false);
     assert.equal(r.error, 'title_unchanged');
     assert.equal(r.title, 'Stock Window');
   });

   test('parsePs1Result: exit 1 (no session_suffix)', () => {
     const r = parsePs1Result('', 1);
     assert.equal(r.ok, false);
     assert.equal(r.error, 'ps1_failed');
     assert.equal(r.exit_code, 1);
     assert.match(r.hint, /PPro8|session_suffix/);
   });

   test('parsePs1Result: exit 5 (window not ready)', () => {
     const r = parsePs1Result('Window not ready in 30s\n', 5);
     assert.equal(r.exit_code, 5);
     assert.match(r.hint, /无响应|未就绪/);
   });

   test('parsePs1Result: unknown exit code', () => {
     const r = parsePs1Result('', 99);
     assert.equal(r.exit_code, 99);
     assert.match(r.hint, /未知/);
   });
   ```

**验证**
```powershell
# 1) 单元测试（不涉及真 ps1）
npm test
# 期望：# pass 9  (health×1 + validation×3 + parse×5)

# 2) 起服务（管理员 PPro8 已开）
node server.js

# 3) 合法路径
curl -X POST http://127.0.0.1:28080/open-stock ^
  -H "Content-Type: application/json" -d "{\"symbol\":\"AAPL\"}"
# 期望：3-5s 后 200 {"ok":true,"symbol":"AAPL","title":"AAPL - ...","elapsed_ms":3xxx}
# 桌面 PPro8 弹出 AAPL StockWindow

# 4) PPro8 关掉后
curl -X POST http://127.0.0.1:28080/open-stock -H "Content-Type: application/json" -d "{\"symbol\":\"AAPL\"}"
# 期望：<2s 后 502 {"ok":false,"error":"ps1_failed","exit_code":1,"hint":"PPro8 未启动或 session_suffix 找不到",...}

# 5) 非法 symbol
curl -X POST http://127.0.0.1:28080/open-stock -H "Content-Type: application/json" -d "{\"symbol\":\"; ls\"}"
# 期望：400 {"error":"invalid_symbol"}
```

**DoD**
- 9 个单元测试全绿
- 合法路径返 200 + 真实 title + elapsed_ms 合理
- PPro8 未启动时快速失败（<2s），502 + 明确 hint
- 非法 symbol / exchange 瞬间 400
- 服务端每次请求打印 `[open-stock] symbol=X exit=N elapsed=Xms ok=true/false`

**提交**
```powershell
git add .
git commit -m "step2: POST /open-stock waits for ps1 result + parse"
```

---

## Step 3 · CORS + PNA 头（20 分钟）

**要做什么**

1. 在 `server.js` 常量区加：
   ```javascript
   const ALLOWED_ORIGINS = (process.env.ALLOWED_ORIGIN || 'https://api.ppro8monitor.com')
     .split(',').map(s => s.trim()).filter(Boolean);
   ```

2. 在 `app.use(express.json...)` **之前**插入 CORS 中间件：
   ```javascript
   app.use((req, res, next) => {
     const origin = req.headers.origin;
     if (origin && ALLOWED_ORIGINS.includes(origin)) {
       res.setHeader('Access-Control-Allow-Origin', origin);
       res.setHeader('Vary', 'Origin');
       res.setHeader('Access-Control-Allow-Methods', 'POST, GET, OPTIONS');
       res.setHeader('Access-Control-Allow-Headers', 'Content-Type');
       res.setHeader('Access-Control-Allow-Private-Network', 'true');
       res.setHeader('Access-Control-Max-Age', '3600');
     } else if (origin) {
       console.warn(`[CORS] Rejected origin: ${origin}`);
     }
     if (req.method === 'OPTIONS') return res.status(204).end();
     next();
   });
   ```

3. 启动日志加一行：
   ```javascript
   console.log(`  ALLOWED_ORIGINS: ${ALLOWED_ORIGINS.join(', ')}`);
   ```

4. 新建 `test/cors.test.js`
   ```javascript
   'use strict';

   const { test } = require('node:test');
   const assert = require('node:assert');
   const http = require('node:http');
   const app = require('../server');

   function startServer() {
     return new Promise(resolve => {
       const s = app.listen(0, '127.0.0.1', () => resolve(s));
     });
   }

   function preflight(server, origin) {
     return new Promise((resolve, reject) => {
       const port = server.address().port;
       const req = http.request({
         host: '127.0.0.1', port, path: '/open-stock', method: 'OPTIONS',
         headers: {
           'Origin': origin,
           'Access-Control-Request-Method': 'POST',
           'Access-Control-Request-Headers': 'content-type',
           'Access-Control-Request-Private-Network': 'true',
         },
       }, res => resolve({ status: res.statusCode, headers: res.headers }));
       req.on('error', reject);
       req.end();
     });
   }

   test('OPTIONS from allowed origin returns full CORS+PNA', async (t) => {
     const server = await startServer();
     t.after(() => server.close());
     const res = await preflight(server, 'https://api.ppro8monitor.com');
     assert.equal(res.status, 204);
     assert.equal(res.headers['access-control-allow-origin'], 'https://api.ppro8monitor.com');
     assert.equal(res.headers['access-control-allow-private-network'], 'true');
     assert.match(res.headers['access-control-allow-methods'], /POST/);
   });

   test('OPTIONS from unknown origin omits CORS headers', async (t) => {
     const server = await startServer();
     t.after(() => server.close());
     const res = await preflight(server, 'https://evil.example.com');
     assert.equal(res.status, 204);
     assert.equal(res.headers['access-control-allow-origin'], undefined);
   });
   ```

**验证**
```powershell
npm test
# 期望：# pass 11 (前 9 + CORS×2)

node server.js
# 启动日志应新增：  ALLOWED_ORIGINS: https://api.ppro8monitor.com

# 合法 origin preflight
curl -i -X OPTIONS http://127.0.0.1:28080/open-stock ^
  -H "Origin: https://api.ppro8monitor.com" ^
  -H "Access-Control-Request-Method: POST" ^
  -H "Access-Control-Request-Headers: content-type" ^
  -H "Access-Control-Request-Private-Network: true"
# 期望：204，响应头含
#   Access-Control-Allow-Origin: https://api.ppro8monitor.com
#   Access-Control-Allow-Private-Network: true

# 非法 origin
curl -i -X OPTIONS http://127.0.0.1:28080/open-stock -H "Origin: https://evil.com" -H "Access-Control-Request-Method: POST"
# 期望：204，但无 Access-Control-Allow-Origin
```

**DoD**
- 11 单元测试全绿
- 合法 origin 的 OPTIONS 返 PNA 头
- 非法 origin 无 CORS 头
- Step 2 的 POST 未回归（重跑一次 curl POST 验证）

**提交**
```powershell
git add .
git commit -m "step3: CORS + PNA headers"
```

---

## Step 4 · 管理员启动脚本 + 权限自检 + README（15 分钟）

> ⚠️ **这一步的核心是权限**：非管理员进程看不到 PPro8 的 CommandLine，ps1 会报 "No PPro8 process with session_suffix found"。

**要做什么**

1. 在 `server.js` `require` 区扩展：
   ```javascript
   const { spawn, execSync } = require('child_process');
   ```

2. 在 `parsePs1Result` 之后加：
   ```javascript
   function checkAdminOnWindows() {
     if (process.platform !== 'win32') return;
     try {
       execSync('net session', { stdio: 'ignore' });
       console.log('  Elevated:       YES (admin token detected)');
     } catch (_) {
       console.warn('');
       console.warn('  ⚠️  警告：进程未以管理员权限运行');
       console.warn('  ⚠️  spawned PowerShell 将看不到 PPro8 的 CommandLine');
       console.warn('  ⚠️  open-stock.ps1 会报 "No PPro8 process with session_suffix found"');
       console.warn('  ⚠️  正确做法：右键 start-bridge.bat → 以管理员身份运行');
       console.warn('');
     }
   }
   ```

3. 在 `app.listen` 回调里调一次：
   ```javascript
   app.listen(PORT, HOST, () => {
     console.log(`open-stock-bridge v${VERSION} listening on http://${HOST}:${PORT}`);
     console.log(`  PS_SCRIPT:      ${PS_SCRIPT}`);
     console.log(`  ALLOWED_ORIGINS: ${ALLOWED_ORIGINS.join(', ')}`);
     checkAdminOnWindows();
   });
   ```

4. 新建 `start-bridge.bat`
   ```bat
   @echo off
   setlocal

   REM ── 管理员权限自检 ──
   NET SESSION >nul 2>&1
   if %errorLevel% NEQ 0 (
       echo.
       echo [错误] open-stock-bridge 需要管理员权限
       echo.
       echo 原因：非管理员进程看不到 PPro8 的 CommandLine，
       echo       ps1 会报 "No PPro8 process with session_suffix found"。
       echo.
       echo 解决：关闭本窗口，右键 start-bridge.bat -^> "以管理员身份运行"
       echo.
       pause
       exit /b 1
   )

   pushd "%~dp0"
   echo Starting open-stock-bridge as administrator...
   node server.js
   echo.
   echo Bridge exited. Press any key to close this window.
   pause > nul
   ```

5. 新建 `README.md`
   ````markdown
   # open-stock-bridge

   浏览器点击股票 → 本机 PPro8 打开 StockWindow 的本地桥接服务。

   ## 前置

   - Windows 10/11
   - Node.js 20+（[nodejs.org](https://nodejs.org)）
   - PPro8 已运行且已登录

   ## 首次安装

   ```powershell
   cd f:\TradingPlatform\market-monitor\YUQIWAN\Live\open-stock-bridge
   npm install
   ```

   ## 日常启动

   **必须以管理员身份运行**：右键 `start-bridge.bat` → "以管理员身份运行"。

   看到这几行说明就绪：
   ```
   open-stock-bridge v0.1.0 listening on http://127.0.0.1:28080
     PS_SCRIPT:       ...\open-stock.ps1
     ALLOWED_ORIGINS: https://api.ppro8monitor.com
     Elevated:        YES (admin token detected)
   ```

   若看到 `⚠️ 进程未以管理员权限运行`，关闭窗口重新以管理员启动。

   ## 为什么必须管理员

   Windows 下非管理员进程无法读取其它进程的 `CommandLine`。`open-stock.ps1` 依赖从 PPro8 主进程的
   `-session_suffix=YYYY-MM-DD` 参数借用会话，所以桥接必须以管理员身份运行，spawn 出来的
   `powershell.exe` 才能继承 admin token 看到 PPro8 命令行。

   ## 首次点击时的浏览器提示

   Chrome/Edge 首次从 `https://api.ppro8monitor.com` 调 `127.0.0.1:28080` 时，
   浏览器可能弹一次"允许该网站访问私有网络"，选 **允许**。

   ## 配置项（环境变量）

   | 变量 | 默认 | 说明 |
   |---|---|---|
   | `BRIDGE_PORT` | `28080` | 监听端口 |
   | `PS1_TIMEOUT_MS` | `20000` | ps1 执行超时（毫秒）|
   | `ALLOWED_ORIGIN` | `https://api.ppro8monitor.com` | CORS 白名单，逗号分隔多值 |

   ## 排错

   | 现象 | 原因 | 处理 |
   |---|---|---|
   | 启动横幅有 `⚠️` 而不是 `Elevated: YES` | 非管理员启动 | 右键 → 以管理员身份运行 |
   | 请求返回 502, exit_code=1, hint 含 "session_suffix" | PPro8 未启动 或 桥接非管理员 | 先检查 PPro8；管理员启动 bat |
   | 请求返回 502, exit_code=5 | PPro8 无响应 | 手动跑 `open-stock.ps1 -Symbol AAPL` 定位 |
   | 请求返回 504 timeout | ps1 卡住 | 看响应体 log 字段的 stdout 尾部 |
   | 前端点击无反应，Console 报 CORS | Origin 不在白名单 | 检查桥接日志有无 `[CORS] Rejected origin` |
   | `EADDRINUSE` | 28080 被占用 | `set BRIDGE_PORT=28081` 后重启 |
   ````

**验证**
```powershell
# 1) 非管理员双击（对照）
#    期望：bat 立刻输出错误，不进入 node，pause 等回车

# 2) 右键 → 以管理员身份运行
#    期望窗口顶部有：
#    open-stock-bridge v0.1.0 listening on http://127.0.0.1:28080
#      PS_SCRIPT:       ...\open-stock.ps1
#      ALLOWED_ORIGINS: https://api.ppro8monitor.com
#      Elevated:        YES (admin token detected)

# 3) 管理员起 bat 后 curl 完整业务路径
curl -X POST http://127.0.0.1:28080/open-stock -H "Content-Type: application/json" -d "{\"symbol\":\"AAPL\"}"
# 期望：200 + PPro8 弹窗

# 4) 直接非管理员 node server.js（绕过 bat 的场景）
node server.js
# 期望：服务能起，但 stdout 显示 ⚠️ 警告块
```

**DoD**
- 非管理员双击 bat 立刻被拒
- 管理员启动 bat 后 Node 自检输出 `Elevated: YES`
- 完整业务路径管理员下 curl 能开窗

**提交**
```powershell
git add .
git commit -m "step4: admin check + start-bridge.bat + README"
```

**至此后端完全独立可用。** 后端不再动，接下来搞前端。

---

## Step 5 · 前端脚本 + 单页试点（30 分钟）

**要做什么**

切到 market-monitor 前端仓库：
```powershell
cd f:\TradingPlatform\market-monitor\market-monitor
git checkout -b feature/open-stock-frontend
```

1. 新建 `public/js/open-stock.js`
   ```javascript
   /**
    * open-stock.js — 点击 .symbol 单元格调用本机桥接开 PPro8 StockWindow
    *
    * 用法：在页面 </body> 前加 <script src="/js/open-stock.js" defer></script>
    * 可选覆盖：window.OPEN_STOCK_BRIDGE_PORT = 28081;
    */
   (function () {
     'use strict';

     const PORT = (typeof window.OPEN_STOCK_BRIDGE_PORT === 'number')
       ? window.OPEN_STOCK_BRIDGE_PORT : 28080;
     const BRIDGE = `http://127.0.0.1:${PORT}/open-stock`;
     const SYMBOL_RE = /^[A-Za-z0-9.\-]{1,12}$/;
     const IN_FLIGHT = new Set();

     // 注入极简样式
     const style = document.createElement('style');
     style.textContent = `
       .symbol { cursor: pointer; }
       .symbol:hover { text-decoration: underline; }
       .open-stock-toast {
         position: fixed; right: 20px; bottom: 20px;
         padding: 10px 16px; border-radius: 6px;
         color: #fff; font-size: 13px; z-index: 99999;
         box-shadow: 0 2px 10px rgba(0,0,0,.3);
         transition: opacity .3s; opacity: 1;
         max-width: 400px;
       }
       .open-stock-toast + .open-stock-toast { bottom: 70px; }
       .open-stock-toast.ok   { background: #26a69a; }
       .open-stock-toast.warn { background: #ef6c00; }
       .open-stock-toast.err  { background: #ef5350; }
       .open-stock-toast.fade { opacity: 0; }
     `;
     document.head.appendChild(style);

     function toast(msg, kind, sticky) {
       const el = document.createElement('div');
       el.className = `open-stock-toast ${kind || 'ok'}`;
       el.textContent = msg;
       document.body.appendChild(el);
       if (!sticky) {
         setTimeout(() => el.classList.add('fade'), 2200);
         setTimeout(() => el.remove(), 2600);
       }
       return el;
     }

     async function openStock(symbol) {
       if (IN_FLIGHT.has(symbol)) return;
       IN_FLIGHT.add(symbol);
       const pending = toast(`发送中 ${symbol}...`, 'ok', /*sticky*/ true);

       try {
         const res = await fetch(BRIDGE, {
           method: 'POST',
           headers: { 'Content-Type': 'application/json' },
           body: JSON.stringify({ symbol, exchange: 'b' }),
         });
         const body = await res.json().catch(() => ({}));
         pending.remove();

         if (res.ok && body.ok) {
           toast(`已开 ${symbol}${body.title ? ` — ${body.title}` : ''}`, 'ok');
           return;
         }
         if (res.status === 400) {
           toast(`参数错误：${body.error || 'invalid'}`, 'err');
           return;
         }
         if (res.status === 504) {
           toast(`超时：PPro8 无响应`, 'err');
           return;
         }
         if (res.status === 502) {
           toast(body.hint || `失败 (exit ${body.exit_code || '?'})`, 'err');
           console.warn('[open-stock] ps1 log:', body.log);
           return;
         }
         toast(`失败 (${res.status})`, 'err');
       } catch (e) {
         pending.remove();
         toast('桥接未启动，请以管理员身份运行 start-bridge.bat', 'warn');
       } finally {
         IN_FLIGHT.delete(symbol);
       }
     }

     document.addEventListener('click', function (e) {
       const cell = e.target.closest && e.target.closest('.symbol');
       if (!cell) return;
       const raw = (cell.dataset.symbol || cell.textContent || '').trim().toUpperCase();
       // ── 剥掉 .BL 后缀：ExchangeSearch=b 已指定 BL 市场，symbol 字段不应带后缀 ── 
       const symbol = raw.replace(/\.BL$/, '');
       if (!SYMBOL_RE.test(symbol)) return;
       e.preventDefault();
       openStock(symbol);
     });

     console.log(`[open-stock] enabled, bridge=${BRIDGE}`);
   })();
   ```

2. 修改 `public/ranking.html`，在 `</body>` 之前追加：
   ```html
       <script src="/js/open-stock.js" defer></script>
   ```

**验证**
```powershell
# 1) 起 market-monitor 后端
cd f:\TradingPlatform\market-monitor\market-monitor
npm start

# 2) 管理员起桥接（另一个终端）
#    双击 start-bridge.bat（右键 → 以管理员身份运行）

# 3) 浏览器打开 http://localhost:3000/ranking
#    DevTools Console 应有: [open-stock] enabled, bridge=http://127.0.0.1:28080/open-stock

# 4) 点任意一个 symbol
#    期望：先出 "发送中 XXX..."，3-5s 后替换成 "已开 XXX — <title>"，PPro8 弹窗

# 5) 快速连点同一个 symbol 三次
#    期望：只发一次请求（防重）

# 6) 关闭桥接窗口再点
#    期望：橙色 toast "桥接未启动..."

# 7) 关掉 PPro8 再点
#    期望：红色 toast "PPro8 未启动或 session_suffix 找不到"
```

**DoD**
- 本地 ranking 页点 symbol 能开窗
- 三种错误路径 toast 分色显示（绿/橙/红）
- Console 无错
- ranking 页原有排序/筛选/刷新零回归

**提交**
```powershell
git add public/js/open-stock.js public/ranking.html
git commit -m "step5: open-stock frontend + ranking.html pilot"
```

---

## Step 6 · 铺开到全部页面（20 分钟）

**要做什么**

对以下 20 个 HTML 文件（都在 `market-monitor/public/`），在 `</body>` 之前插入：
```html
    <script src="/js/open-stock.js" defer></script>
```

清单：
- `index.html`
- `abnormal-trades.html`
- `active-trading.html`
- `alerts.html`
- `boundary-alerts.html`
- `crossed-market.html`
- `hill-alerts.html`
- `hills.html`
- `l2_alert_history.html`
- `large-orders.html`
- `rect-alerts.html`
- `screener.html`
- `screener-breakout.html`
- `screener-oscillator.html`
- `screener-range.html`
- `screener-stable.html`
- `swing-screener.html`
- `volume-alerts.html`
- `volume-chart.html`
- `volume-surge.html`

（`ranking.html` 已在 Step 5 加过）

**符号 class 一致性**：脚本靠 `.symbol` class 或 `data-symbol` 属性触发。若某页面 symbol 单元格用了别的 class（例如 L2 页可能是 `stock_code`），二选一：
- 加 class：`<td class="symbol other-class">`
- 加 data 属性：`<td class="other-class" data-symbol="AAPL">`

**验证** — 高频页抽验 checklist（不需要 20 个都跑）：
```
[ ] ranking.html          — Step 5 已验
[ ] active-trading.html   — 点 symbol
[ ] boundary-alerts.html  — 点 symbol
[ ] screener.html         — 点 symbol
[ ] screener-stable.html  — 点 symbol
[ ] hill-alerts.html      — 点 symbol
[ ] l2_alert_history.html — 点 stock_code（可能要加 class 或 data-symbol）
[ ] abnormal-trades.html  — 点 symbol
```

每个页面：
1. 打开 → Console 看到 `[open-stock] enabled, ...`
2. 点表格 symbol → 桥接日志有请求，右下角 toast，PPro8 弹窗
3. 页面本身原有功能零回归

**DoD**
- 至少 6 个高频页抽验通过
- 任意页面 Console 无 `open-stock.js` 报错

**提交**
```powershell
git add public/
git commit -m "step6: enable open-stock script on all pages"
```

---

## Step 7 · 生产环境端到端验证（15 分钟）

> 这一步不改代码，纯真机验证。

**要做什么**

1. 部署 Step 5-6 的前端变更到 `api.ppro8monitor.com`（按你现有部署流程）
2. 在**一台真实交易员机器**上：
   - 装 Node.js 20+
   - 从中央位置拷 `open-stock-bridge/` 整个目录（或做成 zip 分发）
   - `npm install`
   - **右键 `start-bridge.bat` → 以管理员身份运行**
3. 打开 `https://api.ppro8monitor.com/ranking`
4. Chrome 首次可能提示"允许该网站访问私有网络"，选 **允许**
5. 点股票

**验证 checklist**
```
[ ] 桥接窗口顶部输出 "Elevated: YES (admin token detected)"
    → 若为 ⚠️ 警告，立刻停下重启桥接
[ ] 从外网 HTTPS 打开页面 → 页面正常
[ ] 首次点击 symbol：Chrome 弹权限提示 → 允许
[ ] 权限允许后：toast 显示 "已开 XXX — <title>"，PPro8 弹对应 StockWindow
[ ] 二次点其他 symbol：直接生效，无提示
[ ] 故意非管理员启动 bat：直接被拒
[ ] 关掉桥接再点：toast "桥接未启动..."
[ ] PPro8 未登录时点：toast 显示 hint 含 "PPro8 未启动或 session_suffix..."
```

**DoD**
- 至少 1 台真实交易员机器完整走通"5 分钟安装 + 点击开窗"流程
- 所有已知异常路径都有清晰的用户可见反馈

**无代码改动，无需提交**

---

## 最终目录结构

```
market-monitor/
├── YUQIWAN/
│   └── Live/
│       ├── open-stock.ps1                      (已存在，Step 2 加 3 行注释)
│       └── open-stock-bridge/                  (Step 1-4 新建)
│           ├── .git/
│           ├── .gitignore
│           ├── package.json
│           ├── package-lock.json
│           ├── server.js
│           ├── start-bridge.bat
│           ├── README.md
│           └── test/
│               ├── health.test.js
│               ├── open-stock.test.js
│               ├── parse-ps1.test.js
│               └── cors.test.js
└── market-monitor/
    └── public/
        ├── js/
        │   └── open-stock.js                   (Step 5 新建)
        ├── ranking.html                        (Step 5 追加 1 行)
        ├── active-trading.html                 (Step 6 追加 1 行)
        └── ... (Step 6 其余 19 个页面各追加 1 行)
```

## 测试用例总览

| 文件 | 用例数 | 依赖 |
|---|---|---|
| `test/health.test.js` | 1 | 无 |
| `test/open-stock.test.js` | 3 | 无（都走 400 分支）|
| `test/parse-ps1.test.js` | 5 | 无（纯函数）|
| `test/cors.test.js` | 2 | 无 |
| **合计** | **11** | `npm test` 秒过，零外部依赖 |

真 PowerShell / 真 PPro8 的验证一律走 curl 手工 + Step 7 端到端。

## 整体排错表

| 现象 | 根因 | 处理 |
|---|---|---|
| 桥接窗顶部有 `⚠️` 而不是 `Elevated: YES` | 非管理员 | 右键以管理员启动 bat |
| 502, exit_code=1, hint 含 "session_suffix" | PPro8 未启 或 桥接非管理员 | 先查 PPro8；再确认管理员 |
| 502, exit_code=4 | PPro8 会话失效 | 重启 PPro8 |
| 502, exit_code=5 | PPro8 窗口卡住 | 手动跑 ps1 定位；重启 PPro8 |
| 502, exit_code=7 | UIA 元素找不到 | PPro8 版本可能变了；对照 ps1 里的 AutomationId |
| 504 timeout | ps1 卡住 >20s | 看响应体 log 字段的 stdout 尾部 |
| 前端点击无反应，Console 没 `[open-stock] enabled` | script 标签没加 | grep 该页面 `open-stock.js` |
| Console 报 CORS | Origin 不在白名单 | 桥接日志 `[CORS] Rejected origin`；核对 `ALLOWED_ORIGIN` |
| Console 报 PNA / private network | 缺 PNA 头或首次未允许 | preflight 响应必须有 `Access-Control-Allow-Private-Network: true`；重启浏览器 |
| `net::ERR_FAILED` | 桥接未启 | curl `http://127.0.0.1:28080/health` |
| `EADDRINUSE` | 端口占用 | `set BRIDGE_PORT=28081` |
````

---

