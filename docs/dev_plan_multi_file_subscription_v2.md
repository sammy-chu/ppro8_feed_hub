# ppro8_feed_hub 单进程多文件订阅 — 开发步骤（MVP）

## 目标

让 `ppro8_feed_hub.py` 的 `--file` 支持一次传入多个白名单文件
（如 `--file BL.txt --file TR.txt`），合并去重后在**同一个进程、同一个
`ppro8:` 命名空间**下统一订阅。避免开两个终端造成的 UDP 端口 / 启动清库 /
心跳符号集三处共享状态冲突。

## 原则

- **MVP**：只做"多文件合并订阅"这一件事，下游逻辑一律不动。
- **小步快跑**：一次只改一处，改完立刻验证再进下一步。
- **善用 Git**：每步从干净状态开始，独立 commit；失败果断 `git reset --hard`。

## 影响面

| 文件 | 改动 |
|------|------|
| `ppro8_feed_hub.py` | `--file` 加 `action='append'`；`load_symbols` 拆成 `_load_one_file` + 新 `load_symbols` |
| 启动脚本/文档（Step 4，可选） | hub 调用改为 `--file BL.txt --file TR.txt` |

端口余量：BL.txt 约 5000–6500 只、TR.txt 约 600–800 只，合并去重后约
6000–7000 只。按每 100 只一个端口，TOS 最多用到约 7070，仍在 L2 基址 7100
之下，端口分配无冲突，无需改动。

---

## 前置条件

```bash
cd f:\TradingPlatform\ppro8-feed-hub
git status              # 应显示 nothing to commit（工作区干净）
git log --oneline -3    # 记录当前 HEAD，回滚时用
```

---

## Step 1 — `--file` 支持多次传入

### 要做什么

在 `ppro8_feed_hub.py` 参数区找到（当前约第 130 行）：

```python
# 改前
parser.add_argument('--file',          type=str,   required=True, help='股票白名单 txt 文件')
```

改为：

```python
# 改后
parser.add_argument('--file',          type=str,   action='append', required=True,
                    help='股票白名单 txt 文件，可多次传入，例如 --file BL.txt --file TR.txt')
```

> `action='append'` 让每个 `--file xxx` 追加进列表：单文件时 `args.file == ['BL.txt']`，
> 多文件时 `args.file == ['BL.txt', 'TR.txt']`。

### 如何验证

```bash
# 1) help 正常显示新描述，无语法错误
python ppro8_feed_hub.py --file BL.txt --file TR.txt --help

# 2) 单元验证 append 行为（不依赖 PPro8/Redis）
python -c "import argparse; p=argparse.ArgumentParser(); p.add_argument('--file', action='append', required=True); print(p.parse_args(['--file','BL.txt','--file','TR.txt']).file)"
# 预期输出: ['BL.txt', 'TR.txt']
```

### DoD

- `--help` 正常输出，`--file` 描述已更新，无 traceback。
- 解析 `--file A --file B` 得到列表 `['A', 'B']`。
- 解析单个 `--file A` 得到 `['A']`（后续步骤依赖这个前提）。

### Git

```bash
git add ppro8_feed_hub.py
git commit -m "feat(feed_hub): --file 支持 action=append 多次传入"
```

---

## Step 2 — 拆出 `_load_one_file()`，单文件行为保持不变

### 要做什么

找到当前 `load_symbols()`（当前约第 200 行）：

```python
# 改前
def load_symbols() -> list:
    path = args.file
    if not os.path.exists(path):
        logger.error("白名单文件不存在: %s", path)
        sys.exit(1)
    for enc in ('utf-8-sig', 'utf-8', 'gbk'):
        try:
            with open(path, 'r', encoding=enc) as f:
                syms = [
                    line.strip().split(',')[0].strip().upper()
                    for line in f
                    if line.strip() and not line.startswith('#')
                ]
            logger.info("白名单: %s  %d 只", path, len(syms))
            return syms
        except UnicodeDecodeError:
            continue
    logger.error("无法识别白名单文件编码: %s", path)
    sys.exit(1)
```

**本步只做重构**：把读单个文件的主体原样搬进 `_load_one_file(path)`，
入参从 `args.file` 换成 `path`，其余逻辑（不存在即退出、编码回退、
"白名单: 路径 N 只"日志）一字不改。`load_symbols()` 暂时只转调它、仍读第一个文件，
保证单文件行为逐字节等价：

```python
# 改后
def _load_one_file(path: str) -> list:
    """读取单个白名单文件，返回股票列表。行为与旧 load_symbols 完全一致。"""
    if not os.path.exists(path):
        logger.error("白名单文件不存在: %s", path)
        sys.exit(1)
    for enc in ('utf-8-sig', 'utf-8', 'gbk'):
        try:
            with open(path, 'r', encoding=enc) as f:
                syms = [
                    line.strip().split(',')[0].strip().upper()
                    for line in f
                    if line.strip() and not line.startswith('#')
                ]
            logger.info("白名单: %s  %d 只", path, len(syms))
            return syms
        except UnicodeDecodeError:
            continue
    logger.error("无法识别白名单文件编码: %s", path)
    sys.exit(1)


def load_symbols() -> list:
    # 过渡实现：本步仅重构，仍只读第一个文件，Step 3 再接多文件
    return _load_one_file(args.file[0])
```

> 注意 `args.file[0]`：Step 1 之后 `args.file` 已是列表。

### 如何验证

```bash
# 用临时文件验证解析规则（跳过 #、空行；取逗号前字段；转大写）
python -c "
import tempfile, os, importlib.util, unittest.mock as mock, sys
content = 'aapl\n# comment\n\nTSLA,extra\n  nvda  \n'
p = tempfile.NamedTemporaryFile('w', suffix='.txt', delete=False, encoding='utf-8'); p.write(content); p.close()
with mock.patch('sys.argv', ['ppro8_feed_hub.py', '--file', p.name]):
    spec = importlib.util.spec_from_file_location('hub', 'ppro8_feed_hub.py')
    m = importlib.util.module_from_spec(spec); spec.loader.exec_module(m)
    print(m._load_one_file(p.name))
    assert m._load_one_file(p.name) == ['AAPL', 'TSLA', 'NVDA']
    assert m.load_symbols() == ['AAPL', 'TSLA', 'NVDA']
    print('PASS')
os.unlink(p.name)
"
```

> 若 `exec_module` 因缺少 redis/requests 报错，改为在装有依赖的环境里跑，
> 或临时用 `--file` 指向真实 `BL.txt` 直接启动比对旧日志。

### DoD

- `_load_one_file('BL.txt')` 返回结果与改动前 `load_symbols()` 完全一致。
- 单文件启动日志仍是"白名单: BL.txt  N 只"，无新增/缺失日志行。
- 解析规则不变：跳过 `#` 和空行、取第一个逗号前字段、去空格转大写。

### Git

```bash
git add ppro8_feed_hub.py
git commit -m "refactor(feed_hub): 抽出 _load_one_file，单文件行为不变"
```

---

## Step 3 — `load_symbols()` 遍历多文件并保序去重

### 要做什么

把 Step 2 的过渡版 `load_symbols()` 替换为正式实现：

```python
# 改后
def load_symbols() -> list:
    """加载所有白名单文件，合并去重（保留首次出现顺序）。"""
    all_syms: list = []
    for path in args.file:
        all_syms.extend(_load_one_file(path))
    merged = list(dict.fromkeys(all_syms))   # 保序去重
    if len(args.file) > 1:
        logger.info("合并后共 %d 只（去重前 %d 只，重复 %d 只）",
                    len(merged), len(all_syms), len(all_syms) - len(merged))
    return merged
```

> `dict.fromkeys` 保留首次出现顺序去重；`len(args.file) > 1` 时才打印合并统计，
> 单文件日志与旧版完全一致。

### 如何验证

```bash
# 合并去重逻辑（两文件有重叠）
python -c "
import tempfile, os, importlib.util, unittest.mock as mock, sys
f1 = tempfile.NamedTemporaryFile('w', suffix='.txt', delete=False, encoding='utf-8'); f1.write('AAPL\nTSLA\nNVDA\n'); f1.close()
f2 = tempfile.NamedTemporaryFile('w', suffix='.txt', delete=False, encoding='utf-8'); f2.write('TSLA\nMETA\nNVDA\n'); f2.close()
with mock.patch('sys.argv', ['ppro8_feed_hub.py', '--file', f1.name, '--file', f2.name]):
    spec = importlib.util.spec_from_file_location('hub', 'ppro8_feed_hub.py')
    m = importlib.util.module_from_spec(spec); spec.loader.exec_module(m)
    r = m.load_symbols()
    print(r)
    assert r == ['AAPL','TSLA','NVDA','META'], r   # 保序、TSLA/NVDA 各一次
    print('PASS')
os.unlink(f1.name); os.unlink(f2.name)
"
```

### DoD

- 两个有重叠的文件合并后，重复 symbol 只保留一次，顺序为首次出现顺序。
- 多文件启动时依次打印每个文件计数 + "合并后共 N 只（去重前 M 只，重复 K 只）"。
- 单文件启动**不**打印"合并后"那行，行为与 Step 2 一致。

### Git

```bash
git add ppro8_feed_hub.py
git commit -m "feat(feed_hub): load_symbols 支持多文件合并去重"
```

---

## Step 4 —（需 PPro8 + Redis 在线）端到端联调

### 要做什么

真实启动，用 BL + TR 双文件跑一遍：

```bash
python ppro8_feed_hub.py --file BL.txt --file TR.txt
```

（可选常态化）把启动脚本 / 文档里对 hub 的调用也改成传两个文件。

### 如何验证

启动日志应包含：

```
白名单: BL.txt  XXXX 只
白名单: TR.txt  XXX 只
合并后共 XXXX 只（去重前 XXXX 只，重复 XX 只）
股票: XXXX 只  TOS UDP: 7000~  L2/L1 UDP: 7100~
```

另开终端查 Redis：

```bash
# 订阅集合数量 == 合并去重后的数量
redis-cli SCARD ppro8:hub:symbols

# 抽查一只 TR 股票确实有数据（任选 TR.txt 里的一只，如 AKBNK.TR）
redis-cli EXISTS ppro8:l1:AKBNK.TR
redis-cli XLEN   ppro8:tos:AKBNK.TR

# 抽查一只 BL 股票仍有数据
redis-cli EXISTS ppro8:l1:AAPL.BL

# 心跳存活
redis-cli GET ppro8:hub:heartbeat
```

### DoD

- 日志出现两文件计数 + 合并统计。
- TOS 端口从 7000 起连续分配、不越过 7100；L2 从 7100 起连续分配。
- `SCARD ppro8:hub:symbols` == 合并去重后的数量，且无重复。
- 至少一只 BL 和一只 TR 股票都能查到 L1/TOS 数据。
- 进程稳定运行、无异常退出；Ctrl+C 能正常退出。

### Git

```bash
# 若改了启动脚本/文档
git add start_all.py start_all.bat docs/
git commit -m "chore: hub 启动改为 BL.txt + TR.txt 双文件订阅"
```

---

## 回滚方案

任一步骤失败：

```bash
git reset --hard HEAD~1   # 回退最近一次 commit
# 或还没 commit 时：
git checkout -- ppro8_feed_hub.py
```

---

## 完成标志（整体 DoD）

- 单进程一条命令即可同时订阅 BL 和 TR，数据都落在 `ppro8:` 命名空间。
- 单文件老用法 `--file BL.txt` 行为、日志与改动前完全一致。
- 无 UDP 端口冲突、无启动清库互删、无心跳符号集抖动（这正是不开两个终端的原因）。
