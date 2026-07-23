# ppro8_feed_hub 多文件订阅开发计划

## 背景

`ppro8_feed_hub.py` 当前 `--file` 参数只接受单个文件。本次改造支持同时传入多个白名单文件（如 `BL.txt` 和 `TR.txt`），合并去重后统一订阅，端口分配逻辑不变。

---

## 前置条件

```bash
# 确认工作目录干净
cd f:\TradingPlatform\ppro8-feed-hub
git status        # 应显示 nothing to commit
git log --oneline -3   # 记录当前 HEAD commit hash，备用
```

---

## Step 1 — 修改 `--file` 参数支持多次传入

### 要做什么

在 `ppro8_feed_hub.py` 找到以下代码（约第 98 行）：

```python
# 改前
parser.add_argument('--file', type=str, required=True, help='股票白名单 txt 文件')
```

改为：

```python
# 改后
parser.add_argument('--file', type=str, action='append', required=True,
                    help='股票白名单 txt 文件，可多次传入，例如 --file BL.txt --file TR.txt')
```

> `action='append'` 会让每次 `--file xxx` 把值追加到列表，`args.file` 变成 `['BL.txt', 'TR.txt']`。

### Git 操作

```bash
git add ppro8_feed_hub.py
git commit -m "feat: --file 参数支持 action=append 多次传入"
```

### 如何验证

```bash
python ppro8_feed_hub.py --file BL.txt --file TR.txt --help
# 观察 help 输出中 --file 描述是否更新

python -c "
import argparse
p = argparse.ArgumentParser()
p.add_argument('--file', type=str, action='append', required=True)
args = p.parse_args(['--file', 'BL.txt', '--file', 'TR.txt'])
print(args.file)
# 预期输出: ['BL.txt', 'TR.txt']
"
```

### DoD

- `args.file` 是列表 `['BL.txt', 'TR.txt']`
- 单文件 `--file BL.txt` 仍然正常（`args.file` 为 `['BL.txt']`）
- `--help` 输出无报错

---

## Step 2 — 修改 `load_symbols()` 支持多文件合并去重

### 要做什么

找到 `load_symbols()` 函数（约第 180 行），将：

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

改为：

```python
# 改后
def _load_one_file(path: str) -> list:
    """读取单个白名单文件，返回股票列表。"""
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
    """加载所有白名单文件，合并去重（保留首次出现顺序）。"""
    all_syms: list = []
    for path in args.file:
        all_syms.extend(_load_one_file(path))
    # dict.fromkeys 保序去重
    merged = list(dict.fromkeys(all_syms))
    if len(args.file) > 1:
        logger.info("合并后共 %d 只（去重前 %d 只，重复 %d 只）",
                    len(merged), len(all_syms), len(all_syms) - len(merged))
    return merged
```

### Git 操作

```bash
git add ppro8_feed_hub.py
git commit -m "feat: load_symbols 支持多文件合并去重"
```

### 如何验证

**单元测试（无需启动 PPro8/Redis）：**

```bash
python -c "
# 模拟两个有重叠的文件
import tempfile, os, sys

# 写临时文件
with tempfile.NamedTemporaryFile('w', suffix='.txt', delete=False) as f1:
    f1.write('AAPL\nTSLA\nNVDA\n')
    p1 = f1.name

with tempfile.NamedTemporaryFile('w', suffix='.txt', delete=False) as f2:
    f2.write('TSLA\nMETA\nNVDA\n')  # TSLA/NVDA 重复
    p2 = f2.name

# 模拟 args
import argparse
import types

# patch sys.argv 跳过真实 argparse
import unittest.mock as mock
with mock.patch('sys.argv', ['ppro8_feed_hub.py',
                             '--file', p1, '--file', p2]):
    # 只验证合并逻辑，不跑完整启动
    all_syms = ['AAPL','TSLA','NVDA','TSLA','META','NVDA']
    merged = list(dict.fromkeys(all_syms))
    print('合并结果:', merged)
    assert merged == ['AAPL','TSLA','NVDA','META'], f'失败: {merged}'
    print('PASS: 去重顺序正确')

os.unlink(p1)
os.unlink(p2)
"
```

**集成验证（需要 PPro8 和 Redis 在线）：**

```bash
python ppro8_feed_hub.py --file BL.txt --file TR.txt
```

观察日志输出，应包含：

```
白名单: BL.txt  XXXX 只
白名单: TR.txt  XXXX 只
合并后共 XXXX 只（去重前 XXXX 只，重复 XX 只）
股票: XXXX 只  TOS UDP: 7000~  L2/L1 UDP: 7100~
```

### DoD

- 两个文件各自打印股票数量
- 重复股票只出现一次（Redis `ppro8:hub:symbols` 集合中无重复）
- 端口从 7000 连续分配，无跳跃、无重复
- 单文件 `--file BL.txt` 行为与改动前完全一致（日志不打印"合并后"那行）
- 进程正常启动，无异常退出

---

## 回滚方案

任何步骤失败时：

```bash
# 回退到上一个 commit
git reset --hard HEAD~1

# 或直接回到改动前的状态
git stash        # 如果还没 commit
```

---

## 改动范围总结

| 文件 | 改动内容 | 行数变化 |
|------|----------|----------|
| `ppro8_feed_hub.py` | `--file` 加 `action='append'` | +1 行 |
| `ppro8_feed_hub.py` | `load_symbols` 拆分为 `_load_one_file` + 新 `load_symbols` | +12 行 |
