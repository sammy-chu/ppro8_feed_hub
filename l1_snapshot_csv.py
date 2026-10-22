"""
PPro8 L1 快照导出工具 (CSV)
=============================

独立拉取 PPro8 的 GetLv1 快照并保存为 CSV，不依赖 Redis、不依赖
ppro8_feed_hub.py、不发送 Register/SetOutput/Deregister 订阅命令。

数据流:
    GET http://{host}:{port}/GetLv1?symbol={sym}
        ↓ 解析 XML <Level1Data> 节点的全部属性(OpenPrice/HighPrice/...)
        ↓ 并发拉取白名单全部股票
    CSV 文件 (symbol + 快照属性 + fetch_time)

用法:
    python l1_snapshot_csv.py --file BL.txt
    python l1_snapshot_csv.py --file BL.txt --output snap.csv --workers 50
    python l1_snapshot_csv.py --file BL.txt --host 127.0.0.1 --port 8080

依赖:
    优先使用 requests，未安装时自动回退到标准库 urllib。
"""

import os
import sys
import time
import argparse
import datetime
import csv
from concurrent.futures import ThreadPoolExecutor
from urllib.parse import quote
import xml.etree.ElementTree as ET

try:
    import requests
    def _http_get(url, timeout):
        try:
            r = requests.get(url, timeout=timeout)
            return r.text if r.status_code == 200 else None
        except Exception:
            return None
except ImportError:
    import urllib.request
    def _http_get(url, timeout):
        try:
            with urllib.request.urlopen(url, timeout=timeout) as r:
                return r.read().decode('utf-8', errors='replace')
        except Exception:
            return None

# ══════════════════════════════════════════════════════════════════
# 1. 参数
# ══════════════════════════════════════════════════════════════════

parser = argparse.ArgumentParser(description='PPro8 L1 快照导出工具 (CSV)')
parser.add_argument('--file',    type=str, required=True, help='股票白名单 txt 文件')
parser.add_argument('--host',    type=str, default='127.0.0.1', help='PPro8 host')
parser.add_argument('--port',    type=int, default=8080, help='PPro8 HTTP port')
parser.add_argument('--workers', type=int, default=20, help='并发拉取线程数')
parser.add_argument('--timeout', type=float, default=3.0, help='单只股票 HTTP 超时秒')
parser.add_argument('--output',  type=str, default='',
                    help='输出 CSV 路径；默认 l1_snapshot_YYYYmmdd_HHMMSS.csv')
args = parser.parse_args()

BASE_URL = f"http://{args.host}:{args.port}"

# ══════════════════════════════════════════════════════════════════
# 2. 白名单加载
# ══════════════════════════════════════════════════════════════════

def load_symbols() -> list:
    if not os.path.exists(args.file):
        print(f"白名单文件不存在: {args.file}")
        sys.exit(1)
    for enc in ('utf-8-sig', 'utf-8', 'gbk'):
        try:
            with open(args.file, 'r', encoding=enc) as f:
                syms = [
                    line.strip().split(',')[0].strip().upper()
                    for line in f
                    if line.strip() and not line.startswith('#')
                ]
            print(f"白名单: {args.file}  {len(syms)} 只")
            return list(dict.fromkeys(syms))  # 保序去重
        except UnicodeDecodeError:
            continue
    print(f"无法识别白名单文件编码: {args.file}")
    sys.exit(1)

# ══════════════════════════════════════════════════════════════════
# 3. 拉取单只股票 L1 快照
# ══════════════════════════════════════════════════════════════════

def fetch_l1_snapshot(sym: str):
    """拉取并解析单只股票的 GetLv1 快照。
    返回 (sym, attrs: dict, fetch_time: str)；失败返回 None。
    attrs 保留 <Level1Data> 节点的全部属性原样字符串值。
    """
    url = f"{BASE_URL}/GetLv1?symbol={quote(sym, safe='')}"
    text = _http_get(url, args.timeout)
    if not text:
        return None
    try:
        root = ET.fromstring(text.strip())
    except ET.ParseError:
        return None
    node = root if root.tag == 'Level1Data' else root.find('.//Level1Data')
    if node is None:
        return None
    fetch_time = datetime.datetime.now().strftime('%Y-%m-%d %H:%M:%S')
    return sym, dict(node.attrib), fetch_time

# ══════════════════════════════════════════════════════════════════
# 4. 主流程
# ══════════════════════════════════════════════════════════════════

def main():
    symbols = load_symbols()
    if not symbols:
        print("白名单为空")
        sys.exit(1)

    # 校验 PPro8 连接
    if _http_get(f"{BASE_URL}/", 3.0) is None:
        print(f"无法连接 PPro8 ({BASE_URL})，请确认 PPro8 已启动")
        sys.exit(1)
    print(f"PPro8 连接成功: {BASE_URL}")

    # 并发拉取全部快照
    t0 = time.monotonic()
    results = []
    with ThreadPoolExecutor(max_workers=args.workers) as ex:
        for res in ex.map(fetch_l1_snapshot, symbols):
            if res is not None:
                results.append(res)
    elapsed = time.monotonic() - t0

    if not results:
        print("未拉取到任何快照，请检查 PPro8 是否已注册这些股票")
        sys.exit(1)

    # 收集所有出现过的属性名(保序)，保证不同股票字段有差异时 CSV 列仍对齐
    attr_order = {}
    for _, attrs, _ in results:
        for k in attrs:
            if k not in attr_order:
                attr_order[k] = None

    # 按成交量降序排列；Volume 缺失或非数字时按 0 处理(排到末尾)
    def _volume(row):
        v = row[1].get('Volume')
        try:
            return float(v)
        except (TypeError, ValueError):
            return 0.0
    results.sort(key=_volume, reverse=True)

    fieldnames = ['symbol', *attr_order.keys(), 'fetch_time']
    output = args.output or f"l1_snapshot_{datetime.datetime.now().strftime('%Y%m%d_%H%M%S')}.csv"

    with open(output, 'w', newline='', encoding='utf-8-sig') as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames, restval='', extrasaction='ignore')
        writer.writeheader()
        for sym, attrs, fetch_time in results:
            writer.writerow({'symbol': sym, **attrs, 'fetch_time': fetch_time})

    failed = len(symbols) - len(results)
    nonzero_volume = sum(1 for r in results if _volume(r) > 0)
    print(f"导出完成: {output}")
    print(f"  成功 {len(results)}/{len(symbols)} 只，失败 {failed} 只，耗时 {elapsed:.1f}s")
    print(f"  成交量不为0: {nonzero_volume} 只")
    print(f"  字段({len(attr_order)}): {', '.join(attr_order.keys())}")

if __name__ == '__main__':
    main()
