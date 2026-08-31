"""
一键启动所有 TR 市场交易数据采集进程
=====================================
用法:
    python start_tr.py           # 启动全部 (每个进程打开独立窗口)
    python start_tr.py --dry-run # 仅打印命令，不实际启动
    python start_tr.py --stop    # 停止全部
    python start_tr.py --status  # 查看所有进程状态
    python start_tr.py --restart # 重启全部

按 Ctrl+C 退出状态监控界面，不会停止子进程。
"""

import sys
import time
import argparse
import os
import subprocess
import json

# ──────────────────────────────────────────────────
# 进程配置表 (TR 市场)
# ──────────────────────────────────────────────────
PROCESSES = [
    (
        "ohlc_writer",
        [sys.executable, "ohlc_writer_hub.py", "--file", "TR.txt", "--interval", "10"],
        "OHLC 快照写入 (每10秒)"
    ),
    (
        "l2_alert",
        [sys.executable, "l2_alert_writer_hub.py", "--file", "TR.txt", "--market", "TR"],
        "L2 大单预警写入"
    ),
    (
        "last_price",
        [sys.executable, "ppro8_last_price_writer.py", "--file", "TR.txt"],
        "最新价写入"
    ),
    (
        "tos_trades",
        [sys.executable, "tos_trades_writer.py", "--file", "TR.txt", "--table", "market_data.tos_trades_tr"],
        "TOS 成交写入 (TR 专用表)"
    ),
    (
        "l1_quote",
        [sys.executable, "l1_quote_writer.py", "--file", "TR.txt", "--table", "market_data.l1_quote_tr"],
        "L1 行情写入 (TR 专用表)"
    ),
    (
        "l2_orderbook",
        [
            sys.executable, "l2_orderbook_writer.py", "--file", "TR.txt",
            "--table-raw", "market_data.l2_raw_quotes_tr",
            "--table-book", "market_data.l2_order_book_tr",
            "--market-open-hour", "14",
        ],
        "L2 盘口写入 (TR 专用表)"
    ),
    (
        "bid_thick_monitor",
        [sys.executable, "bid_thick_monitor.py", "--file", "TR.txt"],
        "厚盘监控"
    ),
    (
        "tr_alert_engine",
        [sys.executable, "tr_alert_engine.py", "--file", "TR.txt"],
        "TR 预警引擎"
    ),
    (
        "volume_surge",
        [sys.executable, "volume_surge_alerter.py", "--file", "TR.txt"],
        "量增预警"
    ),
    (
        "l2_deep_alert",
        [sys.executable, "l2_deep_alert_tr.py", "--file", "TR.txt"],
        "L2 深度预警"
    ),
    (
        "kline_pin_alert",
        [sys.executable, "kline_pin_alert_tr.py", "--file", "TR.txt"],
        "K 线长影线形态检测"
    ),
    (
        "vol_down_alert",
        [sys.executable, "vol_down_alert_tr.py", "--file", "TR.txt"],
        "缩量下跌预警"
    ),
    (
        "spike_retrace_alert",
        [sys.executable, "spike_retrace_alert_tr.py", "--file", "TR.txt", "--interval", "1"],
        "急涨急跌回撤实时预警"
    ),
    (
        "tail_rally_alert",
        [sys.executable, "tail_rally_alert_tr.py", "--file", "TR.txt", "--interval", "1"],
        "尾盘拉升实时检测 (收线前触发)"
    ),
    (
        "tail_bar_writer",
        [sys.executable, "tail_bar_writer_tr.py", "--file", "TR.txt", "--interval", "1"],
        "尾盘 K 线全量落库 (供前端筛选)"
    ),
]

# ──────────────────────────────────────────────────
# 颜色
# ──────────────────────────────────────────────────
class C:
    RESET  = '\033[0m'
    BOLD   = '\033[1m'
    RED    = '\033[91m'
    GREEN  = '\033[92m'
    YELLOW = '\033[93m'
    CYAN   = '\033[96m'
    GREY   = '\033[90m'
    WHITE  = '\033[97m'

def _ts():
    import datetime
    return datetime.datetime.now().strftime('%H:%M:%S')

# ──────────────────────────────────────────────────
# 核心操作
# ──────────────────────────────────────────────────

PIDS_FILE = "pids_tr.json"
CREATE_NEW_CONSOLE = 0x00000010

def load_pids():
    if os.path.exists(PIDS_FILE):
        try:
            with open(PIDS_FILE, 'r') as f:
                return json.load(f)
        except Exception:
            return {}
    return {}

def save_pids(pids):
    try:
        with open(PIDS_FILE, 'w') as f:
            json.dump(pids, f)
    except Exception as e:
        print(f"{C.RED}保存 {PIDS_FILE} 失败: {e}{C.RESET}")

def is_running(pid):
    """使用 tasklist 检查指定 pid 是否存活"""
    try:
        output = subprocess.check_output(f'tasklist /FI "PID eq {pid}" /NH', shell=True).decode('gbk', errors='ignore')
        return str(pid) in output
    except Exception:
        return False

def start_all(dry_run: bool = False):
    print(f"\n{C.BOLD}{C.CYAN}{'─'*60}{C.RESET}")
    print(f"{C.BOLD}  一键启动 {len(PROCESSES)} 个 TR 市场进程 (独立窗口模式){C.RESET}")
    print(f"{C.BOLD}{C.CYAN}{'─'*60}{C.RESET}\n")

    pids = load_pids()
    failed = []
    started = 0

    for name, cmd, desc in PROCESSES:
        # 检查脚本文件是否存在（跳过不存在的）
        script = cmd[1]  # cmd[0] 是 python，cmd[1] 是脚本名
        if not os.path.exists(script):
            print(f"  {C.YELLOW}⚠ 跳过 {name:<20} 脚本不存在: {script}{C.RESET}")
            continue

        if dry_run:
            print(f"  {C.GREY}[DRY-RUN]{C.RESET} {' '.join(cmd)}")
            continue

        # 检查是否已经在运行
        if str(name) in pids and is_running(pids[str(name)]):
            print(f"  {C.YELLOW}⚠ 跳过 {name:<20} 已经在运行 (PID={pids[str(name)]}){C.RESET}")
            continue

        try:
            # 拼接命令供 cmd /k 使用
            cmd_str = subprocess.list2cmdline(cmd)
            # cmd /k title name && python script.py ...
            win_cmd = ["cmd", "/k", f"title {name} && {cmd_str}"]

            proc = subprocess.Popen(win_cmd, creationflags=CREATE_NEW_CONSOLE)
            pids[name] = proc.pid
            started += 1
            print(f"  {C.GREEN}✓ 启动{C.RESET} {name:<20} pid={proc.pid}  {C.GREY}{desc}{C.RESET}")
            time.sleep(0.15)  # 错峰启动，避免瞬时并发过高
        except Exception as e:
            print(f"  {C.RED}✗ 失败{C.RESET} {name:<20} {e}")
            failed.append(name)

    if not dry_run:
        save_pids(pids)
        print(f"\n{C.BOLD}{C.CYAN}{'─'*60}{C.RESET}")
        print(f"  启动完毕  新启动: {C.GREEN}{started}{C.RESET}"
              + (f"  失败: {C.RED}{len(failed)}{C.RESET}" if failed else ""))
        print(f"{C.BOLD}{C.CYAN}{'─'*60}{C.RESET}\n")

    return failed


def stop_all():
    print(f"\n{C.YELLOW}正在停止所有 TR 进程...{C.RESET}")
    pids = load_pids()
    for name, _, _ in PROCESSES:
        if name in pids:
            pid = pids[name]
            if is_running(pid):
                try:
                    # 使用 taskkill 强制结束进程树
                    subprocess.run(
                        f"taskkill /PID {pid} /T /F",
                        shell=True,
                        stdout=subprocess.DEVNULL,
                        stderr=subprocess.DEVNULL
                    )
                    print(f"  {C.YELLOW}○ 已停止{C.RESET} {name} (PID={pid})")
                except Exception as e:
                    print(f"  {C.RED}停止失败{C.RESET} {name}: {e}")
            else:
                print(f"  {C.GREY}○ 已停止{C.RESET} {name} (进程不存在)")
            del pids[name]
    save_pids(pids)
    print(f"{C.GREEN}全部停止完毕{C.RESET}\n")


def print_status():
    print(f"\n{C.BOLD}{'进程名':<22} {'状态':<10} {'PID':<8} 描述{C.RESET}")
    print(f"{'─'*60}")
    pids = load_pids()
    for name, _, desc in PROCESSES:
        if name in pids:
            pid = pids[name]
            if is_running(pid):
                status_str = f"{C.GREEN}运行中{C.RESET}"
                pid_str = str(pid)
            else:
                status_str = f"{C.RED}已退出{C.RESET}"
                pid_str = str(pid)
        else:
            status_str = f"{C.GREY}未启动{C.RESET}"
            pid_str = '-'
        print(f"  {name:<20} {status_str:<18} {pid_str:<8} {C.GREY}{desc}{C.RESET}")
    print()


def monitor_loop():
    """持续监控，每 10 秒刷新状态，Ctrl+C 退出（不会停进程）"""
    print(f"\n{C.GREY}按 Ctrl+C 退出监控（不会停止独立窗口的进程）{C.RESET}\n")
    try:
        while True:
            os.system('cls' if os.name == 'nt' else 'clear')
            print(f"{C.BOLD}{C.CYAN}  TR 市场进程监控 (独立窗口)  {_ts()}{C.RESET}")
            print_status()
            time.sleep(10)
    except KeyboardInterrupt:
        print(f"\n{C.GREY}已退出监控（子进程仍在独立窗口中运行）{C.RESET}\n")

# ──────────────────────────────────────────────────
# 入口
# ──────────────────────────────────────────────────

def main():
    parser = argparse.ArgumentParser(
        description='一键启动/停止/监控所有 TR 市场采集进程 (独立窗口版)',
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
示例:
  python start_tr.py                  # 启动全部 + 进入监控
  python start_tr.py --dry-run        # 预览命令，不实际执行
  python start_tr.py --stop           # 停止全部
  python start_tr.py --status         # 查看状态
  python start_tr.py --restart        # 全部重启
""")
    parser.add_argument('--dry-run',  action='store_true', help='预览命令，不实际启动')
    parser.add_argument('--stop',     action='store_true', help='停止所有进程')
    parser.add_argument('--status',   action='store_true', help='打印状态后退出')
    parser.add_argument('--restart',  action='store_true', help='重启所有进程')
    parser.add_argument('--monitor',  action='store_true', help='仅进入监控界面（不启动进程）')
    parser.add_argument('--no-monitor', action='store_true', help='启动后不进入监控循环，直接退出')
    args = parser.parse_args()

    if args.stop:
        stop_all()
        return

    if args.status:
        print_status()
        return

    if args.monitor:
        monitor_loop()
        return

    if args.dry_run:
        start_all(dry_run=True)
        return

    if args.restart:
        stop_all()
        time.sleep(1)
        start_all()
        if not args.no_monitor:
            monitor_loop()
        return

    # ── 默认行为：启动全部 + 进入监控 ──
    start_all(dry_run=False)

    if args.no_monitor:
        print(f"{C.GREY}已启动全部 TR 进程（独立窗口模式，子进程在后台运行）{C.RESET}\n")
        return

    monitor_loop()


if __name__ == '__main__':
    main()
