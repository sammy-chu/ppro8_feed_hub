"""
一键启动所有交易数据采集进程
=====================================
用法:
    python start_all.py           # 启动全部（后台运行，日志写入文件）
    python start_all.py --dry-run # 仅打印命令，不实际启动
    python start_all.py --stop    # 停止全部
    python start_all.py --status  # 查看所有进程状态
    python start_all.py --restart # 重启全部

按 Ctrl+C 退出状态监控界面，不会停止子进程。
"""

import sys
import time
import argparse
import os
import subprocess
import json
import socket

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(errors="replace")

# ──────────────────────────────────────────────────
# 进程配置表
# ──────────────────────────────────────────────────
# 每条记录: (name, cmd_list, description)
# name 用于状态显示与单独控制
# cmd_list 会原样传给 subprocess.Popen

PROCESSES = [
    (
        "channel_spread",
        [sys.executable, "channel_spread_service.py", "--file", "BL.txt", "--interval", "5"],
        "通道买卖差价检测与网页 (127.0.0.1:8765)"
    ),
    (
        "ohlc_writer",
        [sys.executable, "ohlc_writer_hub.py", "--file", "BL.txt", "--interval", "10"],
        "OHLC 快照写入 (每10秒)"
    ),
    (
        "active_detector",
        [
            sys.executable, "active_trading_detector.py",
            "--file", "BL.txt",
            "--window-secs", "60",
            "--min-count", "3",
            "--iceberg-window", "2",
            "--iceberg-count", "3",
        ],
        "主动交易/冰山单检测"
    ),
    (
        "intra_spread",
        [sys.executable, "intra_spread_trade_printer.py", "--file", "BL.txt", "--watch", "1"],
        "价差交易打印"
    ),
    (
        "l1_quote",
        [sys.executable, "l1_quote_writer.py", "--file", "BL.txt"],
        "L1 行情写入"
    ),
    (
        "l2_alert",
        [sys.executable, "l2_alert_writer_hub.py", "--file", "BL.txt", "--market", "BL"],
        "L2 大单预警写入"
    ),
    (
        "minute_bars",
        [sys.executable, "minute_bars_recorder.py", "--file", "BL.txt"],
        "分钟 K 线录制"
    ),
    (
        "minute_indicator",
        [sys.executable, "minute_indicator_calculator.py", "--file", "BL.txt"],
        "分钟指标计算"
    ),
    (
        "kline_pin_alert_bl",
        [sys.executable, "kline_pin_alert_bl.py", "--file", "BL.txt"],
        "BL K线长影线告警"
    ),
    (
        "spike_retrace_alert_bl",
        [sys.executable, "spike_retrace_alert_bl.py", "--file", "BL.txt"],
        "BL 急涨急跌回撤告警"
    ),
    (
        "rect_scanner",
        [sys.executable, "rect_scanner_live.py", "--backfill", "--scan-interval", "60"],
        "实时矩形扫描 (启动回填，每60秒检测)"
    ),
    (
        "last_price",
        [sys.executable, "ppro8_last_price_writer.py"],
        "最新价写入"
    ),
    (
        "slip_trade",
        [sys.executable, "slip_trade_printer.py", "--file", "BL.txt", "--watch", "1"],
        "滑点交易打印"
    ),
    (
        "tos_trades",
        [sys.executable, "tos_trades_writer.py", "--file", "BL.txt"],
        "TOS 成交写入"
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

PIDS_FILE = "pids.json"
CREATE_NO_WINDOW = 0x08000000
LOG_DIR = os.path.join("logs", "bl")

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
        print(f"{C.RED}保存 pids.json 失败: {e}{C.RESET}")

def is_running(pid):
    """使用 tasklist 检查指定 pid 是否存活"""
    try:
        # tasklist 返回值如果包含该 pid，则认为在运行
        output = subprocess.check_output(f'tasklist /FI "PID eq {pid}" /NH', shell=True).decode('gbk', errors='ignore')
        return str(pid) in output
    except Exception:
        return False

def start_all(dry_run: bool = False):
    print(f"\n{C.BOLD}{C.CYAN}{'─'*60}{C.RESET}")
    print(f"{C.BOLD}  一键启动 {len(PROCESSES)} 个进程 (后台模式){C.RESET}")
    print(f"{C.BOLD}{C.CYAN}{'─'*60}{C.RESET}\n")

    pids = load_pids()
    failed = []
    started = 0

    for name, cmd, desc in PROCESSES:
        # 检查脚本文件是否存在（跳过不存在的）
        script = cmd[2].replace('.', os.sep)+'.py' if cmd[1] == '-m' else cmd[1]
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

        if name == 'channel_spread':
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
                sock.settimeout(1)
                if sock.connect_ex(('127.0.0.1', 8765)) == 0:
                    print(f"  {C.YELLOW}⚠ 跳过 {name:<20} 端口 8765 已被占用；请确认现有服务{C.RESET}")
                    continue

        try:
            os.makedirs(LOG_DIR, exist_ok=True)
            log_path = os.path.join(LOG_DIR, f"{name}.log")
            env = os.environ.copy()
            env["PYTHONUNBUFFERED"] = "1"
            env["PYTHONIOENCODING"] = "utf-8"
            with open(log_path, "ab") as log:
                proc = subprocess.Popen(
                    cmd, stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT,
                    creationflags=CREATE_NO_WINDOW if os.name == "nt" else 0,
                    env=env,
                )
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
        print(f"  日志目录: {LOG_DIR}")
        print(f"{C.BOLD}{C.CYAN}{'─'*60}{C.RESET}\n")

    return failed


def stop_all():
    print(f"\n{C.YELLOW}正在停止所有进程...{C.RESET}")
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
    print(f"\n{C.GREY}按 Ctrl+C 退出监控（不会停止后台进程）{C.RESET}\n")
    try:
        while True:
            # 清屏
            os.system('cls' if os.name == 'nt' else 'clear')
            print(f"{C.BOLD}{C.CYAN}  交易进程监控 (后台)  {_ts()}{C.RESET}")
            print_status()
            time.sleep(10)
    except KeyboardInterrupt:
        print(f"\n{C.GREY}已退出监控（子进程仍在后台运行）{C.RESET}\n")

# ──────────────────────────────────────────────────
# 入口
# ──────────────────────────────────────────────────

def main():
    parser = argparse.ArgumentParser(
        description='一键启动/停止/监控所有交易采集进程 (后台版)',
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
示例:
  python start_all.py                  # 启动全部 + 进入监控
  python start_all.py --dry-run        # 预览命令，不实际执行
  python start_all.py --stop           # 停止全部
  python start_all.py --status         # 查看状态
  python start_all.py --restart        # 全部重启
""")
    parser.add_argument('--dry-run',  action='store_true', help='预览命令，不实际启动')
    parser.add_argument('--stop',     action='store_true', help='停止所有进程')
    parser.add_argument('--status',   action='store_true', help='打印状态后退出')
    parser.add_argument('--restart',  action='store_true', help='重启所有进程')
    parser.add_argument('--monitor',  action='store_true', help='仅进入监控界面（不启动进程）')
    parser.add_argument('--no-monitor', action='store_true', help='启动后不进入监控循环，直接退出')
    parser.add_argument('--rzai-file', default='BL.txt', help='RZAI 白名单')
    parser.add_argument('--no-rzai', action='store_true', help='不启动 RZAI 检测器')
    parser.add_argument('--microstructure-file', default='BL.txt', help='Microstructure 白名单')
    parser.add_argument('--no-microstructure', action='store_true', help='不启动成交簇检测器')
    args = parser.parse_args()

    if not args.no_rzai:
        PROCESSES.append(('rzai_scanner', [sys.executable, '-m', 'rzai_scanner.live',
                          '--file', args.rzai_file, '--db'], 'RZAI 四阶段检测'))
    if not args.no_microstructure:
        for profile in ('absorption', 'split'):
            PROCESSES.append(('microstructure_'+profile,
                [sys.executable, '-m', 'microstructure.engine', '--file', args.microstructure_file,
                 '--profile', profile, '--db'], '同价同量成交簇 '+profile))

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
        print(f"{C.GREY}已启动全部进程（后台模式，子进程在后台运行）{C.RESET}\n")
        return

    monitor_loop()


if __name__ == '__main__':
    main()
