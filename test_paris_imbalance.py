"""Standalone Paris IMBALANCE probe with automatic logs and data capture."""
import argparse
from datetime import datetime
import json
import logging
from pathlib import Path
import socket
import time
from urllib.parse import urlencode
from urllib.request import urlopen


def emit(*values, flush=False):
    logging.info(" ".join(str(value) for value in values))


def request(base, symbol, port, status):
    query = urlencode(dict(symbol=symbol, feedtype="IMBALANCE", output=port, status=status))
    url = base.rstrip("/") + "/SetOutput?" + query
    emit("HTTP:", url)
    with urlopen(url, timeout=10) as response:
        body = response.read().decode("utf-8", errors="replace")
        emit(f"HTTP {response.status}: {body[:2000]}")


def main():
    parser = argparse.ArgumentParser(description="Paris IMBALANCE UDP test with automatic logging")
    parser.add_argument("--extension", default="PA", help="Market suffix (default: PA / Paris)")
    parser.add_argument("--base-url", default="http://127.0.0.1:8080")
    parser.add_argument("--udp-port", type=int, default=17001)
    parser.add_argument("--duration", type=float, default=0, help="Seconds; default 0 runs until Ctrl+C")
    parser.add_argument("--output", type=Path, help="JSONL output file")
    args = parser.parse_args()
    extension = args.extension.strip().lstrip(".")
    if not extension or not extension.isascii() or not all(c.isalnum() or c in "_-" for c in extension):
        parser.error("Invalid extension; enter only the market suffix, not a full symbol.")
    if args.duration < 0 or not 1 <= args.udp_port <= 65535:
        parser.error("duration must be >= 0; UDP port must be 1..65535")
    symbol = "*." + extension
    run_id = f"paris_imbalance_{datetime.now():%Y%m%d_%H%M%S_%f}"
    output = args.output or Path(__file__).resolve().parent / "logs" / run_id / "data.jsonl"
    output.parent.mkdir(parents=True, exist_ok=True)
    runtime_log = output.with_suffix(".log")
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s",
                        handlers=[logging.FileHandler(runtime_log, mode="x", encoding="utf-8"),
                                  logging.StreamHandler()], force=True)
    emit(f"运行日志：{runtime_log.resolve()}")
    packets = lines = imbalance = 0
    attempted = False
    started = time.monotonic()
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock, output.open("x", encoding="utf-8") as log:
            # Bind before subscribing so the initial burst can be received.
            sock.bind(("0.0.0.0", args.udp_port))
            sock.settimeout(1)
            emit(f"Listening UDP {args.udp_port}; symbol={symbol}; output={output.resolve()}")
            try:
                attempted = True
                request(args.base_url, symbol, args.udp_port, "on")
                emit("请求已接受不代表已有数据；请在竞价期间对照 Imbalance Locator。Ctrl+C 停止。")
                started = last_report = time.monotonic()
                while args.duration == 0 or time.monotonic() - started < args.duration:
                    try:
                        data, sender = sock.recvfrom(65535)
                    except socket.timeout:
                        if time.monotonic() - last_report >= 15:
                            emit(f"等待中：UDP包={packets}，记录={lines}，IMBALANCE消息={imbalance}")
                            last_report = time.monotonic()
                        continue
                    packets += 1
                    for raw in data.decode("utf-8", errors="replace").splitlines():
                        if not raw.strip():
                            continue
                        fields = dict(item.strip().split("=", 1) for item in raw.split(",") if "=" in item)
                        lines += 1
                        if fields.get("Message", "").upper() == "IMBALANCE":
                            imbalance += 1
                        record = dict(received_at=datetime.now().astimezone().isoformat(), sender=sender,
                                      raw=raw, fields=fields)
                        log.write(json.dumps(record, ensure_ascii=False) + "\n")
                        emit(json.dumps(fields or {"raw": raw}, ensure_ascii=False))
                    log.flush()
            finally:
                if attempted:
                    try:
                        # Disable only this probe's output, without a global Deregister.
                        request(args.base_url, symbol, args.udp_port, "off")
                    except Exception as exc:
                        emit(f"关闭输出失败，请手动将上方请求的 status 改为 off：{exc}")
    except KeyboardInterrupt:
        emit("已停止。")
    except (OSError, ValueError) as exc:
        logging.exception("测试失败：%s", exc)
        return 1
    finally:
        emit(f"结果：UDP包={packets}，记录={lines}，Message=IMBALANCE数量={imbalance}")
        if lines == 0:
            emit("未收到数据不能单独证明不支持；请核对后缀、权限、竞价时段和界面数据。")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
