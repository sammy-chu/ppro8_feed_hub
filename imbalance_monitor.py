"""Independent PPro8 IMBALANCE receiver and local dashboard (standard library)."""
import argparse
from collections import deque
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import logging
from pathlib import Path
import socket
import sqlite3
import threading
import time
from urllib.parse import urlencode
from urllib.request import urlopen
from urllib.error import HTTPError
import xml.etree.ElementTree as ET

ROOT = Path(__file__).resolve().parent


class HistoryDatabase:
    """Append every received imbalance; never overwrite prior states."""
    def __init__(self, path):
        self.path = Path(path).resolve()
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.connection = sqlite3.connect(str(self.path), timeout=30)
        self.connection.execute("PRAGMA journal_mode=WAL")
        self.connection.execute("PRAGMA synchronous=FULL")
        self.connection.executescript('''
            CREATE TABLE IF NOT EXISTS imbalance_history (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                received_at TEXT NOT NULL,
                symbol TEXT NOT NULL,
                market_time TEXT,
                side TEXT,
                volume TEXT,
                auction_price TEXT,
                paired_volume TEXT,
                source TEXT,
                fields_json TEXT NOT NULL,
                raw TEXT NOT NULL,
                sender_json TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_imbalance_symbol_id
                ON imbalance_history(symbol, id);
            CREATE INDEX IF NOT EXISTS idx_imbalance_received
                ON imbalance_history(received_at);
        ''')
        self.connection.commit()

    def append(self, record):
        fields = record["fields"]
        with self.connection:
            self.connection.execute('''INSERT INTO imbalance_history
                (received_at,symbol,market_time,side,volume,auction_price,
                 paired_volume,source,fields_json,raw,sender_json)
                VALUES (?,?,?,?,?,?,?,?,?,?,?)''', (
                record["received_at"], fields.get("Symbol", ""), fields.get("MarketTime"),
                fields.get("Side"), fields.get("Volume"), fields.get("AuctionPrice"),
                fields.get("PairedVolume"), fields.get("Source"),
                json.dumps(fields, ensure_ascii=False), record["raw"], json.dumps(record["sender"])))

    def close(self):
        self.connection.close()


class Feed:
    def __init__(self, folder, database_path=None):
        self.folder = folder
        self.database_path = Path(database_path) if database_path else ROOT / "data" / "imbalance.sqlite3"
        self.database_saved = 0
        self.lock = threading.Lock()
        self.latest = {}
        self.recent = deque(maxlen=200)
        self.count = 0
        self.packets = 0
        self.last = None
        self.status = "等待订阅"
        self.error = ""

    def ingest(self, data, sender, output, database=None):
        now = datetime.now().astimezone().isoformat(timespec="milliseconds")
        with self.lock:
            self.packets += 1
        for raw in data.decode("utf-8", errors="replace").splitlines():
            fields = dict(part.strip().split("=", 1) for part in raw.split(",") if "=" in part)
            record = dict(received_at=now, raw=raw, fields=fields, sender=sender)
            output.write(json.dumps(record, ensure_ascii=False) + "\n")
            if fields.get("Message", "").upper() != "IMBALANCE":
                continue
            if database is not None:
                database.append(record)
            with self.lock:
                if database is not None:
                    self.database_saved += 1
                self.count += 1
                record["id"] = self.count
                self.last = now
                self.recent.appendleft(record)
                symbol = fields.get("Symbol", "").strip()
                if symbol:
                    self.latest[symbol] = record
        output.flush()

    def snapshot(self):
        with self.lock:
            return dict(status=self.status, error=self.error, count=self.count, packets=self.packets,
                        last=self.last, folder=str(self.folder), latest=list(self.latest.values()),
                        recent=list(self.recent), database_path=str(self.database_path.resolve()),
                        database_saved=self.database_saved)


def set_output(base, symbol, port, enabled):
    url = base.rstrip("/") + "/SetOutput?" + urlencode(dict(
        symbol=symbol, feedtype="IMBALANCE", output=port, status="on" if enabled else "off"))
    logging.info("HTTP %s", url)
    try:
        response = urlopen(url, timeout=10)
    except HTTPError as exc:
        body = exc.read().decode('utf-8', errors='replace')
        raise RuntimeError(f'HTTP {exc.code}: {body[:4000]}') from exc
    with response:
        body = response.read().decode("utf-8", errors="replace")
        logging.info("HTTP %s %s", response.status, body[:4000])
        if body.lstrip().startswith("<"):
            root = ET.fromstring(body)
            success = root.find(".//Success")
            if success is not None and (success.text or "").lower() != "true":
                raise RuntimeError(body[:2000])


def receiver(sock, stop, feed):
    database = None
    try:
        database = HistoryDatabase(feed.database_path)
        logging.info("数据库保存至 %s，表 imbalance_history（每条消息追加保存）", database.path)
        with (feed.folder / "data.jsonl").open("a", encoding="utf-8") as output:
            while not stop.is_set():
                try:
                    data, sender = sock.recvfrom(65535)
                except socket.timeout:
                    continue
                feed.ingest(data, sender, output, database)
    except Exception as exc:
        logging.exception("接收或保存失败")
        with feed.lock:
            feed.error = str(exc)
            feed.status = "接收已停止"
        stop.set()
    finally:
        if database is not None:
            database.close()


def enable_outputs(base, selectors, port):
    accepted, errors = [], []
    for selector in dict.fromkeys(s.strip() for s in selectors.split(',') if s.strip()):
        try:
            set_output(base, selector, port, True)
            accepted.append(selector)
        except Exception as exc:
            errors.append(f'{selector}: {exc}')
            logging.error('市场订阅失败：%s', errors[-1])
    return accepted, errors


def handler_for(feed):
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            path = self.path.split("?", 1)[0]
            if path == "/api/state":
                body = json.dumps(feed.snapshot(), ensure_ascii=False).encode("utf-8")
                content_type = "application/json; charset=utf-8"
            elif path == "/":
                body = (ROOT / "public" / "imbalance.html").read_bytes()
                content_type = "text/html; charset=utf-8"
            else:
                self.send_error(404)
                return
            self.send_response(200)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):
            pass
    return Handler


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base-url", default="http://127.0.0.1:8080")
    parser.add_argument("--symbols", default="*.NQ,*.NY,*.TO,*.PA,*.ST,*.MI,*.CO", help="Explicit market selectors; default *.NQ,*.NY,*.TO,*.PA,*.ST,*.MI,*.CO (not all markets)")
    parser.add_argument("--udp-port", type=int, default=17002)
    parser.add_argument("--web-port", type=int, default=8091)
    parser.add_argument("--listen-only", action="store_true", help="Receive without calling PPro8")
    parser.add_argument("--database", type=Path, default=ROOT / "data" / "imbalance.sqlite3",
                        help="SQLite history database; reused across runs")
    args = parser.parse_args()
    if not args.listen_only and any(s.strip() == '*.*' for s in args.symbols.split(',')):
        parser.error('PProApi 不支持 *.*；请使用明确市场，例如 --symbols "*.NQ,*.NY,*.TO"')
    folder = ROOT / "logs" / f"imbalance_monitor_{datetime.now():%Y%m%d_%H%M%S_%f}"
    folder.mkdir(parents=True)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s",
                        handlers=[logging.FileHandler(folder / "runtime.log", encoding="utf-8"), logging.StreamHandler()])
    feed = Feed(folder, args.database)
    stop = threading.Event()
    accepted = []
    server = None
    worker = None
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        sock.bind(("0.0.0.0", args.udp_port))
        sock.settimeout(1)
        server = ThreadingHTTPServer(("127.0.0.1", args.web_port), handler_for(feed))
        threading.Thread(target=server.serve_forever, daemon=True).start()
        worker = threading.Thread(target=receiver, args=(sock, stop, feed), daemon=True)
        worker.start()
        logging.info("页面 http://127.0.0.1:%s/  UDP %s  保存 %s", args.web_port, args.udp_port, folder)
        with feed.lock:
            feed.status = "接收中（等待数据）"
        if not args.listen_only:
            accepted, errors = enable_outputs(args.base_url, args.symbols, args.udp_port)
            with feed.lock:
                feed.status = ("部分市场请求成功，接收中" if errors else "订阅请求成功，接收中") if accepted else "订阅失败"
                feed.error = '; '.join(errors)
        while not stop.wait(1):
            pass
    except KeyboardInterrupt:
        logging.info("正在停止")
    except Exception:
        logging.exception("启动失败")
        return 1
    finally:
        for selector in accepted:
            try:
                set_output(args.base_url, selector, args.udp_port, False)
            except Exception:
                logging.exception("关闭本次输出失败")
        stop.set()
        if worker:
            worker.join(timeout=3)
        sock.close()
        if server:
            server.shutdown()
            server.server_close()
        logging.info("结束：%s 条 IMBALANCE", feed.count)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
