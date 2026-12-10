#!/usr/bin/env python3
"""
Canli Hibrit Demo Motoru Web Sunucusu (http://localhost:8765)
Sifir harici kutuphane gerektirir (saf Python).
Arka planda her 30 saniyede bir canli mainnet L2 emir defterlerini ve fonlamalari gunceller.
"""

import csv
import json
import os
import sys
import threading
import time
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, BASE_DIR)

from demo_engine import HybridDemoEngine, TRADES_CSV

HOST = os.environ.get("HOST", "0.0.0.0")
PORT = int(os.environ.get("PORT", os.environ.get("DEMO_PORT", "8765")))
INDEX_HTML = os.path.join(BASE_DIR, "index.html")

engine_lock = threading.Lock()
engine = HybridDemoEngine(initial_capital=10000.0, reset=False, allow_mexc=True)
state_meta = {"busy": False, "last_sync_utc": datetime.now(timezone.utc).strftime("%H:%M:%S UTC")}


def read_recent_trades(limit=25):
    if not os.path.exists(TRADES_CSV):
        return []
    rows = []
    try:
        with open(TRADES_CSV, "r", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            for r in reader:
                rows.append(r)
    except Exception:
        return []
    rows.reverse()
    return rows[:limit]


def get_payload():
    return {
        "state": engine.state,
        "trades": read_recent_trades(25),
        "busy": state_meta["busy"],
        "last_sync_utc": state_meta["last_sync_utc"],
    }


def do_tick():
    if not engine_lock.acquire(blocking=False):
        return
    try:
        state_meta["busy"] = True
        engine.step()
        state_meta["last_sync_utc"] = datetime.now(timezone.utc).strftime("%H:%M:%S UTC")
    except Exception as e:
        print(f"[TICK ERR] {e}", flush=True)
    finally:
        state_meta["busy"] = False
        engine_lock.release()


def background_loop():
    # Immediate first live sync after server starts, then every 35s
    time.sleep(1.5)
    while True:
        do_tick()
        time.sleep(35)


class Handler(BaseHTTPRequestHandler):
    def log_message(self, format, *args):
        pass  # Keep console clean

    def _send_json(self, obj, code=200):
        body = json.dumps(obj).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if self.path in ("/", "/index.html"):
            with open(INDEX_HTML, "rb") as f:
                body = f.read()
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        elif self.path.startswith("/api/state"):
            self._send_json(get_payload())
        elif self.path == "/health":
            self._send_json({"ok": True, "tick": engine.state.get("tick_count", 0)})
        else:
            self.send_response(404)
            self.end_headers()

    def do_POST(self):
        global engine
        if self.path == "/api/tick":
            with engine_lock:
                state_meta["busy"] = True
                try:
                    engine.step()
                    state_meta["last_sync_utc"] = datetime.now(timezone.utc).strftime("%H:%M:%S UTC")
                finally:
                    state_meta["busy"] = False
            self._send_json(get_payload())
        elif self.path == "/api/reset":
            with engine_lock:
                state_meta["busy"] = True
                try:
                    engine = HybridDemoEngine(initial_capital=10000.0, reset=True, allow_mexc=True)
                    engine.step()
                    state_meta["last_sync_utc"] = datetime.now(timezone.utc).strftime("%H:%M:%S UTC")
                finally:
                    state_meta["busy"] = False
            self._send_json(get_payload())
        elif self.path == "/api/close":
            length = int(self.headers.get("Content-Length", "0"))
            raw = self.rfile.read(length).decode("utf-8") if length > 0 else "{}"
            req = json.loads(raw)
            eng_name = req.get("engine")
            key = req.get("key")
            with engine_lock:
                if eng_name == "e1" and key in engine.state["engine1_positions"]:
                    engine._close_e1(key, "MANUAL_CLOSE")
                    engine.save()
                elif eng_name == "e2" and key in engine.state["engine2_positions"]:
                    engine._close_e2(key, "MANUAL_CLOSE")
                    engine.save()
            self._send_json(get_payload())
        else:
            self.send_response(404)
            self.end_headers()


if __name__ == "__main__":
    t = threading.Thread(target=background_loop, daemon=True)
    t.start()
    srv = ThreadingHTTPServer((HOST, PORT), Handler)
    print(f"Canli Hibrit Demo Web Paneli hazir: http://{HOST}:{PORT}", flush=True)
    srv.serve_forever()
