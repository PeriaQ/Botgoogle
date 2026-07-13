#!/usr/bin/env python3
"""market_dashboard.py — Real-time dashboard port 8081"""
import json, os, re, time, logging
from pathlib import Path
from http.server import BaseHTTPRequestHandler, HTTPServer
from urllib.parse import urlparse, parse_qs

PORT           = 8081
BOT_DIR        = os.path.dirname(os.path.abspath(__file__))
BOT_LOG        = os.path.join(BOT_DIR, "bot.log")
SCANNER_LOG    = os.path.join(BOT_DIR, "market_scanner.log")
PNL_STATE      = os.path.join(BOT_DIR, "testnet_pnl_state.json")
PNL_PROD       = os.path.join(BOT_DIR, "pnl_state.json")
POSITIONS      = os.path.join(BOT_DIR, "testnet_positions_state.json")
POSITIONS_PROD = os.path.join(BOT_DIR, "positions_state.json")
DASHBOARD_LOG  = os.path.join(BOT_DIR, "market_dashboard.log")

import subprocess
def read_tail(fp, n=200):
    try:
        if not os.path.exists(fp): return []
        out = subprocess.check_output(['tail', '-n', str(n), fp], stderr=subprocess.DEVNULL)
        lines = out.decode('utf-8', errors='replace').splitlines()
        return lines
    except: return []

def is_alive(pid_file, log_file=None, max_age=120):
    try:
        pid = int((Path(BOT_DIR)/pid_file).read_text().strip())
        if Path(f"/proc/{pid}").exists(): return True
    except: pass
    if log_file:
        try:
            return (time.time() - (Path(BOT_DIR)/log_file).stat().st_mtime) < max_age
        except: pass
    return False

def load_json(p):
    try: return json.load(open(p,"r",encoding="utf-8"))
    except: return {}

def load_pos(prod=False):
    d = load_json(POSITIONS_PROD if prod else POSITIONS)
    if isinstance(d, list): return d
    if isinstance(d, dict):
        if "positions" in d: return d["positions"]
        return [{"symbol":k,**v} for k,v in d.items()]
    return []

def load_pnl(prod=False):
    return load_json(PNL_PROD if prod else PNL_STATE)

def parse_spreads():
    # Ищем spreads из bot.log где логируются сигналы
    lines = read_tail(BOT_LOG, 600)
    out, seen = [], set()
    for line in reversed(lines):
        # Ищем паттерн: "🔥 СИГНАЛ LONG/SHORT SYMBOL | спред=X.XX%"
        m = re.search(r'🔥\s+СИГНАЛ\s+(LONG|SHORT)\s+(\w+)\s*\|\s*спред=([-\d.]+)%.*?\|\s*([\w/]+)\s*\|', line)
        if m:
            sym = m.group(2)
            if sym in seen: continue
            seen.add(sym)
            pct = float(m.group(3))/100
            direction = m.group(1)
            chain_dex = m.group(4)
            out.append({"symbol":sym,"spread_pct":pct,
                "direction":direction,"chain":chain_dex})
        if len(out)>=40: break
    return out

HTML = open(os.path.join(BOT_DIR,"market_dashboard.html"),"r",encoding="utf-8").read() if os.path.exists(os.path.join(BOT_DIR,"market_dashboard.html")) else "<h1>Dashboard loading...</h1>"

class Handler(BaseHTTPRequestHandler):
    def log_message(self,*a): pass
    def do_GET(self):
        pth = urlparse(self.path)
        qs  = parse_qs(pth.query)
        path = pth.path
        if path in ("/","/index.html"):
            html_path = os.path.join(BOT_DIR,"market_dashboard.html")
            body = open(html_path,"rb").read() if os.path.exists(html_path) else b"<h1>Loading...</h1>"
            self._send(200,"text/html;charset=utf-8",body)
        elif path == "/api/data":
            ltype = qs.get("log",["bot"])[0]
            prod  = qs.get("pos_source",["testnet"])[0]=="prod"
            lmap  = {"bot":BOT_LOG,"scanner":SCANNER_LOG,"dashboard":DASHBOARD_LOG}
            n     = 150 if ltype=="scanner" else 200
            lines = read_tail(lmap.get(ltype,BOT_LOG),n)
            # Парсим статистику из логов бота
            total_pnl_str = None
            win_rate_str = None
            for l in reversed(read_tail(BOT_LOG, 800)):
                # ИТОГО: $0.123 | WR=100%
                if total_pnl_str is None:
                    m2 = re.search(r'ИТОГО:\s*\$([-\d.]+)\s*\|\s*WR=(\d+)%', l)
                    if m2:
                        total_pnl_str = float(m2.group(1))
                        win_rate_str = int(m2.group(2))
                        break
            
            # Парсим кол-во сканируемых пар из лога сканера
            sp_cnt = None
            for l in reversed(read_tail(SCANNER_LOG, 200)):
                m = re.search(r'\((\d+) пар в наблюдении\)', l)
                if m:
                    sp_cnt = int(m.group(1))
                    break
            
            pnl_data = load_pnl(prod)
            pnl_data["total_pnl"] = total_pnl_str if total_pnl_str is not None else 0.0
            pnl_data["win_rate"] = win_rate_str if win_rate_str is not None else 0
                
            body = json.dumps({"log_lines":lines,"positions":load_pos(prod),"pnl":pnl_data,
                "spreads":parse_spreads(),"scanner_alive":is_alive(".dex_bot.lock","bot.log",60),
                "amr_alive":is_alive(".dex_bot.lock","bot.log",120),"scanner_pairs":sp_cnt},
                ensure_ascii=False).encode()
            self._send(200,"application/json",body)
        elif path=="/api/ping":
            self._send(200,"application/json",b'{"ok":true}')
        else:
            self._send(404,"text/plain",b"Not found")
    def _send(self,code,ct,body):
        self.send_response(code)
        self.send_header("Content-Type",ct)
        self.send_header("Content-Length",str(len(body)))
        self.send_header("Access-Control-Allow-Origin","*")
        self.end_headers()
        self.wfile.write(body)

def main():
    logging.basicConfig(filename=DASHBOARD_LOG,level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(message)s")
    logging.info(f"Dashboard starting on :{PORT}")
    print(f"Market Scanner Dashboard -> http://0.0.0.0:{PORT}")
    srv = HTTPServer(("0.0.0.0",PORT),Handler)
    try: srv.serve_forever()
    except KeyboardInterrupt: print("Stopped.")
    finally: srv.server_close()

if __name__=="__main__": main()
