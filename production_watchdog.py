#!/usr/bin/env python3
"""Continuous watchdog for the AMR bot.

Runs production_health.py periodically. On CRIT it sends one Telegram alert per
cooldown window. It is read-only: it never opens, closes, or restarts trades.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import time
import urllib.parse
import urllib.request
import atexit
from pathlib import Path


ROOT = Path(__file__).resolve().parent
HEALTH = ROOT / "production_health.py"
STATE = ROOT / "production_watchdog_state.json"
PID_FILE = ROOT / "production_watchdog.pid"
LOCK_FILE = ROOT / ".production_watchdog.lock"
JSONL_LOG = ROOT / "production_watchdog.jsonl"


def load_env() -> dict[str, str]:
    env = dict(os.environ)
    path = ROOT / ".env"
    if path.exists():
        for raw in path.read_text(encoding="utf-8", errors="replace").splitlines():
            line = raw.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, value = line.split("=", 1)
            env[key.strip()] = value.strip().strip('"').strip("'")
    return env


def send_telegram(env: dict[str, str], text: str) -> None:
    token = env.get("TELEGRAM_TOKEN", "")
    chat_id = env.get("TELEGRAM_CHAT_ID", "")
    if not token or not chat_id:
        return
    data = urllib.parse.urlencode({"chat_id": chat_id, "text": text}).encode()
    req = urllib.request.Request(f"https://api.telegram.org/bot{token}/sendMessage", data=data)
    with urllib.request.urlopen(req, timeout=10) as resp:
        resp.read()


def read_state() -> dict:
    try:
        return json.loads(STATE.read_text(encoding="utf-8"))
    except Exception:
        return {}


def write_state(state: dict) -> None:
    tmp = STATE.with_suffix(".tmp")
    tmp.write_text(json.dumps(state, indent=2), encoding="utf-8")
    tmp.replace(STATE)


def acquire_single_instance():
    try:
        import fcntl  # type: ignore
    except Exception:
        PID_FILE.write_text(f"{os.getpid()}\n", encoding="utf-8")
        return None

    fh = LOCK_FILE.open("w", encoding="utf-8")
    try:
        fcntl.flock(fh, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        print("production_watchdog already running", file=sys.stderr)
        fh.close()
        raise SystemExit(3)

    fh.write(str(os.getpid()))
    fh.flush()
    PID_FILE.write_text(f"{os.getpid()}\n", encoding="utf-8")

    def cleanup() -> None:
        try:
            if PID_FILE.read_text(encoding="utf-8").strip() == str(os.getpid()):
                PID_FILE.unlink()
        except Exception:
            pass
        try:
            fcntl.flock(fh, fcntl.LOCK_UN)
            fh.close()
        except Exception:
            pass

    atexit.register(cleanup)
    return fh


def rotate_log(path: Path, max_bytes: int, backups: int) -> None:
    try:
        if max_bytes <= 0 or backups <= 0 or not path.exists() or path.stat().st_size < max_bytes:
            return
        oldest = path.with_suffix(path.suffix + f".{backups}")
        if oldest.exists():
            oldest.unlink()
        for idx in range(backups - 1, 0, -1):
            src = path.with_suffix(path.suffix + f".{idx}")
            if src.exists():
                src.rename(path.with_suffix(path.suffix + f".{idx + 1}"))
        path.rename(path.with_suffix(path.suffix + ".1"))
    except Exception:
        pass


def run_health() -> tuple[int, dict]:
    try:
        proc = subprocess.run(
            [sys.executable, str(HEALTH)],
            cwd=str(ROOT),
            text=True,
            capture_output=True,
            timeout=90,
        )
    except subprocess.TimeoutExpired as exc:
        return 2, {
            "status": "CRIT",
            "critical": [f"production_health timeout after {exc.timeout}s"],
            "warnings": [],
        }
    except Exception as exc:
        return 2, {
            "status": "CRIT",
            "critical": [f"production_health failed: {type(exc).__name__}: {exc}"],
            "warnings": [],
        }

    try:
        payload = json.loads(proc.stdout)
    except Exception:
        payload = {"status": "UNKNOWN", "stdout": proc.stdout[-2000:], "stderr": proc.stderr[-2000:]}
    return proc.returncode, payload


def main() -> int:
    acquire_single_instance()
    env = load_env()
    interval = float(env.get("PROD_WATCHDOG_INTERVAL_SEC", "60"))
    alert_cooldown = float(env.get("PROD_WATCHDOG_ALERT_COOLDOWN_SEC", "900"))
    max_log_bytes = int(float(env.get("PROD_WATCHDOG_JSONL_MAX_BYTES", "5242880")))
    log_backups = int(float(env.get("PROD_WATCHDOG_JSONL_BACKUPS", "3")))
    once = "--once" in sys.argv

    while True:
        started = time.time()
        exit_code, payload = run_health()
        status = payload.get("status", "UNKNOWN")

        line = {
            "ts": time.time(),
            "status": status,
            "exit_code": exit_code,
            "critical": payload.get("critical", []),
            "warnings": payload.get("warnings", []),
        }
        rotate_log(JSONL_LOG, max_log_bytes, log_backups)
        with JSONL_LOG.open("a", encoding="utf-8") as f:
            f.write(json.dumps(line, ensure_ascii=False) + "\n")

        if exit_code >= 2 or status == "CRIT":
            state = read_state()
            last_alert = float(state.get("last_alert_ts") or 0.0)
            if time.time() - last_alert >= alert_cooldown:
                msg = "🚨 AMR PROD HEALTH CRIT\n" + json.dumps(line, ensure_ascii=False, indent=2)[:3000]
                try:
                    send_telegram(env, msg)
                    state["last_alert_ts"] = time.time()
                    write_state(state)
                except Exception as exc:
                    line["telegram_error"] = str(exc)
        elif once:
            print(json.dumps(payload, ensure_ascii=False, indent=2))
            return exit_code

        if once:
            print(json.dumps(payload, ensure_ascii=False, indent=2))
            return exit_code

        elapsed = time.time() - started
        time.sleep(max(5.0, interval - elapsed))


if __name__ == "__main__":
    raise SystemExit(main())
