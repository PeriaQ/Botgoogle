#!/usr/bin/env python3
"""Restart the production AMR bot.

This replaces the old helper that accidentally started v8.3. It only manages
trading_bot_v9_amr.py and writes stdout/stderr to bot.log for diagnosis.
"""

from __future__ import annotations

import os
import signal
import subprocess
import sys
import time
from pathlib import Path


BOT_DIR = Path(__file__).resolve().parent
PID_FILE = BOT_DIR / "bot.pid"
BOT_SCRIPT = BOT_DIR / "trading_bot_v9_amr.py"
BOT_LOG = BOT_DIR / "bot.log"
MANAGED_BOT_SCRIPTS = {"trading_bot_v9_amr.py", "trading_bot_v8_3.py"}


def read_env() -> dict[str, str]:
    env = dict(os.environ)
    path = BOT_DIR / ".env"
    if not path.exists():
        return env
    for raw in path.read_text(encoding="utf-8", errors="replace").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        env[key.strip()] = value.strip().strip('"').strip("'")
    return env


def cmdline(pid: int) -> str:
    try:
        return Path(f"/proc/{pid}/cmdline").read_bytes().replace(b"\x00", b" ").decode("utf-8", "replace")
    except Exception:
        return ""


def proc_args(pid: int) -> list[str]:
    try:
        raw = Path(f"/proc/{pid}/cmdline").read_bytes()
        return [part.decode("utf-8", "replace") for part in raw.split(b"\x00") if part]
    except Exception:
        return []


def python_script_name(args: list[str]) -> str:
    if not args or "python" not in Path(args[0]).name:
        return ""
    i = 1
    while i < len(args) and args[i].startswith("-"):
        if args[i] == "-m":
            return ""
        i += 1
    if i >= len(args):
        return ""
    return Path(args[i]).name


def bot_pids() -> list[int]:
    pids: list[int] = []
    for child in Path("/proc").iterdir():
        if not child.name.isdigit():
            continue
        pid = int(child.name)
        if python_script_name(proc_args(pid)) in MANAGED_BOT_SCRIPTS:
            pids.append(pid)
    return sorted(set(pids))


def stop_existing() -> None:
    targets = bot_pids()
    pid_file = None
    try:
        pid_file = int(PID_FILE.read_text(encoding="utf-8").strip())
    except Exception:
        pass
    if pid_file and pid_file not in targets and python_script_name(proc_args(pid_file)) in MANAGED_BOT_SCRIPTS:
        targets.append(pid_file)
    targets = sorted(set(targets))
    if not targets:
        PID_FILE.unlink(missing_ok=True)
        print("[restart] no existing bot process")
        return

    print(f"[restart] stopping bot pids={targets}")
    for pid in targets:
        try:
            os.kill(pid, signal.SIGTERM)
        except ProcessLookupError:
            pass
    deadline = time.time() + 20
    while time.time() < deadline:
        alive = [pid for pid in targets if cmdline(pid)]
        if not alive:
            break
        time.sleep(0.5)
    alive = [pid for pid in targets if cmdline(pid)]
    if alive:
        print(f"[restart] forcing stale pids={alive}")
        for pid in alive:
            try:
                os.kill(pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
    PID_FILE.unlink(missing_ok=True)


def start_bot(env: dict[str, str]) -> int:
    if not BOT_SCRIPT.exists():
        raise FileNotFoundError(BOT_SCRIPT)
    log = BOT_LOG.open("ab", buffering=0)
    proc = subprocess.Popen(
        [sys.executable, "-u", str(BOT_SCRIPT)],
        cwd=str(BOT_DIR),
        stdout=log,
        stderr=subprocess.STDOUT,
        env=env,
        start_new_session=True,
    )
    PID_FILE.write_text(f"{proc.pid}\n", encoding="utf-8")
    return proc.pid


def main() -> int:
    env = read_env()
    stop_existing()
    pid = start_bot(env)
    print(f"[restart] started {BOT_SCRIPT.name} pid={pid}")
    print(
        "[restart] config "
        f"AMR_SIZE_USD={env.get('AMR_SIZE_USD')} "
        f"AMR_LEVERAGE={env.get('AMR_LEVERAGE')} "
        f"AMR_MIN_SCORE={env.get('AMR_MIN_SCORE')} "
        f"AMR_RVOL_MIN={env.get('AMR_RVOL_MIN')} "
        f"DAILY_LOSS_LIMIT={env.get('DAILY_LOSS_LIMIT')}"
    )
    print(f"[restart] log: {BOT_LOG}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
