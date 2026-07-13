#!/usr/bin/env python3
"""Local/AWS readiness preflight for the AMR production bot.

Read-only except Python bytecode caches created by py_compile.
"""

from __future__ import annotations

import json
import os
import socket
import subprocess
import sys
import time
from pathlib import Path
from typing import Any


ROOT = Path(__file__).resolve().parents[1]
CORE_FILES = [
    "trading_bot_v9_amr.py",
    "trading_bot_v8_3.py",
    "production_health.py",
    "production_watchdog.py",
    "restart_bot.py",
    "Webui.py",
    "rust_exec_shadow_client.py",
]
REQUIRED_ENV = [
    "API_KEY",
    "API_SECRET",
    "TELEGRAM_TOKEN",
    "TELEGRAM_CHAT_ID",
    "AMR_LEVERAGE",
    "LEVERAGE",
    "TRADE_USD_BASE",
    "AMR_MIN_SCORE",
    "AMR_RVOL_MIN",
    "DAILY_LOSS_LIMIT",
    "PROD_MAX_OPEN_POSITIONS",
]
HOT_LINKS = [
    "bot.log",
    "webui.log",
    "amr_shadow_signals.jsonl",
    "training_dataset.jsonl",
    "amr_state_audit.jsonl",
    "state_backups",
]


def load_env() -> dict[str, str]:
    env = dict(os.environ)
    path = ROOT / ".env"
    if not path.exists():
        return env
    for raw in path.read_text(encoding="utf-8", errors="replace").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        env[key.strip()] = value.strip().strip('"').strip("'")
    return env


def run(cmd: list[str], timeout: int = 60) -> tuple[int, str, str]:
    proc = subprocess.run(
        cmd,
        cwd=str(ROOT),
        text=True,
        capture_output=True,
        timeout=timeout,
    )
    return proc.returncode, proc.stdout.strip(), proc.stderr.strip()


def pids_matching(script: str) -> list[int]:
    out: list[int] = []
    for child in Path("/proc").iterdir():
        if not child.name.isdigit():
            continue
        try:
            cwd = Path(f"/proc/{child.name}/cwd").resolve()
            if cwd != ROOT:
                continue
            raw_cmdline = Path(f"/proc/{child.name}/cmdline").read_bytes()
        except Exception:
            continue
        argv = [
            part.decode("utf-8", "replace")
            for part in raw_cmdline.split(b"\0")
            if part
        ]
        if any(Path(arg).name == script for arg in argv):
            out.append(int(child.name))
    return sorted(set(out))


def check_port(host: str, port: int, timeout: float = 1.5) -> bool:
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except Exception:
        return False


def main() -> int:
    env = load_env()
    checks: list[dict[str, Any]] = []

    def add(name: str, ok: bool, detail: str = "", severity: str = "critical") -> None:
        checks.append({"name": name, "ok": bool(ok), "severity": severity, "detail": detail})

    add("root exists", ROOT.exists(), str(ROOT))
    add(".env exists", (ROOT / ".env").exists(), str(ROOT / ".env"))

    missing_env = [key for key in REQUIRED_ENV if not env.get(key)]
    add("required env keys", not missing_env, "missing=" + ",".join(missing_env) if missing_env else "ok")

    try:
        lev_ok = int(float(env.get("AMR_LEVERAGE", "0"))) == int(float(env.get("LEVERAGE", "0")))
    except Exception:
        lev_ok = False
    add("leverage env consistent", lev_ok, f"AMR_LEVERAGE={env.get('AMR_LEVERAGE')} LEVERAGE={env.get('LEVERAGE')}", "warning")

    missing_files = [f for f in CORE_FILES if not (ROOT / f).exists()]
    add("core files present", not missing_files, ",".join(missing_files) if missing_files else "ok")

    code, out, err = run([sys.executable, "-m", "py_compile", *CORE_FILES], timeout=90)
    compile_detail = "\n".join(part for part in (out, err) if part)
    add("py_compile core", code == 0, compile_detail[-2000:] if compile_detail else "ok")

    code, out, err = run([sys.executable, "production_health.py"], timeout=120)
    health: dict[str, Any] = {}
    try:
        health = json.loads(out)
    except Exception:
        pass
    health_ok = bool(health) and not health.get("critical")
    add("production_health no critical", health_ok, json.dumps({
        "status": health.get("status"),
        "critical": health.get("critical"),
        "warnings": health.get("warnings"),
    }, ensure_ascii=False) if health else (out + "\n" + err)[-2000:])
    health_warnings = health.get("warnings") if isinstance(health.get("warnings"), list) else []
    add("production_health no warnings", not health_warnings, json.dumps(health_warnings, ensure_ascii=False), "warning")
    if err:
        add("production_health stderr clean", False, err[-1000:], "warning")

    bot_pids = pids_matching("trading_bot_v9_amr.py")
    dash_pids = pids_matching("Webui.py")
    watchdog_pids = pids_matching("production_watchdog.py")
    add("exactly one bot process", len(bot_pids) == 1, str(bot_pids))
    add("dashboard running", len(dash_pids) >= 1, str(dash_pids), "warning")
    add("watchdog running", len(watchdog_pids) >= 1, str(watchdog_pids), "warning")

    rust_enabled = env.get("RUST_EXEC_SHADOW_ENABLED", "false").lower() in ("1", "true", "yes")
    rust_health = health.get("rust_shadow") if isinstance(health.get("rust_shadow"), dict) else None
    add("rust shadow sidecar", (not rust_enabled) or bool(rust_health and rust_health.get("ok")), str(rust_health), "warning")

    host = env.get("WEBUI_HOST", "127.0.0.1")
    try:
        port = int(float(env.get("WEBUI_PORT", "8080")))
    except Exception:
        port = 8080
    add("dashboard TCP reachable", check_port(host, port), f"{host}:{port}", "warning")

    bad_links = []
    for rel in HOT_LINKS:
        p = ROOT / rel
        if p.is_symlink() and not p.exists():
            bad_links.append(f"{rel}->{os.readlink(p)}")
    add("runtime symlinks valid", not bad_links, "; ".join(bad_links) if bad_links else "ok")

    stat = os.statvfs(ROOT)
    free_gb = stat.f_bavail * stat.f_frsize / (1024 ** 3)
    add("disk free > 5GB", free_gb > 5.0, f"{free_gb:.1f}GB free", "warning")

    open_positions = health.get("local_positions") or []
    add(
        "AWS migration flat-state note",
        not open_positions,
        "open_positions=" + ",".join(map(str, open_positions)) if open_positions else "flat",
        "warning",
    )

    failed_critical = [c for c in checks if not c["ok"] and c["severity"] == "critical"]
    failed_warning = [c for c in checks if not c["ok"] and c["severity"] != "critical"]
    summary = {
        "ts": time.time(),
        "root": str(ROOT),
        "status": "CRIT" if failed_critical else ("WARN" if failed_warning else "OK"),
        "failed_critical": failed_critical,
        "failed_warning": failed_warning,
        "checks": checks,
    }
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    return 2 if failed_critical else (1 if failed_warning else 0)


if __name__ == "__main__":
    raise SystemExit(main())
