#!/usr/bin/env python3
"""Production health check for the AMR trading bot.

Read-only checks only: process count, PID files, latest state audit, local state,
and optional Binance position/order reconciliation when API keys are available.
Exit codes: 0=ok, 1=warning, 2=critical.
"""

from __future__ import annotations

import json
import os
import sys
import time
import contextlib
import io
from pathlib import Path
from typing import Any


ROOT = Path(__file__).resolve().parent
BOT_SCRIPT = "trading_bot_v9_amr.py"
WEBUI_SCRIPT = "Webui.py"
WATCHDOG_SCRIPT = "production_watchdog.py"
BOT_PID_FILE = ROOT / "bot.pid"
WEBUI_PID_FILES = [ROOT / ".webui.pid", ROOT / "dashboard.pid", ROOT / ".dashboard.pid"]
WATCHDOG_PID_FILE = ROOT / "production_watchdog.pid"
STATE_AUDIT = ROOT / "amr_state_audit.jsonl"
POSITIONS_FILE = ROOT / "positions_state.json"
BOT_LOG = ROOT / "bot.log"
RUST_PROTO_DIRS = [
    ROOT / "rust_exec_service" / "python_gen",
    ROOT / "rust_exec_service",
]


@contextlib.contextmanager
def suppress_stderr_fd():
    """Suppress native/subprocess stderr noise inside a narrow block."""
    old_fd = None
    devnull_fd = None
    try:
        old_fd = os.dup(2)
        devnull_fd = os.open(os.devnull, os.O_WRONLY)
        os.dup2(devnull_fd, 2)
        yield
    finally:
        if old_fd is not None:
            try:
                os.dup2(old_fd, 2)
            except Exception:
                pass
            try:
                os.close(old_fd)
            except Exception:
                pass
        if devnull_fd is not None:
            try:
                os.close(devnull_fd)
            except Exception:
                pass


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


def proc_cmdline(pid: int) -> str:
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
    """Return the script executed by python, avoiding false matches from py_compile."""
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


def pid_alive(pid: int) -> bool:
    return bool(proc_cmdline(pid))


def pids_matching(needle: str) -> list[int]:
    out: list[int] = []
    proc = Path("/proc")
    for child in proc.iterdir():
        if not child.name.isdigit():
            continue
        pid = int(child.name)
        args = proc_args(pid)
        if python_script_name(args) == needle:
            out.append(pid)
    return sorted(set(out))


def read_pid(path: Path) -> int | None:
    try:
        return int(path.read_text(encoding="utf-8").strip())
    except Exception:
        return None


def latest_jsonl(path: Path) -> dict[str, Any] | None:
    if not path.exists():
        return None
    try:
        lines = [line for line in tail_lines(path, lines=200, max_bytes=1_048_576) if line.strip()]
    except Exception:
        return None
    for raw in reversed(lines[-50:]):
        try:
            return json.loads(raw)
        except Exception:
            continue
    return None


def tail_lines(path: Path, lines: int, max_bytes: int = 262_144) -> list[str]:
    if not path.exists():
        return []
    try:
        with path.open("rb") as fh:
            fh.seek(0, os.SEEK_END)
            size = fh.tell()
            fh.seek(max(0, size - max_bytes))
            data = fh.read()
    except Exception:
        return []
    return data.decode("utf-8", "replace").splitlines()[-lines:]


def local_positions() -> dict[str, dict[str, Any]]:
    if not POSITIONS_FILE.exists():
        return {}
    try:
        data = json.loads(POSITIONS_FILE.read_text(encoding="utf-8"))
    except Exception:
        return {}
    return {
        str(symbol): pos
        for symbol, pos in data.items()
        if isinstance(pos, dict) and pos.get("side") and not pos.get("_closing")
    }


def recent_log_errors() -> list[str]:
    if not BOT_LOG.exists():
        return []
    try:
        lines = tail_lines(BOT_LOG, lines=600, max_bytes=524_288)
    except Exception:
        return []
    bad = []
    noisy = ("open_trade skipped", "REJECT", "BLOCKED SUMMARY", "entry slippage guard")
    for line in lines:
        upper = line.upper()
        if any(token in line for token in noisy):
            continue
        if "TRACEBACK" in upper or "CRITICAL" in upper or " ERROR" in upper:
            bad.append(line[-220:])
    return bad[-10:]


def exchange_snapshot(env: dict[str, str]) -> tuple[list[dict[str, Any]], list[str]]:
    key = env.get("API_KEY") or env.get("BINANCE_API_KEY")
    secret = env.get("API_SECRET") or env.get("BINANCE_API_SECRET")
    if not key or not secret:
        return [], ["Binance API keys not set; skipped exchange check"]
    stderr_buf = io.StringIO()
    try:
        with suppress_stderr_fd(), contextlib.redirect_stderr(stderr_buf):
            import ccxt  # type: ignore
    except Exception as exc:
        return [], [f"ccxt unavailable; skipped exchange check: {exc}"]

    try:
        with suppress_stderr_fd(), contextlib.redirect_stderr(stderr_buf):
            ex = ccxt.binanceusdm({
                "apiKey": key,
                "secret": secret,
                "enableRateLimit": True,
                "options": {"defaultType": "future"},
            })
            positions = []
            for pos in ex.fetch_positions():
                info = pos.get("info") or {}
                amt = float(info.get("positionAmt") or pos.get("contracts") or 0.0)
                if abs(amt) <= 0:
                    continue
                symbol = str(pos.get("symbol") or info.get("symbol") or "")
                positions.append({
                    "symbol": symbol,
                    "side": "LONG" if amt > 0 else "SHORT",
                    "amount": abs(amt),
                    "pnl": float(info.get("unRealizedProfit") or 0.0),
                })
        stderr_noise = stderr_buf.getvalue().strip()
        warnings = []
        if stderr_noise and "bad revision 'HEAD'" not in stderr_noise:
            warnings.append(f"exchange check stderr: {stderr_noise[-300:]}")
        return positions, warnings
    except Exception as exc:
        return [], [f"exchange check failed: {type(exc).__name__}: {exc}"]


def rust_shadow_health(env: dict[str, str]) -> tuple[dict[str, Any] | None, list[str]]:
    """Check optional Rust shadow sidecar without making it a trade blocker."""
    if env.get("RUST_EXEC_SHADOW_ENABLED", "false").lower() not in ("1", "true", "yes"):
        return None, []

    proto_dir = env.get("RUST_EXEC_PY_PROTO_DIR", "").strip()
    candidates = []
    if proto_dir:
        candidates.append(Path(proto_dir))
    candidates.extend(RUST_PROTO_DIRS)
    for candidate in candidates:
        if candidate.exists() and str(candidate) not in sys.path:
            sys.path.insert(0, str(candidate))

    addr = env.get("RUST_EXEC_SHADOW_ADDR", "127.0.0.1:50051")
    timeout = float(env.get("RUST_EXEC_SHADOW_TIMEOUT_SEC", "0.4") or 0.4)
    try:
        import grpc  # type: ignore
        import execution_pb2  # type: ignore
        import execution_pb2_grpc  # type: ignore
    except Exception as exc:
        return None, [f"rust shadow enabled but gRPC stubs/runtime unavailable: {type(exc).__name__}: {exc}"]

    channel = grpc.insecure_channel(addr)
    try:
        stub = execution_pb2_grpc.ExecutionServiceStub(channel)
        resp = stub.Health(execution_pb2.HealthRequest(), timeout=max(0.2, timeout))
        return {"addr": addr, "ok": bool(resp.ok), "version": str(resp.version)}, []
    except Exception as exc:
        return None, [f"rust shadow enabled but sidecar is unhealthy at {addr}: {type(exc).__name__}: {exc}"]
    finally:
        try:
            channel.close()
        except Exception:
            pass


def main() -> int:
    env = load_env()
    warnings: list[str] = []
    critical: list[str] = []

    bot_pids = pids_matching(BOT_SCRIPT)
    ui_pids = pids_matching(WEBUI_SCRIPT)
    watchdog_pids = pids_matching(WATCHDOG_SCRIPT)
    pid_file = read_pid(BOT_PID_FILE)

    if len(bot_pids) != 1:
        critical.append(f"expected exactly 1 bot process, found {len(bot_pids)}: {bot_pids}")
    if pid_file is None:
        warnings.append("bot.pid missing or unreadable")
    elif pid_file not in bot_pids:
        critical.append(f"bot.pid={pid_file} does not match running bot pids={bot_pids}")

    if len(ui_pids) < 1:
        warnings.append("dashboard process not found")
    webui_pid_refs = [pid for path in WEBUI_PID_FILES if (pid := read_pid(path)) is not None]
    if webui_pid_refs and not any(pid in ui_pids for pid in webui_pid_refs):
        warnings.append(f"dashboard pid file(s) {webui_pid_refs} do not match running pids={ui_pids}")

    if env.get("PROD_REQUIRE_WATCHDOG", "true").lower() in ("1", "true", "yes"):
        watchdog_pid_ref = read_pid(WATCHDOG_PID_FILE)
        if not watchdog_pids:
            warnings.append("production watchdog process not found")
        elif watchdog_pid_ref is None:
            warnings.append("production watchdog pid file missing or unreadable")
        elif watchdog_pid_ref not in watchdog_pids:
            warnings.append(f"production watchdog pid file {watchdog_pid_ref} does not match running pids={watchdog_pids}")

    amr_lev = env.get("AMR_LEVERAGE")
    base_lev = env.get("LEVERAGE")
    btc_lev = env.get("BTC_LEVERAGE")
    amr_rvol = env.get("AMR_RVOL_MIN")
    base_rvol = env.get("RVOL_MIN")
    if amr_lev and base_lev and amr_lev != base_lev:
        warnings.append(f"LEVERAGE mismatch: AMR_LEVERAGE={amr_lev}, LEVERAGE={base_lev}")
    if amr_lev and btc_lev and amr_lev != btc_lev:
        warnings.append(f"BTC_LEVERAGE mismatch: AMR_LEVERAGE={amr_lev}, BTC_LEVERAGE={btc_lev}")
    if amr_rvol and base_rvol and amr_rvol != base_rvol:
        warnings.append(f"RVOL mismatch: AMR_RVOL_MIN={amr_rvol}, RVOL_MIN={base_rvol}")
    if env.get("PRODUCTION_GUARD_ENABLED", "true").lower() not in ("1", "true", "yes"):
        critical.append("PRODUCTION_GUARD_ENABLED is not true")
    try:
        if int(env.get("PROD_MAX_LEVERAGE", "999")) > int(env.get("AMR_LEVERAGE", "0")):
            warnings.append(f"PROD_MAX_LEVERAGE={env.get('PROD_MAX_LEVERAGE')} exceeds AMR_LEVERAGE={env.get('AMR_LEVERAGE')}")
    except Exception:
        warnings.append("production leverage guard is not parseable")
    for key in ("PROD_MAX_POSITION_NOTIONAL_USD", "PROD_MAX_TOTAL_NOTIONAL_USD", "PROD_MAX_WORST_CASE_LOSS_USD"):
        try:
            if float(env.get(key, "0")) <= 0:
                critical.append(f"{key} must be > 0")
        except Exception:
            critical.append(f"{key} is not parseable")

    audit = latest_jsonl(STATE_AUDIT)
    audit_unprotected: list[str] = []
    now = time.time()
    if not audit:
        critical.append("state audit missing")
    else:
        age = now - float(audit.get("ts") or 0.0)
        try:
            max_audit_age = float(env.get("PROD_AUDIT_MAX_AGE_SEC", "180") or 180)
        except Exception:
            max_audit_age = 180.0
        if age > max_audit_age:
            critical.append(f"state audit stale: {age:.0f}s old")
        if audit.get("unprotected"):
            audit_unprotected = [str(sym) for sym in audit.get("unprotected") or []]
        if audit.get("mismatches"):
            warnings.append(f"SL/TP mismatches: {audit.get('mismatches')}")
        if audit.get("stale_market_data"):
            warnings.append(f"stale market data: {audit.get('stale_market_data')}")
        if audit.get("exchange_only") or audit.get("local_only"):
            critical.append(f"position state mismatch exchange_only={audit.get('exchange_only')} local_only={audit.get('local_only')}")

    local = local_positions()
    exchange_positions, exchange_warnings = exchange_snapshot(env)
    warnings.extend(exchange_warnings)
    exchange_symbols = {str(pos["symbol"]) for pos in exchange_positions}
    if audit_unprotected:
        if exchange_warnings:
            critical.append(f"unprotected positions: {audit_unprotected}")
        else:
            live_unprotected = [sym for sym in audit_unprotected if sym in exchange_symbols]
            stale_unprotected = [sym for sym in audit_unprotected if sym not in exchange_symbols]
            if live_unprotected:
                critical.append(f"unprotected positions: {live_unprotected}")
            if stale_unprotected:
                warnings.append(f"stale audit unprotected entries not live on exchange: {stale_unprotected}")
    if exchange_positions:
        local_symbols = set(local)
        if local_symbols != exchange_symbols:
            critical.append(f"local/exchange symbols differ local={sorted(local_symbols)} exchange={sorted(exchange_symbols)}")

    log_errors = recent_log_errors()
    if log_errors:
        warnings.append(f"recent errors in bot.log: {len(log_errors)}")

    rust_health, rust_warnings = rust_shadow_health(env)
    warnings.extend(rust_warnings)

    status = "OK"
    exit_code = 0
    if warnings:
        status = "WARN"
        exit_code = 1
    if critical:
        status = "CRIT"
        exit_code = 2

    summary = {
        "status": status,
        "bot_pids": bot_pids,
        "dashboard_pids": ui_pids,
        "watchdog_pids": watchdog_pids,
        "local_positions": sorted(local),
        "exchange_positions": exchange_positions,
        "audit": audit,
        "rust_shadow": rust_health,
        "warnings": warnings,
        "critical": critical,
        "recent_log_errors": log_errors,
    }
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    return exit_code


if __name__ == "__main__":
    sys.exit(main())
