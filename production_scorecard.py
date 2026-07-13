#!/usr/bin/env python3
"""Unified production scorecard for Binance AMR and Gate AMR bots.

Read-only: this script never opens/closes trades and never writes bot state.
It converts recent realized trades + health/audit state into a hard 0-10 score.
"""

from __future__ import annotations

import argparse
import json
import math
import os
import subprocess
import time
from collections import Counter, defaultdict
from dataclasses import dataclass, asdict
from pathlib import Path
from typing import Any


@dataclass
class TradeMetrics:
    trades: int = 0
    wins: int = 0
    losses: int = 0
    pnl: float = 0.0
    gross_win: float = 0.0
    gross_loss: float = 0.0
    winrate: float = 0.0
    profit_factor: float | None = None
    avg_win: float = 0.0
    avg_loss: float = 0.0
    rr: float | None = None
    expectancy: float = 0.0
    max_drawdown: float = 0.0
    max_loss: float = 0.0
    max_win: float = 0.0
    consecutive_losses: int = 0


def _safe_float(value: Any, default: float = 0.0) -> float:
    try:
        if value is None or value == "":
            return default
        x = float(value)
        if math.isnan(x) or math.isinf(x):
            return default
        return x
    except Exception:
        return default


def _jsonl(path: Path) -> list[dict[str, Any]]:
    if not path.exists():
        return []
    rows: list[dict[str, Any]] = []
    with path.open("r", encoding="utf-8", errors="ignore") as handle:
        for line in handle:
            line = line.strip()
            if not line:
                continue
            try:
                obj = json.loads(line)
            except Exception:
                continue
            if isinstance(obj, dict):
                rows.append(obj)
    return rows


def _row_ts(row: dict[str, Any]) -> float:
    for key in ("close_ts", "ts", "timestamp"):
        val = _safe_float(row.get(key), 0.0)
        if val > 0:
            return val / 1000.0 if val > 10_000_000_000 else val
    return 0.0


def _recent(rows: list[dict[str, Any]], window_hours: float) -> list[dict[str, Any]]:
    if window_hours <= 0:
        return rows
    cutoff = time.time() - window_hours * 3600.0
    return [row for row in rows if _row_ts(row) >= cutoff]


def _trade_rows(rows: list[dict[str, Any]], bot: str) -> list[dict[str, Any]]:
    out = []
    for row in rows:
        if row.get("type") not in (None, "executed"):
            continue
        if row.get("pnl") is None:
            continue
        if bot == "binance":
            strategy = str(row.get("strategy") or row.get("strategy_version") or "").upper()
            features = row.get("features") if isinstance(row.get("features"), dict) else {}
            if strategy and "AMR" not in strategy and "AMR" not in str(features.get("strategy", "")).upper():
                # Keep base rows only if they include exchange-close forensic fields from AMR runtime.
                if not features.get("exchange_close_source"):
                    continue
        out.append(row)
    return out


def _metrics(rows: list[dict[str, Any]]) -> TradeMetrics:
    pnl_seq = [_safe_float(row.get("pnl")) for row in rows]
    wins = [p for p in pnl_seq if p > 0]
    losses = [p for p in pnl_seq if p < 0]
    gross_win = sum(wins)
    gross_loss = abs(sum(losses))
    equity = 0.0
    peak = 0.0
    max_dd = 0.0
    consec = 0
    max_consec = 0
    for pnl in pnl_seq:
        equity += pnl
        peak = max(peak, equity)
        max_dd = min(max_dd, equity - peak)
        if pnl < 0:
            consec += 1
            max_consec = max(max_consec, consec)
        elif pnl > 0:
            consec = 0
    avg_win = gross_win / len(wins) if wins else 0.0
    avg_loss = gross_loss / len(losses) if losses else 0.0
    pf = gross_win / gross_loss if gross_loss > 0 else (None if not wins else 999.0)
    rr = avg_win / avg_loss if avg_loss > 0 else (None if not wins else 999.0)
    trades = len(pnl_seq)
    return TradeMetrics(
        trades=trades,
        wins=len(wins),
        losses=len(losses),
        pnl=round(sum(pnl_seq), 6),
        gross_win=round(gross_win, 6),
        gross_loss=round(gross_loss, 6),
        winrate=round(len(wins) / trades, 4) if trades else 0.0,
        profit_factor=round(pf, 4) if pf is not None else None,
        avg_win=round(avg_win, 6),
        avg_loss=round(avg_loss, 6),
        rr=round(rr, 4) if rr is not None else None,
        expectancy=round(sum(pnl_seq) / trades, 6) if trades else 0.0,
        max_drawdown=round(max_dd, 6),
        max_loss=round(min(pnl_seq), 6) if pnl_seq else 0.0,
        max_win=round(max(pnl_seq), 6) if pnl_seq else 0.0,
        consecutive_losses=max_consec,
    )


def _worst_symbols(rows: list[dict[str, Any]], limit: int = 5) -> list[dict[str, Any]]:
    by_symbol: dict[str, list[float]] = defaultdict(list)
    for row in rows:
        symbol = str(row.get("symbol") or "?")
        by_symbol[symbol].append(_safe_float(row.get("pnl")))
    ranked = []
    for symbol, pnl_list in by_symbol.items():
        ranked.append({"symbol": symbol, "trades": len(pnl_list), "pnl": round(sum(pnl_list), 6)})
    return sorted(ranked, key=lambda x: x["pnl"])[:limit]


def _breakdown(rows: list[dict[str, Any]], key: str, limit: int = 8) -> list[dict[str, Any]]:
    groups: dict[str, list[float]] = defaultdict(list)
    for row in rows:
        value = row.get(key)
        if value is None and key == "close_trigger":
            value = row.get("exit_reason")
        groups[str(value or "unknown")].append(_safe_float(row.get("pnl")))
    ranked = []
    for value, pnls in groups.items():
        ranked.append({"name": value, "trades": len(pnls), "pnl": round(sum(pnls), 6)})
    return sorted(ranked, key=lambda x: x["pnl"])[:limit]


def _run_json(cmd: list[str], cwd: Path) -> tuple[dict[str, Any] | None, str]:
    try:
        out = subprocess.check_output(cmd, cwd=str(cwd), text=True, stderr=subprocess.STDOUT, timeout=30)
        return json.loads(out), ""
    except Exception as exc:
        return None, str(exc)


def _latest_audit(path: Path) -> dict[str, Any]:
    rows = _jsonl(path)
    return rows[-1] if rows else {}


def _health_for_binance(root: Path) -> dict[str, Any]:
    health, err = _run_json(["./venv/bin/python", "production_health.py"], root)
    if health is None:
        return {"status": "CRIT", "critical": [f"production_health failed: {err}"]}
    return health


def _health_for_gate(root: Path, max_audit_age_sec: float = 120.0) -> dict[str, Any]:
    audit = _latest_audit(root / "gate_state_audit.jsonl")
    critical = []
    warnings = []
    if not audit:
        critical.append("missing gate_state_audit")
    else:
        age = time.time() - _safe_float(audit.get("ts"), 0.0)
        if age > max_audit_age_sec:
            critical.append(f"gate audit stale {age:.0f}s")
        for key in ("errors", "mismatches", "unprotected"):
            values = audit.get(key) or []
            if values:
                critical.append(f"{key}: {values}")
    pid_file = root / "gate_bot.pid"
    if pid_file.exists():
        try:
            pid = int(pid_file.read_text(encoding="utf-8").strip())
            os.kill(pid, 0)
        except Exception:
            critical.append("gate bot pid not alive")
    else:
        warnings.append("missing gate_bot.pid")
    return {
        "status": "CRIT" if critical else "OK",
        "critical": critical,
        "warnings": warnings,
        "audit": audit,
    }


def _score(metrics: TradeMetrics, health: dict[str, Any], rows: list[dict[str, Any]], min_trades: int) -> tuple[float, list[str], list[str]]:
    score = 10.0
    critical: list[str] = []
    warnings: list[str] = []
    if health.get("status") != "OK" or health.get("critical"):
        score -= 4.0
        critical.extend([str(x) for x in health.get("critical", [])] or ["health not OK"])
    if health.get("warnings"):
        score -= 0.5
        warnings.extend([str(x) for x in health.get("warnings", [])])
    if metrics.trades < min_trades:
        score = min(score, 7.0)
        warnings.append(f"not enough recent trades for statistical confidence: {metrics.trades} < {min_trades}")
    if metrics.trades:
        pf = metrics.profit_factor or 0.0
        rr = metrics.rr or 0.0
        if metrics.expectancy <= 0:
            score -= 2.0
            critical.append(f"negative expectancy {metrics.expectancy}")
        if pf < 1.0:
            score -= 2.0
            critical.append(f"profit factor below 1.0: {pf}")
        elif pf < 1.25:
            score -= 0.9
            warnings.append(f"profit factor weak: {pf}")
        if rr < 0.9:
            score -= 0.8
            warnings.append(f"risk/reward weak: {rr}")
        if metrics.consecutive_losses >= 4:
            score -= 0.7
            warnings.append(f"loss streak risk: {metrics.consecutive_losses}")
        if metrics.max_drawdown <= -abs(metrics.gross_win + metrics.gross_loss) * 0.35 and metrics.trades >= 5:
            score -= 0.8
            warnings.append(f"drawdown concentration: {metrics.max_drawdown}")
    close_counts = Counter(str(row.get("close_trigger") or row.get("exit_reason") or "unknown") for row in rows)
    bad_close = sum(close_counts[k] for k in close_counts if k in {"amr_early_abort", "bracket_health", "external_flat_recovery", "other"})
    if rows and bad_close / len(rows) > 0.25:
        score -= 0.8
        warnings.append(f"too many non-standard closes: {bad_close}/{len(rows)}")
    return round(max(0.0, min(10.0, score)), 2), critical, warnings


def _bot_report(name: str, root: Path, dataset: str, window_hours: float, min_trades: int) -> dict[str, Any]:
    rows = _trade_rows(_recent(_jsonl(root / dataset), window_hours), "binance" if name == "binance" else "gate")
    metrics = _metrics(rows)
    health = _health_for_binance(root) if name == "binance" else _health_for_gate(root)
    score, critical, warnings = _score(metrics, health, rows, min_trades)
    return {
        "name": name,
        "root": str(root),
        "dataset": dataset,
        "window_hours": window_hours,
        "score_0_10": score,
        "decision": "READY_TO_SCALE" if score >= 8.5 and not critical and metrics.trades >= min_trades else "NOT_READY_TO_SCALE",
        "metrics": asdict(metrics),
        "critical": critical,
        "warnings": warnings,
        "worst_symbols": _worst_symbols(rows),
        "exit_breakdown_worst": _breakdown(rows, "close_trigger"),
        "strategy_breakdown_worst": _breakdown(rows, "strategy_version"),
        "health": {
            "status": health.get("status"),
            "critical": health.get("critical", []),
            "warnings": health.get("warnings", []),
        },
    }


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--binance-root", default="/root/bot")
    parser.add_argument("--gate-root", default="/root/gate_bot")
    parser.add_argument("--window-hours", type=float, default=72.0)
    parser.add_argument("--min-trades", type=int, default=30)
    parser.add_argument("--pretty", action="store_true")
    args = parser.parse_args()

    reports = [
        _bot_report("binance", Path(args.binance_root), "training_dataset.jsonl", args.window_hours, args.min_trades),
        _bot_report("gate", Path(args.gate_root), "gate_training_dataset.jsonl", args.window_hours, args.min_trades),
    ]
    combined_score = round(sum(r["score_0_10"] for r in reports) / len(reports), 2)
    status = "OK" if all(r["decision"] == "READY_TO_SCALE" for r in reports) else "NOT_READY"
    payload = {
        "ts": time.time(),
        "status": status,
        "combined_score_0_10": combined_score,
        "reports": reports,
    }
    print(json.dumps(payload, ensure_ascii=False, indent=2 if args.pretty else None, sort_keys=args.pretty))
    return 0 if status == "OK" else 2


if __name__ == "__main__":
    raise SystemExit(main())
