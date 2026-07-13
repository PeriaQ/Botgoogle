#!/usr/bin/env python3
"""Shadow validation monitor for live AMR trades.

This script is intentionally read-only for trading. It watches executed trades
already written to training_dataset.jsonl and records validation snapshots.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import math
from pathlib import Path
from typing import Any, Callable

from validation_ablation import ROOT, feature, filter_rows, side
from validation_replay import add_cost_model, load_rows, parse_env, row_dt, summarize


Predicate = Callable[[dict[str, Any]], bool]


def as_float(value: Any, default: float = 0.0) -> float:
    try:
        if value is None:
            return default
        return float(value)
    except Exception:
        return default


def regime(row: dict[str, Any]) -> str:
    return str(row.get("regime") or feature(row, "amr_regime") or feature(row, "trend") or "unknown")


def fmt(value: Any) -> str:
    if isinstance(value, float):
        if math.isinf(value):
            return "inf"
        return f"{value:.4f}"
    return str(value)


def current_strategy_version() -> str | None:
    env = parse_env(ROOT / ".env")
    return env.get("AMR_STRATEGY_VERSION")


def toxic_slices() -> dict[str, Predicate]:
    return {
        "LONG": lambda r: side(r) == "LONG",
        "LONG_above_vwap": lambda r: side(r) == "LONG" and bool(feature(r, "above_vwap", False)),
        "LONG_rsi_htf_gt_60": lambda r: side(r) == "LONG" and as_float(feature(r, "rsi_htf"), 50.0) > 60.0,
        "SIDEWAYS": lambda r: regime(r) == "SIDEWAYS",
        "rvol_lt_0_8": lambda r: as_float(feature(r, "rvol"), 1.0) < 0.8,
        "tick_delta_contra": lambda r: (
            (side(r) == "LONG" and as_float(feature(r, "tick_delta"), 0.0) < -0.2)
            or (side(r) == "SHORT" and as_float(feature(r, "tick_delta"), 0.0) > 0.2)
        ),
        "atr_zscore_lt_minus_1": lambda r: as_float(feature(r, "atr_zscore"), 0.0) < -1.0,
    }


def slice_stats(rows: list[dict[str, Any]], predicate: Predicate) -> dict[str, Any]:
    sample = [row for row in rows if predicate(row)]
    return summarize(sample, "net_pnl_model") if sample else {
        "trades": 0,
        "wins": 0,
        "losses": 0,
        "win_rate": 0.0,
        "pnl": 0.0,
        "expectancy": 0.0,
        "profit_factor": 0.0,
        "max_drawdown": 0.0,
    }


def make_flags(summary: dict[str, Any], rows: list[dict[str, Any]], args: argparse.Namespace) -> list[str]:
    flags: list[str] = []
    if summary["trades"] < args.min_trades:
        flags.append(f"insufficient_sample:{summary['trades']}<{args.min_trades}")
    if summary["trades"] >= args.min_trades and summary["profit_factor"] < args.min_pf:
        flags.append(f"pf_below_threshold:{summary['profit_factor']:.3f}<{args.min_pf:.3f}")
    if summary["trades"] >= args.min_trades and summary["expectancy"] <= args.min_expectancy:
        flags.append(f"expectancy_below_threshold:{summary['expectancy']:.4f}<={args.min_expectancy:.4f}")

    for name, predicate in toxic_slices().items():
        stats = slice_stats(rows, predicate)
        if stats["trades"] < max(3, args.min_slice_trades):
            continue
        if stats["expectancy"] < 0:
            flags.append(f"toxic_slice:{name}:trades={stats['trades']}:exp={stats['expectancy']:.4f}:pf={stats['profit_factor']:.3f}")
    return flags


def markdown(snapshot: dict[str, Any]) -> str:
    lines = [
        "# AMR Shadow Validation Monitor",
        "",
        f"- Created UTC: `{snapshot['created_at_utc']}`",
        f"- Strategy: `{snapshot['filters']['strategy']}`",
        f"- Strategy version: `{snapshot['filters']['strategy_version']}`",
        f"- Recent hours: `{snapshot['filters']['recent_hours']}`",
        f"- Rows used: `{snapshot['rows_used']}`",
        "",
        "## Summary",
        "",
        "| metric | value |",
        "|---|---:|",
    ]
    for key in ["trades", "win_rate", "pnl", "expectancy", "profit_factor", "max_drawdown", "sqn"]:
        lines.append(f"| {key} | {fmt(snapshot['summary'].get(key, ''))} |")

    lines += ["", "## Toxic Slice Watch", "", "| slice | trades | pnl | exp | PF |", "|---|---:|---:|---:|---:|"]
    for name, stats in snapshot["slices"].items():
        lines.append(
            f"| {name} | {stats['trades']} | {fmt(stats['pnl'])} | "
            f"{fmt(stats['expectancy'])} | {fmt(stats['profit_factor'])} |"
        )

    lines += ["", "## Flags", ""]
    if snapshot["flags"]:
        for flag in snapshot["flags"]:
            lines.append(f"- {flag}")
    else:
        lines.append("- none")
    return "\n".join(lines) + "\n"


def main() -> int:
    env = parse_env(ROOT / ".env")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dataset", default="training_dataset.jsonl")
    parser.add_argument("--strategy", default="AMR")
    parser.add_argument("--strategy-version", default=current_strategy_version())
    parser.add_argument("--recent-hours", type=float, default=72.0)
    parser.add_argument("--fee-bps", type=float, default=float(env.get("VALIDATION_FEE_BPS", "4.0")))
    parser.add_argument("--slippage-bps", type=float, default=float(env.get("VALIDATION_SLIPPAGE_BPS", "2.0")))
    parser.add_argument("--notional-usd", type=float, default=float(env.get("AMR_SIZE_USD", env.get("TRADE_USD", "6.0"))))
    parser.add_argument("--min-trades", type=int, default=50)
    parser.add_argument("--min-slice-trades", type=int, default=5)
    parser.add_argument("--min-pf", type=float, default=1.10)
    parser.add_argument("--min-expectancy", type=float, default=0.0)
    parser.add_argument("--out-dir", default="validation/monitor")
    args = parser.parse_args()

    rows = load_rows(ROOT / args.dataset)
    since = None
    if args.recent_hours > 0:
        since = (dt.datetime.now(dt.timezone.utc) - dt.timedelta(hours=args.recent_hours)).isoformat()
    rows = filter_rows(rows, args.strategy, args.strategy_version, since, None)
    add_cost_model(rows, args.notional_usd, args.fee_bps, args.slippage_bps)

    summary = summarize(rows, "net_pnl_model")
    slices = {name: slice_stats(rows, predicate) for name, predicate in toxic_slices().items()}
    snapshot = {
        "schema_version": 1,
        "created_at_utc": dt.datetime.now(dt.timezone.utc).replace(microsecond=0).isoformat(),
        "dataset": str(ROOT / args.dataset),
        "rows_used": len(rows),
        "cost_model": {
            "fee_bps": args.fee_bps,
            "slippage_bps": args.slippage_bps,
            "notional_usd": args.notional_usd,
        },
        "filters": {
            "strategy": args.strategy,
            "strategy_version": args.strategy_version,
            "recent_hours": args.recent_hours,
            "since": since,
        },
        "thresholds": {
            "min_trades": args.min_trades,
            "min_slice_trades": args.min_slice_trades,
            "min_pf": args.min_pf,
            "min_expectancy": args.min_expectancy,
        },
        "summary": summary,
        "slices": slices,
        "flags": [],
    }
    snapshot["flags"] = make_flags(summary, rows, args)

    out_dir = ROOT / args.out_dir
    out_dir.mkdir(parents=True, exist_ok=True)
    stamp = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    json_path = out_dir / f"{stamp}_shadow_monitor.json"
    md_path = out_dir / f"{stamp}_shadow_monitor.md"
    history_path = out_dir / "history.jsonl"
    json_path.write_text(json.dumps(snapshot, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    md_path.write_text(markdown(snapshot), encoding="utf-8")
    with history_path.open("a", encoding="utf-8") as f:
        f.write(json.dumps(snapshot, ensure_ascii=False) + "\n")

    print(json_path)
    print(md_path)
    print(history_path)
    print(json.dumps({
        "rows_used": snapshot["rows_used"],
        "summary": snapshot["summary"],
        "flags": snapshot["flags"],
    }, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
