#!/usr/bin/env python3
"""Replay recorded trades with fee/slippage modeling and simple OOS split."""

from __future__ import annotations

import argparse
import datetime as dt
import json
import math
import os
from collections import defaultdict
from pathlib import Path
from statistics import mean, median, pstdev
from typing import Any, Iterable


ROOT = Path(__file__).resolve().parent


def parse_env(path: Path) -> dict[str, str]:
    values: dict[str, str] = {}
    if not path.exists():
        return values
    for raw in path.read_text(encoding="utf-8", errors="replace").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        values[key.strip()] = value.strip()
    return values


def parse_dt(value: str | None) -> dt.datetime | None:
    if not value:
        return None
    text = value.replace("Z", "+00:00")
    parsed = dt.datetime.fromisoformat(text)
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=dt.timezone.utc)
    return parsed.astimezone(dt.timezone.utc)


def row_dt(row: dict[str, Any]) -> dt.datetime:
    if row.get("dt"):
        return parse_dt(str(row["dt"])) or dt.datetime.fromtimestamp(float(row.get("ts", 0)), dt.timezone.utc)
    return dt.datetime.fromtimestamp(float(row.get("ts", 0)), dt.timezone.utc)


def load_rows(path: Path) -> list[dict[str, Any]]:
    rows = []
    with path.open(encoding="utf-8", errors="replace") as f:
        for line_no, line in enumerate(f, 1):
            line = line.strip()
            if not line:
                continue
            try:
                row = json.loads(line)
            except Exception as exc:
                print(f"skip malformed line {line_no}: {exc}")
                continue
            if "pnl" not in row:
                continue
            rows.append(row)
    rows.sort(key=row_dt)
    return rows


def percentile(values: list[float], q: float) -> float:
    if not values:
        return 0.0
    xs = sorted(values)
    pos = (len(xs) - 1) * q
    lo = math.floor(pos)
    hi = math.ceil(pos)
    if lo == hi:
        return xs[lo]
    return xs[lo] * (hi - pos) + xs[hi] * (pos - lo)


def max_drawdown(pnls: Iterable[float]) -> float:
    equity = 0.0
    peak = 0.0
    max_dd = 0.0
    for pnl in pnls:
        equity += pnl
        peak = max(peak, equity)
        max_dd = min(max_dd, equity - peak)
    return max_dd


def profit_factor(pnls: list[float]) -> float:
    gross_profit = sum(x for x in pnls if x > 0)
    gross_loss = -sum(x for x in pnls if x < 0)
    if gross_loss == 0:
        return float("inf") if gross_profit > 0 else 0.0
    return gross_profit / gross_loss


def summarize(rows: list[dict[str, Any]], pnl_key: str) -> dict[str, Any]:
    pnls = [float(r[pnl_key]) for r in rows]
    wins = [x for x in pnls if x > 0]
    losses = [x for x in pnls if x < 0]
    n = len(pnls)
    avg = mean(pnls) if pnls else 0.0
    sd = pstdev(pnls) if len(pnls) > 1 else 0.0
    return {
        "trades": n,
        "wins": len(wins),
        "losses": len(losses),
        "win_rate": (len(wins) / n) if n else 0.0,
        "pnl": sum(pnls),
        "expectancy": avg,
        "median": median(pnls) if pnls else 0.0,
        "avg_win": mean(wins) if wins else 0.0,
        "avg_loss": mean(losses) if losses else 0.0,
        "profit_factor": profit_factor(pnls),
        "max_drawdown": max_drawdown(pnls),
        "std": sd,
        "sqn": (math.sqrt(n) * avg / sd) if n > 1 and sd > 0 else 0.0,
        "p05": percentile(pnls, 0.05),
        "p25": percentile(pnls, 0.25),
        "p75": percentile(pnls, 0.75),
        "p95": percentile(pnls, 0.95),
    }


def grouped(rows: list[dict[str, Any]], key_fn, pnl_key: str, min_trades: int = 1) -> dict[str, Any]:
    groups: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for row in rows:
        groups[str(key_fn(row))].append(row)
    return {
        key: summarize(group, pnl_key)
        for key, group in sorted(groups.items())
        if len(group) >= min_trades
    }


def add_cost_model(rows: list[dict[str, Any]], notional_usd: float, fee_bps: float, slippage_bps: float) -> None:
    round_turn_bps = 2.0 * (fee_bps + slippage_bps)
    cost = notional_usd * round_turn_bps / 10_000.0
    for row in rows:
        gross = float(row.get("pnl") or 0.0)
        row["gross_pnl"] = gross
        row["fee_slippage_cost"] = cost
        row["net_pnl_model"] = gross - cost


def markdown_report(report: dict[str, Any]) -> str:
    def fmt(v: Any) -> str:
        if isinstance(v, float):
            if math.isinf(v):
                return "inf"
            return f"{v:.4f}"
        return str(v)

    lines = [
        "# AMR Validation Replay",
        "",
        f"- Dataset: `{report['dataset']}`",
        f"- Rows used: `{report['rows_used']}`",
        f"- Fee bps/side: `{report['cost_model']['fee_bps']}`",
        f"- Slippage bps/side: `{report['cost_model']['slippage_bps']}`",
        f"- Notional USD/trade: `{report['cost_model']['notional_usd']}`",
        "",
        "## Summary",
        "",
        "| metric | gross | net_model |",
        "|---|---:|---:|",
    ]
    for key in ["trades", "win_rate", "pnl", "expectancy", "profit_factor", "max_drawdown", "sqn", "p05", "p95"]:
        lines.append(f"| {key} | {fmt(report['gross'][key])} | {fmt(report['net_model'][key])} |")

    lines += ["", "## Walk Split", ""]
    for name in ["in_sample", "out_of_sample"]:
        s = report[name]["net_model"]
        lines.append(
            f"- `{name}`: trades={s['trades']} pnl={fmt(s['pnl'])} exp={fmt(s['expectancy'])} "
            f"PF={fmt(s['profit_factor'])} WR={fmt(s['win_rate'])} maxDD={fmt(s['max_drawdown'])}"
        )

    lines += ["", "## Weakness Flags", ""]
    flags = report["weakness_flags"]
    for flag in flags:
        lines.append(f"- {flag}")
    return "\n".join(lines) + "\n"


def main() -> int:
    env = parse_env(ROOT / ".env")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dataset", default="training_dataset.jsonl")
    parser.add_argument("--out-dir", default="validation/reports")
    parser.add_argument("--fee-bps", type=float, default=float(env.get("VALIDATION_FEE_BPS", "4.0")))
    parser.add_argument("--slippage-bps", type=float, default=float(env.get("VALIDATION_SLIPPAGE_BPS", "2.0")))
    parser.add_argument("--notional-usd", type=float, default=float(env.get("AMR_SIZE_USD", env.get("TRADE_USD", "6.0"))))
    parser.add_argument("--strategy", default=None, help="Filter rows by strategy field.")
    parser.add_argument("--strategy-version", default=None, help="Filter rows by strategy_version field.")
    parser.add_argument("--since", default=None)
    parser.add_argument("--until", default=None)
    parser.add_argument("--split", type=float, default=0.70, help="Chronological in-sample fraction.")
    args = parser.parse_args()

    dataset_path = ROOT / args.dataset
    rows = load_rows(dataset_path)
    since = parse_dt(args.since)
    until = parse_dt(args.until)
    filtered = []
    for row in rows:
        t = row_dt(row)
        if since and t < since:
            continue
        if until and t > until:
            continue
        if args.strategy and row.get("strategy") != args.strategy:
            continue
        if args.strategy_version and row.get("strategy_version") != args.strategy_version:
            continue
        filtered.append(row)

    add_cost_model(filtered, args.notional_usd, args.fee_bps, args.slippage_bps)
    split_idx = max(0, min(len(filtered), int(len(filtered) * args.split)))
    ins = filtered[:split_idx]
    oos = filtered[split_idx:]

    net = summarize(filtered, "net_pnl_model")
    flags = []
    if net["trades"] < 100:
        flags.append("Sample is small; avoid drawing profitability conclusions.")
    if net["profit_factor"] < 1.1:
        flags.append("Net modeled profit factor is below 1.10.")
    if summarize(oos, "net_pnl_model")["profit_factor"] < summarize(ins, "net_pnl_model")["profit_factor"]:
        flags.append("Out-of-sample PF is worse than in-sample PF; possible overfit/regime decay.")
    if net["expectancy"] <= 0:
        flags.append("Net modeled expectancy is non-positive.")

    report = {
        "schema_version": 1,
        "created_at_utc": dt.datetime.now(dt.timezone.utc).replace(microsecond=0).isoformat(),
        "dataset": str(dataset_path),
        "rows_loaded": len(rows),
        "rows_used": len(filtered),
        "filters": {
            "strategy": args.strategy,
            "strategy_version": args.strategy_version,
            "since": args.since,
            "until": args.until,
            "split": args.split,
        },
        "cost_model": {
            "fee_bps": args.fee_bps,
            "slippage_bps": args.slippage_bps,
            "notional_usd": args.notional_usd,
            "round_turn_cost_usd": args.notional_usd * 2.0 * (args.fee_bps + args.slippage_bps) / 10_000.0,
        },
        "gross": summarize(filtered, "gross_pnl"),
        "net_model": net,
        "in_sample": {
            "rows": len(ins),
            "gross": summarize(ins, "gross_pnl"),
            "net_model": summarize(ins, "net_pnl_model"),
        },
        "out_of_sample": {
            "rows": len(oos),
            "gross": summarize(oos, "gross_pnl"),
            "net_model": summarize(oos, "net_pnl_model"),
        },
        "by_strategy": grouped(filtered, lambda r: r.get("strategy", "unknown"), "net_pnl_model", min_trades=5),
        "by_strategy_version": grouped(filtered, lambda r: r.get("strategy_version", "unknown"), "net_pnl_model", min_trades=5),
        "by_side": grouped(filtered, lambda r: r.get("side", "unknown"), "net_pnl_model", min_trades=5),
        "by_regime": grouped(filtered, lambda r: r.get("regime") or r.get("features", {}).get("trend", "unknown"), "net_pnl_model", min_trades=5),
        "by_symbol": grouped(filtered, lambda r: r.get("symbol", "unknown"), "net_pnl_model", min_trades=5),
        "weakness_flags": flags,
    }

    out_dir = ROOT / args.out_dir
    out_dir.mkdir(parents=True, exist_ok=True)
    stamp = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    json_path = out_dir / f"{stamp}_replay.json"
    md_path = out_dir / f"{stamp}_replay.md"
    json_path.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    md_path.write_text(markdown_report(report), encoding="utf-8")
    print(json_path)
    print(md_path)
    print(json.dumps({
        "rows_used": report["rows_used"],
        "gross": report["gross"],
        "net_model": report["net_model"],
        "oos_net": report["out_of_sample"]["net_model"],
        "flags": flags,
    }, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
