#!/usr/bin/env python3
"""Ablation tests over recorded trades.

This is not a candle-level backtest. It answers a narrower question:
"If this class of historical trades had been filtered out, how would the
recorded distribution have changed after modeled fees/slippage?"
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import math
from pathlib import Path
from typing import Any, Callable

from validation_replay import (
    ROOT,
    add_cost_model,
    load_rows,
    parse_dt,
    parse_env,
    row_dt,
    summarize,
)


Predicate = Callable[[dict[str, Any]], bool]


def feature(row: dict[str, Any], key: str, default: Any = None) -> Any:
    features = row.get("features")
    if isinstance(features, dict) and key in features:
        return features[key]
    filters = row.get("filters_applied")
    if isinstance(filters, dict) and key in filters:
        return filters[key]
    return row.get(key, default)


def as_float(value: Any, default: float = 0.0) -> float:
    try:
        if value is None:
            return default
        return float(value)
    except Exception:
        return default


def side(row: dict[str, Any]) -> str:
    return str(row.get("side") or "").upper()


def regime(row: dict[str, Any]) -> str:
    return str(row.get("regime") or feature(row, "amr_regime") or feature(row, "trend") or "unknown")


def build_static_tests() -> dict[str, Predicate]:
    return {
        "exclude_LONG": lambda r: side(r) == "LONG",
        "exclude_SHORT": lambda r: side(r) == "SHORT",
        "exclude_SIDEWAYS": lambda r: regime(r) == "SIDEWAYS",
        "exclude_BULLISH": lambda r: regime(r) in {"BULLISH", "STRONG_BULLISH", "TREND_BULL"},
        "exclude_BEARISH": lambda r: regime(r) in {"BEARISH", "STRONG_BEARISH", "TREND_BEAR"},
        "exclude_LONG_rsi_htf_gt_60": lambda r: side(r) == "LONG" and as_float(feature(r, "rsi_htf"), 50.0) > 60.0,
        "exclude_SHORT_rsi_htf_lt_40": lambda r: side(r) == "SHORT" and as_float(feature(r, "rsi_htf"), 50.0) < 40.0,
        "exclude_LONG_above_vwap": lambda r: side(r) == "LONG" and bool(feature(r, "above_vwap", False)),
        "exclude_SHORT_below_vwap": lambda r: side(r) == "SHORT" and not bool(feature(r, "above_vwap", True)),
        "exclude_tick_delta_contra": lambda r: (
            (side(r) == "LONG" and as_float(feature(r, "tick_delta"), 0.0) < -0.2)
            or (side(r) == "SHORT" and as_float(feature(r, "tick_delta"), 0.0) > 0.2)
        ),
        "exclude_rvol_lt_0_8": lambda r: as_float(feature(r, "rvol"), 1.0) < 0.8,
        "exclude_rvol_lt_1_0": lambda r: as_float(feature(r, "rvol"), 1.0) < 1.0,
        "exclude_atr_zscore_lt_minus_1": lambda r: as_float(feature(r, "atr_zscore"), 0.0) < -1.0,
        "exclude_atr_zscore_gt_2": lambda r: as_float(feature(r, "atr_zscore"), 0.0) > 2.0,
        "exclude_bad_long_hours_00_06_13_14": lambda r: (
            side(r) == "LONG" and int(as_float(feature(r, "hour_utc"), -1)) in {0, 6, 13, 14}
        ),
        "exclude_score_lt_67": lambda r: as_float(feature(r, "entry_score", feature(r, "amr_score")), 100.0) < 67.0,
        "exclude_rr_lt_1_3": lambda r: 0.0 < as_float(feature(r, "rr_ratio"), 0.0) < 1.3,
    }


def filter_rows(
    rows: list[dict[str, Any]],
    strategy: str | None,
    strategy_version: str | None,
    since: str | None,
    until: str | None,
) -> list[dict[str, Any]]:
    since_dt = parse_dt(since)
    until_dt = parse_dt(until)
    out = []
    for row in rows:
        t = row_dt(row)
        if since_dt and t < since_dt:
            continue
        if until_dt and t > until_dt:
            continue
        if strategy and row.get("strategy") != strategy:
            continue
        if strategy_version and row.get("strategy_version") != strategy_version:
            continue
        out.append(row)
    return out


def apply_ablation(
    name: str,
    rows: list[dict[str, Any]],
    predicate: Predicate,
    baseline: dict[str, Any],
) -> dict[str, Any]:
    removed = [row for row in rows if predicate(row)]
    kept = [row for row in rows if not predicate(row)]
    summary = summarize(kept, "net_pnl_model")
    removed_summary = summarize(removed, "net_pnl_model")
    return {
        "name": name,
        "removed_trades": len(removed),
        "kept_trades": len(kept),
        "kept": summary,
        "removed": removed_summary,
        "delta": {
            "pnl": summary["pnl"] - baseline["pnl"],
            "expectancy": summary["expectancy"] - baseline["expectancy"],
            "profit_factor": summary["profit_factor"] - baseline["profit_factor"],
            "max_drawdown": summary["max_drawdown"] - baseline["max_drawdown"],
            "trades": summary["trades"] - baseline["trades"],
        },
    }


def symbol_tests(rows: list[dict[str, Any]], min_trades: int) -> dict[str, Predicate]:
    counts: dict[str, int] = {}
    for row in rows:
        sym = str(row.get("symbol", "unknown"))
        counts[sym] = counts.get(sym, 0) + 1
    return {
        f"exclude_symbol_{sym.replace('/', '_').replace(':', '_')}": (lambda r, s=sym: r.get("symbol") == s)
        for sym, count in counts.items()
        if count >= min_trades
    }


def fmt(value: Any) -> str:
    if isinstance(value, float):
        if math.isinf(value):
            return "inf"
        return f"{value:.4f}"
    return str(value)


def markdown(report: dict[str, Any]) -> str:
    lines = [
        "# AMR Ablation Report",
        "",
        f"- Dataset: `{report['dataset']}`",
        f"- Rows used: `{report['rows_used']}`",
        f"- Baseline net PnL: `{fmt(report['baseline']['pnl'])}`",
        f"- Baseline net PF: `{fmt(report['baseline']['profit_factor'])}`",
        f"- Baseline net expectancy: `{fmt(report['baseline']['expectancy'])}`",
        "",
        "## Best Exclusions By Net PnL Delta",
        "",
        "| test | removed | pnl delta | kept pnl | kept PF | kept exp | kept maxDD |",
        "|---|---:|---:|---:|---:|---:|---:|",
    ]
    for item in report["best_by_pnl"][:20]:
        kept = item["kept"]
        delta = item["delta"]
        lines.append(
            f"| {item['name']} | {item['removed_trades']} | {fmt(delta['pnl'])} | "
            f"{fmt(kept['pnl'])} | {fmt(kept['profit_factor'])} | {fmt(kept['expectancy'])} | {fmt(kept['max_drawdown'])} |"
        )
    lines += [
        "",
        "## Worst Exclusions By Net PnL Delta",
        "",
        "| test | removed | pnl delta | kept pnl | kept PF | kept exp |",
        "|---|---:|---:|---:|---:|---:|",
    ]
    for item in report["worst_by_pnl"][:15]:
        kept = item["kept"]
        delta = item["delta"]
        lines.append(
            f"| {item['name']} | {item['removed_trades']} | {fmt(delta['pnl'])} | "
            f"{fmt(kept['pnl'])} | {fmt(kept['profit_factor'])} | {fmt(kept['expectancy'])} |"
        )
    lines += [
        "",
        "## Interpretation Notes",
        "",
        "- Positive delta means excluding that slice would have improved historical modeled net PnL.",
        "- This is hypothesis generation, not proof. Use walk-forward and future data before changing live logic.",
    ]
    return "\n".join(lines) + "\n"


def main() -> int:
    env = parse_env(ROOT / ".env")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dataset", default="training_dataset.jsonl")
    parser.add_argument("--out-dir", default="validation/reports")
    parser.add_argument("--fee-bps", type=float, default=float(env.get("VALIDATION_FEE_BPS", "4.0")))
    parser.add_argument("--slippage-bps", type=float, default=float(env.get("VALIDATION_SLIPPAGE_BPS", "2.0")))
    parser.add_argument("--notional-usd", type=float, default=float(env.get("AMR_SIZE_USD", env.get("TRADE_USD", "6.0"))))
    parser.add_argument("--strategy", default=None)
    parser.add_argument("--strategy-version", default=None)
    parser.add_argument("--since", default=None)
    parser.add_argument("--until", default=None)
    parser.add_argument("--min-symbol-trades", type=int, default=8)
    parser.add_argument("--min-removed", type=int, default=5)
    args = parser.parse_args()

    rows = load_rows(ROOT / args.dataset)
    rows = filter_rows(rows, args.strategy, args.strategy_version, args.since, args.until)
    add_cost_model(rows, args.notional_usd, args.fee_bps, args.slippage_bps)
    baseline = summarize(rows, "net_pnl_model")

    tests = build_static_tests()
    tests.update(symbol_tests(rows, args.min_symbol_trades))

    results = []
    for name, predicate in tests.items():
        item = apply_ablation(name, rows, predicate, baseline)
        if item["removed_trades"] >= args.min_removed and item["kept_trades"] > 0:
            results.append(item)

    best = sorted(results, key=lambda x: x["delta"]["pnl"], reverse=True)
    worst = sorted(results, key=lambda x: x["delta"]["pnl"])
    report = {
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
            "since": args.since,
            "until": args.until,
        },
        "baseline": baseline,
        "results": results,
        "best_by_pnl": best,
        "worst_by_pnl": worst,
    }

    out_dir = ROOT / args.out_dir
    out_dir.mkdir(parents=True, exist_ok=True)
    stamp = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    scope_parts = []
    if args.strategy:
        scope_parts.append(args.strategy)
    if args.strategy_version:
        scope_parts.append(args.strategy_version)
    scope = "_".join(scope_parts) if scope_parts else "all"
    safe_scope = "".join(ch if ch.isalnum() or ch in "._-" else "_" for ch in scope)
    json_path = out_dir / f"{stamp}_{safe_scope}_ablation.json"
    md_path = out_dir / f"{stamp}_{safe_scope}_ablation.md"
    json_path.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    md_path.write_text(markdown(report), encoding="utf-8")
    print(json_path)
    print(md_path)
    print(json.dumps({
        "rows_used": len(rows),
        "baseline": baseline,
        "best_by_pnl": [
            {
                "name": x["name"],
                "removed": x["removed_trades"],
                "pnl_delta": x["delta"]["pnl"],
                "kept_pnl": x["kept"]["pnl"],
                "kept_pf": x["kept"]["profit_factor"],
            }
            for x in best[:10]
        ],
    }, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
