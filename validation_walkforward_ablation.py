#!/usr/bin/env python3
"""Walk-forward ablation over recorded trades.

For each ablation hypothesis:
1. Measure impact on chronological in-sample.
2. Measure the same exclusion on out-of-sample.
3. Rank hypotheses that improve both samples, or flag likely overfit.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import math
from pathlib import Path
from typing import Any

from validation_ablation import (
    ROOT,
    apply_ablation,
    build_static_tests,
    filter_rows,
    symbol_tests,
)
from validation_replay import add_cost_model, load_rows, parse_env, summarize


def fmt(value: Any) -> str:
    if isinstance(value, float):
        if math.isinf(value):
            return "inf"
        return f"{value:.4f}"
    return str(value)


def stability_label(ins_delta: float, oos_delta: float, min_oos_delta: float) -> str:
    if ins_delta > 0 and oos_delta > min_oos_delta:
        return "stable_candidate"
    if ins_delta > 0 and oos_delta <= 0:
        return "overfit_candidate"
    if ins_delta <= 0 and oos_delta > min_oos_delta:
        return "oos_only"
    return "weak"


def markdown(report: dict[str, Any]) -> str:
    lines = [
        "# AMR Walk-Forward Ablation",
        "",
        f"- Dataset: `{report['dataset']}`",
        f"- Rows used: `{report['rows_used']}`",
        f"- Split: `{report['split']}`",
        f"- In-sample rows: `{report['in_sample_rows']}`",
        f"- Out-of-sample rows: `{report['out_of_sample_rows']}`",
        "",
        "## Baselines",
        "",
        "| sample | trades | pnl | PF | expectancy | maxDD |",
        "|---|---:|---:|---:|---:|---:|",
    ]
    for sample in ["in_sample", "out_of_sample"]:
        s = report["baseline"][sample]
        lines.append(
            f"| {sample} | {s['trades']} | {fmt(s['pnl'])} | {fmt(s['profit_factor'])} | "
            f"{fmt(s['expectancy'])} | {fmt(s['max_drawdown'])} |"
        )

    lines += [
        "",
        "## Stable Candidates",
        "",
        "| test | removed IS/OOS | IS pnl delta | OOS pnl delta | OOS PF | label |",
        "|---|---:|---:|---:|---:|---|",
    ]
    for item in report["stable_candidates"][:25]:
        lines.append(
            f"| {item['name']} | {item['in_sample']['removed_trades']}/{item['out_of_sample']['removed_trades']} | "
            f"{fmt(item['in_sample']['delta']['pnl'])} | {fmt(item['out_of_sample']['delta']['pnl'])} | "
            f"{fmt(item['out_of_sample']['kept']['profit_factor'])} | {item['label']} |"
        )

    lines += [
        "",
        "## Overfit Candidates",
        "",
        "| test | IS pnl delta | OOS pnl delta | IS PF | OOS PF |",
        "|---|---:|---:|---:|---:|",
    ]
    for item in report["overfit_candidates"][:25]:
        lines.append(
            f"| {item['name']} | {fmt(item['in_sample']['delta']['pnl'])} | "
            f"{fmt(item['out_of_sample']['delta']['pnl'])} | "
            f"{fmt(item['in_sample']['kept']['profit_factor'])} | "
            f"{fmt(item['out_of_sample']['kept']['profit_factor'])} |"
        )

    lines += [
        "",
        "## Notes",
        "",
        "- This still uses recorded trades, not candle-level re-simulation.",
        "- A stable candidate is a hypothesis for future validation, not an automatic live-rule change.",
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
    parser.add_argument("--split", type=float, default=0.70)
    parser.add_argument("--min-removed", type=int, default=5)
    parser.add_argument("--min-symbol-trades", type=int, default=8)
    parser.add_argument("--min-oos-delta", type=float, default=0.0)
    args = parser.parse_args()

    rows = load_rows(ROOT / args.dataset)
    rows = filter_rows(rows, args.strategy, args.strategy_version, args.since, args.until)
    add_cost_model(rows, args.notional_usd, args.fee_bps, args.slippage_bps)

    split_idx = max(0, min(len(rows), int(len(rows) * args.split)))
    ins = rows[:split_idx]
    oos = rows[split_idx:]
    ins_baseline = summarize(ins, "net_pnl_model")
    oos_baseline = summarize(oos, "net_pnl_model")

    tests = build_static_tests()
    tests.update(symbol_tests(rows, args.min_symbol_trades))

    results = []
    for name, predicate in tests.items():
        ins_item = apply_ablation(name, ins, predicate, ins_baseline)
        oos_item = apply_ablation(name, oos, predicate, oos_baseline)
        if ins_item["removed_trades"] < args.min_removed and oos_item["removed_trades"] < args.min_removed:
            continue
        label = stability_label(ins_item["delta"]["pnl"], oos_item["delta"]["pnl"], args.min_oos_delta)
        results.append({
            "name": name,
            "label": label,
            "in_sample": ins_item,
            "out_of_sample": oos_item,
            "score": (
                min(ins_item["delta"]["pnl"], oos_item["delta"]["pnl"])
                + 0.25 * oos_item["delta"]["pnl"]
            ),
        })

    stable = sorted(
        [x for x in results if x["label"] == "stable_candidate"],
        key=lambda x: x["score"],
        reverse=True,
    )
    overfit = sorted(
        [x for x in results if x["label"] == "overfit_candidate"],
        key=lambda x: x["in_sample"]["delta"]["pnl"] - x["out_of_sample"]["delta"]["pnl"],
        reverse=True,
    )
    report = {
        "schema_version": 1,
        "created_at_utc": dt.datetime.now(dt.timezone.utc).replace(microsecond=0).isoformat(),
        "dataset": str(ROOT / args.dataset),
        "rows_used": len(rows),
        "split": args.split,
        "in_sample_rows": len(ins),
        "out_of_sample_rows": len(oos),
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
        "baseline": {
            "in_sample": ins_baseline,
            "out_of_sample": oos_baseline,
        },
        "results": results,
        "stable_candidates": stable,
        "overfit_candidates": overfit,
    }

    out_dir = ROOT / args.out_dir
    out_dir.mkdir(parents=True, exist_ok=True)
    stamp = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    scope = args.strategy or "all"
    safe_scope = "".join(ch if ch.isalnum() or ch in "._-" else "_" for ch in scope)
    json_path = out_dir / f"{stamp}_{safe_scope}_walkforward_ablation.json"
    md_path = out_dir / f"{stamp}_{safe_scope}_walkforward_ablation.md"
    json_path.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    md_path.write_text(markdown(report), encoding="utf-8")
    print(json_path)
    print(md_path)
    print(json.dumps({
        "rows_used": len(rows),
        "baseline": report["baseline"],
        "stable_candidates": [
            {
                "name": x["name"],
                "is_delta": x["in_sample"]["delta"]["pnl"],
                "oos_delta": x["out_of_sample"]["delta"]["pnl"],
                "oos_pf": x["out_of_sample"]["kept"]["profit_factor"],
            }
            for x in stable[:10]
        ],
        "overfit_candidates": [
            {
                "name": x["name"],
                "is_delta": x["in_sample"]["delta"]["pnl"],
                "oos_delta": x["out_of_sample"]["delta"]["pnl"],
            }
            for x in overfit[:10]
        ],
    }, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
