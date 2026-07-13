#!/usr/bin/env python3
"""Daily AMR production report from executed trades and shadow decisions."""

from __future__ import annotations

import argparse
import json
from collections import Counter, defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


ROOT = Path(__file__).resolve().parent
DATASET = ROOT / "training_dataset.jsonl"
SHADOW = ROOT / "amr_shadow_signals.jsonl"


def _load_jsonl(path: Path) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    if not path.exists():
        return rows
    with path.open("r", encoding="utf-8", errors="ignore") as f:
        for line in f:
            try:
                rows.append(json.loads(line))
            except Exception:
                continue
    return rows


def _date_of(row: dict[str, Any]) -> str:
    dt = str(row.get("dt") or "")
    return dt[:10]


def _stats(rows: list[dict[str, Any]]) -> dict[str, Any]:
    pnl = [float(r.get("pnl") or 0.0) for r in rows]
    wins = [v for v in pnl if v > 0]
    losses = [v for v in pnl if v < 0]
    gross_profit = sum(wins)
    gross_loss = -sum(losses)
    return {
        "trades": len(rows),
        "wins": len(wins),
        "losses": len(losses),
        "wr": (len(wins) / len(rows) * 100.0) if rows else 0.0,
        "pnl": sum(pnl),
        "pf": (gross_profit / gross_loss) if gross_loss else (99.0 if gross_profit else 0.0),
    }


def _first_float(*values: Any, default: float | None = None) -> float | None:
    for value in values:
        try:
            if value is not None and value != "":
                return float(value)
        except Exception:
            continue
    return default


def _score_bucket(row: dict[str, Any]) -> str:
    existing = row.get("score_bucket") or row.get("post_trade_review", {}).get("score_bucket")
    if existing and str(existing) != "unknown":
        return str(existing)
    features = row.get("features") if isinstance(row.get("features"), dict) else {}
    filters = row.get("filters_applied") if isinstance(row.get("filters_applied"), dict) else {}
    score = _first_float(
        filters.get("amr_score"),
        filters.get("score"),
        features.get("amr_score"),
        features.get("entry_score"),
        features.get("score"),
    )
    if score is None:
        return "unknown"
    if score < 70:
        return "<70"
    if score < 75:
        return "70-74"
    if score < 80:
        return "75-79"
    return "80+"


def _amr_regime(row: dict[str, Any]) -> str:
    filters = row.get("filters_applied") if isinstance(row.get("filters_applied"), dict) else {}
    features = row.get("features") if isinstance(row.get("features"), dict) else {}
    return str(filters.get("amr_regime") or features.get("amr_regime") or row.get("regime"))


def _stop_quality(row: dict[str, Any]) -> str:
    existing = row.get("stop_quality") or row.get("post_trade_review", {}).get("stop_quality")
    if existing:
        return str(existing)
    reason = str(row.get("exit_reason") or "").lower()
    pnl = float(row.get("pnl") or 0.0)
    pnl_r = float(row.get("pnl_r") or 0.0)
    hold_minutes = float(row.get("hold_minutes") or 0.0)
    if "no_protection" in reason or "no-sl" in reason or "no sl" in reason:
        return "no_protection_issue"
    if reason not in {"stop_loss", "exchange_sl_tp", "max_loss"}:
        return "not_stop_exit"
    if pnl >= 0:
        return "not_stop_exit"
    if pnl_r <= -1.35:
        return "too_wide_stop"
    if -0.75 < pnl_r < 0 and hold_minutes <= 45:
        return "liquidity_sweep"
    return "valid_stop"


def _trailing_quality(row: dict[str, Any]) -> str:
    existing = row.get("trailing_quality") or row.get("post_trade_review", {}).get("trailing_quality")
    if existing:
        return str(existing)
    if str(row.get("exit_reason") or "").lower() != "trailing":
        return "no_trail"
    pnl = float(row.get("pnl") or 0.0)
    pnl_r = float(row.get("pnl_r") or 0.0)
    if pnl < 0:
        return "trail_too_late"
    if pnl_r < 0.4:
        return "trail_too_early"
    if pnl_r >= 0.8:
        return "trail_good"
    return "trail_ok"


def _print_stats(title: str, rows: list[dict[str, Any]]) -> None:
    s = _stats(rows)
    print(
        f"{title}: trades={s['trades']} pnl={s['pnl']:.2f} "
        f"WR={s['wr']:.1f}% PF={s['pf']:.2f}"
    )


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", default=datetime.now(timezone.utc).date().isoformat())
    parser.add_argument("--version", default="")
    args = parser.parse_args()

    trades = [r for r in _load_jsonl(DATASET) if _date_of(r) == args.date and r.get("type") == "executed"]
    shadow = [r for r in _load_jsonl(SHADOW) if _date_of(r) == args.date]
    if args.version:
        trades = [r for r in trades if r.get("strategy_version") == args.version]
        shadow = [r for r in shadow if r.get("strategy_version") == args.version]

    amr_trades = [r for r in trades if r.get("strategy") == "AMR" or r.get("filters_applied", {}).get("strategy") == "AMR"]

    print(f"AMR Daily Report date={args.date} version={args.version or 'all'}")
    _print_stats("Executed AMR", amr_trades)
    print(f"Shadow decisions: {len(shadow)}")

    decisions = Counter(str(r.get("decision")) for r in shadow)
    reasons = Counter(str(r.get("reason")) for r in shadow)
    print("Decisions:", ", ".join(f"{k}={v}" for k, v in decisions.most_common()))
    print("Top reject/signal reasons:")
    for reason, count in reasons.most_common(12):
        print(f"  {count:5d}  {reason}")

    by_side: dict[str, list[dict[str, Any]]] = defaultdict(list)
    by_regime: dict[str, list[dict[str, Any]]] = defaultdict(list)
    by_score_bucket: dict[str, list[dict[str, Any]]] = defaultdict(list)
    by_stop_quality: dict[str, list[dict[str, Any]]] = defaultdict(list)
    by_trailing_quality: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for row in amr_trades:
        by_side[str(row.get("side"))].append(row)
        by_regime[_amr_regime(row)].append(row)
        by_score_bucket[_score_bucket(row)].append(row)
        by_stop_quality[_stop_quality(row)].append(row)
        by_trailing_quality[_trailing_quality(row)].append(row)

    if amr_trades:
        print("Executed by side:")
        for key, rows in sorted(by_side.items()):
            _print_stats(f"  {key}", rows)
        print("Executed by AMR regime:")
        for key, rows in sorted(by_regime.items()):
            _print_stats(f"  {key}", rows)
        print("Executed by score bucket:")
        for key in ["<70", "70-74", "75-79", "80+", "unknown"]:
            if key in by_score_bucket:
                _print_stats(f"  {key}", by_score_bucket[key])
        print("Executed by stop quality:")
        for key, rows in sorted(by_stop_quality.items()):
            _print_stats(f"  {key}", rows)
        print("Executed by trailing quality:")
        for key, rows in sorted(by_trailing_quality.items()):
            _print_stats(f"  {key}", rows)
        print("Recent trade review:")
        for row in amr_trades[-10:]:
            print(
                f"  {row.get('symbol')} {row.get('side')} "
                f"bucket={_score_bucket(row)} exit={row.get('exit_reason')} "
                f"pnl={float(row.get('pnl') or 0.0):.2f} "
                f"R={float(row.get('pnl_r') or 0.0):.2f} "
                f"stop={_stop_quality(row)} trail={_trailing_quality(row)}"
            )

    candidates = [
        r for r in shadow
        if r.get("side") and r.get("score") is not None and str(r.get("decision")) in {"REJECT", "SIGNAL"}
    ]
    if candidates:
        print("Top shadow candidates by score:")
        for r in sorted(candidates, key=lambda x: float(x.get("score") or 0), reverse=True)[:10]:
            print(
                f"  {r.get('symbol')} {r.get('side')} score={r.get('score')} "
                f"rvol={r.get('rvol')} adx={r.get('adx')} reason={r.get('reason')}"
            )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
