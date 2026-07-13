#!/usr/bin/env python3
"""Freeze the current trading strategy as a validation baseline."""

from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import os
from pathlib import Path


ROOT = Path(__file__).resolve().parent
CORE_FILES = [
    "trading_bot_v9_amr.py",
    "trading_bot_v8_3.py",
    "entry_detector.py",
    "scoring_engine.py",
    "risk_manager_v3.py",
    "amr_decision.py",
    "engine_context.py",
    "strategy_contract.py",
]
PARAM_PREFIXES = (
    "AMR_",
    "ENTRY_DETECTOR_",
    "EMA_RETEST_",
    "MIN_RR_",
    "MIN_SL_",
    "DAILY_",
    "MAX_DRAWDOWN_",
    "DEPOSIT_",
    "USE_TESTNET",
)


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


def sha256_file(path: Path) -> str | None:
    if not path.exists():
        return None
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--name", default=None, help="Baseline name. Defaults to AMR_STRATEGY_VERSION.")
    parser.add_argument("--out-dir", default="validation/baselines")
    args = parser.parse_args()

    env = parse_env(ROOT / ".env")
    strategy_version = env.get("AMR_STRATEGY_VERSION", "unknown")
    name = args.name or strategy_version
    now = dt.datetime.now(dt.timezone.utc).replace(microsecond=0)

    params = {
        key: env[key]
        for key in sorted(env)
        if key.startswith(PARAM_PREFIXES)
    }
    files = {
        rel: {
            "sha256": sha256_file(ROOT / rel),
            "bytes": (ROOT / rel).stat().st_size if (ROOT / rel).exists() else None,
        }
        for rel in CORE_FILES
    }
    baseline = {
        "schema_version": 1,
        "created_at_utc": now.isoformat(),
        "name": name,
        "strategy_version": strategy_version,
        "description": "Frozen AMR baseline for statistical validation.",
        "core_files": files,
        "params": params,
        "notes": [
            "Use this artifact as the immutable config/code reference for replay, walk-forward, and ablation reports.",
            "Do not infer profitability from this snapshot alone; it only identifies what was tested.",
        ],
    }

    out_dir = ROOT / args.out_dir
    out_dir.mkdir(parents=True, exist_ok=True)
    safe_name = "".join(ch if ch.isalnum() or ch in "._-" else "_" for ch in name)
    out_path = out_dir / f"{now.strftime('%Y%m%dT%H%M%SZ')}_{safe_name}.json"
    out_path.write_text(json.dumps(baseline, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(out_path)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
