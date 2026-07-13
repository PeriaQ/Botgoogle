#!/usr/bin/env python3
from __future__ import annotations

import hashlib
import sys
from pathlib import Path


def read_env(path: Path) -> dict[str, str]:
    data: dict[str, str] = {}
    for raw in path.read_text(encoding="utf-8", errors="replace").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        data[key.strip()] = value.strip().strip('"').strip("'")
    return data


def mask(value: str, head: int = 8, tail: int = 4) -> str:
    if not value:
        return "<empty>"
    if len(value) <= head + tail:
        return f"{value[:2]}...len={len(value)}"
    return f"{value[:head]}...{value[-tail:]} len={len(value)} sha256={hashlib.sha256(value.encode()).hexdigest()[:12]}"


def main() -> int:
    path = Path(sys.argv[1] if len(sys.argv) > 1 else ".env")
    env = read_env(path)
    for key in [
        "API_KEY",
        "API_SECRET",
        "USE_TESTNET",
        "TESTNET",
        "WEBUI_HOST",
        "WEBUI_PORT",
        "RUST_EXEC_PY_PROTO_DIR",
        "AMR_LONG_MAX_TREND_VWAP_DIST",
        "AMR_NON_CORE_MIN_SCORE",
        "AMR_CONTINUATION_MIN_SCORE",
    ]:
        value = env.get(key, "")
        if "SECRET" in key:
            print(f"{key}={mask(value, 4, 4)}")
        elif "KEY" in key:
            print(f"{key}={mask(value, 8, 4)}")
        else:
            print(f"{key}={value}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
