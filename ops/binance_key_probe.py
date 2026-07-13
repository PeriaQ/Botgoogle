#!/usr/bin/env python3
from __future__ import annotations

import hashlib
import hmac
import json
import sys
import time
import urllib.parse
import urllib.request
from pathlib import Path


def read_env(path: Path) -> dict[str, str]:
    env: dict[str, str] = {}
    for raw in path.read_text(encoding="utf-8", errors="replace").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        env[key.strip()] = value.strip().strip('"').strip("'")
    return env


def request(url: str, headers: dict[str, str] | None = None) -> tuple[int, str]:
    req = urllib.request.Request(url, headers=headers or {})
    try:
        with urllib.request.urlopen(req, timeout=12) as resp:
            return resp.status, resp.read().decode("utf-8", errors="replace")[:600]
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read().decode("utf-8", errors="replace")[:600]
    except Exception as exc:
        return 0, f"{type(exc).__name__}: {exc}"


def signed_futures_get(path: str, api_key: str, api_secret: str) -> tuple[int, str]:
    params = {
        "timestamp": str(int(time.time() * 1000)),
        "recvWindow": "10000",
    }
    query = urllib.parse.urlencode(params)
    sig = hmac.new(api_secret.encode(), query.encode(), hashlib.sha256).hexdigest()
    url = f"https://fapi.binance.com{path}?{query}&signature={sig}"
    return request(url, {"X-MBX-APIKEY": api_key})


def main() -> int:
    env_path = Path(sys.argv[1] if len(sys.argv) > 1 else ".env")
    env = read_env(env_path)
    api_key = env.get("API_KEY", "")
    api_secret = env.get("API_SECRET", "")
    print(f"env={env_path}")
    print(f"api_key_prefix={api_key[:8]}... len={len(api_key)}")
    print(f"use_testnet={env.get('USE_TESTNET', '')} testnet={env.get('TESTNET', '')}")
    status, body = request("https://fapi.binance.com/fapi/v1/time")
    print(f"public_fapi_time status={status} body={body[:160]}")
    status, body = signed_futures_get("/fapi/v2/balance", api_key, api_secret)
    print(f"signed_fapi_balance status={status} body={body[:300]}")
    status, body = signed_futures_get("/fapi/v2/account", api_key, api_secret)
    print(f"signed_fapi_account status={status} body={body[:300]}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
