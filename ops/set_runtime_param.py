#!/usr/bin/env python3
"""Update one runtime setting in .env and bot_settings.json with backups."""

from __future__ import annotations

import json
import sys
from datetime import datetime, timezone
from pathlib import Path


def backup(path: Path, stamp: str) -> None:
    if path.exists():
        path.with_name(f"{path.name}.bak.{stamp}").write_bytes(path.read_bytes())


def update_env(path: Path, key: str, value: str) -> bool:
    lines = path.read_text(encoding="utf-8", errors="replace").splitlines()
    changed = False
    seen = False
    out: list[str] = []
    for line in lines:
        stripped = line.strip()
        if stripped and not stripped.startswith("#") and stripped.split("=", 1)[0].strip() == key:
            out.append(f"{key}={value}")
            changed = changed or line != f"{key}={value}"
            seen = True
        else:
            out.append(line)
    if not seen:
        out.append(f"{key}={value}")
        changed = True
    if changed:
        path.write_text("\n".join(out) + "\n", encoding="utf-8")
    return changed


def update_json(path: Path, key: str, value: str) -> bool:
    data = json.loads(path.read_text(encoding="utf-8"))
    old = data.get(key)
    data[key] = value
    changed = old != value
    if changed:
        path.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    return changed


def main() -> int:
    if len(sys.argv) != 4:
        print("usage: set_runtime_param.py ROOT KEY VALUE", file=sys.stderr)
        return 2
    root = Path(sys.argv[1]).resolve()
    key = sys.argv[2]
    value = sys.argv[3]
    env_path = root / ".env"
    json_path = root / "bot_settings.json"
    stamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    backup(env_path, stamp)
    backup(json_path, stamp)
    env_changed = update_env(env_path, key, value)
    json_changed = update_json(json_path, key, value)
    print(json.dumps({
        "key": key,
        "value": value,
        "env_changed": env_changed,
        "json_changed": json_changed,
        "backup_stamp": stamp,
    }, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
