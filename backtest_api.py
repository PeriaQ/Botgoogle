# Backtest API for WebUI
# This module provides helper functions to read backtest files for the dashboard.
import json
from pathlib import Path
from datetime import datetime, timezone

def read_backtest_equity_log(file_path, limit=60, hours=None):
    rows = []
    try:
        if Path(file_path).exists():
            with open(file_path, encoding="utf-8") as f:
                lines = f.readlines()
            selected = lines[-limit:] if limit > 0 else lines
            cutoff = datetime.now(timezone.utc).timestamp() - hours * 3600 if hours else None
            for line in selected:
                try:
                    row = json.loads(line.strip())
                    if cutoff:
                        try:
                            ts = datetime.fromisoformat(row.get("ts", "")).timestamp()
                            if ts < cutoff:
                                continue
                        except Exception:
                            pass
                    rows.append(row)
                except Exception:
                    pass
    except Exception:
        pass
    return rows

def read_backtest_trades(file_path, limit=1000):
    rows = []
    try:
        if Path(file_path).exists():
            with open(file_path, encoding="utf-8") as f:
                for line in f:
                    if not line.strip():
                        continue
                    try:
                        row = json.loads(line)
                        rows.append(row)
                        if limit and len(rows) >= limit:
                            break
                    except Exception:
                        pass
    except Exception:
        pass
    return rows
