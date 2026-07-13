#!/usr/bin/env python3
"""
Walk-Forward Parameter Optimizer for AMR v9
==========================================
Optimizes parameters like min_score, OBI thresholds, and tick_delta limits
using Walk-Forward validation (Train: 3-4 weeks, Test: 1 week)
minimizing overfitting by targeting Expectancy and Profit Factor.
"""

import json
import os
import datetime
from typing import List, Dict, Any, Tuple
import numpy as np

DATASET_FILE = "/home/ubuntu/bot/training_dataset.jsonl"

def load_trades(filepath: str) -> List[Dict[str, Any]]:
    trades = []
    if not os.path.exists(filepath):
        print(f"Error: dataset file {filepath} not found.")
        return []
    with open(filepath, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            try:
                t = json.loads(line)
                if "outcome" in t and "pnl" in t:
                    # Parse timestamp
                    ts = t.get("ts")
                    if ts:
                        t["parsed_time"] = datetime.datetime.fromtimestamp(float(ts), tz=datetime.timezone.utc)
                        trades.append(t)
            except Exception as e:
                pass
    # Sort trades by timestamp
    trades.sort(key=lambda x: x["ts"])
    return trades

def calculate_metrics(trades: List[Dict[str, Any]]) -> Dict[str, Any]:
    if not trades:
        return {"count": 0, "winrate": 0.0, "expectancy": 0.0, "profit_factor": 0.0, "total_pnl": 0.0}
    
    pnls = [float(t["pnl"]) for t in trades]
    wins = [p for p in pnls if p > 0]
    losses = [p for p in pnls if p <= 0]
    
    winrate = len(wins) / len(trades)
    avg_win = np.mean(wins) if wins else 0.0
    avg_loss = abs(np.mean(losses)) if losses else 0.0
    
    expectancy = (winrate * avg_win) - ((1 - winrate) * avg_loss)
    profit_factor = sum(wins) / abs(sum(losses)) if losses and sum(losses) != 0 else float("inf")
    
    return {
        "count": len(trades),
        "winrate": winrate,
        "expectancy": expectancy,
        "profit_factor": profit_factor,
        "total_pnl": sum(pnls)
    }

def filter_trade(t: Dict[str, Any], params: Dict[str, Any]) -> bool:
    features = t.get("features", {})
    side = t.get("side")
    score = float(t.get("entry_score") or features.get("amr_score") or 0.0)
    
    # 1. Min Score check
    if score < params["min_score"]:
        return False
        
    # 2. OBI checks
    obi = float(features.get("obi", 0.0) or 0.0)
    if side == "LONG" and obi < params["obi_long_min"]:
        return False
    if side == "SHORT" and obi > params["obi_short_max"]:
        return False
        
    # 3. tick_delta checks
    td = float(features.get("tick_delta", 0.0) or 0.0)
    if side == "LONG" and td < params["tick_delta_long_min"]:
        return False
    if side == "SHORT" and td > params["tick_delta_short_max"]:
        return False
        
    # 4. RVOL checks
    rvol = float(features.get("rvol", 1.0) or 1.0)
    if side == "SHORT" and rvol < params["bear_rvol_min"]:
        return False
        
    # 5. Disable continuation entries if requested
    entry_type = features.get("amr_entry_type", "")
    if params["disable_continuation"] and "continuation" in entry_type:
        return False
        
    return True

def run_grid_search(trades: List[Dict[str, Any]], grid: List[Dict[str, Any]]) -> Tuple[Dict[str, Any], Dict[str, Any]]:
    best_params = None
    best_expectancy = -float("inf")
    best_metrics = {}
    
    for params in grid:
        filtered = [t for t in trades if filter_trade(t, params)]
        # Require at least a baseline number of trades to avoid tiny-sample overfitting
        if len(filtered) < max(5, len(trades) * 0.1):
            continue
        m = calculate_metrics(filtered)
        if m["expectancy"] > best_expectancy:
            best_expectancy = m["expectancy"]
            best_params = params
            best_metrics = m
            
    return best_params, best_metrics

def generate_grid() -> List[Dict[str, Any]]:
    grid = []
    # Grid of candidate parameters
    for min_score in [60, 65, 70]:
        for obi_long_min in [-0.2, 0.0, 0.1]:
            for tick_delta_long_min in [-0.2, 0.0, 0.1]:
                for bear_rvol_min in [0.8, 1.0, 1.2, 1.4]:
                    for disable_continuation in [True, False]:
                        grid.append({
                            "min_score": min_score,
                            "obi_long_min": obi_long_min,
                            "obi_short_max": 0.4, # baseline short max
                            "tick_delta_long_min": tick_delta_long_min,
                            "tick_delta_short_max": 0.4,
                            "bear_rvol_min": bear_rvol_min,
                            "disable_continuation": disable_continuation
                        })
    return grid

def main():
    print("====================================================")
    print("          Walk-Forward Parameter Optimizer          ")
    print("====================================================")
    trades = load_trades(DATASET_FILE)
    if not trades:
        return
        
    start_time = trades[0]["parsed_time"]
    end_time = trades[-1]["parsed_time"]
    total_days = (end_time - start_time).days
    print(f"Loaded {len(trades)} trades spanning {total_days} days.")
    print(f"Start: {start_time.strftime('%Y-%m-%d')} | End: {end_time.strftime('%Y-%m-%d')}")
    
    # Define Walk-Forward Windows dynamically based on available data
    if total_days < 10:
        print("Notice: Short dataset detected. Scaling down window sizes.")
        train_window_days = 2
        test_window_days = 1
        step_days = 1
    else:
        train_window_days = 7
        test_window_days = 2
        step_days = 2
    
    grid = generate_grid()
    print(f"Generated search space size: {len(grid)} parameter sets.\n")
    
    current_start = start_time
    window_count = 1
    
    while current_start + datetime.timedelta(days=train_window_days + test_window_days) <= end_time:
        train_end = current_start + datetime.timedelta(days=train_window_days)
        test_end = train_end + datetime.timedelta(days=test_window_days)
        
        train_trades = [t for t in trades if current_start <= t["parsed_time"] < train_end]
        test_trades = [t for t in trades if train_end <= t["parsed_time"] < test_end]
        
        print(f"--- Window #{window_count} ---")
        print(f"  Train: {current_start.strftime('%m/%d')} to {train_end.strftime('%m/%d')} ({len(train_trades)} trades)")
        print(f"  Test:  {train_end.strftime('%m/%d')} to {test_end.strftime('%m/%d')} ({len(test_trades)} trades)")
        
        if not train_trades or not test_trades:
            print("  Skipping: insufficient trades in this window.")
            current_start += datetime.timedelta(days=step_days)
            window_count += 1
            continue
            
        # Optimize on Train
        best_p, train_m = run_grid_search(train_trades, grid)
        
        if best_p:
            # Evaluate on Test
            test_filtered = [t for t in test_trades if filter_trade(t, best_p)]
            test_m = calculate_metrics(test_filtered)
            
            print(f"  Optimal parameters found:")
            print(f"    - min_score: {best_p['min_score']} | OBI long min: {best_p['obi_long_min']}")
            print(f"    - tick_delta long min: {best_p['tick_delta_long_min']} | bear RVOL min: {best_p['bear_rvol_min']}")
            print(f"    - disable_continuation: {best_p['disable_continuation']}")
            # Check for small sample warnings
            train_warn = " ⚠️ [WARN: n < 20]" if train_m['count'] < 20 else ""
            test_warn = " ⚠️ [WARN: n < 20]" if test_m['count'] < 20 else ""
            
            print(f"  Performance:")
            print(f"    - Train Expectancy: {train_m['expectancy']:.4f} | PF: {train_m['profit_factor']:.2f} | Trades: {train_m['count']}{train_warn}")
            print(f"    - Test Expectancy:  {test_m['expectancy']:.4f} | PF: {test_m['profit_factor']:.2f} | Trades: {test_m['count']}{test_warn} (Raw Test Trades: {len(test_trades)})")
        else:
            print("  No optimal parameters found (insufficient sample size).")
            
        current_start += datetime.timedelta(days=step_days)
        window_count += 1
        print()

if __name__ == "__main__":
    main()
