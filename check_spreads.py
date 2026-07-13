import sqlite3
import os

# Change working directory to the script directory
os.chdir(os.path.dirname(os.path.abspath(__file__)))

db_path = "spreads.db"

if not os.path.exists(db_path):
    print(f"Error: Database {db_path} does not exist!")
    exit(1)

conn = sqlite3.connect(db_path)
cur = conn.cursor()

print("=== 1. Data Count & Time Range ===")
try:
    cur.execute("SELECT COUNT(*), MIN(ts), MAX(ts) FROM spreads;")
    total, ts_min, ts_max = cur.fetchone()
    if total:
        import datetime
        min_dt = datetime.datetime.fromtimestamp(ts_min).strftime('%Y-%m-%d %H:%M:%S')
        max_dt = datetime.datetime.fromtimestamp(ts_max).strftime('%Y-%m-%d %H:%M:%S')
        print(f"Total entries: {total}")
        print(f"Earliest:      {min_dt}")
        print(f"Latest:        {max_dt}")
    else:
        print("No entries in database.")
except Exception as e:
    print(f"Error: {e}")

print("\n=== 2. First 20 Spreads ===")
try:
    cur.execute("SELECT symbol, spread_pct*100, chain, dex_name, liquidity_usd FROM spreads ORDER BY ts LIMIT 20;")
    rows = cur.fetchall()
    print(f"{'Symbol':<14} {'Spread%':>8} {'Chain':<10} {'DEX':<12} {'Liquidity USD':>15}")
    print("-" * 65)
    for sym, pct, chain, dex, liq in rows:
        print(f"{sym:<14} {pct:>7.2f}% {chain:<10} {dex:<12} {liq:>15.0f}")
except Exception as e:
    print(f"Error: {e}")

print("\n=== 3. Closed Spreads Count (direction IS NOT NULL) ===")
try:
    cur.execute("SELECT COUNT(*) FROM spreads WHERE direction IS NOT NULL;")
    closed = cur.fetchone()[0]
    print(f"Closed spreads count: {closed}")
except Exception as e:
    print(f"Error: {e}")

conn.close()
