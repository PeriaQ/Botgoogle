import pandas as pd
import numpy as np

# Load dataset
df = pd.read_csv('testnet_journal.csv', on_bad_lines='skip')

# Convert timestamp to datetime and make tz-naive
df['timestamp'] = pd.to_datetime(df['timestamp']).dt.tz_localize(None)

# Get current time and filter last 12 hours
now = pd.Timestamp.utcnow().tz_localize(None)
cutoff_time = now - pd.Timedelta(hours=12)
df_recent = df[df['timestamp'] >= cutoff_time].copy()

# Drop rows with missing crucial fields
df_recent = df_recent.dropna(subset=['entry_price', 'exit_price', 'side', 'entry_spread'])
df_recent['abs_spread'] = df_recent['entry_spread'].abs()
df_recent['duration_sec'] = pd.to_numeric(df_recent['duration_sec'], errors='coerce')

print('=== RECENT 12H TRADES ANALYSIS ===')
print(f'Total recent trades: {len(df_recent)}')

if len(df_recent) > 0:
    wins = df_recent[df_recent["net_pnl"] > 0]
    print(f'Win Rate: {len(wins) / len(df_recent) * 100:.1f}%')
    print(f'Total Net PnL: ${df_recent["net_pnl"].sum():.4f}')
    print(f'Total Gross PnL: ${df_recent["gross_pnl"].sum():.4f}')
    print(f'Total Fees: ${(df_recent["fee_open"] + df_recent["fee_close"]).sum():.4f}')
    
    print('\n=== BY REASON ===')
    print(df_recent.groupby('reason')['net_pnl'].agg(['count', 'sum', 'mean']))
    
    print('\n=== DURATION ===')
    print(f'Mean: {df_recent["duration_sec"].mean():.1f}s')
    print(f'Median: {df_recent["duration_sec"].median():.1f}s')
    
    # Let's see TP and SL hits
    print('\n=== TRADE OUTCOMES (tp_hit vs sl_hit vs others) ===')
    tp = df_recent[df_recent['reason'] == 'tp_hit']
    sl = df_recent[df_recent['reason'].isin(['sl_hit', 'spread_closed'])]
    timeout = df_recent[df_recent['reason'] == 'timeout']
    
    print(f"TP hits: {len(tp)} (avg gross PnL: ${tp['gross_pnl'].mean():.4f})")
    print(f"SL hits: {len(sl)} (avg gross PnL: ${sl['gross_pnl'].mean():.4f})")
    print(f"Timeouts: {len(timeout)} (avg gross PnL: ${timeout['gross_pnl'].mean():.4f})")
    
    print('\n=== INDIVIDUAL TRADES ===')
    # Print the last 10 trades to see what happened
    print(df_recent[['timestamp', 'symbol', 'side', 'reason', 'duration_sec', 'entry_spread', 'exit_spread', 'gross_pnl', 'net_pnl']].tail(10))
    
    print('\n=== SYMBOLS TRADED ===')
    print(df_recent['symbol'].value_counts())
    
else:
    print("No trades in the last 12 hours.")
