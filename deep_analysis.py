import pandas as pd
import numpy as np

# Load dataset
df = pd.read_csv('testnet_journal.csv', on_bad_lines='skip')
print(f"Total rows in dataset: {len(df)}")

df['net_pnl'] = pd.to_numeric(df['net_pnl'], errors='coerce')
df['gross_pnl'] = pd.to_numeric(df['gross_pnl'], errors='coerce')
df['entry_spread'] = pd.to_numeric(df['entry_spread'], errors='coerce')
df['mfe'] = pd.to_numeric(df['mfe'], errors='coerce')
df['mae'] = pd.to_numeric(df['mae'], errors='coerce')
df['duration_sec'] = pd.to_numeric(df['duration_sec'], errors='coerce')
df['fee_open'] = pd.to_numeric(df['fee_open'], errors='coerce')
df['fee_close'] = pd.to_numeric(df['fee_close'], errors='coerce')

df = df.dropna(subset=['net_pnl', 'gross_pnl'])

print(f"Total valid trades: {len(df)}")
wins = df[df['net_pnl'] > 0]
losses = df[df['net_pnl'] <= 0]
print(f"Win Rate: {len(wins) / len(df) * 100:.1f}%")
print(f"Total Net PnL: ${df['net_pnl'].sum():.4f}")
print(f"Total Gross PnL: ${df['gross_pnl'].sum():.4f}")
print(f"Total Fees: ${(df['fee_open'] + df['fee_close']).sum():.4f}")

print("\n--- PnL by Reason ---")
print(df.groupby('reason')['net_pnl'].agg(['count', 'sum', 'mean']))

print("\n--- Top 10 Worst Symbols ---")
sym_stats = df.groupby('symbol')['net_pnl'].agg(['count', 'sum']).sort_values('sum').head(10)
print(sym_stats)

print("\n--- Top 10 Best Symbols ---")
sym_stats_best = df.groupby('symbol')['net_pnl'].agg(['count', 'sum']).sort_values('sum', ascending=False).head(10)
print(sym_stats_best)

print("\n--- PnL by Entry Spread Magnitude ---")
df['abs_spread'] = df['entry_spread'].abs() * 100 # convert to percentage
try:
    df['spread_bin'] = pd.qcut(df['abs_spread'], q=5, duplicates='drop')
    print(df.groupby('spread_bin')['net_pnl'].agg(['count', 'sum', 'mean']))
except:
    pass

print("\n--- MFE / MAE Analysis ---")
print(f"Average MFE (Potential Win): ${df['mfe'].mean():.4f}")
print(f"Average MAE (Potential Loss): ${df['mae'].mean():.4f}")
print(f"Max MFE seen: ${df['mfe'].max():.4f}")
print(f"Min MAE seen: ${df['mae'].min():.4f}")

print("\n--- Duration Analysis ---")
try:
    df['duration_bin'] = pd.qcut(df['duration_sec'], q=5, duplicates='drop')
    print(df.groupby('duration_bin')['net_pnl'].agg(['count', 'sum', 'mean']))
except:
    pass

print("\n--- Strategy Fix Indicators ---")
if df['gross_pnl'].sum() > 0 and df['net_pnl'].sum() < 0:
    print("-> The strategy is GROSS PROFITABLE but loses money due to FEES. Fix: increase min_profit threshold or reduce trade frequency.")
timeouts = df[df['reason'] == 'timeout']
if len(timeouts) > 0 and timeouts['net_pnl'].sum() < 0:
    print(f"-> Timeouts are losing money (Total: ${timeouts['net_pnl'].sum():.2f}). Consider changing timeout duration or closing logic.")
sl_hits = df[df['reason'] == 'sl_hit']
if len(sl_hits) > 0 and sl_hits['mfe'].mean() > 0.01:
    print("-> SL hits had good positive excursions before hitting SL. Consider Trailing Stop Loss or wider SL.")
if len(sym_stats) > 0 and sym_stats['sum'].iloc[0] < -1.0:
    print("-> Certain pairs are highly toxic. Consider blacklisting them.")
