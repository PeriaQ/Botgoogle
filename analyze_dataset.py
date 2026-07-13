import pandas as pd
import numpy as np

df = pd.read_csv('testnet_journal.csv', on_bad_lines='skip')

# Remove any trades that have missing crucial fields
df = df.dropna(subset=['entry_price', 'exit_price', 'side', 'entry_spread'])

# Calculate the actual price change from entry to exit
# If LONG: exit/entry - 1
# If SHORT: entry/exit - 1 (or (entry-exit)/entry)
df['price_change'] = np.where(df['side'] == 'LONG', 
                              (df['exit_price'] - df['entry_price']) / df['entry_price'],
                              (df['entry_price'] - df['exit_price']) / df['entry_price'])

# Gross PnL without leverage (base 1 USD)
df['base_pnl'] = df['price_change']

# We can simulate reversing the trade:
df['reversed_pnl'] = -df['base_pnl']

print(f"Total trades: {len(df)}")
print(f"Original Strategy Base PnL (1x): {df['base_pnl'].sum():.4f}")
print(f"Reverse Strategy Base PnL (1x): {df['reversed_pnl'].sum():.4f}")

# Let's see if there are filters that make either strategy profitable.
# 1. Entry Spread magnitude
df['abs_spread'] = df['entry_spread'].abs()
try:
    df['spread_bucket'] = pd.qcut(df['abs_spread'], q=5, duplicates='drop')
    print("\n--- PnL by Absolute Entry Spread ---")
    print(df.groupby('spread_bucket')['base_pnl'].agg(['count', 'sum', 'mean']))
except:
    pass

# 2. Liquidity
if 'liquidity_usd' in df.columns:
    try:
        df['liq_bucket'] = pd.qcut(df['liquidity_usd'], q=5, duplicates='drop')
        print("\n--- PnL by Liquidity ---")
        print(df.groupby('liq_bucket')['base_pnl'].agg(['count', 'sum', 'mean']))
    except:
        pass

# 3. 24h Volume
if 'volume_24h' in df.columns:
    try:
        df['vol_bucket'] = pd.qcut(df['volume_24h'], q=5, duplicates='drop')
        print("\n--- PnL by 24h Volume ---")
        print(df.groupby('vol_bucket')['base_pnl'].agg(['count', 'sum', 'mean']))
    except:
        pass

# 4. Reason for exit
print("\n--- PnL by Exit Reason ---")
print(df.groupby('reason')['base_pnl'].agg(['count', 'sum', 'mean']))

# 5. Trend
if 'trend_1m' in df.columns:
    try:
        df['trend_bucket'] = pd.qcut(df['trend_1m'], q=5, duplicates='drop')
        print("\n--- PnL by 1m Trend ---")
        print(df.groupby('trend_bucket')['base_pnl'].agg(['count', 'sum', 'mean']))
    except:
        pass

