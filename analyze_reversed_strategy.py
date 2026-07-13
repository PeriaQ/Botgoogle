import re
from collections import defaultdict

# Parse bot.log from 2026-07-01 17:41:00 to end
# We need to extract SL hits, timeout_loss, trailing_tp, timeout_profit, spread_closed
# Format of lines:
# 2026-07-01 16:39:33,856 INFO: [DEX] ✅ РЕАЛЬНО ЗАКРЫТО НА БИРЖЕ PENGUUSDT (причина=sl_hit)
# 2026-07-01 16:28:42,776 INFO: [DEX] Закрыто в трекере PUMPUSDT причина=sl_hit
# 2026-07-01 16:20:47,572 INFO: [DEX] 📈 TRAILING TP WETUSDT: peak=$0.1044 now=$0.0308 (callback 50%)
# 2026-07-01 16:20:47,572 INFO: [DEX] ⏰ ТАЙМАУТ УБЫТОК MELANIAUSDT, PnL=$-0.1234, закрываем
# 2026-07-01 16:20:47,572 INFO: [DEX] Спред сошёлся WIFUSDT: -0.0001 (profit=$0.0512)

# Note: for REVERSE_STRATEGY, margin is still $5, leverage is 5x, SL is 1.0% ($0.25).

log_lines = []
try:
    with open('bot.log', 'r', encoding='utf-8') as f:
        log_lines = f.readlines()
except Exception as e:
    print(f"Error reading bot.log: {e}")
    exit(1)

filtered = []
start_parsing = False
for line in log_lines:
    if "2026-07-01 17:41:02" in line:  # The exact restart time
        start_parsing = True
    if start_parsing:
        filtered.append(line)

trades = []

for line in filtered:
    if "TRAILING TP" in line:
        m = re.search(r'TRAILING TP (\w+): peak=\$([-\d.]+) now=\$([-\d.]+)', line)
        if m:
            sym, peak, pnl = m.groups()
            trades.append({'symbol': sym, 'reason': 'trailing_tp', 'pnl': float(pnl)})
            
    elif "ТАЙМАУТ УБЫТОК" in line:
        m = re.search(r'ТАЙМАУТ УБЫТОК (\w+), PnL=\$([-\d.]+)', line)
        if m:
            sym, pnl = m.groups()
            trades.append({'symbol': sym, 'reason': 'timeout_loss', 'pnl': float(pnl)})
            
    elif "ТАЙМАУТ ПРОФИТ" in line:
        m = re.search(r'ТАЙМАУТ ПРОФИТ (\w+), PnL=\$([-\d.]+)', line)
        if m:
            sym, pnl = m.groups()
            trades.append({'symbol': sym, 'reason': 'timeout_profit', 'pnl': float(pnl)})
            
    elif "Спред сошёлся" in line:
        m = re.search(r'Спред сошёлся (\w+): .* \(profit=\$([-\d.]+)\)', line)
        if m:
            sym, pnl = m.groups()
            trades.append({'symbol': sym, 'reason': 'spread_closed', 'pnl': float(pnl)})
            
    elif "РЕАЛЬНО ЗАКРЫТО НА БИРЖЕ" in line and "sl_hit" in line:
        m = re.search(r'РЕАЛЬНО ЗАКРЫТО НА БИРЖЕ (\w+)', line)
        if m:
            sym = m.group(1)
            trades.append({'symbol': sym, 'reason': 'sl_hit', 'pnl': -0.25}) # 1% SL on $25 notional = $0.25

print(f"Trades found after 17:41: {len(trades)}")
if not trades:
    print("No trades found.")
    exit(0)

wins = [t for t in trades if t['pnl'] > 0]
losses = [t for t in trades if t['pnl'] <= 0]
win_rate = len(wins) / len(trades) * 100

total_gross = sum(t['pnl'] for t in trades)
total_fees = len(trades) * 0.025 # $25 notional * 0.1% fee = $0.025 per trade (open+close total is actually 0.1% approx if limit/market mix, let's just say 0.025)
total_net = total_gross - total_fees

print(f"Win Rate: {win_rate:.1f}% ({len(wins)}W / {len(losses)}L)")
print(f"Total Gross PnL: ${total_gross:.4f}")
print(f"Total Net PnL (estimated with fees): ${total_net:.4f}")

reasons = defaultdict(lambda: {'count': 0, 'pnl': 0.0})
for t in trades:
    r = t['reason']
    reasons[r]['count'] += 1
    reasons[r]['pnl'] += t['pnl']

for r, data in reasons.items():
    print(f"{r}: {data['count']} trades, Gross PnL: ${data['pnl']:.4f}")
