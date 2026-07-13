import re

log_lines = []
try:
    with open('bot.log', 'r', encoding='utf-8') as f:
        log_lines = f.readlines()
except Exception:
    pass

trades = []
current_pnl = {}

for line in log_lines:
    if "2026-07-01 17:41" in line:
        pass # Start here implicitly because we only match recent lines with PnL
        
    m = re.search(r'\[DEX MONITOR\] (\w+) \| .*PnL=\$([-\d.]+)', line)
    if m:
        sym, pnl = m.groups()
        current_pnl[sym] = float(pnl)
        
    if "РЕАЛЬНО ЗАКРЫТО НА БИРЖЕ" in line:
        m2 = re.search(r'РЕАЛЬНО ЗАКРЫТО НА БИРЖЕ (\w+)', line)
        if m2:
            sym = m2.group(1)
            # Find the last known PnL for this symbol
            if sym in current_pnl:
                trades.append((sym, current_pnl[sym], line.strip()))
                del current_pnl[sym]

print(f"Total trades parsed for PnL: {len(trades)}")
total = 0
for sym, pnl, line in trades:
    print(f"{sym}: ${pnl} -> {line}")
    total += pnl
print(f"Total Gross PnL: ${total:.4f}")
print(f"Total Net PnL (w/ fees): ${total - len(trades)*0.025:.4f}")
