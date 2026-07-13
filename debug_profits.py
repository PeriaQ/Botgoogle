import re

log_lines = []
try:
    with open('bot.log', 'r', encoding='utf-8') as f:
        log_lines = f.readlines()
except Exception as e:
    pass

filtered = []
start_parsing = False
for line in log_lines:
    if "2026-07-01 17:41" in line:
        start_parsing = True
    if start_parsing:
        filtered.append(line)

trades = []
for line in filtered:
    if "Спред сошёлся" in line:
        m = re.search(r'Спред сошёлся (\w+): .* \(profit=\$([-\d.]+)\)', line)
        if m:
            sym, pnl = m.groups()
            trades.append(float(pnl))
    elif "tp_hit" in line and "Спред" not in line:
        # Check if there is a tp_hit log that gives PnL
        pass

print("Profits from spread_closed:")
print(trades)
print(f"Total: ${sum(trades):.4f}")
