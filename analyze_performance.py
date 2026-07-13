import json
from collections import defaultdict

supported_symbols = [
    "SOL/USDT:USDT", "XRP/USDT:USDT", "DOGE/USDT:USDT", "BNB/USDT:USDT", "ADA/USDT:USDT",
    "1000PEPE/USDT:USDT", "AVAX/USDT:USDT", "LINK/USDT:USDT", "DOT/USDT:USDT", "TAO/USDT:USDT",
    "HYPE/USDT:USDT", "TRX/USDT:USDT", "SUI/USDT:USDT", "TON/USDT:USDT", "WIF/USDT:USDT",
    "NEAR/USDT:USDT", "APT/USDT:USDT", "OP/USDT:USDT", "ARB/USDT:USDT", "INJ/USDT:USDT",
    "BTC/USDT:USDT", "ETH/USDT:USDT", "MON/USDT:USDT", "XLM/USDT:USDT", "UNI/USDT:USDT",
    "ENA/USDT:USDT", "ONDO/USDT:USDT", "ASTER/USDT:USDT", "SEI/USDT:USDT", "1000SHIB/USDT:USDT",
    "CAKE/USDT:USDT", "IOTA/USDT:USDT", "ZEN/USDT:USDT", "DASH/USDT:USDT", "ATOM/USDT:USDT",
    "KAVA/USDT:USDT", "DYDX/USDT:USDT", "JUP/USDT:USDT", "TRB/USDT:USDT", "CHZ/USDT:USDT",
    "RONIN/USDT:USDT", "AAVE/USDT:USDT"
]

current_smc_symbols = [
    "BNB/USDT:USDT", "TON/USDT:USDT", "BTC/USDT:USDT", "ETH/USDT:USDT",
    "NEAR/USDT:USDT", "SUI/USDT:USDT", "XLM/USDT:USDT", "XRP/USDT:USDT",
    "SOL/USDT:USDT", "AAVE/USDT:USDT"
]

performance = defaultdict(lambda: {"trades": 0, "wins": 0, "losses": 0, "pnl": 0.0})

with open("training_dataset.jsonl", "r") as f:
    for line in f:
        try:
            data = json.loads(line)
            symbol = data.get("symbol")
            if symbol and symbol in supported_symbols:
                performance[symbol]["trades"] += 1
                if data.get("outcome") == "WIN":
                    performance[symbol]["wins"] += 1
                elif data.get("outcome") == "LOSS":
                    performance[symbol]["losses"] += 1
                performance[symbol]["pnl"] += data.get("pnl", 0.0)
        except:
            continue

candidates = []
for symbol, stats in performance.items():
    if symbol not in current_smc_symbols:
        candidates.append((symbol, stats))

candidates.sort(key=lambda x: x[1]["pnl"], reverse=True)

print("--- CANDIDATES ---")
for sym, stats in candidates:
    print(f"{sym}: Trades={stats['trades']}, W/L={stats['wins']}/{stats['losses']}, NetPnL={stats['pnl']:.4f}")

current_stats = []
for sym in current_smc_symbols:
    stats = performance.get(sym, {"trades": 0, "wins": 0, "losses": 0, "pnl": 0.0})
    current_stats.append((sym, stats))

print("\n--- CURRENT SMC STATS ---")
for sym, stats in current_stats:
    print(f"{sym}: Trades={stats['trades']}, W/L={stats['wins']}/{stats['losses']}, NetPnL={stats['pnl']:.4f}")
