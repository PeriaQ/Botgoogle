import json

buckets = [
    ("SUI", "LONG", "SIDEWAYS"),
    ("XLM", "LONG", "SIDEWAYS"),
    ("SUI", "SHORT", "SIDEWAYS"),
    ("XLM", "SHORT", "SIDEWAYS"),
    ("SUI", "LONG", "BULLISH"),
    ("XLM", "LONG", "BULLISH"),
]

results = {b: {"count": 0, "wins": 0, "losses": 0, "pnl": 0.0} for b in buckets}

with open("training_dataset.jsonl", "r") as f:
    for line in f:
        data = json.loads(line)
        symbol = data["symbol"].split("/")[0]
        side = data["side"]
        trend = data["features"].get("trend")
        key = (symbol, side, trend)
        
        if key in results:
            results[key]["count"] += 1
            if data["outcome"] == "WIN":
                results[key]["wins"] += 1
            elif data["outcome"] == "LOSS":
                results[key]["losses"] += 1
            results[key]["pnl"] += data.get("pnl", 0.0)

for b in buckets:
    res = results[b]
    print(f"Bucket: {' '.join(b)}")
    print(f"  Count: {res['count']}, Wins: {res['wins']}, Losses: {res['losses']}, Net PnL: {res['pnl']:.4f}")
