import json
from collections import defaultdict

with open("training_dataset.jsonl") as f:
    records = [json.loads(l) for l in f if l.strip()]

shorts = [r for r in records if r.get("side") == "SHORT"]
print(f"Всего SHORT сделок: {len(shorts)}")

buckets = defaultdict(lambda: {"WIN": 0, "LOSS": 0})
for r in shorts:
    f = r["features"]
    macd = f.get("macd_hist", 0)
    delta = f.get("tick_delta", 0)
    key = f"macd>0={'yes' if macd>0 else 'no'} delta>=0={'yes' if delta>=0 else 'no'}"
    buckets[key][r["outcome"]] += 1

for k, v in sorted(buckets.items()):
    total = v["WIN"] + v["LOSS"]
    wr = v["WIN"] / total * 100 if total else 0
    print(f"  {k}: WIN={v['WIN']} LOSS={v['LOSS']} WR={wr:.0f}%")
