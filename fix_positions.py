import json
f = "/home/vpiro/bot/positions_state.json"
with open(f) as fh:
    data = json.load(fh)
fixed = 0
for sym, pos in data.items():
    if pos.get("sl", 0.0) == 0.0 and pos.get("tp", 0.0) == 0.0 and not pos.get("_reconciled"):
        pos["_reconciled"] = True
        fixed += 1
        print(f"Marked {sym} as _reconciled (no SL/TP)")
with open(f, "w") as fh:
    json.dump(data, fh, indent=2)
print(f"Done, fixed {fixed} positions")
