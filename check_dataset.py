import json
types = {}
outcomes = {}
with open('training_dataset.jsonl') as f:
    for line in f:
        try:
            r = json.loads(line)
            t = r.get('type', 'no_type')
            types[t] = types.get(t, 0) + 1
            o = r.get('outcome', 'no_outcome')
            outcomes[o] = outcomes.get(o, 0) + 1
        except: pass
print("=== BY TYPE ===")
for k,v in sorted(types.items()): print(f"  {k}: {v}")
print("=== BY OUTCOME ===")
for k,v in sorted(outcomes.items()): print(f"  {k}: {v}")
