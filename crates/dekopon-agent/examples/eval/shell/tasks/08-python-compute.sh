python - <<'PY'
import json, re
rows = [{"id": i, "name": "widget %d" % (i * 7919 % 1000), "price": i % 97} for i in range(1500)]
text = json.dumps(rows)
hits = [r for r in json.loads(text) if re.search(r"widget \d*7$", r["name"])]
print(len(hits), sum(r["price"] for r in hits))
PY
