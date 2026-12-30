python - <<'PY'
import json, dekopon_subshell
total = 0
for number in (41, 42, 43, 44):
    r = dekopon_subshell.run("gh pr view %d -R acme/widgets --json number,state,additions" % number)
    if r.returncode != 0:
        raise RuntimeError((r.stdout + r.stderr)[-300:])
    total += json.loads(r.stdout)["number"]
print(total)
PY
