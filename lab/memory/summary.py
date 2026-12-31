import json
import os
import re
import sys
from pathlib import Path

import report

results = Path(os.environ['RUNNER_TEMP']) / 'memory-lab-results'
lines = ['| Scenario | Label | Exit code | Reason | Candidate SHA | UID separation |',
         '|---|---|---|---|---|---|']
failed = os.environ['PREPARED'] != 'success'
if failed:
    lines.append('| setup | infrastructure | 5 | input, fetch or runner setup failed; see log | '
                 + os.environ['CANDIDATE'] + ' | unavailable |')
else:
    names = dict.fromkeys(os.environ['SCENARIOS'].replace(',', ' ').split())
    for name in names:
        codefile = results / (name + '.code')
        code = int(codefile.read_text()) if codefile.exists() else 5
        logfile = results / (name + '.log')
        log = logfile.read_text(errors='replace') if logfile.exists() else ''
        reasons = re.findall(r'^lab: ([^\n]+)', log, re.M)
        reason = reasons[-1] if reasons else 'infrastructure: scenario did not finish'
        separation = 'unavailable'
        directories = re.findall(r'^run directory: (.+)$', log, re.M)
        if directories:
            meta = Path(directories[-1]) / 'meta.json'
            try:
                separation = json.loads(meta.read_text())['uids']['separation']
            except (OSError, ValueError, KeyError, TypeError) as error:
                print(f'{name}: cannot read UID separation from {meta}: {error}', file=sys.stderr)
        label = report.LABELS[name]
        failed |= (label == 'required' and code != 0) or code in (2, 3, 4, 5)
        reason = reason.replace('|', '/').replace('\r', ' ')
        lines.append(f'| {name} | {label} | {code} | {reason} | '
                     f'{os.environ["CANDIDATE"]} | {separation} |')
with open(os.environ['GITHUB_STEP_SUMMARY'], 'a') as out:
    out.write('\n'.join(lines) + '\n')
sys.exit(1 if failed else 0)
