#!/usr/bin/env python3
import json
import os
import sys


def credential(request):
    if request["kind"] != "get":
        return {"Err": {"kind": "operation-not-supported"}}

    if request["operation"] == "read":
        # Cargo checks for a credential before packaging, when no checksum exists yet.
        token = "unused"
    elif request["operation"] == "publish":
        archive = f"{request['name']}-{request['vers']}.crate"
        if f"{request['cksum']}  {archive}" not in os.environ["VERIFIED_DIGESTS"].splitlines():
            return {"Err": {"kind": "other", "message": f"SHA-256 mismatch for {archive}"}}
        token = os.environ["CRATES_IO_TOKEN"]
    else:
        return {"Err": {"kind": "operation-not-supported"}}

    return {"Ok": {"kind": "get", "token": token, "cache": "never", "operation_independent": False}}


print('{"v":[1]}', flush=True)
for line in sys.stdin:
    print(json.dumps(credential(json.loads(line))), flush=True)
