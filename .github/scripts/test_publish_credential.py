import json
import os
from pathlib import Path
import subprocess
import unittest


PROVIDER = Path(__file__).with_name("publish-credential.py")


class PublishCredentialTests(unittest.TestCase):
    def test_only_the_verified_archive_gets_the_credential_even_on_retry(self):
        read = {"v": 1, "kind": "get", "operation": "read"}
        publish = dict(read, operation="publish", name="example", vers="1.0.0", cksum="a" * 64)
        requests = [
            read,
            publish,
            dict(publish, cksum="b" * 64),
            dict(publish, name="other"),
            dict(publish, vers="1.0.1"),
        ]
        result = subprocess.run(
            [PROVIDER, "--cargo-plugin"],
            env={
                **os.environ,
                "VERIFIED_DIGESTS": f"{'a' * 64}  example-1.0.0.crate\n{'b' * 64}  other-1.0.0.crate",
                "CRATES_IO_TOKEN": "fixture",
            },
            input="".join(json.dumps(request) + "\n" for request in requests),
            text=True,
            capture_output=True,
            check=True,
        )
        hello, preflight, matched, *refused = map(json.loads, result.stdout.splitlines())
        self.assertEqual(hello, {"v": [1]})
        self.assertNotEqual(preflight["Ok"]["token"], "fixture")
        self.assertEqual(preflight["Ok"]["cache"], "never")
        self.assertEqual(matched["Ok"]["token"], "fixture")
        self.assertEqual(matched["Ok"]["cache"], "never")
        for request, response in zip(requests[2:], refused, strict=True):
            self.assertEqual(response["Err"]["kind"], "other")
            self.assertIn(request["name"], response["Err"]["message"])
            self.assertNotIn("fixture", str(response))


if __name__ == "__main__":
    unittest.main()
