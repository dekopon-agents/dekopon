import json
import os
from pathlib import Path
import subprocess
import tempfile
import textwrap
import unittest
from io import BytesIO
from unittest.mock import patch
from urllib.error import HTTPError, URLError

from daily_crates import PLAN, daily_tag


WORKFLOW = Path(__file__).resolve().parents[1] / "workflows/release.yml"
DAILY = "You have published too many versions of this crate in the last 24 hours"
PUBLISH_CORE = "cargo publish --locked --no-verify -p dekopon-core"
PUBLISH_DEPENDENT = "cargo publish --locked --no-verify -p dekopon-concurrency"
FAKES = r"""
curl() {
  local url="${!#}"
  case "$url" in
    https://crates.io/api/v1/crates/*/1.2.3)
      local crate="${url%/*}"
      echo "check ${crate##*/}" >> calls
      if [[ ${crate##*/} == dekopon-core ]]; then echo "$CORE_STATUS"; else echo 404; fi ;;
    https://index.crates.io/*)
      echo "index ${url##*/}" >> calls
      if [[ -f lag ]]; then
        rm lag
        echo '{"vers":"1.2.2"}'
      else
        echo '{"vers":"1.2.3"}'
      fi ;;
    *) return 1 ;;
  esac
}
cargo() {
  echo "cargo $*" >> calls
  if [[ -f refusal ]]; then
    cat refusal >&2
    rm refusal
    return 101
  fi
}
sleep() { echo "sleep $*" >> calls; }
"""


class DailyCratesTests(unittest.TestCase):
    def setUp(self):
        self.plan = PLAN.read_text()
        self.releases = [
            dict(tagName="v1.2.2", isDraft=False, publishedAt="2026-01-01T10:00:00Z"),
            dict(tagName="v1.2.4", isDraft=True, publishedAt=None),
            dict(tagName="dekopon-chart-1.2.3", isDraft=False, publishedAt="2026-01-03T10:00:00Z"),
            dict(tagName="v1.2.3", isDraft=False, publishedAt="2026-01-02T10:00:00Z"),
        ]
        self.checked = []

    def select(self, missing=(), error=None):
        def registry(request, timeout):
            if error:
                raise error
            crate = request.full_url.split("/")[-1]
            self.assertEqual(request.full_url, f"https://index.crates.io/de/ko/{crate}")
            self.checked.append(crate)
            index = b'{"vers":"1.2.0"}\n'
            if crate not in missing:
                index += b'{"vers":"1.2.3"}\n'
            return BytesIO(index)

        with (
            patch("daily_crates.gh", side_effect=[json.dumps(self.releases), self.plan]) as gh,
            patch("daily_crates.urlopen", registry),
        ):
            tag = daily_tag()
            self.assertTrue(gh.call_args.args[-1].endswith("release-crates.txt?ref=v1.2.3"))
            return tag

    def test_only_newest_published_core_release_is_considered_across_gaps(self):
        self.assertEqual(self.select(missing=self.plan.splitlines()), "v1.2.3")

    def test_without_a_published_core_release_there_is_nothing_to_check(self):
        with patch("daily_crates.gh", return_value=json.dumps(self.releases[1:3])):
            self.assertEqual(daily_tag(), "")

    def test_complete_plan_skips_even_when_older_releases_are_missing(self):
        self.assertEqual(self.select(), "")
        names = [name for name in self.plan.splitlines() if name.startswith("dekopon-")]
        self.assertCountEqual(self.checked, names)

    def test_published_sdk_does_not_hide_a_missing_broker(self):
        self.assertEqual(self.select(missing=["dekopon-broker"]), "v1.2.3")

    def test_pre_change_plan_is_skipped_before_contacting_the_registry(self):
        self.plan += "dekopon-agent\n"
        self.assertEqual(self.select(), "")
        self.assertEqual(self.checked, [])

    def test_registry_failures_are_not_missing_versions(self):
        unavailable = HTTPError("https://index.crates.io", 503, "unavailable", {}, BytesIO())
        self.addCleanup(unavailable.close)
        for error in [URLError("unreachable"), unavailable]:
            with self.subTest(error=error), self.assertRaises(type(error)) as raised:
                self.select(error=error)
            self.assertIs(raised.exception, error)


class PublishCratesTests(unittest.TestCase):
    def publish(self, refusal="", *, core_status=404, lag=False):
        step = WORKFLOW.read_text().split("      - name: Publish in dependency order\n")[1]
        body = textwrap.dedent(step.split("        run: |\n", 1)[1].split("\n      - ", 1)[0])
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "crates").write_text("dekopon-core\ndekopon-concurrency\n")
            if refusal:
                (root / "refusal").write_text(refusal + "\n")
            if lag:
                (root / "lag").touch()
            result = subprocess.run(
                ["bash", "-c", FAKES + body],
                cwd=root,
                env={
                    "PATH": os.environ["PATH"],
                    "RUNNER_TEMP": directory,
                    "TMPDIR": directory,
                    "RELEASE_TAG": "v1.2.3",
                    "CORE_STATUS": str(core_status),
                },
                text=True,
                capture_output=True,
                timeout=10,
            )
            return result, (root / "calls").read_text().splitlines()

    def test_daily_limit_stops_before_retry_or_dependent(self):
        result, calls = self.publish(f"got 429 Too Many Requests\n  {DAILY}")
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(calls, ["check dekopon-core", PUBLISH_CORE])
        for detail in (
            "dekopon-core 1.2.3", "Too many versions", "last 24 hours",
            "When the limit clears", "dispatch Release from main", "tag=v1.2.3", "publish_to_crates=true",
        ):
            self.assertIn(detail, result.stderr)
        self.assertNotIn("retrying", result.stdout)

    def test_transient_limits_retry_then_wait_for_index_before_dependent(self):
        for hint, delay in [("after Mon, 01 Jan 2024 00:00:00 GMT", 5), ("", 610)]:
            with self.subTest(hint=hint):
                result, calls = self.publish(f"429 Too Many Requests {hint}", lag=True)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertEqual(calls, [
                    "check dekopon-core",
                    PUBLISH_CORE,
                    f"sleep {delay}",
                    PUBLISH_CORE,
                    "index dekopon-core",
                    "sleep 10",
                    "index dekopon-core",
                    "check dekopon-concurrency",
                    PUBLISH_DEPENDENT,
                    "index dekopon-concurrency",
                ])

    def test_forbidden_stops_without_retry(self):
        result, calls = self.publish("403 Forbidden")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("403 Forbidden", result.stdout)
        self.assertNotIn("24 hours", result.stderr)
        self.assertEqual(calls, ["check dekopon-core", PUBLISH_CORE])

    def test_recovery_skips_only_published_versions(self):
        result, calls = self.publish(core_status=200)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(calls, [
            "check dekopon-core", "check dekopon-concurrency", PUBLISH_DEPENDENT, "index dekopon-concurrency",
        ])


if __name__ == "__main__":
    unittest.main()
