#!/usr/bin/env python3
"""Tests for semver_floor.py using only the Python standard library."""

import subprocess
import tempfile
import textwrap
import unittest
from pathlib import Path

import semver_floor as floor

CONFIG = "crates/dekopon-gatewayd/src/config.rs"
CONTROL = "crates/dekopon-gatewayd/src/control.rs"
OTHER_CONFIG = "crates/dekopon-brokerd/src/config.rs"
WORKFLOW = Path(__file__).resolve().parents[1] / "workflows" / "semver-floor.yml"

BASE_CONFIG = """
use serde::Deserialize;

use crate::control::{self, ControlConfig as Control};

// A comment with a brace { and "quote".
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct GatewaydConfig {
    pub catalog_path: PathBuf,
    #[serde(default, rename = "extraCABundles")]
    pub extra_ca_bundles: Vec<PathBuf>,
    pub transports: Vec<TransportConfig>,
    #[serde(default)]
    pub broker: Option<BrokerConfig>,
    #[serde(skip)]
    pub cache: Cache,
    pub note: Cow<'static, str>,
    pub control_api: Option<Control>,
    #[serde(default, rename = "oldKey", deserialize_with = "refuse_old_key")]
    _retired_old_key: (),
    pub verifier_key: Option<serde::de::IgnoredAny>,
}

/* block comment } */
#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct BrokerConfig {
    pub socket_path: Option<PathBuf>,
    #[serde(alias = "uid")]
    pub server_uid: Option<u32>,
}

#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase", rename_all_fields = "camelCase")]
pub enum TransportConfig {
    SlackSocketMode { name: String, bot_token_env: String },
    Local { socket_path: PathBuf },
}

#[derive(Deserialize)]
pub struct Unreachable {
    pub dropped_later: bool,
}
"""

BASE_CONTROL = """
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ControlConfig {
    pub jwks_uri: String,
}
"""

# Another crate's types with the same names, unreachable from the gateway's root.
BASE_OTHER_CONFIG = """
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ControlConfig {
    pub jwks_uri: String,
    pub private_key: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BrokerConfig {
    pub socket_path: Option<PathBuf>,
    pub max_live_spools: u32,
}
"""


class Repo:
    def __init__(self, root: Path) -> None:
        self.root = root
        self.git("init", "-q", "-b", "main")
        self.git("config", "user.email", "test@example.invalid")
        self.git("config", "user.name", "test")

    def git(self, *args: str) -> str:
        return subprocess.run(
            ["git", "-C", str(self.root), *args],
            check=True,
            capture_output=True,
            text=True,
        ).stdout

    def write(self, path: str, text: str) -> None:
        file = self.root / path
        file.parent.mkdir(parents=True, exist_ok=True)
        file.write_text(textwrap.dedent(text))

    def remove(self, path: str) -> None:
        (self.root / path).unlink()

    def commit(self, tag: str | None = None) -> None:
        self.git("add", "-A")
        self.git("commit", "-q", "--allow-empty", "-m", "change")
        if tag:
            self.git("tag", tag)


class SemverFloorTests(unittest.TestCase):
    def setUp(self) -> None:
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.repo = Repo(Path(directory.name))
        self.repo.write(
            floor.STORE_SCHEMA_SOURCE,
            "Step { to: SchemaVersion(1), sql: \"\" },\nStep {\n    to: SchemaVersion(4),\n",
        )
        self.repo.write("wit/http/http.wit", "/// Doc.\npackage dekopon:http@1.1.0;\n")
        self.repo.write("wit/signed/signed.wit", "package dekopon:http@0.1.0;\n")
        self.repo.write("wit/signed/deps/asset.wit", "package dekopon:asset@0.1.0;\n")
        self.repo.write(CONFIG, BASE_CONFIG)
        self.repo.write(CONTROL, BASE_CONTROL)
        self.repo.write(OTHER_CONFIG, BASE_OTHER_CONFIG)
        self.repo.write(
            floor.CHART_VALUES,
            """\
            image:
              repository: example.internal/dekopon  # comment
              tag: ""
            "quoted.key": 1
            env:
              - name: A
                value: b
            script: |
              notAKey: 1
            gateway:
              resources: {}
            probe: {path: /healthz, port: 8080}
            """,
        )
        self.repo.commit("v0.9.0")

    def reasons(self, detector) -> list[tuple[str, str]]:
        found, error = detector(self.repo.root, "v0.9.0", "HEAD")
        self.assertIsNone(error)
        return [(r["level"], r["text"]) for r in found]

    def test_newest_tag_sorts_by_version(self) -> None:
        self.repo.commit("v0.10.0")
        self.repo.commit("v0.10.1-rc.1")
        self.repo.git("tag", "dekopon-chart-9.9.9")
        self.assertEqual(floor.newest_tag(self.repo.root), "v0.10.0")

    def test_unchanged_tree_is_patch(self) -> None:
        self.repo.write(floor.STORE_SCHEMA, "4\n")
        self.repo.commit()
        report = floor.build_report(
            self.repo.root, "v0.9.0", "HEAD", lambda *_: ([], None)
        )
        self.assertEqual(report["floor"], "patch")
        self.assertEqual(report["reasons"], [])
        self.assertEqual(report["errors"], [])

    def test_store_schema_file_matches_the_tags_last_step(self) -> None:
        self.repo.write(floor.STORE_SCHEMA, "4\n")
        self.repo.commit()
        self.assertEqual(self.reasons(floor.store_reasons), [])

    def test_store_schema_raise_is_minor(self) -> None:
        self.repo.write(floor.STORE_SCHEMA, "5\n")
        self.repo.commit()
        self.assertEqual(
            self.reasons(floor.store_reasons), [("minor", "store schema 4 -> 5")]
        )

    def test_missing_store_schema_at_head_is_an_error(self) -> None:
        # The migration source is the baseline's fallback only: the head must record the file.
        self.repo.commit()
        _, error = floor.store_reasons(self.repo.root, "v0.9.0", "HEAD")
        self.assertEqual(error, f"HEAD has no {floor.STORE_SCHEMA}")

    def test_invalid_store_schema_at_head_is_an_error(self) -> None:
        self.repo.write(floor.STORE_SCHEMA, "four\n")
        self.repo.commit()
        found, error = floor.store_reasons(self.repo.root, "v0.9.0", "HEAD")
        self.assertEqual(found, [])
        self.assertEqual(error, f"{floor.STORE_SCHEMA} at HEAD is not a number: 'four'")

    def test_wit_version_replaced_is_minor(self) -> None:
        self.repo.write("wit/http/http.wit", "package dekopon:http@1.2.0;\n")
        self.repo.commit()
        self.assertEqual(
            self.reasons(floor.wit_reasons),
            [("minor", "dekopon:http@1.1.0 removed"), ("patch", "dekopon:http@1.2.0 added")],
        )

    def test_wit_version_added_beside_the_old_is_patch(self) -> None:
        self.repo.write("wit/http2/http.wit", "package dekopon:http@1.2.0;\n")
        self.repo.write("wit/signed/deps/asset.wit", "package dekopon:asset@0.2.0;\n")
        self.repo.commit()
        self.assertEqual(
            self.reasons(floor.wit_reasons), [("patch", "dekopon:http@1.2.0 added")]
        )

    def config_keys(self) -> dict[str, set[str]]:
        keys = floor.config_keys(self.repo.root, "HEAD")
        names = [ident[2] for ident in keys]
        self.assertEqual(len(names), len(set(names)), keys)
        return {ident[2]: found for ident, found in keys.items()}

    def test_config_keys_follow_serde_names(self) -> None:
        keys = self.config_keys()
        self.assertEqual(
            keys["GatewaydConfig"],
            {"catalogPath", "extraCABundles", "transports", "broker", "note", "controlApi"},
        )
        self.assertEqual(keys["BrokerConfig"], {"socketPath", "serverUid", "uid"})
        self.assertEqual(keys["ControlConfig"], {"jwksUri"})
        self.assertEqual(
            keys["TransportConfig"],
            {
                "kind",
                "::slackSocketMode",
                "::slackSocketMode.name",
                "::slackSocketMode.botTokenEnv",
                "::local",
                "::local.socketPath",
            },
        )
        self.assertNotIn("Unreachable", keys)

    def test_config_key_renamed_is_minor(self) -> None:
        text = (
            BASE_CONFIG.replace("pub socket_path: Option", "pub socket: Option")
            .replace('#[serde(alias = "uid")]', "")
            .replace("SlackSocketMode {", "Slack {")
        )
        self.repo.write(CONFIG, text)
        self.repo.commit()
        self.assertEqual(
            self.reasons(floor.config_reasons),
            [
                ("minor", "gateway config key BrokerConfig.socketPath is refused now"),
                ("minor", "gateway config key BrokerConfig.uid is refused now"),
                ("minor", "gateway config key TransportConfig::slackSocketMode is refused now"),
                ("minor", "gateway config key TransportConfig::slackSocketMode.botTokenEnv is refused now"),
                ("minor", "gateway config key TransportConfig::slackSocketMode.name is refused now"),
            ],
        )

    def test_config_type_renamed_or_key_added_is_not_reported(self) -> None:
        text = (
            BASE_CONFIG.replace("BrokerConfig", "BrokerSettings")
            .replace("pub server_uid", "pub io_timeout_ms: u64,\n    pub server_uid")
            .replace("pub dropped_later: bool,", "")
        )
        self.repo.write(CONFIG, text)
        self.repo.commit()
        self.assertEqual(self.reasons(floor.config_reasons), [])

    def test_config_key_turned_into_a_refusal_is_minor(self) -> None:
        text = BASE_CONFIG.replace(
            "    pub socket_path: Option<PathBuf>,\n",
            '    #[serde(default, rename = "socketPath", deserialize_with = "refuse_socket_path")]\n'
            "    _retired_socket_path: (),\n",
        ).replace("pub server_uid: Option<u32>", "pub server_uid: Option<IgnoredAny>")
        self.repo.write(CONFIG, text)
        self.repo.commit()
        self.assertEqual(
            self.reasons(floor.config_reasons),
            [
                ("minor", "gateway config key BrokerConfig.serverUid is refused now"),
                ("minor", "gateway config key BrokerConfig.socketPath is refused now"),
                ("minor", "gateway config key BrokerConfig.uid is refused now"),
            ],
        )

    def test_config_types_resolve_to_their_own_crate_and_module(self) -> None:
        self.repo.write(CONTROL, BASE_CONTROL.replace("jwks_uri", "jwks_url"))
        self.repo.commit()
        self.assertEqual(
            self.reasons(floor.config_reasons),
            [("minor", "gateway config key ControlConfig.jwksUri is refused now")],
        )

    def test_another_crates_same_named_type_is_not_the_gateways(self) -> None:
        self.repo.write(
            OTHER_CONFIG,
            BASE_OTHER_CONFIG.replace("max_live_spools", "max_spools")
            .replace("pub socket_path", "pub socket")
            .replace("jwks_uri", "jwks_url"),
        )
        self.repo.commit()
        self.assertEqual(self.reasons(floor.config_reasons), [])

    def test_config_tag_key_renamed_is_minor(self) -> None:
        self.repo.write(CONFIG, BASE_CONFIG.replace('tag = "kind"', 'tag = "type"'))
        self.repo.commit()
        self.assertEqual(
            self.reasons(floor.config_reasons),
            [("minor", "gateway config key TransportConfig.kind is refused now")],
        )

    def test_use_paths_resolve(self) -> None:
        self.assertEqual(
            floor.expand_use("crate::{control::{self, ControlConfig as Control}, x::*}"),
            [("control", ("crate", "control")), ("Control", ("crate", "control", "ControlConfig"))],
        )
        self.assertEqual(
            floor.module_of("crates/dekopon-gatewayd/src/config/mod.rs"),
            ("dekopon-gatewayd", ("config",)),
        )

    def test_config_without_root_type_is_an_error(self) -> None:
        self.repo.write(CONFIG, BASE_CONFIG.replace("GatewaydConfig", "Other"))
        self.repo.commit()
        _, error = floor.config_reasons(self.repo.root, "v0.9.0", "HEAD")
        self.assertEqual(error, "no GatewaydConfig at HEAD")

    def test_chart_values_keys_skip_lists_and_block_scalars(self) -> None:
        text = (self.repo.root / floor.CHART_VALUES).read_text()
        self.assertEqual(
            floor.values_keys(text),
            {
                "image",
                "image.repository",
                "image.tag",
                "quoted.key",
                "env",
                "script",
                "gateway",
                "gateway.resources",
                "probe",
                "probe.path",
                "probe.port",
            },
        )

    def test_chart_values_key_gone_is_minor(self) -> None:
        self.repo.write(
            floor.CHART_VALUES,
            """\
            image:
              repository: example.internal/dekopon
            "quoted.key": 1
            env: []
            script: |
              other: 1
            gateway:
              resources: {}
              added: true
            probe: {path: /healthz}
            """,
        )
        self.repo.commit()
        self.assertEqual(
            self.reasons(floor.chart_reasons),
            [
                ("minor", "values.yaml key image.tag is gone"),
                ("minor", "values.yaml key probe.port is gone"),
            ],
        )

    LOG = textwrap.dedent(
        """\
            Checking dekopon-core v0.9.0 -> v0.9.0 (assume patch change)
             Checked [   0.010s] 279 checks: 277 pass, 2 fail, 0 warn, 0 skip

        --- failure function_missing: pub fn removed or renamed ---

        Description:
        A publicly-visible function cannot be imported by its prior path.
                ref: https://example.invalid
               impl: https://example.invalid

        Failed in:
          function dekopon_core::greet, previously in file /home/you/repo/target/semver-checks/git-v0_9_0/abc/crates/dekopon-core/src/lib.rs:3

        --- failure auto_trait_impl_added: auto trait implemented ---

        Failed in:
          type Thing in /home/you/repo/crates/dekopon-core/src/lib.rs:9
            Checking dekopon-model v0.9.0 -> v0.9.0 (assume patch change)
          type Other in /home/you/repo/crates/dekopon-core/src/lib.rs:12
             Summary semver requires new major version: 1 major and 1 minor checks failed
        exit 100
        """
    )

    def test_rust_breaking_change_is_minor_before_1_0(self) -> None:
        levels = {"function_missing": "major", "auto_trait_impl_added": "minor"}
        reasons, error = floor.rust_reasons(self.LOG, 1, levels, pre_1_0=True)
        self.assertIsNone(error)
        self.assertEqual(
            [(r["level"], r["text"]) for r in reasons],
            [
                (
                    "minor",
                    "dekopon-core: function_missing (pub fn removed or renamed): "
                    "function dekopon_core::greet, previously in file crates/dekopon-core/src/lib.rs:3",
                ),
                (
                    "patch",
                    "dekopon-core: auto_trait_impl_added (auto trait implemented): "
                    "type Thing in crates/dekopon-core/src/lib.rs:9",
                ),
                (
                    "patch",
                    "dekopon-core: auto_trait_impl_added (auto trait implemented): "
                    "type Other in crates/dekopon-core/src/lib.rs:12",
                ),
            ],
        )

    def test_rust_levels_hold_from_1_0(self) -> None:
        levels = {"function_missing": "major", "auto_trait_impl_added": "minor"}
        reasons, _ = floor.rust_reasons(self.LOG, 1, levels, pre_1_0=False)
        self.assertEqual([r["level"] for r in reasons], ["major", "minor", "minor"])

    def test_rust_lint_without_a_listed_level_is_an_error(self) -> None:
        _, error = floor.rust_reasons(self.LOG, 100, {"function_missing": "major"}, True)
        self.assertEqual(error, "no level listed for lint auto_trait_impl_added")

    def test_rust_failure_without_a_lint_is_an_error(self) -> None:
        _, error = floor.rust_reasons("error: could not compile\n", 101, {}, True)
        self.assertEqual(
            error, "cargo-semver-checks exited 101 without reporting a failed lint"
        )
        _, error = floor.rust_reasons("", 0, {}, True)
        self.assertEqual(error, "cargo-semver-checks checked no crate")

    def test_rust_check_stopped_partway_is_an_error(self) -> None:
        levels = {"function_missing": "major", "auto_trait_impl_added": "minor"}
        crates = (
            "    Building dekopon-core v0.9.0 (current)\n"
            "    Building dekopon-core v0.9.0 (baseline)\n"
            "    Finished [   1.000s] dekopon-core\n"
        )
        reasons, error = floor.rust_reasons(crates + self.LOG, 1, levels, True)
        self.assertEqual(len(reasons), 3)
        self.assertIsNone(error)
        stopped = crates + self.LOG + (
            "    Building dekopon-model v0.9.0 (current)\n"
            "error: could not compile `dekopon-model`\n"
        )
        reasons, error = floor.rust_reasons(stopped, 101, levels, True)
        self.assertEqual(len(reasons), 3)
        self.assertEqual(
            error, "cargo-semver-checks exited 101 before finishing dekopon-model"
        )

    def test_lint_levels_from_the_listing(self) -> None:
        listing = (
            "id    type  description\n==    ====  ===========\n"
            "enum_missing   major An enum can no longer be imported.\n"
            "auto_trait_impl_added minor A type gained an auto trait.\n"
        )
        self.assertEqual(
            floor.lint_levels(listing),
            {"enum_missing": "major", "auto_trait_impl_added": "minor"},
        )

    def test_summary_names_each_reason_above_patch(self) -> None:
        self.repo.write(floor.STORE_SCHEMA, "5\n")
        self.repo.write("wit/http2/http.wit", "package dekopon:http@1.2.0;\n")
        self.repo.commit()
        report = floor.build_report(
            self.repo.root,
            "v0.9.0",
            "HEAD",
            lambda *_: ([floor.reason("rust", "minor", "dekopon-core: x")], None),
        )
        self.assertEqual(report["floor"], "minor")
        self.assertEqual(
            floor.summary_line(report),
            "Semver floor since v0.9.0: **minor** "
            "(rust: dekopon-core: x; store-schema: store schema 4 -> 5)",
        )

    def test_summary_shows_every_forcing_surface(self) -> None:
        reasons = [floor.reason("rust", "minor", f"r{i}") for i in range(9)]
        reasons.append(floor.reason("config", "minor", "c"))
        report = {"base": "v0.9.0", "floor": "minor", "reasons": reasons, "errors": []}
        self.assertEqual(
            floor.summary_line(report),
            "Semver floor since v0.9.0: **minor** (rust: r0; rust: r1; rust: r2; rust: r3; "
            "rust: r4; rust: r5; rust: r6; config: c; and 2 more in semver-floor.json)",
        )

    def test_main_pushes_do_not_cancel_each_other(self) -> None:
        text = WORKFLOW.read_text()
        concurrency = text[text.index("concurrency:") :].split("\n\n")[0]
        self.assertIn("github.event_name == 'pull_request' && github.ref || github.sha", concurrency)
        self.assertIn("cancel-in-progress: ${{ github.event_name == 'pull_request' }}", concurrency)

    def test_summary_names_what_could_not_be_checked(self) -> None:
        self.repo.write(floor.STORE_SCHEMA, "4\n")
        self.repo.commit()
        report = floor.build_report(
            self.repo.root, "v0.9.0", "HEAD", lambda *_: ([], "cargo-semver-checks failed")
        )
        self.assertEqual(
            floor.summary_line(report),
            "Semver floor since v0.9.0: **patch** — incomplete: cargo-semver-checks failed",
        )


if __name__ == "__main__":
    unittest.main()
