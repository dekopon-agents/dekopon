#!/usr/bin/env python3
"""Render live projections and the restart boundaries for init copies."""
import json
import shutil
import subprocess
import tempfile
from pathlib import Path

CHART = Path(__file__).resolve().parents[1]
DIRECTORY = CHART / "ci" / "values-config-directory.yaml"
BROKER_ONLY = (
    "--set", "broker.config.inline=", "--set", "broker.configDirectory.configMap=dekopon-broker-d",
    "--set", "drainBudget.assumedBrokerShutdownGraceMs=120000",
)


def render(*args):
    result = subprocess.run(
        ["helm", "template", "dekopon", str(CHART), *args],
        text=True, capture_output=True, check=False,
    )
    assert result.returncode == 0, result.stderr
    parsed = subprocess.run(
        ["yq", "-o=json", "-I=0", "."], input=result.stdout,
        text=True, capture_output=True, check=False,
    )
    assert parsed.returncode == 0, parsed.stderr
    docs = [json.loads(line) for line in parsed.stdout.splitlines() if line.strip()]
    deployment = next(d for d in docs if d["kind"] == "Deployment")
    pod = deployment["spec"]["template"]
    volumes = {v["name"]: v for v in pod["spec"]["volumes"]}
    gateway = next((c for c in pod["spec"]["containers"] if c["name"] == "gateway"), None)
    broker = next((c for c in pod["spec"]["initContainers"] if c["name"] == "broker"), None)
    init = next(c for c in pod["spec"]["initContainers"] if c["name"] == "prepare-files")
    return docs, deployment, pod, volumes, gateway, broker, init


def render_error(*args):
    result = subprocess.run(
        ["helm", "template", "dekopon", str(CHART), *args],
        text=True, capture_output=True, check=False,
    )
    assert result.returncode != 0, args
    return result.stderr


SKILLS = {
    "gh": {"name": "skills-0", "configMap": "dekopon-skill-gh"},
    "pull-request-review": {
        "name": "skills-1", "configMap": "dekopon-skill-pull-request-review",
        "items": [
            {"key": "SKILL.md", "path": "SKILL.md"},
            {"key": "review-reference", "path": "references/review.cjs"},
        ],
    },
}


def assert_skill_volumes(volumes, container, configmaps):
    skill_mounts = [m for m in container["volumeMounts"] if m["name"].startswith("skills-")]
    assert skill_mounts == [
        {"name": skill["name"], "mountPath": f"/etc/dekopon-skills/{name}", "readOnly": True}
        for name, skill in sorted(SKILLS.items())
    ]
    for name, skill in SKILLS.items():
        expected = {"name": configmaps[name], "defaultMode": 292}
        if "items" in skill:
            expected["items"] = skill["items"]
        assert volumes[skill["name"]] == {"name": skill["name"], "configMap": expected}


def notes(*args):
    with tempfile.TemporaryDirectory(prefix="dekopon-notes-") as temporary:
        chart = Path(temporary) / "chart"
        shutil.copytree(CHART, chart)
        templates = chart / "templates"
        text = (templates / "NOTES.txt").read_text()
        (templates / "notes-probe.yaml").write_text(
            '{{- define "dekopon.testNotes" -}}\n' + text + '\n{{- end }}\n'
            'apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: notes-probe\ndata:\n'
            '  notes: {{ include "dekopon.testNotes" . | quote }}\n'
        )
        result = subprocess.run(
            ["helm", "template", "dekopon", str(chart), "--show-only", "templates/notes-probe.yaml", *args],
            text=True, capture_output=True, check=False,
        )
        assert result.returncode == 0, result.stderr
        parsed = subprocess.run(
            ["yq", "-o=json", "-I=0", "."], input=result.stdout,
            text=True, capture_output=True, check=False,
        )
        assert parsed.returncode == 0, parsed.stderr
        return json.loads(parsed.stdout)["data"]["notes"]


def mounts(container):
    return {m["name"]: m for m in container["volumeMounts"]}


def assert_shared_settings(gateway, broker, init):
    assert mounts(broker)["gateway-config"] == mounts(gateway)["gateway-config"]
    assert broker["args"][broker["args"].index("--gateway-config") + 1] == gateway["args"][1]
    assert "gateway-config" not in mounts(init)


def test_live_gateway_directory_and_nested_skills():
    _, deployment, pod, volumes, gateway, broker, init = render("-f", str(DIRECTORY))
    assert gateway["args"] == ["--config", "/etc/dekopon-gateway", "--shutdown-wait=600s"]
    assert mounts(gateway)["gateway-config"] == {
        "name": "gateway-config", "mountPath": "/etc/dekopon-gateway", "readOnly": True,
    }
    assert volumes["gateway-config"] == {
        "name": "gateway-config", "configMap": {"name": "dekopon-gatewayd-d", "defaultMode": 0o444},
    }
    live = {name: skill["configMap"] for name, skill in SKILLS.items()}
    assert_skill_volumes(volumes, gateway, live)
    console = next(c for c in pod["spec"]["containers"] if c["name"] == "console")
    assert_skill_volumes(volumes, console, live)
    assert [v["name"] for v in pod["spec"]["volumes"] if v["name"].startswith("skills")] == ["skills-0", "skills-1"]
    for name in ("skills-0", "skills-1", "catalog"):
        assert "subPath" not in mounts(gateway)[name]
        assert mounts(gateway)[name]["readOnly"] is True
        assert name not in mounts(broker) and name not in mounts(init)
    assert "config" not in mounts(gateway) and "config-source" not in mounts(gateway)
    assert_shared_settings(gateway, broker, init)
    assert "skills-source" not in volumes
    assert "/dekopon-skills-source" not in init["args"][0]
    for name in ("gateway-config", "skills-0", "skills-1"):
        projection = volumes[name]["configMap"]
        assert projection["defaultMode"] & 0o022 == 0
        assert projection["defaultMode"] & 0o004 == 0o004
    assert "fsGroup" not in pod["spec"]["securityContext"]
    assert "reloader.stakater.com/search" not in (pod["metadata"].get("annotations") or {})
    assert (deployment["metadata"].get("annotations") or {}) == {}


def test_inline_gateway_source_changes_without_broker_roll():
    base = ["--set", "gateway.enabled=true", "--set", "gateway.catalog.inline=agent-a"]
    def gateway_config(value):
        return render(*base, "--set", "gateway.config.inline=broker: {serverUid: 65532}\nstopWords: [" + value + "]")
    first = gateway_config("before")
    second = gateway_config("after")
    for docs, _, pod, volumes, gateway, broker, init in (first, second):
        assert gateway["args"] == ["--config", "/etc/dekopon-gateway/gatewayd.yaml", "--shutdown-wait=600s"]
        assert volumes["gateway-config"]["secret"]["items"] == [
            {"key": "gatewayd.yaml", "path": "gatewayd.yaml"},
        ]
        assert volumes["gateway-config"]["secret"]["defaultMode"] & 0o022 == 0
        assert volumes["gateway-config"]["secret"]["defaultMode"] & 0o004 == 0o004
        assert mounts(gateway)["gateway-config"]["readOnly"] is True
        assert "subPath" not in mounts(gateway)["gateway-config"]
        assert_shared_settings(gateway, broker, init)
        assert "gatewayd.yaml" not in init["args"][0]
        assert "gatewayd.yaml" not in str(volumes.get("config-source", {}))
        assert not any("gatewayd.yaml" in d.get("stringData", {}) and "broker.yaml" in d.get("stringData", {}) for d in docs)
        assert "checksum/catalog" not in (pod["metadata"].get("annotations") or {})
    def source(docs):
        return next(d["stringData"]["gatewayd.yaml"] for d in docs if "gatewayd.yaml" in d.get("stringData", {}))
    assert source(first[0]) != source(second[0])
    assert first[2]["metadata"].get("annotations") == second[2]["metadata"].get("annotations")
    assert "before" in source(first[0]) and "after" in source(second[0])
    catalog_changed = render("--set", "gateway.enabled=true", "--set", "gateway.catalog.inline=agent-b", "--set", "gateway.config.inline=broker: {serverUid: 65532}")
    assert "checksum/catalog" not in (catalog_changed[2]["metadata"].get("annotations") or {})
    assert catalog_changed[2]["metadata"].get("annotations") == first[2]["metadata"].get("annotations")


def test_an_inline_broker_edit_never_rolls_the_pod():
    gateway = ("--set", "gateway.enabled=true", "--set", "gateway.config.existingSecret=g", "--set", "gateway.catalog.existingConfigMap=agents")
    inline = (
        ("broker.config.inline", "apiVersion: dekopon.dev/brokerd/v1alpha1\nidentities: [{uid: 65532}]"),
        ("broker.policies.inline", "permit(principal\\, action\\, resource);"),
        ("broker.secretMap.inline", "secrets: {}"),
    )
    for key, value in inline:
        base = ("--set", f"{key}={value}")
        for extra in ((), gateway):
            before, after = (
                render(*base, *extra, *edit)[2]["metadata"].get("annotations")
                for edit in ((), ("--set", f"{key}={value} "))
            )
            assert before == after, (key, extra)
            assert "checksum/config" not in (before or {}), (key, extra)


def test_restart_notice_names_only_copied_sources():
    gateway_args = (
        "--set", "gateway.enabled=true", "--set", "gateway.config.existingSecret=gateway-authored",
        "--set", "gateway.catalog.existingConfigMap=agents",
    )
    assert "rollout restart" not in notes(*gateway_args)
    broker_args = ("--set", "broker.config.inline=", "--set", "broker.config.existingSecret=broker-authored")
    assert "rollout restart" not in notes(*gateway_args, *broker_args)
    directory = ("-f", str(DIRECTORY))
    assert "rollout restart" not in notes(*directory)
    assert "restart-required" in notes(*directory)
    assert "rollout restart" not in notes(*BROKER_ONLY)
    assert "restart-required" in notes(*BROKER_ONLY)
    copied = ("--set-json", 'broker.privateFiles=[{"file":"app-key","existingSecret":"app","existingSecretKey":"key"}]')
    for install in (directory, BROKER_ONLY):
        assert "rollout restart" in notes(*install, *copied)


def test_broker_projections_and_init_copies():
    _, _, _, volumes, gateway, broker, init = render(
        "--set", "gateway.enabled=true", "--set", "gateway.config.existingSecret=gateway-authored",
        "--set", "gateway.config.existingSecretKey=host.yaml",
        "--set", "gateway.catalog.existingConfigMap=agents",
    )
    assert volumes["gateway-config"]["secret"]["secretName"] == "gateway-authored"
    assert volumes["gateway-config"]["secret"]["items"] == [
        {"key": "host.yaml", "path": "gatewayd.yaml"},
    ]
    assert_shared_settings(gateway, broker, init)
    assert "config-source" not in mounts(gateway)
    args = (
        "--set", "gateway.enabled=true", "--set", "gateway.config.existingSecret=gateway-authored",
        "--set", "gateway.catalog.existingConfigMap=agents",
        "--set", "broker.policies.inline=permit(principal\\, action\\, resource);",
        "--set", "broker.secretMap.existingSecret=map", "--set", "broker.secretMap.existingSecretKey=authored.yaml",
        "--set-json", 'broker.secretBootstrapFiles=[{"file":"vault-token","existingSecret":"vault","existingSecretKey":"token"}]',
        "--set-json", 'broker.privateFiles=[{"file":"app-key","existingSecret":"app","existingSecretKey":"key"}]',
        "--set", "broker.chatgpt.enabled=true", "--set", "broker.chatgpt.existingSecret=broker-chatgpt",
    )
    docs, _, original, volumes, gateway, broker, init = render(*args)
    inline = next(d["stringData"]["broker.yaml"] for d in docs if "broker.yaml" in d.get("stringData", {}))
    changed = render(*args, "--set-json", "broker.config.inline=" + json.dumps(inline + "\nstrict: true\n"))[2]
    assert original["metadata"].get("annotations") == changed["metadata"].get("annotations")
    assert "checksum/config" not in (original["metadata"].get("annotations") or {})
    name = "broker-config-projection"
    assert mounts(broker)[name] == {"name": name, "mountPath": "/etc/dekopon/.@live", "readOnly": True}
    assert name not in mounts(gateway) and name not in mounts(init)
    live = volumes[name]["projected"]
    assert live["defaultMode"] == 0o444
    assert [(s["secret"]["items"][0]["key"], s["secret"]["items"][0]["path"]) for s in live["sources"]] == [
        ("broker.yaml", "broker.yaml"), ("policies.cedar", "policies.cedar"), ("authored.yaml", "secret-map.yaml"),
    ]
    copies = volumes["config-source"]["projected"]
    assert copies["defaultMode"] == 400
    assert [s["secret"]["items"][0]["path"] for s in copies["sources"]] == [
        "vault-token", "broker-chatgpt-auth.json", "private-app-key",
    ]
    script = init["args"][0]
    for key in ("broker.yaml", "policies.cedar", "secret-map.yaml"):
        assert f'ln -s ".@live/{key}" "/etc/dekopon/{key}"' in script
        assert f'/dekopon-source/{key}' not in script
        assert f'stat -c \'%u:%g:%a:%h:%F\' "/etc/dekopon/{key}"' not in script
    assert '"/dekopon-source/vault-token" "/etc/dekopon/vault-token"' in script
    directory = render("-f", str(DIRECTORY), "--set-json", 'deploymentAnnotations={"reloader.stakater.com/search":"true"}')
    assert directory[1]["metadata"]["annotations"]["reloader.stakater.com/search"] == "true"
    assert "checksum/config" not in (directory[2]["metadata"].get("annotations") or {})
    assert "host.yaml" not in directory[4]["args"]
    live = directory[3]["broker-config-projection"]["projected"]
    assert live["defaultMode"] == 0o444
    assert [s["secret"]["items"][0]["path"] for s in live["sources"]] == ["secret-map.yaml"]

    existing = [{"name": "broker-config-projection", "mountPath": "/vault", "volume": {"secret": {"secretName": "vault"}}}]
    _, _, _, volumes, _, broker, _ = render(*args, "--set-json", "broker.secretSourceVolumes=" + json.dumps(existing))
    assert volumes["broker-config-projection"]["secret"] == existing[0]["volume"]["secret"]
    assert mounts(broker)["broker-config-projection-1"]["mountPath"] == "/etc/dekopon/.@live"


def test_only_brokers_mount_the_live_directory_and_chart_peers():
    for peers in (True, False):
        docs, _, pod, _, _, _, _ = render(
            "-f", str(DIRECTORY), "--set", f"broker.configDirectory.peers={str(peers).lower()}",
            "--set", "configCheck.enabled=true", "--set", "configCheck.broker.configMap=candidate",
            "--set", "configCheck.gateway.configMap=gateway", "--set", "configCheck.gateway.catalogConfigMap=agents",
        )
        job = next(d for d in docs if d["kind"] == "Job" and d["metadata"]["name"].endswith("-config-check"))
        for spec, broker, volume, source, path, generated in (
            (pod["spec"], "broker", "broker-config-directory", "dekopon-broker-d", "/etc/dekopon/broker.d", "dekopon-broker-peers"),
            (job["spec"]["template"]["spec"], "check-broker", "broker-source", "candidate", "/check/broker.d", "dekopon-check-peers"),
        ):
            containers = spec["initContainers"] + spec["containers"]
            assert [(c["name"], m) for c in containers for m in c["volumeMounts"]
                    if m["name"] == volume or m["mountPath"] == path] == [
                (broker, {"name": volume, "mountPath": path, "readOnly": True}),
            ]
            assert path in next(c["args"] for c in containers if c["name"] == broker)
            sources = [{"configMap": {"name": source}}]
            fragments = [d["data"]["peers.yaml"] for d in docs if d["metadata"]["name"] == generated]
            if peers:
                sources.append({"configMap": {"name": generated, "items": [
                    {"key": "peers.yaml", "path": "peers@chart.yaml"},
                ]}})
                assert len(fragments) == 1
                for principal in ("dekopon-probe", "dekopon-gatewayd", "dekopon-console"):
                    assert f"principal: {principal}" in fragments[0]
                assert 'namespaces: ["drn:discord:user::1"]' in fragments[0]
            else:
                assert not fragments
            assert next(v for v in spec["volumes"] if v["name"] == volume) == {
                "name": volume, "projected": {"defaultMode": 0o444, "sources": sources},
            }
    docs, _, pod, _, _, _, init = render(
        *BROKER_ONLY, "--set", "configCheck.enabled=true", "--set", "configCheck.broker.configMap=candidate",
    )
    job = next(d for d in docs if d["kind"] == "Job" and d["metadata"]["name"].endswith("-config-check"))
    check = next(c for c in job["spec"]["template"]["spec"]["containers"] if c["name"] == "check-broker")
    broker = next(c for c in pod["spec"]["containers"] if c["name"] == "broker")
    assert mounts(broker)["broker-config-directory"]["mountPath"] == "/etc/dekopon/broker.d"
    assert "broker-config-directory" not in mounts(init)
    for container in (broker, check):
        assert not any(arg.startswith("--gateway-config") for arg in container["args"])
        assert not ({"gateway-source", "gateway-config"} & mounts(container).keys())


def test_broker_check_projects_only_the_selected_configmap_ca():
    def job(docs):
        return next(d for d in docs if d["kind"] == "Job" and d["metadata"]["name"].endswith("-config-check"))

    path = "/var/run/dekopon-secrets/api-token"
    item = {"key": "ca.crt", "path": "ca.crt"}
    ca = {"name": "kube-root-ca.crt", "items": [item, {"key": "other", "path": "other"}]}
    sources = [
        {"serviceAccountToken": {"path": "token", "expirationSeconds": 600}},
        {"configMap": ca},
    ]
    volumes = [
        {"name": "api", "mountPath": path, "volume": {"projected": {"sources": sources}}},
        {"name": "other", "mountPath": "/vault", "volume": {"secret": {"secretName": "other"}}},
    ]

    def runtime():
        return ("--set-json", "broker.secretSourceVolumes=" + json.dumps(volumes))

    select = ("--set", "configCheck.broker.caSourceVolume=api")
    check = ("--set", "configCheck.enabled=true", "--set", "configCheck.broker.configMap=candidate")
    gateway = ("--set", "configCheck.gateway.configMap=gateway", "--set", "configCheck.gateway.catalogConfigMap=agents")

    def assert_projection(extra, expected):
        args = ("-f", str(DIRECTORY), *check, *extra)
        original, deployment, *_ = render(*args, *runtime())
        assert job(original) == job(render(*args)[0])
        docs, selected, _, live, _, broker, _ = render(*args, *runtime(), *select)
        assert selected == deployment
        assert live["api"]["projected"]["sources"] == sources
        assert mounts(broker)["api"] == {"name": "api", "mountPath": path, "readOnly": True}
        actual = job(docs)
        spec = actual["spec"]["template"]["spec"]
        assert spec["automountServiceAccountToken"] is False
        assert any(c["name"] == "check-gateway" for c in spec["containers"]) == bool(extra)
        spec["volumes"].remove({"name": "broker-ca", **expected})
        check_broker = next(c for c in spec["containers"] if c["name"] == "check-broker")
        check_broker["volumeMounts"].remove({"name": "broker-ca", "mountPath": path, "readOnly": True})
        assert actual == job(original)

    for extra, filename in (((), "ca.crt"), (gateway, "trust/cluster.pem")):
        item["path"] = filename
        assert_projection(extra, {"configMap": {"name": ca["name"], "items": [item]}})

    for name in ("other", "missing"):
        assert "configCheck.broker.caSourceVolume" in render_error(
            *check, *runtime(), "--set", f"configCheck.broker.caSourceVolume={name}",
        )
    second = {"name": "second"}
    sources.extend([{"secret": {"name": "private"}}, {"configMap": second}])
    assert_projection(gateway, {"projected": {"sources": [
        {"configMap": {"name": "second", "items": [{"key": "ca.crt", "path": "ca.crt"}]}},
        {"configMap": {"name": ca["name"], "items": [item]}},
    ]}})
    item["path"] = "ca.crt"
    other = {"key": "ca.crt", "path": "other.crt"}
    second["items"] = [other]
    for extra in ((), gateway):
        assert_projection(extra, {"projected": {"sources": [
            {"configMap": {"name": ca["name"], "items": [item]}},
            {"configMap": second},
        ]}})

    assert "requires configCheck.broker.configMap" in render_error(*CHECK, *runtime(), *select)
    assert "must be a volume name" in render_error(*check, *runtime(), "--set", "configCheck.broker.caSourceVolume=true")
    volumes[0]["mountPath"] = "/check/certs"
    assert "must not overlap /check" in render_error(*check, *runtime(), *select)
    volumes[0]["mountPath"] = path
    other["path"] = item["path"] = "trust/cluster.pem"
    assert 'duplicate ca.crt path "trust/cluster.pem"' in render_error(*check, *runtime(), *select)
    for invalid in ({"items": [other]}, {"name": "second", "items": [{"key": "ca.crt"}]}):
        sources[-1] = {"configMap": invalid}
        assert "requires a ConfigMap name and a path" in render_error(*check, *runtime(), *select)
    sources[:] = [{"configMap": {"name": "second", "items": [{"key": "other", "path": "other"}]}}]
    assert "projecting a ConfigMap ca.crt key" in render_error(*check, *runtime(), *select)


def test_retired_source_names_and_paths_are_not_reserved():
    retired = [
        {"name": "skills-source", "mountPath": "/dekopon-skills-source", "volume": {"secret": {"secretName": "a"}}},
        {"name": "gateway-config-directory", "mountPath": "/dekopon-gateway-d-source", "volume": {"secret": {"secretName": "b"}}},
    ]
    _, _, _, volumes, gateway, broker, init = render(
        "-f", str(DIRECTORY), "--set-json", "broker.secretSourceVolumes=" + json.dumps(retired),
    )
    for source in retired:
        assert volumes[source["name"]]["secret"] == source["volume"]["secret"]
        assert mounts(broker)[source["name"]]["mountPath"] == source["mountPath"]
        assert source["name"] not in mounts(gateway) and source["name"] not in mounts(init)
    render("-f", str(DIRECTORY), "--set", "providerStorage.enabled=true", "--set", "providerStorage.rootPath=/dekopon-skills-source")
    render("-f", str(DIRECTORY), "--set", "providerStorage.enabled=true", "--set", "providerStorage.rootPath=/dekopon-gateway-d-source")


def test_config_check_mounts_gateway_candidates_as_the_deployment_does():
    candidates = {name: f"dekopon-check-skill-{name}" for name in SKILLS}
    docs, _, _, deployment_volumes, _, _, _ = render(
        "-f", str(DIRECTORY),
        "--set", "configCheck.enabled=true",
        "--set", "configCheck.broker.configMap=candidate-broker",
        "--set", "configCheck.gateway.configMap=dekopon-check-gatewayd-d",
        "--set", "configCheck.gateway.catalogConfigMap=dekopon-check-agents-d",
        "--set-json", "configCheck.gateway.skills=" + json.dumps({
            name: {"configMap": candidates[name], **({"items": skill["items"]} if "items" in skill else {})}
            for name, skill in SKILLS.items()
        }),
        "--set", "configCheck.gateway.againstConfigMap=dekopon-gatewayd-d",
    )
    job = next(d for d in docs if d["kind"] == "Job" and d["metadata"]["name"].endswith("-config-check"))
    spec = job["spec"]["template"]["spec"]
    volumes = {v["name"]: v for v in spec["volumes"]}
    check = next(c for c in spec["containers"] if c["name"] == "check-gateway")
    init = next(c for c in spec["initContainers"] if c["name"] == "prepare-candidate")
    broker = next(c for c in spec["containers"] if c["name"] == "check-broker")
    assert "--gateway-config=/check/gatewayd.d" in broker["args"]
    assert mounts(broker)["gateway-source"] == mounts(check)["gateway-source"]
    assert volumes["gateway-source"]["configMap"]["name"] == "dekopon-check-gatewayd-d"
    assert not ({"catalog-source", "against-source", "control-tls", "proxy-tls"} & mounts(broker).keys())
    assert check["args"][:4] == ["check", "/check/gatewayd.d", "--catalog=/check/agents.d", "--probe"]
    expected = {
        "gateway-source": "/check/gatewayd.d",
        "catalog-source": "/check/agents.d",
        "against-source": "/check/live.d",
    }
    for name, path in expected.items():
        assert mounts(check)[name] == {"name": name, "mountPath": path, "readOnly": True}
        assert name not in mounts(init)
        assert "configMap" in volumes[name]
    assert "check" not in mounts(check)
    assert_skill_volumes(volumes, check, candidates)
    for name, skill in SKILLS.items():
        volume = skill["name"]
        assert volume not in mounts(init)
        assert volumes[volume]["configMap"] == {
            **deployment_volumes[volume]["configMap"], "name": candidates[name],
        }
    assert volumes["gateway-source"]["configMap"]["defaultMode"] == deployment_volumes["gateway-config"]["configMap"]["defaultMode"]
    for source in ("broker-source", "gateway-source"):
        assert "mkdir " + mounts(broker)[source]["mountPath"] in init["args"][0].splitlines()
    assert "/source/skills" not in init["args"][0]


CHECK = (
    "--set", "configCheck.enabled=true",
    "--set", "configCheck.gateway.configMap=dekopon-check-gatewayd-d",
    "--set", "configCheck.gateway.catalogConfigMap=dekopon-check-agents-d",
)


def layered(*overrides):
    files = []
    for text in overrides:
        override = tempfile.NamedTemporaryFile("w", suffix=".yaml")
        override.write(text)
        override.flush()
        files.append(override)
    try:
        return render("-f", str(DIRECTORY), *CHECK, *(a for f in files for a in ("-f", f.name)))
    finally:
        for override in files:
            override.close()


def check_volumes(docs):
    job = next(d for d in docs if d["kind"] == "Job" and d["metadata"]["name"].endswith("-config-check"))
    return {v["name"]: v for v in job["spec"]["template"]["spec"]["volumes"] if v["name"].startswith("skills-")}


def test_a_config_check_skill_without_items_inherits_the_live_items():
    live = SKILLS["pull-request-review"]["items"]
    own = [{"key": "SKILL.md", "path": "SKILL.md"}]
    candidate = "configCheck:\n  gateway:\n    skills:\n      pull-request-review:\n        configMap: cand\n"
    for entry, items in (
        ("", live),
        ("        items: null\n", live),
        ("        items:\n          - {key: SKILL.md, path: SKILL.md}\n", own),
        ("        items: []\n", None),
    ):
        volumes = check_volumes(layered(candidate + entry)[0])
        expected = {"name": "cand", "defaultMode": 292}
        if items is not None:
            expected["items"] = items
        assert volumes == {"skills-0": {"name": "skills-0", "configMap": expected}}, (entry, volumes)
    volumes = check_volumes(layered("configCheck:\n  gateway:\n    skills:\n      gh:\n        configMap: cand-gh\n")[0])
    assert volumes == {"skills-0": {"name": "skills-0", "configMap": {"name": "cand-gh", "defaultMode": 292}}}


def test_a_null_skill_or_items_in_a_later_values_layer_removes_it():
    candidates = (
        "configCheck:\n  gateway:\n    skills:\n"
        "      gh: {configMap: cand-gh}\n      pull-request-review: {configMap: cand-prr}\n"
    )
    _, _, _, volumes, gateway, _, _ = layered("gateway:\n  skills:\n    pull-request-review:\n      items: null\n")
    assert volumes["skills-1"]["configMap"] == {"name": "dekopon-skill-pull-request-review", "defaultMode": 292}
    docs, _, _, volumes, gateway, _, _ = layered(candidates, "gateway:\n  skills:\n    pull-request-review: null\n")
    assert sorted(n for n in volumes if n.startswith("skills-")) == ["skills-0"]
    assert volumes["skills-0"]["configMap"]["name"] == "dekopon-skill-gh"
    assert [m["mountPath"] for m in gateway["volumeMounts"] if m["name"].startswith("skills-")] == [
        "/etc/dekopon-skills/gh",
    ]
    assert check_volumes(docs)["skills-1"]["configMap"] == {"name": "cand-prr", "defaultMode": 292}
    docs = layered(candidates, "configCheck:\n  gateway:\n    skills:\n      gh: null\n")[0]
    assert check_volumes(docs) == {"skills-0": {"name": "skills-0", "configMap": {
        "name": "cand-prr", "defaultMode": 292, "items": SKILLS["pull-request-review"]["items"],
    }}}


def test_obsolete_and_malformed_skill_values_fail_the_render():
    shape = "gateway.skills.<skill>: {configMap, items?}"
    check_shape = "configCheck.gateway.skills.<skill>: {configMap, items?}"
    cases = (
        (["--set", "gateway.skills.configMap=dekopon-skills"], shape),
        (["--set-json", 'gateway.skills.items=[{"key":"a","path":"a/SKILL.md"}]'], shape),
        (["--set", "configCheck.gateway.skillsConfigMap=dekopon-check-skills"], check_shape),
        (["--set-json", 'gateway.skills=[{"configMap":"dekopon-skill-gh"}]'], shape),
        (["--set", "gateway.skills.gh=dekopon-skill-gh"], shape),
        (["--set-json", 'gateway.skills.gh=["dekopon-skill-gh"]'], shape),
        (["--set-json", 'gateway.skills.gh={"configMap":"dekopon-skill-gh","items":"SKILL.md"}'], shape),
        (["--set", "configCheck.gateway.skills.configMap=dekopon-check-skills"], check_shape),
        (["--set-json", 'configCheck.gateway.skills=["dekopon-check-skill-gh"]'], check_shape),
        (["--set-json", 'configCheck.gateway.skills.gh={"items":[]}'], check_shape),
    )
    for args, named in cases:
        error = render_error("-f", str(DIRECTORY), *args)
        assert named in error, (args, error)
    for name in ("Gh", "gh--cli", "-gh", "gh_cli", "g" * 65):
        error = render_error("-f", str(DIRECTORY), "--set-json", f"gateway.skills.{name}=" + json.dumps({"configMap": "c"}))
        assert f'"{name}" is not a skill name' in error, (name, error)
    render("-f", str(DIRECTORY), "--set-json", "gateway.skills." + "g" * 64 + '={"configMap":"c"}')
    reserved = [{"name": "skills-0", "mountPath": "/vault", "volume": {"secret": {"secretName": "vault"}}}]
    error = render_error("-f", str(DIRECTORY), "--set-json", "broker.secretSourceVolumes=" + json.dumps(reserved))
    assert "reserved for skill volumes" in error, error


def test_a_skill_override_of_only_its_configmap_keeps_inherited_items():
    with tempfile.NamedTemporaryFile("w", suffix=".yaml") as override:
        override.write("gateway:\n  skills:\n    pull-request-review:\n      configMap: renamed\n")
        override.flush()
        _, _, _, volumes, _, _, _ = render("-f", str(DIRECTORY), "-f", override.name)
    assert volumes["skills-1"]["configMap"] == {
        "name": "renamed", "defaultMode": 292, "items": SKILLS["pull-request-review"]["items"],
    }


def test_against_config_mounts_the_live_catalog_from_the_deployment_source():
    for source in (
        ["--set", "gateway.catalog.existingConfigMap=live-agents", "--set", "gateway.catalog.existingConfigMapKey=live.yaml", "--set", "gateway.catalog.fileName=agents.yaml"],
        ["--set", "gateway.catalog.existingConfigMap=live-agents", "--set", "gateway.catalog.existingConfigMapKey="],
        ["--set", "gateway.catalog.existingConfigMap=", "--set", "gateway.catalog.inline=agents: []"],
    ):
        for against in ("", "live-gateway"):
            docs, _, _, deployment_volumes, _, _, _ = render(
                "-f", str(DIRECTORY), *source,
                "--set", "paths.catalogDir=/custom/live-catalog",
                "--set", "configCheck.enabled=true",
                "--set", "configCheck.gateway.configMap=candidate-gateway",
                "--set", "configCheck.gateway.catalogConfigMap=candidate-agents",
                "--set", "configCheck.gateway.againstConfigMap=" + against,
            )
            job = next(d for d in docs if d["kind"] == "Job")
            spec = job["spec"]["template"]["spec"]
            check = next(c for c in spec["containers"] if c["name"] == "check-gateway")
            volumes = {v["name"]: v for v in spec["volumes"]}
            if against:
                assert mounts(check)["catalog"] == {
                    "name": "catalog", "mountPath": "/custom/live-catalog", "readOnly": True,
                }
                assert volumes["catalog"] == deployment_volumes["catalog"]
            else:
                assert "catalog" not in mounts(check)
                assert "catalog" not in volumes


def test_control_tls_mounts_only_the_gateway_and_its_check():
    path = "/etc/dekopon-control-tls"
    mount = {"name": "control-tls", "mountPath": path, "readOnly": True}
    for secret in ("", "dekopon-control-tls"):
        extra = ("--set", f"gateway.control.tlsSecret={secret}") if secret else ()
        docs, _, pod, volumes, _, _, _ = render("-f", str(DIRECTORY), *CHECK, *extra)
        job = next(d for d in docs if d["kind"] == "Job" and d["metadata"]["name"].endswith("-config-check"))
        spec = job["spec"]["template"]["spec"]
        containers = pod["spec"]["initContainers"] + pod["spec"]["containers"] + spec["initContainers"] + spec["containers"]
        assert {c["name"] for c in containers} >= {"broker", "gateway", "check-gateway"}
        mounted = [
            (c["name"], m) for c in containers for m in c["volumeMounts"]
            if m["name"] == "control-tls" or m["mountPath"] == path
        ]
        assert mounted == ([("gateway", mount), ("check-gateway", mount)] if secret else []), mounted
        volume = {"name": "control-tls", "secret": {"secretName": secret}} if secret else None
        assert volumes.get("control-tls") == volume
        assert {v["name"]: v for v in spec["volumes"]}.get("control-tls") == volume


def test_control_tls_steps_around_a_broker_source_and_keeps_a_string_secret_name():
    source = {"name": "control-tls", "mountPath": "/var/run/dekopon-secrets/ca", "volume": {"secret": {"secretName": "broker-ca"}}}
    docs, _, pod, volumes, gateway, _, _ = render(
        "-f", str(DIRECTORY), *CHECK, "--set-json", "broker.secretSourceVolumes=" + json.dumps([source]),
        "--set-string", "gateway.control.tlsSecret=true",
    )
    names = [v["name"] for v in pod["spec"]["volumes"]]
    assert len(names) == len(set(names)), names
    assert volumes["control-tls"] == {"name": "control-tls", **source["volume"]}
    assert volumes["control-tls-1"] == {"name": "control-tls-1", "secret": {"secretName": "true"}}
    assert [m["name"] for m in gateway["volumeMounts"] if m["mountPath"] == "/etc/dekopon-control-tls"] == ["control-tls-1"]
    assert "control-tls" not in [m["name"] for m in gateway["volumeMounts"]]
    job = next(d for d in docs if d["kind"] == "Job" and d["metadata"]["name"].endswith("-config-check"))
    check = {v["name"]: v for v in job["spec"]["template"]["spec"]["volumes"]}
    assert check["control-tls"] == {"name": "control-tls", "secret": {"secretName": "true"}}


def test_console_trusts_the_gateway_otlp_ca():
    def certificate(container):
        return [e for e in container["env"] if e["name"] == "OTEL_EXPORTER_OTLP_CERTIFICATE"]

    base = (
        "--set", "gateway.enabled=true", "--set", "gateway.config.existingSecret=g",
        "--set", "gateway.catalog.existingConfigMap=agents", "--set", "console.enabled=true",
    )
    _, _, pod, _, gateway, _, _ = render(
        *base,
        "--set", "otlp.caBundle.configMap=otel-ca",
        "--set", "otlp.caBundle.key=ca.pem",
    )
    console = next(c for c in pod["spec"]["containers"] if c["name"] == "console")
    assert certificate(gateway)
    assert certificate(console) == certificate(gateway)
    assert mounts(console)["otlp-ca"] == mounts(gateway)["otlp-ca"]

    _, _, pod, _, _, _, _ = render(*base)
    console = next(c for c in pod["spec"]["containers"] if c["name"] == "console")
    assert not certificate(console)
    assert "otlp-ca" not in mounts(console)


if __name__ == "__main__":
    test_live_gateway_directory_and_nested_skills()
    test_inline_gateway_source_changes_without_broker_roll()
    test_an_inline_broker_edit_never_rolls_the_pod()
    test_restart_notice_names_only_copied_sources()
    test_broker_projections_and_init_copies()
    test_only_brokers_mount_the_live_directory_and_chart_peers()
    test_broker_check_projects_only_the_selected_configmap_ca()
    test_retired_source_names_and_paths_are_not_reserved()
    test_config_check_mounts_gateway_candidates_as_the_deployment_does()
    test_a_config_check_skill_without_items_inherits_the_live_items()
    test_a_null_skill_or_items_in_a_later_values_layer_removes_it()
    test_obsolete_and_malformed_skill_values_fail_the_render()
    test_a_skill_override_of_only_its_configmap_keeps_inherited_items()
    test_against_config_mounts_the_live_catalog_from_the_deployment_source()
    test_control_tls_mounts_only_the_gateway_and_its_check()
    test_control_tls_steps_around_a_broker_source_and_keeps_a_string_secret_name()
    test_console_trusts_the_gateway_otlp_ca()
