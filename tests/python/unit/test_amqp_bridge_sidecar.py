"""Render tests for the AMQP bridge's sidecar mode."""
import os
import shutil
import subprocess

import yaml

FULL = "test-release-pubsubplus"
NAME = f"{FULL}-amqp-bridge"
SECRETS_DIR = "/etc/solace-amqp091-bridge/secrets/"


def bridge(**overrides):
    block = {
        "enabled": True,
        "deployment": "sidecar",
        "image": {"repository": "example.io/solace-amqp091-bridge", "tag": "1.0.0"},
    }
    block.update(overrides)
    return {"amqpBridge": block}


HA = {"solace": {"redundancy": True}}


def with_ha(values):
    return {**values, **HA}


def find(resources, kind, name=None):
    return [
        r for r in resources
        if r["kind"] == kind and (name is None or r["metadata"]["name"] == name)
    ]


def broker_sts(resources):
    (s,) = find(resources, "StatefulSet", FULL)
    return s


def pod_spec(resources):
    return broker_sts(resources)["spec"]["template"]["spec"]


def sidecar(resources):
    (c,) = [c for c in pod_spec(resources)["containers"] if c["name"] == "amqp-bridge"]
    return c


def env_of(c):
    return {e["name"]: e for e in c["env"]}


def test_sidecar_container_added_to_broker_pods(render_helm_template):
    r = render_helm_template(bridge())
    names = [c["name"] for c in pod_spec(r)["containers"]]
    assert names == ["pubsubplus", "amqp-bridge"]
    c = sidecar(r)
    assert c["image"] == "example.io/solace-amqp091-bridge:1.0.0"
    assert c["args"] == ["serve"]
    sc = c["securityContext"]
    assert sc["runAsUser"] == 65532 and sc["runAsGroup"] == 65532
    assert sc["runAsNonRoot"] is True
    assert sc["readOnlyRootFilesystem"] is True
    assert sc["allowPrivilegeEscalation"] is False
    assert sc["capabilities"] == {"drop": ["ALL"]}
    assert sc["seccompProfile"] == {"type": "RuntimeDefault"}
    env = env_of(c)
    assert env["SAB_NODE_PORT"]["value"] == "5673"
    assert env["SAB_MANAGEMENT_PORT"]["value"] == "15673"
    assert env["SAB_SMF_HOSTS"]["value"] == f"tcp://{FULL}.default.svc:55555"
    assert env["SAB_SEMP_URLS"]["value"] == f"http://{FULL}.default.svc:8080"
    assert env["SAB_NODE_NAME"]["value"] == (
        f"rabbit@$(POD_NAME).{FULL}-discovery.$(POD_NAMESPACE)")
    # Broker pod securityContext is untouched.
    assert "runAsUser" not in pod_spec(r).get("securityContext", {}) or \
        pod_spec(r)["securityContext"]["runAsUser"] != 65532
    assert pod_spec(r)["securityContext"]["fsGroup"] == 1000002


def test_sidecar_secrets_whole_volumes_no_subpath(render_helm_template):
    r = render_helm_template(bridge())
    mounts = [m for m in sidecar(r)["volumeMounts"]]
    assert {m["mountPath"] for m in mounts} == {
        SECRETS_DIR + "solace", SECRETS_DIR + "semp", SECRETS_DIR + "identities"}
    assert all("subPath" not in m and m["readOnly"] for m in mounts)
    vols = {v["name"]: v for v in pod_spec(r)["volumes"]}
    for kind in ("solace", "semp", "identities"):
        assert vols[f"secret-{kind}"]["secret"] == {
            "secretName": f"{NAME}-{kind}", "defaultMode": 288}


def test_no_admin_secret_in_sidecar_container(render_helm_template):
    r = render_helm_template(bridge())
    vols = {v["name"]: v for v in pod_spec(r)["volumes"]}
    admin_secret = vols["admin-secrets"]["secret"]["secretName"]
    c = sidecar(r)
    assert "admin-secrets" not in [m["name"] for m in c["volumeMounts"]]
    assert admin_secret not in yaml.dump(c)
    for e in c["env"]:
        ref = e.get("valueFrom", {})
        assert "secretKeyRef" not in ref
    # The broker container legitimately mounts it.
    broker = pod_spec(r)["containers"][0]
    assert "admin-secrets" in [m["name"] for m in broker["volumeMounts"]]


def test_sidecar_has_liveness_only(render_helm_template):
    c = sidecar(render_helm_template(bridge()))
    probe = c["livenessProbe"]["httpGet"]
    assert probe["path"] == "/probe/live"
    assert probe["port"] == "private"
    assert "readinessProbe" not in c and "startupProbe" not in c


def test_sidecar_liveness_tolerates_slow_bridge(render_helm_template):
    # Every sidecar restart takes the broker pod out of its Service: give it room.
    live = sidecar(render_helm_template(bridge()))["livenessProbe"]
    assert live["failureThreshold"] >= 3
    assert live["initialDelaySeconds"] >= 30
    assert live["periodSeconds"] >= 20


def test_sidecar_ports_avoid_broker_5672(render_helm_template):
    r = render_helm_template(bridge())
    c = sidecar(r)
    assert {p["name"]: p["containerPort"] for p in c["ports"]} == {
        "private": 15690, "amqp": 5673, "management": 15673}
    ports = [p["containerPort"] for ct in pod_spec(r)["containers"]
             for p in ct.get("ports", [])]
    assert 5672 not in [p["containerPort"] for p in c["ports"]]
    assert len(ports) == len(set(ports))


def test_sidecar_autopilot_resources(render_helm_template):
    res = sidecar(render_helm_template(bridge()))["resources"]
    cpu = int(res["requests"]["cpu"].rstrip("m")) / 1000
    mem_gi = int(res["requests"]["memory"].rstrip("Mi")) / 1024
    assert 1 <= mem_gi / cpu <= 6.5


def test_sidecar_customer_service_selects_all_broker_pods(render_helm_template):
    r = render_helm_template(bridge())
    (svc,) = find(r, "Service", NAME)
    assert svc["spec"]["selector"] == {
        "app.kubernetes.io/name": "pubsubplus",
        "app.kubernetes.io/instance": "test-release"}
    assert "active" not in svc["spec"]["selector"]
    assert [(p["name"], p["port"], p["targetPort"]) for p in svc["spec"]["ports"]] == [
        ("amqp", 5672, "amqp"), ("management", 15672, "management")]
    (priv,) = find(r, "Service", f"{NAME}-private")
    assert priv["spec"]["ports"][0]["port"] == 15690
    assert "active" not in priv["spec"]["selector"]
    assert not find(r, "Service", f"{NAME}-nodes")
    # The broker Service keeps its own selector.
    (bsvc,) = find(r, "Service", FULL)
    assert bsvc["spec"]["selector"]["active"] == "true"


def test_sidecar_discovery_service_nonha_only(render_helm_template):
    r = render_helm_template(bridge())
    (d,) = find(r, "Service", f"{FULL}-discovery")
    assert d["spec"]["clusterIP"] == "None"
    assert d["spec"]["publishNotReadyAddresses"] is True
    assert d["spec"]["selector"] == {
        "app.kubernetes.io/name": "pubsubplus",
        "app.kubernetes.io/instance": "test-release"}
    assert [p["port"] for p in d["spec"]["ports"]] == [15690]
    # With redundancy the chart's own -discovery Service serves.
    r = render_helm_template(with_ha(bridge()))
    (d,) = find(r, "Service", f"{FULL}-discovery")
    assert 15690 not in [p["port"] for p in d["spec"]["ports"]]
    # Not rendered at all for companion.
    r = render_helm_template(bridge(deployment="companion"))
    assert not find(r, "Service", f"{FULL}-discovery")


def test_sidecar_max_instances(render_helm_template):
    nonha = env_of(sidecar(render_helm_template(bridge())))
    ha = env_of(sidecar(render_helm_template(with_ha(bridge()))))
    assert nonha["SAB_MAX_INSTANCES"]["value"] == "1"
    assert ha["SAB_MAX_INSTANCES"]["value"] == "3"


SA_DIR = "/var/run/secrets/kubernetes.io/serviceaccount"


def test_broker_container_and_probes_unchanged_in_sidecar(render_helm_template):
    # Unchanged apart from the projected ServiceAccount token mount.
    for extra in ({}, HA):
        base = render_helm_template(dict(extra))
        sc = render_helm_template(with_ha(bridge()) if extra else bridge())
        broker = pod_spec(sc)["containers"][0]
        broker["volumeMounts"] = [m for m in broker["volumeMounts"] if m["mountPath"] != SA_DIR]
        assert broker == pod_spec(base)["containers"][0]


def test_sidecar_token_mounted_in_broker_only(render_helm_template):
    for values in (bridge(), with_ha(bridge())):
        spec = pod_spec(render_helm_template(values))
        assert spec["automountServiceAccountToken"] is False
        broker, bridge_c = spec["containers"]
        (mount,) = [m for m in broker["volumeMounts"] if m["mountPath"] == SA_DIR]
        assert mount["readOnly"] is True
        assert all(not m["mountPath"].startswith("/var/run/secrets")
                   for m in bridge_c["volumeMounts"])
        (vol,) = [v for v in spec["volumes"] if v["name"] == mount["name"]]
        sources = vol["projected"]["sources"]
        assert sources[0]["serviceAccountToken"]["path"] == "token"
        assert sources[1]["configMap"] == {
            "name": "kube-root-ca.crt", "items": [{"key": "ca.crt", "path": "ca.crt"}]}
        assert sources[2]["downwardAPI"]["items"] == [
            {"path": "namespace", "fieldRef": {"apiVersion": "v1", "fieldPath": "metadata.namespace"}}]


def test_token_automount_untouched_without_sidecar(render_helm_template):
    for values in ({}, bridge(deployment="companion")):
        spec = pod_spec(render_helm_template(values))
        assert "automountServiceAccountToken" not in spec
        assert all(m["mountPath"] != SA_DIR for m in spec["containers"][0]["volumeMounts"])


def test_no_companion_statefulset_in_sidecar(render_helm_template):
    r = render_helm_template(bridge())
    assert not find(r, "StatefulSet", NAME)
    assert not find(r, "PodDisruptionBudget", NAME)


def test_sidecar_pull_secret_on_broker_pod(render_helm_template):
    img = {"repository": "r.io/b", "tag": "1", "pullSecretName": "bridge-pull"}
    r = render_helm_template(bridge(image=img))
    assert {"name": "bridge-pull"} in pod_spec(r)["imagePullSecrets"]


def notes_renderer(helm_executable, base_chart_dir, tmp_path):
    """Return values -> rendered NOTES.txt text.

    `helm install --dry-run=client` still insists on reaching an API server
    (helm 3.14), so render NOTES.txt as an ordinary template from a chart copy.
    """
    chart = tmp_path / "chart"
    shutil.copytree(os.path.join(base_chart_dir, "pubsubplus"), chart)
    notes_src = (chart / "templates" / "NOTES.txt").read_text()
    (chart / "templates" / "_zz.tpl").write_text(
        '{{- define "zz.notes" -}}' + notes_src + "{{- end -}}")
    (chart / "templates" / "zz-notes.yaml").write_text(
        'apiVersion: v1\nkind: ConfigMap\nmetadata: {name: zz}\n'
        'data: {notes: {{ include "zz.notes" . | toJson }}}\n')

    def notes(values):
        f = tmp_path / "v.yaml"
        f.write_text(yaml.dump(values))
        out = subprocess.run(
            [helm_executable, "template", "test-release", str(chart),
             "--namespace", "default", "-f", str(f),
             "--show-only", "templates/zz-notes.yaml"],
            capture_output=True, text=True)
        assert out.returncode == 0, out.stderr
        return yaml.safe_load(out.stdout)["data"]["notes"]

    return notes


def test_notes_warn_sidecar_with_redundancy(helm_executable, base_chart_dir, tmp_path):
    notes = notes_renderer(helm_executable, base_chart_dir, tmp_path)
    text = notes(with_ha(bridge()))
    assert "roll the broker pods" in text and "companion" in text
    assert "roll the broker pods" not in notes(bridge())
    assert "roll the broker pods" not in notes(with_ha(bridge(deployment="companion")))


def test_notes_warn_public_customer_service(helm_executable, base_chart_dir, tmp_path):
    notes = notes_renderer(helm_executable, base_chart_dir, tmp_path)
    warning = "AMQP bridge customer Service warning"
    for mode in ("companion", "sidecar"):
        text = notes(bridge(deployment=mode))
        assert warning in text
        assert "networking.gke.io/load-balancer-type" in text and "ClusterIP" in text
        assert warning not in notes(bridge(deployment=mode, customerService={"type": "ClusterIP"}))
    assert warning not in notes({})
