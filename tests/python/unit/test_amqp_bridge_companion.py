"""Render tests for the AMQP bridge's companion StatefulSet, Services and PDB."""
import copy
import re

import pytest

NAME = "test-release-pubsubplus-amqp-bridge"
FULL = "test-release-pubsubplus"
SECRETS_DIR = "/etc/solace-amqp091-bridge/secrets/"


def bridge(**overrides):
    block = {
        "enabled": True,
        "image": {"repository": "example.io/solace-amqp091-bridge", "tag": "1.0.0"},
    }
    block.update(overrides)
    return {"amqpBridge": block}


def find(resources, kind, name=None):
    return [
        r for r in resources
        if r["kind"] == kind and (name is None or r["metadata"]["name"] == name)
    ]


def sts(resources, name=NAME):
    (s,) = find(resources, "StatefulSet", name)
    return s


def container(resources):
    (c,) = sts(resources)["spec"]["template"]["spec"]["containers"]
    return c


def env_of(c):
    return {e["name"]: e for e in c["env"]}


def test_companion_renders_statefulset_three_replicas_parallel(render_helm_template):
    r = render_helm_template(bridge())
    s = sts(r)
    assert s["spec"]["replicas"] == 3
    assert s["spec"]["podManagementPolicy"] == "Parallel"
    assert s["spec"]["serviceName"] == f"{NAME}-nodes"
    pod = s["spec"]["template"]["spec"]
    assert pod["terminationGracePeriodSeconds"] == 150
    assert pod["automountServiceAccountToken"] is False
    c = container(r)
    assert c["image"] == "example.io/solace-amqp091-bridge:1.0.0"
    assert c["startupProbe"]["httpGet"]["path"] == "/probe/startup"
    assert c["livenessProbe"]["httpGet"]["path"] == "/probe/live"
    assert c["readinessProbe"]["httpGet"]["path"] == "/probe/ready"
    assert c["readinessProbe"]["httpGet"]["port"] == "private"
    # a single failed liveness check must not restart the bridge
    assert c["livenessProbe"]["failureThreshold"] == 3
    assert find(r, "PodDisruptionBudget", NAME)[0]["spec"]["maxUnavailable"] == 1
    assert find(r, "ServiceAccount", NAME)[0]["automountServiceAccountToken"] is False


def test_companion_absent_when_disabled_or_sidecar(render_helm_template):
    for values in ({"amqpBridge": {"enabled": False}}, bridge(deployment="sidecar")):
        r = render_helm_template(values)
        assert not find(r, "StatefulSet", NAME)
        assert not find(r, "Service", f"{NAME}-nodes")
    # The customer Service <name> exists in sidecar mode (sidecar-services.yaml).
    assert not find(render_helm_template({"amqpBridge": {"enabled": False}}), "Service", NAME)


def test_companion_pod_security_restricted(render_helm_template):
    r = render_helm_template(bridge())
    pod = sts(r)["spec"]["template"]["spec"]
    sc = pod["securityContext"]
    assert sc["runAsUser"] == 65532 and sc["runAsGroup"] == 65532
    assert sc["runAsNonRoot"] is True
    assert sc["fsGroup"] == 65532
    assert sc["seccompProfile"] == {"type": "RuntimeDefault"}
    csc = container(r)["securityContext"]
    assert csc["readOnlyRootFilesystem"] is True
    assert csc["allowPrivilegeEscalation"] is False
    assert csc["capabilities"] == {"drop": ["ALL"]}


def test_secrets_mounted_whole_no_subpath(render_helm_template):
    r = render_helm_template(bridge())
    pod = sts(r)["spec"]["template"]["spec"]
    mounts = [m for m in container(r)["volumeMounts"] if m["mountPath"].startswith(SECRETS_DIR)]
    assert {m["mountPath"] for m in mounts} == {
        SECRETS_DIR + "solace", SECRETS_DIR + "semp", SECRETS_DIR + "identities"}
    assert all("subPath" not in m and m["readOnly"] for m in mounts)
    vols = {v["name"]: v["secret"] for v in pod["volumes"]}
    assert vols["secret-solace"] == {"secretName": f"{NAME}-solace", "defaultMode": 288}
    assert vols["secret-semp"]["secretName"] == f"{NAME}-semp"
    assert vols["secret-identities"]["secretName"] == f"{NAME}-identities"
    assert all(v["defaultMode"] == 288 for v in vols.values())


def test_broker_addresses_use_service(render_helm_template):
    env = env_of(container(render_helm_template(bridge())))
    assert env["SAB_SMF_HOSTS"]["value"] == f"tcp://{FULL}.default.svc:55555"
    assert env["SAB_SEMP_URLS"]["value"] == f"http://{FULL}.default.svc:8080"
    assert env["SAB_QUEUE_OPEN_QUOTA_MB"]["value"] == "800000"
    assert env["SAB_SERVICE"]["value"] == "svc-1/"
    assert env["SAB_SMF_VPN"]["value"] == "amqp-bridge"
    assert env["SAB_NODE_NAME"]["value"] == f"rabbit@$(POD_NAME).{NAME}-nodes.$(POD_NAMESPACE)"


def test_max_instances_env_equals_max_replicas(render_helm_template):
    r = render_helm_template(bridge(companion={"replicas": 3, "maxReplicas": 5}))
    assert env_of(container(r))["SAB_MAX_INSTANCES"]["value"] == "5"


def test_digest_wins_over_tag(render_helm_template):
    img = {"repository": "r.io/b", "tag": "1.0", "digest": "sha256:abc"}
    r = render_helm_template(bridge(image=img))
    assert container(r)["image"] == "r.io/b@sha256:abc"


def test_pull_secret(render_helm_template):
    img = {"repository": "r.io/b", "tag": "1", "pullSecretName": "pull"}
    r = render_helm_template(bridge(image=img))
    assert sts(r)["spec"]["template"]["spec"]["imagePullSecrets"] == [{"name": "pull"}]


def test_customer_service_ports_and_type(render_helm_template):
    r = render_helm_template(bridge(
        customerService={"type": "ClusterIP", "annotations": {"a": "b"}},
        ports={"amqp": 5600, "management": 15600}))
    (svc,) = find(r, "Service", NAME)
    assert svc["spec"]["type"] == "ClusterIP"
    assert svc["metadata"]["annotations"] == {"a": "b"}
    assert [(p["name"], p["port"]) for p in svc["spec"]["ports"]] == [
        ("amqp", 5600), ("management", 15600)]
    assert find(render_helm_template(bridge()), "Service", NAME)[0]["spec"]["type"] == "LoadBalancer"
    (priv,) = find(r, "Service", f"{NAME}-private")
    assert priv["spec"]["type"] == "ClusterIP"
    assert priv["spec"]["ports"][0]["port"] == 15690


def test_nodes_service_publishes_not_ready(render_helm_template):
    r = render_helm_template(bridge())
    (svc,) = find(r, "Service", f"{NAME}-nodes")
    assert svc["spec"]["clusterIP"] == "None"
    assert svc["spec"]["publishNotReadyAddresses"] is True


# Pre-existing broker-chart RBAC objects: names up to 253 characters are legal there.
BASE_RBAC = ("-podtagupdater", "-serviceaccounts-to-podtagupdater")


@pytest.mark.parametrize("mode", ["companion", "sidecar"])
def test_names_fit_63_chars(render_helm_template, mode):
    long_release = "a" * 40
    r = render_helm_template(
        {**bridge(deployment=mode), "solace": {"redundancy": True}}, release_name=long_release)
    r2 = render_helm_template(
        {**bridge(deployment=mode), "fullnameOverride": "b" * 53}, release_name=long_release)
    for res in (r, r2):
        named = [x for x in res if not x["metadata"]["name"].endswith(BASE_RBAC)]
        names = [x["metadata"]["name"] for x in named]
        assert any(n.endswith("-amqp-bridge-private") for n in names)
        jobs = [n for n in names if re.search(r"-(create|setup)-r1$", n)]
        assert len(jobs) == 2, names
        assert all(len(n) <= 63 for n in names), names
        # Job names become the job-name pod label: leave room for a 4-digit revision.
        assert all(len(n) - 1 + 4 <= 63 for n in jobs), jobs
        # StatefulSet names: <name>-<10-char hash> is the controller-revision-hash label.
        bridge_sts = [x["metadata"]["name"] for x in find(res, "StatefulSet")
                      if "amqp-bridge" in x["metadata"]["name"]]
        assert all(len(n) <= 52 for n in bridge_sts), bridge_sts
    for s in find(r, "StatefulSet"):
        assert len(s["metadata"]["name"]) <= 52


def test_default_names_unchanged(render_helm_template):
    r = render_helm_template(bridge(), release_name="amqp-poc")
    names = {x["metadata"]["name"] for x in r}
    assert "amqp-poc-pubsubplus-amqp-bridge" in names
    assert "amqp-poc-pubsubplus-amqp-bridge-create-r1" in names


def test_broker_statefulset_unchanged_in_companion_mode(render_helm_template):
    base = render_helm_template({})
    with_bridge = render_helm_template(bridge())
    assert find(base, "StatefulSet", FULL)[0] == find(with_bridge, "StatefulSet", FULL)[0]


def test_autopilot_resources(render_helm_template):
    r = render_helm_template(bridge(resources={"memoryMi": 1024, "cpuRequest": "250m", "cpuLimit": "500m"}))
    res = container(r)["resources"]
    assert res["requests"] == {"cpu": "250m", "memory": "1024Mi"}
    assert res["limits"] == {"cpu": "500m", "memory": "1024Mi"}
    res = container(render_helm_template(bridge()))["resources"]
    assert res["requests"] == {"cpu": "250m", "memory": "512Mi"}
    assert res["limits"] == {"memory": "512Mi"}


def test_no_admin_secret_in_bridge_pods(render_helm_template):
    r = render_helm_template(bridge())
    s = sts(r)
    text = repr(s)
    assert f"{FULL}-secrets" not in text
    assert "username_admin_password" not in text
    assert f"{NAME}-create" not in text and "identity-credentials" not in text


TLS = {"tls": {"enabled": True, "serverCertificatesSecret": "srv"}}


def test_broker_tls_addresses_and_mount(render_helm_template):
    v = bridge(tls={"listeners": "", "private": "", "broker": "broker-ca"})
    v.update(copy.deepcopy(TLS))
    r = render_helm_template(v)
    env = env_of(container(r))
    assert env["SAB_SMF_HOSTS"]["value"] == f"tcps://{FULL}.default.svc:55443"
    assert env["SAB_SEMP_URLS"]["value"] == f"https://{FULL}.default.svc:1943"
    pod = sts(r)["spec"]["template"]["spec"]
    assert {"name": "secret-broker", "secret": {"secretName": "broker-ca", "defaultMode": 288}} in pod["volumes"]
    assert any(m["mountPath"] == SECRETS_DIR + "broker" and "subPath" not in m
               for m in container(r)["volumeMounts"])


def test_broker_tls_needs_both_switches(render_helm_template):
    only_bridge = render_helm_template(bridge(tls={"listeners": "", "private": "", "broker": "ca"}))
    assert env_of(container(only_bridge))["SAB_SMF_HOSTS"]["value"].startswith("tcp://")
    assert "secret-broker" not in repr(sts(only_bridge))
    v = bridge()
    v.update(copy.deepcopy(TLS))
    r = render_helm_template(v)
    assert env_of(container(r))["SAB_SMF_HOSTS"]["value"].startswith("tcp://")


def test_listeners_and_private_tls_mounts(render_helm_template):
    r = render_helm_template(bridge(tls={"listeners": "lst", "private": "prv", "broker": ""}))
    pod = sts(r)["spec"]["template"]["spec"]
    vols = {v["name"]: v["secret"]["secretName"] for v in pod["volumes"]}
    assert vols["tls-listeners"] == "lst" and vols["secret-private"] == "prv"
    paths = {m["mountPath"] for m in container(r)["volumeMounts"]}
    assert "/etc/solace-amqp091-bridge/tls/listeners" in paths
    assert SECRETS_DIR + "private" in paths
    assert container(r)["readinessProbe"]["httpGet"]["scheme"] == "HTTPS"


@pytest.mark.parametrize("companion, msg", [
    ({"replicas": 3, "maxReplicas": 2}, "maxReplicas (2)"),
])
def test_validation_echoes_values(render_helm_template, companion, msg):
    with pytest.raises(Exception) as e:
        render_helm_template(bridge(companion=companion))
    assert msg in str(e.value)


def test_service_prefix_failure_echoes_value(render_helm_template):
    with pytest.raises(Exception) as e:
        render_helm_template(bridge(service="svc-x"))
    assert "svc-x" in str(e.value)


def test_existing_secrets_override_names(render_helm_template):
    r = render_helm_template(bridge(existingSecrets={"solace": "my-solace", "identities": "my-ids"}))
    vols = {v["name"]: v["secret"]["secretName"] for v in sts(r)["spec"]["template"]["spec"]["volumes"]}
    assert vols["secret-solace"] == "my-solace"
    assert vols["secret-identities"] == "my-ids"
    assert vols["secret-semp"] == f"{NAME}-semp"
