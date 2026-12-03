"""Render tests for the AMQP bridge's broker setup Job, its RBAC and ConfigMap."""
import os

import yaml

RELEASE = "test-release"
NAME = "test-release-pubsubplus-amqp-bridge"
SCRIPT = os.path.join(
    os.path.dirname(os.path.abspath(__file__)),
    "..", "..", "..", "pubsubplus", "files", "amqp-bridge-setup.sh",
)
SETUP_SECRETS = [
    f"{NAME}-solace",
    f"{NAME}-semp",
    f"{NAME}-identities",
    f"{NAME}-create",
    f"{NAME}-identity-credentials",
]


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


def setup_job(resources):
    jobs = [j for j in find(resources, "Job") if j["metadata"]["name"].startswith(f"{NAME}-setup")]
    assert len(jobs) == 1, [j["metadata"]["name"] for j in jobs]
    return jobs[0]


def env_of(container):
    return {e["name"]: e for e in container.get("env", [])}


def test_setup_job_absent_when_disabled(render_helm_template):
    for values in (
        {"amqpBridge": {"enabled": False}},
        bridge(brokerSetup={"enabled": False}),
    ):
        resources = render_helm_template(values)
        names = [r["metadata"]["name"] for r in resources]
        assert not any(n.startswith(f"{NAME}-setup") for n in names), names


def test_jobs_named_per_revision(render_helm_template):
    job = setup_job(render_helm_template(bridge()))
    assert job["metadata"]["name"] == f"{NAME}-setup-r1"
    spec = job["spec"]
    assert spec["backoffLimit"] == 20
    assert spec["ttlSecondsAfterFinished"] == 3600
    assert spec["template"]["spec"]["restartPolicy"] == "OnFailure"


def test_setup_job_uses_broker_image_and_admin_secret(render_helm_template):
    job = setup_job(render_helm_template(bridge()))
    pod = job["spec"]["template"]["spec"]
    (c,) = pod["containers"]
    assert c["image"] == "solace/solace-pubsub-standard:latest"
    env = env_of(c)
    ref = env["ADMIN_PASSWORD"]["valueFrom"]["secretKeyRef"]
    assert ref == {"name": "test-release-pubsubplus-secrets", "key": "username_admin_password"}
    assert env["ADMIN_USER"]["value"] == "admin"
    assert env["SEMP_URL"]["value"] == "http://test-release-pubsubplus.default.svc:8080"
    assert env["VPN"]["value"] == "amqp-bridge"
    assert env["PREFIX"]["value"] == "svc-1/"
    assert env["MAX_INSTANCES"]["value"] == "3"
    assert env["NAME"]["value"] == NAME
    assert env["NAMESPACE"]["value"] == "default"
    assert env["RELEASE"]["value"] == RELEASE
    assert env["SPOOL_MB"]["value"] == "5000"
    # the chart's pod securityContext
    assert pod["securityContext"] == {"fsGroup": 1000002, "runAsUser": 1000001}
    assert pod["serviceAccountName"] == f"{NAME}-setup"
    assert pod["automountServiceAccountToken"] is True
    # Autopilot: requests set, CPU:memory between 1:1 and 1:6.5 (vCPU : GiB)
    req = c["resources"]["requests"]
    cpu = float(req["cpu"].rstrip("m")) / 1000 if req["cpu"].endswith("m") else float(req["cpu"])
    mem_gib = float(req["memory"].rstrip("Mi")) / 1024
    assert 1 <= mem_gib / cpu <= 6.5


def test_setup_job_mounts_script_configmap(render_helm_template):
    resources = render_helm_template(bridge())
    (cm,) = find(resources, "ConfigMap", f"{NAME}-setup")
    with open(SCRIPT) as f:
        assert cm["data"]["setup.sh"] == f.read()
    pod = setup_job(resources)["spec"]["template"]["spec"]
    vols = {v["name"]: v for v in pod["volumes"]}
    assert any(v.get("configMap", {}).get("name") == f"{NAME}-setup" for v in vols.values())


def test_setup_job_never_mounts_admin_secret_into_bridge(render_helm_template):
    for deployment in ("companion", "sidecar"):
        resources = render_helm_template(bridge(deployment=deployment))
        job_name = setup_job(resources)["metadata"]["name"]
        for r in resources:
            if r["kind"] not in ("Deployment", "StatefulSet", "Job", "Pod"):
                continue
            if r["metadata"]["name"] == job_name:
                continue
            spec = r["spec"].get("template", {}).get("spec", r["spec"])
            for c in spec.get("containers", []):
                if "bridge" not in c["name"]:
                    continue
                assert "test-release-pubsubplus-secrets" not in yaml.dump(c), c["name"]
                assert "username_admin_password" not in yaml.dump(c), c["name"]


def test_setup_rbac_scoped_to_namespace(render_helm_template):
    resources = render_helm_template(bridge())
    assert not find(resources, "ClusterRole")
    assert not find(resources, "ClusterRoleBinding")
    (sa,) = find(resources, "ServiceAccount", f"{NAME}-setup")
    assert sa["automountServiceAccountToken"] is True
    (role,) = find(resources, "Role", f"{NAME}-setup")
    rules = role["rules"]
    for rule in rules:
        assert rule["apiGroups"] == [""]
        assert rule["resources"] == ["secrets"]
    named = [r for r in rules if "resourceNames" in r]
    unnamed = [r for r in rules if "resourceNames" not in r]
    assert len(named) == 1 and sorted(named[0]["verbs"]) == ["get", "patch"]
    assert sorted(named[0]["resourceNames"]) == sorted(SETUP_SECRETS)
    assert len(unnamed) == 1 and unnamed[0]["verbs"] == ["create"]
    (rb,) = find(resources, "RoleBinding", f"{NAME}-setup")
    assert rb["roleRef"] == {"apiGroup": "rbac.authorization.k8s.io", "kind": "Role", "name": f"{NAME}-setup"}
    assert rb["subjects"] == [{"kind": "ServiceAccount", "name": f"{NAME}-setup", "namespace": "default"}]


def test_sidecar_max_instances_follows_broker_pods(render_helm_template):
    values = bridge(deployment="sidecar")
    values["solace"] = {"redundancy": True}
    env = env_of(setup_job(render_helm_template(values))["spec"]["template"]["spec"]["containers"][0])
    assert env["MAX_INSTANCES"]["value"] == "3"
    env = env_of(setup_job(render_helm_template(bridge(deployment="sidecar")))["spec"]["template"]["spec"]["containers"][0])
    assert env["MAX_INSTANCES"]["value"] == "1"
