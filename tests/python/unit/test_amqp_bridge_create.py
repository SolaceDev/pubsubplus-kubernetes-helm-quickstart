"""Render tests for the AMQP bridge's service create Job and ConfigMap."""
RELEASE = "test-release"
NAME = "test-release-pubsubplus-amqp-bridge"
FULL = "test-release-pubsubplus"


def bridge(**overrides):
    block = {
        "enabled": True,
        "image": {"repository": "example.io/solace-amqp091-bridge", "tag": "1.0.0"},
    }
    block.update(overrides)
    return {"amqpBridge": block}


def create_job(resources):
    jobs = [r for r in resources if r["kind"] == "Job" and r["metadata"]["name"].startswith(f"{NAME}-create")]
    assert len(jobs) == 1
    return jobs[0]


def conf(resources):
    cms = [r for r in resources if r["kind"] == "ConfigMap" and r["metadata"]["name"] == f"{NAME}-config"]
    assert len(cms) == 1
    return cms[0]["data"]["service.conf"]


def args(values):
    return create_job(values)["spec"]["template"]["spec"]["containers"][0]["args"]


def test_create_job_args_companion(render_helm_template):
    assert args(render_helm_template(bridge())) == [
        "service", "create", "--id", "test-release-svc-1",
        "--config", "/config/service.conf",
        "--address", f"{NAME}-0.{NAME}-nodes.default.svc:15690",
    ]


def test_create_job_args_sidecar(render_helm_template):
    assert args(render_helm_template(bridge(deployment="sidecar"))) == [
        "service", "create", "--id", "test-release-svc-1",
        "--config", "/config/service.conf",
        "--address", f"{FULL}-0.{FULL}-discovery.default.svc:15690",
    ]


def test_create_job_tls(render_helm_template):
    res = render_helm_template(bridge(tls={"private": "my-private"}))
    pod = create_job(res)["spec"]["template"]["spec"]
    a = pod["containers"][0]["args"]
    assert a[-1] == f"https://{NAME}-0.{NAME}-nodes.default.svc:15690"
    env = {e["name"]: e for e in pod["containers"][0]["env"]}
    assert env["SAB_CLIENT_CA"]["value"] == "/private/ca.crt"
    assert {"name": "private", "secret": {"secretName": "my-private", "defaultMode": 288}} in pod["volumes"]


def test_create_job_security_and_secrets(render_helm_template):
    job = create_job(render_helm_template(bridge()))
    pod = job["spec"]["template"]["spec"]
    assert pod["automountServiceAccountToken"] is False
    assert pod["enableServiceLinks"] is False
    assert pod["securityContext"]["fsGroup"] == 65532
    assert pod["restartPolicy"] == "OnFailure"
    c = pod["containers"][0]
    assert c["securityContext"]["readOnlyRootFilesystem"] is True
    env = {e["name"]: e for e in c["env"]}
    assert "SAB_CLIENT_CA" not in env
    assert env["SAB_SECRET_DEFAULT_PASS"]["valueFrom"]["secretKeyRef"] == {
        "name": f"{NAME}-create", "key": "default-pass"}
    assert env["SAB_CLIENT_CREDENTIALS"]["value"] == "/create/credentials.json"
    assert c["resources"]["requests"] == {"cpu": "250m", "memory": "256Mi"}
    assert job["spec"]["backoffLimit"] == 20
    assert job["spec"]["ttlSecondsAfterFinished"] == 3600


def test_create_body_does_not_follow_replicas(render_helm_template):
    # Every revision's create Job runs service create with the same --id, and
    # the bridge refuses the same --id with another body (operation_id_in_use),
    # as on GKE when replicas went from 2 to 3. So service.conf must not
    # depend on the replica count: no cluster size hint.
    two = conf(render_helm_template(bridge(companion={"replicas": 2, "maxReplicas": 3})))
    three = conf(render_helm_template(bridge(companion={"replicas": 3, "maxReplicas": 3})))
    assert two == three
    assert "target_cluster_size_hint" not in three
    side = render_helm_template(bridge(deployment="sidecar"))
    assert "target_cluster_size_hint" not in conf(side)


def test_no_listener_keys(render_helm_template):
    c = conf(render_helm_template(bridge()))
    assert "listeners" not in c and "ssl_options" not in c


def test_extra_config_appended(render_helm_template):
    c = conf(render_helm_template(bridge(serviceCreate={"extraConfig": "log.level = debug\nfoo = bar"})))
    assert c.rstrip("\n").endswith("default_pass = $(SAB_SECRET_DEFAULT_PASS)\nlog.level = debug\nfoo = bar")


def test_default_pass_is_reference_not_value(render_helm_template):
    c = conf(render_helm_template(bridge()))
    assert "default_pass = $(SAB_SECRET_DEFAULT_PASS)" in c
    assert "default_user = app" in c
    assert "bridge.emulated_version = 4.4" in c


def test_jobs_named_per_revision(render_helm_template):
    assert create_job(render_helm_template(bridge()))["metadata"]["name"] == f"{NAME}-create-r1"


def test_create_absent_when_disabled(render_helm_template):
    for values in ({"amqpBridge": {"enabled": False}}, bridge(serviceCreate={"enabled": False})):
        names = [r["metadata"]["name"] for r in render_helm_template(values)]
        assert f"{NAME}-config" not in names
        assert not any(n.startswith(f"{NAME}-create") for n in names)
