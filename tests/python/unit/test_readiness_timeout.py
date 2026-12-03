"""solace.readinessProbeTimeoutSeconds: opt-in timeout for the broker's readiness probe.

On GKE Autopilot with size dev the HA standby's readiness_check.sh takes 1.3 to
1.6 s, so the probe's implicit 1 s timeout keeps the standby not ready.
"""


def _broker_probe(resources):
    sts = next(r for r in resources if r["kind"] == "StatefulSet"
               and r["metadata"]["name"] == "test-release-pubsubplus")
    c = next(c for c in sts["spec"]["template"]["spec"]["containers"] if c["name"] == "pubsubplus")
    return c["readinessProbe"]


def test_readiness_timeout_unset_by_default(render_helm_template):
    probe = _broker_probe(render_helm_template({"solace": {"redundancy": True}}))
    assert "timeoutSeconds" not in probe


def test_readiness_timeout_rendered_when_set(render_helm_template):
    probe = _broker_probe(render_helm_template(
        {"solace": {"redundancy": True, "readinessProbeTimeoutSeconds": 5}}))
    assert probe["timeoutSeconds"] == 5
