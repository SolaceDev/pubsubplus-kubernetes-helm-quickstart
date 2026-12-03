import pytest


def bridge(**overrides):
    block = {
        "enabled": True,
        "image": {"repository": "example.io/solace-amqp091-bridge", "tag": "1.0.0"},
    }
    block.update(overrides)
    return {"amqpBridge": block}


def test_enabled_requires_image(render_helm_template):
    with pytest.raises(Exception, match="amqpBridge.image.repository"):
        render_helm_template({"amqpBridge": {"enabled": True}})


def test_enabled_requires_tag_or_digest(render_helm_template):
    with pytest.raises(Exception, match="tag or amqpBridge.image.digest"):
        render_helm_template(
            {"amqpBridge": {"enabled": True, "image": {"repository": "x.io/b"}}}
        )


def test_invalid_deployment_rejected(render_helm_template):
    with pytest.raises(Exception, match="deployment"):
        render_helm_template(bridge(deployment="daemonset"))


def test_max_below_replicas_rejected(render_helm_template):
    with pytest.raises(Exception, match="maxReplicas"):
        render_helm_template(bridge(companion={"replicas": 3, "maxReplicas": 2}))


def test_service_prefix_needs_trailing_slash(render_helm_template):
    with pytest.raises(Exception, match="amqpBridge.service"):
        render_helm_template(bridge(service="svc-1"))


def test_valid_enabled_values_render(render_helm_template):
    # brokerSetup and serviceCreate off: validate.yaml and helpers render no object of their own
    resources = render_helm_template(bridge(brokerSetup={"enabled": False}, serviceCreate={"enabled": False}))
    assert all(r["kind"] != "Job" for r in resources)


def test_disabled_ignores_bad_values(render_helm_template):
    render_helm_template({"amqpBridge": {"enabled": False, "service": "x", "companion": {"replicas": 3, "maxReplicas": 2}}})
