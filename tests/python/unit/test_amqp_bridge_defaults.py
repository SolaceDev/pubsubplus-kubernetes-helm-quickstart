import os
import subprocess

import pytest

GOLDEN_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "golden")


def _render_raw(helm_executable, base_chart_dir, extra_args):
    chart_path = os.path.join(base_chart_dir, "pubsubplus")
    cmd = [
        helm_executable,
        "template",
        "test-release",
        chart_path,
        "--namespace",
        "default",
        "--set",
        "solace.usernameAdminPassword=golden",
        *extra_args,
    ]
    # Bytes, not text: text mode's universal newlines would hide a CRLF/LF change.
    result = subprocess.run(cmd, capture_output=True)
    if result.returncode != 0:
        raise Exception(f"Helm template rendering failed: {result.stderr.decode(errors='replace')}")
    return result.stdout


@pytest.mark.parametrize(
    "golden_name, extra_args",
    [
        ("default-nonha.yaml", []),
        ("default-ha.yaml", ["--set", "solace.redundancy=true"]),
    ],
    ids=["nonha", "ha"],
)
def test_default_render_unchanged(
    helm_executable, base_chart_dir, golden_name, extra_args
):
    """Default render must stay byte-identical (raw bytes, line endings included)."""
    with open(os.path.join(GOLDEN_DIR, golden_name), "rb") as f:
        expected = f.read()
    assert _render_raw(helm_executable, base_chart_dir, extra_args) == expected
