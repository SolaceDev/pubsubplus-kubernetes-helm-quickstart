import os
import shutil
import subprocess
import time

import pytest

pytestmark = pytest.mark.skipif(
    shutil.which("bash") is None, reason="needs bash to run the readiness script"
)

SEMP_STUB = r"""#!/bin/bash
while getopts "n:p:u:q:v:c:t" opt; do
  case "$opt" in
    q) query=$OPTARG ;;
    v) value=$OPTARG ;;
  esac
done
case "$value" in
  *redundancy-status*) echo "${REDUNDANCY:-Up}" ;;
  *activity*) echo "${ACTIVITY:-Mate Active}" ;;
  */config-sync/status/oper-status*) echo "${CONFIGSYNC:-Up}" ;;
  *local/tables/table*) echo 2 ;;
  *"sync-state='In-Sync']"*) echo "${INSYNC_COUNT:-2}" ;;
  *current-load*) echo "soltr_10.26.0" ;;
  *) echo "" ;;
esac
"""

CURL_STUB = r"""#!/bin/bash
case "$*" in
  *5550/health-check*) printf "%s" "${HEALTH:-503}" ;;
  *) exit 0 ;;
esac
"""


@pytest.fixture
def readiness(render_helm_template, tmp_path):
    resources = render_helm_template(
        {"solace": {"redundancy": True, "usernameAdminPassword": "pw"}}
    )
    configmap = next(r for r in resources if r["kind"] == "ConfigMap")
    script = configmap["data"]["readiness_check.sh"]

    bin_dir = tmp_path / "bin"
    work = tmp_path / "work"
    bin_dir.mkdir()
    work.mkdir()
    stubs = {
        "semp_query.sh": SEMP_STUB,
        "curl": CURL_STUB,
        "xmllint": "#!/bin/bash\ncat\n",
        "hostname": '#!/bin/bash\necho "${POD_NAME}"\n',
    }
    for name, body in stubs.items():
        path = bin_dir / name
        path.write_text(body)
        path.chmod(0o755)
    (work / "labels").write_text('active="false"\n')
    (work / "password").write_text("pw")

    script = (
        script.replace("/tmp/", "@WORK@/")
        .replace("/usr/sw/var/", "@WORK@/")
        .replace("/mnt/disks/solace/semp_query.sh", str(bin_dir / "semp_query.sh"))
        .replace("/mnt/disks/secrets/admin/username_admin_password", str(work / "password"))
        .replace("/etc/podinfo/labels", str(work / "labels"))
        .replace("@WORK@", str(work))
    )
    script_path = work / "readiness_check.sh"
    script_path.write_text(script)

    def run(pod="rel-pubsubplus-1", **state):
        env = dict(os.environ, PATH=f"{bin_dir}:{os.environ['PATH']}", POD_NAME=pod)
        env.update({k: str(v) for k, v in state.items()})
        return subprocess.run(
            ["bash", str(script_path)], env=env, capture_output=True, text=True
        ).returncode

    run.work = work
    return run


def make_ready(run, **state):
    run(**state)
    assert run(**state) == 0


def test_fresh_standby_not_ready_while_redundancy_down(readiness):
    assert readiness(REDUNDANCY="Down") == 1
    assert readiness(REDUNDANCY="Down") == 1


def test_ready_standby_stays_ready_while_peer_restarts(readiness):
    make_ready(readiness)
    assert readiness(REDUNDANCY="Down") == 0
    assert readiness(REDUNDANCY="Down") == 0


def test_ready_standby_fails_after_grace_window(readiness):
    make_ready(readiness)
    assert readiness(REDUNDANCY="Down") == 0
    (readiness.work / "peer_down_since").write_text(str(int(time.time()) - 3600))
    assert readiness(REDUNDANCY="Down") == 1
    assert readiness(REDUNDANCY="Down") == 1


def test_grace_window_restarts_after_redundancy_recovers(readiness):
    make_ready(readiness)
    assert readiness(REDUNDANCY="Down") == 0
    (readiness.work / "peer_down_since").write_text(str(int(time.time()) - 3600))
    assert readiness() == 0
    assert readiness(REDUNDANCY="Down") == 0


def test_config_sync_failure_clears_grace(readiness):
    make_ready(readiness)
    assert readiness(CONFIGSYNC="Down", INSYNC_COUNT=1) == 1
    assert readiness(REDUNDANCY="Down") == 1


def test_standby_without_active_mate_not_ready(readiness):
    make_ready(readiness)
    assert readiness(REDUNDANCY="Down", ACTIVITY="Local Inactive") == 1


def test_previously_active_node_stays_ready_as_standby_while_peer_restarts(readiness):
    assert readiness(pod="rel-pubsubplus-0", HEALTH=200) == 0
    assert readiness(pod="rel-pubsubplus-0", REDUNDANCY="Down") == 0


def test_monitor_still_not_ready_while_redundancy_down(readiness):
    make_ready(readiness, pod="rel-pubsubplus-2")
    assert readiness(pod="rel-pubsubplus-2", REDUNDANCY="Down") == 1
