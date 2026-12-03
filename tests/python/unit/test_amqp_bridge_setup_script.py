"""Tests for pubsubplus/files/amqp-bridge-setup.sh, sourced with SETUP_LIB_ONLY=1.

They need sh and openssl on the machine that runs them.
"""
import base64
import hashlib
import json
import os
import subprocess

import pytest

SCRIPT = os.path.abspath(os.path.join(
    os.path.dirname(os.path.abspath(__file__)),
    "..", "..", "..", "pubsubplus", "files", "amqp-bridge-setup.sh",
))


def run_lib(body, tmp_path, env=None):
    """Source the script's functions in sh, then run body. Returns stdout."""
    full_env = dict(os.environ, SETUP_LIB_ONLY="1", WORK=str(tmp_path))
    full_env.update(env or {})
    result = subprocess.run(
        ["sh", "-c", f'. "{SCRIPT}"\n{body}'],
        capture_output=True, text=True, env=full_env, cwd=str(tmp_path),
    )
    assert result.returncode == 0, result.stderr
    return result.stdout


def test_lib_only_does_not_run_main(tmp_path):
    # main would fail at once: none of its environment is set
    assert run_lib("echo sourced", tmp_path) == "sourced\n"


def test_identity_hash_is_48_chars(tmp_path):
    out = run_lib('identity_hash pw', tmp_path)
    assert out.endswith("\n") and "\n" not in out[:-1]
    assert len(out.strip()) == 48


def test_identity_hash_verifies(tmp_path):
    raw = base64.b64decode(run_lib('identity_hash pw', tmp_path).strip())
    salt, digest = raw[:4], raw[4:]
    assert hashlib.sha256(salt + b"pw").digest() == digest


def test_identity_hash_salts_differ(tmp_path):
    out = run_lib('identity_hash pw; identity_hash pw', tmp_path).split()
    assert len(out) == 2 and out[0] != out[1]


def test_identities_json_has_three_identities_with_powers(tmp_path):
    out = run_lib('identities_json p1 p2 p3', tmp_path)
    doc = json.loads(out)
    assert doc["format"] == 1
    ids = {i["name"]: i for i in doc["identities"]}
    assert set(ids) == {"provisioner", "support", "manager"}
    assert ids["provisioner"]["powers"] == ["provider.operate"]
    assert ids["support"]["powers"] == ["provider.read", "provider.diagnose"]
    assert ids["manager"]["powers"] == ["management.administrator"]
    for name, pw in (("provisioner", b"p1"), ("support", b"p2"), ("manager", b"p3")):
        (entry,) = ids[name]["passwords"]
        assert entry["hashing_algorithm"] == "rabbit_password_hashing_sha256"
        assert len(entry["password_hash"]) == 48
        raw = base64.b64decode(entry["password_hash"])
        assert hashlib.sha256(raw[:4] + pw).digest() == raw[4:]


def test_credentials_json_has_no_trailing_newline(tmp_path):
    out = run_lib('credentials_json support abc123', tmp_path)
    assert json.loads(out) == {"name": "support", "password": "abc123"}
    assert not out.endswith("\n")


SECRET_COMPACT = json.dumps({
    "kind": "Secret",
    "metadata": {
        "name": "x",
        "labels": {"username": "decoy"},
        "managedFields": [{"fieldsV1": {"f:data": {".": {}, "f:username": {}}}}],
    },
    "data": {
        "username": base64.b64encode(b"amqp-bridge").decode(),
        "identities.json": base64.b64encode(b'{"format": 1}').decode(),
    },
    "type": "Opaque",
}, separators=(",", ":"))


@pytest.mark.parametrize("tool", ["python3", "sed"])
@pytest.mark.parametrize("pretty", [False, True])
def test_secret_value_reads_data_keys(tmp_path, tool, pretty):
    text = json.dumps(json.loads(SECRET_COMPACT), indent=2) if pretty else SECRET_COMPACT
    (tmp_path / "resp").write_text(text)
    env = {"JSON_TOOL": tool}
    assert run_lib('secret_value username < resp', tmp_path, env) == base64.b64encode(b"amqp-bridge").decode()
    assert run_lib('secret_value identities.json < resp', tmp_path, env) == base64.b64encode(b'{"format": 1}').decode()
    assert run_lib('secret_value password < resp || echo absent', tmp_path, env) == "absent\n"


@pytest.mark.parametrize("tool", ["python3", "sed"])
def test_json_string_reads_password(tmp_path, tool):
    (tmp_path / "c.json").write_text('{"name": "manager", "password": "0f1e2d"}')
    assert run_lib('json_string password < c.json', tmp_path, {"JSON_TOOL": tool}) == "0f1e2d"


# k8s_api is replaced by a stub: GET answers from $WORK/stub-get-<code>, POST is recorded.
STUB = r'''
k8s_api() {
  case $1 in
  GET) cat "$WORK/stub-body" > "$WORK/resp" 2>/dev/null || :; cat "$WORK/stub-code" ;;
  POST) cp "$3" "$WORK/posted.json"; echo "$1 $2" >> "$WORK/calls"; echo 201 ;;
  PATCH) cp "$3" "$WORK/patched.json"; echo "$1 $2" >> "$WORK/calls"; echo 200 ;;
  esac
}
NAMESPACE=ns RELEASE=rel
'''


def test_ensure_secret_creates_when_absent(tmp_path):
    (tmp_path / "stub-code").write_text("404")
    out = run_lib(STUB + '''
printf '%s' newuser > u; printf '%s' newpass > p
ensure_secret my-secret username="$WORK/u" password="$WORK/p"
echo "created=$SECRET_CREATED"
cat u; echo; cat p
''', tmp_path)
    assert out.splitlines()[-3:] == ["created=1", "newuser", "newpass"]
    assert (tmp_path / "calls").read_text() == "POST /api/v1/namespaces/ns/secrets\n"
    body = json.loads((tmp_path / "posted.json").read_text())
    assert body["metadata"]["name"] == "my-secret"
    assert body["metadata"]["labels"]["app.kubernetes.io/instance"] == "rel"
    assert base64.b64decode(body["data"]["username"]) == b"newuser"
    assert base64.b64decode(body["data"]["password"]) == b"newpass"  # no trailing newline


def test_ensure_secret_reuses_existing_values(tmp_path):
    (tmp_path / "stub-code").write_text("200")
    (tmp_path / "stub-body").write_text(json.dumps({"data": {
        "username": base64.b64encode(b"olduser").decode(),
        "password": base64.b64encode(b"oldpass").decode(),
    }}))
    out = run_lib(STUB + '''
printf '%s' newuser > u; printf '%s' newpass > p
ensure_secret my-secret username="$WORK/u" password="$WORK/p"
echo "created=$SECRET_CREATED"
cat u; echo; cat p
''', tmp_path)
    assert out.splitlines()[-3:] == ["created=0", "olduser", "oldpass"]
    assert not (tmp_path / "calls").exists()
    # values never reach stdout beyond what the test itself printed
    assert "oldpass" not in out.splitlines()[0]


def test_ensure_secret_fails_on_missing_key(tmp_path):
    (tmp_path / "stub-code").write_text("200")
    (tmp_path / "stub-body").write_text(json.dumps({"data": {"username": "eA=="}}))
    result = subprocess.run(
        ["sh", "-c", f'. "{SCRIPT}"\n{STUB}\nprintf x > p; ensure_secret s password="$WORK/p"'],
        capture_output=True, text=True, cwd=str(tmp_path),
        env=dict(os.environ, SETUP_LIB_ONLY="1", WORK=str(tmp_path)),
    )
    assert result.returncode != 0
    assert "password" in result.stderr


@pytest.mark.parametrize("response,tolerate,ok", [
    ('<rpc-reply semp-version="soltr/10_0"><execute-result code="ok"/></rpc-reply>', "", True),
    ('<rpc-reply><execute-result code="fail" reason="Already Exists" reason-code="10"/></rpc-reply>', "", False),
    ('<rpc-reply><execute-result code="fail" reason="Already Exists" reason-code="10"/></rpc-reply>', "exists", True),
    ('<rpc-reply><execute-result code="fail" reason="Not Found"/></rpc-reply>', "exists", False),
])
def test_semp1_result(tmp_path, response, tolerate, ok):
    (tmp_path / "r.xml").write_text(response)
    out = run_lib(f'if semp1_result_ok "$WORK/r.xml" "{tolerate}"; then echo ok; else echo fail; fi', tmp_path)
    assert out == ("ok\n" if ok else "fail\n")


def test_max_connections_per_client_username(tmp_path):
    out = run_lib('MAX_INSTANCES=3; max_connections', tmp_path)
    assert int(out) >= 3 * (3 + 2)


def test_script_is_posix(tmp_path):
    # dash, where present, is the strictest /bin/sh the broker image could have
    for shell in ("sh", "dash", "bash"):
        if subprocess.run(["sh", "-c", f"command -v {shell}"], capture_output=True).returncode:
            continue
        result = subprocess.run([shell, "-n", SCRIPT], capture_output=True, text=True)
        assert result.returncode == 0, (shell, result.stderr)


# --- identities.json kept in step with the credentials ------------------------

def test_identity_hash_matches(tmp_path):
    out = run_lib('''
h=$(identity_hash secret1)
identity_hash_matches "$h" secret1 && echo match
identity_hash_matches "$h" secret2 || echo nomatch
identity_hash_matches "c2FsdA==" secret1 || echo short
''', tmp_path)
    assert out.split() == ["match", "nomatch", "short"]


def test_identities_match(tmp_path):
    out = run_lib('''
identities_json p1 p2 p3 > ids.json
identities_match ids.json p1 p2 p3 && echo ok
identities_match ids.json p1 p2 bad || echo stale
identities_match ids.json p2 p1 p3 || echo swapped
''', tmp_path)
    assert out.split() == ["ok", "stale", "swapped"]


# A file-backed fake API server. PATCH fails while $WORK/patch-fails exists.
STORE_STUB = r'''
k8s_api() {
  ks_name=${2##*/}
  case $1 in
  GET) if [ -f "$STORE/$ks_name" ]; then cp "$STORE/$ks_name" "$WORK/resp"; echo 200; else echo 404; fi ;;
  POST) ks_name=$(python3 -c 'import json,sys;print(json.load(open(sys.argv[1]))["metadata"]["name"])' "$3")
        cp "$3" "$STORE/$ks_name"; echo 201 ;;
  PATCH) if [ -f "$WORK/patch-fails" ]; then echo 500; return; fi
         python3 -c 'import json,sys;a=json.load(open(sys.argv[1]));a["data"].update(json.load(open(sys.argv[2]))["data"]);json.dump(a,open(sys.argv[1],"w"))' "$STORE/$ks_name" "$3"
         echo "PATCH $ks_name" >> "$WORK/calls"; echo 200 ;;
  esac
}
NAMESPACE=ns RELEASE=rel NAME=b
'''


def store_identities_consistent(store):
    def sec(n):
        d = json.loads((store / f"b-{n}").read_text())["data"]
        return {k: base64.b64decode(v) for k, v in d.items()}
    creds = {"provisioner": json.loads(sec("create")["credentials.json"])["password"]}
    for k, v in sec("identity-credentials").items():
        creds[k[:-len(".json")]] = json.loads(v)["password"]
    ids = json.loads(sec("identities")["identities.json"])["identities"]
    for i in ids:
        raw = base64.b64decode(i["passwords"][0]["password_hash"])
        if hashlib.sha256(raw[:4] + creds[i["name"]].encode()).digest() != raw[4:]:
            return False
    return True


def run_setup_secrets(tmp_path, store, expect_ok=True):
    work = tmp_path / "work"
    work.mkdir(exist_ok=True)
    result = subprocess.run(
        ["sh", "-c", f'. "{SCRIPT}"\n{STORE_STUB}\nsetup_secrets'],
        capture_output=True, text=True, cwd=str(tmp_path),
        env=dict(os.environ, SETUP_LIB_ONLY="1", WORK=str(work), STORE=str(store)),
    )
    assert (result.returncode == 0) == expect_ok, result.stderr
    return result


def test_setup_secrets_repairs_identities_after_failed_patch(tmp_path):
    store = tmp_path / "store"
    store.mkdir()
    run_setup_secrets(tmp_path, store)
    assert store_identities_consistent(store)
    # credentials lost: the next run makes new ones, and its PATCH of -identities fails
    (store / "b-identity-credentials").unlink()
    (tmp_path / "work").mkdir(exist_ok=True)
    (tmp_path / "work" / "patch-fails").write_text("")
    run_setup_secrets(tmp_path, store, expect_ok=False)
    assert not store_identities_consistent(store)
    # the retry creates nothing, yet must still repair the hashes
    (tmp_path / "work" / "patch-fails").unlink()
    run_setup_secrets(tmp_path, store)
    assert store_identities_consistent(store)


def test_setup_secrets_leaves_matching_identities_alone(tmp_path):
    store = tmp_path / "store"
    store.mkdir()
    run_setup_secrets(tmp_path, store)
    before = (store / "b-identities").read_text()
    run_setup_secrets(tmp_path, store)
    assert (store / "b-identities").read_text() == before
    assert not (tmp_path / "work" / "calls").exists()


def test_main_writes_secrets_before_waiting_for_semp(tmp_path):
    # In sidecar mode the broker pod mounts the bridge Secrets, so the broker
    # (and its SEMP) cannot start until they exist: write them first.
    steps = "wait_for_semp setup_secrets ensure_vpn ensure_client_profile " \
            "ensure_acl_profile ensure_client_username ensure_semp_user"
    stubs = "\n".join(f'{s}() {{ echo {s}; }}' for s in steps.split())
    out = run_lib(
        f"{stubs}\nmain",
        tmp_path,
        env=dict(SEMP_URL="http://x", ADMIN_USER="a", ADMIN_PASSWORD="p", VPN="v",
                 PREFIX="svc-1/", MAX_INSTANCES="3", SPOOL_MB="1", NAME="b",
                 NAMESPACE="ns", RELEASE="rel"),
    )
    order = out.split()
    assert order.index("setup_secrets") < order.index("wait_for_semp")
    assert order[-1] == "complete"


def run_wait_for_semp(tmp_path, codes):
    """Run wait_for_semp against a stub curl that answers each code in turn."""
    (tmp_path / "codes").write_text("\n".join(codes) + "\n")
    stub = '''
curl() {
  c=$(head -n 1 "$WORK/codes"); sed 1d "$WORK/codes" > "$WORK/codes.n"; mv "$WORK/codes.n" "$WORK/codes"
  echo "x" >> "$WORK/curl-calls"
  [ "$c" = 000 ] && { printf 000; return 7; }
  printf '%s' "$c"
}
sleep() { :; }
'''
    return subprocess.run(
        ["sh", "-c", f'. "{SCRIPT}"\n{stub}\nwait_for_semp'],
        capture_output=True, text=True, cwd=str(tmp_path),
        env=dict(os.environ, SETUP_LIB_ONLY="1", WORK=str(tmp_path), SEMP_URL="http://semp",
                 ADMIN_USER="admin", ADMIN_PASSWORD="secret-pw", SEMP_WAIT_TRIES="10"),
    )


@pytest.mark.parametrize("code", ["401", "403"])
def test_wait_for_semp_fails_at_once_on_refused_credentials(tmp_path, code):
    result = run_wait_for_semp(tmp_path, [code, "200"])
    assert result.returncode != 0
    assert (tmp_path / "curl-calls").read_text().count("x") == 1
    assert "solace.usernameAdminPasswordSecretName" in result.stderr
    assert "secret-pw" not in result.stdout + result.stderr


def test_wait_for_semp_retries_connection_errors_and_5xx(tmp_path):
    result = run_wait_for_semp(tmp_path, ["000", "503", "500", "200"])
    assert result.returncode == 0, result.stderr
    assert (tmp_path / "curl-calls").read_text().count("x") == 4
    assert "SEMP is up" in result.stdout
