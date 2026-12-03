#!/bin/sh
# Prepares the Solace broker for the AMQP 0-9-1 bridge and writes the Secrets
# the bridge pods mount. Rendered into a ConfigMap and run by the setup Job.
#
# Safe to run again: passwords are generated only when their Secret is
# created; on a later run the Secrets' values are applied to the broker again.
# Never prints a password. Keep `set -x` off.
#
# Environment: SEMP_URL ADMIN_USER ADMIN_PASSWORD VPN PREFIX MAX_INSTANCES
#              SPOOL_MB NAME NAMESPACE RELEASE
# SETUP_LIB_ONLY=1 defines the functions and returns before main (tests).
set -eu

K8S_API=${K8S_API:-https://kubernetes.default.svc}
SA_DIR=${SA_DIR:-/var/run/secrets/kubernetes.io/serviceaccount}
# Broker object names. Management usernames are at most 32 characters.
SOLACE_USER=${SOLACE_USER:-amqp-bridge}
SEMP_USER=${SEMP_USER:-amqp-bridge-semp}
PROFILE=${PROFILE:-amqp-bridge}
if [ -z "${JSON_TOOL:-}" ]; then
  if command -v python3 >/dev/null 2>&1; then JSON_TOOL=python3; else JSON_TOOL=sed; fi
fi

log() { printf '%s\n' "$*"; }
die() { printf 'ERROR: %s\n' "$*" >&2; exit 1; }

# From the bridge docs ("The provider identities"), verbatim.
identity_hash() (
  dir=$(mktemp -d) || exit 1
  trap 'rm -f "$dir/salt" "$dir/digest"; rmdir "$dir"' EXIT
  head -c 4 /dev/urandom > "$dir/salt" &&
    printf '%s' "$1" | cat "$dir/salt" - | openssl dgst -sha256 -binary > "$dir/digest" &&
    [ $(($(wc -c < "$dir/salt"))) -eq 4 ] &&
    [ $(($(wc -c < "$dir/digest"))) -eq 32 ] &&
    hash=$(cat "$dir/salt" "$dir/digest" | base64) &&
    [ ${#hash} -eq 48 ] &&
    echo "$hash"
)

# identity_hash_matches <hash> <password>: the hash (base64 of a 4-byte salt
# and SHA-256 of salt and password) was made from this password.
identity_hash_matches() (
  dir=$(mktemp -d) || exit 1
  trap 'rm -rf "$dir"' EXIT
  printf '%s' "$1" | base64 -d > "$dir/raw" 2>/dev/null || exit 1
  [ $(($(wc -c < "$dir/raw"))) -eq 36 ] || exit 1
  head -c 4 "$dir/raw" > "$dir/salt" &&
    want=$(tail -c 32 "$dir/raw" | od -An -tx1 | tr -d ' \n') &&
    got=$(printf '%s' "$2" | cat "$dir/salt" - | openssl dgst -sha256 -binary | od -An -tx1 | tr -d ' \n') &&
    [ -n "$want" ] && [ "$want" = "$got" ]
)

# identities_match <identities.json> <provisioner-pw> <support-pw> <manager-pw>:
# each of the three identities holds a hash of its password (any one of its
# hashes, as during a rotation).
identities_match() {
  im_pairs=$(grep -oE '"(name|password_hash)": *"[^"]*"' "$1") || return 1
  im_cur= im_p=0 im_s=0 im_m=0
  while IFS= read -r im_line; do
    im_val=$(printf '%s' "$im_line" | sed 's/^"[a-z_]*": *"\(.*\)"$/\1/')
    case $im_line in
    '"name"'*) im_cur=$im_val ;;
    *)
      case $im_cur in
      provisioner) identity_hash_matches "$im_val" "$2" && im_p=1 ;;
      support) identity_hash_matches "$im_val" "$3" && im_s=1 ;;
      manager) identity_hash_matches "$im_val" "$4" && im_m=1 ;;
      esac
      ;;
    esac
  done <<IM_EOF
$im_pairs
IM_EOF
  [ "$im_p$im_s$im_m" = 111 ]
}

new_password() { openssl rand -hex 16; }

b64() { base64 | tr -d '\n'; }

# credentials_json <identity> <password>: a credentials file, no trailing newline.
credentials_json() { printf '{"name": "%s", "password": "%s"}' "$1" "$2"; }

# identities_json <provisioner-pw> <support-pw> <manager-pw>
identities_json() {
  ih_p=$(identity_hash "$1") && ih_s=$(identity_hash "$2") && ih_m=$(identity_hash "$3") ||
    die "identity_hash failed"
  printf '{"format": 1, "identities": ['
  printf '{"name": "provisioner", "powers": ["provider.operate"], "passwords": [{"hashing_algorithm": "rabbit_password_hashing_sha256", "password_hash": "%s"}]}, ' "$ih_p"
  printf '{"name": "support", "powers": ["provider.read", "provider.diagnose"], "passwords": [{"hashing_algorithm": "rabbit_password_hashing_sha256", "password_hash": "%s"}]}, ' "$ih_s"
  printf '{"name": "manager", "powers": ["management.administrator"], "passwords": [{"hashing_algorithm": "rabbit_password_hashing_sha256", "password_hash": "%s"}]}' "$ih_m"
  printf ']}'
}

# max_connections: client-profile connections per client username. The bridge
# checks 3 x (SAB_MAX_INSTANCES + 2); twice that leaves room for reconnects,
# as the bridge docs' example figures do.
max_connections() { echo $((2 * 3 * (MAX_INSTANCES + 2))); }

# secret_value <key> < secret.json: prints .data[key] (base64), fails if absent.
secret_value() {
  if [ "$JSON_TOOL" = python3 ]; then
    python3 -c 'import json,sys
v = (json.load(sys.stdin).get("data") or {}).get(sys.argv[1])
sys.stdout.write(v) if v else sys.exit(1)' "$1"
  else
    # data holds only flat "key":"base64" pairs; base64 has no quotes, commas or braces
    sv_key=$(printf '%s' "$1" | sed 's/[.[\*^$/]/\\&/g')
    sv_val=$(tr -d ' \t\r\n' | sed -n 's/.*"data":{\([^}]*\)}.*/\1/p' | tr ',' '\n' |
      sed -n "s/^\"$sv_key\":\"\\([^\"]*\\)\"\$/\\1/p")
    [ -n "$sv_val" ] || return 1
    printf '%s' "$sv_val"
  fi
}

# json_string <key> < flat.json: prints a top-level string value.
json_string() {
  if [ "$JSON_TOOL" = python3 ]; then
    python3 -c 'import json,sys
v = json.load(sys.stdin).get(sys.argv[1])
sys.stdout.write(v) if isinstance(v, str) else sys.exit(1)' "$1"
  else
    js_val=$(sed -n "s/.*\"$1\": *\"\\([^\"]*\\)\".*/\\1/p")
    [ -n "$js_val" ] || return 1
    printf '%s' "$js_val"
  fi
}

# k8s_api <method> <path> [body-file]: body to $WORK/resp, prints the HTTP code.
k8s_api() {
  if [ ! -f "$WORK/k8s-auth" ]; then
    (umask 077 && printf 'Authorization: Bearer %s\n' "$(cat "$SA_DIR/token")" > "$WORK/k8s-auth")
  fi
  set -- "$@" ""
  case $1 in PATCH) ka_type=application/merge-patch+json ;; *) ka_type=application/json ;; esac
  if [ -n "$3" ]; then
    ka_c=$(curl -sS -o "$WORK/resp" -w '%{http_code}' --cacert "$SA_DIR/ca.crt" -H "@$WORK/k8s-auth" \
      -X "$1" -H "Content-Type: $ka_type" --data-binary "@$3" "$K8S_API$2") || ka_c=000
  else
    ka_c=$(curl -sS -o "$WORK/resp" -w '%{http_code}' --cacert "$SA_DIR/ca.crt" -H "@$WORK/k8s-auth" \
      -X "$1" "$K8S_API$2") || ka_c=000
  fi
  echo "$ka_c"
}

# secret_body <name> <key=file>...: a Secret manifest to $WORK/body.
secret_body() {
  sb_name=$1; shift
  {
    printf '{"apiVersion": "v1", "kind": "Secret", "type": "Opaque", "metadata": {"name": "%s", ' "$sb_name"
    printf '"labels": {"app.kubernetes.io/instance": "%s", "app.kubernetes.io/name": "amqp-bridge", ' "$RELEASE"
    printf '"app.kubernetes.io/managed-by": "amqp-bridge-setup"}}, "data": {'
    sb_sep=
    for sb_kv; do
      printf '%s"%s": "%s"' "$sb_sep" "${sb_kv%%=*}" "$(b64 < "${sb_kv#*=}")"
      sb_sep=', '
    done
    printf '}}'
  } > "$WORK/body"
}

# ensure_secret <name> <key=file>...
# Each file holds a freshly generated value. If the Secret exists, the files
# are overwritten with its values; if not, it is created from the files.
# Sets SECRET_CREATED to 1 or 0.
ensure_secret() {
  es_name=$1; shift
  es_code=$(k8s_api GET "/api/v1/namespaces/$NAMESPACE/secrets/$es_name")
  case $es_code in
  200)
    for es_kv; do
      es_val=$(secret_value "${es_kv%%=*}" < "$WORK/resp") ||
        die "Secret $es_name has no key ${es_kv%%=*}"
      printf '%s' "$es_val" | base64 -d > "${es_kv#*=}"
    done
    SECRET_CREATED=0
    log "Secret $es_name exists: using its values"
    ;;
  404)
    secret_body "$es_name" "$@"
    es_code=$(k8s_api POST "/api/v1/namespaces/$NAMESPACE/secrets" "$WORK/body")
    rm -f "$WORK/body"
    case $es_code in
    201) SECRET_CREATED=1; log "Secret $es_name created" ;;
    409) ensure_secret "$es_name" "$@" ;;  # made meanwhile: take its values
    *) die "creating Secret $es_name: HTTP $es_code" ;;
    esac
    ;;
  *) die "reading Secret $es_name: HTTP $es_code" ;;
  esac
}

# patch_secret <name> <key=file>...: replaces those keys' values.
patch_secret() {
  ps_name=$1
  secret_body "$@"
  ps_code=$(k8s_api PATCH "/api/v1/namespaces/$NAMESPACE/secrets/$ps_name" "$WORK/body")
  rm -f "$WORK/body"
  [ "$ps_code" = 200 ] || die "patching Secret $ps_name: HTTP $ps_code"
  log "Secret $ps_name updated"
}

setup_secrets() {
  printf '%s' "$SOLACE_USER" > "$WORK/solace-username"
  new_password | tr -d '\n' > "$WORK/solace-password"
  ensure_secret "$NAME-solace" username="$WORK/solace-username" password="$WORK/solace-password"

  printf '%s' "$SEMP_USER" > "$WORK/semp-username"
  new_password | tr -d '\n' > "$WORK/semp-password"
  ensure_secret "$NAME-semp" username="$WORK/semp-username" password="$WORK/semp-password"

  credentials_json provisioner "$(new_password)" > "$WORK/credentials.json"
  new_password | tr -d '\n' > "$WORK/default-pass"
  ensure_secret "$NAME-create" credentials.json="$WORK/credentials.json" default-pass="$WORK/default-pass"

  credentials_json support "$(new_password)" > "$WORK/support.json"
  credentials_json manager "$(new_password)" > "$WORK/manager.json"
  ensure_secret "$NAME-identity-credentials" support.json="$WORK/support.json" manager.json="$WORK/manager.json"

  # identities.json holds the hashes of the passwords the credentials files hold
  ss_p=$(json_string password < "$WORK/credentials.json") || die "no password in $NAME-create credentials.json"
  ss_s=$(json_string password < "$WORK/support.json") || die "no password in $NAME-identity-credentials support.json"
  ss_m=$(json_string password < "$WORK/manager.json") || die "no password in $NAME-identity-credentials manager.json"
  identities_json "$ss_p" "$ss_s" "$ss_m" > "$WORK/identities.json"
  cp "$WORK/identities.json" "$WORK/identities-new.json"
  ensure_secret "$NAME-identities" identities.json="$WORK/identities.json"
  # Check the stored hashes against the stored passwords rather than trusting
  # what this run created: an earlier run may have died before its PATCH.
  if [ "$SECRET_CREATED" = 0 ] && ! identities_match "$WORK/identities.json" "$ss_p" "$ss_s" "$ss_m"; then
    log "Secret $NAME-identities does not match the credentials: rewriting it"
    patch_secret "$NAME-identities" identities.json="$WORK/identities-new.json"
  fi
}

# --- SEMP --------------------------------------------------------------------

# Admin credentials go to curl through a config file, never its arguments.
admin_curl_config() {
  if [ ! -f "$WORK/admin.curl" ]; then
    ac_pw=$(printf '%s' "$ADMIN_PASSWORD" | sed 's/[\\"]/\\&/g')
    (umask 077 && printf 'user = "%s:%s"\n' "$ADMIN_USER" "$ac_pw" > "$WORK/admin.curl")
  fi
}

wait_for_semp() {
  admin_curl_config
  wf_i=0
  while :; do
    wf_code=$(curl -sS -o /dev/null -w '%{http_code}' -K "$WORK/admin.curl" \
      "$SEMP_URL/SEMP/v2/config/about/api" 2>/dev/null) || :
    [ "$wf_code" = 200 ] && { log "SEMP is up"; return 0; }
    # Refused credentials never fix themselves. The usual cause: a reinstall on kept PVCs minted a
    # new admin password that the broker, which kept the old one, refuses.
    case $wf_code in
    401 | 403) die "SEMP at $SEMP_URL refused the admin credentials (HTTP $wf_code). On a reinstall over kept broker PVCs, set solace.usernameAdminPasswordSecretName to a Secret that outlives the release and holds the broker's admin password" ;;
    esac
    wf_i=$((wf_i + 1))
    # the Job's backoff retries a pod that gives up
    [ "$wf_i" -lt "${SEMP_WAIT_TRIES:-60}" ] || die "SEMP not reachable at $SEMP_URL (HTTP ${wf_code:-none})"
    log "waiting for SEMP (HTTP ${wf_code:-none})"
    sleep 5
  done
}

# semp2 <method> <path> [body-file]: SEMP v2 config API; body to $WORK/semp-resp,
# prints the HTTP code.
semp2() {
  set -- "$@" ""
  if [ -n "$3" ]; then
    s2_c=$(curl -sS -o "$WORK/semp-resp" -w '%{http_code}' -K "$WORK/admin.curl" -X "$1" \
      -H 'Content-Type: application/json' --data-binary "@$3" "$SEMP_URL/SEMP/v2/config$2") || s2_c=000
  else
    s2_c=$(curl -sS -o "$WORK/semp-resp" -w '%{http_code}' -K "$WORK/admin.curl" -X "$1" \
      "$SEMP_URL/SEMP/v2/config$2") || s2_c=000
  fi
  echo "$s2_c"
}

# semp2_absent <code>: the last GET found no such object. SEMP v2 answers a
# missing object with 400 and NOT_FOUND; 404 is taken the same way.
semp2_absent() {
  [ "$1" = 404 ] || { [ "$1" = 400 ] && grep -q NOT_FOUND "$WORK/semp-resp"; }
}

semp2_fail() {
  die "SEMP v2 $1: HTTP $2: $(sed 's/"password":"[^"]*"/"password":"***"/g' "$WORK/semp-resp" 2>/dev/null | tr -d '\n' | cut -c1-500)"
}

# semp2_ensure <collection-path> <object-path> <create-body> <patch-body>
# GET the object; POST it if absent; then PATCH the pinned fields.
semp2_ensure() {
  printf '%s' "$3" > "$WORK/semp-body"
  se_code=$(semp2 GET "$2")
  if semp2_absent "$se_code"; then
    se_code=$(semp2 POST "$1" "$WORK/semp-body")
    [ "$se_code" = 200 ] || { rm -f "$WORK/semp-body"; semp2_fail "POST $1" "$se_code"; }
    log "created $2"
  elif [ "$se_code" != 200 ]; then
    rm -f "$WORK/semp-body"; semp2_fail "GET $2" "$se_code"
  fi
  printf '%s' "$4" > "$WORK/semp-body"
  se_code=$(semp2 PATCH "$2" "$WORK/semp-body")
  rm -f "$WORK/semp-body"
  [ "$se_code" = 200 ] || semp2_fail "PATCH $2" "$se_code"
  log "configured $2"
}

# semp2_add <collection-path> <body>: POST a child object; ALREADY_EXISTS is fine.
semp2_add() {
  printf '%s' "$2" > "$WORK/semp-body"
  sa_code=$(semp2 POST "$1" "$WORK/semp-body")
  rm -f "$WORK/semp-body"
  if [ "$sa_code" = 200 ]; then log "added to $1"; return 0; fi
  if [ "$sa_code" = 400 ] && grep -q ALREADY_EXISTS "$WORK/semp-resp"; then return 0; fi
  semp2_fail "POST $1" "$sa_code"
}

ensure_vpn() {
  ev_fields='"enabled": true, "authenticationBasicEnabled": true, "authenticationBasicType": "internal", "maxMsgSpoolUsage": '"$SPOOL_MB"
  semp2_ensure /msgVpns "/msgVpns/$VPN" \
    "{\"msgVpnName\": \"$VPN\", $ev_fields}" "{$ev_fields}"
}

ensure_client_profile() {
  ec_fields='"allowGuaranteedMsgSendEnabled": true, "allowGuaranteedMsgReceiveEnabled": true, "allowGuaranteedEndpointCreateEnabled": true, "allowTransactedSessionsEnabled": true, "rejectMsgToSenderOnNoSubscriptionMatchEnabled": true, "serviceSmfMinKeepaliveEnabled": true, "serviceMinKeepaliveTimeout": 3, "maxConnectionCountPerClientUsername": '"$(max_connections)"
  semp2_ensure "/msgVpns/$VPN/clientProfiles" "/msgVpns/$VPN/clientProfiles/$PROFILE" \
    "{\"clientProfileName\": \"$PROFILE\", $ec_fields}" "{$ec_fields}"
}

ensure_acl_profile() {
  ea_fields='"clientConnectDefaultAction": "allow", "publishTopicDefaultAction": "disallow", "subscribeTopicDefaultAction": "disallow"'
  ea_path="/msgVpns/$VPN/aclProfiles/$PROFILE"
  semp2_ensure "/msgVpns/$VPN/aclProfiles" "$ea_path" \
    "{\"aclProfileName\": \"$PROFILE\", $ea_fields}" "{$ea_fields}"
  for ea_topic in "$PREFIX>" "#P2P/QUE/$PREFIX>" '#P2P/QTMP/>'; do
    semp2_add "$ea_path/publishTopicExceptions" \
      "{\"publishTopicExceptionSyntax\": \"smf\", \"publishTopicException\": \"$ea_topic\"}"
  done
  semp2_add "$ea_path/subscribeTopicExceptions" \
    "{\"subscribeTopicExceptionSyntax\": \"smf\", \"subscribeTopicException\": \"$PREFIX>\"}"
}

# The client username's password is always set from the Secret.
ensure_client_username() {
  eu_user=$(cat "$WORK/solace-username")
  eu_fields="\"enabled\": true, \"clientProfileName\": \"$PROFILE\", \"aclProfileName\": \"$PROFILE\", \"password\": \"$(cat "$WORK/solace-password")\""
  semp2_ensure "/msgVpns/$VPN/clientUsernames" "/msgVpns/$VPN/clientUsernames/$eu_user" \
    "{\"clientUsername\": \"$eu_user\", $eu_fields}" "{$eu_fields}"
}

# semp1_result_ok <response-file> [exists]: the reply is code="ok", or, with
# "exists", a refusal because the object already exists.
semp1_result_ok() {
  grep -q '<execute-result code="ok"/>' "$1" && return 0
  [ "${2:-}" = exists ] && grep -qi 'already exist' "$1"
}

# semp1 <description> <xml-inside-rpc> [exists]: SEMP v1 request as the admin.
semp1() {
  (umask 077 && printf '<rpc>%s</rpc>' "$2" > "$WORK/semp1-body")
  s1_code=$(curl -sS -o "$WORK/semp1-resp" -w '%{http_code}' -K "$WORK/admin.curl" \
    -H 'Content-Type: text/xml' --data-binary "@$WORK/semp1-body" "$SEMP_URL/SEMP") || s1_code=000
  rm -f "$WORK/semp1-body"
  # the reply body decides: SEMP v1 answers HTTP 200 to refusals too
  if semp1_result_ok "$WORK/semp1-resp" "${3:-}"; then
    log "SEMP v1: $1"
    return 0
  fi
  die "SEMP v1 $1: HTTP $s1_code: $(grep -o '<execute-result[^>]*>' "$WORK/semp1-resp" 2>/dev/null || :)"
}

# The bridge's management user: global access none, read-write on $VPN only.
ensure_semp_user() {
  eu_semp=$(cat "$WORK/semp-username")
  eu_pw=$(cat "$WORK/semp-password")
  semp1 "create user $eu_semp" \
    "<create><username><name>$eu_semp</name><password>$eu_pw</password></username></create>" exists
  semp1 "set password of $eu_semp" \
    "<username><name>$eu_semp</name><change-password><password>$eu_pw</password></change-password></username>"
  semp1 "global access none for $eu_semp" \
    "<username><name>$eu_semp</name><global-access-level><access-level>none</access-level></global-access-level></username>"
  semp1 "access-level exception $VPN for $eu_semp" \
    "<username><name>$eu_semp</name><message-vpn><create><access-level-exception><vpn-name>$VPN</vpn-name></access-level-exception></create></message-vpn></username>" exists
  semp1 "read-write on $VPN for $eu_semp" \
    "<username><name>$eu_semp</name><message-vpn><access-level-exception><vpn-name>$VPN</vpn-name><access-level><access-level>read-write</access-level></access-level></access-level-exception></message-vpn></username>"
}

main() {
  : "${SEMP_URL:?}" "${ADMIN_USER:?}" "${ADMIN_PASSWORD:?}" "${VPN:?}" "${PREFIX:?}"
  : "${MAX_INSTANCES:?}" "${SPOOL_MB:?}" "${NAME:?}" "${NAMESPACE:?}" "${RELEASE:?}"
  umask 077
  WORK=$(mktemp -d)
  trap 'rm -rf "$WORK"' EXIT
  # Secrets first: in sidecar mode the broker pod mounts them, so the broker
  # and its SEMP cannot start until they exist.
  setup_secrets
  wait_for_semp
  ensure_vpn
  ensure_client_profile
  ensure_acl_profile
  ensure_client_username
  ensure_semp_user
  log "amqp-bridge setup complete"
}

if [ "${SETUP_LIB_ONLY:-0}" = 1 ]; then
  return 0 2>/dev/null || exit 0
fi
main "$@"
