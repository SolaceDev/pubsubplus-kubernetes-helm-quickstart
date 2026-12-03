# AMQP 0-9-1 Bridge in the PubSub+ Chart, with a GKE POC: Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Add an opt-in `amqpBridge` block to the `pubsubplus` chart that deploys the Solace AMQP 0-9-1 bridge as a companion StatefulSet or a broker sidecar. Then prove it on GKE against a real RabbitMQ, using a custom comparison client.

**Architecture:**
- New templates live under `pubsubplus/templates/amqpBridge/`. Every one of them is wrapped in `{{- if .Values.amqpBridge.enabled }}`.
- Two plain Jobs wire the bridge to the broker:
  - a setup Job (broker image, shell script) that prepares the broker and writes the bridge's Secrets;
  - a `service create` Job (bridge image).
- Both Jobs retry until their preconditions hold, so installs converge with or without `helm --wait`.
- The POC lives in `poc/amqp-bridge/`:
  - a push script to Artifact Registry;
  - two values files;
  - a RabbitMQ manifest;
  - a Go client that runs identical scenarios against RabbitMQ and the bridge.

**Tech Stack:**
- Helm 3 templates, with pytest render tests in `tests/python/unit/`, matching the existing `test_insights*.py`.
- POSIX shell, curl and openssl in the broker image.
- Go 1.24 with `github.com/rabbitmq/amqp091-go`.
- `crane` for the image push.
- GKE Autopilot.

**Spec:** `docs/superpowers/specs/2026-12-02-amqp-bridge-integration-design.md`. Read it first; this plan argues from it.

**Decisions taken since the spec, recorded in the spec in Task 0:**
- **POC namespace:** `amqp-bridge-poc`, holding RabbitMQ, the chart release `amqp-poc` and the client Job. It was created on the cluster on 2026-12-03.
- **RabbitMQ login:** an admin user from Secret `rabbitmq-admin` works for both the management UI and AMQP, and the README gives the commands to read it.
- **Test cluster:** the test GKE Autopilot cluster, kubectl context `$KUBE_CONTEXT`, project `$GCP_PROJECT`, region `$GCP_REGION`, Kubernetes 1.35. This replaces EKS.
- **Registry:** a new Artifact Registry Docker repository `amqp-bridge-poc` in the same project and region. Autopilot nodes pull from it with their default identity, so no pull secret is needed.
- **Open questions 1–3 use the proposals until you answer otherwise:**
  - Q1: work on the feature branch `LewisKSaint/amqp-bridge-poc` off `dev3.11.0`, kept out of the 3.11.0 release.
  - Q2: sidecar may roll the broker pods, and NOTES.txt warns when sidecar is combined with redundancy.
  - Q3: supported lifecycle is install, image upgrade, scaling within `maxReplicas`, and uninstall then reinstall. `config apply` is out of scope.

## Global Constraints

- With `amqpBridge.enabled: false` (the default), `helm template` output is byte-identical to `dev3.11.0`, for both non-HA and `solace.redundancy=true`. Compare with `solace.usernameAdminPassword` fixed, because the default admin password is random.
- `amqpBridge.deployment` is `companion` (the default) or `sidecar`. Anything else fails the render.
- Bridge pod security:
  - `runAsUser`/`runAsGroup` 65532, `runAsNonRoot: true`
  - `readOnlyRootFilesystem: true`, `allowPrivilegeEscalation: false`
  - `capabilities.drop: [ALL]`, `seccompProfile: RuntimeDefault`
- Mount the secrets directory `/etc/solace-amqp091-bridge/secrets/` as whole Secret volumes, never with `subPath`. Secret values carry no trailing newline.
- The bridge reaches the broker only through the broker Service `<fullname>.<ns>.svc`, at SMF `tcp://…:55555` and SEMP `http://…:8080`.
- The bridge's SEMP user has global access `none` and read-write on the bridge VPN only. The bridge never receives the admin password.
- ACL exceptions, verbatim:
  - publish: `<prefix>>`, `#P2P/QUE/<prefix>>`, `#P2P/QTMP/>`
  - subscribe: `<prefix>>`
  - where the prefix is `amqpBridge.service`, default `svc-1/`
- Client profile:
  - guaranteed send and receive
  - endpoint create
  - transacted sessions
  - reject-msg-to-sender-on-no-subscription-match
  - min keepalive 3 s
  - max connections per client username ≥ `3 × (SAB_MAX_INSTANCES + 2)`
- `SAB_QUEUE_OPEN_QUOTA_MB` defaults to 800000.
- Service config defaults:
  - `bridge.emulated_version = 4.4`
  - `bridge.message_memory = 128MiB`
  - `bridge.delivery_in_flight = 16MiB`
  - `default_user = app`
- The identity hash is `rabbit_password_hashing_sha256`: base64 of (4-byte random salt ‖ SHA-256(salt ‖ password)). It is exactly 48 characters.
- Nothing about GCP (project IDs, registry paths) is committed outside `poc/amqp-bridge/`. Even there, it comes from env vars with no defaults.
- Autopilot: every container sets CPU and memory requests. The CPU:memory ratio stays between 1:1 and 1:6.5 (Autopilot adjusts it otherwise, which would change `GOMEMLIMIT`).

## Review Focus

1. **Upgrading a release whose Jobs have finished.** Job specs are immutable, so a fixed Job name breaks `helm upgrade` when the image changes. Jobs are named per revision. Test: `test_jobs_named_per_revision` (Task 2, Task 5).
2. **Reinstall after uninstall, keeping the broker PVC.** The VPN, the Secrets (not Helm-owned) and the created service all still exist. Setup must re-apply passwords from the existing Secrets instead of minting new ones, and `service create` with the same `--id` and config must succeed. Pinned by the setup script's `ensure_*` idempotency test (Task 2) and the reinstall run (Task 10).
3. **A sidecar bridge that is failing.** The broker pod must stay Ready and keep `active=true`. Test: `test_sidecar_has_liveness_only` (Task 4), plus the kill-the-bridge-process check in Task 10.
4. **HA failover while the bridge is connected.** SMF and SEMP addresses must name the Service, never a pod. Test: `test_broker_addresses_use_service` (Task 1), plus the resilience run (Task 9, Task 10).
5. **`fullnameOverride` and long release names.** Derived names (`-amqp-bridge-nodes-…`) must stay ≤ 63 characters. Test: `test_names_fit_63_chars` (Task 3).

---

### Task 0: Branch, Spec Update, Golden Baseline

**Files:**
- Modify: `docs/superpowers/specs/2026-12-02-amqp-bridge-integration-design.md`. Cluster and registry move to GKE/AR: §1, §3 "Cluster", §5.5, §5.6, §6. Add a "Decisions" note for Q1–Q3.
- Create: `tests/python/unit/golden/default-nonha.yaml`, `tests/python/unit/golden/default-ha.yaml`
- Create: `tests/python/unit/test_amqp_bridge_defaults.py`

- [ ] **Step 1:** `git switch -c LewisKSaint/amqp-bridge-poc dev3.11.0`, carrying the untracked `docs/superpowers/` along.
- [ ] **Step 2:** Generate the goldens from the untouched chart:
  - `helm template test-release pubsubplus --namespace default --set solace.usernameAdminPassword=golden > tests/python/unit/golden/default-nonha.yaml`
  - the same with `--set solace.redundancy=true` into `default-ha.yaml`
- [ ] **Step 3:** Write `test_default_render_unchanged_nonha` and `test_default_render_unchanged_ha`. Each runs the same `helm template` command through `subprocess` and asserts the raw stdout `==` the golden file text. These compare text, not parsed YAML, because byte-identical is the requirement.
- [ ] **Step 4:** `cd tests/python && pytest unit/test_amqp_bridge_defaults.py` — Expected: 2 passed.
- [ ] **Step 5:** Commit the spec update, goldens and test: `test: pin default chart render before amqpBridge`.

### Task 1: Values, Schema, Validation and Helpers

**Files:**
- Modify: `pubsubplus/values.yaml`. Append the `amqpBridge` block exactly as spec §5.1, with these changes:
  - `customerService.type` defaults to `LoadBalancer`;
  - add `sidecar.amqpPort: 5673` and `sidecar.managementPort: 15673`;
  - add `jobs.backoffLimit: 20` and `jobs.ttlSecondsAfterFinished: 3600`.
- Modify: `pubsubplus/values.schema.json`. Add `amqpBridge`:
  - `enabled` boolean, default false;
  - `deployment` enum `["companion","sidecar"]`;
  - `companion.replicas` and `maxReplicas` integers from 1 to 10.
- Create: `pubsubplus/templates/amqpBridge/_helpers.tpl`
- Create: `pubsubplus/templates/amqpBridge/validate.yaml`. It holds only `{{ include "amqpBridge.validate" . }}` inside the enabled guard and renders no object.
- Create: `tests/python/unit/test_amqp_bridge_values.py`

**Interfaces (Produces), all taking the root context `.`:**
- `amqpBridge.name` → `<solace.fullname>-amqp-bridge` (trunc 63)
- `amqpBridge.image` → `repository@digest` if digest is set, else `repository:tag`. Fails if `repository` is empty, or if both tag and digest are empty.
- `amqpBridge.instances` → `companion.maxReplicas` for companion; for sidecar, 3 if `solace.redundancy`, else 1. This feeds `SAB_MAX_INSTANCES` and the client-profile sizing.
- ~~`amqpBridge.clusterSize`~~ removed (Amended 2026-12-03 after GKE run): `service.conf` carries no `target_cluster_size_hint`, so nothing needs the current cluster size. See Task 5.
- `amqpBridge.smfHosts` → `tcp://<fullname>.<ns>.svc:55555`
- `amqpBridge.sempUrls` → `http://<fullname>.<ns>.svc:8080`
- `amqpBridge.memoryEnv` → the `SAB_TOTAL_MEMORY` and `GOMEMLIMIT` env entries, derived from `resources.memoryMi` with the bridge chart's own formula. Copy it from `scratchpad/bridge/.../chart/solace-amqp091-bridge/templates/_helpers.tpl`.
- `amqpBridge.labels` / `amqpBridge.selectorLabels` → `app.kubernetes.io/name: amqp-bridge`, `app.kubernetes.io/instance: <release>`, `app.kubernetes.io/component: amqp091-bridge`
- `amqpBridge.validate` fails the render when:
  - `deployment` is not one of the two modes;
  - `maxReplicas < replicas`;
  - the image is missing;
  - `service` does not end in `/`.

- [ ] **Step 1:** Write failing tests:
  - `test_enabled_requires_image` — expects an exception mentioning `amqpBridge.image.repository`.
  - `test_invalid_deployment_rejected` — `deployment: daemonset` raises.
  - `test_max_below_replicas_rejected` — `replicas: 3, maxReplicas: 2` raises.
  - `test_service_prefix_needs_trailing_slash`.
  - `test_valid_enabled_values_render`: with a repository and tag set, the render succeeds. `validate.yaml` itself renders no object.
- [ ] **Step 2:** `pytest unit/test_amqp_bridge_values.py` — expected FAIL: no such values or templates.
- [ ] **Step 3:** Implement the values, the schema and the helpers above.
- [ ] **Step 4:** `pytest unit/` — Expected: all pass, including Task 0's goldens. The new values must not change the default render.
- [ ] **Step 5:** Commit: `feat(amqpBridge): values, schema and validation`.

### Task 2: Broker Setup Job

**Files:**
- Create: `pubsubplus/templates/amqpBridge/setup-configmap.yaml`. ConfigMap `<name>-setup`, key `setup.sh`, inlined with `.Files.Get "files/amqp-bridge-setup.sh"`.
- Create: `pubsubplus/files/amqp-bridge-setup.sh`
- Create: `pubsubplus/templates/amqpBridge/setup-rbac.yaml`. Contents:
  - ServiceAccount `<name>-setup`;
  - Role with `secrets: get, create, patch` restricted by `resourceNames` where Kubernetes allows. `create` cannot use `resourceNames`, so it gets plain `create`.
  - RoleBinding.
- Create: `pubsubplus/templates/amqpBridge/setup-job.yaml`
- Create: `tests/python/unit/test_amqp_bridge_setup.py`, `tests/python/unit/test_amqp_bridge_setup_script.py`

**Interfaces:**
- Consumes: Task 1 helpers.
- Produces Secrets, names fixed so that Tasks 3–5 mount them:
  - `<name>-solace`: `username`, `password`
  - `<name>-semp`: `username`, `password`
  - `<name>-identities`: `identities.json`
  - `<name>-create`: `credentials.json` (provisioner) and `default-pass`
  - `<name>-identity-credentials`: `support.json`, `manager.json`
- None of them is a Helm-managed object. All carry the label `app.kubernetes.io/instance: <release>`.
- Job name `<name>-setup-r<Release.Revision>`. It uses `jobs.backoffLimit` and `jobs.ttlSecondsAfterFinished`, `restartPolicy: OnFailure`, and the broker image (`.Values.image.repository:tag`) with the chart's `securityContext`.
- Job env:
  - `SEMP_URL`
  - `ADMIN_USER=admin`
  - `ADMIN_PASSWORD` from the chart's admin Secret (`solace.usernameAdminPasswordSecretName`, or `<fullname>-secrets`), key `username_admin_password`
  - `VPN`, `PREFIX`, `MAX_INSTANCES`, `NAME`, `NAMESPACE`
  - spool quota `SPOOL_MB`, from the new value `amqpBridge.brokerSetup.spoolQuotaMb: 5000` (ruling R1)

**`amqp-bridge-setup.sh` functions (POSIX sh, `set -eu`):**
- `identity_hash <password>` — the docs' algorithm, verbatim from the bridge docs' "identities" section.
- `wait_for_semp` — loops `GET $SEMP_URL/SEMP/v2/config/about/api` until 200. The Job's backoff covers the outer timeout.
- `ensure_secret <name> <key=file>...` — GET the Secret through the API server with the SA token. If it exists, export its values. If not, create it with generated values (`openssl rand -hex 16`). Generation happens only on create; that is what makes reinstall safe.
- `ensure_vpn`, `ensure_client_profile`, `ensure_acl_profile`, `ensure_client_username` — SEMP v2: GET; POST if it returns 404; then PATCH the fields the Global Constraints pin. The client-username password is always PATCHed to the Secret's value.
- `ensure_semp_user` — SEMP v1 (`/SEMP`):
  - create the user if absent;
  - set the password from the Secret;
  - `global-access-level none`;
  - message-vpn access `read-write` for `$VPN`.
- Main: `wait_for_semp`, then the Secrets, then the broker objects, then print `amqp-bridge setup complete`.

- [ ] **Step 1:** Write failing render tests:
  - `test_setup_job_absent_when_disabled`
  - `test_jobs_named_per_revision` — the name ends `-setup-r1`, and `helm template --set ...` with `--revision` isn't available, so assert the suffix `-r1`.
  - `test_setup_job_uses_broker_image_and_admin_secret`
  - `test_setup_job_never_mounts_admin_secret_into_bridge`, which checks there is no admin-Secret reference in any bridge pod spec. Assert it again in Tasks 3–4.
  - `test_setup_rbac_scoped_to_namespace` — a Role, not a ClusterRole.
- [ ] **Step 2:** Write failing script tests in `test_amqp_bridge_setup_script.py`. They run the script functions locally by sourcing with `SETUP_LIB_ONLY=1` (the script returns before main when that is set). They need sh and openssl on the dev machine and in CI:
  - `test_identity_hash_is_48_chars`
  - `test_identity_hash_verifies`: decode, then `salt = raw[:4]`, `digest = raw[4:]`, and assert `sha256(salt + b"pw").digest() == digest`.
  - `test_identity_hash_salts_differ`: two calls give different hashes.
  - `test_identities_json_has_three_identities_with_powers`: provisioner `["provider.operate"]`, support `["provider.read","provider.diagnose"]`, manager `["management.administrator"]`, each with `format: 1`.
- [ ] **Step 3:** `pytest unit/test_amqp_bridge_setup*.py` — expected FAIL.
- [ ] **Step 4:** Implement the templates and the script.
- [ ] **Step 5:** `pytest unit/` — Expected: all pass.
- [ ] **Step 6:** Check that the broker image has the tools the script needs:
  - `docker run --rm --entrypoint sh solace/solace-pubsub-standard:latest -c 'command -v curl openssl base64 od'`
  - Expected: four paths. If one is missing, rewrite that function to use what is present and note it in the commit.
- [ ] **Step 7:** Commit: `feat(amqpBridge): broker setup job`.

### Task 3: Companion Mode

**Files:**
- Create: `pubsubplus/templates/amqpBridge/companion-statefulset.yaml`
- Create: `pubsubplus/templates/amqpBridge/companion-services.yaml`
  - `<name>-nodes`: headless, `publishNotReadyAddresses: true`
  - `<name>-private`: ClusterIP 15690
  - `<name>`: customer Service, ports `ports.amqp` and `ports.management`, type and annotations from values
- Create: `pubsubplus/templates/amqpBridge/companion-pdb.yaml` (`maxUnavailable: 1`)
- Create: `pubsubplus/templates/amqpBridge/serviceaccount.yaml`, shared with sidecar. `automountServiceAccountToken: false`.
- Create: `pubsubplus/templates/amqpBridge/_podspec.tpl`. Partials shared with sidecar:
  - `amqpBridge.containerSecurityContext`
  - `amqpBridge.env`, which takes a dict `{root, nodeName, amqpPort, mgmtPort}`
  - `amqpBridge.secretVolumes`
  - `amqpBridge.secretVolumeMounts`
- Create: `tests/python/unit/test_amqp_bridge_companion.py`

**Interfaces:**
- Consumes: the Task 1 helpers, and the Task 2 Secret names.
- Produces:
  - Service `<name>-nodes`. Instance DNS is `<name>-<i>.<name>-nodes.<ns>.svc`, and Task 5 uses `-0`.
  - Private port 15690.
  - The `amqpBridge.*` partials above, for Task 4.

**Rules the templates copy from the bridge chart** (`chart/solace-amqp091-bridge/templates/statefulset.yaml`): adapt its env names, probe paths (`/probe/startup|live|ready` on 15690), grace period 150 s, topology spread and volume layout verbatim. Differences:
- names come from `amqpBridge.name`;
- broker addresses come from the helpers;
- `SAB_NODE_NAME` is `$(POD_NAME).<name>-nodes.<ns>.svc`;
- `SAB_MAX_INSTANCES` is `amqpBridge.instances`;
- requests are `cpu: resources.cpuRequest` and `memory: <memoryMi>Mi`, with limits memory = request and CPU only if `cpuLimit` is set.

- [ ] **Step 1:** Write failing tests. Base values: `{amqpBridge: {enabled: true, image: {repository: r, tag: t}}}`.
  - `test_companion_renders_statefulset_three_replicas_parallel`
  - `test_companion_pod_security_restricted`: every field from Global Constraints.
  - `test_secrets_mounted_whole_no_subpath`: no `subPath` in any volumeMount under `/etc/solace-amqp091-bridge/secrets/`.
  - `test_broker_addresses_use_service`: `SAB_SMF_HOSTS == "tcp://test-release-pubsubplus.default.svc:55555"` and `SAB_SEMP_URLS == "http://test-release-pubsubplus.default.svc:8080"`. Check `solace.fullname` for the exact fullname.
  - `test_max_instances_env_equals_max_replicas`: with `maxReplicas: 5`, the env is `"5"`.
  - `test_digest_wins_over_tag`
  - `test_customer_service_ports_and_type`
  - `test_nodes_service_publishes_not_ready`
  - `test_names_fit_63_chars`, with release name `a`×40 and `fullnameOverride` `b`×53.
  - `test_broker_statefulset_unchanged_in_companion_mode`: the broker StatefulSet doc is equal to the same doc in the default render.
- [ ] **Step 2:** `pytest unit/test_amqp_bridge_companion.py` — expected FAIL.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** `pytest unit/` — all pass.
- [ ] **Step 5:** Commit: `feat(amqpBridge): companion statefulset and services`.

### Task 4: Sidecar Mode

**Files:**
- Modify: `pubsubplus/templates/solaceStatefulSet.yaml`. Each change is a guarded include, so the default render stays byte-identical (Task 0 goldens enforce it):
  - after the `insights-agent` container block, add `{{- if and .Values.amqpBridge.enabled (eq .Values.amqpBridge.deployment "sidecar") }}{{ include "amqpBridge.sidecarContainer" . }}{{- end }}`;
  - in `volumes`, add the matching guarded `amqpBridge.secretVolumes`.
- Create: `pubsubplus/templates/amqpBridge/sidecar.tpl`, defining `amqpBridge.sidecarContainer`.
- Create: `pubsubplus/templates/amqpBridge/sidecar-services.yaml`
  - customer Service `<name>`, selecting the broker pods by `app.kubernetes.io/name` and `instance` only, with no `active` label. It maps service port `ports.amqp` → `sidecar.amqpPort` and `ports.management` → `sidecar.managementPort`.
  - `<name>-private` (15690)
  - No `<name>-nodes` in sidecar mode (controller ruling R2). A pod only gets a DNS record under its StatefulSet's governing Service, which is `<fullname>-discovery`, and that Service exists only in HA. So when sidecar mode runs without `solace.redundancy`, render `templates/amqpBridge/sidecar-discovery.yaml`: a headless `<fullname>-discovery` with the same selector and `publishNotReadyAddresses` as `service-discovery.yaml`, and port 15690.
  - `SAB_NODE_NAME` is `$(POD_NAME).<fullname>-discovery.<ns>.svc`.
  - Add test `test_sidecar_discovery_service_nonha_only`: rendered for sidecar without redundancy, and not rendered with redundancy (the existing one serves).
- Modify: `pubsubplus/templates/NOTES.txt`. In sidecar plus `solace.redundancy`, print a warning that bridge changes roll the broker pods (failovers), and recommend companion.
- Create: `tests/python/unit/test_amqp_bridge_sidecar.py`

**Interfaces:**
- Consumes: the Task 3 partials, with `amqpPort = sidecar.amqpPort` and `mgmtPort = sidecar.managementPort`. These set `SAB_NODE_PORT` and `SAB_MANAGEMENT_PORT`.
- Container `amqp-bridge`:
  - container-level `securityContext`, user 65532;
  - `livenessProbe` only, `/probe/live` on 15690;
  - no `readinessProbe` or `startupProbe`.
- `SAB_MAX_INSTANCES` is `amqpBridge.instances` (1 or 3).

- [ ] **Step 1:** Write failing tests:
  - `test_sidecar_container_added_to_broker_pods`
  - `test_sidecar_has_liveness_only`
  - `test_sidecar_ports_avoid_broker_5672`: the container ports are 5673 and 15673, and no port in the pod is declared twice.
  - `test_sidecar_customer_service_selects_all_broker_pods`: there is no `active` key in the selector.
  - `test_sidecar_max_instances`: 1 non-HA, 3 with redundancy.
  - `test_broker_container_and_probes_unchanged_in_sidecar`: the broker container dict equals the default render's.
  - `test_no_companion_statefulset_in_sidecar`
  - `test_notes_warn_sidecar_with_redundancy`: `helm template` doesn't render NOTES, so run `helm install --dry-run=client` (no cluster needed) and assert the warning text in its NOTES output.
- [ ] **Step 2:** `pytest unit/test_amqp_bridge_sidecar.py` — expected FAIL.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** `pytest unit/` — all pass, goldens included.
- [ ] **Step 5:** Commit: `feat(amqpBridge): sidecar mode`.

### Task 5: Service Create Job

**Files:**
- Create: `pubsubplus/templates/amqpBridge/create-configmap.yaml`. ConfigMap `<name>-config`, key `service.conf`:
  - `bridge.emulated_version`, `bridge.message_memory`, `bridge.delivery_in_flight` from values
  - No `cluster_formation.target_cluster_size_hint` (Amended 2026-12-03 after GKE run). Every revision's create Job sends `service.conf` under the same `--id`, and the bridge refuses one `--id` with another body (`operation_id_in_use`); a hint that follows `companion.replicas` broke the create Job on the first scale. The same `--id` with the same config must stay idempotent.
  - `default_user = {{ defaultUser }}`
  - `default_pass = $(SAB_SECRET_DEFAULT_PASS)`
  - then `extraConfig` verbatim
  - No listener keys in either mode (ruling R3). `SAB_NODE_PORT`/`SAB_MANAGEMENT_PORT` replace the configuration's ports, per the bridge docs.
- Create: `pubsubplus/templates/amqpBridge/create-job.yaml`. Adapted from the bridge docs' Job example:
  - args `service create --id <release>-<prefix without slash> --config /config/service.conf --address <addr>`
  - `<addr>` is `<name>-0.<name>-nodes.<ns>.svc:15690` in clear (POC). It is `https://…` plus `SAB_CLIENT_CA` from `/create/ca.crt` when `tls.private` is set.
  - env `SAB_CLIENT_CREDENTIALS=/create/credentials.json`, and `SAB_SECRET_DEFAULT_PASS` from `<name>-create`/`default-pass`
  - named `<name>-create-r<Release.Revision>`, `restartPolicy: OnFailure`, `backoffLimit: jobs.backoffLimit`, restricted security
  - In sidecar mode, the address is the first broker pod's: `<fullname>-0.<fullname>-discovery.<ns>.svc:15690` (ruling R2).
  - With `tls.private` set, `SAB_CLIENT_CA` reads key `ca.crt` of the Secret named by `amqpBridge.tls.private` (ruling R4).
- Create: `tests/python/unit/test_amqp_bridge_create.py`

- [ ] **Step 1:** Write failing tests:
  - `test_create_job_args_companion`: exact args list.
  - `test_create_job_args_sidecar`
  - `test_create_body_does_not_follow_replicas` (replaces `test_cluster_size_hint`, Amended 2026-12-03 after GKE run): `service.conf` is the same for `replicas` 2 and 3 and holds no `target_cluster_size_hint`, in companion and sidecar mode.
  - `test_extra_config_appended`
  - `test_default_pass_is_reference_not_value`: the ConfigMap contains the literal `$(SAB_SECRET_DEFAULT_PASS)`.
  - `test_jobs_named_per_revision`: the suffix `-create-r1`.
- [ ] **Step 2:** expected FAIL.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** `pytest unit/` — all pass.
- [ ] **Step 5:** Commit: `feat(amqpBridge): service create job`.

### Task 6: Chart Docs

**Files:**
- Create: `pubsubplus/AMQP-BRIDGE.md`, modelled on `pubsubplus/INSIGHTS.md`. It covers:
  - what the bridge is, and that it is unreleased (internal registry only);
  - the two modes and the comparison table from the spec §5.3/§5.4, including sidecar limits;
  - every `amqpBridge.*` value;
  - install ordering (the Jobs retry; Secrets survive uninstall);
  - how to read a provisioner credential;
  - lifecycle support per Q3;
  - risks R1 and R5 in plain words.
- Modify: `pubsubplus/README.md`. Add one link line beside the Insights link.
- Modify: `pubsubplus/values.yaml`. Add comments on the `amqpBridge` block, matching the style of `insights`.

- [ ] **Step 1:** Write the docs.
- [ ] **Step 2:** `pytest unit/`. Comments in values.yaml must not change the default render.
- [ ] **Step 3:** Commit: `docs(amqpBridge): chart documentation`.

### Task 7: POC Scaffolding (Image Push, Values, RabbitMQ)

**Files:**
- Create: `poc/amqp-bridge/push-image.sh`
  - Requires env `GCP_PROJECT`, `GCP_REGION`, `BRIDGE_ZIP`, the path to `solace-amqp091-bridge-musl-linux-amd64.zip`.
  - Unzips into a fresh temp dir and finds the `*.oci.tar`.
  - `gcloud artifacts repositories create amqp-bridge-poc --repository-format=docker --location=$GCP_REGION` if absent.
  - `gcloud auth configure-docker $GCP_REGION-docker.pkg.dev`
  - `crane push <oci.tar> $GCP_REGION-docker.pkg.dev/$GCP_PROJECT/amqp-bridge-poc/solace-amqp091-bridge:<VERSION file contents>`
  - Prints the digest as its last line.
- Create: `poc/amqp-bridge/values-sidecar.yaml`
  - broker non-HA, `solace.size: dev`
  - `amqpBridge.enabled: true`, `deployment: sidecar`
  - `customerService.type: ClusterIP`
  - `image.repository` and `digest` left as `REPLACE` with a comment; the README passes them with `--set`.
- Create: `poc/amqp-bridge/values-companion-ha.yaml`: `solace.redundancy: true`, companion with 3 replicas, `ClusterIP`.
- Create: `poc/amqp-bridge/rabbitmq/rabbitmq.yaml`
  - namespace `amqp-bridge-poc`
  - StatefulSet with 1 replica, image `rabbitmq:4.1-management` (closest GA to emulated 4.4; record the gap in the README)
  - Login (user requirement): Secret `rabbitmq-admin` with keys `username` (`admin`) and `password`. The password is generated by the README step `kubectl create secret generic rabbitmq-admin --from-literal=username=admin --from-literal=password=$(openssl rand -hex 16)` and never committed. The StatefulSet sets `RABBITMQ_DEFAULT_USER`/`RABBITMQ_DEFAULT_PASS` from it. The same user logs in to the management UI and over AMQP.
  - ClusterIP Service `rabbitmq`, ports 5672 and 15672, not exposed publicly.
  - requests `500m`/`1Gi`
- Create: `poc/amqp-bridge/README.md`. Prerequisites:
  - kubectl context `$KUBE_CONTEXT`, passed as a variable, not hardcoded;
  - gcloud, crane, helm and Go installed.
  The runbook, in order:
  1. push the image;
  2. create namespaces;
  3. install RabbitMQ;
  4. install the chart (sidecar run);
  5. run the client;
  6. uninstall;
  7. install the chart (companion HA run);
  8. run the client and the resilience mode;
  9. do the lifecycle ops;
  10. tear down, including deleting the broker PVCs.
  A "Log In" section gives copy-paste commands:
  - the RabbitMQ password: `kubectl -n amqp-bridge-poc get secret rabbitmq-admin -o jsonpath='{.data.password}' | base64 -d`
  - the UI: `kubectl -n amqp-bridge-poc port-forward svc/rabbitmq 15672:15672`, then http://localhost:15672
  - the bridge's equivalents: the `app` user's password from `<release>-amqp-bridge-create`/`default-pass`, and a port-forward to `svc/<release>-pubsubplus-amqp-bridge` on 15672 → localhost:25672 for its management API.
  Note that Autopilot provisions nodes on demand, so the first pods take several minutes.

- [ ] **Step 1:** `shellcheck poc/amqp-bridge/push-image.sh` — clean.
- [ ] **Step 2:** `helm template t pubsubplus -f poc/amqp-bridge/values-sidecar.yaml --set amqpBridge.image.repository=x --set amqpBridge.image.tag=y` renders. Do the same for the HA file.
- [ ] **Step 3:** `kubectl apply --dry-run=client -f poc/amqp-bridge/rabbitmq/` — valid.
- [ ] **Step 4:** Commit: `poc(amqpBridge): image push, values, rabbitmq`.

### Task 8: Comparison Client

**Files:**
- Create: `poc/amqp-bridge/client/go.mod` (module `amqp-bridge-poc/client`, Go 1.24, `github.com/rabbitmq/amqp091-go`)
- Create: `poc/amqp-bridge/client/main.go`
  - Flags: `-rabbit-url`, `-bridge-url`, `-rabbit-mgmt`, `-bridge-mgmt` (base URLs with credentials from env), `-mode compare|resilience`.
- Create: `poc/amqp-bridge/client/scenario.go`
  - `type Outcome struct{ OK bool; Detail string }` — the `Detail` for each scenario is a normalised, comparable value, such as the received bodies in order, the AMQP reply code, or `returned:312`.
  - `type Scenario struct{ ID, Name string; Run func(ctx context.Context, t Target) Outcome }`
  - `type Target struct{ Name, AMQPURL, MgmtURL string }`
- Create: `poc/amqp-bridge/client/scenarios_*.go`, grouped by spec §5.6 bullets:
  - `connect`, `exchanges`, `publish`, `consume`, `dlx_ttl`, `rpc_tx`, `mgmt`
  - Each scenario uses unique names suffixed with a run ID and deletes what it declared.
- Create: `poc/amqp-bridge/client/verdict.go`
  - `func Verdict(rabbit, bridge Outcome, dev string) string` returns `"match"`, `"expected deviation " + dev` or `"MISMATCH"`.
  - `var ExpectedDeviations = map[string]string{}`, keyed by scenario ID. It is filled only with DEV ids found in the bridge register (`docs.txt`) once a run shows the difference.
- Create: `poc/amqp-bridge/client/report.go`
  - `func PrintTable(w io.Writer, rows []Row)`
  - `func ExitCode(rows []Row) int` returns 1 if any row is `MISMATCH`.
- Create: `poc/amqp-bridge/client/verdict_test.go`, `report_test.go`
- Create: `poc/amqp-bridge/client/Dockerfile`: multi-stage, `golang:1.24` building a static binary (`CGO_ENABLED=0`), then `gcr.io/distroless/static:nonroot`.
- Create: `poc/amqp-bridge/client-job.yaml`: Job in `amqp-bridge-poc`, env from the RabbitMQ Secret and from `<release>-pubsubplus-amqp-bridge-create`/`default-pass`, which is in the same namespace, so no copy is needed, requests `250m`/`256Mi`.

- [ ] **Step 1:** Write failing unit tests:
  - `TestVerdictMatch`: equal outcomes → `match`.
  - `TestVerdictExpectedDeviation`: different, with a DEV → `expected deviation DEV-001`.
  - `TestVerdictMismatch`: different, no DEV → `MISMATCH`.
  - `TestVerdictBothFailSameDetail`: `match`.
  - `TestExitCodeNonZeroOnMismatch`
  - `TestPrintTableColumns`: header `scenario | rabbitmq | bridge | verdict`.
- [ ] **Step 2:** `cd poc/amqp-bridge/client && go test ./...` — expected FAIL.
- [ ] **Step 3:** Implement the verdict and the report, then the scenarios.
- [ ] **Step 4:** `go test ./... && go vet ./...` — pass.
- [ ] **Step 5:** Local smoke: `docker run -d -p 5672:5672 -p 15672:15672 rabbitmq:4.1-management`, then `go run . -rabbit-url amqp://guest:guest@localhost:5672/ -bridge-url amqp://guest:guest@localhost:5672/ ...` — every row is `match`. Pointing both targets at RabbitMQ proves the scenarios are deterministic.
- [ ] **Step 6:** `docker buildx build --platform linux/amd64 -t $GCP_REGION-docker.pkg.dev/$GCP_PROJECT/amqp-bridge-poc/client:dev --push poc/amqp-bridge/client`
- [ ] **Step 7:** Commit: `poc(amqpBridge): comparison client`.

### Task 9: Resilience Mode

**Files:**
- Create: `poc/amqp-bridge/client/resilience.go`
  - `func RunResilience(ctx context.Context, t Target, rate int, dur time.Duration) ResilienceResult`
  - It publishes sequence-numbered persistent messages with confirms to a durable quorum-like queue (a classic durable queue if the bridge register says quorum is unsupported), reconnecting on any connection loss. It records the confirmed sequence numbers, then drains and records the received ones.
  - `type ResilienceResult struct{ Confirmed, Received map[uint64]int }`
  - `func (r ResilienceResult) Lost() []uint64` returns the sequence numbers confirmed but never received.
- Create: `poc/amqp-bridge/client/resilience_test.go`
- Create: `poc/amqp-bridge/resilience.sh`. While the client Job runs, it deletes `<name>-1` at T+60s and the active broker pod (`-l active=true`) at T+180s.

- [ ] **Step 1:** Write failing tests:
  - `TestLostEmptyWhenAllReceived`
  - `TestLostListsMissingConfirmed`
  - `TestDuplicatesOfConfirmedAreNotLoss`
- [ ] **Step 2:** `go test ./...` — FAIL.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** `go test ./...` — pass.
- [ ] **Step 5:** Commit: `poc(amqpBridge): resilience mode`.

### Task 9b: Spring Boot Client (User Addition, 2026-12-03)

Why: most RabbitMQ users reach it through Spring AMQP, not a raw AMQP library. This client checks that a typical Spring Boot application works unchanged against the bridge. It complements the Go client: it does not duplicate the Go scenarios, it exercises the Spring-specific paths.

**Files:**
- Create: `poc/amqp-bridge/spring-client/pom.xml`
  - Spring Boot 3.x (latest GA available), Java 17, `spring-boot-starter-amqp`, `spring-boot-starter-test`.
  - Add the Maven wrapper (`mvnw`, `.mvn/`).
- Create: `poc/amqp-bridge/spring-client/src/main/java/com/solace/poc/springclient/`
  - `SpringClientApplication.java`: a non-web app (`spring.main.web-application-type=none`). A `CommandLineRunner` runs every scenario against both targets, prints the table and exits with the code.
  - `Target.java`: a record of name, host, port, user and pass. It builds its own `CachingConnectionFactory` per target, with publisher confirms `CORRELATED` and returns on.
  - `Scenario.java`: an interface `String id(); Outcome run(Target t)`, plus a record `Outcome(boolean ok, String detail)`.
  - `scenarios/*.java`: one class per scenario, listed below.
  - `Verdict.java`, `Report.java`: the same contract as the Go client.
    - The verdict is `match`, `expected deviation DEV-nnn` or `MISMATCH`.
    - The table header is `scenario | rabbitmq | bridge | verdict`.
    - The exit code is 1 on any `MISMATCH`.
    - It has an empty `EXPECTED_DEVIATIONS` map, filled in Task 10 with justified DEV ids.
- Create: `poc/amqp-bridge/spring-client/src/test/java/...`: `VerdictTest`, `ReportTest`, mirroring the Go unit tests.
- Create: `poc/amqp-bridge/spring-client/Dockerfile`: multi-stage, `maven:3-eclipse-temurin-17` build, then `eclipse-temurin:17-jre` runtime, running as non-root (uid 65532).
- Create: `poc/amqp-bridge/spring-client-job.yaml`
  - The same targets, Secrets and env as `client-job.yaml`, with image placeholder `SPRING_CLIENT_IMAGE`.
  - Requests 500m/768Mi with a 768Mi memory limit and `-XX:MaxRAMPercentage=75`.
  - `backoffLimit: 0`.
- Modify: `poc/amqp-bridge/README.md`. Add build, push and run steps for the Spring client beside the Go client. Every kubectl and helm command keeps its context flag.

**Scenarios** (IDs prefixed `spring.`; each declares its own uniquely named resources with `RabbitAdmin` and deletes them):
- `spring.admin-declare`: `RabbitAdmin` declares a topic exchange, a durable queue and a binding at startup; then `getQueueProperties`.
- `spring.template-json`: `RabbitTemplate` with `Jackson2JsonMessageConverter`, `convertAndSend` a POJO, `receiveAndConvert`. Compares the equal POJO and the `content_type`.
- `spring.confirms-returns`: a correlated confirm (ack) for a routable message, and a return (312 NO_ROUTE) for an unroutable mandatory one.
- `spring.listener-auto-ack`: a `SimpleMessageListenerContainer` with AUTO ack receives N messages in order.
- `spring.listener-reject-dlx`: the listener throws `AmqpRejectAndDontRequeueException`, and the message arrives on the DLX queue with an `x-death` count of 1.
- `spring.listener-retry`: a `RetryInterceptorBuilder.stateless()` with 3 attempts, then a reject, giving exactly 3 invocations and then DLX.
- `spring.prefetch`: a container with prefetch 1 and two consumers; the messages are spread across both and none are lost.
- `spring.request-reply`: `convertSendAndReceive` with direct reply-to and a `@RabbitListener`-style responder.
- `spring.transacted`: `channelTransacted=true`; a rollback publishes nothing, and a commit publishes one.

Determinism rules match the Go client: compare only fields RabbitMQ semantics fix, give every wait a bounded timeout (15 s per scenario), and never print passwords.

- [ ] **Step 1:** Write failing `VerdictTest`/`ReportTest` (the same cases as the Go tests).
- [ ] **Step 2:** `./mvnw -q test`. Expected FAIL.
- [ ] **Step 3:** Implement the verdict and the report, then the scenarios.
- [ ] **Step 4:** `./mvnw -q test`. Expected pass.
- [ ] **Step 5:** Local smoke: run a local `rabbitmq:4.4.1-management` container and point both targets at it. Every row must be `match`, twice. Remove the container afterwards.
- [ ] **Step 6:** `docker buildx build --platform linux/amd64 -t amqp-bridge-poc-spring-client:dev --load poc/amqp-bridge/spring-client` builds. Task 10 pushes it.
- [ ] **Step 7:** Commit: `poc(amqpBridge): spring boot client`.

### Task 10: GKE Runs and Results

Nothing new is coded here unless a run exposes a bug. A bug goes back to the owning task, with a failing test first.

**Files:**
- Create: `poc/amqp-bridge/RESULTS.md`. It records the date, the bridge version, the chart commit, both comparison tables, the resilience numbers and the lifecycle outcomes. Any DEV ids added to `ExpectedDeviations` are listed with the register line that justifies each.

- [ ] **Step 1:** Push the image (Task 7 script). Record the digest.
- [ ] **Step 2:** Sidecar run.
  - `helm install amqp-poc pubsubplus -n amqp-bridge-poc -f poc/amqp-bridge/values-sidecar.yaml --set amqpBridge.image.repository=… --set amqpBridge.image.digest=…`
  - Expected:
    - the setup Job prints `amqp-bridge setup complete`;
    - the create Job exits 0;
    - `curl <name>-private:15690/probe/ready` returns 200 from inside the namespace.
- [ ] **Step 3:** Run the Go client Job and the Spring client Job. Expected: both exit 0, no `MISMATCH`.
- [ ] **Step 4:** Sidecar-isolation check.
  - `kubectl exec <broker-0> -c amqp-bridge -- kill 1` is not possible (distroless). Instead, run `kubectl debug` to stop the process, or patch the sidecar env to an invalid `SAB_SMF_VPN` and roll.
  - Expected: the broker pod stays `Ready` and its `active` label doesn't change while the bridge restarts.
- [ ] **Step 5:** `helm uninstall`. Delete the PVCs.
- [ ] **Step 6:** Companion HA run.
  - Install with `values-companion-ha.yaml` and `--wait --timeout 20m`.
  - Expected: the install returns success, which proves convergence under `--wait`.
  - Run both clients (Go and Spring). Expected: no `MISMATCH`.
- [ ] **Step 7:** Resilience: run the client with `-mode resilience` and `resilience.sh`. Expected: `Lost()` is empty.
- [ ] **Step 8:** Lifecycle ops:
  - (a) `helm upgrade` with a new tag on the same digest, or the newer bridge build if one is available. Expected: new revision Jobs complete and the pods roll.
  - (b) Scale: install with `replicas: 2, maxReplicas: 3`, then upgrade to `replicas: 3`. Expected: 3 ready.
  - (c) `helm uninstall` keeping the PVCs, then reinstall. Expected: the setup Job reuses the Secrets, and the create Job exits 0 on the same `--id`.
- [ ] **Step 9:** Write `RESULTS.md`. Tear down per the README. Commit: `poc(amqpBridge): GKE results`.
