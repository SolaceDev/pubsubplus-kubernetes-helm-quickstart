# AMQP 0-9-1 bridge in the PubSub+ Helm chart, with an end-to-end POC

**Date:** 2026-12-02
**Status:** Draft for review
**Inputs:** PRD-001 (A RabbitMQ-compatible service on Solace event brokers, v0.1),
bridge release `v0.0.0-20261130231734-ef73149fc7a8` (binary, OCI image, docs, and
its own chart `solace-amqp091-bridge`), in `~/Documents/Solace/source/amqp-bridge/`.

## 1. Intent

PRD-001 R10 requires the bridge to be "at home in Kubernetes" as the Solace
broker's sidecar or companion, and leaves open (§10.9) whether a Helm chart or
integration with Solace's own Kubernetes tooling is provided. This work answers
that for the PubSub+ Helm chart in this repo:

- the `pubsubplus` chart can deploy the bridge next to the broker it already
  deploys, **off by default**, switched on and configured through values;
- it supports **two deployment modes**: a companion workload (the way the
  PubSub+ operator runs its Prometheus exporter beside the broker) and a sidecar
  in the broker pods;
- a **POC** in this repo deploys the chart with the bridge on the test GKE
  Autopilot cluster, beside a **real RabbitMQ**, and a **custom client** runs the same
  scenarios against both to show the bridge behaves like RabbitMQ end to end.

The bridge image is not publicly released, so the POC pushes it to an internal
registry (Artifact Registry) and the chart pulls it from there.

## 2. Goals, non-goals, anti-goals

**Goals**

1. `amqpBridge.enabled: false` by default. With it false, the chart renders
   byte-for-byte what it renders today (no new objects, no changed objects).
2. One `helm install` with `amqpBridge.enabled: true` gives a broker and a working
   bridge service that a RabbitMQ client can connect to, without the ~10 manual
   SEMP calls of the bridge's setup guide.
3. `amqpBridge.deployment: companion | sidecar` selects the mode; `companion` is
   the default when enabled.
4. Works with the broker in non-HA and HA (`solace.redundancy`) modes.
5. The POC shows, with a side-by-side report, that a custom client gets the same
   results from RabbitMQ and from the bridge, apart from deviations in the
   bridge's register; and, on HA, that no confirmed message is lost when a bridge
   instance is killed or the broker fails over.

**Non-goals**

- Publishing the bridge image or chart publicly; production support statements.
- Many service instances per broker (PRD R9 "goal, not requirement"). One
  service instance per release.
- The bridge's TLS "standard setup" in the POC (see §6.6); TLS is plumbed
  through values but the POC runs in clear inside the cluster.
- Changing the bridge itself. Problems found go back to the bridge team.
- Shovel/federation migration demos (PRD R12), MQTT/STOMP/AMQP 1.0.

**Anti-goals** (failure even if it technically works)

- The bridge's health affecting the broker's availability: a bridge problem
  must never take the active broker out of its Service or restart it.
- Any change in behaviour for users who don't enable the bridge.
- The bridge holding the broker's global admin credentials. It gets a SEMP user
  scoped to its own Message VPN, as its docs require.
- Cloud infrastructure (project IDs, Terraform) committed outside `poc/`, and
  inside `poc/` only through env vars.

## 3. Constraints and facts the design rests on

- **The bridge release** ships: a static musl binary (amd64, arm64), an OCI image
  (`.oci.tar`, runs as 65532:65532), docs, and a Helm chart that deploys one
  service instance as a StatefulSet (Parallel, 3 replicas, `maxReplicas` ≤ 10),
  a headless `-nodes` Service, a `-private` Service (port 15690: probes,
  metrics, provider API), a customer Service (5672 AMQP, 15672 management),
  optional NetworkPolicy, a PDB, and a ServiceAccount with no token.
- **The bridge's deployment contract** (docs, "The deployment contract") says:
  *"In Kubernetes, one StatefulSet per service instance, in a namespace of its
  own, never in the broker's pods."* Sidecar mode contradicts this; see §8 R1.
- **Readiness**: an instance is not ready until `service create` has run once
  for its prefix, and until `cluster_formation.target_cluster_size_hint`
  instances are up.
- **Inputs per instance**: env `SAB_SERVICE` (prefix, e.g. `svc-1/`),
  `SAB_SMF_HOSTS`, `SAB_SMF_VPN`, `SAB_SEMP_URLS`, `SAB_QUEUE_OPEN_QUOTA_MB`,
  `SAB_MAX_INSTANCES`, `SAB_NODE_NAME`, `SAB_TOTAL_MEMORY`/`GOMEMLIMIT`, and
  optional `SAB_NODE_PORT`/`SAB_MANAGEMENT_PORT` overrides; secrets directory
  `/etc/solace-amqp091-bridge/secrets/` with `solace/` (client username,
  password), `semp/` (SEMP user, password), `identities/identities.json`
  (provider identities, password hashes `rabbit_password_hashing_sha256`), and
  optional `broker/`, `private/`, `otlp/`. Files are taken as exact bytes (no
  trailing newline). Secrets are mounted whole (never `subPath`) so rotation
  works without restart.
- **Broker preparation** (docs, Setup step 1): a dedicated Message VPN with basic
  auth (internal) and a spool quota; a client profile (guaranteed send/receive,
  endpoint create, transacted sessions, reject-on-no-subscription, min keepalive
  3 s, connections per username ≥ 3 × (SAB_MAX_INSTANCES + 2)); an ACL profile
  (connect allow; publish disallow except `<prefix>>`, `#P2P/QUE/<prefix>>`,
  `#P2P/QTMP/>`; subscribe disallow except `<prefix>>`); a client username; a
  management (SEMP) user with global access `none` and read-write on the VPN
  (needs SEMP v1 or CLI); and the per-queue quota figure (800000 on Standard).
- **This chart today**: one StatefulSet (1 pod, or 3 with `solace.redundancy`:
  primary, backup, monitor), `podManagementPolicy: Parallel`,
  `terminationGracePeriodSeconds: 1200`. The broker Service selects
  `active: "true"` (the label the readiness script / pod-modifier sets). A
  headless `-discovery` Service exists in HA. The admin password is in the
  chart's Secret. An optional sidecar precedent exists: `insights.enabled`
  adds `insights-agent` to the broker pods.
- **Port clash**: the broker container already declares 5672 (AMQP 1.0) and
  5671. In sidecar mode the bridge shares the pod's network namespace, so it
  cannot listen on 5672.
- **Pod security**: broker pods run as 1000001 with `fsGroup: 1000002`; the
  bridge image runs as 65532 and requires a read-only root FS, no privilege
  escalation, all capabilities dropped.
- **Cluster**: the test GKE Autopilot cluster, project `$GCP_PROJECT`,
  region `$GCP_REGION`, Kubernetes 1.35 (kubectl context `$KUBE_CONTEXT`).
  Provisioned outside this repo.

## 4. Approaches considered

| Approach | Trade-off | Outcome |
|---|---|---|
| **A. Sidecar only**, a `bridge` container in the broker StatefulSet, like `insights-agent` | Least code. But bridge count is tied to broker count (1 or 3, one on the monitor), bridge readiness gates broker pod readiness, port clash on 5672, and it contradicts the bridge's deployment contract | Kept as one of two modes, with limits (§5.4) |
| **B. Companion StatefulSet in this chart**, templates adapted from the bridge's chart, wired to the broker automatically | One install gives a working service; independent scaling and health; matches the bridge's contract. Cost: keep templates in step with bridge releases | **Chosen as the default mode** |
| **C. The bridge's chart as a dependency** in `pubsubplus/charts/` with `condition:` | Reuses its chart unchanged. But it is unpublished and its version changes per build, cannot derive our broker's addresses, and B's broker-prep is still needed | Rejected |

**Decision (user):** support **both** companion and sidecar.
**Recommendation accepted:** companion is the full-featured default; sidecar is
the lean option with documented limits.

## 5. Design

### 5.1 Values surface

A new top-level `amqpBridge` block (names are the builder's to refine; shape is
the decision):

```yaml
amqpBridge:
  enabled: false
  deployment: companion        # companion | sidecar
  image:
    repository: ""             # e.g. <region>-docker.pkg.dev/<project>/amqp-bridge-poc/solace-amqp091-bridge
    tag: ""                    # or digest
    digest: ""
    pullPolicy: IfNotPresent
    pullSecretName: ""
  service: svc-1/              # SAB_SERVICE prefix
  vpn: amqp-bridge             # Message VPN the bridge uses (created by brokerSetup)
  queueOpenQuotaMb: 800000
  companion:
    replicas: 3
    maxReplicas: 3
  resources: { memoryMi: 512, cpuRequest: 250m, cpuLimit: "" }
  ports: { amqp: 5672, management: 15672 }   # customer-facing Service ports
  customerService: { type: LoadBalancer, annotations: {} }
  brokerSetup:
    enabled: true              # false = provider prepares the broker and Secrets
  serviceCreate:
    enabled: true
    emulatedVersion: "4.4"
    messageMemory: 128MiB
    deliveryInFlight: 16MiB
    defaultUser: app           # first service user; password generated into a Secret
    extraConfig: ""            # appended RabbitMQ-format config
  existingSecrets: {}          # solace/semp/identities overrides when brokerSetup.enabled=false
  tls: { listeners: "", private: "", broker: "" }
  metricsOpen: false
```

`values.schema.json` gains the block with `enabled` default false and an enum
for `deployment`. Validation fails the render for: missing image; sidecar with
`companion.*` overrides that can't apply; `maxReplicas` < `replicas`.

### 5.2 Shared by both modes

**Broker addressing.** The bridge always reaches the broker through the
broker's own Service (`<fullname>.<ns>.svc`), SMF `tcp://…:55555` and SEMP
`http://…:8080`, so it follows the active broker on HA failover without
knowing pod roles. TLS addresses (`tcps://…:55443`, `https://…:1943`) are used
when `tls.enabled` and `amqpBridge.tls.broker` is set.

**Broker setup Job** (`brokerSetup.enabled`, default true). Runs after the broker
is active and performs the bridge docs' Setup step 1, idempotently (each object
created if absent, left alone if present):

1. Message VPN, client profile, ACL profile and its exceptions, client username
   (SEMP v2), sized from `companion.maxReplicas` or the broker pod count.
2. SEMP management user with global access `none` and read-write on the VPN
   (SEMP v1).
3. Generates the bridge's credentials and writes the Secrets
   `<fullname>-amqp-bridge-solace`, `-semp`, `-identities` (three identities:
   provisioner, support, manager, with hashed passwords; plaintext provisioner
   and manager credentials kept in a separate Secret for tooling), and
   `-create` (provisioner credentials, default user password).
   Secrets are created once and never regenerated on upgrade.

It authenticates with the chart's existing admin Secret. In HA it talks to the
active broker through the Service, so config-sync copies the VPN to the standby.
It needs a ServiceAccount with RBAC to create/get Secrets in the namespace.

**Service create Job** (`serviceCreate.enabled`). Runs `solace-amqp091-bridge
service create --id <release>-<prefix>` with the image of the bridge, a
ConfigMap holding the service's RabbitMQ-format config (emulated version,
message memory, delivery in flight, `target_cluster_size_hint` = instance
count, `default_user`/`default_pass` reference, plus `extraConfig`), against
the first instance's private listener. It waits for the instance to listen, and
is safe to re-run (an existing service is not an error).

**Install ordering.** The bridge is not ready until `service create` has run,
and `service create` needs a listening instance, so neither Job may be a Helm
hook that blocks on, or is blocked by, `helm --wait` readiness. The builder must
pick an ordering that converges with and without `--wait` (for example, plain
Jobs with retry/backoff that wait on their own preconditions, rather than
post-install hooks). The broker setup Job must complete before bridge pods can
start (they mount its Secrets); a pod waiting on a missing Secret is acceptable
during convergence.

**Footprint on default users.** With `enabled: false` none of this renders.

### 5.3 Companion mode (default)

Adapted from the bridge chart's templates, under `templates/amqpBridge/`:

- StatefulSet `<fullname>-amqp-bridge`, Parallel, `companion.replicas`,
  restricted pod security (65532, read-only root, drop ALL, seccomp default),
  topology spread across zones and hosts, startup/liveness/readiness probes on
  the private port, grace period 150 s, memory request = limit with
  `SAB_TOTAL_MEMORY`/`GOMEMLIMIT` derived as the bridge chart does.
  `SAB_MAX_INSTANCES = companion.maxReplicas`.
- Headless `-amqp-bridge-nodes` (publishNotReadyAddresses), `-amqp-bridge-private`
  (ClusterIP 15690), customer Service `-amqp-bridge` (ports 5672/15672, type
  from values), PDB, ServiceAccount without token.
- Same namespace as the broker (the bridge docs prefer a namespace of its own;
  one release of this chart is one namespace already, so this is the accepted
  deviation from its contract for companion mode).

### 5.4 Sidecar mode (lean)

- A `amqp-bridge` container added to the broker StatefulSet pod template, with
  its own container-level security context (runAsUser 65532; the pod's
  `fsGroup` is a supplementary group, so it can read 0440 Secret files).
- **Liveness probe only, no startup or readiness probe**, so the bridge can never
  make a broker pod not ready.
- `SAB_NODE_PORT` / container port moved off 5672 (e.g. 5673) and management
  off 15672 if it clashes; the customer Service maps service port 5672 → the
  bridge's port.
- `SAB_MAX_INSTANCES` = broker pod count (1 or 3). In HA the monitor pod runs a
  bridge too; it is a full instance connecting through the broker Service.
- `SAB_NODE_NAME` built from the pod name and the `-discovery` headless Service
  (HA) or a new headless Service (non-HA, rendered only in sidecar mode).
- A new customer Service `<fullname>-amqp-bridge` selecting **all** broker pods
  (not `active: "true"`), and a `-amqp-bridge-private` Service.
- The broker's `terminationGracePeriodSeconds` (1200) already covers the
  bridge's 120 s drain.

**Accepted, documented limits:** a client can land on a bridge that isn't ready
and be refused, then retry; instance count fixed by broker mode; the bridge
restarts when its broker pod rolls (one pod at a time); broker pod memory
request grows by the bridge's.

### 5.5 Image to internal registry

A POC script loads the release's `.oci.tar` (amd64), tags it with the release
version, and pushes it, using `crane`, to the Artifact Registry Docker repo
`amqp-bridge-poc` in project `$GCP_PROJECT`, region `$GCP_REGION`.
Nodes pull with their default identity and no pull secret. Both the companion and sidecar values point at it. The chart takes
`image.digest` in preference to `tag` when set.

### 5.6 The POC (`poc/amqp-bridge/` in this repo)

```
poc/amqp-bridge/
  README.md                  runbook: prerequisites, steps, expected output, teardown
  push-image.sh              .oci.tar → Artifact Registry via crane (project/region from env)
  values-sidecar.yaml        non-HA broker, bridge sidecar
  values-companion-ha.yaml   HA broker, 3 companion instances
  rabbitmq/                  single-node RabbitMQ (official image, version matching
                             bridge.emulated_version, management plugin on)
  client/                    Go module (amqp091-go): scenario runner + Dockerfile
  client-job.yaml            runs the client in-cluster against both endpoints
```

**Cluster** (prerequisite, outside this repo): the test GKE Autopilot cluster
(project `$GCP_PROJECT`, region `$GCP_REGION`, Kubernetes 1.35). The POC
namespace is `amqp-bridge-poc`. RabbitMQ's admin login comes from Secret
`rabbitmq-admin` and works for both the management UI and AMQP. The README
lists what's required of a cluster, not how this one is built.

**POC runs**

1. **Sidecar, non-HA**: install the chart with `values-sidecar.yaml`; run the
   comparison client.
2. **Companion, HA**: install with `values-companion-ha.yaml`; run the
   comparison client; then the resilience scenarios.

**The comparison client** runs each scenario against RabbitMQ and against the
bridge with identical code and prints a table: scenario, RabbitMQ result,
bridge result, verdict (`match`, `expected deviation DEV-nnn`, `MISMATCH`).
Exit code non-zero on any `MISMATCH`. Scenarios:

- connect/auth, channel open/close, error codes on invalid operations
- exchange types: direct, topic, fanout, headers; exchange-to-exchange binding
- publisher confirms; `mandatory` returns; persistent vs transient
- consume with manual ack; `basic.nack`/`basic.reject` with and without requeue;
  prefetch (basic.qos)
- dead-lettering, per-message and per-queue TTL, max-length with overflow
- direct reply-to; `tx.select/commit/rollback`
- management HTTP API: list queues, read queue depth, publish and get

The expected-deviation map is a table in the client keyed by scenario, each
entry naming the bridge's DEV id from its register.

**Resilience scenarios** (companion HA only; bridge only, no RabbitMQ
comparison): publish with confirms at a steady rate while (a) deleting one
bridge pod, then (b) deleting the active broker pod to force failover; the
client reconnects and finally drains the queue. Pass when every confirmed
message is received at least once and duplicates are only of unconfirmed or
redelivered messages.

## 6. What's decided vs left to the builder

**Decided by the user**
- Bridge in this chart, off by default, configurable.
- Both sidecar and companion modes.
- Image pushed to an internal registry.
- POC folder with a real RabbitMQ and a custom client.
- A real cluster (not kind).

**Proposed by me, not yet confirmed** (flagged for review)
- Companion is the default mode; sidecar has liveness only.
- The chart prepares the broker itself (brokerSetup Job), on by default.
- Artifact Registry repo `amqp-bridge-poc` in the cluster's own project; the test GKE Autopilot cluster.
- Go + amqp091-go for the client; resilience included as the HA run.
- POC runs in clear inside the cluster (§6.6 below).

**Left to the builder**
- Exact value names beyond the shape in §5.1; template file layout.
- Which image the setup Job runs (it needs a shell, curl and openssl or
  equivalent, plus a way to compute `rabbit_password_hashing_sha256`).
- Job ordering mechanism that converges with and without `--wait` (§5.2).
- Chart unit tests in `tests/` for both modes and for `enabled: false`
  producing unchanged output.

### 6.6 TLS

Values carry Secret names for the listeners, private listener and broker
authorities, mounted as the bridge chart does. The POC leaves them empty: AMQP
and management in clear inside the cluster, and the broker reached in clear,
which the bridge docs allow as a documented exception on the provider's own
network.

## 7. Success criteria

1. `helm template` with defaults is identical before and after the change.
2. Both modes install on the GKE Autopilot cluster and reach a ready bridge with a
   single `helm install` (plus the image push).
3. The comparison client reports no `MISMATCH` in either mode.
4. HA resilience run loses no confirmed message.
5. A broker pod stays ready and active while its sidecar bridge is failing.

## 8. Risks

- **R1. Sidecar contradicts the bridge's deployment contract** ("never in the
  broker's pods"). The bridge team may not support it. The POC tests it; if it
  fails for reasons the bridge owns, sidecar ships as experimental or is dropped.
- **R2. Readiness and install ordering** (§5.2) can deadlock `helm --wait`.
- **R3. Broker sizing.** The bridge's message-size check depends on the broker's
  connection-scaling tier; the chart's default `solace.size` must satisfy it.
- **R4. Unreleased build.** The chart and image change per build; the templates
  copied from the bridge chart must be refreshed per release.
- **R5. Licensing.** The image statically links Solace's C API (Solace API
  License) and OpenSSL/musl. Fine for an internal registry; a public chart that
  references a public image needs legal review (PRD §10.10).

## Decisions (2026-12-03)

- **Q1**: work lives on feature branch `LewisKSaint/amqp-bridge-poc`, kept out of
  the 3.11.0 release until there is a public image and legal review.
- **Q2**: sidecar changes may roll the broker pods. NOTES.txt warns when the
  sidecar is combined with redundancy; companion is recommended for HA.
- **Q3**: the supported lifecycle is fresh install, image upgrade, scaling within
  `maxReplicas`, and uninstall then reinstall. `config apply` is out of scope.
