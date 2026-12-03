# AMQP 0-9-1 Bridge

The chart can deploy the Solace AMQP 0-9-1 bridge next to the broker. The bridge lets AMQP 0-9-1 clients (for
example RabbitMQ client libraries) use the broker. It is opt-in: with `amqpBridge.enabled=false`, the default,
nothing in this document renders.

**The bridge is unreleased and the image is not public.** Use an image from your internal registry only. See
[Risks](#risks).

Names below use `<fullname>` for the chart's full name (see `solace.fullname`) and `<name>` for
`<fullname>-amqp-bridge`. The `<fullname>` part of `<name>` is cut to 38 characters, so `<name>` is at most 50:
every Service and Job name stays within 63 characters (Jobs up to revision 9999), and the companion StatefulSet name
within 52.

## Enabling the Bridge

Set at least the image and `enabled`:

```yaml
amqpBridge:
  enabled: true
  image:
    repository: registry.example.com/team/solace-amqp091-bridge   # your internal registry
    digest: sha256:<digest>                                        # preferred over tag
```

If both `image.digest` and `image.tag` are set, the digest is used. The chart fails to render if the
repository is empty, or if neither a tag nor a digest is set.

## Deployment Modes

`amqpBridge.deployment` selects one of two modes.

| | `companion` (default) | `sidecar` (experimental) |
|---|---|---|
| Where the bridge runs | Its own StatefulSet `<name>` in the same namespace | An extra `amqp-bridge` container in each broker pod |
| Number of bridges | `companion.replicas`, up to `companion.maxReplicas` | One per broker pod: 1, or 3 with `solace.redundancy` (the monitor pod runs one too) |
| Ports in the pod | `ports.amqp` / `ports.management` (5672 / 15672) | `sidecar.amqpPort` / `sidecar.managementPort` (5673 / 15673); the customer Service maps 5672 / 15672 to them |
| Probes | Startup, liveness, readiness | Liveness only. A bridge that is running but not ready leaves the broker pod Ready; a bridge container that is not running makes the pod NotReady, and a crash-looping bridge keeps the broker out of its Service indefinitely |
| Effect of a bridge change (image, resources, Secrets) | Rolls only the bridge pods | Rolls the broker pods; in HA this causes failovers |
| Scaling | Independent of the broker | Tied to the broker pod count |
| Matches the bridge's deployment contract | Yes, except that it shares the broker's namespace | No: see risk R1 |
| Recommended for HA | Yes | No |

In sidecar mode:

- `companion.*` values are ignored.
- A bridge that is running but not ready does not take its broker pod out of service: the sidecar has no readiness
  probe. Check bridge health through the create Job and the bridge's own liveness probe.
- Because each bridge restart is a broker outage, the sidecar's liveness probe is lenient: a 60 s initial delay, a
  check every 20 s, and a restart only after 3 failures in a row. (The companion's liveness probe, behind its startup
  probe, checks every 10 s and also restarts after 3 failures.)
- A bridge container that is not running does. While it restarts, the pod is not Ready, so the broker's Service drops
  it until the bridge is back, though the broker container keeps running and keeps its `active` label. On GKE a killed
  bridge was back in about 2 seconds; a bridge in `CrashLoopBackOff` keeps the broker out of its Service.
- The broker pod's ServiceAccount (`<fullname>-sa`) may patch pods, and the bridge is network-facing, so the bridge
  must not get its token. Sidecar mode sets `automountServiceAccountToken: false` on the broker pod and mounts a
  projected token volume (the token, the `kube-root-ca.crt` CA and the namespace) into the `pubsubplus` container
  alone, at the standard `/var/run/secrets/kubernetes.io/serviceaccount`, so the broker's pod-label patching keeps
  working. The `amqp-bridge` container has no ServiceAccount mount. With `insights.enabled`, the insights agent gets no
  token either.
- With `solace.redundancy=true`, NOTES.txt prints a warning that any bridge change rolls the broker pods.
- The bridge's node names use the broker's `<fullname>-discovery` headless Service. HA already renders it. In
  non-HA mode, sidecar mode renders it for you (`templates/amqpBridge/sidecar-discovery.yaml`).

## Objects the Chart Creates

| Object | Name | Mode |
|---|---|---|
| ServiceAccount (no token) | `<name>` | both |
| StatefulSet | `<name>` | companion |
| PodDisruptionBudget (`maxUnavailable: 1`) | `<name>` | companion |
| Headless Service | `<name>-nodes` | companion |
| Private Service (port 15690: probes and metrics) | `<name>-private` | both |
| Customer Service (`ports.amqp`, `ports.management`) | `<name>` | both |
| Headless Service | `<fullname>-discovery` | sidecar, non-HA only |
| ConfigMap with `service.conf` | `<name>-config` | `serviceCreate.enabled` |
| Job: create the service | `<name>-create-r<rev>` | `serviceCreate.enabled` |
| ConfigMap with the setup script | `<name>-setup` | `brokerSetup.enabled` |
| Job: prepare the broker | `<name>-setup-r<rev>` | `brokerSetup.enabled` |
| ServiceAccount, Role and RoleBinding for the setup Job | `<name>-setup` | `brokerSetup.enabled` |

`<rev>` is the Helm release revision.

The setup Job writes these Secrets (it, not Helm, creates them):

| Secret | Holds |
|---|---|
| `<name>-solace` | `username`, `password` of the broker client username the bridge connects with |
| `<name>-semp` | `username`, `password` of the bridge's SEMP management user |
| `<name>-identities` | `identities.json`: hashes of the three provider identities |
| `<name>-create` | `credentials.json` (the `provisioner` identity) and `default-pass` |
| `<name>-identity-credentials` | `support.json` and `manager.json` |

## Values

All values are under `amqpBridge`. For the reference, see `pubsubplus/values.yaml` from [values.yaml](values.yaml).

| Parameter | Description | Default |
|---|---|---|
| `enabled` | Set to `true` to deploy the bridge. | `false` |
| `deployment` | `companion` or `sidecar`. See [Deployment Modes](#deployment-modes). | `companion` |
| `image.repository` | Bridge image repository. Required. Use your internal registry. | `""` |
| `image.tag` | Bridge image tag. Set this or `image.digest`. | `""` |
| `image.digest` | Bridge image digest, for example `sha256:...`. Preferred; wins over `image.tag`. | `""` |
| `image.pullPolicy` | Image pull policy for the bridge containers. | `IfNotPresent` |
| `image.pullSecretName` | Image pull secret for the bridge containers. The setup Job uses the broker's `image.pullSecretName`. | `""` |
| `service` | The bridge's service prefix (`SAB_SERVICE`). Must end in `/`. Do not change it after install. | `svc-1/` |
| `vpn` | Message VPN the bridge uses. The setup Job creates it. Do not change it after install. | `amqp-bridge` |
| `queueOpenQuotaMb` | `SAB_QUEUE_OPEN_QUOTA_MB`. | `800000` |
| `companion.replicas` | Bridge pods in companion mode. | `3` |
| `companion.maxReplicas` | The most replicas you will scale to. Must be at least `replicas`. Sizes `SAB_MAX_INSTANCES` and the broker client profile. | `3` |
| `sidecar.amqpPort` | AMQP port of the sidecar inside the broker pod. | `5673` |
| `sidecar.managementPort` | Management port of the sidecar inside the broker pod. | `15673` |
| `resources.memoryMi` | Memory request and limit, in Mi. `SAB_TOTAL_MEMORY` and `GOMEMLIMIT` are derived from it. | `512` |
| `resources.cpuRequest` | CPU request. | `250m` |
| `resources.cpuLimit` | CPU limit. No limit when empty. | `""` |
| `ports.amqp` | AMQP port of the customer Service (and of the pod, in companion mode). | `5672` |
| `ports.management` | Management port of the customer Service (and of the pod, in companion mode). | `15672` |
| `customerService.type` | Type of the customer Service `<name>`. **See the warning below the table: the default is public.** | `LoadBalancer` |
| `customerService.annotations` | Annotations for the customer Service. | `{}` |
| `jobs.backoffLimit` | Retries for the setup and create Jobs. | `20` |
| `jobs.ttlSecondsAfterFinished` | How long a finished Job stays. | `3600` |
| `brokerSetup.enabled` | Run the setup Job. Set `false` when the provider prepares the broker and the Secrets. | `true` |
| `brokerSetup.spoolQuotaMb` | Message spool quota of the bridge's Message VPN, in MB. | `5000` |
| `serviceCreate.enabled` | Run the create Job. | `true` |
| `serviceCreate.emulatedVersion` | `bridge.emulated_version` in `service.conf`. | `"4.4"` |
| `serviceCreate.messageMemory` | `bridge.message_memory` in `service.conf`. | `128MiB` |
| `serviceCreate.deliveryInFlight` | `bridge.delivery_in_flight` in `service.conf`. | `16MiB` |
| `serviceCreate.defaultUser` | First service user. Its password is generated into `<name>-create`, key `default-pass`. | `app` |
| `serviceCreate.extraConfig` | Text appended to `service.conf`, in RabbitMQ format. | `""` |
| `existingSecrets.solace` | Name of your own Secret to mount in place of `<name>-solace`. | `""` |
| `existingSecrets.semp` | Name of your own Secret to mount in place of `<name>-semp`. | `""` |
| `existingSecrets.identities` | Name of your own Secret to mount in place of `<name>-identities`. | `""` |
| `tls.listeners` | Name of an existing Secret with the TLS material for the bridge's listeners. | `""` |
| `tls.private` | Name of an existing Secret for the private listener. When set, the probes and the create Job use HTTPS. | `""` |
| `tls.broker` | Name of an existing Secret for the broker's TLS listeners. Applies only when the chart's `tls.enabled` is also `true`; the bridge then uses `tcps://...:55443` and `https://...:1943`. | `""` |
| `metricsOpen` | `SAB_METRICS_OPEN`. | `false` |

> **Warning: the default customer Service is a public, plaintext endpoint.** With `customerService.type:
> LoadBalancer`, most clouds give `<name>` a public IP, and it exposes AMQP and the bridge's management API in clear.
> NOTES.txt repeats this warning when the type is `LoadBalancer`. To keep it inside your network, either use an internal
> load balancer, for example on GKE:
>
> ```yaml
> amqpBridge:
>   customerService:
>     type: LoadBalancer
>     annotations:
>       networking.gke.io/load-balancer-type: "Internal"
> ```
>
> or make the Service cluster-internal with `customerService.type: ClusterIP` and reach it from inside the cluster
> (or through `kubectl port-forward`).

The `serviceCreate.*` values are read once, when the service is created. Every revision's create Job sends
`service.conf` again under the same `--id`, which the bridge answers at once while the file is unchanged; a changed file
makes it fail with `operation_id_in_use`. Change a created service with the bridge's `config apply` instead. For the
same reason `service.conf` sets no `cluster_formation.target_cluster_size_hint`, which would follow `companion.replicas`
and break the create Job on every scale; set one through `extraConfig` only if you won't scale.

Notes:

- `existingSecrets.{solace,semp,identities}` are meant for `brokerSetup.enabled: false`, when the provider prepares
  the broker. With setup enabled, the Job still writes its own Secrets, and the override only makes the pods mount
  yours instead.
- With `brokerSetup.enabled: false` and `serviceCreate.enabled: true`, you must also provide the Secret
  `<name>-create` (keys `credentials.json` and `default-pass`) yourself.
- Do not change `service` or `vpn` after install. The setup Job only adds objects: the old ACL exceptions and the old
  VPN access stay on the broker.
- `companion.*` values are ignored in sidecar mode.

## Install Order

One `helm install` is enough. The pieces converge on their own:

1. The broker starts. The bridge pods start at the same time and stay **not ready**.
2. The setup Job waits for SEMP, then prepares the broker: Message VPN, client profile, ACL profile and exceptions,
   client username, and the SEMP management user. It also creates the Secrets above.
3. The create Job runs `service create` against the first bridge pod. Bridge pods become ready once it succeeds.

Both Jobs retry up to `jobs.backoffLimit` times, so they tolerate the broker or the bridge not being up yet. Both
are named per release revision (`-setup-r<rev>`, `-create-r<rev>`), so `helm upgrade` creates new Jobs rather than
colliding with finished ones, and `helm install --wait` converges.

The setup Job reaches SEMP at `http://<fullname>:8080` inside the cluster (or `https://<fullname>:1943` when
`tls.broker` is used). With the plain URL, the broker admin password crosses the pod network in clear. This is a
known limitation of the POC.

The setup Job's Role gives `get` and `patch` on its five Secrets by name. It also needs `create` on Secrets without
names, because Kubernetes cannot restrict `create` by name.

### Secrets Survive Uninstall

The setup Job's Secrets are not owned by Helm. They survive `helm uninstall` on purpose, so a reinstall reuses the
same passwords and the objects on the broker line up.

The broker admin password is different. Unless you set `solace.usernameAdminPasswordSecretName` (or
`solace.usernameAdminPassword`), the chart generates it into `<fullname>-secrets`, which Helm deletes on uninstall. A reinstall then generates a new one, but a broker on
the kept PVCs still has the old one and refuses it. **To reinstall on kept PVCs, set
`solace.usernameAdminPasswordSecretName` to a Secret that outlives the release** (key `username_admin_password`, holding
the broker's current admin password), from the first install on. Without it, the setup Job stops at once with an
error that SEMP refused the admin credentials (HTTP 401 or 403) and names that value; it does not retry.

To start over, delete the five Secrets and the broker PVCs:

```bash
kubectl delete secret <name>-solace <name>-semp <name>-identities <name>-create <name>-identity-credentials
kubectl delete pvc <the broker's PVCs; list them with kubectl get pvc>
```

## Reading Credentials

The password of the first service user (`serviceCreate.defaultUser`, `app` by default):

```bash
kubectl get secret <name>-create -o jsonpath='{.data.default-pass}' | base64 -d
```

The provisioner identity, used by `service create`, is in the same Secret, key `credentials.json`:

```bash
kubectl get secret <name>-create -o jsonpath='{.data.credentials\.json}' | base64 -d
```

The manager identity is in `<name>-identity-credentials`, key `manager.json` (the support identity is in
`support.json`):

```bash
kubectl get secret <name>-identity-credentials -o jsonpath='{.data.manager\.json}' | base64 -d
```

## Supported Lifecycle

- Fresh install.
- Image upgrade (change `image.digest` or `image.tag`).
- Scaling `companion.replicas` within `companion.maxReplicas`.
- Uninstall, then reinstall (see [Secrets Survive Uninstall](#secrets-survive-uninstall)). A reinstall that keeps the
  broker PVCs needs `solace.usernameAdminPasswordSecretName` pointing at an admin Secret that outlives the release.

`config apply` is not supported through the chart. Pick `companion.maxReplicas` large enough at install.

## Risks

- **R1: Sidecar mode goes against the bridge's own rules.** The bridge's deployment contract says it runs
  "in Kubernetes, one StatefulSet per service instance ... never in the broker's pods". The bridge team may not
  support sidecar mode, so treat it as experimental. Companion mode is the supported shape.
- **R5: Licensing.** The image statically links Solace's C API, OpenSSL and musl. That is fine for an internal
  registry. A public chart that points at a public image needs legal review first. Until then, do not publish the
  image or a default `image.repository`.
