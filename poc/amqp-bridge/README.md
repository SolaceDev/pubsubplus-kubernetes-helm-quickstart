# AMQP Bridge POC on GKE Autopilot

End-to-end proof of concept for the `pubsubplus` chart's AMQP 0-9-1 bridge: a sidecar run, a companion HA run,
resilience checks and lifecycle operations, with RabbitMQ alongside as the reference broker.

Everything runs in the namespace `amqp-bridge-poc`: RabbitMQ, the chart release `amqp-poc` and the client Job.

Names used below (verified with `helm template amqp-poc pubsubplus`):

| Thing | Name |
|---|---|
| Chart fullname | `amqp-poc-pubsubplus` |
| Bridge base name | `amqp-poc-pubsubplus-amqp-bridge` |
| Bridge customer Service | `amqp-poc-pubsubplus-amqp-bridge` (ports 5672 and 15672; in sidecar mode the management API is on the same Service) |
| Secret with the `app` user's password | `amqp-poc-pubsubplus-amqp-bridge-create`, key `default-pass` |

Every `helm` and `kubectl` command passes the context explicitly, so the global kubeconfig is never changed.

Autopilot provisions nodes on demand, so the first pods of each install take several minutes to schedule.

## Prerequisites

- `gcloud`, `crane`, `helm`, `kubectl` and Go installed.
- A GKE Autopilot cluster, and a kubectl context pointing at it.
- The bridge release zip, `solace-amqp091-bridge-musl-linux-amd64.zip`.

## 1. Set the Environment Variables

Set these in every shell you use for the runbook. Nothing here is committed.

```sh
export GCP_PROJECT=<your-gcp-project>
export GCP_REGION=<your-region>
export KUBE_CONTEXT=<your-kubectl-context>
export BRIDGE_ZIP=~/Documents/Solace/source/amqp-bridge/solace-amqp091-bridge-musl-linux-amd64.zip   # example path
export NS=amqp-bridge-poc

```

## 2. Push the Image

From the repository root. The script unzips the release, creates the Artifact Registry repository `amqp-bridge-poc`
if it is missing, pushes the image tagged with the release's `VERSION`, and prints the digest as its last line.

```sh
unset IMAGE_DIGEST
PUSH_OUT=$(poc/amqp-bridge/push-image.sh) && IMAGE_DIGEST=$(printf '%s\n' "$PUSH_OUT" | tail -n 1) && case "$IMAGE_DIGEST" in sha256:*) export IMAGE_DIGEST; echo "digest $IMAGE_DIGEST";; *) echo "push failed or bad digest" >&2; unset IMAGE_DIGEST;; esac
export IMAGE_REPO=$GCP_REGION-docker.pkg.dev/$GCP_PROJECT/amqp-bridge-poc/solace-amqp091-bridge
echo "$IMAGE_REPO@$IMAGE_DIGEST"
```

If the push fails, `IMAGE_DIGEST` stays unset and every `helm` command below refuses to run.

The values files leave `amqpBridge.image.repository` and `digest` as `REPLACE`; every `helm` command below passes them
with `--set`. Autopilot nodes pull from Artifact Registry in the same project without a pull secret.

### The Comparison Client Image

The client (`poc/amqp-bridge/client`, Go and `amqp091-go`) runs identical scenarios against RabbitMQ and the bridge and
prints a verdict table. Build it for `linux/amd64` and push it to the same Artifact Registry repository:

```sh
export CLIENT_IMAGE=$GCP_REGION-docker.pkg.dev/$GCP_PROJECT/amqp-bridge-poc/client:dev
docker buildx build --platform linux/amd64 -t "$GCP_REGION-docker.pkg.dev/$GCP_PROJECT/amqp-bridge-poc/client:dev" --push poc/amqp-bridge/client
```

### The Spring Boot Client Image

The Spring Boot client (`poc/amqp-bridge/spring-client`, Spring AMQP) checks that a typical Spring application works
unchanged against the bridge: `RabbitAdmin`, `RabbitTemplate` with JSON, confirms and returns, listener containers
(auto ack, reject to a DLX, stateless retry, prefetch), request-reply and transactions. Build it for `linux/amd64` and
push it to the same repository:

```sh
export SPRING_CLIENT_IMAGE=$GCP_REGION-docker.pkg.dev/$GCP_PROJECT/amqp-bridge-poc/spring-client:dev
docker buildx build --platform linux/amd64 -t "$GCP_REGION-docker.pkg.dev/$GCP_PROJECT/amqp-bridge-poc/spring-client:dev" --push poc/amqp-bridge/spring-client
```

## 3. Create the Namespace and the RabbitMQ Admin Secret

```sh
kubectl --context "$KUBE_CONTEXT" create namespace $NS --dry-run=client -o yaml | kubectl --context "$KUBE_CONTEXT" apply -f -
kubectl --context "$KUBE_CONTEXT" -n $NS create secret generic rabbitmq-admin \
  --from-literal=username=admin \
  --from-literal=password=$(openssl rand -hex 16)
```

The password is generated here and never committed. The same user logs in to the RabbitMQ management UI and over AMQP.

## 4. Install RabbitMQ

```sh
kubectl --context "$KUBE_CONTEXT" apply -f poc/amqp-bridge/rabbitmq/
kubectl --context "$KUBE_CONTEXT" -n $NS rollout status statefulset/rabbitmq --timeout=15m
```

The image is `rabbitmq:4.4.1-management`, matching the bridge's emulated version 4.4. Storage is an `emptyDir`
for simplicity: deleting the pod loses its data, which is fine for a POC. The Service `rabbitmq` is ClusterIP only.

## Log In

### RabbitMQ

```sh
# Admin password
kubectl --context "$KUBE_CONTEXT" -n $NS get secret rabbitmq-admin -o jsonpath='{.data.password}' | base64 -d; echo

# Management UI: open http://localhost:15672 and log in as admin
kubectl --context "$KUBE_CONTEXT" -n $NS port-forward svc/rabbitmq 15672:15672
```

AMQP URL for in-cluster clients:

```
amqp://admin:<pw>@rabbitmq.amqp-bridge-poc.svc:5672/
```

### The Bridge

Use these once the chart is installed (steps 5 and 6).

```sh
# The "app" user's password
kubectl --context "$KUBE_CONTEXT" -n $NS get secret amqp-poc-pubsubplus-amqp-bridge-create -o jsonpath='{.data.default-pass}' | base64 -d; echo

# Bridge management API: open http://localhost:25672
kubectl --context "$KUBE_CONTEXT" -n $NS port-forward svc/amqp-poc-pubsubplus-amqp-bridge 25672:15672
```

AMQP URL for in-cluster clients:

```
amqp://app:<pw>@amqp-poc-pubsubplus-amqp-bridge.amqp-bridge-poc.svc:5672/
```

## 5. Sidecar Run

Install a non-HA broker with the bridge as a sidecar container.

```sh
helm --kube-context "$KUBE_CONTEXT" install amqp-poc pubsubplus -n $NS \
  -f poc/amqp-bridge/values-sidecar.yaml \
  --set amqpBridge.image.repository=$IMAGE_REPO \
  --set amqpBridge.image.digest="${IMAGE_DIGEST:?run the push step first}"

kubectl --context "$KUBE_CONTEXT" -n $NS rollout status statefulset/amqp-poc-pubsubplus --timeout=20m
# Jobs are named per Helm revision and are deleted after 1 hour, so wait promptly.
REV=$(helm --kube-context "$KUBE_CONTEXT" -n $NS list --filter '^amqp-poc$' -o json | grep -o '"revision":"[0-9]*"' | grep -o '[0-9]*')
kubectl --context "$KUBE_CONTEXT" -n $NS wait --for=condition=complete --timeout=20m \
  job/amqp-poc-pubsubplus-amqp-bridge-setup-r$REV job/amqp-poc-pubsubplus-amqp-bridge-create-r$REV
```

### Run the Comparison Client

The Job `amqp-bridge-poc-client` reads the RabbitMQ login from Secret `rabbitmq-admin` and the bridge's `app` password
from Secret `amqp-poc-pubsubplus-amqp-bridge-create`, and prints no password. Delete any earlier run first, because a
Job's pod template cannot be changed:

```sh
kubectl --context "$KUBE_CONTEXT" -n $NS delete job amqp-bridge-poc-client --ignore-not-found
sed "s|CLIENT_IMAGE|${CLIENT_IMAGE:?build and push the client first}|" poc/amqp-bridge/client-job.yaml | kubectl --context "$KUBE_CONTEXT" apply -f -
# Follows the logs until the client exits; Autopilot may take minutes to schedule the pod.
kubectl --context "$KUBE_CONTEXT" -n $NS logs -f job/amqp-bridge-poc-client --pod-running-timeout=15m
kubectl --context "$KUBE_CONTEXT" -n $NS get job amqp-bridge-poc-client -o jsonpath='succeeded={.status.succeeded} failed={.status.failed}{"\n"}'
```

Expected output: a header line with the run ID, then one row per scenario,

```
scenario                     | rabbitmq                             | bridge                               | verdict
-----------------------------+--------------------------------------+--------------------------------------+--------
connect.auth-ok              | ok connected channel-closed conne... | ok connected channel-closed conne... | match
...
48 scenarios: 48 match, 0 expected deviation, 0 MISMATCH (0 failed on both targets)
```

The verdict is `match`, `expected deviation DEV-nnn` (a difference the bridge's deviation register documents, listed in
`client/verdict.go`), or `MISMATCH`. The Job succeeds only when there is no `MISMATCH` and every scenario succeeded on
RabbitMQ: RabbitMQ is the reference, so a failure there (for example when a target is unreachable and both sides fail
alike) fails the run even though the row reads `match`. The summary counts rows that failed on both sides. The Job has
`backoffLimit: 0`, so a failed run is not retried. The URL flags take `host:port` and `http://host:port` only; a value
with a scheme or credentials is rejected, because credentials come from the Secrets.
To run a subset, add `-only=<regex>` to the Job's `args`, for example `-only=^mgmt\.`.

### Run the Spring Boot Client

Run the Spring Boot client after the Go client, in the sidecar run and again in the companion run. It uses the
same Secrets and prints the same table (`scenario | rabbitmq | bridge | verdict`, with a `spring.` prefix on every scenario). The Job's pod needs more memory
than the Go client's (768Mi), and Autopilot may take minutes to schedule it:

```sh
kubectl --context "$KUBE_CONTEXT" -n $NS delete job amqp-bridge-poc-spring-client --ignore-not-found
sed "s|SPRING_CLIENT_IMAGE|${SPRING_CLIENT_IMAGE:?build and push the Spring Boot client first}|" poc/amqp-bridge/spring-client-job.yaml | kubectl --context "$KUBE_CONTEXT" apply -f -
# Read the table: follows the logs until the client exits.
kubectl --context "$KUBE_CONTEXT" -n $NS logs -f job/amqp-bridge-poc-spring-client --pod-running-timeout=15m
kubectl --context "$KUBE_CONTEXT" -n $NS get job amqp-bridge-poc-spring-client -o jsonpath='succeeded={.status.succeeded} failed={.status.failed}{"\n"}'
```

The verdicts, the exit code (1 on any `MISMATCH` or any RabbitMQ failure) and the deviation map
(`Verdict.EXPECTED_DEVIATIONS` in `spring-client/src/main/java/com/solace/poc/springclient/Verdict.java`) follow the Go
client. Scenario failures are logged to stderr with the password removed; the table goes to stdout.

Then uninstall and delete the PVCs so the next run starts clean. The setup Job's Secrets survive `helm uninstall` on
purpose; delete them too for a fully fresh start.

```sh
helm --kube-context "$KUBE_CONTEXT" uninstall amqp-poc -n $NS
kubectl --context "$KUBE_CONTEXT" -n $NS get pvc
kubectl --context "$KUBE_CONTEXT" -n $NS delete pvc -l app.kubernetes.io/instance=amqp-poc
kubectl --context "$KUBE_CONTEXT" -n $NS delete secret amqp-poc-pubsubplus-amqp-bridge-{solace,semp,identities,create,identity-credentials} --ignore-not-found
```

## 6. Companion HA Run and Resilience Run

Create the broker's admin password Secret first. `values-companion-ha.yaml` names it, and since Helm doesn't own it,
it outlives `helm uninstall`: a reinstall on the kept PVCs (step 7 (c)) must give the broker the admin password it
already has, and the chart's own generated Secret is deleted with the release.

```sh
kubectl --context "$KUBE_CONTEXT" -n $NS create secret generic amqp-poc-admin \
  --from-literal=username_admin_password=$(openssl rand -hex 16)
```

Install an HA broker with a separate bridge StatefulSet. It starts at 2 bridge replicas so that step 7 can scale it
to 3 without another install; `maxReplicas` is 3 from the start. `--wait` returns once every pod is ready, which
needs the standby broker ready too: `values-companion-ha.yaml` sets `solace.readinessProbeTimeoutSeconds: 5`
because the standby's readiness check takes longer than the default 1 s on Autopilot.

```sh
helm --kube-context "$KUBE_CONTEXT" install amqp-poc pubsubplus -n $NS \
  -f poc/amqp-bridge/values-companion-ha.yaml \
  --set amqpBridge.image.repository=$IMAGE_REPO \
  --set amqpBridge.image.digest="${IMAGE_DIGEST:?run the push step first}" \
  --set amqpBridge.companion.replicas=2 \
  --wait --timeout 20m

# Jobs are named per Helm revision and are deleted after 1 hour, so wait promptly.
REV=$(helm --kube-context "$KUBE_CONTEXT" -n $NS list --filter '^amqp-poc$' -o json | grep -o '"revision":"[0-9]*"' | grep -o '[0-9]*')
kubectl --context "$KUBE_CONTEXT" -n $NS wait --for=condition=complete --timeout=20m \
  job/amqp-poc-pubsubplus-amqp-bridge-setup-r$REV job/amqp-poc-pubsubplus-amqp-bridge-create-r$REV
```

Run the comparison client exactly as in step 5 ("Run the Comparison Client"), then the Spring Boot client ("Run the
Spring Boot Client"); the bridge Service name is the same in both modes.

### Scale the Bridge to 3

Scale the bridge from 2 to 3 replicas before the resilience run (lifecycle operation (b)). `maxReplicas` stays 3, so
the running instances are not restarted.

```sh
helm --kube-context "$KUBE_CONTEXT" upgrade amqp-poc pubsubplus -n $NS \
  -f poc/amqp-bridge/values-companion-ha.yaml \
  --set amqpBridge.image.repository=$IMAGE_REPO \
  --set amqpBridge.image.digest="${IMAGE_DIGEST:?run the push step first}" \
  --wait --timeout 20m
REV=$(helm --kube-context "$KUBE_CONTEXT" -n $NS list --filter '^amqp-poc$' -o json | grep -o '"revision":"[0-9]*"' | grep -o '[0-9]*')
kubectl --context "$KUBE_CONTEXT" -n $NS wait --for=condition=complete --timeout=20m \
  job/amqp-poc-pubsubplus-amqp-bridge-setup-r$REV job/amqp-poc-pubsubplus-amqp-bridge-create-r$REV
kubectl --context "$KUBE_CONTEXT" -n $NS get statefulset amqp-poc-pubsubplus-amqp-bridge   # READY 3/3
```

### Resilience Run

The client's `-mode resilience` runs against the bridge only. It publishes persistent, sequence-numbered messages with
publisher confirms to a durable classic queue `resilience-<runid>` for 5 minutes (50 msgs/s), reconnecting with backoff
whenever the connection drops, and re-publishes anything unconfirmed with the same sequence number. It then drains the
queue on a fresh connection. Pass rule (spec 5.6): every confirmed message is received at least once, and a duplicate
is allowed only if its message was published more than once (an attempt was not confirmed) or a copy arrived flagged
redelivered. A duplicate with neither excuse is counted as `bad-duplicates` and fails the run, as does any lost message.

`resilience.sh` waits for the client pod, then deletes a bridge pod at T+60s (`amqp-poc-pubsubplus-amqp-bridge-1`,
or `BRIDGE_POD`) and the active broker pod (label `active=true`) at T+180s. The Service sends the client to any bridge
pod, and deleting another one doesn't touch its connection, so find the pod that holds it and pass that. Start the
Job, then run the script right away:

```sh
kubectl --context "$KUBE_CONTEXT" -n $NS delete job amqp-bridge-poc-resilience --ignore-not-found
sed "s|CLIENT_IMAGE|${CLIENT_IMAGE:?build and push the client first}|" poc/amqp-bridge/client-resilience-job.yaml | kubectl --context "$KUBE_CONTEXT" apply -f -

# the bridge pod holding the client's connection, from the management API (node rabbit@<pod>.<...>)
kubectl --context "$KUBE_CONTEXT" -n $NS wait --for=condition=ready pod -l job-name=amqp-bridge-poc-resilience --timeout=5m
APP_PW=$(kubectl --context "$KUBE_CONTEXT" -n $NS get secret amqp-poc-pubsubplus-amqp-bridge-create -o jsonpath='{.data.default-pass}' | base64 -d)
kubectl --context "$KUBE_CONTEXT" -n $NS port-forward svc/amqp-poc-pubsubplus-amqp-bridge 25672:15672 >/dev/null & PF=$!
sleep 5
BRIDGE_POD=$(curl -s -u "app:$APP_PW" http://localhost:25672/api/connections | grep -o '"node": *"rabbit@[^.]*' | head -n 1 | cut -d@ -f2)
kill $PF; unset APP_PW; echo "$BRIDGE_POD"

# needs KUBE_CONTEXT; NS defaults to amqp-bridge-poc
BRIDGE_POD=$BRIDGE_POD sh poc/amqp-bridge/resilience.sh

# when the Job ends (about 9 minutes; the deadline is 20 minutes)
kubectl --context "$KUBE_CONTEXT" -n $NS logs job/amqp-bridge-poc-resilience
kubectl --context "$KUBE_CONTEXT" -n $NS get job amqp-bridge-poc-resilience -o jsonpath='succeeded={.status.succeeded} failed={.status.failed}{"\n"}'
```

Expected output ends with one summary line, for example

```
published 15020, confirmed 15020, received 15031 (distinct 15020), duplicates 11, bad-duplicates 0, lost 0, reconnects 2
```

`reconnects` should be at least 1: deleting the client's own bridge pod drops its connection. The broker failover
alone adds none, because the bridge keeps its client connections while it reconnects to the new active broker. Exit 0 means `lost 0` and `bad-duplicates 0`. If `lost` is above 0 the
client prints the first 20 lost sequence numbers and keeps the queue `resilience-<runid>` for inspection; on success it
deletes the queue.


## 7. Lifecycle Operations

Run these on the companion HA install, after the resilience run. Operation (b), scaling, is in step 6.

(a) An upgrade that rolls the bridge. The same image under a second tag changes the pod template, so the bridge pods
roll one at a time and the new revision runs its own setup and create Jobs:

```sh
VERSION=$(unzip -p "$BRIDGE_ZIP" '*/VERSION' | tr -d '[:space:]')
crane tag "$IMAGE_REPO:$VERSION" poc-roll
helm --kube-context "$KUBE_CONTEXT" upgrade amqp-poc pubsubplus -n $NS \
  -f poc/amqp-bridge/values-companion-ha.yaml \
  --set amqpBridge.image.repository=$IMAGE_REPO \
  --set amqpBridge.image.digest= \
  --set amqpBridge.image.tag=poc-roll \
  --wait --timeout 20m
REV=$(helm --kube-context "$KUBE_CONTEXT" -n $NS list --filter '^amqp-poc$' -o json | grep -o '"revision":"[0-9]*"' | grep -o '[0-9]*')
kubectl --context "$KUBE_CONTEXT" -n $NS wait --for=condition=complete --timeout=20m \
  job/amqp-poc-pubsubplus-amqp-bridge-setup-r$REV job/amqp-poc-pubsubplus-amqp-bridge-create-r$REV
kubectl --context "$KUBE_CONTEXT" -n $NS rollout status statefulset/amqp-poc-pubsubplus-amqp-bridge --timeout=20m
```

(c) Uninstall keeping the PVCs, then reinstall. The setup Job finds its Secrets (they survive `helm uninstall`) and
reuses them, so the passwords stay the same, and the create Job exits 0 on the same service `--id`. This needs the
`amqp-poc-admin` Secret of step 6: with the chart's generated admin password, the reinstall generates a new one, the
broker on the kept PVCs refuses it, and the setup Job waits on SEMP's 401 until it gives up.

```sh
kubectl --context "$KUBE_CONTEXT" -n $NS get secret amqp-poc-pubsubplus-amqp-bridge-create -o jsonpath='{.metadata.uid}{"\n"}'
helm --kube-context "$KUBE_CONTEXT" uninstall amqp-poc -n $NS --wait
helm --kube-context "$KUBE_CONTEXT" install amqp-poc pubsubplus -n $NS \
  -f poc/amqp-bridge/values-companion-ha.yaml \
  --set amqpBridge.image.repository=$IMAGE_REPO \
  --set amqpBridge.image.digest="${IMAGE_DIGEST:?run the push step first}" \
  --wait --timeout 20m
kubectl --context "$KUBE_CONTEXT" -n $NS wait --for=condition=complete --timeout=20m \
  job/amqp-poc-pubsubplus-amqp-bridge-setup-r1 job/amqp-poc-pubsubplus-amqp-bridge-create-r1
# the same uid as before: the Secret was reused, not recreated
kubectl --context "$KUBE_CONTEXT" -n $NS get secret amqp-poc-pubsubplus-amqp-bridge-create -o jsonpath='{.metadata.uid}{"\n"}'
kubectl --context "$KUBE_CONTEXT" -n $NS logs job/amqp-poc-pubsubplus-amqp-bridge-create-r1 | tail -n 1
```

## 8. Tear Down

```sh
kubectl --context "$KUBE_CONTEXT" -n $NS delete job amqp-bridge-poc-client amqp-bridge-poc-spring-client amqp-bridge-poc-resilience --ignore-not-found
helm --kube-context "$KUBE_CONTEXT" uninstall amqp-poc -n $NS
kubectl --context "$KUBE_CONTEXT" -n $NS delete pvc -l app.kubernetes.io/instance=amqp-poc
kubectl --context "$KUBE_CONTEXT" -n $NS delete secret amqp-poc-pubsubplus-amqp-bridge-{solace,semp,identities,create,identity-credentials} --ignore-not-found
kubectl --context "$KUBE_CONTEXT" delete -f poc/amqp-bridge/rabbitmq/
kubectl --context "$KUBE_CONTEXT" -n $NS delete secret rabbitmq-admin amqp-poc-admin --ignore-not-found
kubectl --context "$KUBE_CONTEXT" -n $NS get pvc    # confirm nothing is left
```

Delete the namespace only if you created it for this POC: `kubectl delete namespace $NS`.
