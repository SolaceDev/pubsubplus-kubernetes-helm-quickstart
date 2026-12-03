#!/bin/sh
# Fault injection for the resilience run. Start the client Job first
# (client-resilience-job.yaml); this script waits for its pod (selected by
# job-name, up to 120s to appear), then:
#   T+60s   deletes the bridge pod  amqp-poc-pubsubplus-amqp-bridge-1
#   T+180s  deletes the active broker pod (label active=true)
# Required env: KUBE_CONTEXT. Optional: NS (default amqp-bridge-poc).
# Read the verdict from the Job's logs afterwards.
set -eu

: "${KUBE_CONTEXT:?set KUBE_CONTEXT}"
NS="${NS:-amqp-bridge-poc}"
RELEASE="${RELEASE:-amqp-poc}"
BRIDGE_POD="${BRIDGE_POD:-$RELEASE-pubsubplus-amqp-bridge-1}"

k() { kubectl --context "$KUBE_CONTEXT" -n "$NS" "$@"; }
ts() { date -u +%Y-%m-%dT%H:%M:%SZ; }
log() { printf '%s %s\n' "$(ts)" "$*"; }

JOB="${JOB:-amqp-bridge-poc-resilience}"
log "waiting for the pod of job/$JOB (up to 120s to appear)"
i=0
while [ -z "$(k get pod -l "job-name=$JOB" -o name)" ]; do
  i=$((i + 1))
  if [ "$i" -gt 60 ]; then log "no pod for job/$JOB after 120s; start the Job first"; exit 1; fi
  sleep 2
done
k wait --for=condition=ready pod -l "job-name=$JOB" --timeout=300s
T0=$(date +%s)
log "T+0s: client is running"

wait_until() { # seconds since T0
  now=$(( $(date +%s) - T0 ))
  [ "$now" -ge "$1" ] || sleep $(( $1 - now ))
}

wait_until 60
log "T+60s: deleting bridge pod $BRIDGE_POD"
k delete pod "$BRIDGE_POD" --wait=false

wait_until 180
ACTIVE=$(k get pod -l "app.kubernetes.io/instance=$RELEASE,active=true" -o name)
# exactly one pod name: non-empty and no whitespace (a second name would add a newline)
case "$ACTIVE" in
  "" | *[[:space:]]*) ACTIVE_BAD=1 ;;
  *) ACTIVE_BAD=0 ;;
esac
if [ "$ACTIVE_BAD" -ne 0 ]; then
  log "expected exactly one active broker pod, got: '$ACTIVE'"
  exit 1
fi
log "T+180s: deleting active broker $ACTIVE"
k delete "$ACTIVE" --wait=false

log "done injecting faults; read the verdict with: kubectl --context \"\$KUBE_CONTEXT\" -n $NS logs job/$JOB"
