#!/bin/sh
# Push the AMQP bridge OCI image from a release zip to Artifact Registry.
# Required env: GCP_PROJECT, GCP_REGION, BRIDGE_ZIP (path to the release zip).
# Prints the image digest as the last line.
set -eu

: "${GCP_PROJECT:?set GCP_PROJECT}"
: "${GCP_REGION:?set GCP_REGION}"
: "${BRIDGE_ZIP:?set BRIDGE_ZIP to the path of the bridge release zip}"

[ -f "$BRIDGE_ZIP" ] || { echo "BRIDGE_ZIP not found: $BRIDGE_ZIP" >&2; exit 1; }

WORK=$(mktemp -d)
trap 'rm -rf "$WORK"' EXIT
unzip -q "$BRIDGE_ZIP" -d "$WORK"

OCI_TAR=$(find "$WORK" -name '*.oci.tar' | head -n 1)
[ -n "$OCI_TAR" ] || { echo "no *.oci.tar found in $BRIDGE_ZIP" >&2; exit 1; }
VERSION_FILE=$(find "$WORK" -name VERSION | head -n 1)
[ -n "$VERSION_FILE" ] || { echo "no VERSION file found in $BRIDGE_ZIP" >&2; exit 1; }
VERSION=$(tr -d '[:space:]' < "$VERSION_FILE")

REPO=amqp-bridge-poc
REGISTRY="$GCP_REGION-docker.pkg.dev"
IMAGE="$REGISTRY/$GCP_PROJECT/$REPO/solace-amqp091-bridge"

if ! gcloud artifacts repositories describe "$REPO" \
    --project="$GCP_PROJECT" --location="$GCP_REGION" >/dev/null 2>&1; then
  gcloud artifacts repositories create "$REPO" \
    --project="$GCP_PROJECT" --repository-format=docker --location="$GCP_REGION"
fi

gcloud auth configure-docker "$REGISTRY" --quiet

# The release ships an OCI image layout as a tar (index.json, blobs/), not a docker
# tarball, so unpack it: crane push reads a directory as an OCI layout.
OCI_DIR="$WORK/oci-layout"
mkdir -p "$OCI_DIR"
tar -xf "$OCI_TAR" -C "$OCI_DIR"
crane push "$OCI_DIR" "$IMAGE:$VERSION" >&2
crane digest "$IMAGE:$VERSION"
