#!/usr/bin/env bash
# Builds the custom Flink image with docker and loads it straight into RKE2's
# containerd image store (namespace k8s.io). No image registry is involved:
# the private registry used for other components on this host is not reachable
# from here, and for a single-node cluster this is simpler anyway.
set -euo pipefail

cd "$(dirname "$0")/../docker"

IMAGE="${IMAGE:-flink-iceberg-demo:1.20.1}"
CONTAINERD_ADDRESS="${CONTAINERD_ADDRESS:-/run/k3s/containerd/containerd.sock}"

echo "==> docker build -t ${IMAGE}"
# --provenance=false --sbom=false: BuildKit's default attestation/SBOM
# manifests produce a multi-manifest image index that containerd's CRI image
# service fails to resolve on import (visible via `ctr images ls` but not
# `crictl images` -> kubelet gets ErrImagePull). A plain single-platform
# manifest avoids that.
docker build --provenance=false --sbom=false -t "${IMAGE}" .

echo "==> importing into containerd (namespace k8s.io) so kubelet can find it"
docker save "${IMAGE}" | ctr -n k8s.io --address "${CONTAINERD_ADDRESS}" images import --platform linux/amd64 -

# Images imported via `ctr images import` land in containerd's generic image
# store but are invisible to the CRI plugin (and therefore to kubelet/crictl)
# until they carry this label -- normally set automatically when an image is
# pulled through CRI itself. Without it you get ErrImagePull/ImagePullBackOff
# on a pod even though `ctr images ls` shows the image present and complete.
echo "==> labeling image as CRI-managed so kubelet's crictl can see it"
ctr -n k8s.io --address "${CONTAINERD_ADDRESS}" images label "docker.io/library/${IMAGE}" io.cri-containerd.image=managed

echo "==> verifying (crictl, i.e. what kubelet actually sees)"
crictl -r "unix://${CONTAINERD_ADDRESS}" images | grep "${IMAGE%%:*}"
