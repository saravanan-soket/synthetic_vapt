#!/usr/bin/env bash
# Worker entrypoint: wire Loop config + registry mirror, pre-pull base images, then run the command.
set -euo pipefail

# Workers get per-worker HOMEs; podman's runroot must stay one shared dir.
export XDG_RUNTIME_DIR="${XDG_RUNTIME_DIR:-/tmp/run-$(id -u)}"
mkdir -p -m 700 "$XDG_RUNTIME_DIR"

# Loop config (settings.json + auth.json) comes from a mounted secret; Loop needs it writable-adjacent.
mkdir -p "$LOOP_CODING_AGENT_DIR"
if [[ -d /etc/loop-agent ]]; then
  for f in settings.json auth.json models.json; do
    [[ -f /etc/loop-agent/$f ]] && cp "/etc/loop-agent/$f" "$LOOP_CODING_AGENT_DIR/$f"
  done
fi

# 1M repos x Docker Hub pulls will hit rate limits: route docker.io through a pull-through mirror.
if [[ -n "${VAPT_REGISTRY_MIRROR:-}" ]]; then
  mkdir -p ~/.config/containers
  cat > ~/.config/containers/registries.conf <<EOF
[[registry]]
prefix = "docker.io"
location = "docker.io"
[[registry.mirror]]
location = "${VAPT_REGISTRY_MIRROR}"
insecure = ${VAPT_REGISTRY_MIRROR_INSECURE:-false}
EOF
fi

# Warm the base images loop-defensive builds on (once per pod, shared by all its workers).
if [[ "${VAPT_PREPULL:-1}" == "1" ]]; then
  for img in ${VAPT_PREPULL_IMAGES:-python:3.12-bookworm node:20-bookworm golang:1.22-bookworm buildpack-deps:bookworm}; do
    podman pull -q "docker.io/library/$img" >/dev/null 2>&1 || echo "prepull failed: $img" >&2
  done
fi

echo "loop commit: $(cat /usr/local/share/loop-commit 2>/dev/null || echo unknown)"
exec "$@"
