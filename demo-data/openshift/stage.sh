#!/usr/bin/env bash
# Copy a Linux amd64 binary into the waiting Job's PVC.
set -euo pipefail

if [[ $# -lt 2 || $# -gt 4 ]]; then
  echo "Usage: bash $0 <namespace> <linux-amd64-binary> [job] [oc-context]" >&2
  exit 2
fi

namespace=$1
binary=$2
job=${3:-thanosbench-pilot}
oc_args=(-n "$namespace")
if [[ -n "${4:-}" ]]; then
  oc_args+=(--context "$4")
fi
if ! file -b "$binary" | grep -q '^ELF 64-bit .* x86-64, .*statically linked'; then
  echo "Expected a statically linked Linux amd64 binary at $binary" >&2
  exit 2
fi

digest=$(shasum -a 256 < "$binary" | cut -d ' ' -f 1)
for ((attempt = 0; attempt < 30; attempt++)); do
  pod=$(oc "${oc_args[@]}" get pods -l "job-name=$job" -o name)
  [[ -n "$pod" ]] && break
  sleep 2
done
[[ -n "$pod" ]] || { echo "No pod was created for job/$job." >&2; exit 1; }
oc "${oc_args[@]}" wait --for='jsonpath={.status.initContainerStatuses[0].state.running.startedAt}' \
  --timeout=5m pod -l "job-name=$job"
oc "${oc_args[@]}" exec -i "job/$job" -c stage -- /bin/bash -ec '
  cd /work/runner
  temp=$(mktemp ./thanosbench.XXXXXX)
  trap '\''rm -f "$temp"'\'' EXIT
  cat > "$temp"
  printf "%s  %s\n" "$1" "$temp" | sha256sum --check --status
  chmod 0755 "$temp"
  mv -f "$temp" thanosbench
' stage "$digest" < "$binary"
