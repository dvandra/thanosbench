#!/usr/bin/env bash
# Copy an immutable demo-data master into a private, mutable hub S3 prefix.
#
# The copy is two-phase: all block data first, then every meta.json. Thanos uses
# meta.json as the block discovery marker, so a hub never observes a partial block.
# For a per-cluster master, strip the cluster folder when copying to the hub.
#
# Required:
#   BUCKET=oia-rs
#   MASTER_PREFIX=rs-perf-shared/20c-180d-2026-10-24
#   HUB_PREFIX=my-hub-thanos/20c-180d-2026-10-24
# Optional:
#   DEST_BUCKET=$BUCKET AWS_PROFILE_NAME=oia-rs RESUME=0 DRY_RUN=0
#   CLUSTERS="ac-test-man-1 ac-test-man-2"  (per-cluster masters only)
#   MANIFEST_OUT=./hub.manifest.json       (local manifest for validators)
#
# The selected AWS profile must be able to read the source and write the
# destination. For an interrupted copy, re-run the exact command with RESUME=1.
set -euo pipefail

BUCKET="${BUCKET:-}"
DEST_BUCKET="${DEST_BUCKET:-$BUCKET}"
MASTER_PREFIX="${MASTER_PREFIX:-}"
HUB_PREFIX="${HUB_PREFIX:-}"
AWS_PROFILE_NAME="${AWS_PROFILE_NAME:-oia-rs}"
RESUME="${RESUME:-0}"
DRY_RUN="${DRY_RUN:-0}"
CLUSTERS="${CLUSTERS:-}"
MANIFEST_OUT="${MANIFEST_OUT:-}"

for v in BUCKET DEST_BUCKET MASTER_PREFIX HUB_PREFIX; do
  [[ -n "${!v}" ]] || { echo "ABORT: $v is required." >&2; exit 1; }
done
for v in MASTER_PREFIX HUB_PREFIX; do
  value="${!v}"
  [[ "$value" =~ ^[A-Za-z0-9._-]+(/[A-Za-z0-9._-]+)*$ ]] || {
    echo "ABORT: $v='$value' must be a plain prefix with no leading/trailing slash or spaces." >&2
    exit 1
  }
done
[[ "$RESUME" == "0" || "$RESUME" == "1" ]] || { echo "ABORT: RESUME must be 0 or 1." >&2; exit 1; }
[[ "$DRY_RUN" == "0" || "$DRY_RUN" == "1" ]] || { echo "ABORT: DRY_RUN must be 0 or 1." >&2; exit 1; }
[[ "$BUCKET" != "$DEST_BUCKET" || ( "$MASTER_PREFIX/" != "$HUB_PREFIX/"* && "$HUB_PREFIX/" != "$MASTER_PREFIX/"* ) ]] || {
  echo "ABORT: master and hub prefixes must be disjoint." >&2
  exit 1
}

AWS=(aws)
[[ -n "$AWS_PROFILE_NAME" ]] && AWS+=(--profile "$AWS_PROFILE_NAME")
aws_() { "${AWS[@]}" "$@"; }

TMP_DIR="$(mktemp -d)"
cleanup() { rm -rf "$TMP_DIR"; }
trap cleanup EXIT

echo "== source completion contract =="
aws_ s3 cp "s3://$BUCKET/$MASTER_PREFIX/manifest.json" "$TMP_DIR/manifest.json" --only-show-errors || {
  echo "ABORT: master manifest is missing; the source is not a completed dataset." >&2
  exit 2
}
aws_ s3 ls "s3://$BUCKET/$MASTER_PREFIX/" --recursive > "$TMP_DIR/source.list"

EXPECTED_BLOCKS=$(python3 - "$TMP_DIR" "$BUCKET" "$MASTER_PREFIX" "$HUB_PREFIX" "$CLUSTERS" <<'PY'
import hashlib
import json
from pathlib import Path
import re
import sys

def abort(message):
    sys.exit(f"ABORT: {message}")

directory, bucket, master, hub, selection = sys.argv[1:]
directory = Path(directory)
manifest = json.loads((directory / "manifest.json").read_text())
if (manifest.get("s3_bucket"), manifest.get("s3_prefix")) != (bucket, master):
    abort("manifest identifies a different master")
count = manifest.get("expected_blocks")
if not re.fullmatch(r"[1-9][0-9]*", str(count)):
    abort("manifest expected_blocks is invalid")
count = int(count)

uid_pattern = re.compile(r"[0-9A-HJKMNP-TV-Z]{26}")
cluster_pattern = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]*")
inventory = {}
with (directory / "source.list").open() as listing:
    for line in listing:
        _, _, size, key = line.rstrip("\n").split(maxsplit=3)
        relative = key[len(master) + 1:]
        if relative == "manifest.json":
            continue
        root, _, rest = relative.partition("/")
        if uid_pattern.fullmatch(root):
            cluster, uid, name = "", root, rest
        else:
            cluster, (uid, _, name) = root, rest.partition("/")
        if (not key.startswith(master + "/") or not uid_pattern.fullmatch(uid)
                or (cluster and not cluster_pattern.fullmatch(cluster))
                or not name or re.search(r"\s", name)):
            abort(f"unexpected master object {key}")
        owner, files = inventory.setdefault(uid, (cluster, {}))
        if owner != cluster:
            abort(f"block {uid} occurs in more than one folder")
        files[name] = int(size)

if len(inventory) != count or any("meta.json" not in files for _, files in inventory.values()):
    abort(f"master inventory does not contain {count} complete blocks")
if "block_ulids" in manifest:
    ids = manifest["block_ulids"]
    if len(ids) != count or set(ids) != set(inventory):
        abort("master inventory does not match manifest block IDs")

folders = {cluster for cluster, _ in inventory.values()}
nested = "" not in folders
if "" in folders and len(folders) != 1:
    abort("master mixes flat and per-cluster blocks")
if manifest.get("per_cluster_prefix", int(nested)) != int(nested):
    abort("master layout does not match the manifest")

roster = manifest.get("clusters", [])
selected = selection.split()
if selected and (not nested or len(set(selected)) != len(selected) or not set(selected) <= folders):
    abort("CLUSTERS must be a list of distinct folders in a per-cluster master")
if nested:
    if folders != set(roster) or len(roster) != len(folders):
        abort("master folders do not match the manifest cluster roster")
    counts = dict.fromkeys(folders, 0)
    for uid, (cluster, files) in inventory.items():
        counts[cluster] += 1
        if (files["meta.json"] == 0 or not files.get("index")
                or not any(name.startswith("chunks/") and size for name, size in files.items())):
            abort(f"block {cluster}/{uid} lacks metadata, index, or chunks")
    if any(total != manifest.get("blocks_per_cluster") for total in counts.values()):
        abort("a master folder has the wrong number of blocks")

chosen = set(selected) if selected else folders
block_ids = sorted(uid for uid, (cluster, _) in inventory.items() if cluster in chosen)
roots = [f"{master}/{cluster}" if cluster else master for cluster in sorted(chosen)]
(directory / "copy-roots").write_text("\n".join(roots) + "\n")
with (directory / "expected.objects").open("w") as output:
    for uid in block_ids:
        for name, size in inventory[uid][1].items():
            print(f"{size}\t{uid}/{name}", file=output)

marker = {"source_bucket": bucket, "source_prefix": master, "expected_blocks": len(block_ids)}
if nested:
    marker["selection_sha256"] = hashlib.sha256("\n".join([*roots, *block_ids]).encode()).hexdigest()
(directory / "marker").write_text(json.dumps(marker, separators=(",", ":")))

if selected:
    manifest["clusters"] = [cluster for cluster in roster if cluster in chosen]
manifest.update(block_ulids=block_ids, expected_blocks=len(block_ids), hub_prefix=hub)
# Validators should use the explicitly supplied hub context, even when the
# producer's manifest recorded a different cluster.
manifest.pop("expected_server_substr", None)
(directory / "hub.manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
print(len(block_ids))
PY
) || exit 2

echo "certified source: s3://$BUCKET/$MASTER_PREFIX/ ($EXPECTED_BLOCKS blocks selected)"
MARKER="$(cat "$TMP_DIR/marker")"
MARKER_KEY="$HUB_PREFIX/.copy-source.json"
if [[ "$RESUME" == "0" ]]; then
  FIRST_KEY="$(aws_ s3api list-objects-v2 --bucket "$DEST_BUCKET" --prefix "$HUB_PREFIX/" --no-paginate --max-keys 1 --query 'Contents[0].Key' --output text)"
  [[ "$FIRST_KEY" == "None" ]] || {
    echo "ABORT: destination is not empty ($FIRST_KEY). Use a new prefix, or RESUME=1 only for this exact interrupted copy." >&2
    exit 3
  }
else
  REMOTE_MARKER="$(aws_ s3 cp "s3://$DEST_BUCKET/$MARKER_KEY" - --only-show-errors 2>/dev/null || true)"
  [[ "$REMOTE_MARKER" == "$MARKER" ]] || {
    echo "ABORT: resume marker is missing or identifies a different master; refusing to mix datasets." >&2
    exit 3
  }
  echo "resume marker matches the requested master"
fi
if [[ "$DRY_RUN" == "1" ]]; then
  echo "== DRY_RUN: would copy these source prefixes to s3://$DEST_BUCKET/$HUB_PREFIX/ =="
  sed "s|^|s3://$BUCKET/|" "$TMP_DIR/copy-roots"
  exit 0
fi
if [[ "$RESUME" == "0" ]]; then
  printf '%s\n' "$MARKER" | aws_ s3 cp - "s3://$DEST_BUCKET/$MARKER_KEY" --only-show-errors
fi

echo "== phase 1/2: block data (meta.json excluded) =="
while IFS= read -r root; do
  aws_ s3 cp "s3://$BUCKET/$root/" "s3://$DEST_BUCKET/$HUB_PREFIX/" \
    --recursive --exclude '*/meta.json' --exclude 'manifest.json' --only-show-errors
done < "$TMP_DIR/copy-roots"

echo "== phase 2/2: discovery metadata =="
while IFS= read -r root; do
  aws_ s3 cp "s3://$BUCKET/$root/" "s3://$DEST_BUCKET/$HUB_PREFIX/" \
    --recursive --exclude '*' --include '*/meta.json' --only-show-errors
done < "$TMP_DIR/copy-roots"

aws_ s3 ls "s3://$DEST_BUCKET/$HUB_PREFIX/" --recursive \
  | awk -v prefix="$HUB_PREFIX/" -v marker="$MARKER_KEY" '$4 != marker {print $3 "\t" substr($4, length(prefix)+1)}' \
  | LC_ALL=C sort > "$TMP_DIR/dest.objects"
LC_ALL=C sort "$TMP_DIR/expected.objects" > "$TMP_DIR/expected.sorted"
if ! cmp -s "$TMP_DIR/expected.sorted" "$TMP_DIR/dest.objects"; then
  echo "ABORT: destination object keys or sizes do not match the selected master blocks." >&2
  exit 4
fi
if [[ -n "$MANIFEST_OUT" ]]; then
  cp "$TMP_DIR/hub.manifest.json" "$MANIFEST_OUT"
fi

echo "== copy complete =="
echo "verified $EXPECTED_BLOCKS blocks at s3://$DEST_BUCKET/$HUB_PREFIX/"
