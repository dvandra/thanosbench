"""Verify uploaded blocks against the checkpoint files of a running Job."""

from collections import Counter
import json
import os
from pathlib import Path
import re
import subprocess
import sys


def audit():
    work = Path(os.environ["WORK"])
    manifest = json.loads((work / "manifest.json").read_text())
    roster = set(manifest["clusters"])
    weeks = manifest["weeks"]
    blocks_per_week = manifest["blocks_per_week"]
    bucket = manifest["s3_bucket"]
    prefix = manifest["s3_prefix"] + "/"
    nested = str(manifest.get("per_cluster_prefix", os.environ.get("PER_CLUSTER_PREFIX", "0")))
    if nested not in {"0", "1"}:
        raise ValueError("Invalid per-cluster layout flag")
    state = work / "state"
    checkpoints = sorted(state.glob("*.done"))
    counts = Counter()
    expected = set()
    ulids = set()
    checkpoint_name = re.compile(r"(.+)\.w(0|[1-9][0-9]*)\.done")
    for checkpoint in checkpoints:
        match = checkpoint_name.fullmatch(checkpoint.name)
        if match is None:
            raise ValueError(f"Unexpected checkpoint {checkpoint.name}")
        cluster, week = match.groups()
        ids = checkpoint.read_text().split()
        if cluster not in roster or not 0 <= int(week) < weeks or len(ids) != blocks_per_week:
            raise ValueError(f"Unexpected checkpoint {checkpoint.name}")
        counts[cluster] += 1
        for uid in ids:
            if uid in ulids or not re.fullmatch(r"[0-9A-HJKMNP-TV-Z]{26}", uid):
                raise ValueError(f"Duplicate or invalid block ID {uid} in {checkpoint.name}")
            ulids.add(uid)
            root = prefix + (cluster + "/" if nested == "1" else "") + uid + "/"
            expected.update(root + name for name in ("meta.json", "index", "chunks/000001"))

    aws = ["aws"]
    if os.environ.get("AWS_PROFILE_NAME"):
        aws.extend(("--profile", os.environ["AWS_PROFILE_NAME"]))
    listing = subprocess.check_output(
        [*aws, "s3api", "list-objects-v2", "--bucket", bucket, "--prefix", prefix,
         "--query", "Contents[].[Key,Size]", "--output", "json",
         "--no-cli-pager"],
        text=True,
    )
    objects = json.loads(listing) or []
    missing = expected - {key for key, size in objects if size > 0}
    if missing:
        raise ValueError(f"{len(missing)} checkpointed objects missing, including {min(missing)}")

    complete = sum(count == weeks for count in counts.values())
    retrying = sorted(p.name for p in state.glob("*.failed"))
    print(f"{complete}/{len(roster)} clusters complete")
    print(f"{len(checkpoints)}/{len(roster) * weeks} cluster-weeks published")
    print(f"{len(ulids)} checkpointed blocks verified in S3")
    print(f"{len(retrying)} cluster-weeks in retry queue")
    if retrying:
        print(", ".join(retrying))


if __name__ == "__main__":
    try:
        audit()
    except (KeyError, ValueError, OSError, subprocess.CalledProcessError) as error:
        sys.exit(f"Audit failed. {error}")
