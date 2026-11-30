# Cluster-local transfer for 20 labeled clusters

This is the record of the November 6, 2026 AWS S3 to Ceph transfer. The copy
remains in Ceph, but Thanos was subsequently switched back to AWS S3. The Job
manifests and selection lists are retained for review and recovery; the Jobs
were deleted after completion. For a new folder, use the
[reusable copy utility](../s3-folder-copy-utility/README.md). Do not use that
whole-folder utility for live Thanos blocks: copy data before `meta.json` as
shown here.

## Scope and destination

This selection copies AWS S3 blocks whose root-level `meta.json` has
`thanos.labels.cluster` equal to `ac-test-man-1` through `ac-test-man-20`.
It contains 68 blocks per cluster, **1,360 blocks total**:

- 6,557 data objects: 2,166,018,752,352 bytes.
- 1,360 `meta.json` objects: 2,480,199 bytes.
- 7,917 objects total: 2,166,021,232,551 bytes (about 1.970 TiB).

The source is `s3://oia-rs/perf-test-shared-data/category-1/`. The selected
objects retain their block-relative paths under the new Ceph prefix
`thanos/ac-test-man-1-to-20/` in bucket
`thanos-ceph-97e777ff-c845-4595-9eea-71fc4f10ad62`. That prefix was empty
at the read-only check. It is separate from the completed one-cluster
experiment at `thanos/ac-test-man-1/` and the small `transfer-pilot/` prefix.

The source also contains a nested `ac-test-man-41/` path (936 objects,
13.897 GiB), 288 root-level blocks without a cluster label, and a
`manifest.json`. Those are outside this 20-cluster selection. Blindly copying
the whole source prefix would include them and preserve the nested path,
which does not match the requested 20-cluster scope. The selection was built
from the block metadata labels, not folder names.

The [selection summary](selection-summary.json) records counts and bytes by
cluster. [data-files.txt](data-files.txt) and [meta-files.txt](meta-files.txt)
contain the exact relative S3 keys. The source listing was refreshed before
selection; all 20 clusters had 68 live root-level blocks. Each selected
block had `meta.json`, `index`, and at least one `chunks/` object.

## Capacity and transfer method

The CephCluster was `Ready`/`HEALTH_OK`. The RGW bucket data pool reported
`MAX AVAIL` of 5,297,368,203,264 bytes (about 4.818 TiB) after the
single-cluster copy. The selected 1.970 TiB is about 40.9% of that writable
logical estimate. The OBC declares no quota; a separate RGW bucket quota
has not been independently confirmed.

The initial transfer uses [rclone copy](https://rclone.org/commands/rclone_copy/)
with `--files-from`, `--size-only`, and `--immutable`. It skips completed
matching-size objects, fails on an existing size mismatch, and does not
delete destination objects. [Rclone sync](https://rclone.org/commands/rclone_sync/)
can delete destination-only objects, so a final source/destination
reconciliation and dry run will precede any deletion if the live source
changes during the transfer.

The 317-second `ac-test-man-1` cluster Job averaged 164.805 MiB/s for
55.417 GiB. If that rate held for 1.970 TiB, transfer would take roughly
3.5 hours. The full selection has many more objects, so this is a planning
reference, not a completion estimate.

## Prepared cluster resources

The selection ConfigMap has only object paths, no credentials. It mounts as
`/selection` in each Job. The five Jobs mount the existing AWS and Ceph
Secrets read-only, trust the OpenShift
service CA for the internal RGW endpoint, and keep their rclone config in a
memory-backed private directory. They use four transfers and a 100m CPU
request, matching the successful single-cluster Job.

1. [Data dry-run Job](data-dry-run-job.yaml): reports which of the 6,557
   data objects would copy.
2. [Data Job](data-job.yaml): copies data only. No `meta.json` is selected.
3. [Metadata dry-run Job](meta-dry-run-job.yaml): reports the 1,360 block
   metadata objects that would copy.
4. [Metadata Job](meta-job.yaml): copies `meta.json` only after the data Job
   has completed successfully.
5. [Validation Job](validation-job.yaml): compares the selected source and
   destination paths and sizes after metadata publication.

The ConfigMap and initial four transfer Jobs passed client-side manifest
parsing; each embedded shell script passed `sh -n`. Their names were unused
at the read-only cluster check. The live Thanos storage Secret still points
to AWS.
Fresh private read-only backups of the MCO, Thanos Secret, Ceph OBC/Secret,
and service CA ConfigMap are under
`perf-scale-cluster/backups/20261106T062253Z-before-thanos-switch/`.
The backup and transfer log paths in this record belong to the original run;
they are Git-ignored and are not included in this repository. Create fresh
backups before another object-store switch.

## User-executed sequence and verification gates

Run from the `thanosbench` repository root. The assistant performs read-only
checks; the user applies resources.

The Ceph bucket was provisioned with the
[ObjectBucketClaim](../thanos-ceph-obc.yaml) before these steps. The commands
below describe the completed transfer; running them again creates new Jobs
against the same source and destination. Applying the OBC manifest again in
another cluster generates a different bucket name; update each Job's Ceph
bucket setting before using it there.

```sh
oc apply -f perf-scale-cluster/thanos-ceph-obc.yaml
oc -n open-cluster-management-observability get obc thanos-ceph -o wide
```

Wait for `PHASE=Bound` before preparing the Secrets or transfer Jobs.

1. Create the selection ConfigMap from the checked-in path lists:

   ```sh
   oc -n open-cluster-management-observability create configmap \
     thanos-ceph-20-cluster-selection \
     --from-file=perf-scale-cluster/cluster-transfer-full/data-files.txt \
     --from-file=perf-scale-cluster/cluster-transfer-full/meta-files.txt
   ```

   The original run created the same ConfigMap from a generated YAML manifest.
   Use `create` because client-side `apply` stores a copy in the last-applied
   annotation. A
   read-only check found exactly the two expected keys, with 6,557 data
   paths and 1,360 metadata paths matching the local files byte for byte.
   The shared Ceph prefix remained empty. A fresh AWS listing still
   contained all 7,917 selected keys at the expected sizes and showed no
   new or removed root-level metadata keys.
2. Apply the data dry-run Job. Check that it plans exactly 6,557 data keys,
   no metadata, and leaves the new Ceph prefix empty. The user applied it;
   the Job completed at `2026-11-06T06:30:53Z`. Its log planned exactly
   6,557 unique keys, matching [data-files.txt](data-files.txt) with no
   extras or omissions, and reported 1.970 TiB in 36 seconds with zero
   errors. The Ceph prefix remained empty. The complete log is saved
   privately at `perf-scale-cluster/work/20-cluster-data-dry-run.log`.
   Command: `oc apply -f perf-scale-cluster/cluster-transfer-full/data-dry-run-job.yaml`.
3. Apply the real data Job. The user created it at
   `2026-11-06T06:32:03Z`. Its Pod was running on worker
   `d28-h05-000-r750` with no restarts. At `06:33:04Z`, rclone reported
   6.968 GiB transferred at 138.078 MiB/s. At `06:34:04Z`, it reported
   17.055 GiB at 166.066 MiB/s, ETA 3h 26m. The Ceph prefix held 199
   data objects (18,171,512,042 bytes) and zero `meta.json` objects.
   At `08:05:04Z` (13:35 IST), rclone reported 830.773 GiB of 1.970 TiB
   (41%) copied, with 3,050 of 6,557 transfers complete and a fluctuating
   ETA of 2h 42m. The Pod remained Running with zero restarts, and the
   full log contained no transfer errors. A Ceph listing showed 3,071
   objects (896,079,124,310 bytes) and zero `meta.json` files.
   The data Job completed successfully at `2026-11-06T10:52:21Z`: rclone
   transferred 1.970 TiB in 15,615 seconds (about 4h 20m). Its completed
   process means every selected data key was copied with `--size-only` and
   `--immutable`; no `meta.json` files were part of that Job.
   Command: `oc apply -f perf-scale-cluster/cluster-transfer-full/data-job.yaml`.
   The historical run relied on this successful Job before publishing
   metadata. For a new transfer, perform a separate read-only check of the
   selected data paths and sizes before step 5; the final check below ran
   after metadata publication.
4. Apply the metadata dry-run Job. It completed successfully at
   `2026-11-06T11:07:16Z`, planned exactly 1,360 `meta.json` files
   (2.365 MiB), and took 19 seconds without changing Ceph.
   Command: `oc apply -f perf-scale-cluster/cluster-transfer-full/meta-dry-run-job.yaml`.
5. Apply the real metadata Job. It completed successfully at
   `2026-11-06T11:10:56Z`, copying 1,360 `meta.json` files (2.365 MiB) in
   49 seconds. The user's `oc` client reported transient HTTP/2 connection
   loss while waiting and reading logs, but the Job Pod itself succeeded with
   zero restarts. Run the final read-only [validation Job](validation-job.yaml)
   before changing Thanos. It compares the exact 7,917 selected source keys
   with Ceph by relative path and size. `rclone check` does not delete or
   alter either object store. Its `--one-way` flag ignores destination-only
   objects; this check does not establish that the Ceph prefix has no extras.
   The user ran it successfully: at
   `2026-11-06T11:14:33Z`, rclone reported `0 differences found` and
   `7,917 matching files`. The Job used `--size-only`, so this established
   matching selected paths and object sizes; it did not compare content
   hashes. A stronger content check would use `rclone check --download` on
   selected objects or the full copy; it was not run in this transfer. This
   completed the planned path-and-size validation gate.
   Commands: `oc apply -f perf-scale-cluster/cluster-transfer-full/meta-job.yaml`
   and, after it completes,
   `oc apply -f perf-scale-cluster/cluster-transfer-full/validation-job.yaml`.
6. Back up the live Thanos Secret and MCO again immediately before the
   configuration change. Point Thanos to the Ceph bucket and this shared
   prefix, then compare Perses queries with the AWS baseline. Keep the AWS
   configuration backup for rollback.

## Prepare the Ceph Thanos object-store Secrets

The [example object-store configuration](thanos-ceph-object-store.example.yaml)
matches the configuration used for this transfer but contains credential
placeholders. The `prefix` is a top-level Thanos setting; the Kubernetes
namespace and ObjectBucketClaim name do not belong in the S3 object path.
The AWS source Jobs use `us-west-2`; the Ceph RGW object-store configuration
uses `us-east-1`.
The current cluster already has both Secrets. For a fresh setup, run the
following from the repository root after the OBC is `Bound`. The private
files stay under the Git-ignored `work/` directory; these commands do not
print credential values.

```sh
NS=open-cluster-management-observability
WORK_DIR=perf-scale-cluster/work
umask 077
mkdir -p "$WORK_DIR/obc"
oc -n "$NS" extract secret/thanos-ceph --to="$WORK_DIR/obc" --confirm
oc -n "$NS" get configmap openshift-service-ca.crt \
  -o jsonpath='{.data.service-ca\.crt}' > "$WORK_DIR/service-ca.crt"
test -s "$WORK_DIR/service-ca.crt"
```

Render a private copy of the example. Python's JSON string quoting is valid
YAML and keeps the credential values out of the shell command history:

```sh
python3 - "$WORK_DIR" <<'PY'
from pathlib import Path
import json
import sys

work = Path(sys.argv[1])
source = Path("perf-scale-cluster/cluster-transfer-full/thanos-ceph-object-store.example.yaml")
config = source.read_text()
for token, filename in (
    ("<ACCESS_KEY_FROM_OBC_SECRET>", "AWS_ACCESS_KEY_ID"),
    ("<SECRET_KEY_FROM_OBC_SECRET>", "AWS_SECRET_ACCESS_KEY"),
):
    value = (work / "obc" / filename).read_text().strip()
    if not value:
        raise ValueError(f"Empty credential file: {filename}")
    config = config.replace(token, json.dumps(value))
destination = work / "thanos-ceph-object-store.yaml"
destination.write_text(config)
print(f"Created private config: {destination}")
PY

oc -n "$NS" create secret generic thanos-ceph-rgw-ca \
  --from-file=service-ca.crt="$WORK_DIR/service-ca.crt"
oc -n "$NS" create secret generic thanos-object-storage-ceph \
  --from-file=thanos.yaml="$WORK_DIR/thanos-ceph-object-store.yaml"
```

These `create` commands are for Secrets that do not already exist. Verify
their names and data keys with
`oc -n "$NS" describe secret thanos-ceph-rgw-ca thanos-object-storage-ceph`
before updating the MCO. If the OBC generated a different bucket, change the
`bucket` value in the private object-store config and in the transfer Jobs
first.

The user saved fresh private backups under
`perf-scale-cluster/backups/20261106T112222Z-before-thanos-ceph-switch/`.
They created `thanos-ceph-rgw-ca` from the OpenShift service CA and
`thanos-object-storage-ceph` with a `thanos.yaml` key (439 bytes). The
new object-store configuration selects the Ceph OBC bucket and prefix
`thanos/ac-test-man-1-to-20`, using the mounted CA at
`/etc/thanos-ceph-rgw-ca/service-ca.crt`. The existing AWS object-store
Secret remains available for rollback. The user patched the MCO to reference
the new Secret and CA Secret. During rollout, the MCO briefly reported
`Failed=True` because `observability-thanos-rule` was not ready; its
`rule-1` Pod was four seconds old and had one of two containers ready.
A subsequent read-only check found the rule StatefulSet `3/3`, both
`rule-1` containers ready with zero restarts, and MCO `Ready=True` with
"Observability components are deployed and running". The MCO object store
reference was `thanos-object-storage-ceph`, with CA Secret
`thanos-ceph-rgw-ca`. Store shard 0 logs showed `bucket store ready` and a
successful block metadata sync (`cached=1360`, `partial=0`). A query through
Thanos/Perses and the planned performance comparison remain to be checked.

The existing 68-block single-cluster Ceph copy remains in its own prefix.
It can be removed after the 20-cluster copy is validated; no deletion is
part of the transfer Jobs.

The final transferred scope is 6,557 data objects and 1,360 `meta.json`
objects: 7,917 files and 2,166,021,232,551 bytes (about 1.970 TiB). The
OBC remained `Bound`, and the CephCluster remained `Ready`/`HEALTH_OK` during
the transfer and validation.

## Object-store switch and optional cleanup

The 20-cluster copy is at
`s3://thanos-ceph-97e777ff-c845-4595-9eea-71fc4f10ad62/thanos/ac-test-man-1-to-20/`.
The earlier 68-block `ac-test-man-1` experiment is separate at
`thanos/ac-test-man-1/`; the four-object `ac-test-man-2` pilot is separate at
`transfer-pilot/ac-test-man-2/`. The commands below target only the
20-cluster prefix.

The MCO was switched to Ceph and later returned to AWS as described below.
Before any future object-store switch, save the live MCO and both object-store
Secrets in a private directory:

```sh
BACKUP_DIR="perf-scale-cluster/backups/$(date -u +%Y%m%dT%H%M%SZ)-before-object-store-switch"
umask 077
mkdir -p "$BACKUP_DIR"
oc -n open-cluster-management-observability get multiclusterobservability observability \
  -o yaml > "$BACKUP_DIR/observability.yaml"
oc -n open-cluster-management-observability get secret \
  thanos-object-storage thanos-object-storage-ceph thanos-ceph-rgw-ca \
  -o yaml > "$BACKUP_DIR/object-store-secrets.yaml"
```

Verify both files are nonempty, then switch to AWS:

```sh
oc -n open-cluster-management-observability patch multiclusterobservability observability \
  --type=merge -p \
  '{"spec":{"storageConfig":{"metricObjectStorage":{"name":"thanos-object-storage","key":"thanos.yaml","tlsSecretName":null,"tlsSecretMountPath":null}}}}'
```

To switch Thanos to the copied Ceph store again, run:

```sh
oc -n open-cluster-management-observability patch multiclusterobservability observability \
  --type=merge -p \
  '{"spec":{"storageConfig":{"metricObjectStorage":{"name":"thanos-object-storage-ceph","key":"thanos.yaml","tlsSecretName":"thanos-ceph-rgw-ca","tlsSecretMountPath":"/etc/thanos-ceph-rgw-ca"}}}}'
```

After either switch, check the selected Secret and MCO conditions:

```sh
oc -n open-cluster-management-observability get multiclusterobservability observability \
  -o jsonpath='{.spec.storageConfig.metricObjectStorage.name}{"\n"}{range .status.conditions[*]}{.type}={.status}: {.message}{"\n"}{end}'
oc -n open-cluster-management-observability get statefulset observability-thanos-rule
oc -n open-cluster-management-observability get statefulset observability-thanos-store-shard-0
```

Wait for `Ready=True` and all expected StatefulSet replicas before checking
queries. Verify that Thanos does not reference the Ceph prefix before any
deletion. The prefix may contain new Thanos writes after the copy, so
inventory it immediately before deleting. The
`thanos-ceph` AWS CLI profile points to the external Ceph RGW route and
trusts its CA certificate. To preview removal of the *entire* 20-cluster
prefix, run:

```sh
aws --profile thanos-ceph s3 ls \
  s3://thanos-ceph-97e777ff-c845-4595-9eea-71fc4f10ad62/thanos/ac-test-man-1-to-20/ \
  --recursive --summarize | tail -n 2
aws --profile thanos-ceph s3 rm \
  s3://thanos-ceph-97e777ff-c845-4595-9eea-71fc4f10ad62/thanos/ac-test-man-1-to-20/ \
  --recursive --dryrun > perf-scale-cluster/work/ceph-20-cluster-delete-dry-run.log
```

Only when deletion of that entire prefix is intended, remove `--dryrun` and
run the same `aws s3 rm` command. This deletion is irreversible without
recopying from AWS or another backup; it does not delete the OBC or the
separate experiment prefixes.

## Cleanup of completed Jobs

After the 20-cluster copy validated and MCO reported `Ready=True`, the user
requested cleanup of the completed transfer and generation Pods. The ten
rclone Jobs and four generation POC Jobs were deleted, with Kubernetes
background garbage collection removing their owned Pods. A follow-up
`oc get pod` for all 14 exact Pod names returned no objects. The workloads'
manifests used `emptyDir` scratch volumes; sampled live Pods confirmed no
PVC references. A namespace PVC inventory showed only the active
Alertmanager and Thanos component PVCs, which were left in place. No S3
delete command was run, and the OBC, object-store Secrets, CA Secret, and
selection ConfigMap were retained.

Deleted Job names:

```text
thanos-ceph-rclone-20-clusters-data-dry-run
thanos-ceph-rclone-20-clusters-data
thanos-ceph-rclone-20-clusters-meta-dry-run
thanos-ceph-rclone-20-clusters-meta
thanos-ceph-rclone-20-clusters-validate
thanos-ceph-rclone-ac-test-man-1-data
thanos-ceph-rclone-ac-test-man-1-dry-run
thanos-ceph-rclone-ac-test-man-1-meta-dry-run
thanos-ceph-rclone-ac-test-man-1-meta
thanos-ceph-rclone-pilot-ac-test-man-2
thanosbench-generation-poc-21-w1-mem128
thanosbench-generation-poc-21-w1
thanosbench-generation-poc-21-w1-workers2
thanosbench-generation-poc-22-w1-workers8
```

The data verification evidence remains the completed size-only `rclone
check` result: 7,917 matching selected paths and sizes, zero differences.
Thanos Store then indexed 1,360 blocks with zero partial blocks. The check
did not establish byte-for-byte equality. A Perses query result is still
needed to confirm the user-facing query path and read sample block data.

## Return to AWS object storage

At the user's request, the MCO was patched from Ceph back to the original
AWS Secret `thanos-object-storage` using the merge patch above. The Ceph
`tlsSecretName` and `tlsSecretMountPath` fields were cleared. A fresh private
backup of the pre-switch MCO and both object-store Secrets is under
`perf-scale-cluster/backups/20261106T120933Z-before-ceph-to-aws/`.
Read-only checks confirmed the live MCO references the AWS Secret and all
six Thanos Store shards are ready (`1/1`). Store shard 0 logged `bucket store
ready` and synchronized AWS block metadata with `cached=1660` and
`partial=0`.

The first replacement `observability-thanos-rule-1` Pod could not schedule:
all three workers had insufficient unreserved CPU for its 4-CPU request, and
the control-plane nodes were tainted. The 4-CPU request was present before
the AWS switch; the switch triggered a rolling replacement that exposed this
scheduler constraint. The running Rule Pods were using about 3 millicores
each when sampled. Before changing the request, the MCO was backed up to
`perf-scale-cluster/backups/20261106T122422Z-before-rule-cpu-request/`.
The MCO `spec.advanced.rule.resources.requests.cpu` was then set to `500m`,
while its 10 GiB memory request was retained and no CPU limit was added:

```sh
oc patch multiclusterobservability observability --type=merge \
  -p '{"spec":{"advanced":{"rule":{"resources":{"requests":{"cpu":"500m","memory":"10Gi"}}}}}}'
```

The Rule StatefulSet subsequently reached `3/3` ready and `3/3` updated.
The MCO reported `Ready=True`, and its object-store reference remains the AWS
Secret `thanos-object-storage`. No S3 data was removed.
