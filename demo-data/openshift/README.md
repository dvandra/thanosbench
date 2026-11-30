# Run the generator on OpenShift

The Job uses `public.ecr.aws/aws-cli/aws-cli:2.38.1`, the public Amazon ECR
image used for the 201–300 run. The workflow needs no Quay image build or push.

- OpenShift mounts the publisher script from a ConfigMap at
  `/runner/generate_and_publish.sh` and supplies the settings through a separate
  ConfigMap. The Job starts the script with Bash and sets the cluster range.
- Build the Linux `thanosbench` binary from this repository and stage it on
  the PVC. `TB` identifies this executable. `WORK` is a separate directory on
  that PVC for checkpoints, logs, pending uploads, and the local manifest.
- The Job mounts a Secret at `/credentials` for the temporary AWS shared
  credentials file and its expiry. The publisher uses the AWS CLI to
  upload directly from the pod to S3.

## Single-cluster pilot

Use `oc` with the intended cluster context and a dedicated namespace. Have the
namespace owner provision `thanosbench-aws` as a Secret with a `credentials` key
containing an AWS shared credentials file with an `[oia-rs]` profile. The
credentials need STS identity access and S3 list, read, write, and delete access
for the pilot. Use a session that covers the expected Job runtime.

From the repository root, build for the worker architecture and create the pilot
using a fresh S3 prefix and a fresh PVC. The manifest defaults to the RDU2 Ceph
RBD storage class. Select the appropriate storage class before applying it to
another cluster. The Linux build was tested with Go 1.25.1. The Job requests
eight CPUs and 32 GiB of memory and sets a 16 GiB Go memory target within its
64 GiB container limit.

```bash
NS=thanosbench-pilot
TEST_ROOT=thanosbench/your-name-tests
PILOT_PREFIX="$TEST_ROOT/short-6w"

CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath \
  -o /tmp/thanosbench-linux-amd64 ./cmd/thanosbench

oc -n "$NS" create configmap thanosbench-runner \
  --from-file=demo-data/generate_and_publish.sh
PILOT_ENV=$(mktemp)
cat demo-data/openshift/pilot.env > "$PILOT_ENV"
printf 'SHARED_PREFIX=%s\n' "$PILOT_PREFIX" >> "$PILOT_ENV"
oc -n "$NS" create configmap thanosbench-settings --from-env-file="$PILOT_ENV"
rm -f "$PILOT_ENV"
oc -n "$NS" create -f demo-data/openshift/job.yaml
```

The staging helper waits for the `stage` init container, then copies and verifies
the binary on the PVC. The generator starts as soon as the transfer succeeds.

```bash
bash demo-data/openshift/stage.sh "$NS" /tmp/thanosbench-linux-amd64
oc -n "$NS" wait --for=condition=Ready --timeout=2m pod -l job-name=thanosbench-pilot
oc -n "$NS" logs -f job/thanosbench-pilot -c generate
```

The pilot generates 54 blocks for one cluster over six weeks at 160,264 series
per block. Compare the `generated in` timings and the elapsed time through the
final S3 manifest. The short run includes ramp-up and the final upload drain.

## Full 26-week pilot

Use a sibling folder such as `$TEST_ROOT/full-26w-7way` for the full pilot.
Set `WEEKS=26`, `GEN_PARALLEL=7`, and `MAX_INFLIGHT=7` in its configuration.
Each generation worker keeps `WORKERS=8`. The seven-way RDU2 Job requests 56
CPUs and 224 GiB of RAM, with a 256 GiB container memory limit. Give the test
its own Job and settings ConfigMap and its own `WORK` directory on the PVC.

`GEN_PARALLEL` defaults to one. With parallel generation, the runner bounds
active generators and uploads separately. It stages at most `GEN_PARALLEL +
MAX_INFLIGHT` active cluster-weeks, plus any failed uploads retained for retry.
Keep the same S3 folder and work directory when resuming an interrupted test.

Set `GEN_DIRECT=1` to generate from the same profile in one process. This
requires a binary built with `block gen --profile` support. For a benchmark
comparison, use `$TEST_ROOT/full-26w-direct-7way` and a separate `WORK` directory.

## Prepared 100-cluster run

`full-1-100.yaml` declares an 80 GiB PVC and a suspended Job for clusters
`ac-test-man-1` through `ac-test-man-100`. `full-1-100.env` pins the 26-week
window with `BASE_EPOCH_OVERRIDE=1792800000`, 18 direct generators and 18 upload
slots. The Job requests 72 CPUs and 224 GiB of RAM with a 256 GiB memory limit,
matching the 18-slot pilot. The PVC has room for the combined generation and
upload queues and blocks retained for retry. `PER_CLUSTER_PREFIX=1` stores the
master as `<dataset>/ac-test-man-<number>/<block-ULID>/`. The publisher writes
`manifest.json` at the dataset root after the uploads finish. The hub copy
places the block ULIDs directly below the hub's own prefix.

For a new run, set `SHARED_PREFIX` in `full-1-100.env` to an empty dataset
folder before creating the ConfigMap and refreshing credentials. Match the
node selector and storage class in `full-1-100.yaml` to the target cluster.
Build the Linux binary as in the pilot. From the repository root, set
`CONTEXT` to the generator cluster's `oc` context and run:

```bash
NS=thanosbench-pilot
JOB=thanosbench-full-1-100
BINARY=/tmp/thanosbench-linux-amd64

oc --context "$CONTEXT" -n "$NS" create -f demo-data/openshift/full-1-100.yaml
oc --context "$CONTEXT" -n "$NS" create configmap "$JOB-runner" \
  --from-file=demo-data/generate_and_publish.sh
oc --context "$CONTEXT" -n "$NS" create configmap "$JOB-settings" \
  --from-env-file=demo-data/openshift/full-1-100.env
bash demo-data/openshift/refresh-full-1-100-credentials.sh "$CONTEXT" "$NS"
oc --context "$CONTEXT" -n "$NS" patch "job/$JOB" --type=merge \
  -p '{"spec":{"suspend":false}}'
bash demo-data/openshift/stage.sh "$NS" "$BINARY" "$JOB" "$CONTEXT"
```

The generator starts after the init container sees the verified binary at
`/work/runner/thanosbench`. The credential helper tries a prefix-scoped
session by default. `AWS_SESSION_MODE=profile` uses the source profile's
permissions and requires approval for that wider access. The startup check
requires at least eight hours left on the session.

Use the suspended Job and settings files as templates for another range.
Give each range distinct Job, ConfigMap, and Secret names. Set the cluster
range in the Job command and use a dedicated `WORK` directory. Choose either
a dedicated PVC or an existing claim with room for the queues. Set
`SHARED_PREFIX` to an empty dataset folder under the shared test root. Keep
the same `BASE_EPOCH_OVERRIDE` to align the time window across batches. Use
a binary built from this revision, which isolates each block's temporary
TSDB files.

The three completed 160k-series datasets are under
`s3://oia-rs/thanosbench/rzalavad-rdu2-tests-160k/`:
`full-1-100-clusters/`, `full-101-200-clusters/`, and
`full-201-300-clusters/`. Each has 100 cluster folders with 234 blocks per
folder. The 201–300 Job finished generation and upload in 3h 11m with the
18-generator and 18-upload-slot configuration. The 1–100 and 101–200
batches were reorganized in place with their original block IDs.

The publisher pauses new generation when three weeks have failed uploads and
drains the work already in flight. It retries the saved blocks in three bounded
rounds with 30-second and 60-second waits before rounds two and three. It resumes
generation after the backlog clears or exits with checkpoints on the PVC if
failures persist. Preserve the PVC and S3 folder when restarting the Job.

## Audit a batch

Run this read-only audit every 30 minutes while the Job is active. It compares
each completed cluster-week checkpoint with the block metadata, index, and
first chunk object keys in S3. It also reports the retry queue.

```bash
NS=thanosbench-pilot
JOB=thanosbench-full-201-300
# Set CONTEXT to the generator cluster's oc context.
oc --context "$CONTEXT" -n "$NS" exec -i "job/$JOB" -c generate -- \
  python3 - < demo-data/openshift/audit_run.py
```

When the Job completes, the root manifest and the exact published inventory
can be checked from the laptop with the copy helper's `DRY_RUN=1`.
See [selecting clusters for a hub copy](../README.md#copy-selected-clusters-to-a-hub).

## Resume an existing run

For a migration, stop the original runner and wait for its uploads to exit.
Transfer the entire original `WORK` directory into `/work/data` on a fresh PVC
before staging the executable. Set `thanosbench-settings` to the original
cluster list, anchor, duration, series settings, and exact S3 destination.
Keep one writer for that destination. The runner reads completed weeks and
pending block IDs from the transferred state. For a Job retry on the same PVC,
keep the existing settings and recreate only the Job after the previous pod
has terminated.
