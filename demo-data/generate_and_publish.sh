#!/usr/bin/env bash
# Generate right-sizing blocks by cluster-week and publish each to S3
# while the next one generates, so the whole run needs only a few GB of local
# disk and takes about half the wall time of generate-then-upload.
#
#   env CLUSTERS="..." WEEKS=26 NUM_NAMESPACES=100 NUM_WORKLOADS=10 NUM_PODS=3 \
#       NUM_POD_METRICS=20 NUM_CLUSTER_METRICS=154 \
#       BUCKET=oia-rs SHARED_PREFIX=rs-perf-shared/20c-180d-2026-09-28 HUB_PREFIX=jdj64-thanos \
#       bash generate_and_publish.sh            # DRY_RUN=1 prints the plan only
#
# Per cluster-week (9 blocks, ~0.94 GB, ~90 s to generate at the recommended
# cardinality): generate into WORK/tmp/<cluster>-w<week>/, upload every block
# with index/chunks first and meta.json last (so a reader never sees a partial
# block), verify all meta.json objects exist, optionally copy the blocks
# server-side into HUB_PREFIX, write WORK/state/<cluster>.w<week>.done, and
# delete the local copy. GEN_PARALLEL enables multiple generators, with a
# separate MAX_INFLIGHT upload limit. manifest.json is written to SHARED_PREFIX last, as the
# completion marker the validators read.
#
# Resumable: re-running skips finished cluster-weeks. BASE_EPOCH is pinned in
# WORK/state/base_epoch on the first run and must not change afterwards (blocks
# of a cluster-week anchored differently would overlap and halt the compactor).
# A cluster-week whose blocks were generated (WORK/state/*.ulids) but not
# confirmed is checked in S3: complete -> marked done; partial -> its uploaded
# blocks are removed and it is regenerated.
set -euo pipefail

# ---- inputs ------------------------------------------------------------------
PROFILE="${PROFILE:-custom-continous-1-week-full}"   # 168h span
BLOCKS_PER_WEEK="${BLOCKS_PER_WEEK:-9}"              # len(duration list) of the -full profile
WEEKS="${WEEKS:-26}"                                 # 26*7 = 182 days
CLUSTERS="${CLUSTERS-ac-test-man-1 ac-test-man-2 ac-test-man-3}"   # unset -> defaults; empty -> abort below
NUM_NAMESPACES="${NUM_NAMESPACES:-100}"
NUM_WORKLOADS="${NUM_WORKLOADS:-10}"
NUM_PODS="${NUM_PODS:-3}"
NUM_EXTRA_METRICS="${NUM_EXTRA_METRICS:-0}"
NUM_POD_METRICS="${NUM_POD_METRICS:-20}"
NUM_CLUSTER_METRICS="${NUM_CLUSTER_METRICS:-154}"
NUM_NODES="${NUM_NODES:-0}"
NUM_NODE_METRICS="${NUM_NODE_METRICS:-0}"
WORKERS="${WORKERS:-8}"
GEN_PARALLEL="${GEN_PARALLEL:-1}"                    # concurrent cluster-week generators
GEN_DIRECT="${GEN_DIRECT:-0}"                        # plan and generate in one process
MAX_INFLIGHT="${MAX_INFLIGHT:-3}"                    # concurrent cluster-week uploads
UPLOAD_BLOCK_PARALLEL="${UPLOAD_BLOCK_PARALLEL:-3}"  # blocks of one cluster-week uploaded at once; a single
                                                     # stream to S3 tops out near 3.6 MB/s regardless of its
                                                     # own concurrency, so throughput comes from more streams
UPLOAD_RETRY_ROUNDS="${UPLOAD_RETRY_ROUNDS:-3}"      # extra end-of-run attempts for failed cluster-week uploads
UPLOAD_RETRY_DELAY_SECONDS="${UPLOAD_RETRY_DELAY_SECONDS:-30}" # backoff before retry rounds 2+ (30s, 60s, ...)
MAX_FAILED_UPLOADS="${MAX_FAILED_UPLOADS:-0}"        # pause generation and retry at this many failed weeks; 0 disables
AWS_SESSION_EXPIRY_FILE="${AWS_SESSION_EXPIRY_FILE:-}" # optional mounted Unix expiration timestamp
AWS_MIN_SESSION_SECONDS="${AWS_MIN_SESSION_SECONDS:-0}"
WORK="${WORK:-./gen-work}"
TB="${TB:-$(cd "$(dirname "$0")/.." && pwd)/thanosbench}"
DRY_RUN="${DRY_RUN:-0}"
SKIP_UPLOAD="${SKIP_UPLOAD:-0}"                      # 1 = generate locally only; never touch S3

# generate_cw changes into the per-week directory before invoking thanosbench.
# Keep WORK absolute so --output.dir and every state/log path still refer to the
# same run directory from inside that subshell.
case "$WORK" in
  /*) ;;
  *) WORK="$(pwd)/${WORK#./}" ;;
esac

BUCKET="${BUCKET:-}"
SHARED_PREFIX="${SHARED_PREFIX:-}"                   # e.g. rs-perf-shared/20c-180d-2026-09-28
HUB_PREFIX="${HUB_PREFIX:-}"                         # optional: the hub's own Thanos prefix (server-side copy)
PER_CLUSTER_PREFIX="${PER_CLUSTER_PREFIX:-0}"         # 1 = store blocks under SHARED_PREFIX/<cluster>/
AWS_PROFILE_NAME="${AWS_PROFILE_NAME:-oia-rs}"       # empty -> ambient AWS credentials
LOCAL_ROOT="${LOCAL_ROOT:-$WORK/out}"                # where SKIP_UPLOAD=1 keeps finished blocks
case "$LOCAL_ROOT" in
  /*) ;;
  *) LOCAL_ROOT="$(pwd)/${LOCAL_ROOT#./}" ;;
esac

BYTES_PER_SAMPLE="${BYTES_PER_SAMPLE:-9.9}"
FILLER_BYTES_PER_SAMPLE="${FILLER_BYTES_PER_SAMPLE:-4.6}"
GEN_SECONDS_PER_CLUSTER_WEEK="${GEN_SECONDS_PER_CLUSTER_WEEK:-90}"   # measured on a 10-core Mac
DS_5M_RATIO="${DS_5M_RATIO:-3.8}"; DS_1H_RATIO="${DS_1H_RATIO:-1.1}"

# ---- validation --------------------------------------------------------------
for v in WEEKS NUM_NAMESPACES NUM_WORKLOADS NUM_PODS NUM_EXTRA_METRICS NUM_POD_METRICS NUM_CLUSTER_METRICS NUM_NODES NUM_NODE_METRICS GEN_PARALLEL MAX_INFLIGHT UPLOAD_BLOCK_PARALLEL WORKERS UPLOAD_RETRY_ROUNDS UPLOAD_RETRY_DELAY_SECONDS MAX_FAILED_UPLOADS AWS_MIN_SESSION_SECONDS; do
  [[ "${!v}" =~ ^(0|[1-9][0-9]{0,8})$ ]] || { echo "ABORT: ${v}='${!v}' must be a non-negative integer." >&2; exit 1; }
done
[[ "$WEEKS" -ge 1 && "$GEN_PARALLEL" -ge 1 && "$MAX_INFLIGHT" -ge 1 ]] || { echo "ABORT: WEEKS, GEN_PARALLEL and MAX_INFLIGHT must be >= 1." >&2; exit 1; }
[[ "$UPLOAD_BLOCK_PARALLEL" -ge 1 ]] || { echo "ABORT: UPLOAD_BLOCK_PARALLEL must be >= 1." >&2; exit 1; }
[[ "$GEN_DIRECT" == 0 || "$GEN_DIRECT" == 1 ]] || { echo "ABORT: GEN_DIRECT must be 0 or 1." >&2; exit 1; }
[[ "$PER_CLUSTER_PREFIX" == 0 || "$PER_CLUSTER_PREFIX" == 1 ]] || { echo "ABORT: PER_CLUSTER_PREFIX must be 0 or 1." >&2; exit 1; }
if [[ "$SKIP_UPLOAD" != "1" ]]; then
  for p in BUCKET SHARED_PREFIX; do
    [[ -n "${!p}" ]] || { echo "ABORT: $p is required (or set SKIP_UPLOAD=1 for local-only)." >&2; exit 1; }
  done
  for p in SHARED_PREFIX HUB_PREFIX; do
    v="${!p}"; [[ -z "$v" ]] && continue
    [[ "$v" =~ ^[A-Za-z0-9._-]+(/[A-Za-z0-9._-]+)*$ ]] || { echo "ABORT: $p='$v' must be a plain prefix like a/b (no leading or trailing slash, no spaces)." >&2; exit 1; }
  done
  [[ -z "$HUB_PREFIX" || "$HUB_PREFIX" != "$SHARED_PREFIX" ]] || { echo "ABORT: HUB_PREFIX must differ from SHARED_PREFIX." >&2; exit 1; }
else
  BUCKET="${BUCKET:-local}"
  SHARED_PREFIX="${SHARED_PREFIX:-local-only}"
  HUB_PREFIX=""
  MAX_FAILED_UPLOADS=0
fi
[[ -n "${CLUSTERS// /}" ]] || { echo "ABORT: CLUSTERS is empty." >&2; exit 1; }
# shellcheck disable=SC2086  # split the space-separated cluster list on purpose
[[ "$(printf '%s\n' $CLUSTERS | sort | uniq -d | wc -l | tr -d ' ')" -eq 0 ]] || { echo "ABORT: CLUSTERS has duplicate names." >&2; exit 1; }
[[ -x "$TB" ]] || { echo "ABORT: thanosbench binary not found at $TB (build it; on recent macOS: GOTOOLCHAIN=go1.22.12 go build -ldflags=-linkmode=external -o thanosbench ./cmd/thanosbench)." >&2; exit 1; }

# a full run makes ~30k aws calls: let the CLI retry transient S3 errors harder than its default 3 attempts
export AWS_RETRY_MODE="${AWS_RETRY_MODE:-adaptive}" AWS_MAX_ATTEMPTS="${AWS_MAX_ATTEMPTS:-10}"
AWS=(aws); [[ -n "$AWS_PROFILE_NAME" ]] && AWS+=(--profile "$AWS_PROFILE_NAME")
aws_() { "${AWS[@]}" "$@"; }
s3cp() { aws_ s3 cp --only-show-errors "$@"; }   # --only-show-errors exists for `aws s3` only
iso() { date -u -r "$1" +%Y-%m-%dT%H:%M:%SZ 2>/dev/null || date -u -d "@$1" +%Y-%m-%dT%H:%M:%SZ; }
log() { echo "$(date -u +%H:%M:%S) $*"; }

# ---- plan --------------------------------------------------------------------
# shellcheck disable=SC2086  # split the space-separated cluster list on purpose
NCL=$(printf '%s\n' $CLUSTERS | grep -c .)
RS_SPB=$(python3 -c "N=$NUM_NAMESPACES;W=$NUM_WORKLOADS;P=$NUM_PODS;print(3*(8*(1+N+N*W+N*W*P)+2*N+N*W*P))")
FILLER_SPB=$(python3 -c "N=$NUM_NAMESPACES;W=$NUM_WORKLOADS;P=$NUM_PODS;print($NUM_EXTRA_METRICS*N+$NUM_POD_METRICS*N*W*P+$NUM_NODE_METRICS*$NUM_NODES+$NUM_CLUSTER_METRICS)")
SPB=$(python3 -c "print($RS_SPB+$FILLER_SPB)")
TOTAL_CW=$(( NCL * WEEKS ))
BLOCKS=$(( TOTAL_CW * BLOCKS_PER_WEEK ))
CW_BYTES=$(python3 -c "print(int(($RS_SPB*96*$BYTES_PER_SAMPLE+$FILLER_SPB*288*$FILLER_BYTES_PER_SAMPLE)*7))")
PROJ_GB=$(python3 -c "print('%.1f'%($CW_BYTES*$TOTAL_CW/1e9))")
HUB_GB=$(python3 -c "print('%.1f'%($CW_BYTES*$TOTAL_CW*(1+$DS_5M_RATIO+$DS_1H_RATIO)/1e9))")
LOCAL_GB=$(python3 -c "print('%.1f'%($CW_BYTES*min($TOTAL_CW,$MAX_INFLIGHT+$GEN_PARALLEL)/1e9))")
GEN_BATCHES=$(( (TOTAL_CW + GEN_PARALLEL - 1) / GEN_PARALLEL ))
GEN_H=$(python3 -c "print('%.2f'%($GEN_BATCHES*$GEN_SECONDS_PER_CLUSTER_WEEK/3600))")

NODE_PARAMS=""
if [[ "$NUM_NODES" != "0" || "$NUM_NODE_METRICS" != "0" ]]; then
  NODE_PARAMS=" nodes=$NUM_NODES node_metrics=$NUM_NODE_METRICS"
fi
PARAMS="profile=$PROFILE blocks_per_week=$BLOCKS_PER_WEEK clusters=[$CLUSTERS] N=$NUM_NAMESPACES W=$NUM_WORKLOADS P=$NUM_PODS extra=$NUM_EXTRA_METRICS pod=$NUM_POD_METRICS cluster=$NUM_CLUSTER_METRICS${NODE_PARAMS} rs_interval=${RS_SCRAPE_INTERVAL:-15m} bucket=$BUCKET shared=$SHARED_PREFIX hub=$HUB_PREFIX per_cluster=$PER_CLUSTER_PREFIX skip_upload=$SKIP_UPLOAD"
if [[ -f "$WORK/state/params" ]]; then
  saved_params="$(cat "$WORK/state/params")"
  if [[ "$saved_params" != "$PARAMS" && ( "$SKIP_UPLOAD" != "0" || "$saved_params" != "${PARAMS% skip_upload=0}" ) ]]; then
    echo "ABORT: $WORK was started with different parameters:" >&2
    echo "  was: $saved_params" >&2
    echo "  now: $PARAMS" >&2
    echo "  Only WEEKS may change between runs; use a new WORK dir (and SHARED_PREFIX) for a different dataset." >&2
    exit 1
  fi
fi
if [[ -f "$WORK/state/base_epoch" ]]; then
  BASE_EPOCH="$(cat "$WORK/state/base_epoch")"
  [[ -z "${BASE_EPOCH_OVERRIDE:-}" || "$BASE_EPOCH_OVERRIDE" == "$BASE_EPOCH" ]] || { echo "ABORT: $WORK is pinned to BASE_EPOCH=$BASE_EPOCH; use a new WORK dir for a different anchor." >&2; exit 1; }
else
  BASE_EPOCH="${BASE_EPOCH_OVERRIDE:-$(( ( $(date -u +%s) / 86400 ) * 86400 ))}"
fi

echo "== plan =="
echo "  profile:      $PROFILE ($BLOCKS_PER_WEEK blocks/week)"
echo "  clusters:     $NCL; weeks: $WEEKS (~$(( WEEKS*7 )) days); cluster-weeks: $TOTAL_CW; blocks: $BLOCKS"
echo "  cardinality:  N=$NUM_NAMESPACES W=$NUM_WORKLOADS P=$NUM_PODS nodes=$NUM_NODES -> $RS_SPB right-sizing + $FILLER_SPB filler = $SPB series/block"
echo "  window:       $(iso $(( BASE_EPOCH - WEEKS*7*86400 ))) .. $(iso "$BASE_EPOCH") (pinned)"
if [[ "$SKIP_UPLOAD" == "1" ]]; then
  echo "  destination:  LOCAL only -> $LOCAL_ROOT/<cluster>/ (SKIP_UPLOAD=1; no S3)"
  echo "  projected:    ~$PROJ_GB GB local; peak working set ~$LOCAL_GB GB (MAX_INFLIGHT=$MAX_INFLIGHT)"
  echo "  time:         ~$GEN_H h of generation at ${GEN_SECONDS_PER_CLUSTER_WEEK}s per cluster-week with $GEN_PARALLEL generator(s)"
else
  if [[ "$PER_CLUSTER_PREFIX" == "1" ]]; then
    echo "  destination:  s3://$BUCKET/$SHARED_PREFIX/<cluster>/${HUB_PREFIX:+  + server-side copy -> s3://$BUCKET/$HUB_PREFIX/}"
  else
    echo "  destination:  s3://$BUCKET/$SHARED_PREFIX/${HUB_PREFIX:+  + server-side copy -> s3://$BUCKET/$HUB_PREFIX/}"
  fi
  echo "  projected:    ~$PROJ_GB GB to upload; ~$HUB_GB GB on the hub after downsampling; peak local disk ~$LOCAL_GB GB (MAX_INFLIGHT=$MAX_INFLIGHT)"
  echo "  time:         ~$GEN_H h of generation at ${GEN_SECONDS_PER_CLUSTER_WEEK}s per cluster-week with $GEN_PARALLEL generator(s); uploads overlap with generation"
  echo "  uploads:      $MAX_INFLIGHT cluster-week(s) in flight x $UPLOAD_BLOCK_PARALLEL parallel block(s) = up to $(( MAX_INFLIGHT * UPLOAD_BLOCK_PARALLEL )) concurrent S3 streams"
  echo "  retries:      $UPLOAD_RETRY_ROUNDS upload retry round(s); retry backoff starts at ${UPLOAD_RETRY_DELAY_SECONDS}s"
  if (( MAX_FAILED_UPLOADS > 0 )); then
    echo "  pause:        retry before generating more after $MAX_FAILED_UPLOADS failed cluster-week(s)"
  fi
fi
python3 -c "import sys; sys.exit(0 if $SPB > 5000000 else 1)" && { echo "ABORT: $SPB series/block > maxSeriesPerBlock=5,000,000." >&2; exit 1; }
[[ "$DRY_RUN" == "1" ]] && { echo "== DRY_RUN: nothing generated or uploaded. =="; exit 0; }
mkdir -p "$WORK/state" "$WORK/tmp" "$WORK/log"
[[ "$SKIP_UPLOAD" == "1" ]] && mkdir -p "$LOCAL_ROOT"

# ---- S3 access ---------------------------------------------------------------
if [[ "$SKIP_UPLOAD" != "1" ]]; then
  if [[ -n "$AWS_SESSION_EXPIRY_FILE" || "$AWS_MIN_SESSION_SECONDS" -gt 0 ]]; then
    [[ -r "$AWS_SESSION_EXPIRY_FILE" ]] || { echo "ABORT: AWS session expiration file is missing: $AWS_SESSION_EXPIRY_FILE" >&2; exit 1; }
    expiry="$(cat "$AWS_SESSION_EXPIRY_FILE")"
    [[ "$expiry" =~ ^[1-9][0-9]{9}$ ]] || { echo "ABORT: AWS session expiration must be a Unix timestamp." >&2; exit 1; }
    remaining=$(( expiry - $(date +%s) ))
    (( remaining > 0 && remaining >= AWS_MIN_SESSION_SECONDS )) || {
      echo "ABORT: AWS session has ${remaining}s left, requires at least ${AWS_MIN_SESSION_SECONDS}s. Refresh the credentials before starting." >&2
      exit 1
    }
    log "AWS session valid until $(iso "$expiry") (${remaining}s remaining)"
  fi
  aws_ sts get-caller-identity >/dev/null || { echo "ABORT: AWS credentials not usable (profile '$AWS_PROFILE_NAME')." >&2; exit 1; }
  first_key="$(aws_ s3api list-objects-v2 --bucket "$BUCKET" --prefix "$SHARED_PREFIX/" --no-paginate --max-keys 1 --query 'Contents[0].Key' --output text)" \
    || { echo "ABORT: cannot list s3://$BUCKET/$SHARED_PREFIX/ (permissions?)." >&2; exit 1; }
fi
if [[ ! -f "$WORK/state/base_epoch" || ( ! -f "$WORK/state/params" && ! -f "$WORK/manifest.json" ) ]]; then
  if [[ "$SKIP_UPLOAD" != "1" ]]; then
    # a fresh run must not land on top of an existing dataset
    [[ "$first_key" == "None" ]] || { echo "ABORT: s3://$BUCKET/$SHARED_PREFIX/ is not empty ($first_key) and $WORK has no state for it. Use a new SHARED_PREFIX or the WORK dir of the run that created it." >&2; exit 1; }
  fi
  echo "$BASE_EPOCH" > "$WORK/state/base_epoch"
  echo "$PARAMS" > "$WORK/state/params"
fi

# manifest (same schema as generate_180day.sh, plus the S3 locations); uploaded last
manifest_per_cluster="$PER_CLUSTER_PREFIX"
[[ "$SKIP_UPLOAD" == "1" ]] && manifest_per_cluster=1
python3 - "$WORK/manifest.json" <<PY
import json,sys
json.dump({
  "base_epoch": $BASE_EPOCH, "weeks": $WEEKS, "blocks_per_week": $BLOCKS_PER_WEEK,
  "clusters": "$CLUSTERS".split(),
  "num_namespaces": $NUM_NAMESPACES, "num_workloads": $NUM_WORKLOADS, "num_pods": $NUM_PODS,
  "num_extra_metrics": $NUM_EXTRA_METRICS, "num_pod_metrics": $NUM_POD_METRICS, "num_node_metrics": $NUM_NODE_METRICS, "num_nodes": $NUM_NODES, "num_cluster_metrics": $NUM_CLUSTER_METRICS,
  "rs_scrape_interval": "${RS_SCRAPE_INTERVAL:-15m}",
  "series_per_block": $SPB, "rs_series_per_block": $RS_SPB, "filler_series_per_block": $FILLER_SPB,
  "blocks_per_cluster": $(( WEEKS * BLOCKS_PER_WEEK )), "expected_blocks": $BLOCKS,
  "profile": "$PROFILE",
  "min_data_epoch": $BASE_EPOCH - $WEEKS*7*86400, "max_data_epoch": $BASE_EPOCH,
  "s3_bucket": "$BUCKET", "s3_prefix": "$SHARED_PREFIX", "hub_prefix": "$HUB_PREFIX",
  "per_cluster_prefix": $manifest_per_cluster,
  "expected_server_substr": "${EXPECTED_SERVER_SUBSTR:-}",
}, open(sys.argv[1],"w"), indent=2)
PY

# ---- helpers -----------------------------------------------------------------
ulids_in() { find "$1" -mindepth 1 -maxdepth 1 -type d -name '[0-9A-Z]*' -exec basename {} \; | sort; }
complete_blocks_in() { local n=0; for u in $(ulids_in "$1"); do [[ -f "$1/$u/meta.json" && -f "$1/$u/index" && -d "$1/$u/chunks" ]] && n=$((n+1)); done; echo "$n"; }
s3_has_meta() { aws_ s3api head-object --bucket "$BUCKET" --key "$1/$2/meta.json" >/dev/null 2>&1; }
s3_rm_block() { aws_ s3 rm --only-show-errors --recursive "s3://$BUCKET/$1/$2/" || { echo "ABORT: could not remove s3://$BUCKET/$1/$2/ (a leftover block would duplicate the regenerated one)." >&2; exit 1; }; }
# shared_prefix_for returns the S3 prefix for a cluster's blocks. When
# PER_CLUSTER_PREFIX=1 the layout is SHARED_PREFIX/<cluster>/<ULID>/ instead of
# the flat SHARED_PREFIX/<ULID>/.
shared_prefix_for() { # $1=cluster
  if [[ "$PER_CLUSTER_PREFIX" == "1" ]]; then echo "$SHARED_PREFIX/$1"; else echo "$SHARED_PREFIX"; fi
}

generate_cw() { # $1=cluster $2=week $3=dir
  local cluster="$1" w="$2" dir="$3" maxt gauges ulids
  local plan_args=()
  maxt="$(iso $(( BASE_EPOCH - w*7*86400 )))"
  gauges="$(awk -v s="${RANDOM}${w}" 'BEGIN{srand(s);printf "%.3f %.3f",2.1+rand()*2.5,10.6+rand()*9.2}')"
  rm -rf "$dir" && mkdir -p "$dir" || return 1
  (
    cd "$dir" || exit 1
    export NUM_NAMESPACES NUM_WORKLOADS NUM_PODS NUM_EXTRA_METRICS NUM_POD_METRICS NUM_CLUSTER_METRICS NUM_NODES NUM_NODE_METRICS
    export MIN_GAUGE="${gauges% *}" MAX_GAUGE="${gauges#* }"
    plan_args=(-p "$PROFILE" --labels "cluster=\"$cluster\"" --labels 'aggregation="1d"' --max-time "$maxt")
    if [[ "$GEN_DIRECT" == 1 ]]; then
      "$TB" block gen "${plan_args[@]}" --output.dir "$dir" --workers "$WORKERS"
    else
      "$TB" block plan "${plan_args[@]}" | "$TB" block gen --output.dir "$dir" --workers "$WORKERS"
    fi
  ) > "$WORK/log/$cluster-w$w.gen.log" 2>&1 || return 1
  rm -rf "$dir/chunks_head" || return 1
  [[ "$(complete_blocks_in "$dir")" -eq "$BLOCKS_PER_WEEK" ]] || { echo "ABORT: $cluster week $w produced $(complete_blocks_in "$dir") complete blocks, expected $BLOCKS_PER_WEEK (see $WORK/log/$cluster-w$w.gen.log)." >&2; return 1; }
  ulids="$WORK/state/$cluster.w$w.ulids"
  ulids_in "$dir" > "$ulids.tmp" && mv "$ulids.tmp" "$ulids"
}

# NOTE: bash ignores `set -e` inside the left side of `||`/`&&`, inside `if` and
# inside functions called from there, so every step below checks its own status.
upload_block() { # $1=dir $2=ulid $3=prefix : data first, meta.json last
  s3cp --recursive "$1/$2/" "s3://$BUCKET/$3/$2/" --exclude meta.json || { echo "upload of $2 data failed"; return 1; }
  s3cp "$1/$2/meta.json" "s3://$BUCKET/$3/$2/meta.json" || { echo "upload of $2 meta.json failed"; return 1; }
  s3_has_meta "$3" "$2" || { echo "upload of $2 not visible in S3"; return 1; }
}
# Blocks of a cluster-week are independent, so they upload in parallel: one stream
# to S3 tops out near 3.6 MB/s however much concurrency it is given internally, so
# throughput comes from running more streams, not from tuning one. Largest first,
# so a batch is not held open by a 280 MB block queued behind small ones. The
# data-then-meta.json order that stops a reader seeing a partial block is inside
# upload_block, per block, so uploading different blocks at once does not affect it.
ulids_largest_first() { # $1=dir $2=ulids file
  local b
  while read -r b; do echo "$(du -sk "$1/$b" 2>/dev/null | cut -f1) $b"; done < "$2" | sort -rn | awk '{print $NF}'
}
upload_cw_blocks() { # $1=dir $2=ulids file $3=prefix : returns 1 if any block failed
  local u pid rc=0 pids=()
  for u in $(ulids_largest_first "$1" "$2"); do
    upload_block "$1" "$u" "$3" &
    pids+=($!)
    if [[ "${#pids[@]}" -ge "$UPLOAD_BLOCK_PARALLEL" ]]; then
      for pid in "${pids[@]}"; do wait "$pid" || rc=1; done
      pids=()
      # the serial loop this replaced stopped at the first bad block; keep that,
      # or a cluster-week doomed by expired credentials uploads its whole 1 GB
      [[ "$rc" -eq 0 ]] || break
    fi
  done
  # bash 3.2 treats "${empty[@]}" as an unbound variable under set -u
  if [[ "${#pids[@]}" -gt 0 ]]; then
    for pid in "${pids[@]}"; do wait "$pid" || rc=1; done
  fi
  return "$rc"
}
copy_block() { # $1=ulid $2=source_prefix : source -> hub, server-side, meta.json last
  s3cp --recursive "s3://$BUCKET/$2/$1/" "s3://$BUCKET/$HUB_PREFIX/$1/" --exclude meta.json || { echo "copy of $1 data failed"; return 1; }
  s3cp "s3://$BUCKET/$2/$1/meta.json" "s3://$BUCKET/$HUB_PREFIX/$1/meta.json" || { echo "copy of $1 meta.json failed"; return 1; }
  s3_has_meta "$HUB_PREFIX" "$1" || { echo "copy of $1 not visible in S3"; return 1; }
}
copy_cw_to_hub() { # $1=cluster $2=ulids file : copy the blocks not yet in HUB_PREFIX (same ULIDs, idempotent)
  local u pfx
  pfx="$(shared_prefix_for "$1")"
  while read -r u; do
    s3_has_meta "$HUB_PREFIX" "$u" || copy_block "$u" "$pfx" || return 1
  done < "$2"
}
publish_body() { # $1=cluster $2=week $3=dir
  local pfx u keep
  if [[ "$SKIP_UPLOAD" == "1" ]]; then
    # Keep blocks under LOCAL_ROOT/<cluster>/<ULID>/ and do not touch S3.
    keep="$LOCAL_ROOT/$1"
    mkdir -p "$keep"
    while read -r u; do
      [[ -d "$3/$u" ]] || { echo "local keep: missing block dir $3/$u"; return 1; }
      rm -rf "$keep/$u"
      mv "$3/$u" "$keep/$u" || { echo "local keep: failed to move $u"; return 1; }
    done < "$WORK/state/$1.w$2.ulids"
    mv "$WORK/state/$1.w$2.ulids" "$WORK/state/$1.w$2.done" || return 1
    rm -rf "$3"
    echo "done"
    return 0
  fi
  pfx="$(shared_prefix_for "$1")"
  # 1. the whole cluster-week into the shared prefix first ...
  upload_cw_blocks "$3" "$WORK/state/$1.w$2.ulids" "$pfx" || return 1
  # 2. ... then into the hub prefix. Nothing reaches the hub (and its compactor)
  #    before the shared copy is complete, so a resume never has to regenerate a
  #    cluster-week the hub has already seen (see the resume step).
  if [[ -n "$HUB_PREFIX" ]]; then copy_cw_to_hub "$1" "$WORK/state/$1.w$2.ulids" || return 1; fi
  mv "$WORK/state/$1.w$2.ulids" "$WORK/state/$1.w$2.done" || return 1
  rm -rf "$3"
  echo "done"
}
publish_cw() { # $1=cluster $2=week $3=dir $4=attempt label; runs in the background
  local upload_log="$WORK/log/$1-w$2.upload.log" attempt="${4:-initial}" action="upload"
  [[ "$SKIP_UPLOAD" == "1" ]] && action="local-keep"
  if { echo "== $attempt $action attempt at $(date -u +%Y-%m-%dT%H:%M:%SZ) =="; publish_body "$1" "$2" "$3"; } >> "$upload_log" 2>&1; then :; else
    touch "$WORK/state/$1.w$2.failed"; echo "FAILED (see $upload_log)" >> "$upload_log"
    log "$action of $1 week $2 FAILED ($(tail -1 "$upload_log" | cut -c1-120)); saved for retry" >&2
  fi
}

# cluster-weeks still uploading: tmp dirs whose upload has not failed (a failed one
# keeps its dir for the resume step but must not occupy a slot, or MAX_INFLIGHT
# failures would stall the run)
inflight() {
  local n=0 d b
  for d in "$WORK"/tmp/*/; do
    [[ -d "$d" ]] || continue; b="$(basename "$d")"
    [[ -f "$WORK/state/${b%-w*}.w${b##*-w}.failed" ]] || n=$((n+1))
  done
  echo "$n"
}
count_state() { find "$WORK/state" -maxdepth 1 -name "*.$1" | wc -l | tr -d ' '; }   # $1 = done | failed | ulids
wait_for_slot() { while [[ "$(inflight)" -ge "$MAX_INFLIGHT" ]]; do sleep 5; done; }

generate_and_queue() { # $1=ordinal $2=cluster $3=week
  local t0=$SECONDS
  if ! generate_cw "$2" "$3" "$WORK/tmp/$2-w$3"; then
    echo "== generation of $2 week $3 failed (see $WORK/log/$2-w$3.gen.log) ==" >&2
    return 1
  fi
  log "[$1/$TOTAL_CW] $2 week $3 generated in $(( SECONDS-t0 ))s; queued for upload"
}

parallel_generate_and_publish() {
  local cluster w task ordinal=0 total=0 next=0 ready_head=0 ready_end=0
  local generating=0 uploading=0 failed=0 failed_uploads=0 paused=0
  local clusters=() weeks=() ordinals=() ready=() generation_pid=() upload_pid=()
  for cluster in $CLUSTERS; do
    for (( w = 0; w < WEEKS; w++ )); do
      ordinal=$((ordinal+1))
      [[ -f "$WORK/state/$cluster.w$w.done" || -f "$WORK/state/$cluster.w$w.ulids" ]] && continue
      clusters[total]=$cluster; weeks[total]=$w; ordinals[total]=$ordinal
      total=$((total+1))
    done
  done

  if (( MAX_FAILED_UPLOADS > 0 )); then
    failed_uploads=$(count_state failed)
    if (( failed_uploads >= MAX_FAILED_UPLOADS )); then return 2; fi
  fi

  # Reap Bash child jobs without wait -n (unavailable on macOS Bash 3.2).
  # Limit generated-but-unpublished data as well as the two worker pools.
  while (( (next < total && !failed && !paused) || generating || uploading || ready_head < ready_end )); do
    for task in "${!upload_pid[@]}"; do
      kill -0 "${upload_pid[task]}" 2>/dev/null && continue
      wait "${upload_pid[task]}" || failed=1
      if (( MAX_FAILED_UPLOADS > 0 )) && [[ -f "$WORK/state/${clusters[task]}.w${weeks[task]}.failed" ]]; then
        failed_uploads=$((failed_uploads+1))
        if (( failed_uploads >= MAX_FAILED_UPLOADS )); then paused=1; fi
      fi
      unset 'upload_pid[task]'
      uploading=$((uploading-1))
    done
    for task in "${!generation_pid[@]}"; do
      kill -0 "${generation_pid[task]}" 2>/dev/null && continue
      if wait "${generation_pid[task]}"; then
        ready[ready_end]=$task
        ready_end=$((ready_end+1))
      else
        failed=1
      fi
      unset 'generation_pid[task]'
      generating=$((generating-1))
    done
    while (( uploading < MAX_INFLIGHT && ready_head < ready_end )); do
      task=${ready[ready_head]}; cluster=${clusters[task]}; w=${weeks[task]}
      publish_cw "$cluster" "$w" "$WORK/tmp/$cluster-w$w" &
      upload_pid[task]=$!
      ready_head=$((ready_head+1)); uploading=$((uploading+1))
    done
    while (( !failed && !paused && next < total && generating < GEN_PARALLEL &&
             generating + uploading + ready_end - ready_head < GEN_PARALLEL + MAX_INFLIGHT )); do
      generate_and_queue "${ordinals[next]}" "${clusters[next]}" "${weeks[next]}" &
      generation_pid[next]=$!
      next=$((next+1)); generating=$((generating+1))
    done
    if (( generating || uploading )); then sleep 1; fi
  done
  if (( failed )); then
    echo "== worker failed; re-run the same command to resume ==" >&2
    return 1
  fi
  if (( paused )); then return 2; fi
}

# bash 3.2 has no BASHPID, so a background subshell cannot name itself to
# `pkill -P` -- under `set -u` such a trap dies on the unbound variable and the
# aws processes outlive the run, still writing to S3 while the next run resumes.
# Walk the tree from the top-level shell instead, where $$ is correct, deepest
# first so each aws is signalled before the shell that is waiting on it.
kill_descendants() { # $1=pid
  local child children=""
  if command -v pgrep >/dev/null; then
    children="$(pgrep -P "$1" 2>/dev/null || true)"
  elif [[ -r "/proc/$1/task/$1/children" ]]; then
    # Minimal Linux containers may lack pgrep. procfs can omit the final newline.
    IFS= read -r children < "/proc/$1/task/$1/children" || true
  fi
  for child in $children; do
    kill_descendants "$child"
    kill -TERM "$child" 2>/dev/null || true
  done
}

# Retry failed uploads in bounded batches after generation finishes. The local
# blocks and their ULIDs are preserved by publish_cw, so retries never regenerate
# data and are idempotent. A visibility failure may mean every meta.json actually
# arrived; settle that case without uploading again. Later rounds use exponential
# backoff to give transient S3/network/clock-sync problems time to recover.
retry_failed_uploads() {
  local round delay f b cluster w dir present u batch pfx
  [[ "$UPLOAD_RETRY_ROUNDS" -gt 0 ]] || return 0
  for (( round = 1; round <= UPLOAD_RETRY_ROUNDS; round++ )); do
    [[ "$(count_state failed)" -gt 0 ]] || return 0
    if [[ "$round" -gt 1 && "$UPLOAD_RETRY_DELAY_SECONDS" -gt 0 ]]; then
      delay=$(( UPLOAD_RETRY_DELAY_SECONDS * (1 << (round - 2)) ))
      log "upload retry round $round/$UPLOAD_RETRY_ROUNDS: waiting ${delay}s"
      sleep "$delay"
    fi
    log "upload retry round $round/$UPLOAD_RETRY_ROUNDS: retrying $(count_state failed) failed cluster-week(s)"
    batch=0
    for f in "$WORK"/state/*.failed; do
      [[ -e "$f" ]] || continue
      b="$(basename "$f" .failed)"; cluster="${b%.w*}"; w="${b##*.w}"; dir="$WORK/tmp/$cluster-w$w"
      if [[ -f "$WORK/state/$b.done" ]]; then
        rm -f "$f"
        continue
      fi
      if [[ ! -f "$WORK/state/$b.ulids" ]]; then
        log "upload retry: $cluster week $w has no ULID state; leaving it failed for a normal resume"
        continue
      fi
      pfx="$(shared_prefix_for "$cluster")"
      present=0
      while read -r u; do s3_has_meta "$pfx" "$u" && present=$((present+1)); done < "$WORK/state/$b.ulids"
      if [[ "$present" -eq "$BLOCKS_PER_WEEK" ]]; then
        log "upload retry: $cluster week $w is already complete in the shared prefix; finishing any hub copy"
        if [[ -n "$HUB_PREFIX" ]] && ! copy_cw_to_hub "$cluster" "$WORK/state/$b.ulids" >> "$WORK/log/$cluster-w$w.upload.log" 2>&1; then
          log "upload retry: $cluster week $w hub copy still failed"
          continue
        fi
        mv "$WORK/state/$b.ulids" "$WORK/state/$b.done"
        rm -f "$f"; rm -rf "$dir"
        continue
      fi
      if [[ ! -d "$dir" || "$(complete_blocks_in "$dir")" -ne "$BLOCKS_PER_WEEK" ]]; then
        log "upload retry: $cluster week $w lacks a complete local copy; leaving it failed for a normal resume"
        continue
      fi
      rm -f "$f"
      publish_cw "$cluster" "$w" "$dir" "retry-$round" &
      batch=$((batch+1))
      if [[ "$batch" -ge "$MAX_INFLIGHT" ]]; then wait; batch=0; fi
    done
    wait
  done
}

trap 'trap - INT TERM; echo; log "interrupted: stopping workers (re-run the same command to resume)"; kill_descendants $$; wait; exit 130' INT TERM

# Clear stale failures before launching resume uploads, so new failures survive.
find "$WORK/state" -maxdepth 1 -name '*.failed' -delete
# resume: a tmp dir without a .ulids file is an interrupted generation; nothing of it is in S3
for d in "$WORK"/tmp/*/; do
  [[ -d "$d" ]] || continue
  b="$(basename "$d")"; [[ -f "$WORK/state/${b%-w*}.w${b##*-w}.ulids" ]] || { log "resume: removing half-generated $b"; rm -rf "$d"; }
done
# resume: settle cluster-weeks that were generated but not confirmed. wait_for_slot
# cannot bound this loop -- inflight() counts tmp dirs, and after an outage they all
# exist before any upload starts, so it would block forever; count launches instead.
resume_batch=0
for f in "$WORK"/state/*.ulids; do
  [[ -e "$f" ]] || continue
  b="$(basename "$f" .ulids)"; cluster="${b%.w*}"; w="${b##*.w}"; dir="$WORK/tmp/$cluster-w$w"
  if [[ "$SKIP_UPLOAD" == "1" ]]; then
    if [[ -d "$dir" && "$(complete_blocks_in "$dir")" -eq "$BLOCKS_PER_WEEK" ]]; then
      log "resume: $cluster week $w generated locally, keeping blocks under $LOCAL_ROOT/$cluster/"
      publish_cw "$cluster" "$w" "$dir" &
      resume_batch=$((resume_batch+1))
      if [[ "$resume_batch" -ge "$MAX_INFLIGHT" ]]; then wait; resume_batch=0; fi
    else
      log "resume: $cluster week $w incomplete locally, regenerating"
      rm -f "$f"; rm -rf "$dir"
    fi
    continue
  fi
  pfx="$(shared_prefix_for "$cluster")"
  present=0
  while read -r u; do s3_has_meta "$pfx" "$u" && present=$((present+1)); done < "$f"
  if [[ "$present" -eq "$BLOCKS_PER_WEEK" ]]; then
    # shared copy complete: only the hub copy may be missing or partial. Finish it
    # with the SAME ULIDs (server-side); never regenerate what the hub may have seen.
    log "resume: $cluster week $w complete in the shared prefix, finishing the hub copy"
    if [[ -n "$HUB_PREFIX" ]]; then copy_cw_to_hub "$cluster" "$f" || { echo "ABORT: could not finish the hub copy of $cluster week $w" >&2; exit 1; }; fi
    mv "$f" "$WORK/state/$b.done"; rm -rf "$dir"
  elif [[ -d "$dir" && "$(complete_blocks_in "$dir")" -eq "$BLOCKS_PER_WEEK" ]]; then
    log "resume: $cluster week $w generated locally, re-uploading its $present partial block(s) and the rest"
    while read -r u; do s3_rm_block "$pfx" "$u"; done < "$f"
    publish_cw "$cluster" "$w" "$dir" &
    resume_batch=$((resume_batch+1))
    if [[ "$resume_batch" -ge "$MAX_INFLIGHT" ]]; then wait; resume_batch=0; fi
  else
    # shared copy incomplete and no local copy: nothing of it reached the hub
    # prefix (the hub copy starts only after the shared copy is complete)
    log "resume: $cluster week $w incomplete, removing its $present uploaded block(s) and regenerating"
    while read -r u; do s3_rm_block "$pfx" "$u"; done < "$f"
    rm -f "$f"; rm -rf "$dir"
  fi
done

generate_serially() {
  local i=0 cluster w dir t0 action="uploading"
  [[ "$SKIP_UPLOAD" == "1" ]] && action="keeping local"
  for cluster in $CLUSTERS; do
    for (( w = 0; w < WEEKS; w++ )); do
      i=$((i+1))
      [[ -f "$WORK/state/$cluster.w$w.done" ]] && continue
      [[ -f "$WORK/state/$cluster.w$w.ulids" ]] && continue   # being re-uploaded by the resume step
      wait_for_slot
      dir="$WORK/tmp/$cluster-w$w"; t0=$(date +%s)
      if ! generate_cw "$cluster" "$w" "$dir"; then
        echo "== generation of $cluster week $w failed; waiting for in-flight uploads, then stopping. Re-run the same command to resume. ==" >&2
        wait; exit 1
      fi
      publish_cw "$cluster" "$w" "$dir" &
      log "[$i/$TOTAL_CW] $cluster week $w generated in $(( $(date +%s)-t0 ))s; $action (in flight: $(inflight)); done so far: $(count_state "done")"
    done
  done
}

# ---- main loop ---------------------------------------------------------------
START=$(date +%s)
if (( GEN_PARALLEL == 1 && MAX_FAILED_UPLOADS == 0 )); then
  generate_serially
else
  wait  # finish the bounded resume uploads before opening the parallel queues
  while :; do
    rc=0
    parallel_generate_and_publish || rc=$?
    case "$rc" in
      0) break ;;
      2)
        log "pausing generation to retry $(count_state failed) failed cluster-week uploads"
        retry_failed_uploads
        if [[ "$(count_state failed)" -gt 0 ]]; then
          echo "== upload retries exhausted; checkpoint retained. Fix S3 access and resume the same run. ==" >&2
          exit 1
        fi
        log "upload backlog cleared; resuming generation"
        ;;
      *) exit "$rc" ;;
    esac
  done
fi
wait
if [[ "$SKIP_UPLOAD" != "1" ]]; then
  retry_failed_uploads
fi

# ---- finish ------------------------------------------------------------------
FAILED=$(count_state "failed")
DONE=$(count_state "done")
if [[ "$FAILED" -gt 0 || "$DONE" -ne "$TOTAL_CW" ]]; then
  echo "== INCOMPLETE: $DONE/$TOTAL_CW cluster-weeks done, $FAILED failed. Re-run the same command to resume. ==" >&2; exit 1
fi
if [[ "$SKIP_UPLOAD" == "1" ]]; then
  # Layout is LOCAL_ROOT/<cluster>/<ULID>/meta.json (depth 3 under LOCAL_ROOT).
  LOCAL=$(find "$LOCAL_ROOT" -mindepth 3 -maxdepth 3 -type f -name meta.json 2>/dev/null | wc -l | tr -d ' ')
  [[ "$LOCAL" -eq "$BLOCKS" ]] || { echo "ABORT: local output has $LOCAL complete blocks under $LOCAL_ROOT, expected $BLOCKS." >&2; exit 1; }
else
  REMOTE=$(aws_ s3 ls "s3://$BUCKET/$SHARED_PREFIX/" --recursive | awk '{print $4}' | grep -cE '/[0-9A-Z]{26}/meta\.json$' || true)
  [[ "$REMOTE" -eq "$BLOCKS" ]] || { echo "ABORT: S3 has $REMOTE complete blocks under $SHARED_PREFIX, expected $BLOCKS." >&2; exit 1; }
fi
# the exact block list (from the .done files) goes into the manifest for consumers
python3 - "$WORK/manifest.json" "$WORK/state" <<'PY'
import json, sys, glob, os
m = json.load(open(sys.argv[1])); ulids = []
for f in sorted(glob.glob(os.path.join(sys.argv[2], "*.done"))):
    ulids += [l.strip() for l in open(f) if l.strip()]
m["block_ulids"] = ulids; m["generated_at"] = int(__import__("time").time())
json.dump(m, open(sys.argv[1], "w"), indent=2)
PY
if [[ "$SKIP_UPLOAD" == "1" ]]; then
  cp "$WORK/manifest.json" "$LOCAL_ROOT/manifest.json"
else
  s3cp "$WORK/manifest.json" "s3://$BUCKET/$SHARED_PREFIX/manifest.json"
fi
cp "$WORK/manifest.json" "${MANIFEST:-./gen-180day.manifest.json}"
if [[ "$SKIP_UPLOAD" == "1" ]]; then
  echo "== done in $(( ($(date +%s)-START)/60 )) min: $BLOCKS blocks kept under $LOCAL_ROOT/ (no S3 upload) =="
else
  echo "== done in $(( ($(date +%s)-START)/60 )) min: $BLOCKS blocks in s3://$BUCKET/$SHARED_PREFIX/ (manifest.json written last)${HUB_PREFIX:+; copied to s3://$BUCKET/$HUB_PREFIX/} =="
fi
echo "   manifest also saved to ${MANIFEST:-./gen-180day.manifest.json} for the validators"
