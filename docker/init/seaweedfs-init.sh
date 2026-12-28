#!/bin/sh
# One-shot: create the lake bucket if it does not exist yet (idempotent).
# Right after a restart SeaweedFS is healthy but can still list no buckets, and creating the bucket
# then fails with "already exists". So only a listed bucket counts as success, and both steps are retried.
set -eu

MASTER=seaweedfs:9333
TRIES=30

n=1
while [ "$n" -le "$TRIES" ]; do
  if echo "s3.bucket.list" | weed shell -master="$MASTER" 2>/dev/null | grep -w "$LAKE_BUCKET"; then
    echo "seaweedfs-init: bucket $LAKE_BUCKET is ready"
    exit 0
  fi
  echo "seaweedfs-init: bucket $LAKE_BUCKET not listed, trying to create it ($n/$TRIES)"
  echo "s3.bucket.create -name $LAKE_BUCKET" | weed shell -master="$MASTER" || true
  sleep 2
  n=$((n + 1))
done
echo "seaweedfs-init: bucket $LAKE_BUCKET is still missing after $TRIES tries" >&2
exit 1
