#!/bin/sh
# One-shot: create the lake bucket if it does not exist yet (idempotent).
set -eu

MASTER=seaweedfs:9333
if echo "s3.bucket.list" | weed shell -master="$MASTER" 2>/dev/null | grep -qw "$LAKE_BUCKET"; then
  echo "seaweedfs-init: bucket $LAKE_BUCKET already exists"
else
  echo "s3.bucket.create -name $LAKE_BUCKET" | weed shell -master="$MASTER"
  echo "seaweedfs-init: created bucket $LAKE_BUCKET"
fi
echo "s3.bucket.list" | weed shell -master="$MASTER" | grep -w "$LAKE_BUCKET"
