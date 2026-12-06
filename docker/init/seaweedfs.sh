#!/bin/sh
# SeaweedFS all-in-one (master + volume + filer + S3 gateway on :8333).
# The S3 identity is rendered from env at start-up so no secret is committed.
set -eu

cat > /tmp/s3.json <<EOF
{
  "identities": [
    {
      "name": "lake",
      "credentials": [{"accessKey": "${S3_ACCESS_KEY}", "secretKey": "${S3_SECRET_KEY}"}],
      "actions": ["Admin", "Read", "List", "Tagging", "Write"]
    }
  ]
}
EOF

exec weed server \
  -dir=/data \
  -ip=seaweedfs -ip.bind=0.0.0.0 \
  -master.volumeSizeLimitMB=256 \
  -volume.max=0 \
  -s3 -s3.port=8333 -s3.config=/tmp/s3.json
