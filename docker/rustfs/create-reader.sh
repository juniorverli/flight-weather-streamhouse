#!/bin/sh
# One-shot: create a read-only object-store user on RustFS (compose profile `readonly`).
# UNVERIFIED: written from the RustFS admin API documentation (docs.rustfs.com, "Users, Groups,
# and Policies"), not yet run. Uses curl with SigV4 signing, like the bucket creation does.
#
# Policy `fws-warehouse-read`: list and read objects in the `warehouse` bucket, nothing else.
# User  FWS_READER_ACCESS_KEY / FWS_READER_SECRET_KEY, bound to that policy.
set -eu

ENDPOINT="${S3_ADMIN_ENDPOINT:-http://rustfs:9000}"
SIGN="aws:amz:us-east-1:s3"

admin() { # METHOD PATH-AND-QUERY [BODY]
  method="$1"; path="$2"; body="${3:-}"
  code="$(curl -sS -o /tmp/admin.out -w '%{http_code}' -X "$method" --aws-sigv4 "$SIGN" \
    --user "$S3_ACCESS_KEY:$S3_SECRET_KEY" -H 'Content-Type: application/json' \
    ${body:+-d "$body"} "$ENDPOINT/rustfs/admin/v3/$path")"
  echo "[rustfs-readonly-init] $method $path -> HTTP $code"
  case "$code" in 2??) ;; *) cat /tmp/admin.out; echo; return 1 ;; esac
}

admin PUT "add-canned-policy?name=fws-warehouse-read" '{
  "Version": "2012-10-17",
  "Statement": [
    {"Effect": "Allow", "Action": ["s3:GetBucketLocation", "s3:ListBucket"], "Resource": ["arn:aws:s3:::warehouse"]},
    {"Effect": "Allow", "Action": ["s3:GetObject"], "Resource": ["arn:aws:s3:::warehouse/*"]}
  ]
}'
admin PUT "add-user?accessKey=$FWS_READER_ACCESS_KEY" \
  "{\"secretKey\": \"$FWS_READER_SECRET_KEY\", \"status\": \"enabled\"}"
admin PUT "set-user-or-group-policy?policyName=fws-warehouse-read&userOrGroup=$FWS_READER_ACCESS_KEY&isGroup=false"
echo "[rustfs-readonly-init] user $FWS_READER_ACCESS_KEY can read bucket 'warehouse' only"
