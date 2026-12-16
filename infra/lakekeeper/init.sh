    #!/bin/sh
    set -eu

    API="http://lakekeeper:8181/management/v1"

    if ! curl -sf "${API}/info" | grep -Eq '"bootstrapped"[[:space:]]*:[[:space:]]*true'; then
      status=$(curl -s -o /dev/null -w "%{http_code}" -X POST "${API}/bootstrap" \
        -H "Content-Type: application/json" \
        -d '{"accept-terms-of-use": true}')

      if [ "$status" != "200" ] && [ "$status" != "204" ] && [ "$status" != "400" ]; then
        echo "bootstrap failed: HTTP ${status}" >&2
        exit 1
      fi
    fi

    if curl -sf "${API}/warehouse" | grep -Eq "\"name\"[[:space:]]*:[[:space:]]*\"${ICEBERG_WAREHOUSE}\""; then
      exit 0
    fi

    payload=$(cat <<EOF
    {
      "warehouse-name": "${ICEBERG_WAREHOUSE}",
      "delete-profile": {
        "type": "hard"
      },
      "storage-profile": {
        "type": "s3",
        "bucket": "${S3_BUCKET}",
        "region": "${S3_REGION}",
        "flavor": "s3-compat",
        "endpoint": "${S3_ENDPOINT}",
        "path-style-access": true,
        "sts-enabled": true,
        "remote-signing-enabled": false
      },
      "storage-credential": {
        "type": "s3",
        "credential-type": "access-key",
        "aws-access-key-id": "${SILO_ROOT_USER}",
        "aws-secret-access-key": "${SILO_ROOT_PASSWORD}"
      }
    }
    EOF
    )

    status=$(curl -s -o /tmp/wh_resp -w "%{http_code}" -X POST "${API}/warehouse" \
      -H "Content-Type: application/json" \
      -d "$payload")

    if [ "$status" != "201" ] && [ "$status" != "200" ] && [ "$status" != "409" ]; then
      echo "warehouse creation failed: HTTP ${status}" >&2
      cat /tmp/wh_resp >&2
      exit 1
    fi
