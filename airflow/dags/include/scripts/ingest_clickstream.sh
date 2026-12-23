#!/usr/bin/env bash

set -euo pipefail

# Validate required configuration
: "${CLICKSTREAM_SOURCE_URI:?Source URI is required}"
: "${CLICKSTREAM_DESTINATION_URI:?Destination URI is required}"
: "${CLICKSTREAM_SOURCE_REGION:?Source region is required}"
: "${CLICKSTREAM_DESTINATION_REGION:?Destination region is required}"

# Execute incremental synchronization
aws s3 sync \
    "${CLICKSTREAM_SOURCE_URI}" \
    "${CLICKSTREAM_DESTINATION_URI}" \
    --source-region "${CLICKSTREAM_SOURCE_REGION}" \
    --region "${CLICKSTREAM_DESTINATION_REGION}" \
    --exclude "*" \
    --include "*.parquet" \
    "$@"