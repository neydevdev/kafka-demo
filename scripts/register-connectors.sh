#!/bin/bash
# Creates or updates every connector in docker/connect/connectors/. PUT .../config is idempotent:
# running it twice changes nothing.
set -euo pipefail
CONNECT="${CONNECT_URL:-http://localhost:8083}"
OPENSEARCH="${OPENSEARCH_URL:-http://localhost:9200}"
DIR="$(dirname "$0")/../docker/connect"

# Create the index with explicit types first (dates, keywords), unless it exists already.
if ! curl -sf "$OPENSEARCH/orders" >/dev/null; then
  curl -sf -X PUT "$OPENSEARCH/orders" -H 'Content-Type: application/json' \
    --data-binary "@$DIR/opensearch-orders-index.json" >/dev/null
  echo "   OpenSearch index orders created"
fi

until curl -sf "$CONNECT/connectors" >/dev/null; do sleep 2; done
for file in "$DIR"/connectors/*.json; do
  name=$(basename "$file" .json)
  curl -sf -X PUT "$CONNECT/connectors/$name/config" -H 'Content-Type: application/json' \
    --data-binary "@$file" >/dev/null
  echo "   connector $name registered"
done
