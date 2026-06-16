#!/bin/bash
set -e
source deployment/config.env
source deployment/scripts/lib.sh

echo "==> Creating UDF function with new artifact..."

if [ ! -f .artifact_id ]; then
  echo "ERROR: .artifact_id not found. Run 01_upload_artifact.sh first."
  exit 1
fi

ARTIFACT_ID=$(cat .artifact_id)
echo "Using artifact ID: $ARTIFACT_ID"

SQL=$(sed \
  -e "s|{{CATALOG}}|${CONFLUENT_FLINK_CATALOG}|g" \
  -e "s|{{DATABASE}}|${CONFLUENT_FLINK_DATABASE}|g" \
  -e "s|{{ARTIFACT_ID}}|${ARTIFACT_ID}|g" \
  deployment/sql/create_function.sql)
STATEMENT_NAME="create-function-$(date +%s)"

BODY=$(jq -n \
  --arg name    "$STATEMENT_NAME" \
  --arg sql     "$SQL" \
  --arg pool    "$CONFLUENT_COMPUTE_POOL_ID" \
  --arg catalog "$CONFLUENT_FLINK_CATALOG" \
  --arg db      "$CONFLUENT_FLINK_DATABASE" \
  '{
    name: $name,
    spec: {
      statement: $sql,
      compute_pool_id: $pool,
      properties: {
        "sql.current-catalog":  $catalog,
        "sql.current-database": $db
      }
    }
  }')

rest_call POST "$FLINK_API_BASE/statements" \
  -H "Content-Type: application/json" \
  -d "$BODY" > /dev/null

wait_for_completion "$STATEMENT_NAME"
echo "Function created successfully."
