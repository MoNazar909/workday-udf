#!/bin/bash
set -e
source deployment/config.env
source deployment/scripts/lib.sh

echo "==> Dropping existing UDF function..."

STATEMENT_NAME="drop-function-$(date +%s)"
SQL=$(sed \
  -e "s|{{CATALOG}}|${CONFLUENT_FLINK_CATALOG}|g" \
  -e "s|{{DATABASE}}|${CONFLUENT_FLINK_DATABASE}|g" \
  deployment/sql/drop_function.sql)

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
echo "Function dropped (or did not exist)."
