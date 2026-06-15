#!/bin/bash
set -e
source deployment/config.env

echo "==> Waiting for statement '$FLINK_STATEMENT_NAME' to be fully deleted..."
for i in {1..24}; do
  EXISTING=$(confluent flink statement list \
    --cloud "${CONFLUENT_CLOUD_PROVIDER,,}" \
    --region "${CONFLUENT_CLOUD_REGION,,}" \
    --environment "$CONFLUENT_ENVIRONMENT_ID" 2>/dev/null | grep "$FLINK_STATEMENT_NAME" || true)
  if [ -z "$EXISTING" ]; then
    echo "Statement confirmed deleted."
    break
  fi
  if [ "$i" -eq 24 ]; then
    echo "ERROR: Statement still exists after 2 minutes. Aborting."
    exit 1
  fi
  echo "  Still exists, retrying in 5s... ($i/24)"
  sleep 5
done

echo "==> Restarting Flink statement: $FLINK_STATEMENT_NAME..."

confluent flink statement create \
  "$FLINK_STATEMENT_NAME" \
  --sql "$(cat deployment/sql/transform_workday.sql)" \
  --compute-pool "$CONFLUENT_COMPUTE_POOL_ID" \
  --environment "$CONFLUENT_ENVIRONMENT_ID" \
  --database "$CONFLUENT_FLINK_DATABASE" \

echo "Statement restarted."
