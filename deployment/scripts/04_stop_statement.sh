#!/bin/bash
set -e
source deployment/config.env

echo "==> Stopping Flink statement: $FLINK_STATEMENT_NAME..."

confluent flink statement delete "$FLINK_STATEMENT_NAME" \
  --cloud "${CONFLUENT_CLOUD_PROVIDER,,}" \
  --region "${CONFLUENT_CLOUD_REGION,,}" \
  --environment "$CONFLUENT_ENVIRONMENT_ID" \
  --force

echo "Statement stopped."
