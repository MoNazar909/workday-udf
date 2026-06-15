#!/bin/bash
set -e
source deployment/config.env

echo "==> Dropping existing UDF function..."

confluent flink statement create \
  --sql "$(cat deployment/sql/drop_function.sql)" \
  --compute-pool "$CONFLUENT_COMPUTE_POOL_ID" \
  --environment "$CONFLUENT_ENVIRONMENT_ID" \
  --database "$CONFLUENT_FLINK_DATABASE" \
  --wait

echo "Function dropped (or did not exist)."
