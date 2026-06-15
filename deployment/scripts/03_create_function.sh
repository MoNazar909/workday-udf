#!/bin/bash
set -e
source deployment/config.env

echo "==> Creating UDF function with new artifact..."

if [ ! -f .artifact_id ]; then
  echo "ERROR: .artifact_id file not found. Run 01_upload_artifact.sh first."
  exit 1
fi

ARTIFACT_ID=$(cat .artifact_id)
echo "Using artifact ID: $ARTIFACT_ID"

SQL=$(sed "s|{{ARTIFACT_ID}}|$ARTIFACT_ID|g" deployment/sql/create_function.sql)

confluent flink statement create \
  --sql "$SQL" \
  --compute-pool "$CONFLUENT_COMPUTE_POOL_ID" \
  --environment "$CONFLUENT_ENVIRONMENT_ID" \
  --database "$CONFLUENT_FLINK_DATABASE" \
  --wait
echo "Function created successfully."
