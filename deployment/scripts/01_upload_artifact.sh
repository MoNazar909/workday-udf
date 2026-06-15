#!/bin/bash
set -e
source deployment/config.env

echo "==> Uploading UDF JAR as Confluent artifact..."

UPLOAD_OUTPUT=$(confluent flink artifact create "$UDF_ARTIFACT_NAME" \
  --artifact-file "target/$UDF_JAR_FILE" \
  --cloud "${CONFLUENT_CLOUD_PROVIDER,,}" \
  --region "${CONFLUENT_CLOUD_REGION,,}" \
  --environment "$CONFLUENT_ENVIRONMENT_ID" \
  --output json)

ARTIFACT_ID=$(echo "$UPLOAD_OUTPUT" | grep -o '"id": *"[^"]*"' | cut -d'"' -f4)

if [ -z "$ARTIFACT_ID" ] || [ "$ARTIFACT_ID" = "null" ]; then
  echo "ERROR: Failed to parse artifact ID from upload response."
  echo "$UPLOAD_OUTPUT"
  exit 1
fi

echo "Artifact uploaded successfully. ID: $ARTIFACT_ID"
echo "$ARTIFACT_ID" > .artifact_id
