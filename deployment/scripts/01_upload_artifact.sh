#!/bin/bash
set -e
source deployment/config.env
source deployment/scripts/lib.sh

echo "==> Uploading UDF JAR as Confluent artifact..."

# Step 1: Request a pre-signed S3 upload URL.
echo "  Requesting pre-signed upload URL..."
PRESIGNED_RESPONSE=$(rest_call POST "$CONFLUENT_MGMT_API/artifact/v1/presigned-upload-url" \
  -H "Content-Type: application/json" \
  -d "$(jq -n \
    --arg cloud "${CONFLUENT_CLOUD_PROVIDER,,}" \
    --arg region "$CONFLUENT_CLOUD_REGION" \
    --arg env   "$CONFLUENT_ENVIRONMENT_ID" \
    '{
      content_format: "JAR",
      cloud:         $cloud,
      region:        $region,
      environment:   $env
    }')")

UPLOAD_ID=$(echo "$PRESIGNED_RESPONSE"    | jq -r '.upload_id')
UPLOAD_URL=$(echo "$PRESIGNED_RESPONSE"   | jq -r '.upload_url')
BUCKET=$(echo "$PRESIGNED_RESPONSE"       | jq -r '.upload_form_data.bucket')
KEY=$(echo "$PRESIGNED_RESPONSE"          | jq -r '.upload_form_data.key')
POLICY=$(echo "$PRESIGNED_RESPONSE"       | jq -r '.upload_form_data.policy')
AMZ_ALGO=$(echo "$PRESIGNED_RESPONSE"     | jq -r '.upload_form_data["x-amz-algorithm"]')
AMZ_CRED=$(echo "$PRESIGNED_RESPONSE"     | jq -r '.upload_form_data["x-amz-credential"]')
AMZ_DATE=$(echo "$PRESIGNED_RESPONSE"     | jq -r '.upload_form_data["x-amz-date"]')
AMZ_TOKEN=$(echo "$PRESIGNED_RESPONSE"    | jq -r '.upload_form_data["x-amz-security-token"]')
AMZ_SIG=$(echo "$PRESIGNED_RESPONSE"      | jq -r '.upload_form_data["x-amz-signature"]')

# Step 2: Upload the JAR directly to object storage using the pre-signed form fields.
# No Confluent credentials needed here — auth is embedded in the form fields.
echo "  Uploading JAR to object storage..."
HTTP_STATUS=$(curl -s -o /dev/null -w "%{http_code}" \
  -X POST "$UPLOAD_URL" \
  -F "bucket=$BUCKET" \
  -F "key=$KEY" \
  -F "policy=$POLICY" \
  -F "x-amz-algorithm=$AMZ_ALGO" \
  -F "x-amz-credential=$AMZ_CRED" \
  -F "x-amz-date=$AMZ_DATE" \
  -F "x-amz-security-token=$AMZ_TOKEN" \
  -F "x-amz-signature=$AMZ_SIG" \
  -F "file=@target/$UDF_JAR_FILE")

if [[ "$HTTP_STATUS" -lt 200 || "$HTTP_STATUS" -ge 300 ]]; then
  echo "ERROR: JAR upload to object storage failed (HTTP $HTTP_STATUS)"
  exit 1
fi
echo "  JAR uploaded (HTTP $HTTP_STATUS)."

# Step 3: Register the artifact in Confluent Cloud using the upload_id from step 1.
echo "  Registering artifact in Confluent Cloud..."
CREATE_RESPONSE=$(rest_call POST \
  "$CONFLUENT_MGMT_API/artifact/v1/flink-artifacts?cloud=${CONFLUENT_CLOUD_PROVIDER,,}&region=$CONFLUENT_CLOUD_REGION&environment=$CONFLUENT_ENVIRONMENT_ID" \
  -H "Content-Type: application/json" \
  -d "$(jq -n \
    --arg cloud      "${CONFLUENT_CLOUD_PROVIDER,,}" \
    --arg region     "$CONFLUENT_CLOUD_REGION" \
    --arg env        "$CONFLUENT_ENVIRONMENT_ID" \
    --arg name       "$UDF_ARTIFACT_NAME" \
    --arg class      "$UDF_CLASS_NAME" \
    --arg upload_id  "$UPLOAD_ID" \
    '{
      cloud:            $cloud,
      region:           $region,
      environment:      $env,
      display_name:     $name,
      class:            $class,
      content_format:   "JAR",
      runtime_language: "JAVA",
      upload_source: {
        location:  "PRESIGNED_URL_LOCATION",
        upload_id: $upload_id
      }
    }')")

ARTIFACT_ID=$(echo "$CREATE_RESPONSE" | jq -r '.id // ""')

if [ -z "$ARTIFACT_ID" ] || [ "$ARTIFACT_ID" = "null" ]; then
  echo "ERROR: Could not parse artifact ID from response."
  echo "$CREATE_RESPONSE"
  exit 1
fi

echo "Artifact created successfully. ID: $ARTIFACT_ID"
echo "$ARTIFACT_ID" > .artifact_id
