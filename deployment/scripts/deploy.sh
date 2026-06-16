#!/bin/bash
set -e
source deployment/config.env

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

if [ -z "$FLINK_REST_ENDPOINT" ]; then
  echo "ERROR: FLINK_REST_ENDPOINT is not set in deployment/config.env. Aborting."
  exit 1
fi

if [ -z "$CONFLUENT_ORG_ID" ]; then
  echo "ERROR: CONFLUENT_ORG_ID is not set in deployment/config.env. Aborting."
  exit 1
fi

echo "======================================="
echo " Workday UDF Update Deployment"
echo " (use first_deploy.sh for first-time setup)"
echo " Endpoint: $FLINK_REST_ENDPOINT"
echo "======================================="

bash "$SCRIPT_DIR/01_upload_artifact.sh"
bash "$SCRIPT_DIR/02_drop_function.sh"
bash "$SCRIPT_DIR/03_create_function.sh"
bash "$SCRIPT_DIR/04_stop_statement.sh"
bash "$SCRIPT_DIR/05_restart_statement.sh"

echo "======================================="
echo " Deployment complete."
echo "======================================="
