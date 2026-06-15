#!/bin/bash
set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

echo "======================================="
echo " Workday UDF Update Deployment"
echo " (use first_deploy.sh for first-time setup)"
echo "======================================="

bash "$SCRIPT_DIR/01_upload_artifact.sh"
bash "$SCRIPT_DIR/02_drop_function.sh"
bash "$SCRIPT_DIR/03_create_function.sh"
bash "$SCRIPT_DIR/04_stop_statement.sh"
bash "$SCRIPT_DIR/05_restart_statement.sh"

echo "======================================="
echo " Deployment complete."
echo "======================================="
