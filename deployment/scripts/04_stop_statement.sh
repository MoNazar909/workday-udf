#!/bin/bash
set -e
source deployment/config.env
source deployment/scripts/lib.sh

echo "==> Stopping Flink statement: $FLINK_STATEMENT_NAME..."

rest_call DELETE "$FLINK_API_BASE/statements/$FLINK_STATEMENT_NAME" > /dev/null

echo "Statement stopped."
