#!/bin/bash
# Shared REST API utilities. Sourced by each deployment script after config.env.

CONFLUENT_MGMT_API="https://api.confluent.cloud"
FLINK_API_BASE="$FLINK_REST_ENDPOINT/sql/v1/organizations/$CONFLUENT_ORG_ID/environments/$CONFLUENT_ENVIRONMENT_ID"

# Makes an authenticated REST call. Prints the response body.
# Exits with an error if the HTTP status is not 2xx.
# Usage: rest_call <METHOD> <URL> [extra curl args...]
rest_call() {
  local method="$1"; shift
  local url="$1"; shift
  local tmpfile; tmpfile=$(mktemp)

  local status
  status=$(curl -s -o "$tmpfile" -w "%{http_code}" \
    -u "$CONFLUENT_API_KEY:$CONFLUENT_API_SECRET" \
    -X "$method" "$@" "$url")

  local body; body=$(cat "$tmpfile")
  rm -f "$tmpfile"

  if [[ "$status" -lt 200 || "$status" -ge 300 ]]; then
    echo "ERROR: $method $url returned HTTP $status"
    echo "$body"
    exit 1
  fi

  echo "$body"
}

# Polls a Flink statement until it reaches COMPLETED or FAILED.
# Used after creating DDL statements (DROP/CREATE FUNCTION) to ensure they finish before proceeding.
wait_for_completion() {
  local name="$1"
  echo "  Waiting for statement '$name' to complete..."
  for i in {1..30}; do
    local phase
    phase=$(curl -s \
      -u "$CONFLUENT_API_KEY:$CONFLUENT_API_SECRET" \
      "$FLINK_API_BASE/statements/$name" \
      | jq -r '.status.phase // ""')

    case "$phase" in
      COMPLETED)
        echo "  Completed."
        return 0
        ;;
      FAILED|FAILING)
        local detail
        detail=$(curl -s \
          -u "$CONFLUENT_API_KEY:$CONFLUENT_API_SECRET" \
          "$FLINK_API_BASE/statements/$name" \
          | jq -r '.status.detail // ""')
        echo "ERROR: Statement '$name' failed. Reason: $detail"
        exit 1
        ;;
    esac

    sleep 3
  done
  echo "ERROR: Timed out waiting for statement '$name' to complete."
  exit 1
}

# Polls until a Flink statement returns 404 (fully removed from Confluent's side).
wait_for_deletion() {
  local name="$1"
  echo "==> Waiting for statement '$name' to be fully deleted..."
  for i in {1..24}; do
    local code
    code=$(curl -s -o /dev/null -w "%{http_code}" \
      -u "$CONFLUENT_API_KEY:$CONFLUENT_API_SECRET" \
      "$FLINK_API_BASE/statements/$name")

    if [ "$code" = "404" ]; then
      echo "Statement confirmed deleted."
      return 0
    fi

    if [ "$i" -eq 24 ]; then
      echo "ERROR: Statement still exists after 2 minutes. Aborting."
      exit 1
    fi

    echo "  Still exists (HTTP $code), retrying in 5s... ($i/24)"
    sleep 5
  done
}
