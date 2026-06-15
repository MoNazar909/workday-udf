# Local Testing Guide

How to run the deployment scripts manually from your machine to test before handing off to DevOps.
Run all commands from the **root of the repo**, not from inside `deployment/scripts/`.

---

## Prerequisites

- [Confluent CLI](https://docs.confluent.io/confluent-cli/current/install.html) installed
- On Windows: run these in **Git Bash** or **WSL** (not PowerShell)

---

## Setup

**Step 1 — Fill in `deployment/config.env`:**

Open `deployment/config.env` and fill in all the values.
See `deployment/pipeline-variables.md` for where to find each value in the Confluent Cloud console.
The scripts source this file automatically — no manual exports needed.

---

## Running the full deployment

```bash
bash deployment/scripts/deploy.sh
```

This runs all five steps in order.

---

## Running individual steps

If you need to run a single step (e.g. to retry after a failure):

```bash
bash deployment/scripts/01_upload_artifact.sh   # Upload JAR, saves artifact ID to .artifact_id
bash deployment/scripts/02_drop_function.sh     # Drop the old function
bash deployment/scripts/03_create_function.sh   # Create function using ID from .artifact_id
bash deployment/scripts/04_stop_statement.sh    # Stop the running Flink statement
bash deployment/scripts/05_restart_statement.sh # Re-submit the Flink statement
```

> **Note:** `03_create_function.sh` depends on the `.artifact_id` file written by `01_upload_artifact.sh`.
> If you skip step 1 and run step 3 directly, you must manually create `.artifact_id` containing the artifact ID.

---

## Build before deploying

The scripts expect the JAR to already be built at `target/<UDF_JAR_FILE>` (set in `deployment/config.env`). Build it first:

```bash
mvn clean package
```
