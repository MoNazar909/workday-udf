# Workday UDF Deployment Pipeline

This document is for the DevOps engineer building the CI/CD pipeline for the Workday EOI UDF.

---

## Overview

This project contains a Java UDF (User Defined Function) that runs inside Confluent Cloud Flink. It transforms Workday EOI messages into SOAP XML payloads. When the UDF code changes, the pipeline must deploy a new version by uploading the JAR, swapping the registered function, and restarting the Flink statement that calls it.

There are two entry-point scripts depending on context:

- **`first_deploy.sh`** — first-time setup, when no Flink statement is running yet
- **`deploy.sh`** — all subsequent updates, stops and restarts the running statement

---

## Folder structure

```
deployment/
├── README.md                      ← This file
├── local-testing.md               ← How to run the scripts manually for testing
├── pipeline-variables.md          ← Where to find each variable and what permissions are needed
├── config.env                     ← Local config file (gitignored — never committed)
├── config.env.example             ← Template showing all required variables
├── scripts/
│   ├── first_deploy.sh            ← First-time setup: runs steps 01 → 02 → 03 → 05
│   ├── deploy.sh                  ← Subsequent updates: runs steps 01 → 02 → 03 → 04 → 05
│   ├── 01_upload_artifact.sh      ← Uploads JAR to Confluent Cloud as a versioned artifact
│   ├── 02_drop_function.sh        ← Drops the existing UDF function from the Flink catalog
│   ├── 03_create_function.sh      ← Registers the new UDF function pointing at the new artifact
│   ├── 04_stop_statement.sh       ← Deletes the running Flink statement
│   └── 05_restart_statement.sh    ← Polls until deletion propagates, then re-submits the statement
└── sql/
    ├── drop_function.sql           ← SQL run by 02_drop_function.sh
    ├── create_function.sql         ← SQL template run by 03_create_function.sh ({{ARTIFACT_ID}} placeholder)
    └── transform_workday.sql       ← Full Flink streaming statement run by 05_restart_statement.sh
```

---

## Prerequisites

- Confluent CLI installed in the pipeline runner environment
- A Confluent Cloud **Service Account** with a **Cloud API key** — see `pipeline-variables.md` for the required role
- Java and Maven available to build the JAR
- Standard bash utilities (`grep`, `cut`, `sed`) — no extra tools required

---

## Variables

All variables are documented in `pipeline-variables.md`, including where to find each value in the Confluent Cloud console and what permissions the service account needs.

For CI/CD, inject these as pipeline secrets/environment variables. The scripts also support a local `config.env` file (see `local-testing.md`).

| Variable | Description |
|---|---|
| `CONFLUENT_API_KEY` | Cloud API key for the service account |
| `CONFLUENT_API_SECRET` | Secret for the API key |
| `CONFLUENT_ENVIRONMENT_ID` | Confluent environment ID (e.g. `env-abc123`) |
| `CONFLUENT_COMPUTE_POOL_ID` | Flink compute pool ID (e.g. `lfcp-abc123`) |
| `CONFLUENT_CLOUD_PROVIDER` | Cloud provider — `aws`, `azure`, or `gcp` |
| `CONFLUENT_CLOUD_REGION` | Cloud region (e.g. `us-east-2`) |
| `CONFLUENT_FLINK_DATABASE` | Kafka cluster name used as the Flink database |
| `UDF_JAR_FILE` | Filename of the built JAR inside `target/` (e.g. `workday-data-conversion-udf-1.0.0-shaded.jar`) |
| `UDF_ARTIFACT_NAME` | Name of the artifact in Confluent Cloud (e.g. `workday-udf`) |
| `FLINK_STATEMENT_NAME` | Name of the running Flink statement that calls the UDF |

---

## Pipeline steps

### Step 1 — Build the JAR

```bash
mvn clean package
```

Output: `target/<UDF_JAR_FILE>`

---

### Step 2 — Run the deployment script

**First-time setup** (no Flink statement is running yet):
```bash
bash deployment/scripts/first_deploy.sh
```
Runs steps: 01 → 02 → 03 → 05

**Subsequent updates** (a Flink statement is already running):
```bash
bash deployment/scripts/deploy.sh
```
Runs steps: 01 → 02 → 03 → 04 → 05

---

## What each script does

### 01 — Upload artifact (`01_upload_artifact.sh`)

Uploads the JAR to Confluent Cloud as a named, versioned artifact. The artifact ID assigned by Confluent is captured and written to `.artifact_id` for use by the next step.

**CLI command:**
```bash
confluent flink artifact create <UDF_ARTIFACT_NAME> \
  --artifact-file target/<UDF_JAR_FILE> \
  --cloud <CONFLUENT_CLOUD_PROVIDER> \
  --region <CONFLUENT_CLOUD_REGION> \
  --environment <CONFLUENT_ENVIRONMENT_ID> \
  --output json
```

The artifact ID is parsed from the JSON response and saved to `.artifact_id`.

---

### 02 — Drop function (`02_drop_function.sh`)

Removes the existing `workdayeoidataconversion` function from the Flink catalog. Safe to run even if the function does not exist (`IF EXISTS`). Must run before creating the new one — Confluent does not support replacing a function in-place.

**CLI command:**
```bash
confluent flink statement create \
  --sql "DROP FUNCTION IF EXISTS workdayeoidataconversion;" \
  --compute-pool <CONFLUENT_COMPUTE_POOL_ID> \
  --environment <CONFLUENT_ENVIRONMENT_ID> \
  --database <CONFLUENT_FLINK_DATABASE> \
  --wait
```

---

### 03 — Create function (`03_create_function.sh`)

Reads the artifact ID from `.artifact_id`, substitutes the `{{ARTIFACT_ID}}` placeholder in `sql/create_function.sql`, and registers the new UDF function pointing at the uploaded JAR.

**CLI command:**
```bash
confluent flink statement create \
  --sql "CREATE FUNCTION IF NOT EXISTS workdayeoidataconversion AS '...' LANGUAGE JAVA USING JAR 'confluent-artifact://<ARTIFACT_ID>';" \
  --compute-pool <CONFLUENT_COMPUTE_POOL_ID> \
  --environment <CONFLUENT_ENVIRONMENT_ID> \
  --database <CONFLUENT_FLINK_DATABASE> \
  --wait
```

---

### 04 — Stop statement (`04_stop_statement.sh`)

Deletes the running Flink statement by name. The `--force` flag skips the confirmation prompt. **Skipped in `first_deploy.sh`** since no statement is running yet.

**CLI command:**
```bash
confluent flink statement delete <FLINK_STATEMENT_NAME> \
  --cloud <CONFLUENT_CLOUD_PROVIDER> \
  --region <CONFLUENT_CLOUD_REGION> \
  --environment <CONFLUENT_ENVIRONMENT_ID> \
  --force
```

---

### 05 — Restart statement (`05_restart_statement.sh`)

Polls `confluent flink statement list` every 5 seconds (up to 2 minutes) until the deleted statement is no longer returned, then re-submits the full streaming statement from `sql/transform_workday.sql`.

On first deploy the statement does not exist yet, so the poll exits immediately and the statement is created straight away.

**Poll command:**
```bash
confluent flink statement list \
  --cloud <CONFLUENT_CLOUD_PROVIDER> \
  --region <CONFLUENT_CLOUD_REGION> \
  --environment <CONFLUENT_ENVIRONMENT_ID>
```

**Create command:**
```bash
confluent flink statement create <FLINK_STATEMENT_NAME> \
  --sql "$(cat deployment/sql/transform_workday.sql)" \
  --compute-pool <CONFLUENT_COMPUTE_POOL_ID> \
  --environment <CONFLUENT_ENVIRONMENT_ID> \
  --database <CONFLUENT_FLINK_DATABASE>
```

---

## Important behaviours to know

**Artifact ID is dynamic.** Confluent assigns a new artifact ID on every upload. Script `01` captures it from the JSON response and writes it to `.artifact_id`. Script `03` reads it back to fill the `{{ARTIFACT_ID}}` placeholder in `create_function.sql`. The `.artifact_id` file is gitignored.

**Deletion propagation delay.** After deleting the Flink statement, Confluent takes a variable amount of time to fully remove it. The polling loop in script `05` exists to handle this — do not remove it or replace it with a fixed sleep.

**The function cannot be replaced in-place.** Confluent does not support `CREATE OR REPLACE FUNCTION`. The drop in step 02 must complete before the create in step 03 runs.

**The Flink statement must be restarted.** Updating the registered function is not enough — the running statement holds the old UDF class in memory and will not pick up the new JAR until it is stopped and re-submitted.

---

## Reference

- `deployment/pipeline-variables.md` — where to find each variable, SA permissions required
- `deployment/local-testing.md` — how to run the scripts manually for testing
