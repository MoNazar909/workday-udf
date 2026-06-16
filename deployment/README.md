# Workday UDF Deployment Pipeline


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
│   ├── lib.sh                     ← Shared REST API utilities (sourced by each script)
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

The pipeline runner environment must have:

- **`jq`** — used by all scripts to build and parse JSON for the Confluent REST API
  Install: `winget install jqlang.jq` (Windows), `brew install jq` (macOS), `apt install jq` (Ubuntu)
- **`curl`** — used by all scripts to make REST API calls (pre-installed on most systems)
- **Java and Maven** — to build the JAR before deploying

---

## Variables

All variables are documented in `pipeline-variables.md`, including where to find each value in the Confluent Cloud console and what permissions the service account needs.

For CI/CD, inject these as pipeline secrets/environment variables. The scripts also support a local `config.env` file (see `local-testing.md`).

| Variable | Description |
|---|---|
| `CONFLUENT_API_KEY` | **Global**-scoped Cloud API key for the service account (must be Global — Flink region or Cluster scoped keys will not work) |
| `CONFLUENT_API_SECRET` | Secret for the API key |
| `CONFLUENT_ORG_ID` | Confluent organisation ID |
| `CONFLUENT_ENVIRONMENT_ID` | Confluent environment ID (e.g. `env-abc123`) |
| `CONFLUENT_COMPUTE_POOL_ID` | Flink compute pool ID (e.g. `lfcp-abc123`) |
| `CONFLUENT_CLOUD_PROVIDER` | Cloud provider — `aws`, `azure`, or `gcp` |
| `CONFLUENT_CLOUD_REGION` | Cloud region (e.g. `us-east-2`) |
| `FLINK_REST_ENDPOINT` | Flink REST endpoint (e.g. `https://flink.us-east-2.aws.confluent.cloud`) |
| `CONFLUENT_FLINK_CATALOG` | Confluent environment name as it appears in Flink (e.g. `default`) |
| `CONFLUENT_FLINK_DATABASE` | Kafka cluster name used as the Flink database |
| `UDF_JAR_FILE` | Filename of the built JAR inside `target/` (e.g. `workday-data-conversion-udf-1.0.0-shaded.jar`) |
| `UDF_ARTIFACT_NAME` | Name of the artifact in Confluent Cloud (e.g. `workday-udf`) |
| `UDF_CLASS_NAME` | Fully-qualified Java class name of the UDF (e.g. `com.example.MyUDF`) |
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

Uploads the JAR to Confluent Cloud as a named, versioned artifact using a three-step REST API flow. The artifact ID is written to `.artifact_id` for use by script `03`.

**Step 1 — Request a pre-signed upload URL:**
```
POST https://api.confluent.cloud/artifact/v1/presigned-upload-url
```
```json
{ "content_format": "JAR", "cloud": "<provider>", "region": "<region>", "environment": "<env-id>" }
```
Response contains `upload_id`, `upload_url`, and S3 form fields.

**Step 2 — Upload the JAR to object storage:**
```
POST <upload_url>   (S3 — no Confluent credentials needed, auth is in the form fields)
```
Form fields from the presigned response are passed as `-F` parameters along with the JAR file.

**Step 3 — Register the artifact in Confluent Cloud:**
```
POST https://api.confluent.cloud/artifact/v1/flink-artifacts?cloud=<provider>&region=<region>&environment=<env-id>
```
```json
{
  "display_name": "<UDF_ARTIFACT_NAME>", "class": "<UDF_CLASS_NAME>",
  "content_format": "JAR", "runtime_language": "JAVA",
  "upload_source": { "location": "PRESIGNED_URL_LOCATION", "upload_id": "<upload_id>" }
}
```
Response contains the artifact `id`, which is saved to `.artifact_id`.

---

### 02 — Drop function (`02_drop_function.sh`)

Removes the existing `workdayeoidataconversion` function from the Flink catalog. Safe to run even if the function does not exist (`IF EXISTS`). Must run before creating the new one — Confluent does not support replacing a function in-place.

Uses the Confluent Flink REST API to submit the DDL statement and polls until it reaches `COMPLETED`.

**REST API call:**
```
POST <FLINK_REST_ENDPOINT>/sql/v1/organizations/<CONFLUENT_ORG_ID>/environments/<CONFLUENT_ENVIRONMENT_ID>/statements
```
```json
{
  "name": "drop-function-<timestamp>",
  "spec": {
    "statement": "DROP FUNCTION IF EXISTS `<CONFLUENT_FLINK_CATALOG>`.`<CONFLUENT_FLINK_DATABASE>`.workdayeoidataconversion;",
    "compute_pool_id": "<CONFLUENT_COMPUTE_POOL_ID>",
    "properties": {
      "sql.current-catalog": "<CONFLUENT_FLINK_CATALOG>",
      "sql.current-database": "<CONFLUENT_FLINK_DATABASE>"
    }
  }
}
```
The catalog and database are embedded as fully qualified identifiers directly in the SQL — Confluent Cloud's Flink API only accepts one statement per request so `USE CATALOG`/`USE DATABASE` cannot be prepended.

---

### 03 — Create function (`03_create_function.sh`)

Reads the artifact ID from `.artifact_id`, substitutes the `{{ARTIFACT_ID}}` placeholder in `sql/create_function.sql`, and registers the new UDF function via the Flink REST API. Polls until the statement reaches `COMPLETED`.

**REST API call:**
```
POST <FLINK_REST_ENDPOINT>/sql/v1/organizations/<CONFLUENT_ORG_ID>/environments/<CONFLUENT_ENVIRONMENT_ID>/statements
```
```json
{
  "name": "create-function-<timestamp>",
  "spec": {
    "statement": "CREATE FUNCTION IF NOT EXISTS `<CONFLUENT_FLINK_CATALOG>`.`<CONFLUENT_FLINK_DATABASE>`.workdayeoidataconversion AS '<UDF_CLASS_NAME>' LANGUAGE JAVA USING JAR 'confluent-artifact://<ARTIFACT_ID>';",
    "compute_pool_id": "<CONFLUENT_COMPUTE_POOL_ID>",
    "properties": {
      "sql.current-catalog": "<CONFLUENT_FLINK_CATALOG>",
      "sql.current-database": "<CONFLUENT_FLINK_DATABASE>"
    }
  }
}
```

---

### 04 — Stop statement (`04_stop_statement.sh`)

Deletes the running Flink statement by name using the Flink REST API. **Skipped in `first_deploy.sh`** since no statement is running yet.

**REST API call:**
```
DELETE <FLINK_REST_ENDPOINT>/sql/v1/organizations/<CONFLUENT_ORG_ID>/environments/<CONFLUENT_ENVIRONMENT_ID>/statements/<FLINK_STATEMENT_NAME>
```

---

### 05 — Restart statement (`05_restart_statement.sh`)

Polls the Flink REST API every 5 seconds (up to 2 minutes) until the deleted statement returns `404` (fully removed from Confluent's side), then re-submits the full streaming statement from `sql/transform_workday.sql`.

On first deploy the statement does not exist yet, so the poll exits immediately and the statement is created straight away.

**Poll:**
```
GET <FLINK_REST_ENDPOINT>/sql/v1/organizations/<CONFLUENT_ORG_ID>/environments/<CONFLUENT_ENVIRONMENT_ID>/statements/<FLINK_STATEMENT_NAME>
```
(repeat until HTTP 404)

**Create:**
```
POST <FLINK_REST_ENDPOINT>/sql/v1/organizations/<CONFLUENT_ORG_ID>/environments/<CONFLUENT_ENVIRONMENT_ID>/statements
```
```json
{
  "name": "<FLINK_STATEMENT_NAME>",
  "spec": {
    "statement": "<contents of transform_workday.sql>",
    "compute_pool_id": "<CONFLUENT_COMPUTE_POOL_ID>",
    "properties": {
      "sql.current-catalog": "<CONFLUENT_FLINK_CATALOG>",
      "sql.current-database": "<CONFLUENT_FLINK_DATABASE>"
    }
  }
}
```

---

## Important behaviours to know

**Artifact ID is dynamic.** Confluent assigns a new artifact ID on every upload. Script `01` captures it from the REST API response and writes it to `.artifact_id`. Script `03` reads it back to fill the `{{ARTIFACT_ID}}` placeholder in `create_function.sql`. The `.artifact_id` file is gitignored.

**Deletion propagation delay.** After deleting the Flink statement, Confluent takes a variable amount of time to fully remove it. The polling loop in script `05` exists to handle this — do not remove it or replace it with a fixed sleep.

**The function cannot be replaced in-place.** Confluent does not support `CREATE OR REPLACE FUNCTION`. The drop in step 02 must complete before the create in step 03 runs.

**The Flink statement must be restarted.** Updating the registered function is not enough — the running statement holds the old UDF class in memory and will not pick up the new JAR until it is stopped and re-submitted.

**DDL statements use timestamp-suffixed names.** Scripts `02` and `03` append `$(date +%s)` to the statement name (e.g. `drop-function-1781566174`) so re-runs never collide with a previous statement of the same name.

**Fully qualified SQL identifiers.** The Confluent Cloud Flink REST API only accepts one SQL statement per request — `USE CATALOG` and `USE DATABASE` cannot be prepended. Instead, `{{CATALOG}}` and `{{DATABASE}}` placeholders in the SQL files are substituted at deploy time so every table and function reference is fully qualified (e.g. `` `default`.`cluster_0`.`topic-name` ``).

**API key must be Global scope.** The artifact upload API (`api.confluent.cloud`) requires a Global Cloud API key. Flink region-scoped or Cluster-scoped keys return HTTP 401 on that endpoint. The same Global key also works for the Flink statement API. The SA additionally needs Kafka cluster ACLs (DeveloperRead/Write on topics, consumer groups, and transactional IDs) so Flink can resolve the Kafka cluster as a database — see `pipeline-variables.md` for details.

---

## Reference

- `deployment/pipeline-variables.md` — where to find each variable, SA permissions required
- `deployment/local-testing.md` — how to run the scripts manually for testing
- [Confluent Cloud — Create a Flink UDF](https://docs.confluent.io/cloud/current/flink/how-to-guides/create-udf.html)
- [Confluent Cloud — Create a Flink UDF (REST API)](https://docs.confluent.io/cloud/current/flink/how-to-guides/create-udf.html?category=rest-api#implement-a-user-defined-table-function-java-only)
