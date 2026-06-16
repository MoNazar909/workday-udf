# Pipeline Variables Reference

Where to find each variable and what each SQL file is for.

---

## Where to find each variable

| Variable | Where to get it |
|---|---|
| `CONFLUENT_API_KEY` / `CONFLUENT_API_SECRET` | Confluent Cloud console → top-level **API Keys** (at the org level, not inside an environment or cluster) → **Add API Key** → select the service account → choose **Global** scope. The SA must have the following roles and ACLs: **FlinkAdmin** and **FlinkDeveloper** at the environment level (for artifact management and statement execution); **DeveloperRead/Write** ACLs on the Kafka topics, consumer groups, transactional IDs, and schema subjects that the Flink statements access — see the old SA's access list as a reference. A Flink region-scoped or Cluster-scoped key will not work — it must be **Global**. |
| `CONFLUENT_ORG_ID` | Confluent Cloud console → top-right menu → **Organization Settings** — the Organisation ID is shown on that page |
| `CONFLUENT_ENVIRONMENT_ID` | Confluent Cloud console → **Environments** → click the environment → the ID (e.g. `env-abc123`) is in the URL |
| `CONFLUENT_COMPUTE_POOL_ID` | Confluent Cloud console → **Flink** → **Compute Pools** → click the pool → ID is shown on the detail page (e.g. `lfcp-abc123`) |
| `CONFLUENT_CLOUD_PROVIDER` | Same compute pool detail page — shown as the cloud provider (e.g. `aws`) |
| `CONFLUENT_CLOUD_REGION` | Same compute pool detail page — shown as the region (e.g. `us-east-2`) |
| `FLINK_REST_ENDPOINT` | Confluent Cloud console → **Flink** → **Compute Pools** → click the pool → shown as the **Flink REST endpoint** (e.g. `https://flink.us-east-2.aws.confluent.cloud`). Use the private endpoint here when deploying inside a private network. |
| `CONFLUENT_FLINK_CATALOG` | The display name of your Confluent environment as it appears in the Flink SQL workspace (e.g. `default`). Visible in Confluent Cloud console → **Flink** → **SQL Workspace** → the catalog dropdown at the top. |
| `CONFLUENT_FLINK_DATABASE` | The name of the Kafka cluster the Flink statements run against — visible in **Flink** → **SQL Workspace** as the selected database |
| `UDF_ARTIFACT_NAME` | A name you choose — this is what the artifact will be called in Confluent Cloud (e.g. `workday-udf`). Use the same name on every deploy so artifacts are grouped together. |
| `UDF_CLASS_NAME` | The fully-qualified Java class name of the UDF entry point. Found in the Java source file — it is the class that implements `ScalarFunction`. Example: `com.standardinsurance.eoi.flink.udf.WorkdayEOIDataConversionUDF` |
| `FLINK_STATEMENT_NAME` | Confluent Cloud console → **Flink** → **Statements** — the name shown next to the running statement that calls `workdayeoidataconversion` |

---

## What each SQL file is for

**`drop_function.sql`**
Removes the existing `workdayeoidataconversion` function from the Flink catalog. Must run before creating the new one, since Confluent does not allow replacing a function in-place.

**`create_function.sql`**
Registers `workdayeoidataconversion` in the Flink catalog and points it at the newly uploaded JAR. The `{{ARTIFACT_ID}}` placeholder is filled in by `03_create_function.sh` at deploy time using the ID returned from the artifact upload.

**`transform_workday.sql`**
The long-running Flink streaming statement that reads from the Workday input topic, calls the UDF, and routes results to the success topic or DLQ. This is the statement that must be stopped and re-submitted on every deploy so it picks up the new UDF.
