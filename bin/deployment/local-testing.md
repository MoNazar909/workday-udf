# Local Testing Guide

How to run the deployment scripts manually from your machine to test before handing off to DevOps.
Run all commands from the **root of the repo**, not from inside `deployment/scripts/`.

---

## Prerequisites

- **`jq`** — used by all scripts to build and parse JSON
  - Windows (Git Bash): download the binary directly into Git Bash:
    ```bash
    mkdir -p ~/bin
    curl -L -o ~/bin/jq.exe https://github.com/jqlang/jq/releases/latest/download/jq-windows-amd64.exe
    echo 'export PATH="$HOME/bin:$PATH"' >> ~/.bashrc
    source ~/.bashrc
    ```
  - macOS: `brew install jq`
  - Ubuntu/Debian: `sudo apt install jq`
- **`curl`** — pre-installed on most systems; verify with `curl --version`
- **On Windows:** run all scripts in **Git Bash** or **WSL** (not PowerShell)

Verify everything is in place before running:
```bash
jq --version
curl --version
```

---

## Setup

**Step 1 — Fill in `deployment/config.env`:**

Open `deployment/config.env` and fill in all the values.
See `deployment/pipeline-variables.md` for where to find each value in the Confluent Cloud console.
The scripts source this file automatically — no manual exports needed.

> **API key scope:** `CONFLUENT_API_KEY` must be a **Global**-scoped Cloud API key (created at the org level, not inside an environment or cluster). Flink region or Cluster scoped keys will fail on the artifact upload step with HTTP 401. See `pipeline-variables.md` for the required SA roles and Kafka ACLs.

**Step 2 — Build the JAR:**

```bash
mvn clean package
```

---

## Running the full deployment

**First-time setup** (no Flink statement is running yet):
```bash
bash deployment/scripts/first_deploy.sh
```

**Subsequent updates** (a statement is already running):
```bash
bash deployment/scripts/deploy.sh
```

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
