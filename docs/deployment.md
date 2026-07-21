# Deployment & CI/CD

## Current state: local, on demand

This pipeline is **not deployed to any cloud environment.** It runs on one
machine, invoked by hand, three scripts in sequence. Everything below the
"CI" section is a forward-looking plan, not something that runs today.

Running it locally:

```bash
pip install -r requirements.txt
export APIFY_API_TOKEN="..."
python ingest.py --pages 10
python transform.py
python load.py
```

Prerequisites: Python 3.9+ and a Java runtime (8/11/17) on `PATH` for
PySpark.

## CI (this part is real)

GitHub Actions (`.github/workflows/ci.yml`) runs on every push and PR to
`main`:

- `ruff check .` — lint
- `ruff format --check .` — formatting
- `pytest` — unit tests (`normalize.py` + `ingest.py`'s parser)

The test job installs only `apify-client`, not the full `requirements.txt` —
the tests don't touch Spark, so there's no need to install PySpark to run
them. There is no continuous *deployment*: nothing ships on merge because
there's no running service.

## How I would deploy this if productionized

A plan, to show the path — not implemented.

1. **Orchestration.** An Airflow/Dagster DAG `ingest → transform → load` on a
   schedule, with retries, so it runs unattended.
2. **Warehouse.** Swap the local SQLite file for managed Postgres or a
   lakehouse table; the schema and upsert logic are already portable
   (`docs/database-design.md`).
3. **Secrets.** The Apify token from the orchestrator's secret store, never
   committed. `.gitignore` already excludes `.env`.
4. **Storage.** Raw snapshots to object storage (S3/ADLS) instead of local
   `data/raw/`, preserving the immutable-raw property durably.
5. **Compute.** A real Spark cluster (e.g. Databricks) instead of `local[*]`
   for larger crawls.

Each step is a small delta from the current design, but none of it is done,
and the repo doesn't claim otherwise.
