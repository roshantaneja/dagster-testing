# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Setup

Install the package in editable mode with dev dependencies:

```bash
pip install -e ".[dev]"
```

Generate the dbt manifest (required once before starting Dagster, and after any model changes):

```bash
cd dbt_project && dbt parse
```

Create the `data/` and `outputs/` directories if they don't exist:

```bash
mkdir -p data outputs
```

Environment variables are loaded from `.env` via `python-dotenv`. Key variables:
- `DATA_FOLDER` — directory to watch for `.txt` files (default: `data/`)
- `OUTPUT_FOLDER` — directory for generated PDFs (default: `outputs/`)
- `DB_TYPE` — `duckdb` (default) or `postgres`
- `DUCKDB_PATH` — path to the DuckDB file (default: `data/dagster_testing.duckdb`). **Must be an absolute path if overriding** — relative paths resolve correctly for the Python side but dbt resolves them from `dbt_project/`, causing a mismatch.
- `DBT_TARGET` — dbt profile target: `dev` (DuckDB) or `prod` (Postgres)
- `POSTGRES_HOST`, `POSTGRES_PORT`, `POSTGRES_USER`, `POSTGRES_PASSWORD`, `POSTGRES_DB` — Postgres connection (only needed when `DB_TYPE=postgres`)

## Commands

```bash
# Start the Dagster UI + daemon (enables sensors/schedules)
dagster dev

# Run tests
pytest dagster_testing_tests

# Run a single test
pytest dagster_testing_tests/test_assets.py::test_name

# Re-parse dbt models (regenerates target/manifest.json)
cd dbt_project && dbt parse

# Run dbt models directly against dev (DuckDB)
cd dbt_project && dbt run

# Inspect the DuckDB file (install duckdb CLI separately if needed)
python -c "import duckdb; c = duckdb.connect('data/dagster_testing.duckdb'); print(c.execute('SELECT * FROM documents').fetchall())"
```

The UI runs at http://localhost:3000.

## Architecture

This is a Dagster pipeline that converts `.txt` files into PDFs, with dbt as the transformation layer.

**Data flow (per run):**
1. `text_file_sensor` (`sensors.py`) polls `DATA_FOLDER` every 10 seconds for `.txt` files. Each file with a new `mtime` triggers a run of `text_to_pdf_job`. Deduplication key: `{filename}_{mtime}`.
2. `text_to_pdf_job` (`jobs.py`) selects all assets (`AssetSelection.all()`).
3. `ingested_text` asset reads the `.txt` file and upserts a row into the `documents` table via `DocumentDatabase`, then returns the `filename_stem` string.
4. `dbt_documents` asset (via `@dbt_assets`) runs `dbt run`, transforming `documents` → `documents_cleaned` (trims whitespace, computes `char_count`).
5. `text_to_pdf` asset queries `documents_cleaned` for the specific file and writes a PDF to `OUTPUT_FOLDER` using ReportLab.

**Key modules:**
- `dagster_testing/assets.py` — `ingested_text` and `text_to_pdf` Dagster assets
- `dagster_testing/dbt_assets.py` — `@dbt_assets` wrapper; calls `prepare_if_dev()` **before** the decorator so the manifest exists at import time
- `dagster_testing/resources.py` — `DocumentDatabase` resource (DuckDB or Postgres, unified interface)
- `dagster_testing/jobs.py` — `text_to_pdf_job` using `AssetSelection.all()`
- `dagster_testing/sensors.py` — `text_file_sensor` polling for `.txt` files
- `dagster_testing/definitions.py` — assembles all assets, jobs, sensors, and resources; `dbt_documents` is added manually (not via `load_assets_from_modules`, which doesn't collect `@dbt_assets`)
- `dbt_project/` — dbt project: `profiles.yml` (dev=DuckDB, prod=Postgres), `models/sources.yml`, `models/documents_cleaned.sql`

**Asset dependency graph:**
```
ingested_text → (dbt source) → documents_cleaned → (deps=[AssetKey]) → text_to_pdf
ingested_text → (function parameter) ────────────────────────────────→ text_to_pdf
```
`text_to_pdf` receives `ingested_text` (the `filename_stem` string) as a function parameter for data, and declares `deps=[AssetKey("documents_cleaned")]` to enforce execution ordering after dbt runs.

**Run config shape** (used by the sensor):
```yaml
ops:
  ingested_text:
    config:
      file_path: "<absolute path to .txt file>"
```

**Database schemas:**
- Dev (DuckDB): both source and model land in the `main` schema (`main.documents`, `main.documents_cleaned`)
- Prod (Postgres): both land in the `public` schema

**DuckDB SQL quirks:**
- In `DO UPDATE SET` clauses, use `now()` not `CURRENT_TIMESTAMP` — DuckDB parses `CURRENT_TIMESTAMP` as a column name in that context.
- Use `?` as the placeholder for DuckDB (`duckdb` library), `%s` for psycopg2.

**dbt / Dagster integration notes:**
- `@dbt_assets` reads `manifest.json` at import time — run `dbt parse` before starting Dagster, or rely on `prepare_if_dev()` in `dbt_assets.py`.
- `prepare_if_dev()` must be called before the `@dbt_assets` decorator, not in `definitions.py`.
- `@dbt_assets` does not support `group_name`. Use `AssetSelection.all()` in jobs rather than group-scoped selection.
- `profiles_dir` on `DbtCliResource` must be set explicitly to `dbt_project/` so dbt doesn't fall back to `~/.dbt/profiles.yml`.
- The dbt source `meta.dagster.asset_key: ["ingested_text"]` in `sources.yml` wires the lineage automatically.
- dbt runs from the `dbt_project/` directory; the default `DUCKDB_PATH` in `profiles.yml` uses `../data/dagster_testing.duckdb` to account for this.

## Dev Container

A devcontainer is configured in `.devcontainer/`. It binds the local `data/` and `outputs/` directories into the container, forwards port 3000, and sets `DAGSTER_HOME=/root/.dagster_home` with SQLite storage. Build arg `PLATFORM: arm64` targets Apple Silicon.
