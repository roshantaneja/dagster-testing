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

Environment variables are loaded from `.env` via `python-dotenv`. Key variables:
- `DATA_FOLDER` — directory to watch for `.txt` files (default: `data/`)
- `OUTPUT_FOLDER` — directory for generated PDFs (default: `outputs/`)
- `DB_TYPE` — `duckdb` (default) or `postgres`
- `DUCKDB_PATH` — path to the DuckDB file (default: `data/dagster_testing.duckdb`)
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

# Run dbt models directly
cd dbt_project && dbt run
```

The UI runs at http://localhost:3000.

## Architecture

This is a Dagster pipeline that converts `.txt` files into PDFs, with dbt as the transformation layer.

**Data flow (per run):**
1. `text_file_sensor` (`sensors.py`) polls `DATA_FOLDER` every 10 seconds for `.txt` files. Each file with a new mtime triggers a run of `text_to_pdf_job`.
2. `text_to_pdf_job` (`jobs.py`) selects all assets in the `text_pipeline` group.
3. `ingested_text` asset reads the `.txt` file and upserts a row into the `documents` table, then returns the `filename_stem`.
4. dbt runs (`dbt_assets.py`) and transforms `documents` → `documents_cleaned` (trims whitespace, computes `char_count`).
5. `text_to_pdf` asset queries `documents_cleaned` for the specific file and writes a PDF to `OUTPUT_FOLDER` using ReportLab.

**Key modules:**
- `dagster_testing/assets.py` — `ingested_text` and `text_to_pdf` Dagster assets
- `dagster_testing/dbt_assets.py` — `@dbt_assets` wrapper; holds the `DbtProject` reference
- `dagster_testing/resources.py` — `DocumentDatabase` resource (DuckDB or Postgres, unified interface)
- `dagster_testing/definitions.py` — assembles all assets, jobs, sensors, and resources; calls `dbt_project.prepare_if_dev()` on startup
- `dbt_project/` — dbt project: `profiles.yml` (dev=DuckDB, prod=Postgres), `models/sources.yml`, `models/documents_cleaned.sql`

**Asset dependency graph:**
```
ingested_text → (dbt source) → documents_cleaned → (deps) → text_to_pdf
ingested_text → (parameter) ─────────────────────────────→ text_to_pdf
```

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

## Dev Container

A devcontainer is configured in `.devcontainer/`. It binds the local `data/` and `outputs/` directories into the container, forwards port 3000, and sets `DAGSTER_HOME=/root/.dagster_home` with SQLite storage. Build arg `PLATFORM: arm64` targets Apple Silicon.
