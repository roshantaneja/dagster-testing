# dagster-testing

A proof-of-concept Dagster pipeline that watches a folder for `.txt` files and converts them to PDFs, using dbt as the transformation layer and DuckDB (dev) or Postgres (prod) as the database.

## How it works

1. A **sensor** polls `data/` every 10 seconds for new or updated `.txt` files
2. Each file triggers a run: the text is read and upserted into a `documents` table
3. **dbt** transforms `documents` → `documents_cleaned` (trims whitespace, adds `char_count`)
4. The cleaned content is pulled back and written to `outputs/<filename>.pdf` via ReportLab

## Quickstart

```bash
# 1. Install dependencies
pip install -e ".[dev]"

# 2. Generate the dbt manifest (required before first run)
cd dbt_project && dbt parse && cd ..

# 3. Create data directories
mkdir -p data outputs

# 4. Start Dagster (UI + daemon)
dagster dev
```

Open http://localhost:3000, enable the `text_file_sensor`, then drop any `.txt` file into `data/`. A PDF will appear in `outputs/` within seconds.

## Configuration

Copy `.env.example` to `.env` (or set env vars directly):

| Variable | Default | Description |
|---|---|---|
| `DATA_FOLDER` | `data/` | Folder to watch for `.txt` files |
| `OUTPUT_FOLDER` | `outputs/` | Folder for generated PDFs |
| `DB_TYPE` | `duckdb` | `duckdb` or `postgres` |
| `DUCKDB_PATH` | `data/dagster_testing.duckdb` | DuckDB file path (use absolute path if overriding) |
| `DBT_TARGET` | `dev` | dbt profile target (`dev`=DuckDB, `prod`=Postgres) |
| `POSTGRES_HOST` | `localhost` | Postgres host (prod only) |
| `POSTGRES_PORT` | `5432` | Postgres port (prod only) |
| `POSTGRES_USER` | — | Postgres user (prod only) |
| `POSTGRES_PASSWORD` | — | Postgres password (prod only) |
| `POSTGRES_DB` | `dagster_testing` | Postgres database name (prod only) |

## Project structure

```
dagster_testing/
  assets.py        # ingested_text + text_to_pdf assets
  dbt_assets.py    # @dbt_assets wrapper (dbt_documents)
  resources.py     # DocumentDatabase (DuckDB/Postgres unified)
  jobs.py          # text_to_pdf_job
  sensors.py       # text_file_sensor
  definitions.py   # Definitions entry point

dbt_project/
  dbt_project.yml
  profiles.yml     # dev=DuckDB, prod=Postgres
  models/
    sources.yml           # links dbt source to ingested_text asset
    documents_cleaned.sql # trim + char_count transform
```

## Dev container

A devcontainer config is included in `.devcontainer/`. It mounts `data/` and `outputs/` from the host and forwards port 3000. Targets Apple Silicon (`arm64`).

## Running tests

```bash
pytest dagster_testing_tests
```
