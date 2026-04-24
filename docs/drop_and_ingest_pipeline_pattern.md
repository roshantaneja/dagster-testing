# Drop-and-Ingest Pipeline Pattern
## A Complete Reference for Dagster + dbt + DuckDB/Postgres Pipelines

This document describes the exact architecture of the `dagster-testing` project and provides a complete mental model and re-implementation guide for applying the same pattern to other pipelines (e.g., precinct mapping file ingestion, document processing, batch ETL).

---

## 1. What This Pattern Achieves

The core promise: **drop a file into a watched folder and walk away**. The pipeline detects it, stores it in a database, transforms it through dbt, and produces output — all automatically, idempotently, and with a full audit trail in the Dagster UI.

This is not a one-shot script. It is a continuously running system where:

- A **sensor** watches for new or changed files
- Each file gets exactly one **run** (deduplication by filename + mtime)
- Raw data is persisted to a **database** so it survives restarts
- **dbt** performs SQL-based transformation before downstream consumption
- A **Python asset** consumes the dbt output to produce final artifacts
- All state, logs, and lineage are visible in the **Dagster UI**

---

## 2. Repository Layout

```
dagster-testing/
├── dagster_testing/
│   ├── __init__.py
│   ├── assets.py          # Python assets: ingested_text, text_to_pdf
│   ├── dbt_assets.py      # dbt asset wrapper (dbt_documents)
│   ├── resources.py       # DocumentDatabase (DuckDB/Postgres unified resource)
│   ├── jobs.py            # text_to_pdf_job (asset selection)
│   ├── sensors.py         # text_file_sensor (folder watcher)
│   └── definitions.py     # Definitions entry point
├── dbt_project/
│   ├── dbt_project.yml    # dbt project config
│   ├── profiles.yml       # dev (DuckDB) + prod (Postgres) connection config
│   └── models/
│       ├── sources.yml    # declares raw.documents as a dbt source
│       └── documents_cleaned.sql  # transformation model
└── pyproject.toml         # package config + [tool.dagster] entry point
```

---

## 3. Conceptual Architecture: Three Layers

Every pipeline following this pattern has three layers:

```
LAYER 1: INGESTION
  File arrives on disk
  → Dagster sensor detects it
  → Run triggered
  → Python asset reads file, writes raw row to database

LAYER 2: TRANSFORMATION (dbt)
  dbt reads raw table
  → SQL model applies transformations
  → Cleaned/enriched table written back to same database

LAYER 3: OUTPUT
  Python asset queries the cleaned dbt table
  → Produces final artifact (PDF, API call, downstream table, report, etc.)
```

Each layer is represented by one or more **Dagster assets**. Dagster tracks dependencies between them and enforces execution order. The database is the handoff point between layers — Layer 1 writes to it, dbt transforms within it, Layer 3 reads from it.

---

## 4. Dagster Primitives: What Each One Does

Before diving into the code, here is a precise definition of each Dagster concept used and why it was chosen.

### 4.1 Asset (`@asset`)

An asset represents a **persistent piece of data** produced by code. Think of it as a function that produces something that matters — a database row, a file, a table. Dagster tracks when each asset was last materialized, what its upstream dependencies are, and whether it is stale.

Key property: **assets are identified by a key (usually the function name)**, and downstream assets declare dependencies on upstream assets by accepting them as function parameters or via `deps=`.

```python
@asset(group_name="text_pipeline")
def ingested_text(...) -> str:
    # produces the filename_stem as output
    # Dagster stores this output and passes it to downstream assets
    return file_path.stem
```

### 4.2 Config (`Config`)

A Dagster `Config` class declares **per-run parameters** for an asset. Unlike resources (which are global), config is different for every run. In this pipeline, `file_path` is config because each run processes a different file.

```python
class TextFileConfig(Config):
    file_path: str

@asset
def ingested_text(config: TextFileConfig, ...) -> str:
    file_path = Path(config.file_path)
    ...
```

When the sensor triggers a run, it sets this config via `run_config`. The config is passed to the asset at execution time by Dagster's runtime.

### 4.3 Resource (`ConfigurableResource`)

A resource is a **shared, injectable dependency** — typically a database connection, API client, or file system handle. Resources are configured once in `Definitions` and injected into any asset that declares them as parameters.

Resources are declared as typed parameters on the asset function. Dagster matches the parameter name to the resource key registered in `Definitions`:

```python
# Asset declares it needs a resource named "db"
@asset
def ingested_text(db: DocumentDatabase, ...) -> str:
    db.upsert_document(...)

# Definitions registers "db"
defs = Definitions(
    resources={"db": DocumentDatabase(...)}
)
```

### 4.4 Sensor (`@sensor`)

A sensor is a function that **runs on a schedule** (here: every 10 seconds) and decides whether to trigger job runs. It returns either:
- A list of `RunRequest` objects (one per file to process)
- A `SkipReason` (nothing to do)

The critical mechanism is the **`run_key`**: a unique string per `RunRequest`. Dagster remembers every `run_key` it has seen for a sensor. If the same `run_key` is returned again on a future sensor tick, Dagster silently ignores it — no duplicate run is created.

This is how "drop and walk away" works: the sensor keeps seeing the same files, but only triggers runs for keys it hasn't seen before.

### 4.5 Job (`define_asset_job`)

A job is a **named, executable unit** that materializes a specific selection of assets. It defines the boundary of what runs together in one execution. In this pipeline, all assets (`AssetSelection.all()`) are selected, so one sensor trigger produces one run that executes all three asset materializations sequentially.

### 4.6 `@dbt_assets`

This decorator from `dagster-dbt` wraps a dbt invocation as a Dagster asset. Each dbt model in the project becomes a **separate Dagster asset** with its own key (matching the model name), its own materialization record, and its own upstream/downstream relationships. The function body is just `yield from dbt.cli(["run"], ...).stream()` — dagster-dbt translates dbt's log output into Dagster events.

---

## 5. The Sensor: Deduplication Deep Dive

```python
# dagster_testing/sensors.py

@sensor(job=text_to_pdf_job, minimum_interval_seconds=10)
def text_file_sensor(context: SensorEvaluationContext):
    data_folder = os.getenv("DATA_FOLDER", "data")

    if not os.path.isdir(data_folder):
        return SkipReason(f"Data folder '{data_folder}' does not exist")

    run_requests = []
    for file_path in sorted(Path(data_folder).glob("*.txt")):
        mtime = file_path.stat().st_mtime
        run_key = f"{file_path.name}_{mtime}"          # <-- key insight
        run_requests.append(
            RunRequest(
                run_key=run_key,
                run_config={
                    "ops": {
                        "ingested_text": {
                            "config": {"file_path": str(file_path.resolve())}
                        }
                    }
                },
                tags={"source_file": file_path.name},
            )
        )

    if not run_requests:
        return SkipReason("No .txt files found in data folder")

    return run_requests
```

**The `run_key` formula: `{filename}_{mtime}`**

This is the deduplication mechanism. Breaking it down:

- `file_path.name` is e.g. `report_q3.txt`
- `file_path.stat().st_mtime` is the Unix timestamp of the last file modification (e.g. `1714012345.123`)
- Combined: `report_q3.txt_1714012345.123`

Dagster persists a set of all `run_key` values that have already produced a run for this sensor. On the next tick, it only calls `RunRequest` for keys that are **not** in that set.

**Consequences of this formula:**

| Scenario | What happens |
|---|---|
| File is dropped for the first time | New `run_key` → run triggered |
| File is untouched on next sensor tick | Same `run_key` → silently skipped |
| File is overwritten with new content | New `mtime` → new `run_key` → new run triggered |
| File is deleted and re-added with same content | If mtime differs → new run; if mtime same → no run |
| File is renamed | Old name disappears, new name is a new key → new run |

**The `run_config` structure:**

```python
run_config={
    "ops": {
        "ingested_text": {
            "config": {"file_path": str(file_path.resolve())}
        }
    }
}
```

This is how the sensor passes the file path to the `ingested_text` asset at execution time. The outer key `"ops"` is Dagster's internal naming for asset compute functions. `"ingested_text"` must match the asset function name exactly. `"config"` contains the fields of the `TextFileConfig` class. `file_path.resolve()` converts to absolute path — this is important because dbt and Dagster may have different working directories.

**The `tags` field:**

```python
tags={"source_file": file_path.name}
```

Tags are optional metadata attached to a run. They appear in the Dagster UI and can be used to filter run history. This tag makes it easy to search "all runs that processed `report_q3.txt`".

---

## 6. Layer 1: The Ingestion Asset

```python
# dagster_testing/assets.py

@asset(group_name="text_pipeline")
def ingested_text(
    context: AssetExecutionContext,
    config: TextFileConfig,
    db: DocumentDatabase,
) -> str:
    file_path = Path(config.file_path)
    context.log.info(f"Reading: {file_path}")
    content = file_path.read_text(encoding="utf-8")
    context.log.info(f"Read {len(content)} chars from {file_path.name}")
    db.ensure_schema()
    db.upsert_document(file_path.stem, str(file_path), content)
    context.log.info(f"Stored '{file_path.stem}' in documents table")
    return file_path.stem
```

**What it does:**
1. Reads the file at the absolute path specified in `config`
2. Calls `db.ensure_schema()` — creates the `documents` table if it does not exist (idempotent)
3. Calls `db.upsert_document()` — inserts a new row or updates if the `filename_stem` already exists
4. Returns `file_path.stem` (the filename without extension, e.g. `report_q3`)

**Why it returns `filename_stem` instead of the full content:**

In the original version of this pipeline, `ingested_text` returned the full content as a dict and passed it in-memory to `text_to_pdf`. After introducing dbt, the data lives in the database — the only thing downstream assets need to identify which row to read is the key. By returning just the `filename_stem`, we keep the in-memory data transfer minimal and force all data-at-rest to flow through the database.

This return value is stored by Dagster and automatically passed to any downstream asset that declares `ingested_text` as a parameter.

**Why `upsert` instead of `insert`:**

If a file is modified and triggers a new run, the same `filename_stem` would already exist in the table. `ON CONFLICT ... DO UPDATE` ensures we update the existing row rather than failing with a duplicate key error.

---

## 7. The Resource: Unified DuckDB/Postgres Interface

```python
# dagster_testing/resources.py

class DocumentDatabase(ConfigurableResource):
    db_type: str = "duckdb"
    duckdb_path: str = "data/dagster_testing.duckdb"
    postgres_host: str = "localhost"
    postgres_port: int = 5432
    postgres_user: str = ""
    postgres_password: str = ""
    postgres_dbname: str = "dagster_testing"

    def ensure_schema(self) -> None: ...
    def upsert_document(self, filename_stem, source_path, content) -> None: ...
    def fetch_cleaned_document(self, filename_stem) -> dict | None: ...
    def _pg_dsn(self) -> str: ...
```

**Design decisions:**

The resource exposes **domain-level methods** (`upsert_document`, `fetch_cleaned_document`), not raw SQL or connection objects. This is intentional: assets should not know or care whether they are talking to DuckDB or Postgres. The resource hides the differences in:

- Placeholder syntax: DuckDB uses `?`, psycopg2 uses `%s`
- `UPSERT` syntax: DuckDB uses `ON CONFLICT ... DO UPDATE SET ... ingested_at = now()`, Postgres uses the same but `CURRENT_TIMESTAMP` works
- Cursor handling: DuckDB executes directly on the connection, psycopg2 requires a cursor
- Result rows: DuckDB returns tuples, psycopg2 can return `RealDictCursor` rows

**Why not `dagster-duckdb`'s built-in `DuckDBResource`?**

`dagster-duckdb` provides a `DuckDBResource` that manages a pooled connection. It is great if you only need DuckDB. Here, we need to switch between DuckDB and Postgres via an environment variable, so a custom unified resource is simpler than managing two separate resource types and conditional injection logic in `Definitions`.

**Schema creation is idempotent:**

`ensure_schema()` uses `CREATE TABLE IF NOT EXISTS`. Calling it on every `ingested_text` run is safe and eliminates any "did the table get created yet?" bootstrapping problem. For new deployments, the table is created on the first run automatically.

**Connection-per-operation pattern:**

Each method opens and closes its own connection. This is intentional for a sequential pipeline: operations don't overlap, so there is no benefit to a persistent connection, and the per-operation pattern avoids any connection state leakage between runs.

---

## 8. Layer 2: dbt Integration

### 8.1 The dbt Project

```
dbt_project/
├── dbt_project.yml     # project-level config
├── profiles.yml        # database connection config
└── models/
    ├── sources.yml     # declares what tables dbt reads from
    └── documents_cleaned.sql  # the transformation
```

**`dbt_project.yml`:**
```yaml
name: 'dagster_testing'
version: '1.0.0'
config-version: 2
profile: 'dagster_testing'
model-paths: ["models"]
target-path: "target"
clean-targets: ["target", "dbt_packages"]
models:
  dagster_testing:
    +materialized: table
```

The `profile: 'dagster_testing'` line links to the entry in `profiles.yml`. `+materialized: table` means every model is materialized as a physical table (not a view). This matters for `text_to_pdf` — it reads from the table after dbt runs, so the data must actually be written to disk.

**`profiles.yml`:**
```yaml
dagster_testing:
  target: "{{ env_var('DBT_TARGET', 'dev') }}"
  outputs:
    dev:
      type: duckdb
      path: "{{ env_var('DUCKDB_PATH', '../data/dagster_testing.duckdb') }}"
      schema: main
      threads: 4
    prod:
      type: postgres
      host: "{{ env_var('POSTGRES_HOST', 'localhost') }}"
      port: "{{ env_var('POSTGRES_PORT', '5432') | int }}"
      user: "{{ env_var('POSTGRES_USER') }}"
      password: "{{ env_var('POSTGRES_PASSWORD') }}"
      dbname: "{{ env_var('POSTGRES_DB', 'dagster_testing') }}"
      schema: public
      threads: 4
```

**Critical path detail — why `../data/...` not `data/...`:**

dbt runs from inside `dbt_project/`. When `DbtCliResource` runs `dbt run`, the current working directory is `dbt_project/`. So a relative path `data/dagster_testing.duckdb` would resolve to `dbt_project/data/dagster_testing.duckdb`, which does not exist. The `../` prefix navigates up one level to the workspace root where `data/` actually lives.

The Dagster `DocumentDatabase` resource, by contrast, runs with the Dagster working directory as the cwd (the project root), so `data/dagster_testing.duckdb` resolves correctly there.

**Rule:** If you ever set `DUCKDB_PATH` as an environment variable, always use an **absolute path** (e.g. `/workspaces/my-project/data/my.duckdb`) so it resolves correctly from both the Dagster working directory and the dbt working directory.

### 8.2 The Source Declaration

```yaml
# dbt_project/models/sources.yml

sources:
  - name: raw
    schema: "{{ 'main' if target.type == 'duckdb' else 'public' }}"
    tables:
      - name: documents
        meta:
          dagster:
            asset_key: ["ingested_text"]
```

This file does two things:

**1. Tells dbt where to find its input data.**
The source named `raw` with table `documents` tells dbt to look for a table called `documents` in the `main` schema (DuckDB) or `public` schema (Postgres). This table is created and written by the `ingested_text` Dagster asset. In the SQL model, you reference it as `{{ source('raw', 'documents') }}`.

**2. Links the dbt source to a Dagster asset.**
The `meta.dagster.asset_key: ["ingested_text"]` annotation tells `dagster-dbt` that this source is produced by the Dagster asset with key `ingested_text`. This causes `dagster-dbt` to automatically wire `ingested_text` as an upstream dependency of all dbt models that use this source. The result appears in the Dagster UI as a lineage edge: `ingested_text → documents_cleaned`.

### 8.3 The Transformation Model

```sql
-- dbt_project/models/documents_cleaned.sql

{{ config(materialized='table') }}

SELECT
    filename_stem,
    source_path,
    TRIM(content)         AS content,
    LENGTH(TRIM(content)) AS char_count,
    ingested_at
FROM {{ source('raw', 'documents') }}
```

This model reads every row from `raw.documents` and produces `documents_cleaned` with:
- `content` trimmed of leading/trailing whitespace
- A new `char_count` column derived from the cleaned content

`{{ source('raw', 'documents') }}` is a dbt Jinja reference that resolves to the fully-qualified table name at runtime (`main.documents` for DuckDB, `public.documents` for Postgres).

`{{ config(materialized='table') }}` overrides the project-level default to explicitly confirm this model writes a table. For the downstream Python asset to read from it, it must be a table (not a view).

### 8.4 The dbt Asset Wrapper

```python
# dagster_testing/dbt_assets.py

DBT_PROJECT_DIR = Path(__file__).parent.parent / "dbt_project"
dbt_project = DbtProject(project_dir=DBT_PROJECT_DIR)
dbt_project.prepare_if_dev()

@dbt_assets(manifest=dbt_project.manifest_path)
def dbt_documents(context: AssetExecutionContext, dbt: DbtCliResource):
    yield from dbt.cli(["run"], context=context).stream()
```

**`DbtProject`** is a helper class from `dagster-dbt` that knows where the dbt project lives and where its compiled manifest is (`dbt_project/target/manifest.json`).

**`prepare_if_dev()`** runs `dbt parse` automatically when Dagster starts in dev mode (when the `DAGSTER_IS_DEV_CLI` environment variable is set, which `dagster dev` sets automatically). `dbt parse` reads all model files and produces `target/manifest.json` — a compiled representation of the project that `@dbt_assets` reads to know what assets exist. Without the manifest, `@dbt_assets` fails at import time. `prepare_if_dev()` ensures the manifest is always fresh when developing locally.

**`@dbt_assets(manifest=dbt_project.manifest_path)`** reads the manifest and creates one Dagster `AssetsDefinition` that, when materialized, runs `dbt run`. Each model in the manifest becomes a Dagster asset key (e.g. `documents_cleaned`). Upstream/downstream relationships declared in the manifest (including the `meta.dagster.asset_key` annotation in `sources.yml`) become Dagster asset dependency edges.

**`yield from dbt.cli(["run"], context=context).stream()`** is the actual execution. It:
1. Spawns `dbt run --select fqn:*` as a subprocess
2. Streams dbt's structured log output
3. Translates dbt events into Dagster events (asset materializations, log messages, failures)
4. Yields them to Dagster's execution engine

---

## 9. Layer 3: The Output Asset

```python
# dagster_testing/assets.py

@asset(group_name="text_pipeline", deps=[AssetKey("documents_cleaned")])
def text_to_pdf(
    context: AssetExecutionContext,
    ingested_text: str,
    db: DocumentDatabase,
) -> str:
    doc_data = db.fetch_cleaned_document(ingested_text)
    if doc_data is None:
        raise ValueError(f"No cleaned document found for '{ingested_text}'")
    # ... PDF generation ...
    return output_path
```

**Two dependency declarations, two purposes:**

`ingested_text: str` as a parameter declares a **data dependency** — Dagster passes the string output of `ingested_text` into this function. It also enforces ordering: `ingested_text` runs before `text_to_pdf`.

`deps=[AssetKey("documents_cleaned")]` declares an **ordering dependency without data transfer** — it tells Dagster "run `documents_cleaned` (dbt) before `text_to_pdf`", but `text_to_pdf` does not receive `documents_cleaned`'s output as a function argument. The data comes from the database instead.

**Why not pass `documents_cleaned` output as a parameter?**

The `dbt_documents` asset (the `@dbt_assets` wrapper) produces multiple assets at once — one per dbt model. Its output is not a Python object you can pass around; it is data in the database. The `deps=` pattern is exactly for this situation: "I need this upstream thing to have run, but I'll get the data myself via the resource."

**The combined dependency graph looks like this:**

```
ingested_text ──(str output)──────────────────────────────────────► text_to_pdf
     │                                                                    ▲
     └──(meta.dagster.asset_key in sources.yml)──► documents_cleaned ────┘
                                                     (deps=[...])
```

Dagster's scheduler sees that `text_to_pdf` needs both `ingested_text` and `documents_cleaned`, and that `documents_cleaned` needs `ingested_text`, so the execution order is unambiguous: `ingested_text` → `documents_cleaned` → `text_to_pdf`.

---

## 10. The Job and Definitions: Wiring It All Together

### 10.1 The Job

```python
# dagster_testing/jobs.py

text_to_pdf_job = define_asset_job(
    name="text_to_pdf_job",
    selection=AssetSelection.all(),
)
```

`AssetSelection.all()` selects every asset in the code location. For a single-pipeline project this is fine. For multi-pipeline projects, you would use a narrower selection (see Section 13).

### 10.2 Definitions

```python
# dagster_testing/definitions.py

python_assets = load_assets_from_modules([assets])

defs = Definitions(
    assets=[*python_assets, dbt_documents],
    jobs=[text_to_pdf_job],
    sensors=[text_file_sensor],
    resources={
        "db": DocumentDatabase(
            db_type=os.getenv("DB_TYPE", "duckdb"),
            duckdb_path=os.getenv("DUCKDB_PATH", "data/dagster_testing.duckdb"),
            postgres_host=os.getenv("POSTGRES_HOST", "localhost"),
            postgres_port=int(os.getenv("POSTGRES_PORT", "5432")),
            postgres_user=os.getenv("POSTGRES_USER", ""),
            postgres_password=os.getenv("POSTGRES_PASSWORD", ""),
            postgres_dbname=os.getenv("POSTGRES_DB", "dagster_testing"),
        ),
        "dbt": DbtCliResource(
            project_dir=str(Path(__file__).parent.parent / "dbt_project"),
            profiles_dir=str(Path(__file__).parent.parent / "dbt_project"),
        ),
    },
)
```

**`load_assets_from_modules([assets])`** scans the `assets` module and collects all objects decorated with `@asset`. It does **not** collect `@dbt_assets` functions — those are added separately as `dbt_documents`.

**Resources are registered by string key.** `"db"` and `"dbt"` are the keys. Any asset function that declares a parameter named `db: DocumentDatabase` or `dbt: DbtCliResource` will receive the corresponding resource at execution time. The name match is how Dagster knows which resource to inject.

**`profiles_dir` must be set explicitly.** By default, dbt looks for `profiles.yml` in `~/.dbt/`. Setting `profiles_dir` to the `dbt_project/` directory tells dbt to use the project-local `profiles.yml` instead. Without this, the pipeline would fail unless the user has a global `~/.dbt/profiles.yml`.

**`pyproject.toml` entry point:**
```toml
[tool.dagster]
module_name = "dagster_testing.definitions"
code_location_name = "dagster_testing"
```

This tells `dagster dev` (and Dagster Cloud) where to find the `Definitions` object. It must point to the module containing the `defs = Definitions(...)` assignment.

---

## 11. Full Execution Trace: One File, Start to Finish

Here is exactly what happens when you drop `report_q3.txt` into `data/`:

1. **Sensor tick** (every 10 seconds): `text_file_sensor` calls `Path("data").glob("*.txt")`, finds `report_q3.txt`, computes `run_key = "report_q3.txt_1714012345.123"`, checks Dagster's cursor storage — key not seen before — emits `RunRequest` with `run_config={"ops": {"ingested_text": {"config": {"file_path": "/workspaces/dagster-testing/data/report_q3.txt"}}}}`.

2. **Run starts**: Dagster creates a new run record. The run is assigned a UUID. The job `text_to_pdf_job` is used to determine which assets to materialize and in what order.

3. **Step 1 — `ingested_text`**: Dagster calls the function with `config.file_path = "/workspaces/.../report_q3.txt"` and `db = DocumentDatabase(...)`. The asset reads the file, calls `db.ensure_schema()` (no-op if table exists), calls `db.upsert_document("report_q3", "/workspaces/.../report_q3.txt", "...content...")`, logs to the Dagster compute log, and returns `"report_q3"`. Dagster stores `"report_q3"` as the output of this asset materialization.

4. **Step 2 — `dbt_documents` / `documents_cleaned`**: Dagster calls `dbt_documents`. The function body spawns a subprocess: `dbt run --select fqn:*`. dbt reads `profiles.yml`, connects to `data/dagster_testing.duckdb`, reads from `main.documents`, executes the `documents_cleaned.sql` SELECT, and writes the result to `main.documents_cleaned`. dbt's structured JSON logs are streamed back and translated to Dagster events. The `documents_cleaned` Dagster asset is recorded as materialized.

5. **Step 3 — `text_to_pdf`**: Dagster calls the function with `ingested_text = "report_q3"` (the stored output from Step 1) and `db = DocumentDatabase(...)`. The function calls `db.fetch_cleaned_document("report_q3")`, which runs `SELECT ... FROM documents_cleaned WHERE filename_stem = 'report_q3'` and returns a dict. ReportLab generates `outputs/report_q3.pdf`. The asset returns the output path.

6. **Run completes**: All three steps show green in the Dagster UI. The run is recorded with its start time, duration, logs, and asset materialization events.

7. **Next sensor tick**: `run_key = "report_q3.txt_1714012345.123"` is already in the cursor. No run is triggered.

---

## 12. Environment Variable Reference

| Variable | Used by | Default | Notes |
|---|---|---|---|
| `DATA_FOLDER` | sensor | `data` | Folder to watch for input files |
| `OUTPUT_FOLDER` | `text_to_pdf` asset | `outputs` | Where to write output artifacts |
| `DB_TYPE` | `DocumentDatabase` | `duckdb` | `duckdb` or `postgres` |
| `DUCKDB_PATH` | `DocumentDatabase` + dbt `profiles.yml` | `data/dagster_testing.duckdb` (Dagster) / `../data/dagster_testing.duckdb` (dbt) | Use absolute path if setting manually |
| `DBT_TARGET` | dbt `profiles.yml` | `dev` | `dev` (DuckDB) or `prod` (Postgres) |
| `POSTGRES_HOST` | `DocumentDatabase` + dbt | `localhost` | |
| `POSTGRES_PORT` | `DocumentDatabase` + dbt | `5432` | |
| `POSTGRES_USER` | `DocumentDatabase` + dbt | *(empty)* | Required for Postgres |
| `POSTGRES_PASSWORD` | `DocumentDatabase` + dbt | *(empty)* | Required for Postgres |
| `POSTGRES_DB` | `DocumentDatabase` + dbt | `dagster_testing` | |
| `DAGSTER_IS_DEV_CLI` | `dbt_project.prepare_if_dev()` | *(set by `dagster dev`)* | Triggers `dbt parse` on startup |

---

## 13. Adapting This Pattern to Another Pipeline

### 13.1 Substitution Map

Every noun in this pipeline maps to a concept you replace:

| This pipeline | Your pipeline |
|---|---|
| `.txt` files | `.shp`, `.csv`, `.geojson`, `.parquet` files |
| `documents` table | `raw_precincts` table |
| `documents_cleaned` dbt model | `precincts_normalized` dbt model |
| `text_to_pdf` output asset | GeoJSON export, database load, API push |
| `filename_stem` as run key | precinct ID, district code, file hash |
| `text_file_sensor` | `shapefile_sensor` or `csv_sensor` |

### 13.2 Precinct Mapping File Example

Here is how the three-layer pattern translates directly:

**Layer 1 — Ingestion asset:**
```python
class PrecinctFileConfig(Config):
    file_path: str

@asset(group_name="precinct_pipeline")
def ingested_precinct(
    context: AssetExecutionContext,
    config: PrecinctFileConfig,
    db: PrecinctDatabase,
) -> str:
    file_path = Path(config.file_path)
    # parse shapefile, CSV, or GeoJSON into rows
    records = parse_precinct_file(file_path)
    db.ensure_schema()
    db.upsert_precincts(file_path.stem, records)
    return file_path.stem  # return the identifier for downstream
```

**Layer 1 — Table schema (in `PrecinctDatabase.ensure_schema`):**
```sql
CREATE TABLE IF NOT EXISTS raw_precincts (
    file_stem     VARCHAR NOT NULL,
    precinct_id   VARCHAR NOT NULL,
    district      VARCHAR,
    geometry_wkt  TEXT,
    source_path   VARCHAR,
    ingested_at   TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (file_stem, precinct_id)
)
```

**Layer 2 — dbt source declaration:**
```yaml
# models/sources.yml
sources:
  - name: raw
    schema: "{{ 'main' if target.type == 'duckdb' else 'public' }}"
    tables:
      - name: raw_precincts
        meta:
          dagster:
            asset_key: ["ingested_precinct"]
```

**Layer 2 — dbt transformation model:**
```sql
-- models/precincts_normalized.sql
{{ config(materialized='table') }}

SELECT
    file_stem,
    precinct_id,
    UPPER(TRIM(district))  AS district,
    geometry_wkt,
    ingested_at
FROM {{ source('raw', 'raw_precincts') }}
WHERE geometry_wkt IS NOT NULL
```

**Layer 3 — Output asset:**
```python
@asset(group_name="precinct_pipeline", deps=[AssetKey("precincts_normalized")])
def precinct_geojson_export(
    context: AssetExecutionContext,
    ingested_precinct: str,
    db: PrecinctDatabase,
) -> str:
    rows = db.fetch_normalized_precincts(ingested_precinct)
    output_path = f"outputs/{ingested_precinct}.geojson"
    write_geojson(rows, output_path)
    return output_path
```

**Sensor:**
```python
@sensor(job=precinct_job, minimum_interval_seconds=30)
def precinct_file_sensor(context: SensorEvaluationContext):
    data_folder = os.getenv("DATA_FOLDER", "data")
    run_requests = []
    for file_path in sorted(Path(data_folder).glob("*.shp")):  # or *.csv, *.geojson
        mtime = file_path.stat().st_mtime
        run_key = f"{file_path.name}_{mtime}"
        run_requests.append(RunRequest(
            run_key=run_key,
            run_config={
                "ops": {
                    "ingested_precinct": {
                        "config": {"file_path": str(file_path.resolve())}
                    }
                }
            },
            tags={"source_file": file_path.name},
        ))
    return run_requests or SkipReason("No files found")
```

---

## 14. Modularization Strategies

### 14.1 Multiple Independent Pipelines in One Dagster Deployment

If you have two file-watching pipelines (e.g., text files and precinct shapefiles), they can coexist in one Dagster deployment by using different groups and jobs:

```python
# definitions.py
from my_project import text_assets, precinct_assets
from my_project.dbt_text_assets import text_dbt_assets
from my_project.dbt_precinct_assets import precinct_dbt_assets

text_job = define_asset_job(
    "text_to_pdf_job",
    selection=AssetSelection.groups("text_pipeline")
)

precinct_job = define_asset_job(
    "precinct_export_job",
    selection=AssetSelection.groups("precinct_pipeline")
)

defs = Definitions(
    assets=[
        *load_assets_from_modules([text_assets]),
        *load_assets_from_modules([precinct_assets]),
        text_dbt_assets,
        precinct_dbt_assets,
    ],
    jobs=[text_job, precinct_job],
    sensors=[text_file_sensor, precinct_file_sensor],
    resources={"db": ..., "dbt": ...},
)
```

**Key rule:** Each sensor must be bound to its own job (`@sensor(job=precinct_job, ...)`). The group-based job selection ensures each sensor only triggers its own asset group.

### 14.2 Shared dbt Project vs Separate dbt Projects

**Shared dbt project (recommended when pipelines share a database):**
- One `dbt_project/` directory
- Models for all pipelines live under `models/`
- `sources.yml` has multiple source tables, each linked to its Dagster asset
- One `@dbt_assets` wrapper in one `dbt_assets.py`
- Trade-off: `dbt run` runs all models every time any pipeline triggers it

**Separate dbt projects (recommended when pipelines are independent):**
```
dbt_text/
  profiles.yml, models/documents_cleaned.sql
dbt_precincts/
  profiles.yml, models/precincts_normalized.sql
```

```python
# dbt_text_assets.py
text_dbt_project = DbtProject(project_dir=Path(__file__).parent.parent / "dbt_text")
text_dbt_project.prepare_if_dev()

@dbt_assets(manifest=text_dbt_project.manifest_path)
def text_dbt_assets(context, dbt: DbtCliResource):
    yield from dbt.cli(["run"], context=context).stream()

# dbt_precinct_assets.py
precinct_dbt_project = DbtProject(project_dir=Path(__file__).parent.parent / "dbt_precincts")
precinct_dbt_project.prepare_if_dev()

@dbt_assets(manifest=precinct_dbt_project.manifest_path)
def precinct_dbt_assets(context, dbt: DbtCliResource):
    yield from dbt.cli(["run"], context=context).stream()
```

Register both in `Definitions`:
```python
resources={
    "dbt_text": DbtCliResource(project_dir="dbt_text", profiles_dir="dbt_text"),
    "dbt_precincts": DbtCliResource(project_dir="dbt_precincts", profiles_dir="dbt_precincts"),
}
```

### 14.3 Running Only Affected Models

When the dbt project has many models, running `dbt run` (all models) on every file drop is wasteful. Run only the relevant model by name:

```python
@dbt_assets(manifest=dbt_project.manifest_path)
def dbt_documents(context: AssetExecutionContext, dbt: DbtCliResource):
    yield from dbt.cli(["run", "--select", "documents_cleaned"], context=context).stream()
```

Or select a model and all its downstream dependents:
```python
yield from dbt.cli(["run", "--select", "documents_cleaned+"], context=context).stream()
```

### 14.4 Incremental dbt Models (Append-Only Pipelines)

For pipelines where data accumulates and you don't want to reprocess all rows on every run, use dbt's `incremental` materialization:

```sql
-- models/documents_cleaned.sql
{{ config(materialized='incremental', unique_key='filename_stem') }}

SELECT
    filename_stem,
    source_path,
    TRIM(content)         AS content,
    LENGTH(TRIM(content)) AS char_count,
    ingested_at
FROM {{ source('raw', 'documents') }}

{% if is_incremental() %}
WHERE ingested_at > (SELECT MAX(ingested_at) FROM {{ this }})
{% endif %}
```

`is_incremental()` is false on the first run (full refresh) and true on subsequent runs. On subsequent runs, only rows with an `ingested_at` newer than the last run are processed. This dramatically improves performance for large accumulated tables.

### 14.5 Partitioned Assets

If your files represent distinct time periods (e.g., monthly precinct boundary updates), you can use Dagster partitions:

```python
from dagster import MonthlyPartitionsDefinition

monthly = MonthlyPartitionsDefinition(start_date="2024-01-01")

@asset(partitions_def=monthly, group_name="precinct_pipeline")
def ingested_precinct(context: AssetExecutionContext, config: PrecinctFileConfig, db: PrecinctDatabase) -> str:
    partition_date = context.partition_key  # e.g. "2024-03-01"
    ...
```

Partitioned assets let you backfill historical data, materialize specific time ranges, and track which partitions are stale.

### 14.6 Schedules Instead of Sensors

Sensors are reactive (fire when something changes). Schedules are time-based (fire at fixed intervals). For batch ETL where files arrive on a known schedule:

```python
from dagster import ScheduleDefinition

nightly_precinct_schedule = ScheduleDefinition(
    job=precinct_job,
    cron_schedule="0 2 * * *",  # 2am every day
)

defs = Definitions(
    ...
    schedules=[nightly_precinct_schedule],
)
```

You can use both: a sensor for reactive processing of ad-hoc drops, and a schedule for nightly batch runs.

---

## 15. Common Pitfalls and How to Avoid Them

### 15.1 `CURRENT_TIMESTAMP` in DuckDB `DO UPDATE SET`

DuckDB parses `CURRENT_TIMESTAMP` as a column name inside the `DO UPDATE SET` clause. Use `now()` instead:

```sql
-- Wrong (DuckDB):
ingested_at = CURRENT_TIMESTAMP
-- Right (DuckDB):
ingested_at = now()
-- Right (Postgres):
ingested_at = CURRENT_TIMESTAMP  -- works fine here
```

### 15.2 Manifest Does Not Exist on First Boot

`@dbt_assets(manifest=...)` reads the manifest at **import time**. If the manifest doesn't exist, Dagster fails to load entirely. `prepare_if_dev()` handles this automatically when `dagster dev` starts — but on the very first run in a new environment, you may need to run `dbt parse` manually before `dagster dev` if `prepare_if_dev()` hasn't run yet.

The safe bootstrap sequence for a new environment:
```bash
pip install -e ".[dev]"
cd dbt_project && dbt parse && cd ..
dagster dev
```

### 15.3 Relative Paths in `profiles.yml`

dbt always runs from inside the dbt project directory. Any relative path in `profiles.yml` is relative to that directory. The DuckDB file lives outside the dbt project, so the path must go up one level: `../data/my.duckdb`. If you use environment variables for the path, use absolute paths.

### 15.4 `run_key` Must Be Globally Unique for the Sensor

If two different files happen to have the same name and the same mtime (unlikely but possible), they would produce the same `run_key` and only one run would fire. For extra safety, include a hash of the file content:

```python
import hashlib
content_hash = hashlib.md5(file_path.read_bytes()).hexdigest()[:8]
run_key = f"{file_path.name}_{mtime}_{content_hash}"
```

### 15.5 `AssetSelection.all()` in Multi-Pipeline Deployments

`AssetSelection.all()` selects every asset in the entire Dagster deployment. If you have multiple pipelines, a sensor for Pipeline A would trigger Pipeline B's assets too. Always scope jobs to their asset group when sharing a deployment:

```python
text_job = define_asset_job("text_job", AssetSelection.groups("text_pipeline"))
precinct_job = define_asset_job("precinct_job", AssetSelection.groups("precinct_pipeline"))
```

### 15.6 `load_assets_from_modules` Does Not Collect `@dbt_assets`

`load_assets_from_modules` only collects `@asset`-decorated functions. `@dbt_assets` functions must be added to the `assets` list in `Definitions` manually:

```python
# Wrong — dbt_documents will be missing:
defs = Definitions(assets=load_assets_from_modules([assets, dbt_assets_module]))

# Right:
defs = Definitions(assets=[*load_assets_from_modules([assets]), dbt_documents])
```

---

## 16. Setup Checklist for a New Pipeline

Use this when starting a fresh implementation:

- [ ] `pip install dagster dagster-dbt dbt-duckdb dbt-postgres duckdb psycopg2-binary dagster-webserver`
- [ ] Create `dbt_project/` with `dbt_project.yml` and `profiles.yml`
- [ ] Set dbt profile `target` to `dev` (DuckDB) with path `../data/<project>.duckdb`
- [ ] Write `models/sources.yml` — declare source table, add `meta.dagster.asset_key`
- [ ] Write transformation SQL models
- [ ] Run `cd dbt_project && dbt parse` to generate manifest
- [ ] Write ingestion asset that: reads input, calls `db.ensure_schema()`, calls `db.upsert_*()`, returns the record key
- [ ] Write `@dbt_assets` wrapper — `DbtProject`, `prepare_if_dev()`, `yield from dbt.cli(["run"], ...).stream()`
- [ ] Write output asset with `deps=[AssetKey("<dbt_model_name>")]` and `<ingestion_key>: str` parameter
- [ ] Write `DocumentDatabase` (or equivalent) resource with `ensure_schema`, `upsert_*`, `fetch_*`
- [ ] Write sensor — `run_key = f"{filename}_{mtime}"`, `run_config` passes file path to ingestion asset
- [ ] Write job — scoped to the pipeline's asset group
- [ ] Wire `Definitions` — `[*python_assets, dbt_assets]`, resources `"db"` and `"dbt"` with `profiles_dir` set
- [ ] Set `[tool.dagster] module_name` in `pyproject.toml`
- [ ] Add `data/`, `outputs/`, `dbt_project/target/`, `*.duckdb` to `.gitignore`
- [ ] Run `dagster dev` and drop a test file

---

*This document was generated from the working `dagster-testing` implementation. All code examples are taken directly from the live codebase.*
