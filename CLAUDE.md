# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Setup

Install the package in editable mode with dev dependencies:

```bash
pip install -e ".[dev]"
```

Environment variables are loaded from `.env` via `python-dotenv`. Key variables:
- `DATA_FOLDER` — directory to watch for `.txt` files (default: `data/`)
- `OUTPUT_FOLDER` — directory for generated PDFs (default: `outputs/`)

## Commands

```bash
# Start the Dagster UI + daemon (enables sensors/schedules)
dagster dev

# Run tests
pytest dagster_testing_tests

# Run a single test
pytest dagster_testing_tests/test_assets.py::test_name
```

The UI runs at http://localhost:3000.

## Architecture

This is a Dagster pipeline that converts `.txt` files into PDFs.

**Data flow:**
1. `text_file_sensor` (in `sensors.py`) polls `DATA_FOLDER` every 10 seconds for `.txt` files. Each file with a new mtime triggers a run of `text_to_pdf_job`.
2. `text_to_pdf_job` (in `jobs.py`) selects both assets in the `text_pipeline` group.
3. `ingested_text` asset reads a `.txt` file path from run config and returns its content as a dict.
4. `text_to_pdf` asset takes that dict and writes a PDF to `OUTPUT_FOLDER` using ReportLab.

**Entry point:** `dagster_testing/definitions.py` assembles all assets, jobs, and sensors into a `Definitions` object. The `[tool.dagster]` section in `pyproject.toml` points Dagster to this module as the code location.

**Run config shape** (used by the sensor when triggering runs):
```yaml
ops:
  ingested_text:
    config:
      file_path: "<absolute path to .txt file>"
```

## Dev Container

A devcontainer is configured in `.devcontainer/`. It binds the local `data/` directory into the container, forwards port 3000, and sets `DAGSTER_HOME=/root/.dagster_home` with SQLite storage. Build arg `PLATFORM: arm64` targets Apple Silicon.
