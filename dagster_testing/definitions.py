import os
from pathlib import Path

from dagster import Definitions, load_assets_from_modules
from dagster_dbt import DbtCliResource

from dagster_testing import assets
from dagster_testing.dbt_assets import dbt_documents, dbt_project
from dagster_testing.jobs import text_to_pdf_job
from dagster_testing.resources import DocumentDatabase
from dagster_testing.sensors import text_file_sensor

dbt_project.prepare_if_dev()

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
