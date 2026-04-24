from dagster import Definitions, load_assets_from_modules

from dagster_testing import assets
from dagster_testing.jobs import text_to_pdf_job
from dagster_testing.sensors import text_file_sensor

all_assets = load_assets_from_modules([assets])

defs = Definitions(
    assets=all_assets,
    jobs=[text_to_pdf_job],
    sensors=[text_file_sensor],
)