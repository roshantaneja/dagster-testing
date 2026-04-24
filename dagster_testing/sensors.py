import os
from pathlib import Path

from dagster import RunRequest, SensorEvaluationContext, SkipReason, sensor
from dotenv import load_dotenv

from dagster_testing.jobs import text_to_pdf_job

load_dotenv()


@sensor(job=text_to_pdf_job, minimum_interval_seconds=10)
def text_file_sensor(context: SensorEvaluationContext):
    data_folder = os.getenv("DATA_FOLDER", "data")

    if not os.path.isdir(data_folder):
        return SkipReason(f"Data folder '{data_folder}' does not exist")

    run_requests = []
    for file_path in sorted(Path(data_folder).glob("*.txt")):
        mtime = file_path.stat().st_mtime
        run_key = f"{file_path.name}_{mtime}"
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
