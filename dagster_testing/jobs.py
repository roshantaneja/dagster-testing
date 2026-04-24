from dagster import AssetSelection, define_asset_job

text_to_pdf_job = define_asset_job(
    name="text_to_pdf_job",
    selection=AssetSelection.groups("text_pipeline"),
)
