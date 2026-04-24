from dagster import AssetSelection, define_asset_job

text_to_pdf_job = define_asset_job(
    name="text_to_pdf_job",
    selection=AssetSelection.assets("ingested_text", "text_to_pdf"),
)
