import html
import os
from pathlib import Path

from dagster import AssetExecutionContext, AssetKey, Config, asset
from dotenv import load_dotenv
from reportlab.lib.pagesizes import letter
from reportlab.lib.styles import getSampleStyleSheet
from reportlab.lib.units import inch
from reportlab.platypus import Paragraph, SimpleDocTemplate, Spacer

from dagster_testing.resources import DocumentDatabase

load_dotenv()


class TextFileConfig(Config):
    file_path: str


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


@asset(group_name="text_pipeline", deps=[AssetKey("documents_cleaned")])
def text_to_pdf(
    context: AssetExecutionContext,
    ingested_text: str,
    db: DocumentDatabase,
) -> str:
    output_folder = os.getenv("OUTPUT_FOLDER", "outputs")
    Path(output_folder).mkdir(parents=True, exist_ok=True)

    doc_data = db.fetch_cleaned_document(ingested_text)
    if doc_data is None:
        raise ValueError(f"No cleaned document found for '{ingested_text}'")

    output_path = str(Path(output_folder) / f"{doc_data['filename_stem']}.pdf")

    doc = SimpleDocTemplate(
        output_path,
        pagesize=letter,
        leftMargin=inch,
        rightMargin=inch,
        topMargin=inch,
        bottomMargin=inch,
    )
    styles = getSampleStyleSheet()
    story = [
        Paragraph(html.escape(doc_data["filename_stem"]), styles["Title"]),
        Spacer(1, 0.25 * inch),
    ]

    for line in doc_data["content"].split("\n"):
        if line.strip():
            story.append(Paragraph(html.escape(line), styles["Normal"]))
        else:
            story.append(Spacer(1, 0.1 * inch))

    doc.build(story)
    context.log.info(f"PDF written to: {output_path}")
    return output_path
