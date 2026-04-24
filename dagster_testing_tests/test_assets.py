import tempfile
from pathlib import Path
from unittest.mock import MagicMock

import pytest
from dagster import build_asset_context

from dagster_testing.assets import TextFileConfig, ingested_text, text_to_pdf
from dagster_testing.resources import DocumentDatabase


@pytest.fixture()
def tmp_txt_file(tmp_path):
    f = tmp_path / "hello.txt"
    f.write_text("Hello, world!\nThis is a test.")
    return f


@pytest.fixture()
def duckdb_resource(tmp_path):
    return DocumentDatabase(
        db_type="duckdb",
        duckdb_path=str(tmp_path / "test.duckdb"),
    )


def test_ingested_text_returns_stem(tmp_txt_file, duckdb_resource):
    ctx = build_asset_context()
    result = ingested_text(
        context=ctx,
        config=TextFileConfig(file_path=str(tmp_txt_file)),
        db=duckdb_resource,
    )
    assert result == "hello"


def test_ingested_text_upserts_row(tmp_txt_file, duckdb_resource):
    ctx = build_asset_context()
    ingested_text(
        context=ctx,
        config=TextFileConfig(file_path=str(tmp_txt_file)),
        db=duckdb_resource,
    )
    import duckdb

    with duckdb.connect(duckdb_resource.duckdb_path) as conn:
        rows = conn.execute("SELECT filename_stem, content FROM documents").fetchall()
    assert len(rows) == 1
    assert rows[0][0] == "hello"
    assert "Hello, world!" in rows[0][1]


def test_text_to_pdf_writes_file(tmp_path, duckdb_resource, monkeypatch):
    monkeypatch.setenv("OUTPUT_FOLDER", str(tmp_path / "outputs"))

    duckdb_resource.ensure_schema()
    duckdb_resource.upsert_document("hello", "/fake/path/hello.txt", "Hello, world!")

    import duckdb

    with duckdb.connect(duckdb_resource.duckdb_path) as conn:
        conn.execute("""
            CREATE VIEW IF NOT EXISTS documents_cleaned AS
            SELECT filename_stem, source_path, TRIM(content) AS content,
                   LENGTH(TRIM(content)) AS char_count, ingested_at
            FROM documents
        """)

    ctx = build_asset_context()
    output = text_to_pdf(context=ctx, ingested_text="hello", db=duckdb_resource)
    assert Path(output).exists()
    assert output.endswith(".pdf")
