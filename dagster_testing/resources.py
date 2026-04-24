from __future__ import annotations

from dagster import ConfigurableResource

_CREATE_DOCUMENTS_TABLE = """
CREATE TABLE IF NOT EXISTS documents (
    filename_stem VARCHAR PRIMARY KEY,
    source_path   VARCHAR NOT NULL,
    content       TEXT    NOT NULL,
    ingested_at   TIMESTAMP DEFAULT CURRENT_TIMESTAMP
)
"""


class DocumentDatabase(ConfigurableResource):
    """Unified DB resource for DuckDB (dev) and Postgres (prod).

    Switch via DB_TYPE env var; defaults to 'duckdb'.
    """

    db_type: str = "duckdb"
    duckdb_path: str = "data/dagster_testing.duckdb"
    postgres_host: str = "localhost"
    postgres_port: int = 5432
    postgres_user: str = ""
    postgres_password: str = ""
    postgres_dbname: str = "dagster_testing"

    def ensure_schema(self) -> None:
        if self.db_type == "duckdb":
            import duckdb

            with duckdb.connect(self.duckdb_path) as conn:
                conn.execute(_CREATE_DOCUMENTS_TABLE)
        else:
            import psycopg2

            with psycopg2.connect(self._pg_dsn()) as conn:
                with conn.cursor() as cur:
                    cur.execute(_CREATE_DOCUMENTS_TABLE)

    def upsert_document(self, filename_stem: str, source_path: str, content: str) -> None:
        if self.db_type == "duckdb":
            import duckdb

            with duckdb.connect(self.duckdb_path) as conn:
                conn.execute(
                    """
                    INSERT INTO documents (filename_stem, source_path, content)
                    VALUES (?, ?, ?)
                    ON CONFLICT (filename_stem) DO UPDATE SET
                        source_path = excluded.source_path,
                        content     = excluded.content,
                        ingested_at = CURRENT_TIMESTAMP
                    """,
                    [filename_stem, source_path, content],
                )
        else:
            import psycopg2

            with psycopg2.connect(self._pg_dsn()) as conn:
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        INSERT INTO documents (filename_stem, source_path, content)
                        VALUES (%s, %s, %s)
                        ON CONFLICT (filename_stem) DO UPDATE SET
                            source_path = EXCLUDED.source_path,
                            content     = EXCLUDED.content,
                            ingested_at = CURRENT_TIMESTAMP
                        """,
                        (filename_stem, source_path, content),
                    )

    def fetch_cleaned_document(self, filename_stem: str) -> dict | None:
        if self.db_type == "duckdb":
            import duckdb

            with duckdb.connect(self.duckdb_path) as conn:
                row = conn.execute(
                    "SELECT filename_stem, source_path, content, char_count"
                    " FROM documents_cleaned WHERE filename_stem = ?",
                    [filename_stem],
                ).fetchone()
            if row is None:
                return None
            return {
                "filename_stem": row[0],
                "source_path": row[1],
                "content": row[2],
                "char_count": row[3],
            }
        else:
            import psycopg2
            import psycopg2.extras

            with psycopg2.connect(self._pg_dsn()) as conn:
                with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                    cur.execute(
                        "SELECT filename_stem, source_path, content, char_count"
                        " FROM documents_cleaned WHERE filename_stem = %s",
                        (filename_stem,),
                    )
                    row = cur.fetchone()
            return dict(row) if row else None

    def _pg_dsn(self) -> str:
        return (
            f"host={self.postgres_host} port={self.postgres_port} "
            f"user={self.postgres_user} password={self.postgres_password} "
            f"dbname={self.postgres_dbname}"
        )
