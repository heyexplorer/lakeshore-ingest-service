from pathlib import Path
from typing import Iterator

import psycopg
from psycopg.rows import dict_row

from app.config import settings

MIGRATIONS_DIR = Path(__file__).resolve().parent.parent / "migrations"


def get_connection() -> psycopg.Connection[dict]:
    return psycopg.connect(settings.database_url, row_factory=dict_row)


def db_dependency() -> Iterator[psycopg.Connection[dict]]:
    with get_connection() as conn:
        yield conn


def run_migrations() -> None:
    sql_files = sorted(MIGRATIONS_DIR.glob("*.sql"))
    with get_connection() as conn:
        with conn.cursor() as cur:
            for sql_file in sql_files:
                cur.execute(sql_file.read_text(encoding="utf-8"))
            # Ensure default tenants exist idempotently.
            cur.execute(
                """
                INSERT INTO tenants (tenant_id, name)
                VALUES
                    (%s, %s),
                    (%s, %s)
                ON CONFLICT (tenant_id) DO NOTHING
                """,
                ("lakeshore", "Lakeshore Health Partners", "tenant_b", "Second Plan (Isolation Demo)"),
            )
        conn.commit()


def check_db_ready() -> bool:
    try:
        with get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT 1")
                return cur.fetchone() is not None
    except Exception:
        return False
