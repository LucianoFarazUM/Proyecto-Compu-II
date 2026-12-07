"""Conexión e inicialización del esquema Postgres (Fase 3, D2 y D8)."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import psycopg
from psycopg import Connection

SCHEMA_PATH = Path(__file__).with_name("schema.sql")


def connect(db_url: str, *, autocommit: bool = False) -> Connection[Any]:
    """Abre una conexión Postgres usando la URL resuelta por ``Settings``."""
    if not db_url:
        raise ValueError("db_url no puede estar vacío")
    if db_url.startswith("postgresql+psycopg://"):
        db_url = "postgresql://" + db_url.removeprefix("postgresql+psycopg://")
    return psycopg.connect(db_url, autocommit=autocommit)


def init_schema(conn: Connection[Any], *, schema_path: Path | None = None) -> None:
    """Aplica ``schema.sql`` de forma idempotente."""
    path = schema_path or SCHEMA_PATH
    sql = path.read_text(encoding="utf-8")

    with conn.cursor() as cur:
        cur.execute(sql)

    if not conn.autocommit:
        conn.commit()


__all__ = ["SCHEMA_PATH", "connect", "init_schema"]
