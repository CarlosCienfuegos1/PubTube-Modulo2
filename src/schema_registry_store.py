"""Persistencia del Schema Registry centralizado (US-B9a).

Provee almacenamiento en PostgreSQL (producción / Docker Compose) y en memoria
(pruebas unitarias rápidas sin dependencias externas).
"""

from __future__ import annotations

import os
from datetime import datetime, timezone
from threading import Lock
from typing import Any, Protocol

import psycopg
from dotenv import load_dotenv
from jsonschema import Draft202012Validator, SchemaError
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from schema_compatibility import (
    DEFAULT_COMPATIBILITY_MODE,
    SchemaCompatibilityError,
    check_compatibility,
    parse_compatibility_mode,
)

load_dotenv()


CREATE_TABLES_SQL = """
CREATE TABLE IF NOT EXISTS schema_registry_schemas (
    subject     TEXT NOT NULL,
    version     INTEGER NOT NULL,
    json_schema JSONB NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (subject, version)
);
CREATE INDEX IF NOT EXISTS idx_schema_registry_subject
    ON schema_registry_schemas (subject);

CREATE TABLE IF NOT EXISTS schema_registry_config (
    subject       TEXT PRIMARY KEY,
    compatibility TEXT NOT NULL DEFAULT 'BACKWARD',
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);
"""


def validate_json_schema_definition(schema: Any) -> dict[str, Any]:
    """Valida que el objeto entregado sea un JSON Schema Draft 2020-12 válido."""
    if not isinstance(schema, dict):
        raise ValueError("El esquema debe ser un objeto JSON válido.")
    try:
        Draft202012Validator.check_schema(schema)
    except SchemaError as exc:
        raise ValueError(f"JSON Schema inválido: {exc.message}") from exc
    return schema


class SchemaRegistryStore(Protocol):
    """Interfaz común de almacenamiento para el Schema Registry."""

    def init_db(self) -> None: ...

    def register_schema(self, subject: str, schema: dict[str, Any]) -> dict[str, Any]: ...

    def get_schema(
        self, subject: str, version: int | str = "latest"
    ) -> dict[str, Any] | None: ...

    def list_subjects(self) -> list[str]: ...

    def list_versions(self, subject: str) -> list[int]: ...

    def get_compatibility(self, subject: str) -> str: ...

    def set_compatibility(self, subject: str, mode: str) -> dict[str, Any]: ...


class InMemorySchemaRegistryStore:
    """Almacenamiento en memoria thread-safe para pruebas unitarias."""

    def __init__(self) -> None:
        self._lock = Lock()
        self._schemas: dict[str, dict[int, dict[str, Any]]] = {}
        self._configs: dict[str, str] = {}

    def init_db(self) -> None:
        return None

    def get_compatibility(self, subject: str) -> str:
        subject = subject.strip()
        with self._lock:
            return self._configs.get(subject, DEFAULT_COMPATIBILITY_MODE)

    def set_compatibility(self, subject: str, mode: str) -> dict[str, Any]:
        subject = subject.strip()
        if not subject:
            raise ValueError("El 'subject' no puede estar vacío.")
        parsed = parse_compatibility_mode(mode)
        with self._lock:
            self._configs[subject] = parsed.value
        return {"subject": subject, "compatibility": parsed.value}

    def register_schema(self, subject: str, schema: dict[str, Any]) -> dict[str, Any]:
        subject = subject.strip()
        if not subject:
            raise ValueError("El 'subject' no puede estar vacío.")
        validated_schema = validate_json_schema_definition(schema)

        with self._lock:
            versions = self._schemas.setdefault(subject, {})
            if versions:
                latest_version = max(versions.keys())
                mode = self._configs.get(subject, DEFAULT_COMPATIBILITY_MODE)
                result = check_compatibility(
                    previous_schema=versions[latest_version]["schema"],
                    new_schema=validated_schema,
                    mode=mode,
                )
                if not result.is_compatible:
                    raise SchemaCompatibilityError(result.mode, result.issues)
                next_version = latest_version + 1
            else:
                next_version = 1
            record = {
                "subject": subject,
                "version": next_version,
                "schema": validated_schema,
                "created_at": datetime.now(timezone.utc).isoformat(),
            }
            versions[next_version] = record
            return dict(record)

    def get_schema(
        self, subject: str, version: int | str = "latest"
    ) -> dict[str, Any] | None:
        subject = subject.strip()
        with self._lock:
            versions = self._schemas.get(subject)
            if not versions:
                return None
            if version == "latest":
                latest_version = max(versions.keys())
                return dict(versions[latest_version])
            try:
                version_int = int(version)
            except (TypeError, ValueError) as exc:
                raise ValueError("La versión debe ser un entero positivo o 'latest'.") from exc
            record = versions.get(version_int)
            return dict(record) if record is not None else None

    def list_subjects(self) -> list[str]:
        with self._lock:
            return sorted(self._schemas.keys())

    def list_versions(self, subject: str) -> list[int]:
        subject = subject.strip()
        with self._lock:
            versions = self._schemas.get(subject)
            if not versions:
                return []
            return sorted(versions.keys())


class PostgresSchemaRegistryStore:
    """Almacenamiento persistente en PostgreSQL para el Schema Registry."""

    def get_connection(self) -> psycopg.Connection:
        return psycopg.connect(
            host=os.getenv("POSTGRES_HOST", "localhost"),
            port=int(os.getenv("POSTGRES_PORT", "5432")),
            dbname=os.getenv("POSTGRES_DB", "pubtube_events"),
            user=os.getenv("POSTGRES_USER", "pubtube"),
            password=os.getenv("POSTGRES_PASSWORD", "pubtube"),
            connect_timeout=5,
        )

    def init_db(self) -> None:
        with self.get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(CREATE_TABLES_SQL)
            conn.commit()

    def get_compatibility(self, subject: str) -> str:
        subject = subject.strip()
        with self.get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT compatibility FROM schema_registry_config WHERE subject = %s",
                    (subject,),
                )
                row = cur.fetchone()
                return str(row[0]) if row else DEFAULT_COMPATIBILITY_MODE

    def set_compatibility(self, subject: str, mode: str) -> dict[str, Any]:
        subject = subject.strip()
        if not subject:
            raise ValueError("El 'subject' no puede estar vacío.")
        parsed = parse_compatibility_mode(mode)
        with self.get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO schema_registry_config (subject, compatibility, updated_at)
                    VALUES (%s, %s, now())
                    ON CONFLICT (subject) DO UPDATE
                        SET compatibility = EXCLUDED.compatibility,
                            updated_at = now()
                    """,
                    (subject, parsed.value),
                )
            conn.commit()
        return {"subject": subject, "compatibility": parsed.value}

    def register_schema(self, subject: str, schema: dict[str, Any]) -> dict[str, Any]:
        subject = subject.strip()
        if not subject:
            raise ValueError("El 'subject' no puede estar vacío.")
        validated_schema = validate_json_schema_definition(schema)

        with self.get_connection() as conn:
            with conn.cursor(row_factory=dict_row) as cur:
                cur.execute(
                    """
                    SELECT version, json_schema AS schema
                    FROM schema_registry_schemas
                    WHERE subject = %s
                    ORDER BY version DESC
                    LIMIT 1
                    """,
                    (subject,),
                )
                latest_row = cur.fetchone()
                if latest_row is not None:
                    cur.execute(
                        "SELECT compatibility FROM schema_registry_config WHERE subject = %s",
                        (subject,),
                    )
                    cfg_row = cur.fetchone()
                    mode = (
                        str(cfg_row["compatibility"])
                        if cfg_row
                        else DEFAULT_COMPATIBILITY_MODE
                    )
                    result = check_compatibility(
                        previous_schema=latest_row["schema"],
                        new_schema=validated_schema,
                        mode=mode,
                    )
                    if not result.is_compatible:
                        raise SchemaCompatibilityError(result.mode, result.issues)
                    next_version = int(latest_row["version"]) + 1
                else:
                    next_version = 1
                cur.execute(
                    """
                    INSERT INTO schema_registry_schemas (subject, version, json_schema)
                    VALUES (%s, %s, %s)
                    RETURNING subject, version, json_schema AS schema, created_at
                    """,
                    (subject, next_version, Jsonb(validated_schema)),
                )
                inserted = cur.fetchone()
            conn.commit()

        assert inserted is not None
        inserted["created_at"] = inserted["created_at"].isoformat()
        return dict(inserted)

    def get_schema(
        self, subject: str, version: int | str = "latest"
    ) -> dict[str, Any] | None:
        subject = subject.strip()
        with self.get_connection() as conn:
            with conn.cursor(row_factory=dict_row) as cur:
                if version == "latest":
                    cur.execute(
                        """
                        SELECT subject, version, json_schema AS schema, created_at
                        FROM schema_registry_schemas
                        WHERE subject = %s
                        ORDER BY version DESC
                        LIMIT 1
                        """,
                        (subject,),
                    )
                else:
                    try:
                        version_int = int(version)
                    except (TypeError, ValueError) as exc:
                        raise ValueError(
                            "La versión debe ser un entero positivo o 'latest'."
                        ) from exc
                    cur.execute(
                        """
                        SELECT subject, version, json_schema AS schema, created_at
                        FROM schema_registry_schemas
                        WHERE subject = %s AND version = %s
                        """,
                        (subject, version_int),
                    )
                row = cur.fetchone()

        if row is None:
            return None
        row["created_at"] = row["created_at"].isoformat()
        return dict(row)

    def list_subjects(self) -> list[str]:
        with self.get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT DISTINCT subject FROM schema_registry_schemas ORDER BY subject ASC"
                )
                return [row[0] for row in cur.fetchall()]

    def list_versions(self, subject: str) -> list[int]:
        subject = subject.strip()
        with self.get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT version
                    FROM schema_registry_schemas
                    WHERE subject = %s
                    ORDER BY version ASC
                    """,
                    (subject,),
                )
                return [int(row[0]) for row in cur.fetchall()]
