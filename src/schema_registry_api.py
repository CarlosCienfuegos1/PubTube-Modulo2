"""API HTTP del Schema Registry centralizado (US-B9a).

Expone endpoints REST para registrar esquemas JSON por evento (subject),
listar versiones y validar payloads dinámicamente antes de publicar o consumir.
"""

from __future__ import annotations

from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI, HTTPException, status
from fastapi.responses import JSONResponse
from jsonschema import Draft202012Validator, FormatChecker, ValidationError
from pydantic import BaseModel, Field

from schema_registry_store import (
    PostgresSchemaRegistryStore,
    SchemaRegistryStore,
)


class RegisterSchemaRequest(BaseModel):
    schema_: dict[str, Any] = Field(alias="schema")

    model_config = {"populate_by_name": True}


class ValidatePayloadRequest(BaseModel):
    payload: dict[str, Any]
    version: int | str = "latest"


def create_app(store: SchemaRegistryStore | None = None) -> FastAPI:
    registry_store: SchemaRegistryStore = (
        store if store is not None else PostgresSchemaRegistryStore()
    )

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        registry_store.init_db()
        yield

    app = FastAPI(
        title="PubTube Schema Registry",
        description=(
            "Servicio centralizado de registro y validación dinámica de esquemas "
            "JSON Schema para eventos de PubTube (US-B9a)."
        ),
        version="1.0.0",
        lifespan=lifespan,
    )

    @app.get("/health", tags=["Health"])
    def health_check() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/subjects", tags=["Subjects"])
    def list_subjects() -> list[str]:
        return registry_store.list_subjects()

    @app.get("/subjects/{subject}/versions", tags=["Subjects"])
    def list_versions(subject: str) -> list[int]:
        versions = registry_store.list_versions(subject)
        if not versions:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"El subject '{subject}' no está registrado.",
            )
        return versions

    @app.post(
        "/subjects/{subject}/versions",
        status_code=status.HTTP_201_CREATED,
        tags=["Subjects"],
    )
    def register_schema(subject: str, body: RegisterSchemaRequest) -> dict[str, Any]:
        try:
            return registry_store.register_schema(subject, body.schema_)
        except ValueError as exc:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=str(exc),
            ) from exc

    @app.get("/subjects/{subject}/versions/{version}", tags=["Subjects"])
    def get_schema(subject: str, version: str) -> dict[str, Any]:
        try:
            record = registry_store.get_schema(subject, version)
        except ValueError as exc:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=str(exc),
            ) from exc

        if record is None:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=(
                    f"No se encontró el esquema para subject '{subject}' "
                    f"y versión '{version}'."
                ),
            )
        return record

    @app.post("/subjects/{subject}/validate", tags=["Validation"])
    def validate_payload(subject: str, body: ValidatePayloadRequest):
        try:
            record = registry_store.get_schema(subject, body.version)
        except ValueError as exc:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=str(exc),
            ) from exc

        if record is None:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=(
                    f"No se encontró el esquema para subject '{subject}' "
                    f"y versión '{body.version}'."
                ),
            )

        validator = Draft202012Validator(
            record["schema"],
            format_checker=FormatChecker(),
        )
        try:
            validator.validate(body.payload)
        except ValidationError as exc:
            return JSONResponse(
                status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
                content={
                    "valid": False,
                    "subject": record["subject"],
                    "version": record["version"],
                    "error": exc.message,
                    "path": list(exc.path),
                },
            )

        return {
            "valid": True,
            "subject": record["subject"],
            "version": record["version"],
        }

    return app


app = create_app()
