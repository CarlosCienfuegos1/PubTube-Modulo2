"""Cliente HTTP para el Schema Registry centralizado (US-B9a).

Permite registrar esquemas, consultar versiones y validar dinámicamente el
payload de los eventos antes de publicarlos o consumirlos desde ``event_bus.py``.
"""

from __future__ import annotations

from typing import Any, Mapping

import httpx

from config import (
    SCHEMA_REGISTRY_STRICT,
    SCHEMA_REGISTRY_TIMEOUT,
    SCHEMA_REGISTRY_URL,
)


class SchemaRegistryError(RuntimeError):
    """Error de comunicación o respuesta inesperada del Schema Registry."""


class SchemaRegistryValidationError(ValueError):
    """El payload no cumple el esquema registrado o falta en modo estricto."""


class SchemaCompatibilityClientError(SchemaRegistryError):
    """El registro rechazó el esquema nuevo por incompatibilidad (HTTP 409)."""


class SchemaRegistryClient:
    """Cliente síncrono basado en httpx para interactuar con el Schema Registry."""

    def __init__(
        self,
        base_url: str = SCHEMA_REGISTRY_URL,
        timeout: float = SCHEMA_REGISTRY_TIMEOUT,
        strict: bool = SCHEMA_REGISTRY_STRICT,
        http_client: httpx.Client | None = None,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout
        self.strict = strict
        self._http_client = http_client

    def _request(self, method: str, path: str, **kwargs: Any) -> httpx.Response:
        url = f"{self.base_url}{path}"
        try:
            if self._http_client is not None:
                return self._http_client.request(method, url, **kwargs)
            with httpx.Client(timeout=self.timeout) as client:
                return client.request(method, url, **kwargs)
        except httpx.HTTPError as exc:
            raise SchemaRegistryError(
                f"No se pudo conectar con Schema Registry en {url}: {exc}"
            ) from exc

    def health(self) -> dict[str, Any]:
        response = self._request("GET", "/health")
        response.raise_for_status()
        return response.json()

    def register_schema(
        self, subject: str, schema: Mapping[str, Any]
    ) -> dict[str, Any]:
        response = self._request(
            "POST",
            f"/subjects/{subject}/versions",
            json={"schema": dict(schema)},
        )
        if response.status_code == 409:
            raise SchemaCompatibilityClientError(
                f"Esquema incompatible para '{subject}': {response.text}"
            )
        if response.status_code >= 400:
            raise SchemaRegistryError(
                f"Error al registrar esquema '{subject}' "
                f"({response.status_code}): {response.text}"
            )
        return response.json()

    def get_compatibility(self, subject: str) -> dict[str, Any]:
        response = self._request("GET", f"/config/{subject}")
        if response.status_code >= 400:
            raise SchemaRegistryError(
                f"Error al obtener compatibilidad de '{subject}' "
                f"({response.status_code}): {response.text}"
            )
        return response.json()

    def set_compatibility(self, subject: str, mode: str) -> dict[str, Any]:
        response = self._request(
            "PUT",
            f"/config/{subject}",
            json={"compatibility": mode},
        )
        if response.status_code >= 400:
            raise SchemaRegistryError(
                f"Error al configurar compatibilidad de '{subject}' "
                f"({response.status_code}): {response.text}"
            )
        return response.json()

    def check_compatibility(
        self,
        subject: str,
        schema: Mapping[str, Any],
        version: int | str = "latest",
    ) -> dict[str, Any]:
        response = self._request(
            "POST",
            f"/subjects/{subject}/compatibility",
            json={"schema": dict(schema), "version": version},
        )
        if response.status_code >= 400:
            raise SchemaRegistryError(
                f"Error al evaluar compatibilidad de '{subject}' "
                f"({response.status_code}): {response.text}"
            )
        return response.json()

    def get_schema(
        self, subject: str, version: int | str = "latest"
    ) -> dict[str, Any] | None:
        response = self._request("GET", f"/subjects/{subject}/versions/{version}")
        if response.status_code == 404:
            return None
        if response.status_code >= 400:
            raise SchemaRegistryError(
                f"Error al consultar esquema '{subject}' v{version} "
                f"({response.status_code}): {response.text}"
            )
        return response.json()

    def list_subjects(self) -> list[str]:
        response = self._request("GET", "/subjects")
        if response.status_code >= 400:
            raise SchemaRegistryError(
                f"Error al listar subjects ({response.status_code}): {response.text}"
            )
        return response.json()

    def list_versions(self, subject: str) -> list[int]:
        response = self._request("GET", f"/subjects/{subject}/versions")
        if response.status_code == 404:
            return []
        if response.status_code >= 400:
            raise SchemaRegistryError(
                f"Error al listar versiones de '{subject}' "
                f"({response.status_code}): {response.text}"
            )
        return response.json()

    def validate_payload(
        self,
        subject: str,
        payload: Mapping[str, Any],
        version: int | str = "latest",
    ) -> dict[str, Any]:
        response = self._request(
            "POST",
            f"/subjects/{subject}/validate",
            json={"payload": dict(payload), "version": version},
        )
        if response.status_code == 200:
            return response.json()
        if response.status_code == 404:
            if not self.strict:
                return {
                    "valid": True,
                    "subject": subject,
                    "version": version,
                    "skipped": True,
                }
            raise SchemaRegistryValidationError(
                f"El esquema para '{subject}' (versión '{version}') "
                "no está registrado en el Schema Registry."
            )
        if response.status_code == 422:
            detail = response.json()
            raise SchemaRegistryValidationError(
                f"Payload inválido para '{subject}' v{detail.get('version', version)}: "
                f"{detail.get('error', response.text)}"
            )
        raise SchemaRegistryError(
            f"Error al validar payload para '{subject}' "
            f"({response.status_code}): {response.text}"
        )
