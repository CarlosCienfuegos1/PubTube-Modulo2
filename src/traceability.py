"""Consulta de trazabilidad de eventos por correlationId."""

import uuid
from typing import Any

from event_store import get_all_events, get_events_by_correlation_id


def get_traceability_by_correlation_id(correlation_id: str) -> list[dict[str, Any]]:
    """Devuelve los eventos asociados a un correlationId UUID válido."""
    if not isinstance(correlation_id, str) or not correlation_id.strip():
        raise ValueError("'correlation_id' es obligatorio y no puede estar vacío.")

    try:
        normalized_id = str(uuid.UUID(correlation_id.strip()))
    except ValueError as exc:
        raise ValueError("'correlation_id' debe tener formato UUID válido.") from exc

    return get_events_by_correlation_id(normalized_id)


def get_traceability(correlation_id: str | None = None) -> list[dict[str, Any]]:
    """Devuelve todos los eventos o los filtra por correlationId."""
    if correlation_id is None:
        return get_all_events()
    return get_traceability_by_correlation_id(correlation_id)
