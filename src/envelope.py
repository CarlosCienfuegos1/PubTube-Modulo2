import uuid
from datetime import datetime, timezone
from typing import Any, Dict, Optional

from pydantic import BaseModel, Field, StrictStr, field_validator


class EventEnvelope(BaseModel):
    id: StrictStr
    type: StrictStr = Field(min_length=1)
    version: int = Field(strict=True)
    timestamp: StrictStr
    correlationId: StrictStr
    causationId: Optional[StrictStr] = None
    source: StrictStr = Field(min_length=1)
    payload: Dict[str, Any]

    @field_validator("id", "correlationId", "causationId")
    @classmethod
    def validate_uuid(cls, value: Optional[str]) -> Optional[str]:
        if value is None:
            return None
        try:
            parsed = uuid.UUID(value)
        except (AttributeError, ValueError) as exc:
            raise ValueError("El valor debe ser un UUID válido.") from exc
        if str(parsed) != value.lower():
            raise ValueError("El UUID debe usar el formato canónico.")
        return value

    def serialize(self) -> str:
        """Serializa el evento a un string JSON."""
        return self.model_dump_json()

    @classmethod
    def deserialize(cls, json_str: str) -> "EventEnvelope":
        """Deserializa y valida un string JSON convirtiéndolo en un EventEnvelope."""
        return cls.model_validate_json(json_str)

    @classmethod
    def create_child_from(
        cls,
        parent_event: "EventEnvelope",
        event_type: str,
        payload: Optional[Dict[str, Any]] = None,
    ) -> "EventEnvelope":
        """Crea un evento hijo, conservando correlación y registrando causalidad."""
        return cls(
            id=str(uuid.uuid4()),
            type=event_type,
            version=1,
            timestamp=datetime.now(timezone.utc).isoformat(),
            correlationId=parent_event.correlationId,
            causationId=parent_event.id,
            source=parent_event.source,
            payload=payload if payload is not None else {},
        )
