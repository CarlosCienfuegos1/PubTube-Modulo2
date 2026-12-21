"""Validación del contrato JSON Schema compartido por productores y consumidores.

La validación se selecciona por **tipo y versión** del envelope:

- Cualquier evento con ``version: 1`` usa el contrato genérico v1
  (``schemas/event-envelope.json``).
- Los dos eventos de M1 que usan ``version: 2`` (``m1.video.uploaded`` y
  ``m1.metadata.updated``) usan su contrato específico, que además exige
  ``payload.ownerId``.
- Cualquier otra combinación (tipo sin v2 o versión no soportada) cae al
  contrato v1, por lo que se rechaza igual que antes.
"""

import json
from pathlib import Path
from typing import Any, Mapping
from datetime import datetime

from jsonschema import Draft202012Validator, FormatChecker, ValidationError


SCHEMAS_DIR = Path(__file__).resolve().parent.parent / "schemas"
# Ruta del contrato v1 genérico (se conserva por compatibilidad).
SCHEMA_PATH = SCHEMAS_DIR / "event-envelope.json"

# Contratos de envelope v2 soportados, seleccionados por (type, version).
_V2_SCHEMA_PATHS: dict[tuple[str, int], Path] = {
    ("m1.video.uploaded", 2): SCHEMAS_DIR / "events" / "m1.video.uploaded.v2.json",
    ("m1.metadata.updated", 2): SCHEMAS_DIR / "events" / "m1.metadata.updated.v2.json",
}


def _load_validator(schema_path: Path) -> Draft202012Validator:
    schema = json.loads(schema_path.read_text(encoding="utf-8"))
    return Draft202012Validator(schema, format_checker=FormatChecker())


_V1_VALIDATOR = _load_validator(SCHEMA_PATH)
_VALIDATORS: dict[tuple[str, int], Draft202012Validator] = {
    key: _load_validator(path) for key, path in _V2_SCHEMA_PATHS.items()
}


def supported_envelope_versions(event_type: Any) -> tuple[int, ...]:
    """Devuelve las versiones de envelope admitidas para un tipo de evento."""
    versions = {1}
    versions.update(
        version for (schema_type, version) in _VALIDATORS if schema_type == event_type
    )
    return tuple(sorted(versions))


def _validator_for(event: Mapping[str, Any]) -> Draft202012Validator:
    """Selecciona el validador por (type, version); cae a v1 si no hay contrato."""
    event_type = event.get("type")
    version = event.get("version")
    return _VALIDATORS.get((event_type, version), _V1_VALIDATOR)


def validate_event_contract(event: Mapping[str, Any]) -> None:
    """Lanza jsonschema.ValidationError si el evento no cumple su contrato.

    El contrato se elige por tipo y versión del envelope. Los tipos sin
    contrato v2 y las versiones no soportadas se validan contra v1 y, por
    tanto, se rechazan.
    """
    _validator_for(event).validate(dict(event))
    try:
        datetime.fromisoformat(str(event["timestamp"]).replace("Z", "+00:00"))
    except (KeyError, TypeError, ValueError) as exc:
        raise ValidationError("'timestamp' debe tener formato ISO 8601.") from exc
