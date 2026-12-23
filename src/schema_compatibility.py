"""Motor de compatibilidad para evolución de esquemas JSON Schema (US-B9b).

Soporta las políticas estándar:
- NONE:     sin validaciones de compatibilidad.
- BACKWARD: un consumidor con el esquema NUEVO puede leer eventos del esquema ANTERIOR.
- FORWARD:  un consumidor con el esquema ANTERIOR puede leer eventos del esquema NUEVO.
- FULL:     cumple tanto BACKWARD como FORWARD.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any


class CompatibilityMode(str, Enum):
    NONE = "NONE"
    BACKWARD = "BACKWARD"
    FORWARD = "FORWARD"
    FULL = "FULL"


DEFAULT_COMPATIBILITY_MODE = CompatibilityMode.BACKWARD.value


class SchemaCompatibilityError(ValueError):
    """Se lanza cuando un esquema nuevo incumple la política de compatibilidad."""

    def __init__(self, mode: str, issues: list[str]) -> None:
        self.mode = mode
        self.issues = list(issues)
        detail = "; ".join(self.issues)
        super().__init__(
            f"Esquema incompatible bajo la política '{mode}': {detail}"
        )


@dataclass(frozen=True)
class CompatibilityResult:
    is_compatible: bool
    mode: str
    issues: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "is_compatible": self.is_compatible,
            "mode": self.mode,
            "issues": list(self.issues),
        }


def parse_compatibility_mode(mode: str) -> CompatibilityMode:
    if not isinstance(mode, str):
        raise ValueError("La política de compatibilidad debe ser un string.")
    normalized = mode.strip().upper()
    try:
        return CompatibilityMode(normalized)
    except ValueError as exc:
        allowed = ", ".join(m.value for m in CompatibilityMode)
        raise ValueError(
            f"Política de compatibilidad inválida '{mode}'. Valores permitidos: {allowed}."
        ) from exc


def _normalize_types(schema_prop: dict[str, Any]) -> set[str] | None:
    raw = schema_prop.get("type")
    if raw is None:
        return None
    if isinstance(raw, str):
        return {raw}
    if isinstance(raw, list):
        return {str(t) for t in raw}
    return None


def _types_accept(reader_prop: dict[str, Any], writer_prop: dict[str, Any]) -> bool:
    """Retorna True si el tipo del lector acepta todo valor permitido por el escritor."""
    reader_types = _normalize_types(reader_prop)
    writer_types = _normalize_types(writer_prop)
    if reader_types is None:
        return True
    if writer_types is None:
        return False
    # En JSON Schema, "number" acepta también valores "integer".
    for wt in writer_types:
        if wt in reader_types:
            continue
        if wt == "integer" and "number" in reader_types:
            continue
        return False
    return True


def _check_backward(
    previous_schema: dict[str, Any],
    new_schema: dict[str, Any],
) -> list[str]:
    """BACKWARD: el lector usa ``new_schema`` y lee datos escritos con ``previous_schema``."""
    issues: list[str] = []

    old_props = previous_schema.get("properties") or {}
    new_props = new_schema.get("properties") or {}
    old_required = set(previous_schema.get("required") or [])
    new_required = set(new_schema.get("required") or [])

    # 1. Nuevos campos obligatorios sin default rompen mensajes antiguos.
    for prop in sorted(new_required - old_required):
        prop_def = new_props.get(prop, {})
        if "default" not in prop_def:
            issues.append(
                f"[BACKWARD] Se agregó el campo requerido '{prop}' sin valor por defecto."
            )

    # 2. Propiedades existentes no deben cambiar de tipo de forma incompatible.
    for prop in sorted(set(old_props) & set(new_props)):
        if not _types_accept(new_props[prop], old_props[prop]):
            issues.append(
                f"[BACKWARD] El tipo de '{prop}' cambió de forma incompatible "
                f"({old_props[prop].get('type')} -> {new_props[prop].get('type')})."
            )

    # 3. Si el esquema nuevo prohíbe propiedades adicionales, no puede eliminar
    #    propiedades que el esquema anterior permitía.
    if new_schema.get("additionalProperties") is False:
        removed_props = sorted(set(old_props) - set(new_props))
        for prop in removed_props:
            issues.append(
                f"[BACKWARD] Se eliminó la propiedad '{prop}' con "
                "additionalProperties=false en el esquema nuevo."
            )
        if previous_schema.get("additionalProperties", True) is not False:
            issues.append(
                "[BACKWARD] No se puede restringir additionalProperties de true a false."
            )

    return issues


def _check_forward(
    previous_schema: dict[str, Any],
    new_schema: dict[str, Any],
) -> list[str]:
    """FORWARD: el lector usa ``previous_schema`` y lee datos escritos con ``new_schema``."""
    issues: list[str] = []

    old_props = previous_schema.get("properties") or {}
    new_props = new_schema.get("properties") or {}
    old_required = set(previous_schema.get("required") or [])
    new_required = set(new_schema.get("required") or [])

    # 1. Campos que eran obligatorios en v1 no pueden desaparecer ni dejar de ser
    #    requeridos sin default en v2.
    for prop in sorted(old_required - new_required):
        prop_def = old_props.get(prop, {})
        if "default" not in prop_def:
            issues.append(
                f"[FORWARD] El campo requerido '{prop}' de la versión anterior "
                "fue eliminado o dejó de ser obligatorio."
            )

    # 2. Propiedades existentes deben seguir siendo aceptadas por el lector v1.
    for prop in sorted(set(old_props) & set(new_props)):
        if not _types_accept(old_props[prop], new_props[prop]):
            issues.append(
                f"[FORWARD] El tipo de '{prop}' cambió de forma incompatible para "
                f"consumidores previos ({old_props[prop].get('type')} <- {new_props[prop].get('type')})."
            )

    # 3. Si el consumidor v1 tiene additionalProperties=false, no se pueden
    #    introducir campos nuevos en v2 porque el consumidor v1 los rechazaría.
    if previous_schema.get("additionalProperties") is False:
        added_props = sorted(set(new_props) - set(old_props))
        for prop in added_props:
            issues.append(
                f"[FORWARD] Se agregó la propiedad '{prop}', pero el esquema anterior "
                "tiene additionalProperties=false."
            )

    return issues


def check_compatibility(
    previous_schema: dict[str, Any],
    new_schema: dict[str, Any],
    mode: str | CompatibilityMode = DEFAULT_COMPATIBILITY_MODE,
) -> CompatibilityResult:
    """Evalúa si ``new_schema`` es compatible con ``previous_schema`` según ``mode``."""
    parsed_mode = (
        mode if isinstance(mode, CompatibilityMode) else parse_compatibility_mode(mode)
    )

    if parsed_mode == CompatibilityMode.NONE:
        return CompatibilityResult(is_compatible=True, mode=parsed_mode.value)

    issues: list[str] = []
    if parsed_mode in (CompatibilityMode.BACKWARD, CompatibilityMode.FULL):
        issues.extend(_check_backward(previous_schema, new_schema))
    if parsed_mode in (CompatibilityMode.FORWARD, CompatibilityMode.FULL):
        issues.extend(_check_forward(previous_schema, new_schema))

    return CompatibilityResult(
        is_compatible=len(issues) == 0,
        mode=parsed_mode.value,
        issues=issues,
    )
