"""Registro idempotente de los contratos de payload del catálogo en el Schema Registry.

Siembra los subjects oficiales para que, con `SCHEMA_REGISTRY_ENABLED=true` y
`SCHEMA_REGISTRY_STRICT=true`, ni el consumidor del Event Store (binding `#`)
ni las publicaciones de la Saga rechacen eventos válidos.

- `m1.video.uploaded` y `m1.metadata.updated` registran v1 y v2 y fijan la
  política FORWARD (v2 añade `ownerId` requerido, cambio forward-compatible).
- El resto del catálogo registra un v1 permisivo (no restringe campos).

Uso:
    python src/schema_seed.py
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

SCHEMAS_DIR = Path(__file__).resolve().parent.parent / "schemas"
PAYLOADS_DIR = SCHEMAS_DIR / "payloads"


def _load_payload(name: str) -> dict[str, Any]:
    return json.loads((PAYLOADS_DIR / name).read_text(encoding="utf-8"))


# Esquema permisivo para los subjects sin contrato detallado: no rechaza
# eventos válidos mientras el registry esté en modo estricto.
PERMISSIVE_PAYLOAD_SCHEMA: dict[str, Any] = {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "type": "object",
    "additionalProperties": True,
}

# Subjects que requieren política FORWARD (evolución v1 -> v2 con ownerId requerido).
FORWARD_SUBJECTS = frozenset({"m1.video.uploaded", "m1.metadata.updated"})

# Orden por subject: la posición define la versión del schema en el registry.
DEFAULT_SUBJECT_SCHEMAS: dict[str, list[dict[str, Any]]] = {
    "m1.video.uploaded": [
        _load_payload("m1.video.uploaded.v1.json"),
        _load_payload("m1.video.uploaded.v2.json"),
    ],
    "m1.metadata.updated": [
        _load_payload("m1.metadata.updated.v1.json"),
        _load_payload("m1.metadata.updated.v2.json"),
    ],
    "m1.video.published": [PERMISSIVE_PAYLOAD_SCHEMA],
    "m3.publish.scheduled": [PERMISSIVE_PAYLOAD_SCHEMA],
    "m3.publish.completed": [PERMISSIVE_PAYLOAD_SCHEMA],
    "m3.publish.failed": [PERMISSIVE_PAYLOAD_SCHEMA],
    "m2.publish.execute": [PERMISSIVE_PAYLOAD_SCHEMA],
    "m2.notify.requested": [PERMISSIVE_PAYLOAD_SCHEMA],
    "m2.publish.rollback": [PERMISSIVE_PAYLOAD_SCHEMA],
    "m4.team.notified": [PERMISSIVE_PAYLOAD_SCHEMA],
    "m4.notify.failed": [PERMISSIVE_PAYLOAD_SCHEMA],
}


def seed_default_schemas(client: Any) -> dict[str, list[int]]:
    """Registra los contratos faltantes. Idempotente: no recrea versiones existentes."""
    result: dict[str, list[int]] = {}
    for subject, schemas in DEFAULT_SUBJECT_SCHEMAS.items():
        existing = set(client.list_versions(subject))
        for version, schema in enumerate(schemas, start=1):
            if version in existing:
                continue
            if version >= 2 and subject in FORWARD_SUBJECTS:
                # v2 añade un campo requerido: no es BACKWARD, sí FORWARD.
                client.set_compatibility(subject, "FORWARD")
            client.register_schema(subject, schema)
            existing.add(version)
        result[subject] = sorted(existing)
    return result


def main() -> int:
    from config import SCHEMA_REGISTRY_URL
    from schema_registry_client import SchemaRegistryClient

    client = SchemaRegistryClient(base_url=SCHEMA_REGISTRY_URL)
    print(f"Schema Registry: {SCHEMA_REGISTRY_URL}")
    for subject, versions in seed_default_schemas(client).items():
        print(f"  {subject}: versiones {versions}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
