"""Seed del catálogo de contratos de payload en el Schema Registry (issue #2)."""

import uuid
from unittest.mock import MagicMock, patch

import pytest
from fastapi.testclient import TestClient

import event_bus
import schema_seed
from envelope import EventEnvelope
from schema_registry_api import create_app
from schema_registry_client import (
    SchemaRegistryClient,
    SchemaRegistryValidationError,
)
from schema_registry_store import InMemorySchemaRegistryStore


def _registry() -> SchemaRegistryClient:
    store = InMemorySchemaRegistryStore()
    app = create_app(store=store)
    test_client = TestClient(app)
    return SchemaRegistryClient(
        base_url="http://testserver", strict=True, http_client=test_client
    )


def test_seed_registra_todo_el_catalogo():
    registry = _registry()
    result = schema_seed.seed_default_schemas(registry)

    assert registry.list_versions("m1.video.uploaded") == [1, 2]
    assert registry.list_versions("m1.metadata.updated") == [1, 2]
    for subject in schema_seed.DEFAULT_SUBJECT_SCHEMAS:
        assert subject in result
        if subject not in schema_seed.FORWARD_SUBJECTS:
            assert registry.list_versions(subject) == [1]


def test_seed_fija_forward_en_los_subjects_m1():
    registry = _registry()
    schema_seed.seed_default_schemas(registry)

    for subject in schema_seed.FORWARD_SUBJECTS:
        assert registry.get_compatibility(subject)["compatibility"] == "FORWARD"
    # El resto conserva la política por defecto.
    assert (
        registry.get_compatibility("m3.publish.scheduled")["compatibility"]
        == "BACKWARD"
    )


def test_seed_es_idempotente():
    registry = _registry()
    schema_seed.seed_default_schemas(registry)
    schema_seed.seed_default_schemas(registry)

    assert registry.list_versions("m1.video.uploaded") == [1, 2]
    assert registry.list_versions("m1.metadata.updated") == [1, 2]


def test_v2_requiere_owner_id_y_v1_es_permisivo():
    registry = _registry()
    schema_seed.seed_default_schemas(registry)

    assert (
        registry.validate_payload(
            "m1.video.uploaded", {"contentId": "v", "ownerId": "u"}, version=2
        )["valid"]
        is True
    )
    with pytest.raises(SchemaRegistryValidationError):
        registry.validate_payload("m1.video.uploaded", {"contentId": "v"}, version=2)
    # v1 mantiene compatibilidad: ownerId opcional.
    assert (
        registry.validate_payload("m1.video.uploaded", {"contentId": "v"}, version=1)[
            "valid"
        ]
        is True
    )


def test_publish_envelope_v2_valida_contrato_local_y_payload():
    registry = _registry()
    schema_seed.seed_default_schemas(registry)

    envelope = EventEnvelope(
        id=str(uuid.uuid4()),
        type="m1.video.uploaded",
        version=2,
        timestamp="2026-12-18T12:00:00+00:00",
        correlationId=str(uuid.uuid4()),
        source="module-1",
        payload={"contentId": "v", "ownerId": "u"},
    )

    mock_conn = MagicMock()
    mock_channel = MagicMock()
    mock_conn.channel.return_value = mock_channel

    with patch.object(event_bus, "_connect_with_retry", return_value=mock_conn):
        event_bus.publish_envelope(envelope, schema_registry_client=registry)

    mock_channel.basic_publish.assert_called_once()
