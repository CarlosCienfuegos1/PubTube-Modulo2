"""Pruebas de evolución y compatibilidad de esquemas (US-B9b)."""

from __future__ import annotations

import uuid
from unittest.mock import MagicMock, patch

import pytest
from fastapi.testclient import TestClient

import event_bus
from schema_compatibility import CompatibilityMode, check_compatibility
from schema_registry_api import create_app
from schema_registry_client import (
    SchemaCompatibilityClientError,
    SchemaRegistryClient,
)
from schema_registry_store import InMemorySchemaRegistryStore


VIDEO_V1_OPEN = {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "type": "object",
    "required": ["contentId", "ownerId"],
    "properties": {
        "contentId": {"type": "string", "minLength": 1},
        "ownerId": {"type": "string", "minLength": 1},
    },
    "additionalProperties": True,
}

VIDEO_V2_OPTIONAL_FIELD = {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "type": "object",
    "required": ["contentId", "ownerId"],
    "properties": {
        "contentId": {"type": "string", "minLength": 1},
        "ownerId": {"type": "string", "minLength": 1},
        "durationSeconds": {"type": "integer", "minimum": 0},
    },
    "additionalProperties": True,
}

VIDEO_V2_NEW_REQUIRED_NO_DEFAULT = {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "type": "object",
    "required": ["contentId", "ownerId", "durationSeconds"],
    "properties": {
        "contentId": {"type": "string", "minLength": 1},
        "ownerId": {"type": "string", "minLength": 1},
        "durationSeconds": {"type": "integer"},
    },
}

VIDEO_V2_NEW_REQUIRED_WITH_DEFAULT = {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "type": "object",
    "required": ["contentId", "ownerId", "durationSeconds"],
    "properties": {
        "contentId": {"type": "string", "minLength": 1},
        "ownerId": {"type": "string", "minLength": 1},
        "durationSeconds": {"type": "integer", "default": 0},
    },
}

VIDEO_V2_TYPE_CHANGED = {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "type": "object",
    "required": ["contentId", "ownerId"],
    "properties": {
        "contentId": {"type": "integer"},
        "ownerId": {"type": "string", "minLength": 1},
    },
}

VIDEO_V2_REMOVED_REQUIRED = {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "type": "object",
    "required": ["contentId"],
    "properties": {
        "contentId": {"type": "string", "minLength": 1},
    },
}


def _make_registry() -> tuple[TestClient, SchemaRegistryClient]:
    store = InMemorySchemaRegistryStore()
    app = create_app(store=store)
    test_client = TestClient(app)
    registry = SchemaRegistryClient(
        base_url="http://testserver",
        strict=True,
        http_client=test_client,
    )
    return test_client, registry


def test_backward_compatibility_rules():
    assert check_compatibility(
        VIDEO_V1_OPEN, VIDEO_V2_OPTIONAL_FIELD, CompatibilityMode.BACKWARD
    ).is_compatible

    assert check_compatibility(
        VIDEO_V1_OPEN, VIDEO_V2_NEW_REQUIRED_WITH_DEFAULT, CompatibilityMode.BACKWARD
    ).is_compatible

    res_req = check_compatibility(
        VIDEO_V1_OPEN, VIDEO_V2_NEW_REQUIRED_NO_DEFAULT, CompatibilityMode.BACKWARD
    )
    assert not res_req.is_compatible
    assert any("durationSeconds" in issue for issue in res_req.issues)

    res_type = check_compatibility(
        VIDEO_V1_OPEN, VIDEO_V2_TYPE_CHANGED, CompatibilityMode.BACKWARD
    )
    assert not res_type.is_compatible


def test_forward_compatibility_rules():
    assert check_compatibility(
        VIDEO_V1_OPEN, VIDEO_V2_OPTIONAL_FIELD, CompatibilityMode.FORWARD
    ).is_compatible

    res_removed = check_compatibility(
        VIDEO_V1_OPEN, VIDEO_V2_REMOVED_REQUIRED, CompatibilityMode.FORWARD
    )
    assert not res_removed.is_compatible
    assert any("ownerId" in issue for issue in res_removed.issues)

    closed_v1 = {**VIDEO_V1_OPEN, "additionalProperties": False}
    res_closed = check_compatibility(
        closed_v1, VIDEO_V2_OPTIONAL_FIELD, CompatibilityMode.FORWARD
    )
    assert not res_closed.is_compatible
    assert any("additionalProperties=false" in issue for issue in res_closed.issues)


def test_full_and_none_compatibility_modes():
    assert check_compatibility(
        VIDEO_V1_OPEN, VIDEO_V2_OPTIONAL_FIELD, CompatibilityMode.FULL
    ).is_compatible

    assert not check_compatibility(
        VIDEO_V1_OPEN, VIDEO_V2_NEW_REQUIRED_NO_DEFAULT, CompatibilityMode.FULL
    ).is_compatible

    assert not check_compatibility(
        VIDEO_V1_OPEN, VIDEO_V2_REMOVED_REQUIRED, CompatibilityMode.FULL
    ).is_compatible

    assert check_compatibility(
        VIDEO_V1_OPEN, VIDEO_V2_TYPE_CHANGED, CompatibilityMode.NONE
    ).is_compatible


def test_api_config_dry_run_and_reject_breaking_schema():
    test_client, registry = _make_registry()

    cfg = registry.get_compatibility("m1.video.uploaded")
    assert cfg == {"subject": "m1.video.uploaded", "compatibility": "BACKWARD"}

    updated = registry.set_compatibility("m1.video.uploaded", "FULL")
    assert updated == {"subject": "m1.video.uploaded", "compatibility": "FULL"}

    bad_cfg = test_client.put(
        "/config/m1.video.uploaded", json={"compatibility": "UNKNOWN"}
    )
    assert bad_cfg.status_code == 400

    v1 = registry.register_schema("m1.video.uploaded", VIDEO_V1_OPEN)
    assert v1["version"] == 1

    # Dry-run: cambio incompatible rechazado sin crear versión 2.
    check_bad = registry.check_compatibility(
        "m1.video.uploaded", VIDEO_V2_NEW_REQUIRED_NO_DEFAULT
    )
    assert not check_bad["is_compatible"]
    assert check_bad["mode"] == "FULL"
    assert registry.list_versions("m1.video.uploaded") == [1]

    # Registro real incompatible devuelve 409.
    with pytest.raises(SchemaCompatibilityClientError):
        registry.register_schema("m1.video.uploaded", VIDEO_V2_NEW_REQUIRED_NO_DEFAULT)
    assert registry.list_versions("m1.video.uploaded") == [1]

    # Evolución compatible crea v2 manteniendo v1.
    v2 = registry.register_schema("m1.video.uploaded", VIDEO_V2_OPTIONAL_FIELD)
    assert v2["version"] == 2
    assert registry.list_versions("m1.video.uploaded") == [1, 2]


def test_send_v2_event_to_v1_consumer_is_compatible():
    """Verifica el flujo de evolución: evento v2 validado con v2 y leído por consumidor v1."""
    _, registry = _make_registry()
    registry.set_compatibility("m1.video.uploaded", "FULL")
    registry.register_schema("m1.video.uploaded", VIDEO_V1_OPEN)
    registry.register_schema("m1.video.uploaded", VIDEO_V2_OPTIONAL_FIELD)

    v2_payload = {
        "contentId": "vid-42",
        "ownerId": "user-7",
        "durationSeconds": 185,  # campo nuevo introducido en v2
    }

    # Productor publica usando el esquema v2 (última versión).
    validation_v2 = registry.validate_payload(
        "m1.video.uploaded", v2_payload, version=2
    )
    assert validation_v2["valid"] is True
    assert validation_v2["version"] == 2

    # Consumidor diseñado para v1 valida y consume el payload v2 sin errores.
    validation_v1 = registry.validate_payload(
        "m1.video.uploaded", v2_payload, version=1
    )
    assert validation_v1["valid"] is True
    assert validation_v1["version"] == 1

    # Publicación a través de event_bus (v1 envelope sigue validando contra v1).
    mock_conn = MagicMock()
    mock_channel = MagicMock()
    mock_conn.channel.return_value = mock_channel

    with patch.object(event_bus, "_connect_with_retry", return_value=mock_conn):
        envelope = event_bus.publish_event(
            routing_key="m1.video.uploaded",
            payload=v2_payload,
            correlation_id=str(uuid.uuid4()),
            source="module-1",
            schema_registry_client=registry,
        )

    assert envelope.payload["contentId"] == "vid-42"
    assert envelope.payload["ownerId"] == "user-7"
    assert envelope.payload["durationSeconds"] == 185
    mock_channel.basic_publish.assert_called_once()
