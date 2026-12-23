"""Pruebas unitarias del Schema Registry centralizado y su SDK (US-B9a)."""

from __future__ import annotations

import uuid
from unittest.mock import MagicMock, patch

import httpx
import pytest
from fastapi.testclient import TestClient

import event_bus
from schema_registry_api import create_app
from schema_registry_client import (
    SchemaRegistryClient,
    SchemaRegistryValidationError,
)
from schema_registry_store import InMemorySchemaRegistryStore


VIDEO_UPLOADED_V1 = {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "type": "object",
    "required": ["contentId", "ownerId"],
    "properties": {
        "contentId": {"type": "string", "minLength": 1},
        "ownerId": {"type": "string", "minLength": 1},
        "title": {"type": "string"},
    },
    "additionalProperties": False,
}


def _make_client_and_registry(strict: bool = True) -> tuple[TestClient, SchemaRegistryClient]:
    store = InMemorySchemaRegistryStore()
    app = create_app(store=store)
    test_client = TestClient(app)
    registry_client = SchemaRegistryClient(
        base_url="http://testserver",
        strict=strict,
        http_client=test_client,
    )
    return test_client, registry_client


def test_health_endpoint():
    test_client, _ = _make_client_and_registry()
    response = test_client.get("/health")
    assert response.status_code == 200
    assert response.json() == {"status": "ok"}


def test_register_and_retrieve_schema():
    test_client, registry = _make_client_and_registry()

    created = registry.register_schema("m1.video.uploaded", VIDEO_UPLOADED_V1)
    assert created["subject"] == "m1.video.uploaded"
    assert created["version"] == 1
    assert created["schema"] == VIDEO_UPLOADED_V1

    assert registry.list_subjects() == ["m1.video.uploaded"]
    assert registry.list_versions("m1.video.uploaded") == [1]

    fetched = registry.get_schema("m1.video.uploaded", version="latest")
    assert fetched is not None
    assert fetched["version"] == 1
    assert fetched["schema"] == VIDEO_UPLOADED_V1

    assert test_client.get("/subjects/m1.unknown/versions").status_code == 404
    assert registry.get_schema("m1.unknown") is None


def test_register_invalid_json_schema_is_rejected():
    test_client, _ = _make_client_and_registry()
    response = test_client.post(
        "/subjects/m1.video.uploaded/versions",
        json={"schema": {"type": "not-a-valid-json-schema-type"}},
    )
    assert response.status_code == 400
    assert "JSON Schema inválido" in response.json()["detail"]


def test_validate_payload_accepts_valid_and_rejects_invalid():
    _, registry = _make_client_and_registry()
    registry.register_schema("m1.video.uploaded", VIDEO_UPLOADED_V1)

    ok = registry.validate_payload(
        "m1.video.uploaded",
        {"contentId": "vid-1", "ownerId": "user-1", "title": "Demo"},
        version=1,
    )
    assert ok == {"valid": True, "subject": "m1.video.uploaded", "version": 1}

    with pytest.raises(SchemaRegistryValidationError):
        registry.validate_payload(
            "m1.video.uploaded",
            {"contentId": "vid-1"},  # falta ownerId
            version=1,
        )

    with pytest.raises(SchemaRegistryValidationError):
        registry.validate_payload(
            "m1.video.uploaded",
            {"contentId": "vid-1", "ownerId": "user-1", "extra": 123},
            version=1,
        )


def test_strict_vs_permissive_unregistered_subject():
    _, strict_registry = _make_client_and_registry(strict=True)
    with pytest.raises(SchemaRegistryValidationError):
        strict_registry.validate_payload("m9.unregistered.event", {"a": 1})

    _, permissive_registry = _make_client_and_registry(strict=False)
    result = permissive_registry.validate_payload("m9.unregistered.event", {"a": 1})
    assert result["valid"] is True
    assert result["skipped"] is True


def test_event_bus_publish_validates_payload_before_connecting():
    _, registry = _make_client_and_registry(strict=True)
    registry.register_schema("m1.video.uploaded", VIDEO_UPLOADED_V1)

    with patch.object(event_bus, "_connect_with_retry") as mock_connect:
        with pytest.raises(SchemaRegistryValidationError):
            event_bus.publish_event(
                routing_key="m1.video.uploaded",
                payload={"contentId": "vid-1"},  # inválido: falta ownerId
                correlation_id=str(uuid.uuid4()),
                source="module-1",
                schema_registry_client=registry,
            )
        mock_connect.assert_not_called()


def test_event_bus_publish_allows_valid_payload():
    _, registry = _make_client_and_registry(strict=True)
    registry.register_schema("m1.video.uploaded", VIDEO_UPLOADED_V1)

    mock_conn = MagicMock()
    mock_channel = MagicMock()
    mock_conn.channel.return_value = mock_channel

    with patch.object(event_bus, "_connect_with_retry", return_value=mock_conn):
        envelope = event_bus.publish_event(
            routing_key="m1.video.uploaded",
            payload={"contentId": "vid-1", "ownerId": "user-1"},
            correlation_id=str(uuid.uuid4()),
            source="module-1",
            schema_registry_client=registry,
        )

    assert envelope.type == "m1.video.uploaded"
    mock_channel.basic_publish.assert_called_once()


def test_client_raises_on_connection_error():
    def _fail(_request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("connection refused")

    transport = httpx.MockTransport(_fail)
    with httpx.Client(transport=transport) as http_client:
        registry = SchemaRegistryClient(
            base_url="http://registry.invalid",
            http_client=http_client,
        )
        with pytest.raises(Exception, match="No se pudo conectar"):
            registry.list_subjects()
