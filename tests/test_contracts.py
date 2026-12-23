"""Pruebas de contrato del envelope y de los endpoints HTTP del Módulo 2."""

import json
from datetime import datetime, timezone
from pathlib import Path

import pytest
from fastapi.testclient import TestClient
from jsonschema import ValidationError

import api
import traceability
from contract_validation import validate_event_contract


SCHEMA = json.loads(
    (Path(__file__).resolve().parent.parent / "schemas" / "event-envelope.json").read_text(
        encoding="utf-8"
    )
)
OPENAPI = json.loads(
    (Path(__file__).resolve().parent.parent / "docs" / "openapi.json").read_text(
        encoding="utf-8"
    )
)
OPENAPI_SOURCE = json.loads(
    (Path(__file__).resolve().parent.parent / "openapi" / "openapi.json").read_text(
        encoding="utf-8"
    )
)


def valid_event() -> dict:
    return {
        "id": "550e8400-e29b-41d4-a716-446655440060",
        "type": "m1.video.uploaded",
        "version": 1,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "correlationId": "550e8400-e29b-41d4-a716-446655440061",
        "causationId": None,
        "source": "module-1",
        "payload": {"contentId": "video-001"},
    }


def test_evento_valido_cumple_el_contrato():
    evento = valid_event()

    validate_event_contract(evento)


@pytest.mark.parametrize(
    "mutator",
    [
        lambda event: event.pop("correlationId"),
        lambda event: event.pop("source"),
        lambda event: event.update(timestamp="not-a-timestamp"),
        # v2 solo se admite para los dos eventos de M1; otros tipos siguen en v1.
        lambda event: event.update(type="m3.publish.scheduled", version=2),
        lambda event: event.update(id="not-a-uuid"),
    ],
)
def test_evento_invalido_rechaza_el_contrato(mutator):
    evento = valid_event()
    mutator(evento)

    with pytest.raises(ValidationError):
        validate_event_contract(evento)


def test_openapi_documenta_endpoints_parametros_y_estados():
    events_get = OPENAPI["paths"]["/events"]["get"]
    traceability_get = OPENAPI["paths"]["/events/{correlationId}"]["get"]

    assert events_get["parameters"][0]["name"] == "correlationId"
    assert {"200", "400", "500"} <= set(events_get["responses"])
    assert {"200", "400", "404", "500"} <= set(traceability_get["responses"])
    assert "EventRecord" in json.dumps(OPENAPI)


def test_openapi_json_actualizado_sin_server_con_prefijo_duplicado():
    assert all(server["url"] != "http://localhost:8000/api" for server in OPENAPI_SOURCE["servers"])
    assert "400" in OPENAPI_SOURCE["paths"]["/events"]["get"]["responses"]
    assert OPENAPI_SOURCE["paths"]["/events/{correlation_id}"]["get"]["responses"]["400"]
    parameter = OPENAPI_SOURCE["components"]["parameters"]["CorrelationIdPath"]
    assert parameter["schema"]["format"] == "uuid"


def test_get_events_responde_contrato(monkeypatch):
    events = [valid_event()]
    monkeypatch.setattr(api, "get_traceability", lambda _: events)
    client = TestClient(api.app)

    response = client.get(
        "/events",
        params={"correlationId": "550e8400-e29b-41d4-a716-446655440061"},
    )

    assert response.status_code == 200
    assert response.json() == events


def test_get_events_by_correlation_id_responde_contrato(monkeypatch):
    events = [valid_event()]
    monkeypatch.setattr(api, "get_traceability_by_correlation_id", lambda _: events)
    client = TestClient(api.app)

    response = client.get("/events/550e8400-e29b-41d4-a716-446655440061")

    assert response.status_code == 200
    assert response.json() == {
        "correlationId": "550e8400-e29b-41d4-a716-446655440061",
        "events": events,
    }


def test_get_events_by_correlation_id_devuelve_404(monkeypatch):
    monkeypatch.setattr(api, "get_traceability_by_correlation_id", lambda _: [])
    client = TestClient(api.app)

    response = client.get("/events/550e8400-e29b-41d4-a716-446655440062")

    assert response.status_code == 404


def test_get_events_rechaza_uuid_invalido_con_400(monkeypatch):
    monkeypatch.setattr(
        traceability,
        "get_events_by_correlation_id",
        lambda _: pytest.fail("No debe consultar la base de datos"),
    )
    client = TestClient(api.app)

    response = client.get("/events/not-a-uuid")

    assert response.status_code == 400
