"""Pruebas unitarias de la consulta de trazabilidad."""

from unittest.mock import MagicMock

import pytest

import api
import event_store
import traceability

CORRELATION_ID = "550e8400-e29b-41d4-a716-446655440070"


def test_consulta_trazabilidad_delega_por_correlation_id(monkeypatch):
    expected = [{"id": "event-1", "type": "m1.video.uploaded"}]
    received = []

    def fake_query(correlation_id):
        received.append(correlation_id)
        return expected

    monkeypatch.setattr(traceability, "get_events_by_correlation_id", fake_query)

    result = traceability.get_traceability_by_correlation_id(
        f"  {CORRELATION_ID}  "
    )

    assert result == expected
    assert received == [CORRELATION_ID]


@pytest.mark.parametrize(
    "correlation_id",
    ["", "   ", None, "not-a-uuid"],
)
def test_consulta_trazabilidad_rechaza_correlation_id_vacio(correlation_id):
    with pytest.raises(ValueError):
        traceability.get_traceability_by_correlation_id(correlation_id)


def test_endpoint_devuelve_trazabilidad(monkeypatch):
    events = [{"id": "event-1", "type": "m1.video.uploaded"}]
    monkeypatch.setattr(api, "get_traceability_by_correlation_id", lambda _: events)

    response = api.query_traceability(CORRELATION_ID)

    assert response == {"correlationId": CORRELATION_ID, "events": events}


def test_endpoint_indica_ausencia_de_trazabilidad(monkeypatch):
    monkeypatch.setattr(api, "get_traceability_by_correlation_id", lambda _: [])

    with pytest.raises(api.HTTPException) as error:
        api.query_traceability(CORRELATION_ID)

    assert error.value.status_code == 404


def test_app_registra_rutas_esperadas():
    paths = {route.path for route in api.app.routes}
    assert "/health" in paths
    assert "/api/events/health" in paths
    assert "/events/health" in paths
    assert "/events/{correlation_id}" in paths
    assert "/api/events/{correlation_id}" in paths


def test_endpoint_rechaza_correlation_id_invalido_antes_de_consultar(monkeypatch):
    monkeypatch.setattr(
        traceability,
        "get_events_by_correlation_id",
        lambda _: pytest.fail("No debe consultar la base de datos"),
    )

    with pytest.raises(api.HTTPException) as error:
        api.query_traceability("not-a-uuid")

    assert error.value.status_code == 400


def test_query_events_rechaza_correlation_id_invalido_con_400():
    with pytest.raises(api.HTTPException) as error:
        api.query_events("not-a-uuid")

    assert error.value.status_code == 400


def test_event_store_ordena_historial_por_timestamp_y_id(monkeypatch):
    connection = MagicMock()
    connection.__enter__.return_value = connection
    cursor = MagicMock()
    connection.cursor.return_value.__enter__.return_value = cursor
    cursor.fetchall.return_value = []
    monkeypatch.setattr(event_store, "get_connection", lambda: connection)

    event_store.get_events_by_correlation_id(CORRELATION_ID)

    query = cursor.execute.call_args.args[0]
    assert "ORDER BY received_at ASC, id ASC" in query