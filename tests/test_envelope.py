import json
import uuid

import pytest
from pydantic import ValidationError

from envelope import EventEnvelope


def valid_envelope_data():
    return {
        "id": "550e8400-e29b-41d4-a716-446655440011",
        "type": "m1.video.uploaded",
        "version": 1,
        "timestamp": "2026-01-01T00:00:00+00:00",
        "correlationId": "550e8400-e29b-41d4-a716-446655440012",
        "source": "module-1",
        "payload": {"contentId": "video-1"},
    }


def test_envelope_requiere_todos_los_campos_del_contrato():
    values = valid_envelope_data()
    evento = EventEnvelope(**values)

    assert evento.id == values["id"]
    assert evento.source == "module-1"
    assert evento.payload == {"contentId": "video-1"}

    for field in ("id", "type", "version", "timestamp", "correlationId", "source", "payload"):
        invalid = valid_envelope_data()
        del invalid[field]
        with pytest.raises(ValidationError):
            EventEnvelope(**invalid)


def test_envelope_causation_id_es_opcional():
    evento = EventEnvelope(**valid_envelope_data())
    assert evento.causationId is None


@pytest.mark.parametrize("field", ["id", "correlationId", "causationId"])
@pytest.mark.parametrize("value", ["not-a-uuid", "550e8400e29b41d4a716446655440000"])
def test_envelope_rechaza_uuid_no_canonico(field, value):
    values = valid_envelope_data()
    values[field] = value
    with pytest.raises(ValidationError):
        EventEnvelope(**values)


def test_envelope_serializa_y_deserializa_json_valido():
    evento = EventEnvelope(**valid_envelope_data())
    data = json.loads(evento.serialize())

    assert set(valid_envelope_data()).issubset(data)
    assert EventEnvelope.deserialize(evento.serialize()) == evento


def test_envelope_acepta_payload_anidado():
    payload = {"contentId": "video-1", "meta": {"size": 123, "format": "mp4"}}
    values = valid_envelope_data()
    values["payload"] = payload

    evento = EventEnvelope(**values)
    assert evento.payload == payload


def test_envelope_ignora_campos_nuevos_forward_compatibility():
    values = valid_envelope_data()
    values["version"] = 2
    values["newField"] = "future"
    evento = EventEnvelope.model_validate(values)

    assert evento.version == 2
    assert not hasattr(evento, "newField")


def test_envelope_propaga_correlation_y_causation():
    evento1 = EventEnvelope(**valid_envelope_data())
    evento2 = EventEnvelope.create_child_from(evento1, "m1.video.processed")
    evento3 = EventEnvelope.create_child_from(evento2, "m4.team.notified")

    assert evento1.causationId is None
    assert evento2.correlationId == evento1.correlationId
    assert evento2.causationId == evento1.id
    assert evento3.correlationId == evento1.correlationId
    assert evento3.causationId == evento2.id
    assert uuid.UUID(evento2.id)
