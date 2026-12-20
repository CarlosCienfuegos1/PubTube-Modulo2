"""Contratos de envelope v2 de M1: selección por tipo y versión (issue #2)."""

import uuid
from datetime import datetime, timezone

import pytest
from jsonschema import ValidationError

from contract_validation import (
    supported_envelope_versions,
    validate_event_contract,
)

M1_V2_TYPES = ("m1.video.uploaded", "m1.metadata.updated")


def _event(event_type: str, version: int, payload: dict) -> dict:
    return {
        "id": str(uuid.uuid4()),
        "type": event_type,
        "version": version,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "correlationId": str(uuid.uuid4()),
        "causationId": None,
        "source": "module-1",
        "payload": payload,
    }


@pytest.mark.parametrize("event_type", M1_V2_TYPES)
def test_v2_de_m1_con_owner_id_es_valido(event_type):
    evento = _event(event_type, 2, {"contentId": "video-1", "ownerId": "user-1"})

    validate_event_contract(evento)


@pytest.mark.parametrize("event_type", M1_V2_TYPES)
def test_v1_de_m1_sigue_siendo_valido(event_type):
    evento = _event(event_type, 1, {"contentId": "video-1"})

    validate_event_contract(evento)


@pytest.mark.parametrize("event_type", M1_V2_TYPES)
@pytest.mark.parametrize(
    "payload",
    [
        {"contentId": "video-1"},  # ownerId ausente
        {"contentId": "video-1", "ownerId": ""},  # ownerId vacío
        {"contentId": "video-1", "ownerId": 123},  # ownerId de tipo inválido
    ],
)
def test_v2_de_m1_rechaza_owner_id_ausente_o_invalido(event_type, payload):
    evento = _event(event_type, 2, payload)

    with pytest.raises(ValidationError):
        validate_event_contract(evento)


def test_v2_de_un_tipo_no_soportado_es_rechazado():
    evento = _event("m3.publish.scheduled", 2, {"contentId": "video-1"})

    with pytest.raises(ValidationError):
        validate_event_contract(evento)


@pytest.mark.parametrize("event_type", M1_V2_TYPES)
def test_version_no_soportada_es_rechazada(event_type):
    evento = _event(event_type, 3, {"contentId": "video-1", "ownerId": "user-1"})

    with pytest.raises(ValidationError):
        validate_event_contract(evento)


def test_supported_envelope_versions_por_tipo():
    for event_type in M1_V2_TYPES:
        assert supported_envelope_versions(event_type) == (1, 2)
    assert supported_envelope_versions("m3.publish.scheduled") == (1,)
    assert supported_envelope_versions("m4.team.notified") == (1,)
