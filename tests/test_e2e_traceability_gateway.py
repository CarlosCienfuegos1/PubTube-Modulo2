"""E2E de trazabilidad a través del Gateway de M4 (opt-in).

Publica dos o más flujos de eventos (simulando el flujo de la UI) y consulta
cada traza por M4 con autorización JWT, comprobando que el primer flujo no
bloquea a los siguientes.

Se ejecuta solo si están definidas las variables:
  - M4_GATEWAY_URL: URL base del Gateway del Módulo 4.
  - M4_JWT_TOKEN:   JWT de usuario (`kind: "user"` o `role: "user"`) con `sub`.
Opcional:
  - M4_TRACE_PATH:  plantilla del endpoint (default `/api/events/{correlationId}`).

El Gateway de M4 debe tener habilitada su política de propiedad de eventos:
  GATEWAY_EVENT_OWNER_CONTRACT_ENABLED=true
  GATEWAY_EVENT_OWNER_TRUSTED_SOURCES=module-1,module-3
Los flujos publicados incluyen `payload.ownerId = sub` del JWT para que la
autorización de M4 permita devolver las trazas.

Ejemplo:
  M4_GATEWAY_URL=http://127.0.0.1:8000 M4_JWT_TOKEN="$JWT" \
    python -m pytest tests/test_e2e_traceability_gateway.py -v
"""
from __future__ import annotations

import importlib.util
import os
import threading
import time
from pathlib import Path

import pika
import pytest
from fastapi.testclient import TestClient

import api
import event_store_consumer
from config import (
    RABBITMQ_HOST,
    RABBITMQ_PASS,
    RABBITMQ_PORT,
    RABBITMQ_USER,
)
from event_bus import subscribe_events
from event_store import get_connection, get_events_by_correlation_id, init_db

ROOT = Path(__file__).resolve().parent.parent
SCRIPT_PATH = ROOT / "scripts" / "e2e_trace_check.py"
EVENT_STORE_QUEUE = "q.m2.event_store"


def _load_e2e_module():
    spec = importlib.util.spec_from_file_location("e2e_trace_check", SCRIPT_PATH)
    module = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(module)
    return module


def _rabbit_available() -> bool:
    try:
        credentials = pika.PlainCredentials(RABBITMQ_USER, RABBITMQ_PASS)
        conn = pika.BlockingConnection(
            pika.ConnectionParameters(
                host=RABBITMQ_HOST, port=RABBITMQ_PORT, credentials=credentials
            )
        )
        conn.close()
        return True
    except Exception:
        return False


def _postgres_available() -> bool:
    try:
        conn = get_connection()
        conn.close()
        return True
    except Exception:
        return False


def _queue_consumer_count(queue: str) -> int:
    credentials = pika.PlainCredentials(RABBITMQ_USER, RABBITMQ_PASS)
    conn = pika.BlockingConnection(
        pika.ConnectionParameters(
            host=RABBITMQ_HOST, port=RABBITMQ_PORT, credentials=credentials
        )
    )
    try:
        channel = conn.channel()
        try:
            frame = channel.queue_declare(queue=queue, passive=True)
            return frame.method.consumer_count
        except pika.exceptions.ChannelClosedByBroker:
            return 0
    finally:
        try:
            if conn.is_open:
                conn.close()
        except Exception:
            pass


@pytest.fixture
def gateway_settings():
    gateway_url = os.getenv("M4_GATEWAY_URL", "").strip()
    token = os.getenv("M4_JWT_TOKEN", "").strip()
    if not gateway_url or not token:
        pytest.skip(
            "E2E con M4 omitido: definir M4_GATEWAY_URL y M4_JWT_TOKEN cuando "
            "la autorización del Gateway de M4 esté habilitada."
        )
    if not _rabbit_available():
        pytest.skip("RabbitMQ no está disponible para publicar los flujos E2E")
    if not _postgres_available():
        pytest.skip("PostgreSQL no está disponible para el Event Store")
    init_db()
    return {
        "gateway_url": gateway_url,
        "token": token,
        "path_template": os.getenv("M4_TRACE_PATH", "/api/events/{correlationId}"),
    }


def test_e2e_flujos_ui_y_consultas_de_trazas_a_traves_de_m4(gateway_settings):
    e2e = _load_e2e_module()
    stop_event = threading.Event()
    thread = threading.Thread(
        target=subscribe_events,
        kwargs={
            "queue": EVENT_STORE_QUEUE,
            "routing_keys": ["#"],
            "on_event": event_store_consumer.callback,
            "idempotent": False,
            "stop_event": stop_event,
        },
        daemon=True,
        name="event-store-e2e-consumer",
    )
    thread.start()
    try:
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline and _queue_consumer_count(EVENT_STORE_QUEUE) < 1:
            time.sleep(0.1)
        assert _queue_consumer_count(EVENT_STORE_QUEUE) >= 1, (
            "No se pudo levantar el consumidor del Event Store para el E2E"
        )

        traces = e2e.run_e2e(
            gateway_url=gateway_settings["gateway_url"],
            token=gateway_settings["token"],
            flows=2,
            timeout_seconds=20.0,
            path_template=gateway_settings["path_template"],
        )

        assert len(traces) == 2
        correlations = [trace["correlationId"] for trace in traces]
        assert len(set(correlations)) == 2
        for trace in traces:
            types = [event["type"] for event in trace["events"]]
            for expected in e2e.EXPECTED_FLOW_TYPES:
                assert expected in types
            # Orden cronológico del envelope (la API de M4 ordena así).
            timestamps = [event["timestamp"] for event in trace["events"]]
            assert timestamps == sorted(timestamps)

        # La consulta directa a M2 confirma las mismas trazas persistidas.
        client = TestClient(api.app)
        for correlation_id in correlations:
            direct = client.get(f"/api/events/{correlation_id}")
            assert direct.status_code == 200
            assert direct.json()["correlationId"] == correlation_id
            assert get_events_by_correlation_id(correlation_id)
    finally:
        stop_event.set()
        thread.join(timeout=10)
        _cleanup_events()


def _cleanup_events() -> None:
    """Borra solo las filas E2E creadas por este test (contentId e2e-video-*)."""
    try:
        with get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "DELETE FROM events WHERE payload->>'contentId' LIKE 'e2e-video-%'"
                )
            conn.commit()
    except Exception:
        pass
