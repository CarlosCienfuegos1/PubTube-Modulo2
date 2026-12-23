"""Pruebas de integración del Event Store con RabbitMQ y PostgreSQL reales.

Cubren el issue de ACK omitido en modo directo:
  - dos eventos distintos seguidos se persisten y se consultan;
  - la reentrega de un evento ya persistido no duplica filas;
  - un fallo temporal de PostgreSQL se reintenta y luego persiste una sola vez;
  - al agotar los intentos el mensaje queda en la DLQ sin perderse;
  - un reinicio del consumidor recupera pendientes sin duplicar;
  - (opt-in) una caída real de PostgreSQL se recupera al volver la base.

Requiere `docker compose up -d` (RabbitMQ + PostgreSQL). Si los servicios no
están disponibles, los tests se saltan automáticamente.
"""
from __future__ import annotations

import os
import shutil
import subprocess
import threading
import time
import uuid
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Iterator, Optional

import pika
import psycopg
import pytest

import event_store_consumer
from config import (
    POSTGRES_DB,
    POSTGRES_HOST,
    POSTGRES_PASSWORD,
    POSTGRES_PORT,
    POSTGRES_USER,
    RABBITMQ_HOST,
    RABBITMQ_PASS,
    RABBITMQ_PORT,
    RABBITMQ_USER,
)
from envelope import EventEnvelope
from event_bus import publish_envelope, subscribe_events
from event_store import get_connection, get_events_by_correlation_id, init_db
from reliability import dlq_name, retry_queue_name

ROOT = Path(__file__).resolve().parent.parent


# ─── Conexiones y espera ──────────────────────────────────────────────────────

def _rabbit_connection() -> pika.BlockingConnection:
    credentials = pika.PlainCredentials(RABBITMQ_USER, RABBITMQ_PASS)
    parameters = pika.ConnectionParameters(
        host=RABBITMQ_HOST,
        port=RABBITMQ_PORT,
        credentials=credentials,
        heartbeat=60,
        blocked_connection_timeout=10,
    )
    return pika.BlockingConnection(parameters)


def _postgres_available() -> bool:
    try:
        conn = psycopg.connect(
            host=POSTGRES_HOST,
            port=POSTGRES_PORT,
            dbname=POSTGRES_DB,
            user=POSTGRES_USER,
            password=POSTGRES_PASSWORD,
            connect_timeout=2,
        )
        conn.close()
        return True
    except Exception:
        return False


def _rabbit_available() -> bool:
    try:
        conn = _rabbit_connection()
        conn.close()
        return True
    except Exception:
        return False


@pytest.fixture(scope="module", autouse=True)
def _require_services():
    if not _postgres_available():
        pytest.skip("PostgreSQL no está disponible (¿corriste 'docker compose up -d'?)")
    if not _rabbit_available():
        pytest.skip("RabbitMQ no está disponible (¿corriste 'docker compose up -d'?)")
    init_db()


@pytest.fixture
def isolated_queue() -> Iterator[tuple[str, str, list[str]]]:
    suffix = uuid.uuid4().hex[:8]
    queue = f"q.m2.event_store.test.{suffix}"
    routing_key = f"m2.test.event_store.{suffix}"
    correlation_ids: list[str] = []
    try:
        yield queue, routing_key, correlation_ids
    finally:
        _delete_queues(queue)
        _delete_events(correlation_ids)


def wait_until(
    predicate: Callable[[], Any],
    *,
    timeout: float = 15.0,
    interval: float = 0.05,
    message: str = "condición no cumplida",
) -> None:
    deadline = time.monotonic() + timeout
    last_error: Optional[BaseException] = None
    while time.monotonic() < deadline:
        try:
            if predicate():
                return
        except Exception as exc:  # tolerar errores transitorios durante el polling
            last_error = exc
        time.sleep(interval)
    pytest.fail(
        f"Timeout ({timeout}s) esperando: {message}. Último error: {last_error!r}"
    )


def _queue_counts(queue: str) -> Optional[tuple[int, int]]:
    """Devuelve (ready, consumers) o None si la cola aún no existe."""
    conn = None
    try:
        conn = _rabbit_connection()
        channel = conn.channel()
        try:
            frame = channel.queue_declare(queue=queue, passive=True)
            return frame.method.message_count, frame.method.consumer_count
        except pika.exceptions.ChannelClosedByBroker:
            return None
    finally:
        if conn is not None:
            try:
                if conn.is_open:
                    conn.close()
            except Exception:
                pass


def _delete_queues(queue: str) -> None:
    conn = None
    try:
        conn = _rabbit_connection()
        for name in (queue, retry_queue_name(queue), dlq_name(queue)):
            channel = conn.channel()
            try:
                channel.queue_delete(queue=name)
            except Exception:
                pass
            finally:
                try:
                    if channel.is_open:
                        channel.close()
                except Exception:
                    pass
    except Exception:
        pass
    finally:
        if conn is not None:
            try:
                if conn.is_open:
                    conn.close()
            except Exception:
                pass


def _delete_events(correlation_ids: list[str]) -> None:
    if not correlation_ids:
        return
    try:
        with get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "DELETE FROM events WHERE correlation_id::text = ANY(%s)",
                    (correlation_ids,),
                )
            conn.commit()
    except Exception:
        pass


# ─── Eventos y consumidor ─────────────────────────────────────────────────────

def _new_event(routing_key: str, correlation_id: str, content_id: str) -> EventEnvelope:
    return EventEnvelope(
        id=str(uuid.uuid4()),
        type=routing_key,
        version=1,
        timestamp=datetime.now(timezone.utc).isoformat(),
        correlationId=correlation_id,
        causationId=None,
        source="module-2",
        payload={"contentId": content_id},
    )


def _new_m1_v2_event(
    routing_key: str, correlation_id: str, owner_id: str
) -> EventEnvelope:
    """Envelope v2 de M1 con payload.ownerId (issue #2)."""
    return EventEnvelope(
        id=str(uuid.uuid4()),
        type=routing_key,
        version=2,
        timestamp=datetime.now(timezone.utc).isoformat(),
        correlationId=correlation_id,
        causationId=None,
        source="module-1",
        payload={
            "contentId": f"video-v2-{uuid.uuid4().hex[:8]}",
            "ownerId": owner_id,
            "checksum": "checksum-v2",
            "storageUrl": "s3://videos/video.mp4",
        },
    )


def _publish(envelope: EventEnvelope, routing_key: str) -> EventEnvelope:
    publish_envelope(envelope, routing_key=routing_key)
    return envelope


@contextmanager
def running_consumer(
    queue: str,
    routing_key: str,
    *,
    on_event: Optional[Callable[[EventEnvelope], None]] = None,
) -> Iterator[list[str]]:
    """Levanta el consumidor real del Event Store en un hilo y lo detiene ordenadamente."""
    stop_event = threading.Event()
    received: list[str] = []

    def _handler(envelope: EventEnvelope) -> None:
        received.append(envelope.id)
        if on_event is not None:
            on_event(envelope)
        else:
            event_store_consumer.callback(envelope)

    thread = threading.Thread(
        target=subscribe_events,
        kwargs={
            "queue": queue,
            "routing_keys": [routing_key],
            "on_event": _handler,
            "idempotent": False,
            "stop_event": stop_event,
        },
        daemon=True,
        name=f"event-store-test-{queue}",
    )
    thread.start()
    try:
        wait_until(
            lambda: (_queue_counts(queue) or (0, 0))[1] >= 1,
            timeout=10,
            message=f"consumidor activo en {queue}",
        )
        yield received
    finally:
        stop_event.set()
        thread.join(timeout=10)
        assert not thread.is_alive(), f"El consumidor de {queue} no se detuvo a tiempo"


# ─── Tests ────────────────────────────────────────────────────────────────────

def test_dos_eventos_distintos_se_persisten_y_consultan(isolated_queue):
    queue, routing_key, correlation_ids = isolated_queue
    corr_a, corr_b = str(uuid.uuid4()), str(uuid.uuid4())
    correlation_ids.extend([corr_a, corr_b])

    with running_consumer(queue, routing_key) as received:
        event_a = _publish(_new_event(routing_key, corr_a, "video-a"), routing_key)
        event_b = _publish(_new_event(routing_key, corr_b, "video-b"), routing_key)

        # Con el bug original, B nunca se entregaba porque A quedaba sin ACK.
        wait_until(
            lambda: len(get_events_by_correlation_id(corr_a)) == 1
            and len(get_events_by_correlation_id(corr_b)) == 1,
            timeout=15,
            message="ambos eventos persistidos",
        )

        rows_a = get_events_by_correlation_id(corr_a)
        rows_b = get_events_by_correlation_id(corr_b)
        assert [str(r["id"]) for r in rows_a] == [event_a.id]
        assert [str(r["id"]) for r in rows_b] == [event_b.id]
        assert rows_a[0]["type"] == routing_key
        assert rows_b[0]["payload"] == {"contentId": "video-b"}
        assert set(received) == {event_a.id, event_b.id}

    # Consulta HTTP directa de M2 sobre los mismos datos persistidos.
    from fastapi.testclient import TestClient
    import api

    client = TestClient(api.app)
    response_a = client.get(f"/events/{corr_a}")
    assert response_a.status_code == 200
    assert response_a.json()["correlationId"] == corr_a
    assert [e["id"] for e in response_a.json()["events"]] == [event_a.id]

    response_b = client.get(f"/api/events/{corr_b}")
    assert response_b.status_code == 200
    assert response_b.json()["correlationId"] == corr_b
    assert [e["id"] for e in response_b.json()["events"]] == [event_b.id]


def test_reentrega_de_evento_persistido_no_duplica_filas(isolated_queue):
    queue, routing_key, correlation_ids = isolated_queue
    correlation_id = str(uuid.uuid4())
    correlation_ids.append(correlation_id)
    event = _new_event(routing_key, correlation_id, "video-dup")

    with running_consumer(queue, routing_key) as received:
        _publish(event, routing_key)
        wait_until(
            lambda: len(get_events_by_correlation_id(correlation_id)) == 1,
            message="primer evento persistido",
        )

        # Reentrega exacta: mismo id de envelope y misma correlación.
        _publish(event, routing_key)
        wait_until(
            lambda: received.count(event.id) == 2,
            message="reentrega procesada por el consumidor",
        )
        wait_until(
            lambda: len(get_events_by_correlation_id(correlation_id)) == 1,
            message="sin filas duplicadas",
        )

        # La cola sigue viva después del duplicado.
        corr_next = str(uuid.uuid4())
        correlation_ids.append(corr_next)
        event_next = _publish(_new_event(routing_key, corr_next, "video-next"), routing_key)
        wait_until(
            lambda: len(get_events_by_correlation_id(corr_next)) == 1,
            message="evento posterior procesado",
        )

    rows = get_events_by_correlation_id(correlation_id)
    assert len(rows) == 1
    assert str(rows[0]["id"]) == event.id
    assert len(get_events_by_correlation_id(corr_next)) == 1
    assert event_next.id in received
    assert (_queue_counts(queue) or (0, 0))[0] == 0


def test_evento_v2_de_m1_persiste_version_y_owner_id(isolated_queue):
    """Un envelope v2 de M1 se persiste con version=2 y conserva payload.ownerId."""
    queue, routing_key, correlation_ids = isolated_queue
    correlation_id = str(uuid.uuid4())
    correlation_ids.append(correlation_id)
    owner_id = "11111111-1111-4111-8111-111111111111"
    event = _new_m1_v2_event("m1.video.uploaded", correlation_id, owner_id)

    with running_consumer(queue, routing_key) as received:
        _publish(event, routing_key)
        wait_until(
            lambda: len(get_events_by_correlation_id(correlation_id)) == 1,
            message="evento v2 persistido",
        )

        # Reentrega exacta: mismo id de envelope y misma correlación.
        _publish(event, routing_key)
        wait_until(
            lambda: received.count(event.id) == 2,
            message="reentrega del evento v2 procesada",
        )
        wait_until(
            lambda: len(get_events_by_correlation_id(correlation_id)) == 1,
            message="sin filas duplicadas para el evento v2",
        )

    rows = get_events_by_correlation_id(correlation_id)
    assert len(rows) == 1
    assert rows[0]["version"] == 2
    assert rows[0]["type"] == "m1.video.uploaded"
    assert rows[0]["payload"]["ownerId"] == owner_id
    # Ni la cola principal ni la DLQ retienen mensajes del evento válido.
    assert (_queue_counts(queue) or (0, 0))[0] == 0
    assert (_queue_counts(dlq_name(queue)) or (0, 0))[0] == 0


def test_fallo_temporal_postgres_reintenta_y_recupera_sin_duplicar(
    isolated_queue, monkeypatch
):
    queue, routing_key, correlation_ids = isolated_queue
    correlation_id = str(uuid.uuid4())
    correlation_ids.append(correlation_id)

    real_insert = event_store_consumer.insert_event
    intentos: list[str] = []

    def insert_flaky(envelope: EventEnvelope, rk: str) -> bool:
        intentos.append(envelope.id)
        if len(intentos) == 1:
            raise psycopg.OperationalError("fallo temporal simulado de PostgreSQL")
        return real_insert(envelope, rk)

    monkeypatch.setattr(event_store_consumer, "insert_event", insert_flaky)

    with running_consumer(queue, routing_key):
        _publish(_new_event(routing_key, correlation_id, "video-retry"), routing_key)
        # El primer intento falla -> retry (1s) -> segundo intento persiste.
        wait_until(
            lambda: len(get_events_by_correlation_id(correlation_id)) == 1,
            timeout=20,
            message="evento recuperado tras reintento",
        )

    assert len(intentos) >= 2
    rows = get_events_by_correlation_id(correlation_id)
    assert len(rows) == 1
    assert (_queue_counts(dlq_name(queue)) or (0, 0))[0] == 0


def test_reintentos_agotados_envian_a_dlq_sin_perder_mensaje(
    isolated_queue, monkeypatch
):
    queue, routing_key, correlation_ids = isolated_queue
    correlation_id = str(uuid.uuid4())
    correlation_ids.append(correlation_id)

    intentos: list[str] = []

    def insert_siempre_falla(envelope: EventEnvelope, rk: str) -> bool:
        intentos.append(envelope.id)
        raise psycopg.OperationalError("PostgreSQL caído")

    monkeypatch.setattr(event_store_consumer, "insert_event", insert_siempre_falla)

    with running_consumer(queue, routing_key):
        event = _publish(_new_event(routing_key, correlation_id, "video-dlq"), routing_key)
        # 3 intentos: fallo original (retry 1s), fallo 2 (retry 2s), fallo 3 -> DLQ.
        wait_until(
            lambda: (_queue_counts(dlq_name(queue)) or (0, 0))[0] == 1,
            timeout=25,
            message="mensaje en DLQ tras 3 intentos",
        )

    assert len(intentos) >= 3
    assert len(get_events_by_correlation_id(correlation_id)) == 0
    assert (_queue_counts(queue) or (0, 0))[0] == 0
    assert (_queue_counts(retry_queue_name(queue)) or (0, 0))[0] == 0


def test_reinicio_del_consumidor_recupera_pendientes_sin_duplicar(
    isolated_queue,
):
    queue, routing_key, correlation_ids = isolated_queue
    corr_a, corr_b = str(uuid.uuid4()), str(uuid.uuid4())
    correlation_ids.extend([corr_a, corr_b])
    event_a = _new_event(routing_key, corr_a, "video-pending-a")
    event_b = _new_event(routing_key, corr_b, "video-pending-b")

    # Primer arranque: declara cola/bindings y luego se detiene.
    with running_consumer(queue, routing_key) as received_first:
        pass
    assert received_first == []

    # Con el consumidor detenido quedan mensajes pendientes en la cola durable.
    _publish(event_a, routing_key)
    wait_until(
        lambda: (_queue_counts(queue) or (0, 0))[0] == 1,
        message="mensaje pendiente en cola",
    )

    # Segundo arranque: recupera el pendiente.
    with running_consumer(queue, routing_key) as received_second:
        wait_until(
            lambda: len(get_events_by_correlation_id(corr_a)) == 1,
            message="pendiente recuperado tras reinicio",
        )
        assert event_a.id in received_second

    # Tercer arranque: llega un duplicado de A y un evento nuevo B.
    _publish(event_a, routing_key)
    _publish(event_b, routing_key)
    with running_consumer(queue, routing_key) as received_third:
        wait_until(
            lambda: len(get_events_by_correlation_id(corr_b)) == 1
            and received_third.count(event_a.id) == 1,
            message="duplicado y evento nuevo procesados tras reinicio",
        )

    assert len(get_events_by_correlation_id(corr_a)) == 1
    assert len(get_events_by_correlation_id(corr_b)) == 1
    assert (_queue_counts(queue) or (0, 0))[0] == 0


def test_postgres_outage_real_se_recupera_al_volver_la_base(
    isolated_queue, monkeypatch
):
    """Opt-in: pausa el contenedor Postgres de docker compose durante la prueba."""
    if os.getenv("RUN_POSTGRES_OUTAGE_TEST") != "1":
        pytest.skip("Definir RUN_POSTGRES_OUTAGE_TEST=1 para probar una caída real de Postgres")
    if shutil.which("docker") is None:
        pytest.skip("docker CLI no está disponible")

    queue, routing_key, correlation_ids = isolated_queue
    correlation_id = str(uuid.uuid4())
    correlation_ids.append(correlation_id)

    real_insert = event_store_consumer.insert_event
    intentos: list[str] = []

    def insert_observado(envelope: EventEnvelope, rk: str) -> bool:
        try:
            result = real_insert(envelope, rk)
        except Exception:
            intentos.append("fallo")
            raise
        intentos.append("ok")
        return result

    monkeypatch.setattr(event_store_consumer, "insert_event", insert_observado)

    compose_cmd = ["docker", "compose", "pause", "postgres"]
    with running_consumer(queue, routing_key):
        subprocess.run(compose_cmd, cwd=ROOT, check=True, capture_output=True, text=True)
        try:
            _publish(_new_event(routing_key, correlation_id, "video-outage"), routing_key)
            # El primer intento falla por timeout de conexión (~5s) y el SDK
            # publica la copia en la cola de retry.
            wait_until(
                lambda: "fallo" in intentos,
                timeout=15,
                interval=0.05,
                message="primer intento fallido por PostgreSQL pausado",
            )
        finally:
            subprocess.run(
                ["docker", "compose", "unpause", "postgres"],
                cwd=ROOT,
                check=False,
                capture_output=True,
                text=True,
            )

        wait_until(
            lambda: len(get_events_by_correlation_id(correlation_id)) == 1,
            timeout=25,
            message="evento persistido tras recuperar PostgreSQL",
        )

    assert "fallo" in intentos
    assert "ok" in intentos
    rows = get_events_by_correlation_id(correlation_id)
    assert len(rows) == 1
