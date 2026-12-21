"""
Test de integración: prueba el flujo real publish -> exchange -> binding -> consumer.

Requiere que RabbitMQ esté corriendo (docker compose up -d) y que el .env
tenga las credenciales correctas. Si el broker no está disponible, el test
se salta automáticamente en vez de fallar (útil para correr la suite en CI
sin necesitar un broker levantado, si así lo definen más adelante).

Correr con:
    pytest tests/test_integration_rabbitmq.py -v
"""
import json
import time
import uuid
from pathlib import Path

import pika
import pika.exceptions
import pytest

from config import RABBITMQ_HOST, RABBITMQ_PORT, RABBITMQ_USER, RABBITMQ_PASS
from envelope import EventEnvelope
from saga_orchestrator import SAGA_EVENTS

EXCHANGE_NAME = "pubtube.events"


def test_definiciones_incluyen_topologia_de_notificaciones_y_saga():
    definitions = json.loads(
        (Path(__file__).resolve().parent.parent / "rabbitmq" / "definitions.json")
        .read_text(encoding="utf-8")
    )
    queues = {queue["name"]: queue for queue in definitions["queues"]}
    bindings = {
        (binding["source"], binding["routing_key"], binding["destination"])
        for binding in definitions["bindings"]
    }

    notifications = queues["q.m4.notifications"]["arguments"]
    assert notifications["x-dead-letter-exchange"] == "pubtube.events.retry"
    assert notifications["x-dead-letter-routing-key"] == "q.m4.notifications"
    assert queues["q.m4.notifications.retry"]["arguments"]["x-message-ttl"] == 30000
    assert queues["q.m4.notifications.retry"]["arguments"]["x-dead-letter-exchange"] == ""
    assert ("pubtube.events", "m2.notify.requested", "q.m4.notifications") in bindings
    assert ("pubtube.events", "m3.publish.completed", "q.m4.notifications") in bindings
    assert ("pubtube.events", "m3.publish.failed", "q.m4.notifications") in bindings
    assert (
        "pubtube.events.retry",
        "q.m4.notifications",
        "q.m4.notifications.retry",
    ) in bindings
    assert (
        "pubtube.events.dlq",
        "q.m4.notifications",
        "q.m4.notifications.dlq",
    ) in bindings
    assert ("pubtube.events", "m2.publish.execute", "q.m3.publish") in bindings
    assert ("pubtube.events", "m2.publish.rollback", "q.m1.content") in bindings
    assert ("pubtube.events", "m4.team.notified", "q.m2.saga") in bindings
    assert ("pubtube.events", "m4.team.notified", "q.m4.experience") not in bindings
    assert SAGA_EVENTS == [
        "m3.publish.scheduled",
        "m3.publish.completed",
        "m3.publish.failed",
        "m4.team.notified",
        "m4.notify.failed",
    ]


def _get_connection():
    credentials = pika.PlainCredentials(RABBITMQ_USER, RABBITMQ_PASS)
    parameters = pika.ConnectionParameters(
        host=RABBITMQ_HOST, port=RABBITMQ_PORT, credentials=credentials
    )
    return pika.BlockingConnection(parameters)


@pytest.fixture
def rabbitmq_channel():
    """Se conecta a RabbitMQ; si no está disponible, salta el test en vez de fallar."""
    try:
        connection = _get_connection()
    except pika.exceptions.AMQPConnectionError:
        pytest.skip("RabbitMQ no está disponible (¿corriste 'docker compose up -d'?)")
    channel = connection.channel()
    channel.exchange_declare(exchange=EXCHANGE_NAME, exchange_type="topic", durable=True)
    yield channel
    connection.close()


def test_exchange_pubtube_events_existe(rabbitmq_channel):
    """El exchange debe existir y ser declarable sin error (passive check)."""
    # exchange_declare con passive=True lanza excepción si el exchange no existe
    rabbitmq_channel.exchange_declare(exchange=EXCHANGE_NAME, passive=True)


def test_publish_y_consume_evento_end_to_end(rabbitmq_channel):
    """
    Publica un evento con routing key 'video.uploaded' a una cola de prueba
    exclusiva de este test, y confirma que se puede consumir de vuelta con
    el mismo contenido.
    """
    queue_name = f"test.integration.{uuid.uuid4().hex[:8]}"
    routing_key = "video.uploaded"

    # Cola exclusiva y auto-eliminable para no ensuciar el broker con cada corrida.
    # exclusive=True es obligatorio junto con durable=False en RabbitMQ 4.x:
    # las colas transitorias no-exclusivas ("transient_nonexcl_queues") fueron
    # deprecadas y ya no se permiten por defecto.
    rabbitmq_channel.queue_declare(queue=queue_name, durable=False, exclusive=True, auto_delete=True)
    rabbitmq_channel.queue_bind(exchange=EXCHANGE_NAME, queue=queue_name, routing_key=routing_key)

    correlation_id = str(uuid.uuid4())
    evento = EventEnvelope(
        id=str(uuid.uuid4()),
        type="video.uploaded",
        version=1,
        timestamp="2026-01-01T00:00:00Z",
        correlationId=correlation_id,
        source="module-1",
        payload={"contentId": "test_video"}
    )

    rabbitmq_channel.basic_publish(
        exchange=EXCHANGE_NAME,
        routing_key=routing_key,
        body=evento.model_dump_json(),
        properties=pika.BasicProperties(delivery_mode=2, content_type="application/json"),
    )

    # Esperar un momento a que el mensaje quede disponible en la cola
    time.sleep(0.5)

    method_frame, header_frame, body = rabbitmq_channel.basic_get(queue=queue_name, auto_ack=True)

    assert method_frame is not None, "No llegó ningún mensaje a la cola de prueba"
    assert method_frame.routing_key == routing_key

    recibido = EventEnvelope.model_validate_json(body)
    assert recibido.correlationId == correlation_id
    assert recibido.type == "video.uploaded"
    assert recibido.payload == {"contentId": "test_video"}