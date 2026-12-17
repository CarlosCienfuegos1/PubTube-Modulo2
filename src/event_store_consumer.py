"""
Consumidor del Event Store v1.

Escucha la cola q.m2.event_store (bindeada a '#', recibe TODOS los eventos
que pasan por el exchange pubtube.events) y persiste cada uno en PostgreSQL
para auditoría y trazabilidad.

Correr con:
    python src/event_store_consumer.py
"""
import logging

from envelope import EventEnvelope
from event_bus import subscribe_events
from event_store import init_db, insert_event

QUEUE_NAME = "q.m2.event_store"

logger = logging.getLogger(__name__)


def callback(envelope: EventEnvelope) -> None:
    # idempotent=False: la PK events.id + ON CONFLICT DO NOTHING ya garantiza
    # idempotencia a nivel de Event Store. En modo directo, el SDK confirma el
    # mensaje (basic_ack) recién después de que este callback retorna, es decir,
    # después del COMMIT del INSERT o de detectar un duplicado ya persistido.
    insertado = insert_event(envelope, envelope.type)

    if insertado:
        logger.info(
            "Evento persistido: correlationId=%s type=%s id=%s",
            envelope.correlationId,
            envelope.type,
            envelope.id,
        )
    else:
        logger.info(
            "Evento duplicado ignorado: correlationId=%s type=%s id=%s",
            envelope.correlationId,
            envelope.type,
            envelope.id,
        )


def main() -> None:
    logging.basicConfig(level=logging.INFO)
    logger.info("Inicializando esquema de base de datos del Event Store")
    init_db()
    logger.info("Esquema listo")
    subscribe_events(
        queue=QUEUE_NAME,
        routing_keys=["#"],
        on_event=callback,
        idempotent=False,
    )


if __name__ == "__main__":
    main()
