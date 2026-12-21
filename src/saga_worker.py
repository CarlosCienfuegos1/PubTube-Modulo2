"""Worker RabbitMQ de la Saga. Ejecutar con `python src/saga_worker.py`."""

from __future__ import annotations

import logging
import threading
import time

from event_bus import subscribe_events
from saga_orchestrator import SAGA_EVENTS, SAGA_QUEUE, SagaOrchestrator
from saga_store import SagaRepository

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


def main() -> None:
    repository = SagaRepository()
    repository.init_db()
    orchestrator = SagaOrchestrator(repository)

    def timeout_loop() -> None:
        while True:
            try:
                orchestrator.expire_due()
            except Exception:
                logger.exception("Error revisando timeouts de Saga")
            time.sleep(1)

    threading.Thread(target=timeout_loop, daemon=True).start()

    def handle_event(envelope, _channel, method):
        routing_key = getattr(method, "routing_key", None)
        saga = orchestrator.handle(envelope, routing_key=routing_key)
        logger.info(
            "Saga event processed: correlationId=%s type=%s routingKey=%s state=%s notificationId=%s",
            envelope.correlationId,
            envelope.type,
            routing_key,
            saga.state.value,
            saga.pending_notification_id or envelope.payload.get("notificationId"),
        )
        return saga

    subscribe_events(
        queue=SAGA_QUEUE,
        routing_keys=SAGA_EVENTS,
        on_event=handle_event,
        idempotent=True,
    )


if __name__ == "__main__":
    main()
