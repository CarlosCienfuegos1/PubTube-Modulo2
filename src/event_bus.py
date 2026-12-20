"""
event_bus.py — SDK interno de publicación/suscripción de eventos (US-B1b).

Este módulo es la librería cliente central de PubTube-Modulo2. Cualquier módulo
del sistema (M1, M3, M4, etc.) lo importa para publicar y consumir eventos del
exchange 'pubtube.events' sin necesidad de escribir código de bajo nivel de pika
ni gestionar la reconexión manualmente.

Diseño:
    - publish_event(): publica un evento validado al exchange topic.
    - subscribe_events(): bloquea el hilo y consume eventos de una cola,
      reconectándose automáticamente si el broker cae.

Ambas funciones manejan la reconexión con retroceso exponencial, lo que significa
que si el broker RabbitMQ está caído, el cliente esperará 1s, 2s, 4s... antes de
reintentar, evitando saturar la red con reintentos agresivos.
"""

import inspect
import threading
import time
import logging
import uuid
from datetime import datetime, timezone
from typing import Any, Callable, Dict, List, Optional

import pika
import pika.exceptions
from pydantic import ValidationError
from jsonschema import ValidationError as JsonSchemaValidationError

from config import (
    RABBITMQ_HOST,
    RABBITMQ_PORT,
    RABBITMQ_USER,
    RABBITMQ_PASS,
    SCHEMA_REGISTRY_ENABLED,
)
from envelope import EventEnvelope
from contract_validation import validate_event_contract
from schema_registry_client import SchemaRegistryClient
from reliability import (
    DLQ_EXCHANGE,
    EXCHANGE_NAME as RELIABILITY_EXCHANGE_NAME,
    RETRY_MAX_BACKOFF_MS,
    RETRY_EXCHANGE,
    dlq_name,
    retry_queue_name,
    route_failed_message,
)

# ─── Constantes de configuración ─────────────────────────────────────────────

EXCHANGE_NAME = RELIABILITY_EXCHANGE_NAME
EXCHANGE_TYPE = "topic"

# Número máximo de reintentos antes de rendirse
MAX_RETRIES = 10

# Tiempo inicial de espera entre reintentos (en segundos)
INITIAL_BACKOFF = 1.0

# Factor multiplicador del backoff exponencial (cada intento espera el doble)
BACKOFF_FACTOR = 2.0

# Techo máximo de espera entre reintentos (evita esperar minutos enteros)
MAX_BACKOFF = 30.0

logger = logging.getLogger(__name__)


# ─── Función interna: crear conexión pika ────────────────────────────────────

def _build_connection_params() -> pika.ConnectionParameters:
    """
    Construye los parámetros de conexión a RabbitMQ usando la config del .env.

    Retorna un objeto ConnectionParameters listo para pasarle a
    pika.BlockingConnection(). Centralizar esto aquí garantiza que toda la
    librería use siempre las mismas credenciales y host definidos en el .env.
    """
    credentials = pika.PlainCredentials(RABBITMQ_USER, RABBITMQ_PASS)
    return pika.ConnectionParameters(
        host=RABBITMQ_HOST,
        port=RABBITMQ_PORT,
        credentials=credentials,
        # heartbeat: RabbitMQ envía pings cada N segundos para detectar
        # conexiones muertas. 60s es un valor seguro para LANs.
        heartbeat=60,
        # blocked_connection_timeout: si el broker bloquea la conexión porque
        # está saturado de memoria, lanza una excepción tras este tiempo.
        blocked_connection_timeout=300,
    )


def _connect_with_retry(max_retries: int = MAX_RETRIES) -> pika.BlockingConnection:
    """
    Intenta conectarse al broker con retroceso exponencial.

    Si la conexión falla (broker caído, credenciales incorrectas en ese momento,
    red inestable), espera INITIAL_BACKOFF segundos, luego el doble, el doble
    de eso, etc., hasta MAX_BACKOFF o hasta MAX_RETRIES intentos.

    Args:
        max_retries: número de intentos antes de lanzar la excepción.

    Returns:
        Una pika.BlockingConnection activa.

    Raises:
        pika.exceptions.AMQPConnectionError: si se agotaron los reintentos.
    """
    backoff = INITIAL_BACKOFF
    last_error: Exception = pika.exceptions.AMQPConnectionError("No se pudo conectar.")

    for attempt in range(1, max_retries + 1):
        try:
            logger.info(
                "Intentando conectar a RabbitMQ en %s:%s (intento %d/%d)…",
                RABBITMQ_HOST, RABBITMQ_PORT, attempt, max_retries,
            )
            conn = pika.BlockingConnection(_build_connection_params())
            logger.info("Conexión a RabbitMQ establecida.")
            return conn
        except pika.exceptions.AMQPConnectionError as exc:
            last_error = exc
            wait = min(backoff, MAX_BACKOFF)
            logger.warning(
                "Conexión fallida (intento %d/%d). Reintentando en %.1fs…",
                attempt, max_retries, wait,
            )
            time.sleep(wait)
            backoff *= BACKOFF_FACTOR

    raise last_error


# ─── API pública ──────────────────────────────────────────────────────────────

def _validate_with_registry(
    envelope: EventEnvelope,
    schema_registry_client: Optional[SchemaRegistryClient] = None,
) -> None:
    """Valida el payload contra el Schema Registry si está habilitado."""
    if schema_registry_client is None:
        if not SCHEMA_REGISTRY_ENABLED:
            return
        client = SchemaRegistryClient()
    else:
        client = schema_registry_client

    client.validate_payload(
        subject=envelope.type,
        payload=envelope.payload,
        version=envelope.version,
    )


def publish_event(
    routing_key: str,
    payload: Dict[str, Any],
    correlation_id: str,
    source: str,
    causation_id: Optional[str] = None,
    schema_registry_client: Optional[SchemaRegistryClient] = None,
) -> EventEnvelope:
    """
    Publica un evento al exchange 'pubtube.events'.

    Esta función construye un EventEnvelope validado (US-B2a) y lo serializa
    a JSON antes de publicarlo. Si el broker no está disponible, reintenta
    automáticamente con retroceso exponencial.

    Args:
        routing_key:    La routing key del evento según la convención
                        '<módulo>.<entidad>.<evento>', ej: 'm1.video.uploaded'.
        payload:        Diccionario con los datos del evento (body del mensaje).
        correlation_id: ID que une todos los eventos de un mismo flujo de negocio
                        (por ejemplo, el ID de la Saga de publicación de un video).
        source:         Identificador del módulo que emite el evento.
        causation_id:   (Opcional) ID del evento que provocó este evento. Permite
                        trazar la cadena causal entre eventos.

    Returns:
        El EventEnvelope que se publicó (útil para logging o pruebas).

    Raises:
        pydantic.ValidationError: si el payload no pasa la validación del esquema.
        pika.exceptions.AMQPConnectionError: si se agotaron los reintentos.

    Ejemplo de uso:
        from event_bus import publish_event

        envelope = publish_event(
            routing_key="m1.video.uploaded",
            payload={"contentId": "abc123", "storageUrl": "s3://..."},
            correlation_id="550e8400-e29b-41d4-a716-446655440000",
            source="module-1",
        )
        print(f"Evento publicado: {envelope.id}")
    """
    # Validamos el envelope antes de intentar publicar.
    # Si el payload es inválido, EventEnvelope lanza ValidationError aquí,
    # lo que cumple el criterio: "un evento malformado se rechaza antes de
    # publicarse" (US-B2a).
    if not correlation_id or not correlation_id.strip():
        raise ValueError(
            "'correlation_id' es obligatorio y no puede estar vacío. "
            "Debe ser un UUID válido."
        )
    if not routing_key or not routing_key.strip():
        raise ValueError("'routing_key' es obligatoria y no puede estar vacía.")

    envelope = EventEnvelope(
        id=str(uuid.uuid4()),
        type=routing_key,
        version=1,
        timestamp=datetime.now(timezone.utc).isoformat(),
        correlationId=correlation_id,
        causationId=causation_id,
        source=source,
        payload=payload,
    )
    return publish_envelope(
        envelope,
        routing_key=routing_key,
        confirm_delivery=True,
        schema_registry_client=schema_registry_client,
    )


def publish_envelope(
    envelope: EventEnvelope,
    routing_key: Optional[str] = None,
    confirm_delivery: bool = True,
    schema_registry_client: Optional[SchemaRegistryClient] = None,
) -> EventEnvelope:
    """
    Publica un EventEnvelope ya existente al exchange 'pubtube.events'.

    Permite publicar un envelope reconstruido (por ejemplo desde el Outbox)
    preservando su ID original, correlationId y causationId, evitando la
    generación de nuevos IDs que romperían la idempotencia aguas abajo (US-B4).

    Args:
        envelope:         Instancia válida de EventEnvelope.
        routing_key:      Routing key destino. Si es None o vacía, usa envelope.type.
        confirm_delivery: Se conserva por compatibilidad; Publisher Confirms se
                          habilita siempre para evitar publicaciones silenciosamente perdidas.

    Returns:
        El EventEnvelope publicado.

    Raises:
        ValueError: si envelope o routing_key no son válidos.
        pika.exceptions.AMQPConnectionError: si falla la conexión con el broker.
    """
    if envelope is None or not isinstance(envelope, EventEnvelope):
        raise ValueError("Se requiere una instancia válida de EventEnvelope.")

    rk = routing_key.strip() if (routing_key and routing_key.strip()) else envelope.type
    if not rk:
        raise ValueError("La routing key no puede estar vacía.")

    validate_event_contract(envelope.model_dump(mode="json"))
    _validate_with_registry(envelope, schema_registry_client)
    body = envelope.serialize()

    # _connect_with_retry ya maneja los reintentos de conexión con backoff.
    conn = _connect_with_retry()
    try:
        channel = conn.channel()

        channel.confirm_delivery()

        channel.exchange_declare(
            exchange=EXCHANGE_NAME,
            exchange_type=EXCHANGE_TYPE,
            durable=True,
        )
        channel.basic_publish(
            exchange=EXCHANGE_NAME,
            routing_key=rk,
            body=body,
            mandatory=True,
            properties=pika.BasicProperties(
                delivery_mode=2,           # persistente: sobrevive a reinicios del broker
                content_type="application/json",
                correlation_id=envelope.correlationId,
            ),
        )
        logger.info(
            "Evento publicado: correlationId=%s type=%s state=%s notificationId=%s "
            "id=%s routing_key=%s",
            envelope.correlationId,
            envelope.type,
            envelope.payload.get("state", envelope.payload.get("failedState")),
            envelope.payload.get("notificationId"),
            envelope.id,
            rk,
        )
    finally:
        conn.close()
    return envelope


def subscribe_events(
    queue: str,
    routing_keys: List[str],
    on_event: Callable[..., None],
    auto_ack: bool = False,
    idempotent: bool = True,
    manual_ack: bool = False,
    stop_event: Optional[threading.Event] = None,
    schema_registry_client: Optional[SchemaRegistryClient] = None,
) -> None:
    """
    Suscribe a una o más routing keys y comienza a consumir eventos de forma
    indefinida. Si el broker cae, reconecta automáticamente con retroceso
    exponencial y retoma el consumo.

    El desarrollador que usa esta función solo necesita escribir una función
    limpia que reciba el EventEnvelope. El SDK se ocupa internamente de:
      - El ACK/NACK a RabbitMQ.
      - La consulta a la tabla `processed_events` para filtrar duplicados.
      - La reconexión automática al broker.

    Args:
        queue:        Nombre de la cola durable a consumir (ej: 'q.m4.experience').
                      Debe existir ya en el broker (definida en definitions.json)
                      o se declarará idempotentemente en la primera conexión.
        routing_keys: Lista de routing keys a vincular a la cola, ej:
                      ['m1.video.uploaded', 'm3.publish.completed'].
        on_event:     Función callback del usuario. Soporta dos firmas:

                      Firma simple (recomendada — Opción 2: el SDK gestiona todo):
                          on_event(envelope: EventEnvelope) -> None

                      Firma extendida (recibe el canal pika para casos avanzados):
                          on_event(envelope, channel) -> None
                          on_event(envelope, channel, method) -> None

                      Con el valor por defecto ``manual_ack=False`` el SDK confirma
                      el mensaje después de que el callback retorna sin excepción.
                      No hagas ACK manual dentro del callback en ese modo.

        auto_ack:     Flag legado. Si True, desactiva el middleware de idempotencia
                      (el SDK siempre consume con ACK manual interno). En modo
                      directo el SDK confirma tras el éxito del callback.
        idempotent:   Si True (por defecto), el SDK envuelve automáticamente
                      `on_event` con el middleware de idempotencia (Opción 2):
                      consulta `processed_events`, filtra duplicados y gestiona
                      el ACK/NACK. Requiere PostgreSQL disponible.
                      Si False, se usa el modo directo: el callback procesa el
                      evento y el SDK confirma tras su retorno exitoso
                      (o enruta el fallo a retry/DLQ si lanza una excepción).
        manual_ack:   Si True, el callback asume el control total del ACK/NACK.
                      Desactiva el middleware de idempotencia y el SDK no confirma
                      ni reencola automáticamente; las excepciones del callback se
                      propagan para que el broker reencole el mensaje.
        stop_event:   Evento opcional (``threading.Event``) para detener el
                      consumidor de forma ordenada desde otro hilo: al activarse
                      se cancela el consumo, se cierra el canal/conexión y la
                      función retorna.

    Raises:
        Exception: propaga cualquier excepción no recuperable del callback
                   (incluidas las excepciones en modo ``manual_ack=True``).

    Ejemplo de uso básico (Opción 2 — idempotencia automática recomendada):
        from event_bus import subscribe_events

        def procesar_video(envelope):
            # Firma limpia: solo el sobre del evento.
            # El SDK garantiza que esta función se ejecuta exactamente una vez
            # por evento, aunque RabbitMQ reentregue el mensaje.
            print(f"Video subido: {envelope.payload['contentId']}")

        subscribe_events(
            queue="q.m4.experience",
            routing_keys=["m1.video.uploaded", "m3.publish.completed"],
            on_event=procesar_video,
            # idempotent=True  ← es el valor por defecto, se puede omitir
        )
    """
    # ── Determinar número de parámetros del callback ──────────────────────────
    try:
        _n_params = len(inspect.signature(on_event).parameters)
    except (ValueError, TypeError):
        _n_params = 1

    # ── Aplicar el middleware de idempotencia si está habilitado ──────────────
    _middleware_callback: Optional[Callable[..., None]] = None
    if idempotent and not auto_ack and not manual_ack:
        from idempotency import make_idempotent_middleware
        try:
            from idempotency import init_idempotency_db
            init_idempotency_db()
        except Exception as exc:
            logger.debug(
                "[idempotency] init_idempotency_db no pudo conectar a PostgreSQL: %s",
                exc,
            )
        _middleware_callback = make_idempotent_middleware(queue, on_event)

    while True:
        if stop_event is not None and stop_event.is_set():
            logger.info("Suscriptor detenido antes de conectar (stop_event activado).")
            break
        try:
            conn = _connect_with_retry()
            channel = conn.channel()

            channel.exchange_declare(
                exchange=EXCHANGE_NAME,
                exchange_type=EXCHANGE_TYPE,
                durable=True,
            )
            channel.exchange_declare(
                exchange=RETRY_EXCHANGE,
                exchange_type="direct",
                durable=True,
            )
            channel.exchange_declare(
                exchange=DLQ_EXCHANGE,
                exchange_type="direct",
                durable=True,
            )

            # Declaramos la cola idempotentemente (si ya existe, no hace nada)
            channel.queue_declare(
                queue=queue,
                durable=True,
                arguments={
                    "x-dead-letter-exchange": RETRY_EXCHANGE,
                    "x-dead-letter-routing-key": queue,
                },
            )
            channel.queue_declare(
                queue=retry_queue_name(queue),
                durable=True,
                arguments={
                    "x-message-ttl": RETRY_MAX_BACKOFF_MS,
                    "x-dead-letter-exchange": "",
                    "x-dead-letter-routing-key": queue,
                },
            )
            channel.queue_bind(
                exchange=RETRY_EXCHANGE,
                queue=retry_queue_name(queue),
                routing_key=queue,
            )
            channel.queue_declare(queue=dlq_name(queue), durable=True)
            channel.queue_bind(
                exchange=DLQ_EXCHANGE,
                queue=dlq_name(queue),
                routing_key=queue,
            )

            # Vinculamos cada routing key a la cola
            for rk in routing_keys:
                channel.queue_bind(
                    exchange=EXCHANGE_NAME,
                    queue=queue,
                    routing_key=rk,
                )
                logger.info("Cola '%s' vinculada a routing key '%s'.", queue, rk)

            # prefetch_count=1: RabbitMQ solo entrega UN mensaje a la vez.
            # El siguiente mensaje no se entrega hasta que el actual tenga ACK.
            # Esto garantiza que el consumidor no se sature si procesa lento.
            channel.basic_qos(prefetch_count=1)

            def _on_message(ch, method, properties, body):
                """
                Callback interno que intercepta cada mensaje raw de pika,
                lo deserializa y valida como EventEnvelope, y llama al
                callback del usuario (on_event) ya posiblemente envuelto
                por el middleware de idempotencia.
                """
                try:
                    envelope = EventEnvelope.deserialize(body.decode("utf-8"))
                    validate_event_contract(envelope.model_dump(mode="json"))
                    _validate_with_registry(envelope, schema_registry_client)
                except (ValidationError, JsonSchemaValidationError, ValueError) as exc:
                    # Los mensajes inválidos siguen la misma política retry/DLQ.
                    logger.error(
                        "Mensaje inválido enrutado a retry/DLQ "
                        "(routing_key=%s): %s",
                        method.routing_key, exc,
                    )
                    route_failed_message(
                        ch, queue, method, properties, body, exc
                    )
                    return

                logger.info(
                    "Evento recibido: correlationId=%s type=%s state=%s "
                    "notificationId=%s id=%s",
                    envelope.correlationId,
                    envelope.type,
                    envelope.payload.get("state", envelope.payload.get("failedState")),
                    envelope.payload.get("notificationId"),
                    envelope.id,
                )
                if _middleware_callback is not None:
                    # Opción 2: Middleware transparente gestiona filtrado de duplicados,
                    # persistencia transaccional tras éxito, ACK y reintentos/DLQ (US-B3).
                    _middleware_callback(envelope, ch, method, properties, body)
                else:
                    # Modo directo (auto_ack=True, idempotent=False o manual_ack=True)
                    try:
                        if _n_params == 1:
                            on_event(envelope)
                        elif _n_params == 2:
                            on_event(envelope, ch)
                        else:
                            on_event(envelope, ch, method)
                    except Exception as exc:
                        if manual_ack:
                            # El callback es dueño del ACK/NACK: propagamos para que
                            # el broker reencole el mensaje al cerrarse el canal.
                            raise
                        # US-B3: Si falla en modo directo, enruta a la cola de reintentos o DLQ
                        try:
                            route_failed_message(ch, queue, method, properties, body, exc)
                        except Exception:
                            logger.exception(
                                "No se pudo enrutar el mensaje fallido a retry/DLQ; "
                                "se reencola el original (cola=%s).",
                                queue,
                            )
                            try:
                                ch.basic_nack(
                                    delivery_tag=method.delivery_tag,
                                    requeue=True,
                                )
                            except Exception:
                                logger.exception(
                                    "No se pudo reencolar el mensaje original (cola=%s).",
                                    queue,
                                )
                        return

                    if not manual_ack:
                        # El callback retornó sin excepción: su efecto ya quedó
                        # confirmado (p. ej. INSERT + COMMIT en PostgreSQL, o
                        # detección de duplicado). Recién ahora se confirma en el broker.
                        ch.basic_ack(delivery_tag=method.delivery_tag)

            channel.basic_consume(
                queue=queue,
                on_message_callback=_on_message,
                auto_ack=False,  # siempre False internamente; el ACK lo controla _on_message
            )

            if stop_event is not None:
                def _stop_watcher(
                    connection=conn,
                    active_channel=channel,
                    event=stop_event,
                ) -> None:
                    event.wait()
                    try:
                        connection.add_callback_threadsafe(
                            active_channel.stop_consuming
                        )
                    except Exception:
                        logger.debug(
                            "No se pudo solicitar stop_consuming (conexión ya cerrada)."
                        )

                threading.Thread(
                    target=_stop_watcher,
                    name=f"stop-watcher-{queue}",
                    daemon=True,
                ).start()

            logger.info(
                "Suscriptor iniciado. Escuchando en cola '%s'. Presiona Ctrl+C para salir.",
                queue,
            )
            channel.start_consuming()

            if stop_event is not None and stop_event.is_set():
                try:
                    if getattr(channel, "is_open", False):
                        channel.close()
                except Exception:
                    logger.debug("No se pudo cerrar el canal al detener el suscriptor.")
                try:
                    if getattr(conn, "is_open", False):
                        conn.close()
                except Exception:
                    logger.debug("No se pudo cerrar la conexión al detener el suscriptor.")
                logger.info("Suscriptor detenido de forma ordenada (stop_event).")
                break

        except KeyboardInterrupt:
            logger.info("Suscriptor detenido por el usuario (Ctrl+C).")
            break

        except (
            pika.exceptions.AMQPConnectionError,
            pika.exceptions.StreamLostError,
            pika.exceptions.ConnectionClosedByBroker,
            pika.exceptions.AMQPHeartbeatTimeout,
        ) as exc:
            # Error de red o broker caído: reconectamos automáticamente
            logger.warning(
                "Conexión perdida con el broker: %s. Reconectando en %.1fs…",
                exc, INITIAL_BACKOFF,
            )
            time.sleep(INITIAL_BACKOFF)
            # El bucle while True se encarga de reintentar

        except Exception as exc:
            # Error inesperado en el callback del usuario: lo propagamos
            logger.error("Error inesperado en el consumidor: %s", exc)
            raise
