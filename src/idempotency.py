"""
idempotency.py — Repositorio de idempotencia atómica y middleware (US-B4a / US-B4b).

Mantiene la tabla `processed_events` en PostgreSQL para garantizar que
dos copias del mismo evento —incluso si llegan de forma concurrente—
no puedan registrarse dos veces para el mismo consumidor.

La garantía se apoya en:
  1. PRIMARY KEY (event_id, consumer_id) → restricción única en BD.
  2. INSERT ... ON CONFLICT DO NOTHING → operación atómica en una sola
     sentencia SQL; PostgreSQL adquiere el lock a nivel de fila antes
     de que otra transacción pueda interferir.
  3. Captura defensiva de UniqueViolation por si se usara inserción
     directa sin ON CONFLICT (compatibilidad con extensiones futuras).

Uso básico (US-B4a):
    from idempotency import init_idempotency_db, try_register_event

    init_idempotency_db()                   # una vez al arrancar
    new = try_register_event("q.m4.experience", "550e8400-...")
    if new:
        # procesar el evento
        ...
    else:
        # duplicado → hacer ack y descartar
        ...

Uso recomendado — middleware automático en subscribe_events (US-B4b):
    from event_bus import subscribe_events

    def mi_handler(envelope):
        # Firma limpia: solo el sobre del evento.
        # El SDK gestiona el ACK, la idempotencia y el enrutamiento de fallos.
        print(f"Procesando: {envelope.payload['contentId']}")

    subscribe_events(
        queue="q.m4.experience",
        routing_keys=["m1.video.uploaded"],
        on_event=mi_handler,
        idempotent=True,  # activa el middleware (True por defecto)
    )
"""
from contextlib import contextmanager
import functools
import inspect
import logging
from typing import Callable, Generator, Optional

import pika
import psycopg
import psycopg.errors
from reliability import route_failed_message

from reliability import route_failed_message

logger = logging.getLogger(__name__)


# ─── DDL ─────────────────────────────────────────────────────────────────────

_CREATE_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS processed_events (
    event_id        TEXT        NOT NULL,
    consumer_id     TEXT        NOT NULL,
    processed_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (event_id, consumer_id)
);
"""
# Indice adicional para consultas solo por event_id (sin filtrar consumer_id).
_CREATE_INDEX_SQL = """
CREATE INDEX IF NOT EXISTS idx_processed_events_event_id
    ON processed_events (event_id);
"""


# ─── Conexion ─────────────────────────────────────────────────────────────────

def _get_connection() -> psycopg.Connection:
    """Abre y retorna una conexion fresca a PostgreSQL."""
    from config import (  # import lazy: solo se evalua al conectar, no al importar el modulo
        POSTGRES_HOST,
        POSTGRES_PORT,
        POSTGRES_DB,
        POSTGRES_USER,
        POSTGRES_PASSWORD,
    )
    return psycopg.connect(
        host=POSTGRES_HOST,
        port=POSTGRES_PORT,
        dbname=POSTGRES_DB,
        user=POSTGRES_USER,
        password=POSTGRES_PASSWORD,
        connect_timeout=2,
    )


# ─── Inicializacion ───────────────────────────────────────────────────────────

def init_idempotency_db() -> None:
    """
    Crea la tabla `processed_events` y sus indices si no existen.
    Idempotente: puede llamarse multiples veces sin efecto secundario.
    """
    with _get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(_CREATE_TABLE_SQL)
            cur.execute(_CREATE_INDEX_SQL)
        conn.commit()
    logger.info("[idempotency] Tabla 'processed_events' lista.")


# ─── Repositorio ─────────────────────────────────────────────────────────────

_INSERT_SQL = """
INSERT INTO processed_events (event_id, consumer_id, processed_at)
VALUES (%s, %s, now())
ON CONFLICT (event_id, consumer_id) DO NOTHING;
"""


def try_register_event(consumer_id: str, event_id: str) -> bool:
    """
    Intenta registrar atomicamente el par (event_id, consumer_id).

    Utiliza INSERT ... ON CONFLICT DO NOTHING para que la restriccion de
    clave primaria de la base de datos sea el arbitro ante llamadas
    concurrentes: PostgreSQL garantiza que, de N hilos que arriben al
    mismo milisegundo, exactamente uno lograra insertar la fila;
    los demas obtendran rowcount == 0.

    Args:
        consumer_id: Identificador del consumidor/cola
                     (ej. "q.m4.experience", "q.m3.publish").
        event_id:    Identificador unico del evento (UUID como string).

    Returns:
        True  si el evento es nuevo para este consumidor; debe procesarse.
        False si el evento ya fue registrado; debe descartarse.

    Raises:
        ValueError: si consumer_id o event_id son vacios.
        psycopg.OperationalError: si no se puede conectar a PostgreSQL.
    """
    if not consumer_id or not event_id:
        raise ValueError("consumer_id y event_id no pueden ser vacios.")

    try:
        with _get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(_INSERT_SQL, (event_id, consumer_id))
                inserted = cur.rowcount > 0
            conn.commit()
        return inserted

    except psycopg.errors.UniqueViolation:
        # Ruta defensiva: captura limpiamente la violacion de clave unica
        # si se llegara a ejecutar sin ON CONFLICT y retorna False.
        logger.debug(
            "[idempotency] UniqueViolation capturada para "
            "event_id=%s consumer_id=%s — descartando duplicado.",
            event_id, consumer_id,
        )
        return False


@contextmanager
def claim_event(consumer_id: str, event_id: str) -> Generator[bool, None, None]:
    """
    Context manager transaccional que reclama atomicamente el par
    (event_id, consumer_id) y solo hace COMMIT tras el exito del bloque.

    Flujo transaccional:
      1. Ejecuta `INSERT INTO processed_events ... ON CONFLICT DO NOTHING`
         sin hacer COMMIT todavia, adquiriendo el lock de fila en PostgreSQL
         sobre la clave primaria (event_id, consumer_id).
      2. Si `rowcount == 0` (o `UniqueViolation`), el evento ya fue confirmado:
         hace rollback limpio y cede `False` (duplicado).
      3. Si `rowcount > 0`, cede `True` manteniendo la transaccion abierta
         mientras se ejecuta el handler de negocio:
           - Si otro worker intenta procesar el mismo evento en paralelo,
             PostgreSQL lo serializa esperando el COMMIT o ROLLBACK.
           - Si el handler termina sin errores -> `conn.commit()`, marcando
             el evento como procesado DESPUES del exito.
           - Si el handler lanza una excepcion -> `conn.rollback()`, dejando
             `processed_events` intacta para que el reintento (o replay de DLQ)
             pueda procesar el evento sin perderlo.

    Args:
        consumer_id: Identificador del consumidor/cola (ej. "q.m4.experience").
        event_id:    Identificador unico del evento.

    Yields:
        True si el evento fue reclamado y debe procesarse; False si es duplicado.

    Raises:
        ValueError: si consumer_id o event_id son vacios.
        psycopg.OperationalError: si no se puede conectar a PostgreSQL.
    """
    if not consumer_id or not event_id:
        raise ValueError("consumer_id y event_id no pueden ser vacios.")

    with _get_connection() as conn:
        try:
            with conn.cursor() as cur:
                cur.execute(_INSERT_SQL, (event_id, consumer_id))
                is_new = cur.rowcount > 0
        except psycopg.errors.UniqueViolation:
            conn.rollback()
            logger.debug(
                "[idempotency] UniqueViolation capturada para "
                "event_id=%s consumer_id=%s — descartando duplicado.",
                event_id, consumer_id,
            )
            is_new = False

        if not is_new:
            conn.rollback()
            yield False
            return

        try:
            yield True
        except Exception:
            conn.rollback()
            raise
        else:
            conn.commit()


# ─── Middleware de idempotencia (US-B4b) ─────────────────────────────────────

def remove_processed_event(consumer_id: str, event_id: str) -> None:
    """Elimina el registro provisional cuando el handler no pudo procesar el evento."""
    with _get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "DELETE FROM processed_events WHERE event_id = %s AND consumer_id = %s",
                (event_id, consumer_id),
            )
        conn.commit()


def make_idempotent_middleware(consumer_id: str, handler_fn: Callable) -> Callable:
    """
    Envuelve un handler de negocio con el flujo transaccional de idempotencia
    y enrutamiento de fallos hacia reintentos/DLQ (US-B3 + US-B4b).

    Esta es la funcion central del middleware transparente. Es invocada
    internamente por `subscribe_events` cuando `idempotent=True` (el valor
    por defecto). El handler de negocio recibe SOLO el envelope; el SDK se
    ocupa del ACK, la persistencia transaccional y los reintentos/DLQ.

    Flujo de decision para cada mensaje recibido:
        1. Extraer el event_id del EventEnvelope.
<<<<<<< Updated upstream
        2. Reclamar atomicamente (event_id, consumer_id) dentro de una
           transaccion abierta (`claim_event`).
        3. Si el evento es DUPLICADO: enviar ACK inmediato y omitir el handler.
        4. Si el evento es NUEVO:
           - Ejecutar el handler mientras la transaccion permanece abierta.
           - Si el handler tiene exito: hacer COMMIT en `processed_events` y
             luego enviar ACK al broker.
           - Si el handler falla: hacer ROLLBACK en `processed_events` (el
             evento NO queda marcado como procesado) y delegar el fallo a
             `route_failed_message` (reintentos con backoff / DLQ de US-B3).
=======
        2. Consultar atomicamente la capa de persistencia (try_register_event).
        3. Si el evento es DUPLICADO: enviar ACK inmediato y no ejecutar el handler.
        4. Si el evento es NUEVO: ejecutar el handler y, si falla, eliminar
           el registro provisional y enrutar el mensaje a retry/DLQ.
>>>>>>> Stashed changes

    Args:
        consumer_id: Identificador unico del consumidor/cola,
                     ej: "q.m4.experience". Permite que el mismo event_id
                     sea procesado una vez por cada consumidor distinto.
        handler_fn:  Funcion de negocio con firma: handler(envelope) -> None.
                     No necesita conocer nada de RabbitMQ.

    Returns:
<<<<<<< Updated upstream
        Un callable interno con firma
        `(envelope, channel, method, properties=None, body=None)` listo para
        ser usado como callback de `subscribe_events` o de forma independiente.
=======
        Un callable interno con firma (envelope, channel, method, properties,
        body) listo para ser usado como callback de `subscribe_events`.
>>>>>>> Stashed changes

    Raises:
        ValueError: si consumer_id es vacio.
    """
    if not consumer_id or not consumer_id.strip():
        raise ValueError(
            "consumer_id no puede ser vacio. "
            "Usa el nombre de la cola, ej: 'q.m4.experience'."
        )

    try:
        n_params = len(inspect.signature(handler_fn).parameters)
    except (ValueError, TypeError):
        n_params = 1

    @functools.wraps(handler_fn)
<<<<<<< Updated upstream
    def _middleware(
        envelope,
        channel,
        method,
        properties=None,
        body: Optional[bytes] = None,
    ) -> None:
        """
        Wrapper interno del middleware: recibe los argumentos de bajo nivel
        de pika pero expone la firma requerida al handler de negocio.
        """
        event_id: str = str(envelope.id)

=======
    def _middleware(envelope, channel, method, properties=None, body=b"") -> None:
        """
        Wrapper interno: el handler de negocio solo recibe su firma declarada.
        """
        event_id: str = str(envelope.id)

        # ── Paso 1: Consulta atomica a la capa de persistencia ────────────────
        # try_register_event intenta insertar (event_id, consumer_id) en BD.
        # Retorna True si era nuevo (insertado), False si ya existia (duplicado).
        is_new = try_register_event(consumer_id, event_id)

        if not is_new:
            # ── Ruta DUPLICADO ────────────────────────────────────────────────
            # El evento ya fue procesado anteriormente por este consumidor.
            # Omitimos la logica de negocio y enviamos ACK inmediato para
            # que RabbitMQ elimine el mensaje de la cola sin reencolar.
            logger.info(
                "[idempotency] Evento duplicado detectado — omitiendo handler. "
                "event_id=%s consumer_id=%s",
                event_id, consumer_id,
            )
            channel.basic_ack(delivery_tag=method.delivery_tag)
            return

        # ── Ruta NUEVO ────────────────────────────────────────────────────────
        # El evento es nuevo para este consumidor; el registro se retira si
        # el handler falla para permitir su reentrega controlada.
>>>>>>> Stashed changes
        try:
            # ── Paso 1: Reclamo transaccional en PostgreSQL ───────────────────
            # La insercion solo se confirma (COMMIT) si el handler finaliza sin
            # errores. Si el handler falla, se hace ROLLBACK automatico.
            with claim_event(consumer_id, event_id) as is_new:
                if not is_new:
                    # ── Ruta DUPLICADO ────────────────────────────────────────
                    logger.info(
                        "[idempotency] Evento duplicado detectado — omitiendo handler. "
                        "event_id=%s consumer_id=%s",
                        event_id, consumer_id,
                    )
                else:
                    # ── Ruta NUEVO ────────────────────────────────────────────
                    logger.info(
                        "[idempotency] Evento nuevo — ejecutando handler. "
                        "event_id=%s consumer_id=%s handler=%s",
                        event_id, consumer_id, handler_fn.__name__,
                    )
                    if n_params == 1:
                        handler_fn(envelope)
                    elif n_params == 2:
                        handler_fn(envelope, channel)
                    else:
                        handler_fn(envelope, channel, method)

        except Exception as exc:
<<<<<<< Updated upstream
            # El handler (o el reclamo de idempotencia) fallo.
            # Como `claim_event` ya hizo ROLLBACK, el evento NO quedo marcado en
            # `processed_events` y puede reintentarse o reencolarse desde DLQ.
            logger.error(
                "[idempotency] Handler '%s' fallo para event_id=%s: %s. "
                "Enrutando mensaje a reintentos/DLQ (US-B3).",
                handler_fn.__name__, event_id, exc,
            )
            msg_body = (
                body if body is not None else envelope.serialize().encode("utf-8")
=======
            remove_processed_event(consumer_id, event_id)
            logger.error(
                "[idempotency] Handler '%s' falló: correlationId=%s type=%s "
                "state=%s notificationId=%s event_id=%s consumer_id=%s error=%s",
                handler_fn.__name__,
                envelope.correlationId,
                envelope.type,
                envelope.payload.get("state"),
                envelope.payload.get("notificationId"),
                event_id,
                consumer_id,
                exc,
            )
            route_failed_message(
                channel,
                consumer_id,
                method,
                properties,
                body,
                exc,
>>>>>>> Stashed changes
            )
            msg_props = (
                properties
                if properties is not None
                else pika.BasicProperties(
                    content_type="application/json",
                    delivery_mode=2,
                    correlation_id=envelope.correlationId,
                )
            )
            route_failed_message(
                channel,
                consumer_id,
                method,
                msg_props,
                msg_body,
                exc,
            )
            return

        # ── ACK al broker tras COMMIT exitoso (o si el evento era duplicado) ──
        channel.basic_ack(delivery_tag=method.delivery_tag)

    return _middleware


def idempotent_handler(consumer_id: str) -> Callable[[Callable], Callable]:
    """
    Decorador explicito opcional (US-B4b) para envolver handlers con idempotencia.

    Permite el uso como decorador tradicional:
        @idempotent_handler("q.m4.experience")
        def mi_handler(envelope):
            ...

    Internamente delega en `make_idempotent_middleware(consumer_id, fn)`.
    """
    def decorator(fn: Callable) -> Callable:
        return make_idempotent_middleware(consumer_id, fn)
    return decorator
