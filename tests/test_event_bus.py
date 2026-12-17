"""
test_event_bus.py — Pruebas unitarias del SDK event_bus (US-B1b).

Estas pruebas verifican la lógica del SDK sin necesidad de que RabbitMQ
esté corriendo. Usan 'unittest.mock.patch' para simular la biblioteca pika
y provocar situaciones de error controladas (broker caído, mensajes inválidos,
reconexión exitosa tras fallos).

Conceptos clave:
- patch(): reemplaza temporalmente un objeto real por un Mock (un objeto falso
  que registra cómo fue llamado y permite definir su comportamiento).
- MagicMock(): un Mock que también simula el protocolo de contexto (__enter__,
  __exit__) y operadores mágicos de Python.
- side_effect: cuando se asigna una excepción a side_effect, el Mock la lanza
  automáticamente al ser llamado, simulando un fallo.
"""
import threading
import time
import pytest
from unittest.mock import MagicMock, patch, call
from pydantic import ValidationError

import pika.exceptions

# Ajustamos el path (conftest.py ya lo hace, esto es por claridad documental)
from event_bus import (
    publish_event,
    subscribe_events,
    EXCHANGE_NAME,
    MAX_RETRIES,
    INITIAL_BACKOFF,
)
from envelope import EventEnvelope
from reliability import (
    DLQ_EXCHANGE,
    RETRY_EXCHANGE,
    delivery_attempt,
    route_failed_message,
)


# ─── Fixtures reutilizables ───────────────────────────────────────────────────

@pytest.fixture
def mock_channel():
    """Canal pika simulado que no hace nada real pero registra las llamadas."""
    ch = MagicMock()
    return ch


@pytest.fixture
def mock_connection(mock_channel):
    """
    Conexión pika simulada. Su método .channel() devuelve el mock_channel
    para que podamos inspeccionar qué se llamó en el canal.
    """
    conn = MagicMock()
    conn.channel.return_value = mock_channel
    return conn


# ─── Tests de publish_event ───────────────────────────────────────────────────

class TestPublishEvent:
    """Pruebas del comportamiento de publish_event()."""

    @patch("event_bus.pika.BlockingConnection")
    def test_publica_evento_valido_retorna_envelope(self, mock_bc):
        """
        Caso feliz: publicar un evento con datos válidos.
        Verifica que:
        1. La función retorna un EventEnvelope.
        2. Se llama a basic_publish exactamente una vez.
        3. El body publicado es JSON deserializable como EventEnvelope.
        """
        mock_conn = MagicMock()
        mock_ch = MagicMock()
        mock_conn.channel.return_value = mock_ch
        mock_bc.return_value = mock_conn

        envelope = publish_event(
            routing_key="m1.video.uploaded",
            payload={"contentId": "abc123"},
            correlation_id="550e8400-e29b-41d4-a716-446655440001",
            source="module-1",
        )

        assert isinstance(envelope, EventEnvelope)
        assert envelope.type == "m1.video.uploaded"
        assert envelope.payload == {"contentId": "abc123"}
        assert envelope.correlationId == "550e8400-e29b-41d4-a716-446655440001"

        # Verificar que se publicó una sola vez al exchange correcto
        mock_ch.basic_publish.assert_called_once()
        kwargs = mock_ch.basic_publish.call_args.kwargs
        assert kwargs["exchange"] == EXCHANGE_NAME
        assert kwargs["routing_key"] == "m1.video.uploaded"
        assert kwargs["mandatory"] is True
        mock_ch.confirm_delivery.assert_called_once_with()

        # El body publicado debe ser JSON válido que reconstruye el envelope
        body_json = kwargs["body"]
        reconstructed = EventEnvelope.deserialize(body_json)
        assert reconstructed.id == envelope.id

    @patch("event_bus.pika.BlockingConnection")
    def test_publica_con_causation_id(self, mock_bc):
        """
        Verificar que causation_id se transmite correctamente en el envelope.
        Esto permite trazar cadenas causales entre eventos.
        """
        mock_conn = MagicMock()
        mock_conn.channel.return_value = MagicMock()
        mock_bc.return_value = mock_conn

        envelope = publish_event(
            routing_key="m3.publish.scheduled",
            payload={"contentId": "abc123", "scheduleAt": "2026-12-01T10:00:00Z"},
            correlation_id="550e8400-e29b-41d4-a716-446655440002",
            source="module-3",
            causation_id="550e8400-e29b-41d4-a716-446655440003",
        )

        assert envelope.causationId == "550e8400-e29b-41d4-a716-446655440003"

    @patch("event_bus.time.sleep")
    @patch("event_bus.pika.BlockingConnection")
    def test_reintenta_ante_caida_del_broker_y_luego_publica(
        self, mock_bc, mock_sleep
    ):
        """
        Caso de reconexión: el broker falla en el primer intento y
        se recupera en el segundo.

        Verifica que:
        1. No se lanza excepción si el broker se recupera antes de MAX_RETRIES.
        2. time.sleep() fue llamado (se esperó antes de reintentar).
        3. El evento se publica correctamente tras la reconexión.
        """
        mock_conn = MagicMock()
        mock_conn.channel.return_value = MagicMock()

        # El primer intento falla, el segundo tiene éxito
        mock_bc.side_effect = [
            pika.exceptions.AMQPConnectionError("Broker caído"),
            mock_conn,
        ]

        envelope = publish_event(
            routing_key="m1.video.uploaded",
            payload={"contentId": "xyz"},
            correlation_id="550e8400-e29b-41d4-a716-446655440004",
            source="module-1",
        )

        assert isinstance(envelope, EventEnvelope)
        # Verificar que se esperó antes de reintentar
        mock_sleep.assert_called()

    @patch("event_bus.time.sleep")
    @patch("event_bus.pika.BlockingConnection")
    def test_lanza_excepcion_si_se_agotan_reintentos(self, mock_bc, mock_sleep):
        """
        Caso límite: el broker no se recupera en ninguno de los MAX_RETRIES
        intentos. La función debe propagar la excepción al llamador.
        """
        mock_bc.side_effect = pika.exceptions.AMQPConnectionError(
            "Broker permanentemente caído"
        )

        with pytest.raises(pika.exceptions.AMQPConnectionError):
            publish_event(
                routing_key="m1.video.uploaded",
                payload={"contentId": "xyz"},
                correlation_id="550e8400-e29b-41d4-a716-446655440005",
                source="module-1",
            )

        # Se intentó MAX_RETRIES veces (una por cada intento de _connect_with_retry)
        assert mock_bc.call_count == MAX_RETRIES

    @patch("event_bus.pika.BlockingConnection")
    def test_envelope_invalido_lanza_excepcion_antes_de_publicar(
        self, mock_bc
    ):
        """
        Si el llamador pasa datos que no cumplen el esquema del EventEnvelope
        (US-B2a), se lanza una excepción ANTES de intentar conectarse
        al broker. Esto satisface: "un evento malformado se rechaza antes
        de publicarse."
        """
        # correlation_id vacío debe rechazarse con ValueError antes de tocar pika
        with pytest.raises((ValidationError, TypeError, ValueError)):
            publish_event(
                routing_key="m1.video.uploaded",
                payload={"contentId": "xyz"},
                correlation_id="",  # valor vacío inválido
                source="module-1",
            )

        # Verificar que NUNCA se intentó conectar al broker
        mock_bc.assert_not_called()


# ─── Tests de subscribe_events ────────────────────────────────────────────────

class TestSubscribeEvents:
    """Pruebas del comportamiento de subscribe_events()."""

    @patch("event_bus.pika.BlockingConnection")
    def test_suscripcion_declara_cola_y_bindings(self, mock_bc):
        """
        Verifica que subscribe_events() declara la cola y vincula
        todas las routing keys al exchange antes de comenzar a consumir.
        """
        mock_conn = MagicMock()
        mock_ch = MagicMock()
        mock_conn.channel.return_value = mock_ch
        mock_bc.return_value = mock_conn

        # start_consuming lanza KeyboardInterrupt para salir del loop
        mock_ch.start_consuming.side_effect = KeyboardInterrupt

        routing_keys = ["m1.video.uploaded", "m3.publish.completed"]

        subscribe_events(
            queue="q.m4.experience",
            routing_keys=routing_keys,
            on_event=lambda e, ch: None,
        )

        # Verificar que se declaró la cola
        assert mock_ch.queue_declare.call_args_list[0] == call(
            queue="q.m4.experience",
            durable=True,
            arguments={
                "x-dead-letter-exchange": "pubtube.events.retry",
                "x-dead-letter-routing-key": "q.m4.experience",
            },
        )

        # Verificar que se vincularon TODAS las routing keys
        bind_calls = mock_ch.queue_bind.call_args_list
        bound_keys = [c.kwargs["routing_key"] for c in bind_calls]
        for rk in routing_keys:
            assert rk in bound_keys, f"La routing key '{rk}' no fue vinculada."
        first_bind = next(
            index for index, call_item in enumerate(mock_ch.method_calls)
            if call_item[0] == "queue_bind"
        )
        first_exchange_declare = next(
            index for index, call_item in enumerate(mock_ch.method_calls)
            if call_item[0] == "exchange_declare"
        )
        assert first_exchange_declare < first_bind

    @patch("event_bus.pika.BlockingConnection")
    def test_callback_recibe_envelope_deserializado(self, mock_bc):
        """
        Verifica que el callback on_event recibe un EventEnvelope
        correctamente deserializado (no el body raw en bytes de pika).
        """
        mock_conn = MagicMock()
        mock_ch = MagicMock()
        mock_conn.channel.return_value = mock_ch
        mock_bc.return_value = mock_conn

        received_envelopes = []

        def my_handler(envelope: EventEnvelope, channel) -> None:
            received_envelopes.append(envelope)

        # Preparamos el evento fake que 'pika' entregará al consumidor
        evento_original = EventEnvelope(
            id="550e8400-e29b-41d4-a716-446655440006",
            type="m1.video.uploaded",
            version=1,
            timestamp="2026-01-01T00:00:00Z",
            correlationId="550e8400-e29b-41d4-a716-446655440007",
            source="module-1",
            payload={"contentId": "vid_xyz"},
        )
        body_bytes = evento_original.serialize().encode("utf-8")

        # Simulamos que start_consuming llama al callback una vez y luego para
        def fake_start_consuming():
            # Obtenemos el callback que registró subscribe_events
            callback = mock_ch.basic_consume.call_args.kwargs["on_message_callback"]
            # Simulamos la entrega de un mensaje por pika
            method_mock = MagicMock()
            method_mock.routing_key = "m1.video.uploaded"
            method_mock.delivery_tag = 1
            callback(mock_ch, method_mock, MagicMock(), body_bytes)
            raise KeyboardInterrupt  # salir del loop

        mock_ch.start_consuming.side_effect = fake_start_consuming

        subscribe_events(
            queue="q.m4.experience",
            routing_keys=["m1.video.uploaded"],
            on_event=my_handler,
            auto_ack=True,
        )

        assert len(received_envelopes) == 1
        envelope = received_envelopes[0]
        assert isinstance(envelope, EventEnvelope)
        assert envelope.type == "m1.video.uploaded"
        assert envelope.correlationId == "550e8400-e29b-41d4-a716-446655440007"
        assert envelope.payload["contentId"] == "vid_xyz"

    @patch("event_bus.pika.BlockingConnection")
    def test_mensaje_invalido_es_descartado_sin_romper_consumidor(self, mock_bc):
        """
        Si llega un mensaje que no es un JSON válido de EventEnvelope,
        el consumidor lo descarta con NACK (sin requeue) y sigue procesando
        otros mensajes. No debe lanzar excepción al llamador.
        """
        mock_conn = MagicMock()
        mock_ch = MagicMock()
        mock_conn.channel.return_value = mock_ch
        mock_bc.return_value = mock_conn

        errores = []
        mensajes_validos_recibidos = []

        def my_handler(envelope: EventEnvelope, channel) -> None:
            mensajes_validos_recibidos.append(envelope)

        def fake_start_consuming():
            callback = mock_ch.basic_consume.call_args.kwargs["on_message_callback"]
            method_mock = MagicMock()
            method_mock.delivery_tag = 1

            # Mensaje inválido (no es JSON del schema)
            callback(mock_ch, method_mock, MagicMock(), b"esto_no_es_un_json_valido")
            raise KeyboardInterrupt

        mock_ch.start_consuming.side_effect = fake_start_consuming

        # No debe lanzar excepción
        subscribe_events(
            queue="q.m4.experience",
            routing_keys=["m1.video.uploaded"],
            on_event=my_handler,
        )

        # El mensaje inválido se conserva en la DLQ y se confirma el original.
        mock_ch.basic_publish.assert_called_once()
        assert mock_ch.basic_publish.call_args.kwargs["exchange"] == RETRY_EXCHANGE
        mock_ch.basic_ack.assert_called_once_with(delivery_tag=1)
        # Ningún mensaje válido llegó al handler
        assert len(mensajes_validos_recibidos) == 0

    def test_fallo_aplica_backoff_exponencial(self):
        channel = MagicMock()
        method = MagicMock(delivery_tag=7)
        properties = MagicMock(headers={"x-death": []})

        route_failed_message(channel, "q.m4.experience", method, properties, b"event", RuntimeError("fallo"))

        assert channel.basic_publish.call_args.kwargs["exchange"] == RETRY_EXCHANGE
        assert channel.basic_publish.call_args.kwargs["mandatory"] is True
        channel.confirm_delivery.assert_called_once_with()
        assert channel.basic_publish.call_args.kwargs["properties"].expiration == "1000"
        channel.basic_ack.assert_called_once_with(delivery_tag=7)

    def test_tercer_fallo_termina_en_dlq(self):
        channel = MagicMock()
        method = MagicMock(delivery_tag=8)
        properties = MagicMock(headers={"x-death": [
            {"queue": "q.m4.experience", "count": 1},
            {"queue": "q.m4.experience.retry", "count": 1},
        ]})

        exhausted = route_failed_message(
            channel, "q.m4.experience", method, properties, b"event", RuntimeError("fallo")
        )

        assert exhausted is True
        assert channel.basic_publish.call_args.kwargs["exchange"] == DLQ_EXCHANGE
        assert channel.basic_publish.call_args.kwargs["mandatory"] is True
        channel.confirm_delivery.assert_called_once_with()
        channel.basic_ack.assert_called_once_with(delivery_tag=8)

    @patch("idempotency.init_idempotency_db")
    @patch("idempotency.claim_event")
    @patch("event_bus.pika.BlockingConnection")
    def test_fallo_con_idempotencia_enruta_a_retry_preservando_properties_y_body(
        self, mock_bc, mock_claim, mock_init_db
    ):
        """
        Con idempotent=True (por defecto), un fallo del handler debe propagar
        properties y body originales hacia route_failed_message (retry/DLQ) y
        NO quedar perdido tras NACK sin requeue.
        """
        from contextlib import contextmanager

        rolled_back = []

        @contextmanager
        def fake_claim(consumer_id, event_id):
            try:
                yield True
            except Exception:
                rolled_back.append((consumer_id, event_id))
                raise

        mock_claim.side_effect = fake_claim

        mock_conn = MagicMock()
        mock_ch = MagicMock()
        mock_conn.channel.return_value = mock_ch
        mock_bc.return_value = mock_conn

        evento = EventEnvelope(
            id="550e8400-e29b-41d4-a716-446655440012",
            type="m1.video.uploaded",
            version=1,
            timestamp="2026-01-01T00:00:00Z",
            correlationId="550e8400-e29b-41d4-a716-446655440011",
            source="module-1",
            payload={"contentId": "vid_retry"},
        )
        body_bytes = evento.serialize().encode("utf-8")
        props = MagicMock(headers={"x-death": [{"queue": "q.m4.experience", "count": 2}]})

        def handler_que_falla(envelope: EventEnvelope) -> None:
            raise RuntimeError("Error de negocio")

        def fake_start_consuming():
            callback = mock_ch.basic_consume.call_args.kwargs["on_message_callback"]
            method_mock = MagicMock(routing_key="m1.video.uploaded", delivery_tag=15)
            callback(mock_ch, method_mock, props, body_bytes)
            raise KeyboardInterrupt

        mock_ch.start_consuming.side_effect = fake_start_consuming

        subscribe_events(
            queue="q.m4.experience",
            routing_keys=["m1.video.uploaded"],
            on_event=handler_que_falla,
            idempotent=True,
        )

        # Rollback ejecutado (no queda marcado como procesado)
        assert rolled_back == [("q.m4.experience", evento.id)]
        # Al venir con x-death count=2, llega a DLQ (confirmando que preservó properties)
        mock_ch.basic_nack.assert_not_called()
        mock_ch.basic_publish.assert_called_once()
        assert mock_ch.basic_publish.call_args.kwargs["exchange"] == DLQ_EXCHANGE
        assert mock_ch.basic_publish.call_args.kwargs["body"] == body_bytes
        mock_ch.basic_ack.assert_called_once_with(delivery_tag=15)

    def test_delivery_attempt_suma_muertes_de_cola_principal_y_retry(self):
        properties = MagicMock(headers={"x-death": [
            {"queue": "q.m4.experience", "count": 1},
            {"queue": "q.m4.experience.retry", "count": 2},
            {"queue": "q.otra.cola", "count": 9},
        ]})

        assert delivery_attempt(properties, "q.m4.experience") == 4

    @patch("event_bus.time.sleep")
    @patch("event_bus.pika.BlockingConnection")
    def test_reconecta_automaticamente_tras_caida_de_conexion(
        self, mock_bc, mock_sleep
    ):
        """
        Verifica que si el broker cae mientras el suscriptor está escuchando
        (StreamLostError durante start_consuming), el SDK reconecta
        automáticamente y retoma el consumo sin que el proceso muera.
        """
        mock_conn_1 = MagicMock()
        mock_ch_1 = MagicMock()
        mock_conn_1.channel.return_value = mock_ch_1

        mock_conn_2 = MagicMock()
        mock_ch_2 = MagicMock()
        mock_conn_2.channel.return_value = mock_ch_2

        # Primera conexión exitosa, pero start_consuming pierde la conexión
        mock_ch_1.start_consuming.side_effect = pika.exceptions.StreamLostError(
            "Broker se cayó"
        )
        # Segunda conexión exitosa, y el usuario para con Ctrl+C
        mock_ch_2.start_consuming.side_effect = KeyboardInterrupt

        mock_bc.side_effect = [mock_conn_1, mock_conn_2]

        subscribe_events(
            queue="q.m4.experience",
            routing_keys=["m1.video.uploaded"],
            on_event=lambda e, ch: None,
        )

        # Se conectó dos veces: la primera (la que falló) y la segunda (la que paró)
        assert mock_bc.call_count == 2
        # Se esperó antes de reconectar
        mock_sleep.assert_called()


# ─── Tests del modo directo, manual_ack y stop_event ──────────────────────────

class TestSubscribeEventsModoDirecto:
    """Regresiones del ACK en modo directo (issue q.m2.event_store)."""

    @staticmethod
    def _envelope_bytes() -> bytes:
        envelope = EventEnvelope(
            id="550e8400-e29b-41d4-a716-446655440100",
            type="m1.video.uploaded",
            version=1,
            timestamp="2026-01-01T00:00:00Z",
            correlationId="550e8400-e29b-41d4-a716-446655440101",
            source="module-1",
            payload={"contentId": "vid_ack"},
        )
        return envelope.serialize().encode("utf-8")

    def _run_direct_once(
        self,
        mock_bc,
        handler,
        *,
        props=None,
        auto_ack=False,
        manual_ack=False,
        stop_event=None,
        body=None,
    ):
        mock_conn = MagicMock()
        mock_ch = MagicMock()
        mock_conn.channel.return_value = mock_ch
        mock_bc.return_value = mock_conn

        raw_body = body if body is not None else self._envelope_bytes()

        def fake_start_consuming():
            callback = mock_ch.basic_consume.call_args.kwargs["on_message_callback"]
            method = MagicMock(routing_key="m1.video.uploaded", delivery_tag=41)
            properties = props if props is not None else MagicMock(headers={})
            callback(mock_ch, method, properties, raw_body)
            raise KeyboardInterrupt

        mock_ch.start_consuming.side_effect = fake_start_consuming

        subscribe_events(
            queue="q.m2.event_store",
            routing_keys=["#"],
            on_event=handler,
            auto_ack=auto_ack,
            idempotent=False,
            manual_ack=manual_ack,
            stop_event=stop_event,
        )
        return mock_ch

    @patch("event_bus.pika.BlockingConnection")
    def test_modo_directo_confirma_tras_callback_exitoso(self, mock_bc):
        recibidos = []

        def handler(envelope: EventEnvelope) -> None:
            recibidos.append(envelope)

        mock_ch = self._run_direct_once(mock_bc, handler)

        assert len(recibidos) == 1
        mock_ch.basic_ack.assert_called_once_with(delivery_tag=41)
        mock_ch.basic_nack.assert_not_called()
        mock_ch.basic_publish.assert_not_called()

    @patch("event_bus.pika.BlockingConnection")
    def test_modo_directo_confirma_cuando_callback_reporta_duplicado(self, mock_bc):
        def handler_duplicado(envelope: EventEnvelope):
            # insert_event devolvió False: el evento ya existe y no se reinserta.
            return False

        mock_ch = self._run_direct_once(mock_bc, handler_duplicado)

        mock_ch.basic_ack.assert_called_once_with(delivery_tag=41)
        mock_ch.basic_publish.assert_not_called()

    @patch("event_bus.pika.BlockingConnection")
    def test_modo_directo_fallo_callback_enruta_a_retry_y_confirma(self, mock_bc):
        def handler_que_falla(envelope: EventEnvelope) -> None:
            raise RuntimeError("PostgreSQL temporalmente no disponible")

        mock_ch = self._run_direct_once(mock_bc, handler_que_falla)

        mock_ch.basic_publish.assert_called_once()
        assert mock_ch.basic_publish.call_args.kwargs["exchange"] == RETRY_EXCHANGE
        assert mock_ch.basic_publish.call_args.kwargs["routing_key"] == "q.m2.event_store"
        mock_ch.basic_ack.assert_called_once_with(delivery_tag=41)
        mock_ch.basic_nack.assert_not_called()

    @patch("event_bus.pika.BlockingConnection")
    def test_modo_directo_tercer_fallo_va_a_dlq_y_confirma(self, mock_bc):
        def handler_que_falla(envelope: EventEnvelope) -> None:
            raise RuntimeError("PostgreSQL sigue caído")

        props = MagicMock(
            headers={
                "x-death": [
                    {"queue": "q.m2.event_store", "count": 1},
                    {"queue": "q.m2.event_store.retry", "count": 1},
                ]
            }
        )
        mock_ch = self._run_direct_once(mock_bc, handler_que_falla, props=props)

        mock_ch.basic_publish.assert_called_once()
        assert mock_ch.basic_publish.call_args.kwargs["exchange"] == DLQ_EXCHANGE
        mock_ch.basic_ack.assert_called_once_with(delivery_tag=41)

    @patch("event_bus.pika.BlockingConnection")
    def test_modo_directo_fallo_al_publicar_copia_reencola_sin_ack(self, mock_bc):
        def handler_que_falla(envelope: EventEnvelope) -> None:
            raise RuntimeError("PostgreSQL caído")

        # Se fuerza el fallo dentro de _run_direct_once a través del canal.
        mock_conn = MagicMock()
        mock_ch = MagicMock()
        mock_conn.channel.return_value = mock_ch
        mock_bc.return_value = mock_conn
        mock_ch.basic_publish.side_effect = RuntimeError("broker no confirmó la copia")

        body = self._envelope_bytes()

        def fake_start_consuming():
            callback = mock_ch.basic_consume.call_args.kwargs["on_message_callback"]
            method = MagicMock(routing_key="m1.video.uploaded", delivery_tag=42)
            callback(mock_ch, method, MagicMock(headers={}), body)
            raise KeyboardInterrupt

        mock_ch.start_consuming.side_effect = fake_start_consuming

        subscribe_events(
            queue="q.m2.event_store",
            routing_keys=["#"],
            on_event=handler_que_falla,
            idempotent=False,
        )

        mock_ch.basic_ack.assert_not_called()
        mock_ch.basic_nack.assert_called_once_with(delivery_tag=42, requeue=True)

    @patch("event_bus.pika.BlockingConnection")
    def test_manual_ack_no_confirma_automaticamente(self, mock_bc):
        acked = []

        def handler_manual(envelope: EventEnvelope) -> None:
            acked.append(envelope.id)

        mock_ch = self._run_direct_once(mock_bc, handler_manual, manual_ack=True)

        assert len(acked) == 1
        mock_ch.basic_ack.assert_not_called()
        mock_ch.basic_nack.assert_not_called()

    @patch("event_bus.pika.BlockingConnection")
    def test_auto_ack_confirma_una_sola_vez(self, mock_bc):
        mock_ch = self._run_direct_once(
            mock_bc,
            lambda envelope: None,
            auto_ack=True,
        )

        mock_ch.basic_ack.assert_called_once_with(delivery_tag=41)

    @patch("event_bus.pika.BlockingConnection")
    def test_stop_event_ya_activado_no_conecta(self, mock_bc):
        stop_event = threading.Event()
        stop_event.set()

        subscribe_events(
            queue="q.m2.event_store",
            routing_keys=["#"],
            on_event=lambda envelope: None,
            idempotent=False,
            stop_event=stop_event,
        )

        mock_bc.assert_not_called()

    @patch("event_bus.pika.BlockingConnection")
    def test_stop_event_detiene_la_escucha_y_cierra_recursos(self, mock_bc):
        stop_event = threading.Event()
        mock_conn = MagicMock()
        mock_ch = MagicMock()
        mock_conn.channel.return_value = mock_ch
        mock_bc.return_value = mock_conn

        # El watcher programa stop_consuming en el hilo del conexión; el mock lo
        # ejecuta de inmediato para simular el comportamiento real de pika.
        mock_conn.add_callback_threadsafe.side_effect = lambda cb: cb()

        def fake_start_consuming():
            stop_event.set()
            deadline = time.time() + 2
            while not mock_ch.stop_consuming.called and time.time() < deadline:
                time.sleep(0.01)

        mock_ch.start_consuming.side_effect = fake_start_consuming

        subscribe_events(
            queue="q.m2.event_store",
            routing_keys=["#"],
            on_event=lambda envelope: None,
            idempotent=False,
            stop_event=stop_event,
        )

        mock_ch.stop_consuming.assert_called_once_with()
        mock_ch.close.assert_called_once_with()
        mock_conn.close.assert_called_once_with()


def test_delivery_attempt_prioriza_cabecera_propia_sobre_x_death():
    from reliability import DELIVERY_ATTEMPT_HEADER

    properties = MagicMock(
        headers={
            DELIVERY_ATTEMPT_HEADER: "3",
            "x-death": [{"queue": "q.m4.experience", "count": 1}],
        }
    )

    assert delivery_attempt(properties, "q.m4.experience") == 3


def test_route_failed_message_incrementa_cabecera_de_intento_al_reintentar():
    from reliability import DELIVERY_ATTEMPT_HEADER

    channel = MagicMock()
    method = MagicMock(delivery_tag=91)
    properties = MagicMock(headers={"x-death": []})

    route_failed_message(
        channel,
        "q.m4.experience",
        method,
        properties,
        b"event",
        RuntimeError("fallo temporal"),
    )

    published = channel.basic_publish.call_args.kwargs["properties"]
    assert published.headers[DELIVERY_ATTEMPT_HEADER] == 2
    assert channel.basic_publish.call_args.kwargs["exchange"] == RETRY_EXCHANGE


def test_route_failed_message_usa_cabecera_propia_para_agotar_a_dlq():
    from reliability import DELIVERY_ATTEMPT_HEADER

    channel = MagicMock()
    method = MagicMock(delivery_tag=92)
    properties = MagicMock(
        headers={DELIVERY_ATTEMPT_HEADER: 3, "x-death": []}
    )

    exhausted = route_failed_message(
        channel,
        "q.m4.experience",
        method,
        properties,
        b"event",
        RuntimeError("fallo persistente"),
    )

    assert exhausted is True
    assert channel.basic_publish.call_args.kwargs["exchange"] == DLQ_EXCHANGE
    channel.basic_ack.assert_called_once_with(delivery_tag=92)
