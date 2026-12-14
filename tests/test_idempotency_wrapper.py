"""
test_idempotency_wrapper.py — Pruebas unitarias del middleware de idempotencia (US-B4b).

Estas pruebas verifican el comportamiento del middleware `make_idempotent_middleware`
y su integración transparente en `subscribe_events`, sin necesitar ni RabbitMQ ni
PostgreSQL corriendo. Se utilizan Mocks para:
  - Simular el reclamo transaccional en PostgreSQL (`claim_event`).
  - Simular el canal pika (`channel.basic_ack` / `channel.basic_publish`).
  - Simular el frame de método (`method.delivery_tag`) y `properties`.

Casos que se cubren:
  1. Evento NUEVO → handler ejecutado 1 vez, commit DESPUÉS del handler y ANTES del ACK.
  2. Evento DUPLICADO → handler NO ejecutado, ACK inmediato, sin retry/NACK.
  3. Secuencia mixta → A, A, B, A → handler invocado exactamente 2 veces (A y B).
<<<<<<< Updated upstream
  4. Handler que falla → rollback de `claim_event` (no marca procesado), enrutamiento
     vía `route_failed_message` (retry con backoff / DLQ), sin NACK silencioso, y
     reintento posterior procesa el evento con éxito (cero pérdida de mensajes).
  5. Preservación de nombre/docstring (`functools.wraps`).
=======
  4. Handler que falla → se elimina el registro y se enruta a retry/DLQ.
  5. Preservación de nombre/docstring (functools.wraps).
>>>>>>> Stashed changes
  6. ValueError al crear middleware con consumer_id vacío.
  7. Mismo event_id, distintos consumer_id → independiente para cada consumidor.
  8. Firmas de 1 y 2 parámetros y decorador `@idempotent_handler`.

Correr con:
    pytest tests/test_idempotency_wrapper.py -v
"""
from contextlib import contextmanager
from unittest.mock import MagicMock, patch

import pytest

from envelope import EventEnvelope
from idempotency import idempotent_handler, make_idempotent_middleware
from reliability import DLQ_EXCHANGE, RETRY_EXCHANGE


# ─── Helpers ──────────────────────────────────────────────────────────────────

def _make_envelope(event_id: str = "evt-001") -> EventEnvelope:
    """Construye un EventEnvelope con un ID predecible para pruebas."""
    env = EventEnvelope(
        id="550e8400-e29b-41d4-a716-446655440020",
        type="m1.video.uploaded",
        version=1,
        timestamp="2026-01-01T00:00:00Z",
        correlationId="550e8400-e29b-41d4-a716-446655440021",
        source="module-1",
        payload={"contentId": "vid_abc"},
    )
    object.__setattr__(env, "id", event_id)
    return env


def _make_method(delivery_tag: int = 42) -> MagicMock:
    """Simula el frame de método de pika con un delivery_tag."""
    method = MagicMock()
    method.delivery_tag = delivery_tag
    return method


def _make_channel() -> MagicMock:
    """Simula el canal pika."""
    return MagicMock()


class _FakeClaim:
    """Sustituto tipado de `claim_event` que registra llamadas y transiciones."""

    def __init__(self, results, events_log=None) -> None:
        self._fixed = results if isinstance(results, bool) else None
        self._it = None if isinstance(results, bool) else iter(results)
        self._events_log = events_log
        self.calls: list[tuple[str, str]] = []

    @contextmanager
    def __call__(self, consumer_id: str, event_id: str):
        self.calls.append((consumer_id, event_id))
        is_new = self._fixed if self._it is None else next(self._it)
        if self._events_log is not None:
            self._events_log.append("claim")
        if not is_new:
            yield False
            return
        try:
            yield True
        except Exception:
            if self._events_log is not None:
                self._events_log.append("rollback")
            raise
        else:
            if self._events_log is not None:
                self._events_log.append("commit")


def _make_claim_mock(results, events_log=None) -> _FakeClaim:
    """
    Crea un sustituto de `claim_event` que acepta un bool o una secuencia de bools
    y registra en `events_log` (si se provee) los eventos 'claim', 'commit' y 'rollback'.
    """
    return _FakeClaim(results, events_log)


# ─── Tests de evento NUEVO ─────────────────────────────────────────────────────

class TestEventoNuevo:
    """El middleware debe ejecutar el handler, confirmar en BD y enviar ACK."""

    def test_handler_se_ejecuta_exactamente_una_vez(self):
        """Cuando el evento es nuevo (True), el handler de negocio debe llamarse una vez."""
        handler_mock = MagicMock()

        def mi_handler(envelope):
            handler_mock(envelope)

        wrapped = make_idempotent_middleware("q.m4.experience", mi_handler)
        envelope = _make_envelope("evt-nuevo-001")

        with patch("idempotency.claim_event", side_effect=_make_claim_mock(True)):
            wrapped(envelope, _make_channel(), _make_method(delivery_tag=1))

        handler_mock.assert_called_once_with(envelope)

    def test_orden_estricto_handler_luego_commit_luego_ack(self):
        """El COMMIT en BD ocurre DESPUÉS del handler y ANTES del ACK al broker."""
        execution_order = []

        def mi_handler(envelope):
            execution_order.append("handler")

        wrapped = make_idempotent_middleware("q.m4.experience", mi_handler)
        channel = _make_channel()
        channel.basic_ack.side_effect = lambda **kwargs: execution_order.append("ack")

        with patch("idempotency.claim_event", side_effect=_make_claim_mock(True, execution_order)):
            wrapped(_make_envelope(), channel, _make_method(delivery_tag=7))

        assert execution_order == ["claim", "handler", "commit", "ack"], (
            f"Orden incorrecto: {execution_order}. Debe ser claim -> handler -> commit -> ack."
        )
        channel.basic_ack.assert_called_once_with(delivery_tag=7)

    def test_nack_no_se_llama_en_evento_nuevo(self):
        """En la ruta de evento nuevo exitoso, NACK no debe llamarse nunca."""

        def mi_handler(envelope):
            pass

        wrapped = make_idempotent_middleware("q.m4.experience", mi_handler)
        channel = _make_channel()

        with patch("idempotency.claim_event", side_effect=_make_claim_mock(True)):
            wrapped(_make_envelope(), channel, _make_method())

        channel.basic_nack.assert_not_called()

    def test_claim_event_llamado_con_parametros_correctos(self):
        """El middleware debe llamar claim_event(consumer_id, event_id) en ese orden."""

        def mi_handler(envelope):
            pass

        wrapped = make_idempotent_middleware("q.m3.publish", mi_handler)
        envelope = _make_envelope("evt-xyz-789")
        fake_claim = _make_claim_mock(True)

        with patch("idempotency.claim_event", side_effect=fake_claim):
            wrapped(envelope, _make_channel(), _make_method())

        assert fake_claim.calls == [("q.m3.publish", "evt-xyz-789")]


# ─── Tests de evento DUPLICADO ────────────────────────────────────────────────

class TestEventoDuplicado:
    """El middleware debe omitir el handler y enviar ACK inmediato en duplicados."""

    def test_handler_no_se_ejecuta_en_duplicado(self):
        """La función de negocio NO debe invocarse cuando el evento es duplicado."""
        handler_mock = MagicMock()

        def mi_handler(envelope):
            handler_mock(envelope)

        wrapped = make_idempotent_middleware("q.m4.experience", mi_handler)
        with patch("idempotency.claim_event", side_effect=_make_claim_mock(False)):
            wrapped(_make_envelope(), _make_channel(), _make_method())

        handler_mock.assert_not_called()

    def test_ack_inmediato_en_duplicado(self):
        """Incluso si el handler no se ejecuta, el ACK debe enviarse al broker."""
        channel = _make_channel()

        def mi_handler(envelope):
            pass

        wrapped = make_idempotent_middleware("q.m4.experience", mi_handler)
        with patch("idempotency.claim_event", side_effect=_make_claim_mock(False)):
            wrapped(_make_envelope(), channel, _make_method(delivery_tag=99))

        channel.basic_ack.assert_called_once_with(delivery_tag=99)

    def test_nack_ni_retry_se_llaman_en_duplicado(self):
        """En duplicados no se debe enviar NACK ni publicar a retry/DLQ."""
        channel = _make_channel()

        def mi_handler(envelope):
            pass

        wrapped = make_idempotent_middleware("q.m4.experience", mi_handler)
        with patch("idempotency.claim_event", side_effect=_make_claim_mock(False)):
            wrapped(_make_envelope(), channel, _make_method())

        channel.basic_nack.assert_not_called()
        channel.basic_publish.assert_not_called()


# ─── Test de secuencia mixta ──────────────────────────────────────────────────

class TestSecuenciaMixta:
    """
    Simula la reentrega del criterio de aceptacion:
    Secuencia [A, A, B, A] -> handler invocado exactamente 2 veces (A y B).
    """

    def test_reentrega_no_reinvoca_logica(self):
        register_results = [True, False, True, False]
        ejecuciones = []

        def mi_handler(envelope):
            ejecuciones.append(envelope.id)

        wrapped = make_idempotent_middleware("q.m4.experience", mi_handler)
        canal_mock = _make_channel()

        with patch("idempotency.claim_event", side_effect=_make_claim_mock(register_results)):
            for i, event_id in enumerate(["evt-A", "evt-A", "evt-B", "evt-A"]):
                wrapped(
                    _make_envelope(event_id),
                    canal_mock,
                    _make_method(delivery_tag=i + 1),
                )

        assert ejecuciones == ["evt-A", "evt-B"]
        assert canal_mock.basic_ack.call_count == 4
        canal_mock.basic_nack.assert_not_called()


# ─── Tests de handler que falla (fix/idempotency-retry-loss) ──────────────────

class TestHandlerFalla:
<<<<<<< Updated upstream
    """
    Si la lógica de negocio lanza una excepción:
      - La transacción de idempotencia hace ROLLBACK (el evento NO queda marcado).
      - El mensaje se enruta mediante `route_failed_message` (US-B3: retry/DLQ)
        en lugar de perderse con NACK sin requeue.
      - En el reintento posterior, el evento vuelve a ejecutarse y si tiene éxito
        queda confirmado.
    """

    def test_fallo_hace_rollback_y_enruta_a_retry_sin_nack(self):
        """Ante fallo del handler: rollback en BD, enrutamiento a retry y sin NACK."""
        tx_log = []

=======
    """Un handler fallido se desregistra y enruta a retry/DLQ."""

    @patch("idempotency.try_register_event", return_value=True)
    @patch("idempotency.remove_processed_event")
    @patch("idempotency.route_failed_message")
    def test_fallo_limpia_idempotencia_y_enruta_mensaje(
        self, mock_route, mock_remove, mock_register
    ):
        """
        Un fallo no debe quedar marcado como procesado y conserva el mensaje
        original para aplicar el contrato de reintentos/DLQ.
        """
>>>>>>> Stashed changes
        def mi_handler_roto(envelope):
            tx_log.append("handler")
            raise RuntimeError("Error transitorio de negocio")

        wrapped = make_idempotent_middleware("q.m4.experience", mi_handler_roto)
        channel = _make_channel()
        method = _make_method(delivery_tag=55)
        properties = MagicMock(headers={"x-death": []})
<<<<<<< Updated upstream
        body = b'{"id":"evt-001"}'

        with patch("idempotency.claim_event", side_effect=_make_claim_mock(True, tx_log)):
            wrapped(_make_envelope(), channel, method, properties, body)

        assert tx_log == ["claim", "handler", "rollback"]
        channel.basic_nack.assert_not_called()
        channel.basic_publish.assert_called_once()
        assert channel.basic_publish.call_args.kwargs["exchange"] == RETRY_EXCHANGE
        assert channel.basic_publish.call_args.kwargs["routing_key"] == "q.m4.experience"
        assert channel.basic_publish.call_args.kwargs["body"] == body
        channel.basic_ack.assert_called_once_with(delivery_tag=55)

    def test_fallo_en_tercer_intento_enruta_a_dlq_sin_marcar_procesado(self):
        """Al agotar intentos (x-death=2), hace rollback y envía el mensaje a DLQ."""
        tx_log = []

=======
        body = b'{"type":"m1.video.uploaded"}'

        wrapped(_make_envelope(), channel, method, properties, body)

        mock_remove.assert_called_once_with("q.m4.experience", "evt-001")
        mock_route.assert_called_once()
        assert mock_route.call_args.args[:5] == (
            channel,
            "q.m4.experience",
            method,
            properties,
            body,
        )
        channel.basic_nack.assert_not_called()

    @patch("idempotency.try_register_event", return_value=True)
    @patch("idempotency.remove_processed_event")
    @patch("idempotency.route_failed_message")
    def test_ack_no_se_llama_si_handler_falla(
        self, mock_route, mock_remove, mock_register
    ):
        """Si el handler falla, el middleware delega el ACK al router de fallos."""
>>>>>>> Stashed changes
        def mi_handler_roto(envelope):
            tx_log.append("handler")
            raise ValueError("Error persistente")

        wrapped = make_idempotent_middleware("q.m4.experience", mi_handler_roto)
        channel = _make_channel()
        method = _make_method(delivery_tag=66)
        properties = MagicMock(
            headers={"x-death": [{"queue": "q.m4.experience", "count": 2}]}
        )
        body = b'{"id":"evt-dlq"}'

        with patch("idempotency.claim_event", side_effect=_make_claim_mock(True, tx_log)):
            wrapped(_make_envelope("evt-dlq"), channel, method, properties, body)

<<<<<<< Updated upstream
        assert tx_log == ["claim", "handler", "rollback"]
        channel.basic_nack.assert_not_called()
        channel.basic_publish.assert_called_once()
        assert channel.basic_publish.call_args.kwargs["exchange"] == DLQ_EXCHANGE
        assert channel.basic_publish.call_args.kwargs["routing_key"] == "q.m4.experience"
        channel.basic_ack.assert_called_once_with(delivery_tag=66)

    def test_fallo_con_firma_legada_3_args_enruta_a_retry(self):
        """Invocar wrapped(envelope, channel, method) sin properties/body igual enruta a retry."""
        def mi_handler_roto(envelope):
            raise RuntimeError("Fallo sin properties explicitas")

        wrapped = make_idempotent_middleware("q.m4.experience", mi_handler_roto)
        channel = _make_channel()
        envelope = _make_envelope("evt-legacy-fail")

        with patch("idempotency.claim_event", side_effect=_make_claim_mock(True)):
            wrapped(envelope, channel, _make_method(delivery_tag=77))

        channel.basic_nack.assert_not_called()
        channel.basic_publish.assert_called_once()
        assert channel.basic_publish.call_args.kwargs["exchange"] == RETRY_EXCHANGE
        assert channel.basic_publish.call_args.kwargs["body"] == envelope.serialize().encode("utf-8")
        channel.basic_ack.assert_called_once_with(delivery_tag=77)

    def test_fallo_en_primer_intento_y_exito_en_reintento_no_pierde_evento(self):
        """
        Simula un fallo transitorio:
          - Intento 1: handler falla -> rollback -> enviado a RETRY_EXCHANGE.
          - Intento 2: handler tiene éxito -> commit -> ACK directo (sin publicar retry).
        """
        intentos = 0
        tx_log = []

        def handler_intermitente(envelope):
            nonlocal intentos
            intentos += 1
            if intentos == 1:
                raise RuntimeError("Fallo transitorio en intento 1")

        wrapped = make_idempotent_middleware("q.m4.experience", handler_intermitente)
        channel = _make_channel()
        envelope = _make_envelope("evt-retry-ok")
        body = envelope.serialize().encode("utf-8")

        # Ambos intentos ven is_new=True porque el primero hizo rollback
        with patch("idempotency.claim_event", side_effect=_make_claim_mock([True, True], tx_log)):
            wrapped(envelope, channel, _make_method(1), MagicMock(headers={"x-death": []}), body)
            assert channel.basic_publish.call_count == 1
            assert channel.basic_publish.call_args.kwargs["exchange"] == RETRY_EXCHANGE

            channel.reset_mock()
            wrapped(envelope, channel, _make_method(2), MagicMock(headers={"x-death": []}), body)
            channel.basic_publish.assert_not_called()
            channel.basic_ack.assert_called_once_with(delivery_tag=2)

        assert intentos == 2
        assert tx_log == ["claim", "rollback", "claim", "commit"]

    def test_excepcion_no_se_propaga_al_llamador(self):
        """El middleware captura la excepción del handler y la enruta sin derribar el worker."""
=======
    @patch("idempotency.try_register_event", return_value=True)
    @patch("idempotency.remove_processed_event")
    @patch("idempotency.route_failed_message")
    def test_excepcion_no_se_propaga_al_llamador(
        self, mock_route, mock_remove, mock_register
    ):
        """El middleware absorbe la excepción del handler; el consumidor no debe caerse."""
>>>>>>> Stashed changes
        def mi_handler_roto(envelope):
            raise Exception("Error catastrófico simulado")

        wrapped = make_idempotent_middleware("q.m4.experience", mi_handler_roto)

        with patch("idempotency.claim_event", side_effect=_make_claim_mock(True)):
            try:
                wrapped(_make_envelope(), _make_channel(), _make_method())
            except Exception as exc:
                pytest.fail(f"El middleware propagó una excepción inesperada: {exc}")


# ─── Tests de propiedades del middleware ──────────────────────────────────────

class TestPropiedadesMiddleware:
    """Verifica propiedades estructurales del middleware."""

    def test_preserva_nombre_y_docstring_del_handler(self):
        def mi_handler_especial(envelope):
            """Docstring original del handler."""
            pass

        wrapped = make_idempotent_middleware("q.m4.experience", mi_handler_especial)

        assert wrapped.__name__ == "mi_handler_especial"
        assert wrapped.__doc__ is not None and "Docstring original" in wrapped.__doc__

    def test_lanza_valueerror_con_consumer_id_vacio(self):
        def mi_handler(envelope):
            pass

        with pytest.raises(ValueError, match="consumer_id no puede ser vacio"):
            make_idempotent_middleware("", mi_handler)

    def test_lanza_valueerror_con_consumer_id_solo_espacios(self):
        def mi_handler(envelope):
            pass

        with pytest.raises(ValueError, match="consumer_id no puede ser vacio"):
            make_idempotent_middleware("   ", mi_handler)


# ─── Test multi-consumidor ────────────────────────────────────────────────────

class TestMultiConsumidor:
    """
    El mismo event_id debe poder procesarse independientemente por
    distintos consumer_id (un consumidor por módulo).
    """

    def test_mismo_evento_distintos_consumidores_son_independientes(self):
        with patch("idempotency.claim_event", side_effect=_make_claim_mock(True)):
            ejecuciones_m4 = []
            ejecuciones_m3 = []

            def handler_m4(envelope):
                ejecuciones_m4.append(envelope.id)

            def handler_m3(envelope):
                ejecuciones_m3.append(envelope.id)

            wrapped_m4 = make_idempotent_middleware("q.m4.experience", handler_m4)
            wrapped_m3 = make_idempotent_middleware("q.m3.publish", handler_m3)

            envelope = _make_envelope("evt-compartido-001")
            channel = _make_channel()

            wrapped_m4(envelope, channel, _make_method(1))
            wrapped_m3(envelope, channel, _make_method(2))

        assert ejecuciones_m4 == ["evt-compartido-001"]
        assert ejecuciones_m3 == ["evt-compartido-001"]


# ─── Tests de firmas de handler y decorador ───────────────────────────────────

class TestFirmasYDecorador:
    """Verifica compatibilidad con distintas firmas y con @idempotent_handler."""

    def test_handler_con_firma_simple_un_parametro(self):
        llamadas = []

        def mi_handler(envelope):
            llamadas.append(envelope.id)

        wrapped = make_idempotent_middleware("q.m4.experience", mi_handler)
        channel = _make_channel()

        with patch("idempotency.claim_event", side_effect=_make_claim_mock(True)):
            wrapped(_make_envelope("evt-1p"), channel, _make_method(1))

        assert llamadas == ["evt-1p"]
        channel.basic_ack.assert_called_once_with(delivery_tag=1)

    def test_handler_con_dos_parametros_recibe_envelope_y_channel(self):
        llamadas = []

        def mi_handler(envelope, channel):
            llamadas.append((envelope.id, channel))

        wrapped = make_idempotent_middleware("q.m4.experience", mi_handler)
        channel = _make_channel()

        with patch("idempotency.claim_event", side_effect=_make_claim_mock(True)):
            wrapped(_make_envelope("evt-2p"), channel, _make_method(1))

        assert len(llamadas) == 1
        assert llamadas[0][0] == "evt-2p"
        assert llamadas[0][1] is channel
        channel.basic_ack.assert_called_once_with(delivery_tag=1)

    def test_idempotent_handler_como_decorador(self):
        llamadas = []

        @idempotent_handler("q.m4.experience")
        def mi_handler_decorado(envelope):
            llamadas.append(envelope.id)

        channel = _make_channel()

        with patch("idempotency.claim_event", side_effect=_make_claim_mock(True)):
            mi_handler_decorado(_make_envelope("evt-dec"), channel, _make_method(1))

        assert llamadas == ["evt-dec"]
        channel.basic_ack.assert_called_once_with(delivery_tag=1)
