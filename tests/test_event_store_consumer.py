from unittest.mock import MagicMock

import event_store_consumer


def test_main_inicializa_store_y_suscribe_con_reconexion(monkeypatch):
    initialized = []
    subscriptions = []
    monkeypatch.setattr(event_store_consumer, "init_db", lambda: initialized.append(True))
    monkeypatch.setattr(
        event_store_consumer,
        "subscribe_events",
        lambda **kwargs: subscriptions.append(kwargs),
    )

    event_store_consumer.main()

    assert initialized == [True]
    assert subscriptions[0]["queue"] == "q.m2.event_store"
    assert subscriptions[0]["routing_keys"] == ["#"]
    assert subscriptions[0]["idempotent"] is False


def test_callback_persiste_por_tipo_de_evento(monkeypatch):
    envelope = MagicMock(type="m1.video.uploaded", correlationId="corr", id="event")
    received = []
    monkeypatch.setattr(
        event_store_consumer,
        "insert_event",
        lambda event, routing_key: received.append((event, routing_key)) or True,
    )

    event_store_consumer.callback(envelope)

    assert received == [(envelope, "m1.video.uploaded")]
