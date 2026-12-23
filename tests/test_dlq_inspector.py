from unittest.mock import MagicMock, patch
import uuid

from envelope import EventEnvelope
from reliability import EXCHANGE_NAME, dlq_name
from dlq_inspector import consume_dlq


def _event():
    return EventEnvelope(
        id=str(uuid.uuid4()),
        type="m3.publish.completed",
        version=1,
        timestamp="2026-01-01T00:00:00Z",
        correlationId=str(uuid.uuid4()),
        source="module-3",
        payload={"contentId": "video-1"},
    )


@patch("dlq_inspector._build_connection_params")
@patch("dlq_inspector.pika.BlockingConnection")
def test_replay_usa_el_tipo_del_envelope_y_confirma(
    mock_connection_factory,
    mock_connection_params,
):
    channel = MagicMock()
    connection = MagicMock()
    connection.channel.return_value = channel
    mock_connection_factory.return_value = connection
    event = _event()
    properties = MagicMock(headers={})
    method = MagicMock(delivery_tag=7, routing_key=dlq_name("q.m4.experience"))

    def consume_once():
        callback = channel.basic_consume.call_args.kwargs["on_message_callback"]
        callback(channel, method, properties, event.serialize().encode("utf-8"))
        raise KeyboardInterrupt

    channel.start_consuming.side_effect = consume_once

    consume_dlq("q.m4.experience", reprocess=True)

    channel.confirm_delivery.assert_called_once_with()
    assert channel.basic_publish.call_args.kwargs["exchange"] == EXCHANGE_NAME
    assert channel.basic_publish.call_args.kwargs["routing_key"] == event.type
    assert channel.basic_publish.call_args.kwargs["mandatory"] is True
    channel.basic_ack.assert_called_once_with(delivery_tag=7)


def _v2_event():
    return EventEnvelope(
        id=str(uuid.uuid4()),
        type="m1.video.uploaded",
        version=2,
        timestamp="2026-12-18T12:00:00+00:00",
        correlationId=str(uuid.uuid4()),
        source="module-1",
        payload={"contentId": "video-1", "ownerId": "user-1"},
    )


@patch("dlq_inspector._build_connection_params")
@patch("dlq_inspector.pika.BlockingConnection")
def test_replay_de_envelope_v2_m1_usa_el_tipo_del_envelope_y_confirma(
    mock_connection_factory,
    mock_connection_params,
):
    channel = MagicMock()
    connection = MagicMock()
    connection.channel.return_value = channel
    mock_connection_factory.return_value = connection
    event = _v2_event()
    properties = MagicMock(headers={})
    method = MagicMock(delivery_tag=21, routing_key=dlq_name("q.m2.event_store"))

    def consume_once():
        callback = channel.basic_consume.call_args.kwargs["on_message_callback"]
        callback(channel, method, properties, event.serialize().encode("utf-8"))
        raise KeyboardInterrupt

    channel.start_consuming.side_effect = consume_once

    consume_dlq("q.m2.event_store", reprocess=True)

    channel.confirm_delivery.assert_called_once_with()
    assert channel.basic_publish.call_args.kwargs["exchange"] == EXCHANGE_NAME
    assert channel.basic_publish.call_args.kwargs["routing_key"] == event.type
    assert channel.basic_publish.call_args.kwargs["mandatory"] is True
    channel.basic_ack.assert_called_once_with(delivery_tag=21)


@patch("dlq_inspector._build_connection_params")
@patch("dlq_inspector.pika.BlockingConnection")
def test_replay_con_envelope_invalido_conserva_mensaje_en_dlq(
    mock_connection_factory,
    mock_connection_params,
):
    channel = MagicMock()
    connection = MagicMock()
    connection.channel.return_value = channel
    mock_connection_factory.return_value = connection
    method = MagicMock(delivery_tag=8)

    def consume_once():
        callback = channel.basic_consume.call_args.kwargs["on_message_callback"]
        callback(channel, method, MagicMock(headers={}), b"malformed")
        raise KeyboardInterrupt

    channel.start_consuming.side_effect = consume_once

    consume_dlq("q.m4.experience", reprocess=True)

    channel.basic_nack.assert_called_once_with(delivery_tag=8, requeue=True)
    channel.basic_ack.assert_not_called()
    channel.basic_publish.assert_not_called()
