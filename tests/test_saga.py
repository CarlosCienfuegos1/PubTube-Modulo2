import uuid
from datetime import datetime, timedelta, timezone
from uuid import NAMESPACE_URL, uuid5

import pytest

from envelope import EventEnvelope
from saga import SagaInstance, SagaState, normalize_event_type
from saga_store import SagaRepository

CORRELATION_ID = "550e8400-e29b-41d4-a716-446655440000"
OTHER_CORRELATION_ID = "550e8400-e29b-41d4-a716-446655440001"


def event(event_type, correlation_id=CORRELATION_ID, payload=None):
    return EventEnvelope(
        id=str(uuid.uuid4()),
        type=event_type,
        version=1,
        timestamp=datetime.now(timezone.utc).isoformat(),
        correlationId=correlation_id,
        source="module-3",
        payload=payload or {},
    )

def test_saga_records_happy_path_history_and_transitions():
    scheduled = event("m3.publish.scheduled", payload={"contentId": "video-1"})
    saga = SagaInstance.start(scheduled, timeout_seconds=60)
    emitted = []
    publication = {"youtubeVideoId": "yt-1", "publishedAt": "2026-01-01"}

    saga.handle_event(
        event("m3.publish.completed", payload=publication),
        60,
        lambda key, payload, causation: emitted.append((key, payload, causation.type)),
    )
    notice = emitted[0][1]
    saga.handle_event(
        event("m4.team.notified", payload={"notificationId": notice["notificationId"]}),
        60,
        lambda key, payload, causation: emitted.append((key, payload, causation.type)),
    )

    assert saga.state == SagaState.COMPLETED
    assert [item.to_state for item in saga.history] == [
        SagaState.SCHEDULED,
        SagaState.PUBLISHING,
        SagaState.WAITING_NOTIFICATION,
        SagaState.COMPLETED,
    ]
    assert emitted[0][0] == "m2.notify.requested"
    expected_notification_id = str(
        uuid5(
            NAMESPACE_URL,
            f"{CORRELATION_ID}:video-1:publish.completed",
        )
    )
    assert notice == {
        "notificationId": expected_notification_id,
        "reason": "publish.completed",
        "attempt": 1,
        "contentId": "video-1",
        "publication": publication,
    }
    assert saga.deadline is None


def test_saga_compensates_publication_failure():
    saga = SagaInstance.start(
        event("m3.publish.scheduled"), 60, max_step_retries=0
    )
    emitted = []
    saga.handle_event(
        event("m3.publish.failed", payload={"reason": "quota"}),
        60,
        lambda key, payload, causation: emitted.append((key, payload)),
    )

    assert saga.state == SagaState.FAILED
    assert emitted[0][0] == "m2.publish.rollback"
    assert emitted[0][1]["reason"] == "publication failed"


def test_saga_retries_publication_before_compensation():
    saga = SagaInstance.start(
        event("m3.publish.scheduled"), 60, max_step_retries=1
    )
    emitted = []
    saga.handle_event(
        event("m3.publish.failed", payload={"reason": "transient"}),
        60,
        lambda key, payload, causation: emitted.append((key, payload)),
        max_step_retries=1,
    )
    assert saga.state == SagaState.PUBLISHING
    assert emitted[-1][0] == "m2.publish.execute"
    assert emitted[-1][1]["attempt"] == 2

    saga.handle_event(
        event("m3.publish.failed", payload={"reason": "permanent"}),
        60,
        lambda key, payload, causation: emitted.append((key, payload)),
        max_step_retries=1,
    )
    assert saga.state == SagaState.FAILED
    assert emitted[-1][0] == "m2.publish.rollback"


def test_notification_retries_reuse_id_and_original_publication():
    publication = {"youtubeVideoId": "yt-original", "metadata": {"title": "Original"}}
    saga = SagaInstance.start(
        event("m3.publish.scheduled", payload={"contentId": "video-2"}),
        60,
        max_step_retries=1,
    )
    emitted = []
    saga.handle_event(
        event("m3.publish.completed", payload=publication),
        60,
        lambda key, payload, causation: emitted.append((key, payload)),
    )
    first_notification = emitted[-1][1]

    saga.handle_event(
        event(
            "m4.notify.failed",
            payload={"notificationId": first_notification["notificationId"]},
        ),
        60,
        lambda key, payload, causation: emitted.append((key, payload)),
    )

    retry = emitted[-1][1]
    assert retry["notificationId"] == first_notification["notificationId"]
    assert retry["publication"] == publication
    assert retry["reason"] == "publish.completed"
    assert retry["attempt"] == 2


def test_mismatched_notification_id_is_ignored():
    saga = SagaInstance.start(
        event("m3.publish.scheduled"), 60, max_step_retries=0
    )
    saga.handle_event(
        event("m3.publish.completed", payload={"youtubeVideoId": "yt-1"}),
        60,
        lambda *_: None,
    )

    saga.handle_event(
        event(
            "m4.team.notified",
            payload={"notificationId": str(uuid.uuid4())},
        ),
        60,
        lambda *_: None,
    )

    assert saga.state == SagaState.WAITING_NOTIFICATION


def test_notification_timeout_reuses_id_and_publication_payload():
    publication = {"youtubeVideoId": "yt-timeout"}
    saga = SagaInstance.start(
        event("m3.publish.scheduled", payload={"contentId": "video-3"}),
        60,
        max_step_retries=1,
    )
    emitted = []
    saga.handle_event(
        event("m3.publish.completed", payload=publication),
        60,
        lambda key, payload, causation: emitted.append((key, payload)),
    )
    notification_id = emitted[-1][1]["notificationId"]
    saga.deadline = datetime.now(timezone.utc) - timedelta(seconds=1)

    assert saga.handle_timeout(
        datetime.now(timezone.utc),
        lambda key, payload, causation: emitted.append((key, payload)),
    )
    retry = emitted[-1][1]
    assert retry["notificationId"] == notification_id
    assert retry["publication"] == publication
    assert retry["attempt"] == 2


def test_saga_restaurada_reutiliza_notification_id_y_publication_payload():
    notification_id = "550e8400-e29b-41d4-a716-446655440090"
    publication = {"youtubeVideoId": "yt-persisted", "state": "published"}
    deadline = datetime.now(timezone.utc) - timedelta(seconds=1)
    saga = SagaRepository()._from_row((
        CORRELATION_ID,
        SagaState.WAITING_NOTIFICATION.value,
        "video-persisted",
        deadline,
        [],
        {"WAITING_NOTIFICATION": 1},
        notification_id,
        publication,
    ))
    emitted = []

    saga.handle_timeout(
        datetime.now(timezone.utc),
        lambda key, payload, causation: emitted.append((key, payload)),
        max_step_retries=1,
    )

    assert emitted[0][1]["notificationId"] == notification_id
    assert emitted[0][1]["publication"] == publication
    assert emitted[0][1]["attempt"] == 2


def test_saga_timeout_compensates_after_retries():
    saga = SagaInstance.start(event("m3.publish.scheduled"), 60)
    saga.handle_event(
        event("m3.publish.completed", payload={"youtubeVideoId": "yt-1"}),
        60,
        lambda *_: None,
    )
    emitted = []
    for _ in range(3):
        saga.deadline = datetime.now(timezone.utc) - timedelta(seconds=1)
        assert saga.handle_timeout(
            datetime.now(timezone.utc),
            lambda key, payload, causation: emitted.append((key, payload)),
        )

    assert saga.state == SagaState.FAILED
    assert emitted[-1][0] == "m2.publish.rollback"


def test_saga_compensates_notification_failure():
    saga = SagaInstance.start(
        event("m3.publish.scheduled"), 60, max_step_retries=0
    )
    emitted = []
    saga.handle_event(
        event("m3.publish.completed", payload={"youtubeVideoId": "yt-1"}),
        60,
        lambda key, payload, causation: emitted.append((key, payload)),
    )
    notification_id = emitted[0][1]["notificationId"]

    saga.handle_event(
        event(
            "m4.notify.failed",
            payload={
                "notificationId": notification_id,
                "reason": "provider unavailable",
            },
        ),
        60,
        lambda key, payload, causation: emitted.append((key, payload)),
    )

    assert saga.state == SagaState.FAILED
    assert emitted[-1][0] == "m2.publish.rollback"
    assert emitted[-1][1]["reason"] == "notification failed"


def test_saga_rejects_event_from_other_correlation():
    saga = SagaInstance.start(event("m3.publish.scheduled"), 60)
    with pytest.raises(ValueError, match="correlationId"):
        saga.handle_event(
            event("m3.publish.completed", OTHER_CORRELATION_ID),
            60,
            lambda *_: None,
        )


def test_normalize_event_type_accepts_m3_short_type_with_matching_routing_key():
    assert normalize_event_type("publish.scheduled", "m3.publish.scheduled") == "m3.publish.scheduled"
    assert normalize_event_type("publish.completed", "m3.publish.completed") == "m3.publish.completed"
    assert normalize_event_type("publish.failed", "m3.publish.failed") == "m3.publish.failed"
    assert normalize_event_type("m3.publish.scheduled", "m3.publish.scheduled") == "m3.publish.scheduled"
    assert normalize_event_type("m3.publish.scheduled") == "m3.publish.scheduled"
    assert normalize_event_type("publish.scheduled") == "publish.scheduled"
    assert normalize_event_type("publish.scheduled", "m3.publish.completed") == "publish.scheduled"
    assert normalize_event_type("publish.scheduled", "other.publish.scheduled") == "publish.scheduled"


def test_saga_accepts_unprefixed_m3_events_with_m3_routing_key():
    scheduled = event("publish.scheduled", payload={"contentId": "video-m3"})
    saga = SagaInstance.start(scheduled, timeout_seconds=60)
    emitted = []
    publication = {"youtubeVideoId": "yt-m3", "ownerId": "user-1"}

    saga.handle_event(
        event("publish.completed", payload=publication),
        60,
        lambda key, payload, causation: emitted.append((key, payload)),
        routing_key="m3.publish.completed",
    )
    assert saga.state == SagaState.WAITING_NOTIFICATION
    assert emitted[0][0] == "m2.notify.requested"
    assert emitted[0][1]["publication"] == publication

    notice_id = emitted[0][1]["notificationId"]
    saga.handle_event(
        event("m4.team.notified", payload={"notificationId": notice_id}),
        60,
        lambda key, payload, causation: emitted.append((key, payload)),
        routing_key="m4.team.notified",
    )
    assert saga.state == SagaState.COMPLETED


def test_saga_compensates_unprefixed_m3_publish_failed_with_m3_routing_key():
    saga = SagaInstance.start(event("publish.scheduled"), 60, max_step_retries=0)
    emitted = []
    saga.handle_event(
        event("publish.failed", payload={"reason": "quota"}),
        60,
        lambda key, payload, causation: emitted.append((key, payload)),
        routing_key="m3.publish.failed",
    )
    assert saga.state == SagaState.FAILED
    assert emitted[0][0] == "m2.publish.rollback"


def test_saga_ignores_unprefixed_m3_event_without_matching_routing_key():
    saga = SagaInstance.start(event("publish.scheduled"), 60, max_step_retries=0)
    emitted = []
    saga.handle_event(
        event("publish.completed", payload={"youtubeVideoId": "yt-ignore"}),
        60,
        lambda key, payload, causation: emitted.append((key, payload)),
    )
    assert saga.state == SagaState.PUBLISHING
    assert emitted == []
