"""Máquina de estados y reglas de negocio de la Saga de publicación (US-B7)."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from enum import Enum
from typing import Any, Callable, Dict, List, Optional
from uuid import NAMESPACE_URL, uuid4, uuid5

from envelope import EventEnvelope

_M3_EVENT_ALIASES: Dict[str, str] = {
    "publish.scheduled": "m3.publish.scheduled",
    "publish.completed": "m3.publish.completed",
    "publish.failed": "m3.publish.failed",
}


def normalize_event_type(event_type: str, routing_key: Optional[str] = None) -> str:
    """Normaliza eventos de M3 (`publish.*`) cuando viajan con routing key `m3.publish.*`."""
    expected = _M3_EVENT_ALIASES.get(event_type)
    if expected is not None and routing_key == expected:
        return expected
    return event_type


class SagaState(str, Enum):
    SCHEDULED = "SCHEDULED"
    PUBLISHING = "PUBLISHING"
    WAITING_NOTIFICATION = "WAITING_NOTIFICATION"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"


@dataclass(frozen=True)
class SagaTransition:
    from_state: Optional[SagaState]
    to_state: SagaState
    reason: str
    at: str


@dataclass
class SagaInstance:
    correlation_id: str
    state: SagaState
    content_id: Optional[str] = None
    publication_payload: Optional[Dict[str, Any]] = None
    pending_notification_id: Optional[str] = None
    deadline: Optional[datetime] = None
    step_attempts: Dict[str, int] = field(default_factory=dict)
    max_step_retries: int = 2
    history: List[SagaTransition] = field(default_factory=list)

    @classmethod
    def start(
        cls,
        event: EventEnvelope,
        timeout_seconds: float,
        max_step_retries: int = 2,
    ) -> "SagaInstance":
        if not event.correlationId.strip():
            raise ValueError("La Saga requiere un correlationId no vacío.")
        instance = cls(
            correlation_id=event.correlationId,
            state=SagaState.SCHEDULED,
            content_id=event.payload.get("contentId"),
            max_step_retries=max_step_retries,
        )
        instance._transition(SagaState.SCHEDULED, "publish.scheduled")
        instance._move_to(SagaState.PUBLISHING, "publication requested")
        instance.step_attempts["PUBLISHING"] = 1
        instance._set_deadline(timeout_seconds)
        return instance

    def handle_event(
        self,
        event: EventEnvelope,
        timeout_seconds: float,
        emit: Callable[[str, Dict[str, Any], EventEnvelope], None],
        max_step_retries: Optional[int] = None,
        routing_key: Optional[str] = None,
    ) -> None:
        retries = self.max_step_retries if max_step_retries is None else max_step_retries
        self._ensure_correlation(event)
        if self.state in (SagaState.COMPLETED, SagaState.FAILED):
            return
        event_type = normalize_event_type(event.type, routing_key)
        if event_type == "m3.publish.completed":
            if self.state != SagaState.PUBLISHING:
                return
            self.publication_payload = dict(event.payload)
            self.pending_notification_id = self._notification_id()
            self._move_to(SagaState.WAITING_NOTIFICATION, "publication completed")
            self.step_attempts["WAITING_NOTIFICATION"] = 1
            self._set_deadline(timeout_seconds)
            emit(
                "m2.notify.requested",
                self._notification_payload(attempt=1),
                event,
            )
        elif event_type == "m3.publish.failed":
            if not self._retry_step(
                "PUBLISHING", timeout_seconds, retries, emit, event,
                "m2.publish.execute",
            ):
                self._compensate("publication failed", event, emit)
        elif event_type == "m4.notify.failed":
            if self.state == SagaState.WAITING_NOTIFICATION:
                if event.payload.get("notificationId") != self.pending_notification_id:
                    return
                if not self._retry_step(
                    "WAITING_NOTIFICATION", timeout_seconds, retries,
                    emit, event, "m2.notify.requested",
                ):
                    self._compensate("notification failed", event, emit)
        elif event_type == "m4.team.notified":
            if self.state != SagaState.WAITING_NOTIFICATION:
                return
            if event.payload.get("notificationId") != self.pending_notification_id:
                return
            self._move_to(SagaState.COMPLETED, "notification sent")
            self.pending_notification_id = None
            self.deadline = None

    def handle_timeout(
        self,
        now: datetime,
        emit: Callable[[str, Dict[str, Any], EventEnvelope], None],
        max_step_retries: Optional[int] = None,
    ) -> bool:
        retries = self.max_step_retries if max_step_retries is None else max_step_retries
        if (
            self.state in (SagaState.PUBLISHING, SagaState.WAITING_NOTIFICATION)
            and self.deadline is not None
            and now >= self.deadline
        ):
            synthetic = EventEnvelope(
                id=str(uuid4()),
                type="saga.timeout",
                version=1,
                timestamp=datetime.now(timezone.utc).isoformat(),
                correlationId=self.correlation_id,
                source="module-2",
                payload={"state": self.state.value},
            )
            if not self._retry_step(
                self.state.value,
                max(0.001, (self.deadline - now).total_seconds()),
                retries,
                emit,
                synthetic,
                "m2.publish.execute" if self.state == SagaState.PUBLISHING
                else "m2.notify.requested",
                allow_timeout_retry=True,
            ):
                self._compensate(f"timeout in {self.state.value}", synthetic, emit)
            return True
        return False

    def _compensate(
        self,
        reason: str,
        causation: EventEnvelope,
        emit: Callable[[str, Dict[str, Any], EventEnvelope], None],
    ) -> None:
        if self.state == SagaState.FAILED:
            return
        previous = self.state
        self._move_to(SagaState.FAILED, reason)
        self.pending_notification_id = None
        self.deadline = None
        emit(
            "m2.publish.rollback",
            {
                "contentId": self.content_id,
                "failedState": previous.value,
                "reason": reason,
            },
            causation,
        )

    def _retry_step(
        self,
        step: str,
        timeout_seconds: float,
        max_step_retries: int,
        emit: Callable[[str, Dict[str, Any], EventEnvelope], None],
        causation: EventEnvelope,
        routing_key: str,
        allow_timeout_retry: bool = False,
    ) -> bool:
        attempt = self.step_attempts.get(step, 1)
        if allow_timeout_retry:
            attempt = self.step_attempts.get(step, 1)
        if attempt > max_step_retries:
            return False
        attempt += 1
        self.step_attempts[step] = attempt
        self._set_deadline(max(timeout_seconds, 0.001))
        if routing_key == "m2.notify.requested":
            payload = self._notification_payload(attempt=attempt, retry=True)
        else:
            payload = {"contentId": self.content_id, "attempt": attempt, "retry": True}
        emit(routing_key, payload, causation)
        return True

    def _notification_id(self) -> str:
        reason = "publish.completed"
        return str(
            uuid5(
                NAMESPACE_URL,
                f"{self.correlation_id}:{self.content_id}:{reason}",
            )
        )

    def _notification_payload(
        self,
        attempt: int,
        retry: bool = False,
    ) -> Dict[str, Any]:
        if self.pending_notification_id is None:
            self.pending_notification_id = self._notification_id()
        payload: Dict[str, Any] = {
            "notificationId": self.pending_notification_id,
            "reason": "publish.completed",
            "attempt": attempt,
            "contentId": self.content_id,
            "publication": self.publication_payload or {},
        }
        if retry:
            payload["retry"] = True
        return payload

    def _ensure_correlation(self, event: EventEnvelope) -> None:
        if event.correlationId != self.correlation_id:
            raise ValueError("El correlationId del evento no coincide con la Saga.")

    def _set_deadline(self, timeout_seconds: float) -> None:
        if timeout_seconds <= 0:
            raise ValueError("timeout_seconds debe ser mayor que cero.")
        self.deadline = datetime.now(timezone.utc) + timedelta(seconds=timeout_seconds)

    def _move_to(self, state: SagaState, reason: str) -> None:
        self.state = state
        self._transition(state, reason)

    def _transition(self, state: SagaState, reason: str) -> None:
        self.history.append(
            SagaTransition(
                from_state=None if len(self.history) == 0 else self.history[-1].to_state,
                to_state=state,
                reason=reason,
                at=datetime.now(timezone.utc).isoformat(),
            )
        )
