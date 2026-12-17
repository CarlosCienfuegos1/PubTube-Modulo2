"""Verify an isolated RabbitMQ → Event Store → HTTP round trip."""
import json
import time
import uuid
from urllib.error import HTTPError
from urllib.request import urlopen

from event_bus import publish_event


base_url = "http://127.0.0.1:8002"
with urlopen(f"{base_url}/health", timeout=5) as response:
    assert json.load(response) == {"status": "ok"}

correlation_id = str(uuid.uuid4())
event = publish_event("ci.image.smoke", {"probe": "event-store"}, correlation_id, "module2-ci")
url = f"{base_url}/api/events/{correlation_id}"
for attempt in range(30):
    try:
        with urlopen(url, timeout=5) as response:
            result = json.load(response)
    except HTTPError as error:
        if error.code != 404:
            raise
        time.sleep(1)
    else:
        assert result["correlationId"] == correlation_id, result
        [stored] = result["events"]
        assert stored["id"] == event.id, stored
        assert stored["type"] == stored["routing_key"] == event.type, stored
        assert stored["payload"] == event.payload, stored
        print(f"Event {event.id} persisted and retrieved over HTTP.")
        break
else:
    raise AssertionError(f"Event {event.id} was not returned for correlationId {correlation_id}")
