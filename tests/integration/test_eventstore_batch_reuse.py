import os
from uuid import uuid4

import pytest

from cursus import Event, EventStore, TransactionalProducer


def test_repeated_batches_leave_room_for_another_producer():
    broker = os.environ.get("CURSUS_TXN_LIMIT_TEST_BROKER")
    if not broker:
        pytest.skip("set CURSUS_TXN_LIMIT_TEST_BROKER to a fresh broker with MAX_TRANSACTIONS=2")
    topic = f"python-batch-limit-{uuid4()}"
    with EventStore(broker, topic, "events") as store:
        store.create_topic(1)
        payloads = []
        producer = TransactionalProducer(f"python-other-{uuid4()}", [broker])
        for batch in range(8):
            events = _events(batch)
            store.append_batch("order", batch * 2, events)
            payloads.extend(event.payload for event in events)
        with producer:
            producer.append_stream(topic, "other", 1, "{}", event_type="Changed")
            events = _events(8)
            store.append_batch("order", 16, events)
            payloads.extend(event.payload for event in events)
        records = store.read_stream("order").events
        assert [record.version for record in records] == list(range(1, 19))
        assert [record.payload for record in records] == payloads
        assert [record.version for record in store.read_stream("other").events] == [1]


def _events(batch: int) -> list[Event]:
    return [
        Event(type="Changed", payload=f'{{"id":{index}}}')
        for index in range(batch * 2, batch * 2 + 2)
    ]
