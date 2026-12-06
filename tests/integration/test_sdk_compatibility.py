import json
import os
import uuid
from pathlib import Path

import pytest

from cursus import (
    AdminClient,
    AdminConfig,
    Event,
    EventStore,
    TopicDefinitionPatch,
    TransactionalProducer,
    TruncateTopicOptions,
)
from cursus.broker_saga import BrokerSagaStateRecord
from cursus.errors import CursusError


def test_append_expected_and_atomic_batch(broker_addr):
    topic = f"python-batch-{uuid.uuid4()}"
    with EventStore(broker_addr, topic, "batch") as store:
        store.create_topic(1)
        event = Event(type="Changed", payload="{}")
        assert store.append_expected("order", 0, event).version == 1
        store.append_batch("order", 1, [event, event])
        with pytest.raises((ValueError, CursusError)):
            store.append_batch("order", 3, [event, Event(type="Invalid", payload="")])
        assert [record.version for record in store.read_stream("order").events] == [1, 2, 3]


def test_instance_receipt_and_transaction_epoch(broker_addr):
    topic = f"python-instance-{uuid.uuid4()}"
    admin = AdminClient(AdminConfig(brokers=[broker_addr]))
    definition = admin.create_topic(topic, TopicDefinitionPatch(partitions=1, idempotent=True))
    assert definition.instance_id
    options = TruncateTopicOptions(definition.revision, definition.instance_id)
    first = admin.truncate_topic(topic, options)
    second = admin.truncate_topic(topic, options)
    assert not first.replayed and second.replayed
    assert first.instance_id == second.instance_id
    assert first.revision == second.revision

    producer = TransactionalProducer(f"python-epoch-{uuid.uuid4()}", [broker_addr])
    with producer:
        epoch = producer.epoch
        producer.publish(topic, "first")
    with producer:
        assert producer.epoch > epoch
        producer.publish(topic, "second")


def test_reads_legacy_go_and_shared_saga_state():
    contracts = os.environ.get("CURSUS_CONTRACTS_DIR")
    if not contracts:
        pytest.skip("set CURSUS_CONTRACTS_DIR to the broker contracts directory")
    fixture = Path(contracts) / "fixtures" / "saga-state-compatibility.json"
    values = json.loads(fixture.read_text(encoding="utf-8"))
    for name in ("legacy_go", "shared"):
        record = BrokerSagaStateRecord.from_json(json.dumps(values[name]))
        assert record.state.saga_id == "order-17"
        assert record.state.data == {"count": 2}
        assert record.state.effects["stock"].command_id == "stable-stock-command"
        assert record.state.effects["stock"].status == "PENDING"
        assert json.loads(record.to_json())["schema_version"] == 2
