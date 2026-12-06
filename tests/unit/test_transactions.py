import pytest

from cursus.broker_client import BrokerCommandClient
from cursus.errors import (
    AuthorizationDeniedError,
    BrokerError,
    ConnectionError,
    CursusError,
    ProducerFencedError,
)
from cursus.offsets import OffsetClient
from cursus.transaction import TransactionalProducer


class FakeBrokerClient(BrokerCommandClient):
    def __init__(self, responses: dict[tuple[str, str], list[str]]) -> None:
        super().__init__(["bootstrap:9000"], backoff_ms=0)
        self.responses = {key: list(value) for key, value in responses.items()}
        self.commands: list[tuple[str, str]] = []

    def _send_to_addr(self, addr: str, cmd: str) -> str:
        self.commands.append((addr, cmd))
        key = (addr, cmd)
        if key not in self.responses or not self.responses[key]:
            raise AssertionError(f"unexpected command {key}")
        return self.responses[key].pop(0)


def make_txn(client: FakeBrokerClient) -> TransactionalProducer:
    producer = TransactionalProducer(
        "tx-1", ["bootstrap:9000"], principal="alice", auth_token="secret"
    )
    producer._client = client
    return producer


def test_offset_client_lists_offsets_with_auth():
    client = FakeBrokerClient(
        {
            (
                "bootstrap:9000",
                "LIST_OFFSETS topic=orders partition=0 principal=alice auth_token=secret",
            ): ["OK topic=orders partitions=1 offsets=P0:earliest=0:latest=3:leo=3:hwm=3"],
        }
    )
    offsets = OffsetClient(["bootstrap:9000"], principal="alice", auth_token="secret")
    offsets._client = client

    result = offsets.list_offsets("orders", 0)

    assert result[0].latest == 3


def test_transaction_redirect_and_publish_partition_minus_one():
    init = "INIT_PRODUCER_ID transactional_id=tx-1"
    begin = "BEGIN_TXN transactional_id=tx-1 producerId=p1 epoch=4"
    publish = (
        "TXN_PUBLISH transactional_id=tx-1 topic=out partition=-1 producerId=p1 seqNum=1 "
        "epoch=4 message=processed principal=alice auth_token=secret"
    )
    client = FakeBrokerClient(
        {
            ("bootstrap:9000", init): ["ERROR: NOT_COORDINATOR host=broker-b port=9002"],
            ("broker-b:9002", init): ["OK transactional_id=tx-1 producerId=p1 epoch=4"],
            ("broker-b:9002", begin): ["OK transactional_id=tx-1 state=open producerId=p1 epoch=4"],
            ("broker-b:9002", publish): [
                "OK transactional_id=tx-1 staged_messages=1 topic=out partition=2"
            ],
        }
    )
    producer = make_txn(client)

    producer.begin_transaction()
    producer.publish("out", "processed", partition=-1)

    assert producer.producer_id == "p1"
    assert producer.epoch == 4
    assert client.commands == [
        ("bootstrap:9000", init),
        ("broker-b:9002", init),
        ("broker-b:9002", begin),
        ("broker-b:9002", publish),
    ]


def test_send_offsets_sorted_and_commit_abort_idempotent_success():
    producer = TransactionalProducer("tx-1", ["bootstrap:9000"])
    producer.producer_id = "p1"
    producer.epoch = 2
    client = FakeBrokerClient(
        {
            (
                "bootstrap:9000",
                "FIND_COORDINATOR transactional_id=tx-1",
            ): ["OK coordinator_id=1 coordinator_type=transaction host=broker-a port=9001"],
            (
                "bootstrap:9000",
                "SEND_OFFSETS_TO_TXN transactional_id=tx-1 producerId=p1 epoch=2 topic=input "
                "group=grp member=m1 generation=7 offsets=P0:11,P2:21",
            ): ["OK transactional_id=tx-1 staged_offsets=2"],
            (
                "bootstrap:9000",
                "END_TXN transactional_id=tx-1 producerId=p1 epoch=2 result=commit",
            ): ["OK transactional_id=tx-1 state=committed messages=0 offsets=2"],
            (
                "bootstrap:9000",
                "END_TXN transactional_id=tx-1 producerId=p1 epoch=2 result=abort",
            ): ["OK transactional_id=tx-1 state=aborted"],
        }
    )
    producer._client = client

    producer.send_offsets_to_transaction("input", "grp", "m1", 7, {2: 21, 0: 11})
    producer.commit_transaction()
    producer.abort_transaction()


def test_transaction_context_aborts_on_exception():
    producer = TransactionalProducer("tx-1", ["bootstrap:9000"])
    producer.producer_id = "p1"
    producer.epoch = 2
    client = FakeBrokerClient(
        {
            ("bootstrap:9000", "BEGIN_TXN transactional_id=tx-1 producerId=p1 epoch=2"): [
                "OK transactional_id=tx-1 state=open producerId=p1 epoch=2"
            ],
            (
                "bootstrap:9000",
                "END_TXN transactional_id=tx-1 producerId=p1 epoch=2 result=abort",
            ): ["OK transactional_id=tx-1 state=aborted"],
        }
    )
    producer._client = client

    with pytest.raises(RuntimeError):
        with producer.transaction():
            raise RuntimeError("handler failed")


def test_failed_abort_preserves_transaction_body_error(monkeypatch, caplog):
    producer = TransactionalProducer("tx-1", ["bootstrap:9000"])
    original = RuntimeError("handler failed")
    monkeypatch.setattr(producer, "begin_transaction", lambda: None)

    def abort():
        raise ConnectionError("abort acknowledgement lost")

    monkeypatch.setattr(producer, "abort_transaction", abort)
    with pytest.raises(RuntimeError) as err, producer.transaction():
        raise original
    assert err.value is original
    assert "abort acknowledgement lost" in caplog.text


@pytest.mark.parametrize("wrapper", [False, True])
def test_transaction_context_retries_the_same_commit_after_response_loss(monkeypatch, wrapper):
    producer = TransactionalProducer("tx-1", ["bootstrap:9000"])
    producer.producer_id = "p1"
    producer.epoch = 2
    commands = []

    def send(cmd):
        commands.append(cmd)
        if len(commands) == 2:
            raise ConnectionError("commit response lost")
        return "OK"

    monkeypatch.setattr(producer, "_send", send)
    with producer.transaction() if wrapper else producer:
        pass

    assert (
        commands[1:]
        == [
            "END_TXN transactional_id=tx-1 producerId=p1 epoch=2 result=commit",
        ]
        * 2
    )


def test_transaction_fencing_and_authorization_errors_are_typed():
    producer = TransactionalProducer("tx-1", ["bootstrap:9000"])
    producer.producer_id = "p1"
    producer.epoch = 1
    client = FakeBrokerClient(
        {
            ("bootstrap:9000", "BEGIN_TXN transactional_id=tx-1 producerId=p1 epoch=1"): [
                "ERROR: producer_fenced transactional_id=tx-1 current_epoch=2 requested_epoch=1"
            ],
        }
    )
    producer._client = client

    with pytest.raises(ProducerFencedError):
        producer.begin_transaction()

    client = FakeBrokerClient(
        {
            ("bootstrap:9000", "LIST_OFFSETS topic=orders"): [
                "ERROR: NOT_AUTHORIZED_FOR_TOPIC topic=orders operation=read"
            ],
        }
    )
    offsets = OffsetClient(["bootstrap:9000"])
    offsets._client = client
    with pytest.raises(AuthorizationDeniedError):
        offsets.list_offsets("orders")


@pytest.mark.parametrize(
    ("lost_request", "replayed_decision"),
    [
        ("BEGIN_TXN", "abort"),
        ("END_TXN", "commit"),
    ],
)
def test_reuse_resolves_pending_decision_before_reinitialization(
    monkeypatch, lost_request, replayed_decision
):
    producer = TransactionalProducer("tx-1", ["bootstrap:9000"])
    commands = []
    lost = False
    epoch = 0

    def send(command):
        nonlocal lost, epoch
        commands.append(command)
        if not lost and command.startswith(lost_request):
            lost = True
            raise ConnectionError("acknowledgement lost")
        if command.startswith("INIT_PRODUCER_ID"):
            epoch += 1
            return f"OK transactional_id=tx-1 producerId=p1 epoch={epoch}"
        return "OK"

    monkeypatch.setattr(producer, "_send", send)
    with pytest.raises(ConnectionError, match="acknowledgement lost"):
        producer.begin_transaction()
        producer.commit_transaction()
    with pytest.raises(CursusError, match="unresolved"):
        producer.init_producer_id()
    if replayed_decision == "commit":
        with pytest.raises(CursusError, match="unresolved"):
            producer.abort_transaction()

    producer.begin_transaction()
    init = "INIT_PRODUCER_ID transactional_id=tx-1"
    begin = "BEGIN_TXN transactional_id=tx-1 producerId=p1 epoch="
    end = f"END_TXN transactional_id=tx-1 producerId=p1 epoch=1 result={replayed_decision}"
    expected = [init, begin + "1", end]
    if replayed_decision == "commit":
        expected.append(end)
    assert commands == [*expected, init, begin + "2"]


INIT = "INIT_PRODUCER_ID transactional_id=tx-1"
BEGIN_ONE = "BEGIN_TXN transactional_id=tx-1 producerId=p1 epoch=1"
BEGIN_TWO = "BEGIN_TXN transactional_id=tx-1 producerId=p1 epoch=2"
COMMIT_ONE = "END_TXN transactional_id=tx-1 producerId=p1 epoch=1 result=commit"
ABORT_ONE = "END_TXN transactional_id=tx-1 producerId=p1 epoch=1 result=abort"


def producer_with_commit_failures(monkeypatch, *failures):
    producer = TransactionalProducer("tx-1", ["bootstrap:9000"])
    responses = iter(failures)
    commands = []

    def send(transactional_id, command):
        assert transactional_id == "tx-1"
        commands.append(command)
        if command == INIT:
            return f"OK transactional_id=tx-1 producerId=p1 epoch={commands.count(INIT)}"
        if command == COMMIT_ONE:
            response = next(responses, "OK")
            if isinstance(response, Exception):
                raise response
            return response
        return "OK"

    monkeypatch.setattr(producer._client, "send_transaction_coordinator", send)
    return producer, commands


@pytest.mark.parametrize(
    "response",
    ["ERROR: offset_regression", "ERROR: transaction_commit_failed state=open"],
)
def test_abort_original_epoch_after_commit_is_rejected_while_open(monkeypatch, response):
    producer, commands = producer_with_commit_failures(monkeypatch, response)
    producer.begin_transaction()
    with pytest.raises(BrokerError) as failure:
        producer.commit_transaction()
    assert failure.value.response == response

    producer.abort_transaction()
    producer.begin_transaction()
    assert commands == [INIT, BEGIN_ONE, COMMIT_ONE, ABORT_ONE, INIT, BEGIN_TWO]


@pytest.mark.parametrize(
    ("response", "error_type"),
    [
        ("ERROR: producer_fenced current_epoch=2", ProducerFencedError),
        ("ERROR: transaction_not_found", BrokerError),
    ],
)
def test_session_loss_during_replay_allows_explicit_reinitialization(
    monkeypatch, response, error_type
):
    producer, commands = producer_with_commit_failures(
        monkeypatch, ConnectionError("acknowledgement lost"), response
    )
    producer.begin_transaction()
    with pytest.raises(ConnectionError, match="acknowledgement lost"):
        producer.commit_transaction()
    with pytest.raises(error_type) as failure:
        producer.begin_transaction()
    assert failure.value.response == response
    assert commands == [INIT, BEGIN_ONE, COMMIT_ONE, COMMIT_ONE]

    producer.init_producer_id()
    producer.begin_transaction()
    assert commands == [INIT, BEGIN_ONE, COMMIT_ONE, COMMIT_ONE, INIT, BEGIN_TWO]


def test_retries_commit_on_original_epoch_after_error_while_committing(monkeypatch):
    producer, commands = producer_with_commit_failures(
        monkeypatch, "ERROR: transaction_commit_failed state=committing"
    )
    producer.begin_transaction()
    with pytest.raises(BrokerError, match="transaction_commit_failed"):
        producer.commit_transaction()
    with pytest.raises(CursusError, match="unresolved"):
        producer.abort_transaction()
    with pytest.raises(CursusError, match="unresolved"):
        producer.init_producer_id()

    producer.begin_transaction()
    assert commands == [INIT, BEGIN_ONE, COMMIT_ONE, COMMIT_ONE, INIT, BEGIN_TWO]
