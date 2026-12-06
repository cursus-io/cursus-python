import json
from typing import Any

from cursus.errors import ConnectionError
from cursus.protocol.command import CommandBuilder
from cursus.protocol.decoder import decode_batch
from cursus.types import Snapshot, StreamData, StreamEvent


def decode_stream_envelope(data: bytes) -> dict[str, Any]:
    try:
        envelope = json.loads(data)
    except json.JSONDecodeError as exc:
        raise ConnectionError(f"broker: {data.decode(errors='replace')}") from exc
    if not isinstance(envelope, dict):
        raise ConnectionError("invalid stream page envelope")
    if envelope.get("status") == "ERROR":
        raise ConnectionError(f"broker: {envelope.get('error', 'read stream failed')}")
    if envelope.get("status") != "OK":
        raise ConnectionError(f"unexpected read stream status: {envelope.get('status')}")
    return envelope


class StreamReplay:
    def __init__(self, topic: str, key: str, from_version: int, *, paged: bool = True) -> None:
        self.topic = topic
        self.key = key
        self.paged = paged
        self.next_version = max(1, from_version)
        self.wire_version = from_version
        self.through_version: int | None = None
        self.replay_identity = ""
        self.snapshot: Snapshot | None = None
        self.events: list[StreamEvent] = []
        self.first_page = True

    def command(self) -> str:
        return CommandBuilder.read_stream(
            self.topic,
            self.key,
            self.wire_version,
            paged=self.paged,
            through_version=self.through_version,
            replay_identity=self.replay_identity,
        )

    def add_page(self, envelope: dict[str, Any], batch: bytes) -> StreamData | None:
        boundary = envelope.get("stream_version")
        identity = envelope.get("replay_identity", "")
        snap = envelope.get("snapshot")
        if self.first_page:
            self.through_version = boundary
            self.replay_identity = identity
            if snap is not None:
                self.snapshot = Snapshot(version=snap["version"], payload=snap["payload"])
                self.next_version = max(self.next_version, self.snapshot.version + 1)
            self.first_page = False
        elif (
            snap is not None
            or (self.replay_identity and identity != self.replay_identity)
            or (self.through_version is not None and boundary != self.through_version)
        ):
            raise ConnectionError(f"stream replay boundary changed at version {self.next_version}")

        messages = decode_batch(batch)[0] if batch else []
        if envelope.get("count", len(messages)) != len(messages):
            raise ConnectionError("stream page count mismatch")
        for message in messages:
            if message.aggregate_version != self.next_version or (
                self.through_version is not None and self.next_version > self.through_version
            ):
                raise ConnectionError(f"noncontiguous stream at version {self.next_version}")
            self.events.append(
                StreamEvent(
                    version=message.aggregate_version,
                    offset=message.offset,
                    type=message.event_type,
                    schema_version=message.schema_version,
                    payload=message.payload,
                    metadata=message.metadata,
                )
            )
            self.next_version += 1
        if envelope.get("has_more"):
            if not messages or envelope.get("next_version") != self.next_version:
                raise ConnectionError("invalid stream page cursor")
            self.wire_version = self.next_version
            return None
        if self.through_version is not None and self.next_version <= self.through_version:
            raise ConnectionError(f"incomplete stream at version {self.next_version}")
        return StreamData(snapshot=self.snapshot, events=self.events)
