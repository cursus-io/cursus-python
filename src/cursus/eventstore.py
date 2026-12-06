import json
import threading
import time
from uuid import uuid4

from typing_extensions import Self

from cursus._stream_replay import StreamReplay, decode_stream_envelope
from cursus.connection.sync_conn import SyncConnection
from cursus.errors import ConnectionError
from cursus.protocol.command import CommandBuilder
from cursus.protocol.decoder import decode_snapshot_response, decode_version_response
from cursus.protocol.encoder import encode_message
from cursus.transaction import TransactionalProducer
from cursus.types import AppendResult, Event, Snapshot, StreamData


class EventStore:
    def __init__(
        self,
        addr: str | list[str],
        topic: str,
        producer_id: str,
        *,
        compression_type: str = "none",
        tls_cert_path: str | None = None,
        tls_key_path: str | None = None,
        principal: str | None = None,
        auth_token: str | None = None,
        tls_ca_path: str | None = None,
    ) -> None:
        self._addrs = [addr] if isinstance(addr, str) else list(addr)
        if not self._addrs:
            raise ValueError("at least one broker address is required")
        self._addr = self._addrs[0]
        self._topic = topic
        self._producer_id = producer_id
        self._compression_type = compression_type
        self._tls_cert_path = tls_cert_path
        self._tls_ca_path = tls_ca_path
        self._tls_key_path = tls_key_path
        self._principal = principal
        self._auth_token = auth_token
        self._conn: SyncConnection | None = None
        self._request_lock = threading.Lock()
        self._batch_lock = threading.Lock()
        self._batch_producer = TransactionalProducer(
            f"stream-batch-{uuid4()}",
            self._addrs,
            principal=principal,
            auth_token=auth_token,
            tls_cert_path=tls_cert_path,
            tls_ca_path=tls_ca_path,
            tls_key_path=tls_key_path,
            compression_type=compression_type,
        )

    def _get_conn(self) -> SyncConnection:
        if self._conn is not None:
            return self._conn
        conn = SyncConnection(
            self._addr,
            tls_cert_path=self._tls_cert_path,
            tls_ca_path=self._tls_ca_path,
            tls_key_path=self._tls_key_path,
            compression_type=self._compression_type,
            principal=self._principal,
            auth_token=self._auth_token,
        )
        conn.connect()
        self._conn = conn
        return conn

    def _reset_conn(self) -> None:
        if self._conn is not None:
            self._conn.close()
            self._conn = None

    def _switch_addr(self, addr: str) -> None:
        if addr != self._addr:
            self._addr = addr
        self._reset_conn()

    @staticmethod
    def _leader_from_error(resp: str) -> str | None:
        for part in resp.split():
            if part.startswith("leader=") and len(part) > len("leader="):
                return part[len("leader=") :]
        marker = "NOT_LEADER LEADER_IS"
        if marker not in resp:
            return None
        parts = resp.split(marker, 1)[1].strip().split()
        return parts[0] if parts else None

    @staticmethod
    def _is_retryable_topic_error(resp: str) -> bool:
        text = resp.lower()
        return (
            "topic_not_found" in text or "no_raft_leader" in text or "leader_not_available" in text
        )

    def _send_command_once(self, cmd: str) -> str:
        conn = self._get_conn()
        try:
            conn.write_frame(encode_message("", cmd))
            resp = conn.read_frame()
            return resp.decode()
        except Exception:
            self._reset_conn()
            raise

    def _send_command(self, cmd: str, *, retries: int = 5, retry_topic_errors: bool = False) -> str:
        with self._request_lock:
            return self._send_command_locked(
                cmd,
                retries=retries,
                retry_topic_errors=retry_topic_errors,
            )

    def _send_command_locked(self, cmd: str, *, retries: int, retry_topic_errors: bool) -> str:
        last_resp = ""
        for attempt in range(retries + 1):
            resp = self._send_command_once(cmd)
            last_resp = resp
            leader = self._leader_from_error(resp)
            if leader is not None and attempt < retries:
                self._switch_addr(leader)
                continue
            if (
                retry_topic_errors
                and resp.startswith("ERROR:")
                and self._is_retryable_topic_error(resp)
                and attempt < retries
            ):
                self._reset_conn()
                time.sleep(min(0.05 * (attempt + 1), 0.5))
                continue
            return resp
        return last_resp

    def create_topic(self, partitions: int) -> None:
        cmd = CommandBuilder.create(self._topic, partitions, event_sourcing=True)
        resp = self._send_command(cmd, retries=5, retry_topic_errors=True)
        if resp.startswith("ERROR:"):
            raise ConnectionError(f"broker: {resp}")
        if not resp.startswith("OK"):
            raise ConnectionError(f"unexpected create response: {resp}")

    def append(self, key: str, expected_version: int, event: Event) -> AppendResult:
        cmd = CommandBuilder.append_stream(
            topic=self._topic,
            key=key,
            version=expected_version,
            event_type=event.type,
            schema_version=event.schema_version,
            producer_id=self._producer_id,
            payload=event.payload,
            metadata=event.metadata,
        )
        resp = self._send_command(cmd, retries=6, retry_topic_errors=True)
        if resp.startswith("ERROR:"):
            raise ConnectionError(f"broker: {resp}")
        if not resp.startswith("OK"):
            raise ConnectionError(f"unexpected append response: {resp}")
        try:
            return self._parse_append_response(resp)
        except ValueError as exc:
            raise ConnectionError(f"broker: {resp}") from exc

    def append_envelope(self, key: str, expected_version: int, envelope: object) -> AppendResult:
        from cursus.event_framework import EventEnvelope

        if not isinstance(envelope, EventEnvelope):
            raise TypeError("envelope must be an EventEnvelope")
        if envelope.aggregate_id and envelope.aggregate_id != key:
            raise ValueError("event aggregate id does not match stream key")
        if envelope.aggregate_version not in (0, expected_version + 1):
            raise ValueError("event aggregate version does not match expected version")
        envelope.aggregate_id = envelope.aggregate_id or key
        envelope.aggregate_version = envelope.aggregate_version or expected_version + 1
        return self.append_expected(key, expected_version, envelope.to_event())

    def append_expected(self, key: str, current_version: int, event: Event) -> AppendResult:
        """Append with the aggregate version before the event."""
        if current_version < 0:
            raise ValueError("current_version must be nonnegative")
        return self.append(key, current_version + 1, event)

    def append_batch(self, key: str, current_version: int, events: list[Event]) -> None:
        """Append consecutive versions to one aggregate with a single commit."""
        if current_version < 0 or current_version + len(events) > (1 << 64) - 1:
            raise ValueError("stream version out of range")
        if not events:
            return
        with self._batch_lock, self._batch_producer as producer:
            for version, event in enumerate(events, current_version + 1):
                producer.append_stream(
                    self._topic,
                    key,
                    version,
                    event.payload,
                    event_type=event.type,
                    schema_version=event.schema_version,
                    metadata=event.metadata,
                )

    def read_envelopes(self, key: str) -> list[object]:
        from cursus.event_framework import EventEnvelope

        return [EventEnvelope.from_stream_event(event) for event in self.read_stream(key).events]

    def _parse_append_response(self, resp: str) -> AppendResult:
        if not resp.startswith("OK"):
            raise ValueError(f"unexpected append response: {resp}")
        fields: dict[str, str] = {}
        for part in resp.split()[1:]:
            key, sep, value = part.partition("=")
            if sep:
                fields[key] = value
        missing = {"version", "offset", "partition"} - fields.keys()
        if missing:
            raise ValueError(f"missing append fields in response: {resp}")
        return AppendResult(
            version=int(fields["version"]),
            offset=int(fields["offset"]),
            partition=int(fields["partition"]),
        )

    def read_stream(self, key: str, from_version: int = 0) -> StreamData:
        with self._request_lock:
            return self._read_stream_locked(key, from_version)

    def _read_stream_locked(self, key: str, from_version: int) -> StreamData:
        last_error = ""
        for attempt in range(7):
            try:
                try:
                    return self._read_stream_once(key, from_version, paged=True)
                except ConnectionError as exc:
                    if "event_exceeds_page_budget" not in str(exc):
                        raise
                    return self._read_stream_once(key, from_version, paged=False)
            except ConnectionError as exc:
                message = str(exc)
                last_error = message
                leader = self._leader_from_error(message)
                if leader is not None and attempt < 6:
                    self._switch_addr(leader)
                    continue
                if self._is_retryable_topic_error(message) and attempt < 6:
                    self._reset_conn()
                    time.sleep(min(0.05 * (attempt + 1), 0.5))
                    continue
                raise
        raise ConnectionError(last_error or "read stream failed")

    def _read_stream_once(self, key: str, from_version: int, *, paged: bool) -> StreamData:
        replay = StreamReplay(self._topic, key, from_version, paged=paged)
        conn = self._get_conn()
        try:
            for _ in range(1_000_000):
                conn.write_frame(encode_message("", replay.command()))
                envelope = decode_stream_envelope(conn.read_frame())
                result = replay.add_page(envelope, conn.read_frame())
                if result is not None:
                    return result
            raise ConnectionError("stream page limit exceeded")
        except Exception:
            self._reset_conn()
            raise

    def save_snapshot(self, key: str, version: int, payload: str) -> None:
        cmd = CommandBuilder.save_snapshot(self._topic, key, version, payload)
        resp = self._send_command(cmd, retries=6, retry_topic_errors=True)
        if resp.startswith("ERROR:"):
            raise ConnectionError(f"broker: {resp}")
        if not resp.startswith("OK"):
            raise ConnectionError(f"unexpected save snapshot response: {resp}")

    def read_snapshot(self, key: str) -> Snapshot | None:
        cmd = CommandBuilder.read_snapshot(self._topic, key)
        resp = self._send_command(cmd, retries=6, retry_topic_errors=True)
        try:
            snapshot_data = decode_snapshot_response(resp)
        except ValueError as exc:
            raise ConnectionError(f"broker: {resp}") from exc
        if snapshot_data is None:
            return None
        obj = json.loads(snapshot_data)
        return Snapshot(version=obj["version"], payload=obj["payload"])

    def stream_version(self, key: str) -> int:
        cmd = CommandBuilder.stream_version(self._topic, key)
        resp = self._send_command(cmd, retries=6, retry_topic_errors=True)
        try:
            return decode_version_response(resp)
        except ValueError as exc:
            raise ConnectionError(f"broker: {resp}") from exc

    def close(self) -> None:
        with self._request_lock:
            self._reset_conn()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *args: object) -> None:
        self.close()
