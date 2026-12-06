from types import SimpleNamespace

import pytest

from cursus import _stream_replay
from cursus.errors import ConnectionError


@pytest.mark.parametrize("last_version", [3, 6])
def test_stream_replay_pins_first_page_end_and_rejects_version_gaps(monkeypatch, last_version):
    def decode(batch):
        message = SimpleNamespace(
            aggregate_version=int(batch),
            offset=0,
            event_type="changed",
            schema_version=1,
            payload="{}",
            metadata="",
        )
        return [message], None, None

    monkeypatch.setattr(_stream_replay, "decode_batch", decode)
    replay = _stream_replay.StreamReplay("orders", "order-1", 0)
    first = {
        "status": "OK",
        "stream_version": 3,
        "replay_identity": "topic-instance:1:0",
        "snapshot": {"version": 1, "payload": "{}"},
        "count": 1,
        "has_more": True,
        "next_version": 3,
    }
    assert replay.add_page(first, b"2") is None
    assert "from_version=3 through_version=3 replay_identity=topic-instance:1:0" in replay.command()
    final = {
        "status": "OK",
        "stream_version": 3,
        "replay_identity": "topic-instance:1:0",
        "count": 1,
    }
    if last_version == 3:
        result = replay.add_page(final, b"3")
        assert [event.version for event in result.events] == [2, 3]
    else:
        with pytest.raises(ConnectionError, match="noncontiguous stream at version 3"):
            replay.add_page(final, b"6")
