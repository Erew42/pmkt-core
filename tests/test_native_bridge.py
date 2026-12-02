from __future__ import annotations

import pytest

from pmkt import _native


SNAPSHOT = (
    b'{"event_type":"book","asset_id":"X","market":"M","timestamp":"100",'
    b'"bids":[["0.40000000000000000001","1"]],"asks":[["0.5","2"]]}'
)


def test_raw_frames_detached_snapshots_and_recovery_barrier() -> None:
    shard = _native.ShardFeed("polymarket", "s", ["X"], snapshot_ns=5, liveness_ns=20)
    shard.connected(1, 0)
    assert shard.begin_requests(1, 5) == ["X"]
    assert shard.ingest("s", 1, SNAPSHOT, 6)[0]["book"] is None
    shard.finish_requests(1, ["X"], 7)
    original = shard.observation("X", 8)
    assert original["book"]["bids"] == [("0.40000000000000000001", "1")]
    assert original["book"]["received_monotonic_ns"] == 6
    assert original["health"]["book_update_age_ns"] == 2

    tick = b'{"event_type":"tick_size_change","asset_id":"X","new_tick_size":"0.001"}'
    revised = shard.ingest("s", 1, tick, 9)[0]
    assert revised["book"]["tick_size"] == "0.001"
    assert revised["health"]["metadata_revision"] == 1
    assert original["book"]["metadata_revision"] == 0
    revised["book"]["bids"].clear()
    assert shard.observation("X", 10)["book"]["bids"] == original["book"]["bids"]
    invalid = shard.ingest("s", 1, tick.replace(b"0.001", b"2"), 10)[0]
    assert invalid["book"]["tick_size"] is None
    assert invalid["book"]["received_monotonic_ns"] == 6
    assert invalid["health"]["metadata_revision"] == 2
    assert invalid["health"]["usable"]
    with pytest.raises(TypeError):
        shard.ingest("s", 1, SNAPSHOT.decode(), 10)

    shard.disconnected(1, "transport_closed")
    assert shard.health("X", 11)["reason"] == "transport_closed"
    shard.connected(2, 12)
    with pytest.raises(ValueError, match="generation"):
        shard.ingest("s", 1, SNAPSHOT, 13)
    shard.heartbeat(2, 14)
    assert shard.observation("X", 35)["health"]["reason"] == "liveness_expired"
    shard.close()
    assert shard.health("X", 36)["connection_state"] == "closed"
