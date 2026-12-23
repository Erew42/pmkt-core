import asyncio
import json
import os
import signal
import sys
import time
from collections import Counter
from datetime import datetime, time as clock_time, timedelta, timezone
from types import SimpleNamespace

import pytest
import pytest_asyncio
from websockets.asyncio.server import serve

from pmkt.streaming import RawCaptureReplay, ReplayGap, market_recorder
from pmkt.streaming.market_recorder import MarketRecording, RecorderEnded, record_markets
from pmkt.streaming.market_selection import ListedMarket
from test_managed_feed import snapshot

pytestmark = pytest.mark.asyncio
linux_only = pytest.mark.skipif(os.name != "posix", reason="the recorder is Linux only")

# Stands in for the Rust program: keeps the commands and prints what the test adds to a file.
STAND_IN = """
import json, sys, threading, time
from pathlib import Path
start = json.loads(sys.stdin.readline())
session = Path(start["session"])
session.mkdir(parents=True)
events, commands = session / "events", session / "commands"
events.touch()
commands.write_text(json.dumps(start) + "\\n")
def say(**event):
    print(json.dumps(event), flush=True)
def follow():
    with events.open() as lines:
        while True:
            line = lines.readline()
            print(line, end="", flush=True) if line.endswith("\\n") else time.sleep(0.005)
threading.Thread(target=follow, daemon=True).start()
for line in sys.stdin:
    with commands.open("a") as file:
        file.write(line)
    if json.loads(line)["command"] == "stop" and "--hang" not in sys.argv:
        say(event="final", partial="--partial" in sys.argv, reason=json.loads(line)["reason"])
        break
"""


def market(name, tag="politics", *, opens_at=None):
    names = (frozenset([tag]), frozenset([f"event-{name}"]), frozenset([name]))
    return ListedMarket(name, (f"{name}-yes", f"{name}-no"), names, opens_at)


class Listing:
    """A venue whose listing the test changes."""

    levels = ("tag", "event", "market")

    def __init__(self, *markets):
        self.markets = list(markets)
        self.full_listings = 0
        self.lookups = []
        self.problem = None
        self.answers = asyncio.Event()
        self.answers.set()

    async def listed(self):
        self.full_listings += 1
        await self.answers.wait()
        if self.problem:
            raise self.problem
        for item in list(self.markets):
            yield item

    async def of_events(self, event_ids):
        self.lookups.append(event_ids)
        if self.problem:
            raise self.problem
        for item in list(self.markets):
            if item.names[1] & set(event_ids):
                yield item

    async def exists(self, level, name):
        return name == "finished"

    def announced(self, message):
        return [tuple(pair) for pair in json.loads(message)["new"]]


@pytest.fixture(autouse=True)
def quick(monkeypatch):
    monkeypatch.setattr(market_recorder, "STEP_S", 0.05)


@pytest.fixture
def options(tmp_path):
    program = tmp_path / "stand_in.py"
    program.write_text(STAND_IN)
    return {
        "venue": "polymarket",
        "url": "ws://127.0.0.1:1/ws/market",
        "out": tmp_path / "out",
        "settings": {},
        "command": [sys.executable, str(program)],
    }


@pytest_asyncio.fixture
async def start(options):
    started = []

    async def begin(source, **changes):
        recording = MarketRecording(source, **{**options, **changes})
        started.append(recording)
        await recording.start()
        return recording

    yield begin
    await asyncio.gather(*(recording.stop() for recording in started))


def commands(recording, kind="markets"):
    path = recording.session / "commands"
    lines = [json.loads(line) for line in path.read_text().splitlines()] if path.exists() else []
    return [line for line in lines[1:] if line["command"] == kind]


def recorded(recording):
    return [name for command in commands(recording) for name in command["markets"]]


def status_file(recording):
    return recording.session.with_name(recording.session.name + ".status.json")


def status(recording):
    return json.loads(status_file(recording).read_text())


async def say(recording, **event):
    await until(lambda: (recording.session / "events").exists())
    with (recording.session / "events").open("a") as file:
        file.write(json.dumps(event) + "\n")


async def announce(recording, *names):
    new = [[f"event-{name}", name] for name in names]
    await say(recording, event="announcement", connection=0, message=json.dumps({"new": new}))


async def live(recording, generation=1):
    connection = {"connection": 0, "state": "live", "generation": generation}
    await say(recording, event="status", received=5, connections=[connection])
    await until(status_file(recording).exists)


async def until(condition):
    end = time.monotonic() + 20
    while not condition():
        assert time.monotonic() < end, "this never happened"
        await asyncio.sleep(0.01)


async def steps(count=4):
    await asyncio.sleep(market_recorder.STEP_S * count)


async def test_markets_are_spread_over_connections(start, monkeypatch):
    monkeypatch.setattr(market_recorder, "PER_CONNECTION", 4)
    monkeypatch.setattr(market_recorder, "AT_START", 4)
    recording = await start(Listing(*(market(name) for name in "abcde")), settings={"exclude": {"market": ["e"]}})
    await until(lambda: len(commands(recording)) == 2)

    # Both outcomes of a market share a connection, and only the first one announces.
    assert commands(recording) == [
        {"command": "markets", "connection": 0, "announcements": True,
         "markets": ["a-yes", "a-no", "c-yes", "c-no"]},
        {"command": "markets", "connection": 1, "announcements": False,
         "markets": ["b-yes", "b-no", "d-yes", "d-no"]},
    ]
    first = json.loads((recording.session / "commands").read_text().splitlines()[0])
    assert first["settings"] == {"exclude": {"market": ["e"]}}
    assert first["session"] == str(recording.session)


async def test_new_markets_join_once_and_only_if_selected(start, monkeypatch):
    monkeypatch.setattr(market_recorder, "PER_CONNECTION", 4)
    monkeypatch.setattr(market_recorder, "AT_START", 4)
    source = Listing(market("a"))
    recording = await start(source, settings={"include": {"tag": ["politics"]}})
    source.markets += [market("b"), market("c"), market("goal", "sports")]
    await announce(recording, "b", "goal")
    await until(lambda: "b-no" in recorded(recording))
    await announce(recording, "b", "c")
    await until(lambda: "c-no" in recorded(recording))
    await steps()

    # The third market no longer fits on the first connection.
    assert [(c["connection"], c["markets"][0], c["announcements"]) for c in commands(recording)] == [
        (0, "a-yes", True), (0, "b-yes", True), (1, "c-yes", False),
    ]
    assert source.lookups == [["event-b", "event-goal"], ["event-c"]]


async def test_new_markets_are_spread_because_they_are_the_busiest(start, monkeypatch):
    monkeypatch.setattr(market_recorder, "PER_CONNECTION", 4)
    monkeypatch.setattr(market_recorder, "AT_START", 2)
    source = Listing(*(market(name) for name in "abcdefgh"))
    recording = await start(source)
    await until(lambda: len(commands(recording)) == 8)

    async def join(names):
        source.markets += [market(name) for name in names]
        await announce(recording, *names)
        await until(lambda: f"{names[-1]}-no" in recorded(recording))
        return [c["connection"] for c in commands(recording) if c["markets"][0][0] in names]

    assert await join("ijklmnop") == [0, 1, 2, 3, 4, 5, 6, 7]
    # Every connection is full now. Several new ones open, so that they share what follows.
    assert await join("q") == [8]
    assert await join("r") == [9]


async def test_a_new_market_can_reach_the_listing_late_or_never(start, monkeypatch):
    monkeypatch.setattr(market_recorder, "LOOKUPS", 5)
    source = Listing(market("a"))
    recording = await start(source)
    await announce(recording, "late", "never")
    await until(lambda: len(source.lookups) >= 2)
    source.markets.append(market("late"))
    await until(lambda: "late-no" in recorded(recording))
    await steps(8)
    await live(recording)
    await until(lambda: status(recording)["announced_not_found"] == 1)
    assert len(source.lookups) == 5
    assert status(recording)["announced_waiting"] == 0


async def test_planned_markets_join_shortly_before_they_open(start, monkeypatch):
    monkeypatch.setattr(market_recorder, "LEAD_S", 10)
    now = time.time()
    source = Listing(market("soon", opens_at=now + 9), market("later", opens_at=now + 10.5),
                     market("tomorrow", opens_at=now + 86400))
    recording = await start(source)
    await until(lambda: recorded(recording) == ["soon-yes", "soon-no"])
    await until(lambda: "later-no" in recorded(recording))
    assert 0.5 <= time.time() - now < 5
    await live(recording)
    await until(lambda: status(recording)["planned_markets"] == 1)
    assert status(recording)["markets"] == 2


async def test_planned_markets_do_not_wait_for_the_full_listing(start, monkeypatch):
    monkeypatch.setattr(market_recorder, "STEP_S", 0.5)
    monkeypatch.setattr(market_recorder, "LEAD_S", 10)
    source = Listing(market("a"), market("soon", opens_at=time.time() + 10.2))
    recording = await start(source)
    source.answers.clear()
    await live(recording)
    await until(lambda: "soon-no" in recorded(recording))
    await until(lambda: source.full_listings == 2)
    source.answers.set()


async def test_a_recording_can_start_with_planned_markets_only(start):
    recording = await start(Listing(market("a", opens_at=time.time() + 86400)))
    await until(lambda: commands(recording))
    # The connection is needed to hear about new markets.
    assert commands(recording) == [
        {"command": "markets", "connection": 0, "markets": [], "announcements": True}
    ]


async def test_each_new_socket_of_the_announcing_connection_renews_the_listing(start):
    source = Listing(market("a"))
    recording = await start(source)
    for generation, name in ((1, "b"), (3, "c")):
        source.markets.append(market(name))
        await steps()
        assert f"{name}-yes" not in recorded(recording)
        await live(recording, generation)
        await until(lambda: f"{name}-yes" in recorded(recording))
    await steps()
    assert source.full_listings == 3


async def test_the_listing_is_read_again_without_an_announcement(start, monkeypatch):
    monkeypatch.setattr(market_recorder, "LIST_AGAIN_S", 0.5)
    source = Listing(market("a"))
    recording = await start(source)
    source.markets.append(market("b"))
    await steps()
    assert "b-yes" not in recorded(recording)
    await until(lambda: "b-yes" in recorded(recording))
    assert source.full_listings == 2


async def test_the_recording_goes_on_while_the_listing_fails(start):
    source = Listing(market("a"))
    recording = await start(source)
    source.markets.append(market("b"))
    source.problem = OSError("no route")
    await live(recording)
    await until(lambda: source.full_listings >= 3)
    await live(recording)
    await until(lambda: "no route" in (status(recording)["problem"] or ""))
    source.problem = None
    await until(lambda: "b-no" in recorded(recording))
    await live(recording)
    await until(lambda: status(recording)["problem"] is None)
    assert not recording.ended.done()


async def test_an_unreadable_announcement_does_not_end_the_recording(start):
    source = Listing(market("a"))
    recording = await start(source)
    await say(recording, event="announcement", connection=0, message="{}")
    source.markets.append(market("b"))
    await announce(recording, "b")
    await until(lambda: "b-no" in recorded(recording))


async def test_every_login_event_gets_a_fresh_login(start):
    class Provider:
        calls = 0

        def headers_for_get(self, path):
            self.calls += 1
            if self.calls == 2:
                raise ValueError("the secret key")
            return {"X-Path": path, "X-Call": str(self.calls)}

    recording = await start(Listing(market("a")), auth=Provider())
    await say(recording, event="login", connection=0)
    await say(recording, event="login", connection=1)
    await live(recording)
    await until(lambda: status(recording)["problem"] == "login failed: ValueError")
    await say(recording, event="login", connection=1)
    await until(lambda: len(commands(recording, "login")) == 2)
    assert commands(recording, "login") == [
        {"command": "login", "connection": 0, "headers": {"X-Path": "/ws/market", "X-Call": "1"}},
        {"command": "login", "connection": 1, "headers": {"X-Path": "/ws/market", "X-Call": "3"}},
    ]


@pytest.mark.parametrize(
    "settings,problem",
    [
        ({"include": {"tag": ["politcs"], "event": ["finished"]}}, "does not know tag 'politcs'$"),
        ({"include": {"event": ["finished"]}}, "no open or planned market"),
    ],
)
async def test_a_wrong_selection_starts_no_recorder(start, options, settings, problem):
    with pytest.raises(ValueError, match=problem):
        await start(Listing(market("a")), settings=settings)
    assert not options["out"].exists()


async def test_the_status_file_shows_the_recorder_and_its_final_report(start):
    recording = await start(Listing(market("a")))
    await say(recording, event="missing_books", connection=0, markets=["a-no"])
    await live(recording)
    await until(lambda: status(recording)["recorder"].get("received") == 5)
    assert status(recording)["missing_books"] == {"0": ["a-no"]}
    assert not recording.complete
    await recording.stop()
    assert recording.complete
    assert status(recording)["final"] == {"partial": False, "reason": "end_time"}


async def test_closed_markets_are_not_reported_as_missing_books(start):
    source = Listing(market("a"), market("closed"))
    recording = await start(source)
    del source.markets[1]
    source.markets.append(market("new"))
    await live(recording)
    await until(lambda: "new-no" in recorded(recording))
    await say(recording, event="missing_books", connection=0, markets=["a-no", "closed-no", "new-no"])
    await live(recording)
    await until(lambda: status(recording)["missing_books"] == {"0": ["a-no", "new-no"]})


async def test_a_hanging_recorder_is_killed(start, options, monkeypatch):
    monkeypatch.setattr(market_recorder, "STOP_S", 0.3)
    recording = await start(Listing(market("a")), command=[*options["command"], "--hang"])
    await until(lambda: commands(recording))
    await asyncio.wait_for(recording.stop(), 10)
    assert recording.ended.done() and not recording.complete


@pytest.mark.parametrize(
    "now,switch",
    [
        ("2026-12-22T09:00", "2026-12-22T10:30"),
        ("2026-12-22T10:11", "2026-12-23T10:30"),
        ("2026-12-22T10:30", "2026-12-23T10:30"),
        ("2026-12-31T23:00", "2027-01-01T10:30"),
    ],
)
async def test_the_next_switch_leaves_time_for_the_overlap(now, switch):
    at = market_recorder._next_switch(datetime.fromisoformat(now + "+00:00"), clock_time(10, 30))
    assert at == datetime.fromisoformat(switch + "+00:00")


@pytest.fixture
def switches(monkeypatch):
    """The only switch comes after 2.4 s, with 1.2 s of overlap.

    Recordings are named by the second, so they start more than one second apart.
    """
    times = [datetime.now(timezone.utc) + timedelta(seconds=2.4)]
    monkeypatch.setattr(market_recorder, "OVERLAP", timedelta(seconds=1.2))
    monkeypatch.setattr(market_recorder, "CHECK", timedelta(seconds=0.05))
    monkeypatch.setattr(
        market_recorder, "_next_switch",
        lambda now, at: times.pop(0) if times else now + timedelta(days=1),
    )


def stopped(options):
    """For each recording, oldest first, whether it was told to stop."""
    return ['"stop"' in path.read_text().splitlines()[-1] for path in commands_files(options)]


def commands_files(options):
    return sorted((options["out"] / "polymarket").glob("*/commands"))


async def second_recording(options):
    await until(lambda: len(commands_files(options)) == 2)
    return SimpleNamespace(session=commands_files(options)[1].parent)


@linux_only
async def test_a_new_recording_overlaps_the_old_one(options, switches):
    source = Listing(market("a"))
    recording = asyncio.create_task(
        record_markets(source, end=datetime.now(timezone.utc) + timedelta(seconds=4), **options)
    )
    await live(await second_recording(options))
    assert stopped(options) == [False, False]
    await until(lambda: stopped(options) == [True, False])
    assert await recording is True
    assert stopped(options) == [True, True]


@linux_only
async def test_the_old_recording_goes_on_until_the_next_one_is_connected(options, switches):
    recording = asyncio.create_task(record_markets(Listing(market("a")), **options))
    new = await second_recording(options)
    waiting = {"connection": 0, "state": "waiting", "generation": 3}
    await say(new, event="status", connections=[waiting])
    await asyncio.sleep(2 * market_recorder.OVERLAP.total_seconds())
    assert stopped(options) == [False, False]
    await live(new, generation=4)
    await until(lambda: stopped(options) == [True, False])
    os.kill(os.getpid(), signal.SIGTERM)
    assert await recording is True


@linux_only
async def test_the_old_recording_goes_on_until_the_next_one_can_start(options, switches):
    source = Listing(market("a"))
    recording = asyncio.create_task(record_markets(source, **options))
    await until(lambda: source.full_listings == 1)
    source.problem = OSError("no route")
    await until(lambda: source.full_listings == 3)
    assert stopped(options) == [False]
    source.problem = None
    # It starts after the planned switch and still overlaps in full.
    await live(await second_recording(options))
    await asyncio.sleep(0.7 * market_recorder.OVERLAP.total_seconds())
    assert stopped(options) == [False, False]
    await until(lambda: stopped(options) == [True, False])
    os.kill(os.getpid(), signal.SIGTERM)
    assert await recording is True


@linux_only
@pytest.mark.parametrize("partial", [False, True])
async def test_a_stop_signal_ends_the_recording(options, partial):
    command = options["command"] + ["--partial"] * partial
    recording = asyncio.create_task(
        record_markets(Listing(market("a")), **{**options, "command": command})
    )
    await until(lambda: list(options["out"].glob("*/*/commands")))
    os.kill(os.getpid(), signal.SIGTERM)
    assert await recording is not partial


@linux_only
async def test_a_recorder_that_ends_by_itself_is_an_error(options):
    program = "import json, sys; sys.stdin.readline(); print(json.dumps({'event': 'final', 'partial': False, 'reason': 'low_disk_space'}))"
    with pytest.raises(RecorderEnded, match="low_disk_space"):
        await record_markets(Listing(market("a")), **{**options, "command": [sys.executable, "-c", program]})


class Provider:
    def headers_for_get(self, path):
        return {"X-Login": f"signed:{path}"}


def kalshi_server(logins):
    """Answers like Kalshi, and announces market b once a is subscribed."""

    async def serve_one(socket):
        logins.append(socket.request.headers.get("X-Login"))
        last, sids = Counter(), {}

        async def send(sid, **message):
            last[sid] += 1
            await socket.send(json.dumps({**message, "sid": sid, "seq": last[sid]}))

        async for text in socket:
            command = json.loads(text)
            params = command["params"]
            if command["cmd"] == "subscribe":
                channel = params["channels"][0]
                sids[channel] = sid = len(sids) + 1
                await socket.send(json.dumps(
                    {"type": "subscribed", "id": command["id"], "msg": {"channel": channel, "sid": sid}}
                ))
            else:
                [sid] = params["sids"]
                await send(sid, type="ok", id=command["id"], msg={"market_tickers": []})
            if sid == sids.get("orderbook_delta"):
                for ticker in params["market_tickers"]:
                    await send(sid, type="orderbook_snapshot", msg=snapshot("kalshi", ticker)["msg"])
                await send(sids["market_lifecycle_v2"], type="market_lifecycle_v2",
                           msg={"event_type": "created"}, new=[["event-b", "b"]])

    return serve_one


def polymarket_server(logins):
    async def serve_one(socket):
        logins.append(socket.request.headers.get("X-Login"))
        async for text in socket:
            if text == "PING":
                await socket.send("PONG")
                continue
            for token in json.loads(text)["assets_ids"]:
                await socket.send(json.dumps(snapshot("polymarket", token)))
            await socket.send(json.dumps({"event_type": "new_market", "new": [["event-b", "b"]]}))

    return serve_one


@linux_only
@pytest.mark.skipif(
    "PMKT_CAPTURE_RECORD" not in os.environ, reason="needs the built pmkt-capture-record"
)
@pytest.mark.parametrize("venue", ["kalshi", "polymarket"])
async def test_with_the_real_recorder(start, venue):
    source, logins = Listing(market("a")), []
    # The listing shows b only after the start, so it has to join the running connection.
    server = {"kalshi": kalshi_server, "polymarket": polymarket_server}[venue](logins)
    async with serve(server, "127.0.0.1", 0) as listening:
        port = listening.sockets[0].getsockname()[1]
        recording = await start(
            source, venue=venue, url=f"ws://127.0.0.1:{port}",
            command=[os.environ["PMKT_CAPTURE_RECORD"]],
            tuning={"status_ms": 100, "book_wait_ms": 300},
            auth=Provider() if venue == "kalshi" else None,
        )
        source.markets.append(market("b"))
        await until(status_file(recording).exists)
        await until(lambda: [c["markets"] for c in status(recording)["recorder"]["connections"]] == [4]
                    and status(recording)["missing_books"] == {"0": []})
        await recording.stop()

    assert recording.complete
    assert logins == (["signed:"] if venue == "kalshi" else [None])
    replay = RawCaptureReplay(recording.session)
    assert not [item for item in replay if isinstance(item, ReplayGap)]
    assert all(replay.book("0", name) for name in ("a-yes", "a-no", "b-yes", "b-no"))
    provenance = json.loads((recording.session / "PROVENANCE.json").read_text())
    assert provenance["recording_id"] == recording.final["recording_id"]
