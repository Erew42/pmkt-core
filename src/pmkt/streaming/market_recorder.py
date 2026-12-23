"""Runs ``pmkt-capture-record`` for a selection of one venue's markets.

The Rust program receives and stores the messages. This side chooses the markets,
adds new ones while the recording runs, signs Kalshi logins, starts a new recording
every day and writes one status file per recording.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Mapping, Sequence
import contextlib
from datetime import datetime, time as clock_time, timedelta, timezone
import heapq
import json
import logging
import math
from pathlib import Path
import signal
import time
from typing import Any
from urllib.parse import urlparse
import uuid

from pmkt.exchanges.read_auth import ReadAuthHeaderProvider, headers_for_read
from pmkt.streaming.market_selection import (
    LOOKUP_SIZE,
    ListedMarket,
    MarketSource,
    Selection,
)

logger = logging.getLogger(__name__)

# Instruments per connection: at most, and at the start, which leaves room for new markets.
PER_CONNECTION = 5_000
AT_START = 4_000
# How often new markets are looked up and added.
STEP_S = 60.0
# Planned markets are added this long before they open, so their first orders are recorded.
LEAD_S = 2 * STEP_S
# A new market can take a while to appear in the listing.
LOOKUPS = 10
# Kalshi announces its 15-minute markets a month ahead and lists a day of them only
# some hours before that day begins, so no announcement leads to them.
LIST_AGAIN_S = 3 * 3600.0
# A new recording overlaps the old one by at least this much.
OVERLAP = timedelta(minutes=10)
# How often to check whether the new recording is connected when that takes longer.
CHECK = timedelta(seconds=5)
# After Kalshi's weekly maintenance (Thursday 3:00 to 5:00 in New York), before most sports.
SWITCH_UTC = clock_time(10, 30)
# The recorder itself gives up on a hanging disk after 30 s.
STOP_S = 60.0
# The longest line the recorder prints is a list of missing books.
LINE_LIMIT = 32 << 20


class RecorderEnded(RuntimeError):
    """The recorder stopped without being asked to."""


class MarketRecording:
    """One recorder process and the markets it covers."""

    def __init__(
        self,
        source: MarketSource,
        *,
        venue: str,
        url: str,
        out: Path,
        settings: Mapping[str, Any],
        command: Sequence[str],
        auth: ReadAuthHeaderProvider | None = None,
        tuning: Mapping[str, int] | None = None,
    ) -> None:
        self._source = source
        self._selection = Selection(source.levels, settings)
        self._command = command
        self._auth = auth
        self._url = url
        name = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        self.session = out.resolve() / venue / name
        self._status_path = self.session.with_name(f"{name}.status.json")
        self._start = {
            "venue": venue,
            "url": url,
            "session": str(self.session),
            "recording_id": str(uuid.uuid4()),
            "settings": dict(settings),
            # The recorder's own defaults apply to everything left out.
            "tuning": dict(tuning or {}),
        }
        self._known: set[str] = set()
        # Instruments of the last full listing and of markets found since. A closed
        # market stays subscribed, and Polymarket sends no book for it after a reconnect.
        self._listed: set[str] = set()
        self._ready: list[ListedMarket] = []
        self._planned: dict[str, ListedMarket] = {}
        # Announced markets the listing has not shown yet: event and lookups so far.
        self._announced: dict[str, tuple[str, int]] = {}
        self._not_found = 0
        # Instruments per connection.
        self._sizes: list[int] = []
        # Which socket of the announcing connection is live, and which one the last
        # full listing belongs to. Announcements before it was live can be missing.
        self._socket = self._listed_socket = 0
        self._listed_at = time.monotonic()
        self._recorder: dict[str, Any] = {}
        self._missing_books: dict[int, list[str]] = {}
        self._problem: str | None = None
        self.final: dict[str, Any] | None = None
        self._process: asyncio.subprocess.Process | None = None
        self._tasks: list[asyncio.Task[None]] = []

    async def start(self) -> None:
        self._listed = await self._select(self._source.listed())
        unknown = [
            f"{level} {name!r}"
            for level, name in sorted(self._selection.unseen)
            if not await self._source.exists(level, name)
        ]
        if unknown:
            raise ValueError(f"the venue does not know {', '.join(unknown)}")
        if not self._known:
            raise ValueError("no open or planned market matches the selection")
        logger.info(
            "%s: %d open and %d planned markets",
            self.session,
            len(self._ready),
            len(self._planned),
        )
        try:
            self._process = await asyncio.create_subprocess_exec(
                *self._command,
                stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.PIPE,
                limit=LINE_LIMIT,
            )
            self._tasks = [asyncio.create_task(self._read())]
            await self._tell(self._start)
            await self._open_ready()
        except BaseException:
            await self.stop()
            raise
        self._tasks.append(asyncio.create_task(self._follow()))

    @property
    def ended(self) -> asyncio.Task[None]:
        """Done when the recorder process has ended."""
        return self._tasks[0]

    @property
    def live(self) -> bool:
        """Every connection has loaded its books, as of the last status."""
        states = [c["state"] for c in self._recorder.get("connections", [])]
        return states == ["live"] * len(self._sizes)

    @property
    def complete(self) -> bool:
        return self.final is not None and not self.final["partial"]

    async def stop(self) -> None:
        """Save everything and end, even if the recorder hangs."""
        if self._process is None:
            return
        await self._tell({"command": "stop", "reason": "end_time"})
        done, _ = await asyncio.wait([self.ended], timeout=STOP_S)
        if not done:
            self._process.kill()
            await self.ended
        for task in self._tasks[1:]:
            task.cancel()

    async def _tell(self, line: Mapping[str, Any]) -> None:
        assert self._process is not None and self._process.stdin is not None
        # A closed pipe means the recorder has ended, which _read reports.
        with contextlib.suppress(ConnectionError):
            self._process.stdin.write(json.dumps(line).encode() + b"\n")
            await self._process.stdin.drain()

    async def _select(self, listed: AsyncIterator[ListedMarket]) -> set[str]:
        """Take the new markets the selection wants. Returns all listed instruments."""
        instruments: set[str] = set()
        async for market in listed:
            instruments.update(market.instruments)
            self._announced.pop(market.market_id, None)
            if market.market_id in self._known or not self._selection.wants(market):
                continue
            self._known.add(market.market_id)
            if market.opens_at is None:
                self._ready.append(market)
            else:
                self._planned[market.market_id] = market
        return instruments

    async def _open_ready(self) -> None:
        soon = time.time() + LEAD_S
        due = [m for m in self._planned.values() if (m.opens_at or 0) <= soon]
        for market in due:
            del self._planned[market.market_id]
        markets, self._ready = self._ready + due, []
        size = sum(len(market.instruments) for market in markets)
        # Kalshi's first connection also announces markets, so it opens without any.
        batches: dict[int, list[ListedMarket]] = {} if self._sizes else {0: []}
        if sum(self._sizes) + size > PER_CONNECTION * len(self._sizes) or not self._sizes:
            opened = max(math.ceil(size / AT_START), len(self._sizes) // 4, 1)
            self._sizes += [0] * opened
        # New markets are the busiest, for example games about to start. On one connection
        # they overflowed Kalshi's buffer for it, so each goes to the emptiest connection.
        emptiest = [(size, index) for index, size in enumerate(self._sizes)]
        heapq.heapify(emptiest)
        for market in markets:
            size, index = emptiest[0]
            batches.setdefault(index, []).append(market)
            heapq.heapreplace(emptiest, (size + len(market.instruments), index))
        for index, batch in sorted(batches.items()):
            await self._add(index, batch)

    async def _add(self, connection: int, markets: list[ListedMarket]) -> None:
        instruments = [name for market in markets for name in market.instruments]
        self._sizes[connection] += len(instruments)
        await self._tell(
            {
                "command": "markets",
                "connection": connection,
                "markets": instruments,
                "announcements": connection == 0,
            }
        )

    async def _follow(self) -> None:
        while True:
            await asyncio.sleep(STEP_S)
            # The full listing can take longer than the time left before a market opens.
            await self._open_ready()
            try:
                await self._find_new()
                self._problem = None
            except Exception as error:
                # Whatever the listing does, the recording goes on and the next step retries.
                self._note(f"cannot look up new markets: {type(error).__name__}: {error}")
            await self._open_ready()

    async def _find_new(self) -> None:
        socket, now = self._socket, time.monotonic()
        if socket != self._listed_socket or now - self._listed_at >= LIST_AGAIN_S:
            self._listed = await self._select(self._source.listed())
            self._listed_socket, self._listed_at = socket, now
        waiting = dict(self._announced)
        events = sorted({event for event, _ in waiting.values()})
        for first in range(0, len(events), LOOKUP_SIZE):
            self._listed |= await self._select(
                self._source.of_events(events[first : first + LOOKUP_SIZE])
            )
        for market_id, (event, lookups) in waiting.items():
            if market_id not in self._announced:
                continue
            if lookups + 1 < LOOKUPS:
                self._announced[market_id] = (event, lookups + 1)
            else:
                del self._announced[market_id]
                self._not_found += 1

    async def _read(self) -> None:
        assert self._process is not None and self._process.stdout is not None
        async for line in self._process.stdout:
            event = json.loads(line)
            kind = event.pop("event")
            if kind == "login":
                await self._login(event["connection"])
            elif kind == "announcement":
                self._announcement(event["message"])
            elif kind == "missing_books":
                self._missing_books[event["connection"]] = event["markets"]
            elif kind == "status":
                self._recorder = event
                for connection in event["connections"][:1]:
                    if connection["state"] == "live":
                        self._socket = connection["generation"]
                self._write_status()
            elif kind == "final":
                self.final = event
        await self._process.wait()
        self._write_status()

    def _announcement(self, message: str) -> None:
        try:
            markets = self._source.announced(message)
        except (KeyError, TypeError, ValueError) as error:
            # The recording has the message, so an unknown form must not end it.
            self._note(f"unreadable announcement: {type(error).__name__}: {error}")
            return
        for event_id, market_id in markets:
            if market_id not in self._known:
                self._announced.setdefault(market_id, (event_id, 0))

    async def _login(self, connection: int) -> None:
        path = urlparse(self._url).path
        try:
            if self._auth is None:
                raise RuntimeError("no login provider")
            headers = headers_for_read(self._auth, "GET", path)
        except Exception as error:
            # The message could contain credentials. The recorder asks again.
            self._note(f"login failed: {type(error).__name__}")
            return
        await self._tell(
            {"command": "login", "connection": connection, "headers": headers}
        )

    def _note(self, problem: str) -> None:
        self._problem = problem
        logger.warning("%s: %s", self.session, problem)

    def _write_status(self) -> None:
        missing_books = {
            connection: [name for name in names if name in self._listed]
            for connection, names in self._missing_books.items()
        }
        status = {
            "updated_at_utc": datetime.now(timezone.utc).isoformat(),
            "session": str(self.session),
            "markets": len(self._known) - len(self._planned),
            "planned_markets": len(self._planned),
            "announced_waiting": len(self._announced),
            "announced_not_found": self._not_found,
            "problem": self._problem,
            "missing_books": missing_books,
            "recorder": self._recorder,
            "final": self.final,
        }
        self._status_path.parent.mkdir(parents=True, exist_ok=True)
        partial = self._status_path.with_suffix(".part")
        partial.write_text(json.dumps(status, indent=1), encoding="utf-8")
        partial.replace(self._status_path)


async def record_markets(
    source: MarketSource,
    *,
    switch_utc: clock_time = SWITCH_UTC,
    end: datetime | None = None,
    **options: Any,
) -> bool:
    """Record until ``end``, SIGTERM or SIGINT. Returns whether nothing was lost.

    ``options`` go to :class:`MarketRecording`. Raises :class:`RecorderEnded` when a
    recorder stops by itself, for example because the disk is almost full.
    """

    finished: list[bool] = []
    task = asyncio.create_task(_record_days(source, switch_utc, finished, options))
    loop = asyncio.get_running_loop()
    for number in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(number, task.cancel)
    seconds = None if end is None else (end - datetime.now(timezone.utc)).total_seconds()
    try:
        await asyncio.wait([task], timeout=seconds)
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task
    finally:
        for number in (signal.SIGTERM, signal.SIGINT):
            loop.remove_signal_handler(number)
    return all(finished)


async def _record_days(
    source: MarketSource,
    switch_utc: clock_time,
    finished: list[bool],
    options: Mapping[str, Any],
) -> None:
    running: list[MarketRecording] = []

    async def begin() -> None:
        recording = MarketRecording(source, **options)
        await recording.start()
        running.append(recording)

    try:
        await begin()
        while True:
            switch = _next_switch(datetime.now(timezone.utc), switch_utc)
            await _run_until(running, switch - OVERLAP)
            while len(running) < 2:
                try:
                    await begin()
                except Exception as error:
                    logger.warning("the next recording cannot start yet: %s", error)
                    await _run_until(running, datetime.now(timezone.utc) + OVERLAP)
            await _run_until(running, datetime.now(timezone.utc) + OVERLAP)
            old, new = running
            if not new.live:
                logger.warning("%s goes on until the next recording is connected", old.session)
            while not new.live:
                await _run_until(running, datetime.now(timezone.utc) + CHECK)
            await old.stop()
            finished.append(running.pop(0).complete)
    finally:
        await asyncio.gather(*(recording.stop() for recording in running))
        finished += [recording.complete for recording in running]


def _next_switch(now: datetime, at: clock_time) -> datetime:
    switch = datetime.combine(now.date(), at, timezone.utc)
    # A recording that has just started skips a switch that is too close.
    while switch - now < 2 * OVERLAP:
        switch += timedelta(days=1)
    return switch


async def _run_until(running: list[MarketRecording], until: datetime) -> None:
    seconds = max(0.0, (until - datetime.now(timezone.utc)).total_seconds())
    done, _ = await asyncio.wait(
        [recording.ended for recording in running],
        timeout=seconds,
        return_when=asyncio.FIRST_COMPLETED,
    )
    for recording in running:
        if recording.ended in done:
            reason = (recording.final or {}).get("reason", "no final report")
            raise RecorderEnded(
                f"the recorder ended by itself: {reason}"
            ) from recording.ended.exception()
