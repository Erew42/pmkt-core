"""Which markets a recording covers, decided by the venues' own labels."""

from __future__ import annotations

from collections.abc import AsyncIterator, Awaitable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
import json
from pathlib import Path
from typing import Any, Protocol

import httpx

from pmkt.exchanges.kalshi.client import AsyncKalshiClient
from pmkt.exchanges.polymarket.gamma import AsyncGammaClient
from pmkt.tokens import flatten_token_ids

# Events per lookup. Both venues take a list of events in one request.
LOOKUP_SIZE = 100


@dataclass(frozen=True)
class ListedMarket:
    """An open or planned market."""

    market_id: str
    # What the recorder subscribes to: a Kalshi ticker, or both Polymarket tokens.
    instruments: tuple[str, ...]
    # One set of names per level of the venue, from topic to market.
    names: tuple[frozenset[str], ...]
    # Unix time. None for a market that is open already.
    opens_at: float | None = None


class MarketSource(Protocol):
    """A venue's listing. ``levels`` names what a selection can refer to."""

    levels: tuple[str, ...]

    def listed(self) -> AsyncIterator[ListedMarket]: ...

    def of_events(self, event_ids: Sequence[str]) -> AsyncIterator[ListedMarket]: ...

    async def exists(self, level: str, name: str) -> bool: ...

    def announced(self, message: str) -> list[tuple[str, str]]:
        """Event and market ID of each new market in a venue message."""
        ...


def load_selection(path: Path, venue: str) -> dict[str, Any]:
    """Read one venue's part of a selection file. A venue without one records everything."""

    settings = json.loads(path.read_text(encoding="utf-8"))
    _only(settings, ("kalshi", "polymarket"))
    return settings.get(venue, {})


class Selection:
    """Names to include and exclude.

    The most specific name decides about a market. The broadest names decide about
    markets no name covers: with included ones there, only named markets are wanted,
    otherwise everything not excluded is.
    """

    def __init__(self, levels: tuple[str, ...], settings: Mapping[str, Any]) -> None:
        _only(settings, ("include", "exclude"))
        self.levels = levels
        self._include = _names_per_level(levels, settings.get("include", {}))
        self._exclude = _names_per_level(levels, settings.get("exclude", {}))
        self._rest = True
        for included, excluded in zip(self._include, self._exclude):
            if included or excluded:
                self._rest = not included
                break
        # Names that no listed market has carried so far.
        self.unseen = {
            (level, name)
            for names in (self._include, self._exclude)
            for level, level_names in zip(levels, names)
            for name in level_names
        }

    def wants(self, market: ListedMarket) -> bool:
        if self.unseen:
            for level, names in zip(self.levels, market.names):
                self.unseen.difference_update((level, name) for name in names)
        for names, included, excluded in zip(
            reversed(market.names), reversed(self._include), reversed(self._exclude)
        ):
            if names & excluded:
                return False
            if names & included:
                return True
        return self._rest


class KalshiMarkets:
    levels: tuple[str, ...] = ("category", "series", "event", "market")

    def __init__(self, client: AsyncKalshiClient) -> None:
        self._client = client

    async def listed(self) -> AsyncIterator[ListedMarket]:
        for status in ("open", "unopened"):
            async for market in self._events(status=status):
                yield market

    async def of_events(self, event_ids: Sequence[str]) -> AsyncIterator[ListedMarket]:
        async for market in self._events(tickers=event_ids):
            yield market

    async def _events(self, **filters: Any) -> AsyncIterator[ListedMarket]:
        # Only events carry the category. Combination markets are not among them.
        async for event in self._client.iter_events(
            limit=200, with_nested_markets=True, **filters
        ):
            shared = (
                _names(event.get("category")),
                _names(event["series_ticker"]),
                _names(event["event_ticker"]),
            )
            for market in event.get("markets") or ():
                if market["status"] not in ("active", "inactive", "initialized"):
                    continue
                ticker = market["ticker"]
                opens_at = None
                if market["status"] == "initialized":
                    opens = market["open_time"].replace("Z", "+00:00")
                    opens_at = datetime.fromisoformat(opens).timestamp()
                yield ListedMarket(
                    ticker, (ticker,), (*shared, _names(ticker)), opens_at
                )

    async def exists(self, level: str, name: str) -> bool:
        if level == "category":
            return bool((await self._client.series_list(category=name)).get("series"))
        if level == "series":
            return await _found(self._client.series(name))
        if level == "event":
            page = await self._client.events_page(limit=1, tickers=name)
            return bool(page.get("events"))
        return await _found(self._client.market(name))

    def announced(self, message: str) -> list[tuple[str, str]]:
        # Kalshi announces a market when it is created. Its opening is not announced.
        market = json.loads(message)["msg"]
        if market.get("event_type") != "created":
            return []
        return [(market["additional_metadata"]["event_ticker"], market["market_ticker"])]


class PolymarketMarkets:
    levels: tuple[str, ...] = ("tag", "event", "market")

    def __init__(self, client: AsyncGammaClient) -> None:
        self._client = client

    async def listed(self) -> AsyncIterator[ListedMarket]:
        async for market in self._events(closed=False):
            yield market

    async def of_events(self, event_ids: Sequence[str]) -> AsyncIterator[ListedMarket]:
        async for market in self._events(event_ids=event_ids):
            yield market

    async def _events(self, **filters: Any) -> AsyncIterator[ListedMarket]:
        async for event in self._client.iter_events_keyset(**filters):
            tags = _names(*(tag["slug"] for tag in event.get("tags") or ()))
            slug = _names(event["slug"])
            for market in event.get("markets") or ():
                # Inactive markets are placeholders such as "Person X" without a book.
                if (
                    market.get("active")
                    and market.get("acceptingOrders")
                    and not market.get("closed")
                    and (tokens := flatten_token_ids(market.get("clobTokenIds")))
                ):
                    condition_id = market["conditionId"]
                    names = _names(market["slug"], condition_id)
                    yield ListedMarket(condition_id, tuple(tokens), (tags, slug, names))

    async def exists(self, level: str, name: str) -> bool:
        if level == "market":
            wanted: dict[str, Any] = (
                {"condition_ids": [name]} if name.startswith("0x") else {"slug": name}
            )
            for closed in (False, True):
                page = await self._client.markets_keyset_raw_page(
                    limit=1, closed=closed, **wanted
                )
                if page["markets"]:
                    return True
            return False
        wanted = {"tag_slug": name} if level == "tag" else {"slugs": [name]}
        async for _ in self._client.iter_events_keyset(limit=1, **wanted):
            return True
        return False

    def announced(self, message: str) -> list[tuple[str, str]]:
        # The announcement can lack tags its event has, so only its IDs are used.
        events = json.loads(message)
        return [
            (str(event["event_message"]["id"]), event["market"])
            for event in (events if isinstance(events, list) else [events])
            if event["event_type"] == "new_market"
        ]


def _names(*values: str | None) -> frozenset[str]:
    return frozenset(value for value in values if value)


def _only(settings: object, allowed: Iterable[str]) -> None:
    if not isinstance(settings, Mapping):
        raise ValueError(f"a selection needs an object with {', '.join(allowed)}")
    if unknown := sorted(set(settings) - set(allowed)):
        raise ValueError(
            f"unknown selection entry {unknown[0]!r}; allowed: {', '.join(allowed)}"
        )


def _names_per_level(
    levels: tuple[str, ...], settings: Mapping[str, Any]
) -> tuple[frozenset[str], ...]:
    _only(settings, levels)
    for level, names in settings.items():
        if not isinstance(names, list) or not all(
            isinstance(name, str) and name for name in names
        ):
            raise ValueError(f"selection entry {level!r} must be a list of names")
    return tuple(frozenset(settings.get(level, ())) for level in levels)


async def _found(request: Awaitable[Any]) -> bool:
    try:
        await request
    except httpx.HTTPStatusError as error:
        if error.response.status_code == 404:
            return False
        raise
    return True
