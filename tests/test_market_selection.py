import json
from datetime import datetime, timezone

import httpx
import pytest

from pmkt.exchanges.kalshi.client import AsyncKalshiClient
from pmkt.exchanges.polymarket.gamma import AsyncGammaClient
from pmkt.streaming.market_selection import (
    KalshiMarkets,
    ListedMarket,
    PolymarketMarkets,
    Selection,
    load_selection,
)

pytestmark = pytest.mark.asyncio

KALSHI = ("category", "series", "event", "market")


def match(*names):
    return ListedMarket(names[-1], (names[-1],), tuple(frozenset([name]) for name in names))


FINAL = match("Sports", "KXNBA", "KXNBA-FINAL", "KXNBA-FINAL-LAL")
VOTE = match("Politics", "KXVOTE", "KXVOTE-28", "KXVOTE-28-A")


@pytest.mark.parametrize(
    "include,exclude,wanted",
    [
        ({}, {}, {FINAL, VOTE}),
        ({"category": ["Politics"]}, {}, {VOTE}),
        ({"series": ["KXVOTE"]}, {}, {VOTE}),
        ({"event": ["KXNBA-FINAL"]}, {}, {FINAL}),
        ({"market": ["KXNBA-FINAL-LAL"]}, {}, {FINAL}),
        ({}, {"category": ["Sports"]}, {VOTE}),
        ({}, {"market": ["KXVOTE-28-A"]}, {FINAL}),
        # The more specific name wins, in both directions.
        ({"market": ["KXVOTE-28-A"]}, {"series": ["KXVOTE"]}, {FINAL, VOTE}),
        ({"category": ["Politics", "Sports"]}, {"series": ["KXNBA"]}, {VOTE}),
        ({"market": ["KXNBA-FINAL-LAL"]}, {"event": ["KXNBA-FINAL"]}, {FINAL, VOTE}),
        # The broadest names decide about the rest: all but sports, plus one game.
        ({"event": ["KXNBA-FINAL"]}, {"category": ["Sports"]}, {FINAL, VOTE}),
        ({"event": ["KXNBA-SEMI"]}, {"category": ["Sports"]}, {VOTE}),
        # At the same level, leaving out wins.
        ({"category": ["Sports"]}, {"category": ["Sports"]}, set()),
    ],
)
async def test_the_most_specific_name_decides(include, exclude, wanted):
    selection = Selection(KALSHI, {"include": include, "exclude": exclude})
    assert {market for market in (FINAL, VOTE) if selection.wants(market)} == wanted


async def test_names_no_market_carries_stay_unseen():
    selection = Selection(
        KALSHI, {"include": {"category": ["Politics", "Politcs"]}, "exclude": {"event": ["KXOLD-1"]}}
    )
    selection.wants(VOTE)
    assert selection.unseen == {("category", "Politcs"), ("event", "KXOLD-1")}


@pytest.mark.parametrize(
    "settings,problem",
    [
        ({"inlcude": {}}, "'inlcude'; allowed: include, exclude"),
        ({"include": {"tag": ["politics"]}}, "'tag'; allowed: category, series, event, market"),
        ({"include": {"series": "KXNBA"}}, "'series' must be a list of names"),
        ({"exclude": ["KXNBA"]}, "an object with category"),
    ],
)
async def test_an_unreadable_selection_is_refused(settings, problem):
    with pytest.raises(ValueError, match=problem):
        Selection(KALSHI, settings)


async def test_a_selection_file_has_one_part_per_venue(tmp_path):
    path = tmp_path / "selection.json"
    path.write_text(json.dumps({"kalshi": {"include": {"series": ["KXNBA"]}}}))
    assert load_selection(path, "kalshi") == {"include": {"series": ["KXNBA"]}}
    assert load_selection(path, "polymarket") == {}
    path.write_text(json.dumps({"kalshy": {}}))
    with pytest.raises(ValueError, match="'kalshy'; allowed: kalshi, polymarket"):
        load_selection(path, "kalshi")


def kalshi(handler):
    return AsyncKalshiClient(
        base_url="https://example.com/v2", transport=httpx.MockTransport(handler)
    )


def gamma(handler):
    return AsyncGammaClient(
        base_url="https://example.com", transport=httpx.MockTransport(handler)
    )


async def test_kalshi_lists_open_and_planned_markets_with_their_labels():
    asked = []

    def handler(request):
        asked.append(dict(request.url.params))
        planned = asked[-1].get("status") == "unopened"
        markets = [{"ticker": "E-3", "status": "initialized", "open_time": "2026-12-23T10:00:00Z"}]
        if not planned:
            markets = [
                {"ticker": "E-1", "status": "active"},
                {"ticker": "E-2", "status": "inactive"},
                {"ticker": "E-0", "status": "finalized"},
            ]
        event = {"event_ticker": "E", "series_ticker": "S", "category": "Politics", "markets": markets}
        return httpx.Response(200, json={"events": [event], "cursor": ""})

    async with kalshi(handler) as client:
        source = KalshiMarkets(client)
        markets = [market async for market in source.listed()]
        [_ async for _ in source.of_events(["E", "F"])]

    opens = datetime(2026, 12, 23, 10, tzinfo=timezone.utc).timestamp()
    assert [(m.market_id, m.instruments, m.opens_at) for m in markets] == [
        ("E-1", ("E-1",), None),
        ("E-2", ("E-2",), None),
        ("E-3", ("E-3",), opens),
    ]
    assert markets[0].names == (
        frozenset(["Politics"]), frozenset(["S"]), frozenset(["E"]), frozenset(["E-1"]),
    )
    assert [(a.get("status"), a.get("tickers"), a["with_nested_markets"]) for a in asked] == [
        ("open", None, "true"),
        ("unopened", None, "true"),
        (None, "E,F", "true"),
    ]


async def test_polymarket_lists_markets_that_have_a_book():
    asked = []
    live = {"active": True, "acceptingOrders": True, "closed": False}
    markets = [
        {"id": "1059415", "conditionId": "0x1", "slug": "one", "clobTokenIds": '["1", "2"]', **live},
        {"conditionId": "0x2", "slug": "person-x", "clobTokenIds": '["3", "4"]', **live, "active": False},
        {"conditionId": "0x3", "slug": "over", "clobTokenIds": '["5", "6"]', **live, "closed": True},
        {"conditionId": "0x4", "slug": "paused", "clobTokenIds": '["7", "8"]', **live, "acceptingOrders": False},
        {"conditionId": "0x5", "slug": "no-tokens", **live},
    ]

    def handler(request):
        asked.append(request.url.params.multi_items())
        page = {"events": [{"slug": "e", "tags": [{"slug": "politics"}, {"slug": "us"}], "markets": markets}]}
        if len(asked) == 1:
            page = {"events": [], "next_cursor": "more"}
        return httpx.Response(200, json=page)

    async with gamma(handler) as client:
        source = PolymarketMarkets(client)
        assert [market async for market in source.listed()] == [
            ListedMarket(
                "0x1",
                ("1", "2"),
                (frozenset(["politics", "us"]), frozenset(["e"]), frozenset(["one", "0x1"])),
            )
        ]
        [_ async for _ in source.of_events(["7", "8"])]

    assert asked == [
        [("limit", "100"), ("closed", "false")],
        [("limit", "100"), ("after_cursor", "more"), ("closed", "false")],
        [("limit", "100"), ("id", "7"), ("id", "8")],
    ]


@pytest.mark.parametrize("level", KALSHI)
@pytest.mark.parametrize("known", [True, False])
async def test_kalshi_checks_names_the_listing_does_not_show(level, known):
    def handler(request):
        path, params = request.url.path.removeprefix("/v2"), dict(request.url.params)
        if path == "/series" and params == {"category": "X"}:
            return httpx.Response(200, json={"series": [{}] if known else None})
        if path == "/events" and params["tickers"] == "X":
            return httpx.Response(200, json={"events": [{}] if known else [], "cursor": ""})
        assert path == {"series": "/series/X", "market": "/markets/X"}[level]
        return httpx.Response(200 if known else 404, json={})

    async with kalshi(handler) as client:
        assert await KalshiMarkets(client).exists(level, "X") is known


@pytest.mark.parametrize(
    "level,name,path,query",
    [
        ("tag", "x", "/events/keyset", ("tag_slug", "x")),
        ("event", "x", "/events/keyset", ("slug", "x")),
        ("market", "x", "/markets/keyset", ("slug", "x")),
        ("market", "0x1", "/markets/keyset", ("condition_ids", "0x1")),
    ],
)
@pytest.mark.parametrize("known", [True, False])
async def test_polymarket_checks_names_the_listing_does_not_show(level, name, path, query, known):
    def handler(request):
        assert request.url.path == path and query in request.url.params.multi_items()
        # A finished market only shows up among the closed ones.
        found = known and request.url.params.get("closed") != "false"
        return httpx.Response(200, json={path.split("/")[1]: [{}] if found else []})

    async with gamma(handler) as client:
        assert await PolymarketMarkets(client).exists(level, name) is known


async def test_announcements_name_the_event_and_the_market():
    # Shortened from live messages of 21 December and 8 November 2026.
    created = {
        "type": "market_lifecycle_v2", "sid": 3, "seq": 1,
        "msg": {"market_ticker": "KXISRAELPRES-28JUN24-BGAN", "open_ts": 1797871053, "event_type": "created",
                "additional_metadata": {"event_ticker": "KXISRAELPRES-28JUN24"}},
    }
    event = {"type": "event_lifecycle", "sid": 3, "seq": 8, "msg": {"event_ticker": "KXNCAAFDIIIGAME-27JAN03"}}
    settled = {"type": "market_lifecycle_v2", "msg": {"market_ticker": "A", "event_type": "settled"}}
    source = KalshiMarkets(None)
    assert [source.announced(json.dumps(m)) for m in (created, event, settled)] == [
        [("KXISRAELPRES-28JUN24", "KXISRAELPRES-28JUN24-BGAN")], [], [],
    ]
    new = {"event_type": "new_market", "market": "0xeea2", "tags": [], "event_message": {"id": "1305099"}}
    price = {"event_type": "price_change", "market": "0x1"}
    source = PolymarketMarkets(None)
    assert source.announced(json.dumps(new)) == [("1305099", "0xeea2")]
    assert source.announced(json.dumps([price, new])) == [("1305099", "0xeea2")]
