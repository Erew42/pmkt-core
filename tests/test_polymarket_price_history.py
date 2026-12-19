from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
import json
import math
from zoneinfo import ZoneInfo

import httpx
import pytest

from pmkt.runtime import OperationExpiry
from pmkt.errors import InvalidDataError, OperationTimeoutError, ResultLimitExceededError
from pmkt.exchanges.polymarket._workflow import normalize_price_history
from pmkt.exchanges.polymarket.data_api import AsyncPolymarketDataClient
from pmkt.records import (
    HistoryQueryWindow,
    PolymarketInstrumentRef,
    PolymarketMarketRef,
    PriceHistoryResult,
    RequestObservation,
)


UTC = timezone.utc
BASE = datetime(2026, 1, 2, tzinfo=UTC)


def _row(offset_s: int, price: object, resolution: object = 60) -> dict[str, object]:
    return {
        "timestamp": int(BASE.timestamp()) + offset_s,
        "price": price,
        "resolution_seconds": resolution,
    }


def _page(*rows: object, next_cursor: str | None = None) -> dict[str, object]:
    return {
        "data": list(rows),
        "pagination": {
            "has_more": next_cursor is not None,
            "limit": 10_000,
            "offset": 0,
            "next_cursor": next_cursor,
        },
    }


async def _history(
    payload: object,
    *,
    start: datetime = BASE,
    end: datetime = BASE + timedelta(minutes=10),
    max_points: int = 100_000,
    invalid_rows: str = "raise",
    raw_json: bool = False,
) -> PriceHistoryResult:
    def handler(_request: httpx.Request) -> httpx.Response:
        if raw_json:
            return httpx.Response(
                200,
                content=json.dumps(payload).encode("utf-8"),
                headers={"content-type": "application/json"},
            )
        return httpx.Response(200, json=payload)

    async with AsyncPolymarketDataClient(
        base_url="https://offline.invalid",
        transport=httpx.MockTransport(handler),
    ) as client:
        return await client.get_price_history(
            PolymarketInstrumentRef("token"),
            start=start,
            end=end,
            sampling_minutes=1,
            max_points=max_points,
            invalid_rows=invalid_rows,  # type: ignore[arg-type]
        )


@pytest.mark.asyncio
async def test_price_history_accepts_zero_and_one_and_retains_provenance() -> None:
    payload = _page(_row(0, 0), _row(60, 1))
    result = await _history(payload)

    assert [point.price for point in result.points] == [0.0, 1.0]
    assert result.price_basis == "venue_defined"
    assert result.dataset == "data_api_bucketed_prices"
    assert result.coverage.raw_rows == 2
    assert result.coverage.accepted_rows == 2
    assert result.coverage.source_completeness == "unknown"
    assert result.coverage.requests_complete is True
    assert result.provenance.observations[-1].endpoint_template == "/v2/prices-history"
    assert result.provenance.raw_responses[0].payload == payload


@pytest.mark.asyncio
async def test_price_history_queries_whole_buckets_and_contains_locally() -> None:
    requests: list[httpx.Request] = []
    base_s = int(BASE.timestamp())

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(
            200, json=_page(*(_row(i * 3600, 0.1 * i, 3600) for i in range(4)))
        )

    async with AsyncPolymarketDataClient(
        base_url="https://offline.invalid",
        transport=httpx.MockTransport(handler),
    ) as client:
        result = await client.get_price_history(
            PolymarketInstrumentRef("token"),
            start=BASE + timedelta(microseconds=250_000),
            end=BASE + timedelta(hours=3),
            sampling_minutes=60,
        )

    assert [dict(request.url.params) for request in requests] == [
        {
            "token_id": "token",
            "start": str(base_s),
            "end": str(base_s + 3 * 3600),
            "bucket_seconds": "3600",
        }
    ]
    assert [point.timestamp_utc for point in result.points] == [
        BASE + timedelta(hours=1),
        BASE + timedelta(hours=2),
    ]
    assert result.coverage.outside_window_rows == 2


@pytest.mark.asyncio
async def test_price_history_never_returns_the_closing_tick_or_payout() -> None:
    # Live shape on 2026-12-19: the payout closes even windows that ended hours
    # before the market settled, so returning it would leak the outcome.
    result = await _history(
        _page(_row(0, 0.425), _row(60, 0.455), _row(530, 0.485, 0), _row(531, 1.0, 0))
    )

    assert [point.price for point in result.points] == [0.425, 0.455]
    assert result.coverage.raw_rows == 4
    assert result.coverage.synthetic_rows == 2
    assert result.issues == ()


@pytest.mark.asyncio
async def test_price_history_walks_long_windows_on_the_bucket_grid() -> None:
    requests: list[dict[str, str]] = []
    bucket = 7 * 60
    start_s = int(BASE.timestamp()) // bucket * bucket
    span = 15 * 86_400 // bucket * bucket
    end = BASE + timedelta(days=20)

    def handler(request: httpx.Request) -> httpx.Response:
        params = dict(request.url.params)
        requests.append(params)
        offset = int(params["start"]) - int(BASE.timestamp())
        if int(params["start"]) == start_s and "cursor" not in params:
            return httpx.Response(
                200, json=_page(_row(offset + bucket, 0.1, bucket), next_cursor="next")
            )
        shift = 2 * bucket if "cursor" in params else 0
        return httpx.Response(200, json=_page(_row(offset + shift, 0.2, bucket)))

    async with AsyncPolymarketDataClient(
        base_url="https://offline.invalid",
        transport=httpx.MockTransport(handler),
    ) as client:
        result = await client.get_price_history(
            PolymarketInstrumentRef("token"), start=BASE, end=end, sampling_minutes=7
        )

    first = {
        "token_id": "token",
        "start": str(start_s),
        "end": str(start_s + span),
        "bucket_seconds": str(bucket),
    }
    assert span <= 15 * 86_400
    assert requests == [
        first,
        {**first, "cursor": "next"},
        {**first, "start": first["end"], "end": str(int(end.timestamp()))},
    ]
    assert [point.price for point in result.points] == [0.1, 0.2, 0.2]
    assert len(result.provenance.observations) == 3
    assert len(result.provenance.raw_responses) == 3
    assert len(result.coverage.queried_windows) == 3
    assert result.coverage.queried_windows[-1].end_utc == end


@pytest.mark.asyncio
async def test_price_history_rejects_a_repeated_cursor() -> None:
    with pytest.raises(InvalidDataError, match="repeated"):
        await _history(_page(next_cursor="same"))


@pytest.mark.asyncio
async def test_price_history_windows_share_one_deadline(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clock = [0.0]
    requests: list[httpx.Request] = []
    monkeypatch.setattr(
        OperationExpiry, "bounded", lambda _deadline: OperationExpiry(1.0, lambda: clock[0])
    )

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        clock[0] = 2.0
        return httpx.Response(200, json=_page())

    async with AsyncPolymarketDataClient(
        base_url="https://offline.invalid",
        transport=httpx.MockTransport(handler),
    ) as client:
        with pytest.raises(OperationTimeoutError):
            await client.get_price_history(
                PolymarketInstrumentRef("token"),
                start=BASE,
                end=BASE + timedelta(days=40),
                sampling_minutes=60,
            )
    assert len(requests) == 1


@pytest.mark.asyncio
async def test_price_history_reconciles_outside_keys_before_containment() -> None:
    payload = _page(
            _row(-60, 0.1),
            _row(-60, 0.2),
            _row(60, 0.3),
            _row(600, 0.4),
            _row(600, 0.4))
    with pytest.raises(InvalidDataError, match="conflicting prices"):
        await _history(payload)

    result = await _history(payload, invalid_rows="report")
    assert [point.price for point in result.points] == [0.3]
    assert result.coverage.raw_rows == 5
    assert result.coverage.accepted_rows == 1
    assert result.coverage.rejected_rows == 2
    assert result.coverage.conflicting_rows == 2
    assert result.coverage.duplicate_rows == 0
    assert result.coverage.outside_window_rows == 2


@pytest.mark.asyncio
async def test_price_history_normalizes_utc_before_fold_ordering() -> None:
    berlin = ZoneInfo("Europe/Berlin")
    earlier_utc_later_wall = datetime(2024, 10, 27, 2, 45, tzinfo=berlin, fold=0)
    later_utc_earlier_wall = datetime(2024, 10, 27, 2, 30, tzinfo=berlin, fold=1)

    result = await _history(
        _page(),
        start=earlier_utc_later_wall,
        end=later_utc_earlier_wall,
    )
    assert result.coverage.requested_start_utc < result.coverage.requested_end_utc

    with pytest.raises(ValueError, match="UTC normalization"):
        await _history(
            _page(),
            start=later_utc_earlier_wall,
            end=earlier_utc_later_wall,
        )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("changes", "error"),
    [
        ({"instrument": PolymarketMarketRef("market")}, TypeError),
        ({"start": BASE.replace(tzinfo=None)}, ValueError),
        ({"end": BASE.replace(tzinfo=None)}, ValueError),
        ({"sampling_minutes": True}, ValueError),
        ({"sampling_minutes": 0}, ValueError),
        ({"sampling_minutes": 1441}, ValueError),
        ({"max_points": True}, ValueError),
        ({"max_points": 0}, ValueError),
        ({"deadline_s": None}, TypeError),
        ({"deadline_s": math.inf}, ValueError),
        ({"invalid_rows": "ignore"}, ValueError),
    ],
)
async def test_price_history_rejects_invalid_inputs_before_io(
    changes: dict[str, object], error: type[Exception]
) -> None:
    calls = 0

    def handler(_request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(200, json=_page())

    kwargs: dict[str, object] = {
        "instrument": PolymarketInstrumentRef("token"),
        "start": BASE,
        "end": BASE + timedelta(minutes=10),
        "sampling_minutes": 1,
    }
    kwargs.update(changes)
    async with AsyncPolymarketDataClient(
        base_url="https://offline.invalid",
        transport=httpx.MockTransport(handler),
    ) as client:
        with pytest.raises(error):
            await client.get_price_history(**kwargs)  # type: ignore[arg-type]
    assert calls == 0


@pytest.mark.asyncio
async def test_price_history_strict_and_report_invalid_rows() -> None:
    payload = _page(
            _row(60, 0.2),
            _row(120, True),
            _row(180, "0.4"))
    with pytest.raises(InvalidDataError, match="price"):
        await _history(payload)

    result = await _history(payload, invalid_rows="report")
    assert [point.price for point in result.points] == [0.2, 0.4]
    assert result.coverage.raw_rows == 3
    assert result.coverage.rejected_rows == 1
    assert result.issues[0].code == "invalid_row"
    assert result.issues[0].occurrence_count == 1


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "invalid_row",
    [
        {"price": 0.3, "resolution_seconds": 60},
        {"timestamp": 1, "resolution_seconds": 60},
        {"timestamp": 1, "price": 0.3},
        {"timestamp": 1, "price": 0.3, "resolution_seconds": 300},
        {"timestamp": 1, "price": 0.3, "resolution_seconds": False},
        {"timestamp": True, "price": 0.3, "resolution_seconds": 60},
        {"timestamp": 1.5, "price": 0.3, "resolution_seconds": 60},
        {"timestamp": "1", "price": 0.3, "resolution_seconds": 60},
        {"timestamp": 10**30, "price": 0.3, "resolution_seconds": 60},
        {"timestamp": 1, "price": "bad", "resolution_seconds": 60},
        {"timestamp": 1, "price": math.nan, "resolution_seconds": 60},
        {"timestamp": 1, "price": math.inf, "resolution_seconds": 60},
        {"timestamp": 1, "price": -0.01, "resolution_seconds": 60},
        {"timestamp": 1, "price": 1.01, "resolution_seconds": 60},
    ],
)
async def test_price_history_malformed_row_matrix_preserves_adjacent_valids(
    invalid_row: object,
) -> None:
    payload = _page(_row(60, 0.2),
            invalid_row,
            _row(180, 0.4))
    with pytest.raises(InvalidDataError):
        await _history(payload, raw_json=True)

    result = await _history(payload, invalid_rows="report", raw_json=True)
    assert [point.price for point in result.points] == [0.2, 0.4]
    assert result.coverage.raw_rows == 3
    assert result.coverage.rejected_rows == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("invalid_rows", ["raise", "report"])
@pytest.mark.parametrize(
    "payload",
    [
        [],
        {},
        {"data": {}, "pagination": {"has_more": False, "next_cursor": None}},
        {"data": ["not-an-object"], "pagination": {"has_more": False, "next_cursor": None}},
        {"data": []},
        {"data": [], "pagination": {"has_more": True, "next_cursor": None}},
        {"history": []},
    ],
)
async def test_price_history_envelope_errors_are_always_fatal(
    payload: object,
    invalid_rows: str,
) -> None:
    with pytest.raises(InvalidDataError):
        await _history(payload, invalid_rows=invalid_rows)


@pytest.mark.asyncio
async def test_price_history_equal_duplicates_collapse() -> None:
    result = await _history(
        _page(
                _row(120, 0.3),
                _row(60, 0.2),
                _row(60, 0.2))
    )
    assert [point.price for point in result.points] == [0.2, 0.3]
    assert result.coverage.duplicate_rows == 1
    assert result.coverage.rejected_rows == 0


@pytest.mark.asyncio
async def test_price_history_report_removes_entire_conflicting_key_and_recurrences() -> None:
    payload = _page(
            _row(60, 0.2),
            _row(60, 0.2),
            _row(60, 0.3),
            _row(120, 0.4),
            _row(60, 0.2))
    with pytest.raises(InvalidDataError, match="conflicting prices"):
        await _history(payload)

    result = await _history(payload, invalid_rows="report", max_points=1)
    assert [point.price for point in result.points] == [0.4]
    assert result.coverage.raw_rows == 5
    assert result.coverage.accepted_rows == 1
    assert result.coverage.rejected_rows == 4
    assert result.coverage.conflicting_rows == 4
    assert result.coverage.duplicate_rows == 0
    assert result.issues[0].occurrence_count == 4


@pytest.mark.asyncio
async def test_price_history_distinguishes_empty_and_all_rejected() -> None:
    empty = await _history(_page(), invalid_rows="report")
    rejected = await _history(
        _page(_row(0, "bad")), invalid_rows="report"
    )

    assert empty.points == ()
    assert empty.coverage.raw_rows == 0
    assert empty.coverage.rejected_rows == 0
    assert rejected.points == ()
    assert rejected.coverage.raw_rows == 1
    assert rejected.coverage.rejected_rows == 1


@pytest.mark.asyncio
async def test_price_history_output_cap_raises_without_truncation() -> None:
    with pytest.raises(ResultLimitExceededError, match="max_points=1"):
        await _history(
            _page(
                    _row(60, 0.2),
                    _row(120, 0.3)),
            max_points=1,
        )


@pytest.mark.asyncio
@pytest.mark.parametrize("termination", ["timeout", "cancel"])
async def test_price_history_termination_drains_transport_and_client_is_reusable(
    termination: str,
) -> None:
    calls = 0
    entered = asyncio.Event()
    drained = asyncio.Event()
    release = asyncio.Event()

    async def handler(_request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        if calls == 2:
            entered.set()
            try:
                await release.wait()
            finally:
                await asyncio.sleep(0)
                drained.set()
        return httpx.Response(200, json=_page(_row(60, 0.2)))

    client = AsyncPolymarketDataClient(
        base_url="https://offline.invalid",
        transport=httpx.MockTransport(handler),
    )
    await client.__aenter__()
    try:
        warm = await client.get_price_history(
            PolymarketInstrumentRef("token"),
            start=BASE,
            end=BASE + timedelta(minutes=10),
            sampling_minutes=1,
            deadline_s=1.0,
        )
        assert [point.price for point in warm.points] == [0.2]
        task = asyncio.create_task(
            client.get_price_history(
                PolymarketInstrumentRef("token"),
                start=BASE,
                end=BASE + timedelta(minutes=10),
                sampling_minutes=1,
                deadline_s=0.1 if termination == "timeout" else 5.0,
            )
        )
        await asyncio.wait_for(entered.wait(), timeout=2.0)
        if termination == "cancel":
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
        else:
            with pytest.raises(OperationTimeoutError):
                await asyncio.wait_for(task, timeout=2.0)
        assert drained.is_set()
        reused = await client.get_price_history(
            PolymarketInstrumentRef("token"),
            start=BASE,
            end=BASE + timedelta(minutes=10),
            sampling_minutes=1,
            deadline_s=1.0,
        )
    finally:
        await client.close()
    assert [point.price for point in reused.points] == [0.2]
    assert calls == 3


@pytest.mark.asyncio
async def test_price_history_explicit_endpoint_ignores_poisoned_global_config(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def poisoned_config() -> None:
        raise AssertionError("global config must not be read")

    monkeypatch.setattr("pmkt.config.PmktConfig.from_env", poisoned_config)
    result = await _history(_page())
    assert result.points == ()


@pytest.mark.asyncio
async def test_price_history_issues_bound_examples_but_preserve_counts() -> None:
    result = await _history(
        _page(*(_row(0, "bad") for _ in range(25))),
        invalid_rows="report",
    )
    assert result.issues[0].occurrence_count == 25
    assert len(result.issues[0].examples) == 20


def test_price_history_duplicate_heavy_normalization_checks_expiry() -> None:
    clock_calls = 0

    def clock() -> float:
        nonlocal clock_calls
        clock_calls += 1
        return 0.0 if clock_calls == 1 else 1.0

    expiry = OperationExpiry(deadline_monotonic=1.0, _clock=clock)
    observation = RequestObservation(
        request_id="history-test",
        venue="polymarket",
        data_scope="synthetic",
        transport_origin="caller_supplied",
        origin="https://offline.invalid",
        endpoint_template="/v2/prices-history",
        effective_parameters=(),
        started_at_utc=BASE,
        received_at_utc=BASE,
        attempt_count=1,
        outcome="success",
        status_code=200,
    )

    window = HistoryQueryWindow(
        BASE, BASE + timedelta(minutes=10), "data_api_bucketed_prices", "/v2/prices-history"
    )
    with pytest.raises(OperationTimeoutError):
        normalize_price_history(
            [(window, observation, _page(*[_row(60, 0.2)] * 1000))],
            instrument=PolymarketInstrumentRef("token"),
            requested_start_utc=BASE,
            requested_end_utc=BASE + timedelta(minutes=10),
            sampling_minutes=1,
            max_points=1,
            invalid_rows="report",
            expiry=expiry,
        )
    assert clock_calls == 2


@pytest.mark.asyncio
async def test_price_history_lazy_table_conversions_and_empty_utc_schema() -> None:
    result = await _history(
        _page(_row(60, 0.25))
    )
    arrow = result.to_arrow()
    frame = result.to_pandas()

    assert arrow.schema.field("timestamp_utc").type.tz == "UTC"
    assert arrow.schema.metadata[b"dataset"] == b"data_api_bucketed_prices"
    assert frame.attrs["instrument_token_id"] == "token"
    assert str(frame["timestamp_utc"].dtype) == "datetime64[ns, UTC]"
    assert frame["price"].tolist() == [0.25]

    empty = await _history(_page())
    empty_arrow = empty.to_arrow()
    empty_frame = empty.to_pandas()
    assert empty_arrow.num_rows == 0
    assert empty_arrow.schema.field("timestamp_utc").type.tz == "UTC"
    assert str(empty_frame["timestamp_utc"].dtype) == "datetime64[ns, UTC]"
    assert str(empty_frame["price"].dtype) == "float64"
