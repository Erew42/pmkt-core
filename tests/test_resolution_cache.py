from __future__ import annotations

import json
from dataclasses import replace
from pathlib import Path
from typing import Any

import httpx
import pandas as pd
import pytest

from pmkt.records import KalshiMarketRef, PolymarketMarketRef

import pmkt.resolution.cache as cache_module
from pmkt.data.canonical import market_resolution_row
from pmkt.data.registry import MARKET_RESOLUTION_COLUMNS
from pmkt.resolution.models import (
    CONFIDENCE_CANONICAL,
    CONFIDENCE_INCONSISTENT,
    CONFIDENCE_METADATA_ONLY,
    CONFIDENCE_PLATFORM_CONFIRMED,
    CONFIDENCE_UNAVAILABLE,
    RESOLVER_VERSION,
    RESULT_TYPE_BINARY,
    RESULT_TYPE_SCALAR,
    RESULT_TYPE_UNKNOWN,
    Payout,
    STATE_DISPUTED,
    STATE_FINAL,
    STATE_INCONSISTENT,
    STATE_METADATA_ONLY,
    STATE_OPEN,
    STATE_UNAVAILABLE,
    ResolutionRecord,
    SourceObservation,
)
from pmkt.resolution.terminal_labels import (
    is_authoritative_final_resolution,
    resolution_training_label,
)


@pytest.mark.asyncio
async def test_cache_summary_interruption_preserves_existing_file(tmp_path, monkeypatch) -> None:
    polymarket_path = tmp_path / "polymarket.parquet"
    kalshi_path = tmp_path / "kalshi.parquet"
    _write_polymarket(polymarket_path, [])
    _write_kalshi(kalshi_path, [])
    output_dir = tmp_path / "out"
    output_dir.mkdir()
    summary_path = output_dir / "summary.json"
    summary_path.write_text('{"previous": true}', encoding="utf-8")
    original_bytes = summary_path.read_bytes()
    original_open = Path.open

    def interrupt(path, mode="r", *args, **kwargs):
        if "w" in mode and "summary.json" in path.name:
            with original_open(path, mode, *args, **kwargs) as handle:
                handle.write('{"interrupted":')
            raise KeyboardInterrupt("interrupted summary write")
        return original_open(path, mode, *args, **kwargs)

    monkeypatch.setattr(Path, "open", interrupt)
    with pytest.raises(KeyboardInterrupt):
        await cache_module.resolve_market_resolution_cache(
            polymarket_markets_path=polymarket_path,
            kalshi_markets_path=kalshi_path,
            output_dir=output_dir,
            gamma_client=FakeGamma(),
            clob_client=FakeClob(),
            kalshi_client=FakeKalshiClient(),
        )
    assert summary_path.read_bytes() == original_bytes
    assert not summary_path.with_name("summary.json.tmp").exists()


class FakeGamma:
    async def market(self, market_id: str, *, expiry=None) -> dict[str, Any]:
        return {}


def test_cache_sort_avoids_scalar_pandas_for_canonical_timestamps(monkeypatch) -> None:
    def reject_scalar_parser(*args, **kwargs):
        raise AssertionError("canonical timestamps should use the fast parser")

    monkeypatch.setattr(pd, "to_datetime", reject_scalar_parser)
    assert cache_module._parsed_timestamp_ns("2026-01-01T01:00:00.123456789+01:00") == (
        pd.Timestamp("2026-01-01T00:00:00.123456789Z").value
    )


def test_cache_unique_rows_computes_each_sort_key_once(monkeypatch) -> None:
    original_key = cache_module._latest_row_sort_key
    calls = []

    def counted_key(row):
        calls.append(row["snapshot"])
        return original_key(row)

    monkeypatch.setattr(cache_module, "_latest_row_sort_key", counted_key)
    frame = pd.DataFrame({"market_key": ["A"] * 5, "snapshot": range(5)})
    cache_module._unique_market_rows(frame, "market_key")
    assert sorted(calls) == list(range(5))


@pytest.mark.parametrize("value", ["0001-01-01T00:00:00+01:00", "9999-12-31T23:59:59-01:00"])
def test_cache_timestamp_sort_matches_scalar_pandas_on_utc_overflow(value) -> None:
    assert pd.isna(pd.to_datetime(value, utc=True, errors="coerce"))
    assert cache_module._parsed_timestamp_ns(value) == -1


def test_cache_timestamp_sort_matches_scalar_pandas_on_randomized_rows(monkeypatch) -> None:
    import random
    from datetime import datetime, timezone

    values = [
        None, pd.NA, pd.NaT, float("nan"), "", "bad", "NaT", "2026-02-30",
        "2026-01-01T00:00:00Z", "2026-01-01T00:00:00.123456789Z",
        "2025-12-31T23:00:00-01:00", "2026-01-01T02:00:00+02",
        "2026-01-01T02:00:00.123456+0200", " 2026-01-01T00:00:00Z ",
        "2026-01-01t00:00:00z", "2026-01-01", "2026-01-01 00:00:00",
        "1969-12-31T23:59:59.999999999Z", "1500-01-01T00:00:00Z",
        "2500-01-01T00:00:00Z", 0, 1, -1, 1_700_000_000_000_000_000,
        "0001-01-01T00:00:00+01:00", "9999-12-31T23:59:59-01:00",
        datetime(2026, 1, 1), datetime(2026, 1, 1, tzinfo=timezone.utc),
        pd.Timestamp("2026-01-01T00:00:00.123456789Z"),
    ]

    def legacy_timestamp(value):
        if cache_module._is_missing(value):
            return -1
        parsed = pd.to_datetime(value, utc=True, errors="coerce")
        return -1 if pd.isna(parsed) else int(parsed.value)

    for value in values:
        assert cache_module._parsed_timestamp_ns(value) == legacy_timestamp(value), repr(value)
    rng = random.Random(401)
    rows = [
        {"platform": rng.choice(["kalshi", "polymarket"]), "market_key": str(rng.randrange(12)),
         **{column: rng.choice(values) for column in cache_module._SNAPSHOT_FRESHNESS_TIMESTAMP_COLUMNS}}
        for _ in range(120)
    ]
    rng.shuffle(rows)
    frame = pd.DataFrame(rows)
    with monkeypatch.context() as context:
        context.setattr(cache_module, "_parsed_timestamp_ns", legacy_timestamp)
        expected_order = [cache_module._stable_json(row) for row in cache_module._sort_resolution_rows(rows)]
        expected_unique = [cache_module._stable_json(row)
                           for row in cache_module._unique_market_rows(frame, "market_key")]
    assert [cache_module._stable_json(row) for row in cache_module._sort_resolution_rows(rows)] == expected_order
    assert [cache_module._stable_json(row)
            for row in cache_module._unique_market_rows(frame, "market_key")] == expected_unique


class FakeClob:
    async def clob_market_info(self, condition_id: str, *, expiry=None) -> dict[str, Any]:
        return {}


class FakeKalshiClient:
    def __init__(self, payloads: dict[str, dict[str, Any]] | None = None) -> None:
        self.payloads = payloads or {}

    async def market(self, ticker: str, *, expiry=None) -> dict[str, Any]:
        return self.payloads.get(ticker, {"ticker": ticker})

    async def historical_market(self, ticker: str, *, expiry=None) -> dict[str, Any]:
        return {"ticker": ticker}


def _write_polymarket(path: Path, rows: list[dict[str, Any]]) -> None:
    pd.DataFrame(
        rows,
        columns=[
            "schema_version",
            "market_id",
            "question",
            "condition_id",
            "outcome_labels_json",
            "outcome_prices_json",
            "uma_resolution_status",
            "close_time",
            "updated_time",
        ],
    ).to_parquet(path, index=False)


def _write_kalshi(path: Path, rows: list[dict[str, Any]]) -> None:
    pd.DataFrame(
        rows,
        columns=[
            "schema_version",
            "exchange",
            "market_key",
            "question",
            "status",
            "result",
            "settlement_value_dollars",
            "settlement_ts",
            "close_time",
            "updated_time",
        ],
    ).to_parquet(path, index=False)


def _write_existing(output_dir: Path, rows: list[dict[str, Any]]) -> None:
    output_dir.mkdir(parents=True, exist_ok=True)
    pd.DataFrame(rows, columns=MARKET_RESOLUTION_COLUMNS).to_parquet(
        output_dir / "market_resolutions.parquet",
        index=False,
    )


def _resolution_row(
    *,
    platform: str,
    market_key: str,
    result: str = "yes",
    state: str = STATE_FINAL,
    confidence: str = CONFIDENCE_CANONICAL,
    resolver_version: str | None = RESOLVER_VERSION,
    canonical_source: str = "test",
    payouts_json: str = "[]",
    observed_at_utc: str = "2026-01-01T00:00:00+00:00",
) -> dict[str, Any]:
    return market_resolution_row(
        platform=platform,
        market_key=market_key,
        input_identifier=market_key,
        resolution_state=state,
        result_type=RESULT_TYPE_BINARY if state == STATE_FINAL else RESULT_TYPE_UNKNOWN,
        confidence=confidence,
        canonical_source=canonical_source,
        result=result,
        winner=result if state == STATE_FINAL else None,
        payouts_json=payouts_json,
        source_observations_json="[]",
        observed_at_utc=observed_at_utc,
        resolver_version=resolver_version,
    )


def _final_record(platform: str, market_key: str, result: str) -> ResolutionRecord:
    return ResolutionRecord(
        platform=platform,
        market_key=market_key,
        input_identifier=market_key,
        resolution_state=STATE_FINAL,
        result_type=RESULT_TYPE_BINARY,
        confidence=CONFIDENCE_CANONICAL,
        canonical_source="test_resolver",
        result=result,
        winner=result,
        observed_at_utc="2026-01-02T00:00:00+00:00",
    )


def _metadata_record(platform: str, market_key: str) -> ResolutionRecord:
    return ResolutionRecord(
        platform=platform,
        market_key=market_key,
        input_identifier=market_key,
        resolution_state=STATE_METADATA_ONLY,
        result_type=RESULT_TYPE_UNKNOWN,
        confidence=CONFIDENCE_METADATA_ONLY,
        observed_at_utc="2026-01-02T00:00:00+00:00",
    )


def _unavailable_record(platform: str, market_key: str) -> ResolutionRecord:
    return ResolutionRecord(
        platform=platform,
        market_key=market_key,
        input_identifier=market_key,
        resolution_state=STATE_UNAVAILABLE,
        result_type=RESULT_TYPE_UNKNOWN,
        confidence=CONFIDENCE_UNAVAILABLE,
        observed_at_utc="2026-01-02T00:00:00+00:00",
    )


@pytest.mark.asyncio
async def test_cache_reuse_is_universe_and_resolver_version_aware(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    polymarket_path = tmp_path / "polymarket.parquet"
    kalshi_path = tmp_path / "kalshi.parquet"
    matches_path = tmp_path / "matches.parquet"
    output_dir = tmp_path / "out"
    _write_polymarket(
        polymarket_path,
        [
            {"schema_version": "polymarket_market_snapshot.v1", "market_id": "pm-keep", "question": "Keep?"},
            {"schema_version": "polymarket_market_snapshot.v1", "market_id": "pm-v3", "question": "V3?"},
            {"schema_version": "polymarket_market_snapshot.v1", "market_id": "pm-old", "question": "Old?"},
            {"schema_version": "polymarket_market_snapshot.v1", "market_id": "pm-out", "question": "Out?"},
        ],
    )
    _write_kalshi(kalshi_path, [])
    pd.DataFrame(
        [
            {"polymarket_market_key": "pm-keep"},
            {"polymarket_market_key": "pm-v3"},
            {"polymarket_market_key": "pm-old"},
        ]
    ).to_parquet(matches_path, index=False)
    _write_existing(
        output_dir,
        [
            _resolution_row(
                platform="polymarket",
                market_key="pm-keep",
                result="yes",
                resolver_version="market_resolution_resolver.v2",
            ),
            # A later file row is older, and a newer v1 result is unsafe to reuse.
            _resolution_row(
                platform="polymarket", market_key="pm-keep", result="no",
                observed_at_utc="2025-12-31T00:00:00+00:00",
            ),
            _resolution_row(
                platform="polymarket", market_key="pm-keep", result="no",
                resolver_version="market_resolution_resolver.v1",
                observed_at_utc="2026-01-02T00:00:00+00:00",
            ),
            _resolution_row(platform="polymarket", market_key="pm-out", result="yes"),
            _resolution_row(platform="polymarket", market_key="pm-v3", result="no"),
            _resolution_row(
                platform="polymarket",
                market_key="pm-old",
                result="yes",
                resolver_version="market_resolution_resolver.v0",
            ),
        ],
    )
    calls: list[str] = []

    class FakePolymarketResolver:
        def __init__(self, **_: Any) -> None:
            pass

        async def resolve(self, market: PolymarketMarketRef, *, snapshot: dict[str, Any]) -> ResolutionRecord:
            market_key = market.market_id
            calls.append(market_key)
            return _final_record("polymarket", market_key, "no")

    monkeypatch.setattr(cache_module, "PolymarketResolutionResolver", FakePolymarketResolver)

    await cache_module.resolve_market_resolution_cache(
        polymarket_markets_path=polymarket_path,
        kalshi_markets_path=kalshi_path,
        matches_path=matches_path,
        output_dir=output_dir,
        gamma_client=FakeGamma(),
        clob_client=FakeClob(),
        kalshi_client=FakeKalshiClient(),
    )

    written = pd.read_parquet(output_dir / "market_resolutions.parquet")
    assert set(written["market_key"]) == {"pm-keep", "pm-old", "pm-v3", "pm-out"}
    assert calls == ["pm-old"]
    results = written.set_index("market_key")["result"].to_dict()
    assert results == {"pm-keep": "yes", "pm-old": "no", "pm-v3": "no", "pm-out": "yes"}
    versions = written.set_index("market_key")["resolver_version"].to_dict()
    assert versions["pm-keep"] == "market_resolution_resolver.v2"
    assert versions["pm-v3"] == RESOLVER_VERSION

    # Expanding the scope must still compare against the retained canonical row.
    await cache_module.resolve_market_resolution_cache(
        polymarket_markets_path=polymarket_path,
        kalshi_markets_path=kalshi_path,
        output_dir=output_dir,
        refresh=True,
        gamma_client=FakeGamma(),
        clob_client=FakeClob(),
        kalshi_client=FakeKalshiClient(),
    )
    expanded = pd.read_parquet(output_dir / "market_resolutions.parquet").set_index("market_key")
    assert expanded.loc["pm-out", "resolution_state"] == STATE_INCONSISTENT
    assert expanded.loc["pm-out", "error_type"] == "MarketResolutionCacheConflict"


@pytest.mark.asyncio
async def test_cache_migrates_unsafe_v1_polymarket_final_to_corrected_metadata_only(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    polymarket_path = tmp_path / "polymarket.parquet"
    kalshi_path = tmp_path / "kalshi.parquet"
    output_dir = tmp_path / "out"
    _write_polymarket(
        polymarket_path,
        [
            {
                "schema_version": "polymarket_market_snapshot.v1",
                "market_id": "pm-bad",
                "question": "Bad old final?",
            }
        ],
    )
    _write_kalshi(kalshi_path, [])
    _write_existing(
        output_dir,
        [
            _resolution_row(
                platform="polymarket",
                market_key="pm-bad",
                result="yes",
                resolver_version="market_resolution_resolver.v1",
            )
        ],
    )
    calls: list[str] = []

    class FakePolymarketResolver:
        def __init__(self, **_: Any) -> None:
            pass

        async def resolve(self, market: PolymarketMarketRef, *, snapshot: dict[str, Any]) -> ResolutionRecord:
            market_key = market.market_id
            calls.append(market_key)
            return _metadata_record("polymarket", market_key)

    monkeypatch.setattr(cache_module, "PolymarketResolutionResolver", FakePolymarketResolver)

    await cache_module.resolve_market_resolution_cache(
        polymarket_markets_path=polymarket_path,
        kalshi_markets_path=kalshi_path,
        output_dir=output_dir,
        gamma_client=FakeGamma(),
        clob_client=FakeClob(),
        kalshi_client=FakeKalshiClient(),
    )

    [row] = pd.read_parquet(output_dir / "market_resolutions.parquet").to_dict("records")
    assert calls == ["pm-bad"]
    assert row["resolver_version"] == RESOLVER_VERSION
    assert row["resolution_state"] == STATE_METADATA_ONLY
    assert row["confidence"] == CONFIDENCE_METADATA_ONLY
    assert row["result"] is None
    assert row["winner"] is None


@pytest.mark.asyncio
async def test_cache_refresh_migrates_unsafe_v1_kalshi_final_to_unavailable(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    polymarket_path = tmp_path / "polymarket.parquet"
    kalshi_path = tmp_path / "kalshi.parquet"
    output_dir = tmp_path / "out"
    _write_polymarket(polymarket_path, [])
    _write_kalshi(
        kalshi_path,
        [
            {
                "schema_version": "kalshi_market_snapshot.v1",
                "exchange": "kalshi",
                "market_key": "KXBAD",
                "question": "Bad old final?",
            }
        ],
    )
    _write_existing(
        output_dir,
        [
            _resolution_row(
                platform="kalshi",
                market_key="KXBAD",
                result="yes",
                resolver_version="market_resolution_resolver.v1",
            )
        ],
    )

    class FakeKalshiResolver:
        def __init__(self, client: Any | None = None) -> None:
            pass

        async def resolve(self, market: KalshiMarketRef, *, snapshot: dict[str, Any]) -> ResolutionRecord:
            market_key = market.ticker
            return _unavailable_record("kalshi", market_key)

    monkeypatch.setattr(cache_module, "KalshiResolutionResolver", FakeKalshiResolver)

    await cache_module.resolve_market_resolution_cache(
        polymarket_markets_path=polymarket_path,
        kalshi_markets_path=kalshi_path,
        output_dir=output_dir,
        refresh=True,
        gamma_client=FakeGamma(),
        clob_client=FakeClob(),
        kalshi_client=FakeKalshiClient(),
    )

    [row] = pd.read_parquet(output_dir / "market_resolutions.parquet").to_dict("records")
    assert row["resolver_version"] == RESOLVER_VERSION
    assert row["resolution_state"] == STATE_UNAVAILABLE
    assert row["confidence"] == CONFIDENCE_UNAVAILABLE
    assert row["result"] is None
    assert row["winner"] is None


@pytest.mark.asyncio
async def test_cache_migrates_unsafe_v1_conflicting_canonical_to_inconsistent(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    polymarket_path = tmp_path / "polymarket.parquet"
    kalshi_path = tmp_path / "kalshi.parquet"
    output_dir = tmp_path / "out"
    _write_polymarket(polymarket_path, [])
    _write_kalshi(
        kalshi_path,
        [
            {
                "schema_version": "kalshi_market_snapshot.v1",
                "exchange": "kalshi",
                "market_key": "KXCONFLICT",
                "question": "Conflict?",
            }
        ],
    )
    _write_existing(
        output_dir,
        [
            # Only the newer legacy observation conflicts with the fresh result.
            _resolution_row(
                platform="kalshi", market_key="KXCONFLICT", result="no",
                resolver_version="market_resolution_resolver.v1",
                observed_at_utc="2025-12-31T00:00:00+00:00",
            ),
            _resolution_row(
                platform="kalshi",
                market_key="KXCONFLICT",
                result="yes",
                resolver_version="market_resolution_resolver.v1",
            ),
        ],
    )

    class FakeKalshiResolver:
        def __init__(self, client: Any | None = None) -> None:
            pass

        async def resolve(self, market: KalshiMarketRef, *, snapshot: dict[str, Any]) -> ResolutionRecord:
            market_key = market.ticker
            return _final_record("kalshi", market_key, "no")

    monkeypatch.setattr(cache_module, "KalshiResolutionResolver", FakeKalshiResolver)

    await cache_module.resolve_market_resolution_cache(
        polymarket_markets_path=polymarket_path,
        kalshi_markets_path=kalshi_path,
        output_dir=output_dir,
        gamma_client=FakeGamma(),
        clob_client=FakeClob(),
        kalshi_client=FakeKalshiClient(),
    )

    [row] = pd.read_parquet(output_dir / "market_resolutions.parquet").to_dict("records")
    assert row["resolver_version"] == RESOLVER_VERSION
    assert row["resolution_state"] == STATE_INCONSISTENT
    assert row["confidence"] == CONFIDENCE_INCONSISTENT
    assert row["error_type"] == "MarketResolutionCacheConflict"
    assert "yes" in row["error_message"]
    assert "no" in row["error_message"]


def test_cache_carry_forward_observations_are_deduped_and_bounded() -> None:
    existing = _resolution_row(platform="kalshi", market_key="KXOBS", result="yes")
    existing["source_observations_json"] = [
        {"source": f"source-{index}", "confidence": CONFIDENCE_UNAVAILABLE}
        for index in range(40)
    ]
    attempted = _resolution_row(
        platform="kalshi",
        market_key="KXOBS",
        state=STATE_UNAVAILABLE,
        confidence=CONFIDENCE_UNAVAILABLE,
    )
    attempted["source_observations_json"] = [
        {"source": "source-39", "confidence": CONFIDENCE_UNAVAILABLE},
        {"source": "new-source", "confidence": CONFIDENCE_UNAVAILABLE},
    ]

    carried = cache_module._carry_forward_final(existing, attempted)
    observations = carried["source_observations_json"]

    assert len(observations) == 32
    assert observations[-1]["source"] == "new-source"
    assert "source-0" not in {observation["source"] for observation in observations}
    assert len({cache_module._stable_json(observation) for observation in observations}) == 32


@pytest.mark.parametrize("verified", [False, True])
def test_weak_refreshes_preserve_retained_payout_label_mappings(verified: bool) -> None:
    def mapping(source: str) -> dict[str, Any]:
        return {
            "source": source,
            "confidence": CONFIDENCE_METADATA_ONLY,
            "evidence": {
                "outcome_labels": [
                    {"outcome_index": 0, "outcome": "yes"},
                    {"outcome_index": 1, "outcome": "no"},
                ],
                "status": "success",
            },
        }

    mappings = [mapping("polymarket_default_binary_labels")]
    if verified:
        mappings.append(mapping("polymarket_snapshot"))
    existing = _resolution_row(
        platform="polymarket", market_key="pm-assumed", canonical_source="polygon_ctf",
        payouts_json='[{"outcome":"yes","payout":"1"},{"outcome":"no","payout":"0"}]',
    )
    existing["source_observations_json"] = mappings
    carried = existing
    # Failed RPC refreshes do not repeat the canonical row's mapping evidence.
    for index in range(64):
        attempted = _unavailable_record("polymarket", "pm-assumed").to_row()
        attempted["source_observations_json"] = [
            {"source": "polygon_ctf", "confidence": CONFIDENCE_UNAVAILABLE,
             "observed_at_utc": f"attempt-{index}", "error_type": "EvmRpcError"},
        ]
        carried = cache_module._carry_forward_final(carried, attempted)
        observations = carried["source_observations_json"]
        assert all(item in observations for item in mappings)
        assert len(observations) <= 32
        assert observations[-1] == attempted["source_observations_json"][0]
        assert carried["payouts_json"] == existing["payouts_json"]
        assert carried["resolver_version"] == existing["resolver_version"]

        label = resolution_training_label(carried)
        assert label.terminal_label == "yes"
        assert label.binary_yes == 1
        assert label.exclusion_reason == (None if verified else "outcome_mapping_assumed")
        assert label.quality == ("canonical_binary" if verified else "unavailable")
        assert is_authoritative_final_resolution(carried) is verified

    assert len(observations) == 32
    assert not any(item.get("observed_at_utc") == "attempt-0" for item in observations)


@pytest.mark.parametrize("verified", [False, True])
def test_overfull_final_preserves_policy_evidence_beyond_mapping_cap(verified: bool) -> None:
    existing = _resolution_row(
        platform="polymarket", market_key="pm-overfull", canonical_source="polygon_ctf",
        payouts_json='[{"outcome":"yes","payout":"1"},{"outcome":"no","payout":"0"}]',
    )
    noise = [{"source": "polymarket_snapshot", "observed_at_utc": str(index),
              "evidence": {"outcome_labels": [{"outcome": "over"}, {"outcome": "under"}]}}
             for index in range(32)]
    mapping = {"evidence": {"outcome_labels": [{"outcome": "yes"}, {"outcome": "no"}]}}
    default = {**mapping, "source": "polymarket_default_binary_labels"}
    explicit = {**mapping, "source": "polymarket_snapshot"}
    existing["source_observations_json"] = [*noise, default, *([explicit] if verified else [])]
    attempted = _unavailable_record("polymarket", "pm-overfull").to_row()
    latest = {"source": "polygon_ctf", "error_type": "EvmRpcError", "observed_at_utc": "latest"}
    attempted["source_observations_json"] = [latest]
    carried = cache_module._carry_forward_final(existing, attempted)
    assert default in carried["source_observations_json"]
    if verified:
        assert explicit in carried["source_observations_json"]
    assert carried["source_observations_json"][-1] == latest
    assert len(carried["source_observations_json"]) == 32
    assert is_authoritative_final_resolution(carried) is verified


def test_conflict_refresh_keeps_recent_diagnostics_with_many_timestamped_mappings() -> None:
    existing = _resolution_row(platform="polymarket", market_key="pm-conflict")
    existing.update(resolution_state=STATE_INCONSISTENT, confidence=CONFIDENCE_INCONSISTENT,
                    error_type="MarketResolutionCacheConflict")
    for index in range(64):
        attempted = _resolution_row(platform="polymarket", market_key="pm-conflict")
        attempted["source_observations_json"] = [
            {"source": "polymarket_snapshot", "observed_at_utc": f"mapping-{index}",
             "evidence": {"outcome_labels": [{"outcome": "yes"}, {"outcome": "no"}]}},
            {"source": "polygon_ctf", "observed_at_utc": f"payout-{index}"},
        ]
        existing = cache_module._carry_forward_final(existing, attempted)
        assert existing["source_observations_json"][-1] == attempted["source_observations_json"][-1]
        assert len(existing["source_observations_json"]) <= 32
    failed = _unavailable_record("polymarket", "pm-conflict").to_row()
    failed["source_observations_json"] = [{"source": "polygon_ctf", "error_type": "EvmRpcError"}]
    carried = cache_module._carry_forward_final(existing, failed)
    assert carried["source_observations_json"][-1] == failed["source_observations_json"][0]
    assert carried["resolution_state"] == STATE_INCONSISTENT


@pytest.mark.asyncio
async def test_cache_duplicate_snapshots_choose_latest_timestamp(tmp_path: Path) -> None:
    polymarket_path = tmp_path / "polymarket.parquet"
    kalshi_path = tmp_path / "kalshi.parquet"
    output_dir = tmp_path / "out"
    _write_polymarket(polymarket_path, [])
    _write_kalshi(
        kalshi_path,
        [
            {
                "schema_version": "kalshi_market_snapshot.v1",
                "exchange": "kalshi",
                "market_key": "KXDUP",
                "question": "Duplicate?",
                "status": "settled",
                "settlement_value_dollars": "1",
                "settlement_ts": "2026-01-02T00:00:00Z",
                "updated_time": "2026-01-02T00:00:00Z",
            },
            {
                "schema_version": "kalshi_market_snapshot.v1",
                "exchange": "kalshi",
                "market_key": "KXDUP",
                "question": "Duplicate?",
                "status": "open",
                "updated_time": "2026-01-01T00:00:00Z",
            },
        ],
    )

    await cache_module.resolve_market_resolution_cache(
        polymarket_markets_path=polymarket_path,
        kalshi_markets_path=kalshi_path,
        output_dir=output_dir,
        gamma_client=FakeGamma(),
        clob_client=FakeClob(),
        kalshi_client=FakeKalshiClient(),
    )

    written = pd.read_parquet(output_dir / "market_resolutions.parquet")
    assert written.to_dict("records")[0]["market_key"] == "KXDUP"
    assert written.to_dict("records")[0]["resolution_state"] == STATE_METADATA_ONLY
    assert written.to_dict("records")[0]["confidence"] == CONFIDENCE_METADATA_ONLY
    assert written.to_dict("records")[0]["result"] == "yes"


@pytest.mark.asyncio
async def test_cache_duplicate_snapshots_do_not_use_close_time_as_freshness(
    tmp_path: Path,
) -> None:
    polymarket_path = tmp_path / "polymarket.parquet"
    kalshi_path = tmp_path / "kalshi.parquet"
    output_dir = tmp_path / "out"
    _write_polymarket(polymarket_path, [])
    _write_kalshi(
        kalshi_path,
        [
            {
                "schema_version": "kalshi_market_snapshot.v1",
                "exchange": "kalshi",
                "market_key": "KXDUP",
                "question": "Duplicate?",
                "status": "open",
                "close_time": "2030-01-01T00:00:00Z",
                "updated_time": "2026-01-01T00:00:00Z",
            },
            {
                "schema_version": "kalshi_market_snapshot.v1",
                "exchange": "kalshi",
                "market_key": "KXDUP",
                "question": "Duplicate?",
                "status": "settled",
                "settlement_value_dollars": "1",
                "settlement_ts": "2026-01-02T00:00:00Z",
                "close_time": "2026-01-01T00:00:00Z",
                "updated_time": "2026-01-02T00:00:00Z",
            },
        ],
    )

    await cache_module.resolve_market_resolution_cache(
        polymarket_markets_path=polymarket_path,
        kalshi_markets_path=kalshi_path,
        output_dir=output_dir,
        gamma_client=FakeGamma(),
        clob_client=FakeClob(),
        kalshi_client=FakeKalshiClient(),
    )

    written = pd.read_parquet(output_dir / "market_resolutions.parquet")
    row = written.to_dict("records")[0]
    assert row["market_key"] == "KXDUP"
    assert row["resolution_state"] == STATE_METADATA_ONLY
    assert row["confidence"] == CONFIDENCE_METADATA_ONLY
    assert row["result"] == "yes"


def test_cache_duplicate_snapshot_tie_breaker_ignores_close_time_without_freshness() -> None:
    rows = [
        {
            "market_key": "KXDUP",
            "question": "Duplicate?",
            "status": "open",
            "close_time": "2030-01-01T00:00:00Z",
            "payload_marker": "future-close",
        },
        {
            "market_key": "KXDUP",
            "question": "Duplicate?",
            "status": "settled",
            "close_time": "2026-01-01T00:00:00Z",
            "payload_marker": "stable-json-winner",
        },
    ]

    selected = cache_module._unique_market_rows(pd.DataFrame(rows), "market_key")
    swapped_close_times = [dict(rows[0], close_time=rows[1]["close_time"]), dict(rows[1], close_time=rows[0]["close_time"])]
    selected_after_close_time_swap = cache_module._unique_market_rows(
        pd.DataFrame(swapped_close_times),
        "market_key",
    )

    assert selected == [rows[1]]
    assert selected_after_close_time_swap == [swapped_close_times[1]]


@pytest.mark.asyncio
async def test_cache_duplicate_polymarket_snapshots_do_not_use_close_time_as_freshness(
    tmp_path: Path,
) -> None:
    polymarket_path = tmp_path / "polymarket.parquet"
    kalshi_path = tmp_path / "kalshi.parquet"
    output_dir = tmp_path / "out"
    _write_polymarket(
        polymarket_path,
        [
            {
                "schema_version": "polymarket_market_snapshot.v1",
                "market_id": "pm-dup",
                "question": "Duplicate?",
                "condition_id": "0xabc",
                "outcome_labels_json": ["yes", "no"],
                "status": "open",
                "close_time": "2030-01-01T00:00:00Z",
                "updated_time": "2026-01-01T00:00:00Z",
            },
            {
                "schema_version": "polymarket_market_snapshot.v1",
                "market_id": "pm-dup",
                "question": "Duplicate?",
                "condition_id": "0xabc",
                "outcome_labels_json": ["yes", "no"],
                "outcome_prices_json": ["1", "0"],
                "uma_resolution_status": "resolved",
                "close_time": "2026-01-01T00:00:00Z",
                "updated_time": "2026-01-02T00:00:00Z",
            },
        ],
    )
    _write_kalshi(kalshi_path, [])

    await cache_module.resolve_market_resolution_cache(
        polymarket_markets_path=polymarket_path,
        kalshi_markets_path=kalshi_path,
        output_dir=output_dir,
        gamma_client=FakeGamma(),
        clob_client=FakeClob(),
        kalshi_client=FakeKalshiClient(),
    )

    written = pd.read_parquet(output_dir / "market_resolutions.parquet")
    row = written.to_dict("records")[0]
    assert row["platform"] == "polymarket"
    assert row["market_key"] == "pm-dup"
    assert row["resolution_state"] == STATE_METADATA_ONLY
    assert row["confidence"] == CONFIDENCE_METADATA_ONLY
    assert row["result"] is None


@pytest.mark.asyncio
@pytest.mark.parametrize("labels", [["Yes", "No"], ["No", "Yes"]])
@pytest.mark.parametrize("changed_vector", [False, True])
@pytest.mark.parametrize("timeout_first", [False, True])
async def test_cache_refresh_with_missing_gamma_labels(
    tmp_path: Path, labels: list[str], changed_vector: bool, timeout_first: bool,
) -> None:
    class Gamma:
        timeout = False

        async def market(self, market_id, *, expiry):
            if self.timeout:
                raise httpx.ReadTimeout("Gamma timed out")
            return {"id": market_id, "outcomes": labels}

    class Ctf:
        vector = [1, 0]

        async def ensure_polygon(self, *, expiry):
            pass

        async def payout_vector(self, condition_id, outcome_count, *, expiry):
            return 1, self.vector

    gamma, ctf = Gamma(), Ctf()
    poly, kalshi = tmp_path / "poly.parquet", tmp_path / "kalshi.parquet"
    _write_polymarket(poly, [{"market_id": "123", "condition_id": "0xabc"}])
    _write_kalshi(kalshi, [])

    async def refresh() -> dict[str, Any]:
        summary = await cache_module.resolve_market_resolution_cache(
            polymarket_markets_path=poly, kalshi_markets_path=kalshi, output_dir=tmp_path,
            gamma_client=gamma, clob_client=FakeClob(), ctf_client=ctf, refresh=True,
            kalshi_client=FakeKalshiClient(),
        )
        return pd.read_parquet(summary["output_path"]).to_dict("records")[0]

    gamma.timeout = timeout_first
    previous = await refresh()
    assert is_authoritative_final_resolution(previous) is not timeout_first
    gamma.timeout = not timeout_first
    if changed_vector:
        ctf.vector = [0, 1]
    refreshed = await refresh()
    if gamma.timeout:
        assert any(obs.get("error_type") == "ReadTimeout"
                   for obs in json.loads(refreshed["source_observations_json"]))
    if changed_vector:
        assert refreshed["error_type"] == "MarketResolutionCacheConflict"
        assert not is_authoritative_final_resolution(refreshed)
    else:
        assert refreshed["winner"] == labels[0].lower()
        assert [p["outcome"] for p in json.loads(refreshed["payouts_json"])] == [
            label.lower() for label in labels
        ]
        assert is_authoritative_final_resolution(refreshed)


@pytest.mark.asyncio
@pytest.mark.parametrize("with_legacy", [False, True], ids=["current", "current-and-v1"])
async def test_cache_refresh_carries_current_final_over_weak_downgrade(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    with_legacy: bool,
) -> None:
    retained_payouts = '[{"outcome":"yes","payout":"1"},{"outcome":"no","payout":"0"}]'
    polymarket_path = tmp_path / "polymarket.parquet"
    kalshi_path = tmp_path / "kalshi.parquet"
    output_dir = tmp_path / "out"
    _write_polymarket(polymarket_path, [])
    _write_kalshi(
        kalshi_path,
        [
            {
                "schema_version": "kalshi_market_snapshot.v1",
                "exchange": "kalshi",
                "market_key": "KXFINAL",
                "question": "Final?",
            }
        ],
    )
    saved = [
        _resolution_row(
            platform="kalshi",
            market_key="KXFINAL",
            result="yes",
            resolver_version="market_resolution_resolver.v2",
            canonical_source="kalshi_rest",
            payouts_json=retained_payouts,
        )
    ]
    if with_legacy:
        # A newer v1 observation cannot undo the selected v2 payout.
        saved.append(
            _resolution_row(
                platform="kalshi", market_key="KXFINAL", result="no",
                resolver_version="market_resolution_resolver.v1",
                observed_at_utc="2026-01-01T12:00:00+00:00",
            )
        )
    _write_existing(output_dir, saved)

    class FakeKalshiResolver:
        def __init__(self, client: Any | None = None) -> None:
            pass

        async def resolve(self, market: KalshiMarketRef, *, snapshot: dict[str, Any]) -> ResolutionRecord:
            market_key = market.ticker
            return ResolutionRecord(
                platform="kalshi",
                market_key=market_key,
                input_identifier=market_key,
                resolution_state=STATE_OPEN,
                confidence=CONFIDENCE_UNAVAILABLE,
                observed_at_utc="2026-01-02T00:00:00+00:00",
            )

    monkeypatch.setattr(cache_module, "KalshiResolutionResolver", FakeKalshiResolver)

    await cache_module.resolve_market_resolution_cache(
        polymarket_markets_path=polymarket_path,
        kalshi_markets_path=kalshi_path,
        output_dir=output_dir,
        refresh=True,
        gamma_client=FakeGamma(),
        clob_client=FakeClob(),
        kalshi_client=FakeKalshiClient(),
    )

    [row] = pd.read_parquet(output_dir / "market_resolutions.parquet").to_dict("records")
    assert row["resolution_state"] == STATE_FINAL
    assert row["confidence"] == CONFIDENCE_CANONICAL
    assert row["result"] == "yes"
    assert row["canonical_source"] == "kalshi_rest"
    assert row["payouts_json"] == retained_payouts
    assert row["resolver_version"] == "market_resolution_resolver.v2"


@pytest.mark.asyncio
async def test_cache_refresh_carries_canonical_final_over_platform_confirmed_final(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    polymarket_path = tmp_path / "polymarket.parquet"
    kalshi_path = tmp_path / "kalshi.parquet"
    output_dir = tmp_path / "out"
    _write_polymarket(
        polymarket_path,
        [
            {
                "schema_version": "polymarket_market_snapshot.v1",
                "market_id": "pm-final",
                "question": "Final?",
            }
        ],
    )
    _write_kalshi(kalshi_path, [])
    _write_existing(
        output_dir,
        [_resolution_row(platform="polymarket", market_key="pm-final", result="yes")],
    )

    class FakePolymarketResolver:
        def __init__(self, **_: Any) -> None:
            pass

        async def resolve(self, market: PolymarketMarketRef, *, snapshot: dict[str, Any]) -> ResolutionRecord:
            market_key = market.market_id
            return ResolutionRecord(
                platform="polymarket",
                market_key=market_key,
                input_identifier=market_key,
                resolution_state=STATE_FINAL,
                result_type=RESULT_TYPE_BINARY,
                confidence=CONFIDENCE_PLATFORM_CONFIRMED,
                canonical_source="polymarket_clob",
                result="no",
                winner="no",
                observed_at_utc="2026-01-02T00:00:00+00:00",
            )

    monkeypatch.setattr(cache_module, "PolymarketResolutionResolver", FakePolymarketResolver)

    await cache_module.resolve_market_resolution_cache(
        polymarket_markets_path=polymarket_path,
        kalshi_markets_path=kalshi_path,
        output_dir=output_dir,
        refresh=True,
        gamma_client=FakeGamma(),
        clob_client=FakeClob(),
        kalshi_client=FakeKalshiClient(),
    )

    [row] = pd.read_parquet(output_dir / "market_resolutions.parquet").to_dict("records")
    assert row["resolution_state"] == STATE_FINAL
    assert row["confidence"] == CONFIDENCE_CANONICAL
    assert row["result"] == "yes"


@pytest.mark.asyncio
async def test_cache_refresh_marks_conflicting_canonical_finals_inconsistent(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    polymarket_path = tmp_path / "polymarket.parquet"
    kalshi_path = tmp_path / "kalshi.parquet"
    output_dir = tmp_path / "out"
    _write_polymarket(polymarket_path, [])
    _write_kalshi(
        kalshi_path,
        [
            {
                "schema_version": "kalshi_market_snapshot.v1",
                "exchange": "kalshi",
                "market_key": "KXCONFLICT",
                "question": "Conflict?",
            }
        ],
    )
    _write_existing(
        output_dir,
        [
            _resolution_row(
                platform="kalshi",
                market_key="KXCONFLICT",
                result="yes",
                resolver_version="market_resolution_resolver.v2",
            )
        ],
    )

    class FakeKalshiResolver:
        def __init__(self, client: Any | None = None) -> None:
            pass

        async def resolve(self, market: KalshiMarketRef, *, snapshot: dict[str, Any]) -> ResolutionRecord:
            market_key = market.ticker
            return _final_record("kalshi", market_key, "no")

    monkeypatch.setattr(cache_module, "KalshiResolutionResolver", FakeKalshiResolver)

    await cache_module.resolve_market_resolution_cache(
        polymarket_markets_path=polymarket_path,
        kalshi_markets_path=kalshi_path,
        output_dir=output_dir,
        refresh=True,
        gamma_client=FakeGamma(),
        clob_client=FakeClob(),
        kalshi_client=FakeKalshiClient(),
    )

    [row] = pd.read_parquet(output_dir / "market_resolutions.parquet").to_dict("records")
    assert row["resolution_state"] == STATE_INCONSISTENT
    assert row["confidence"] == CONFIDENCE_INCONSISTENT
    assert row["error_type"] == "MarketResolutionCacheConflict"
    assert row["resolver_version"] == RESOLVER_VERSION
    assert "yes" in row["error_message"]
    assert "no" in row["error_message"]


@pytest.mark.asyncio
async def test_cache_refresh_accepts_matching_canonical_terminal_forms(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    polymarket_path = tmp_path / "polymarket.parquet"
    kalshi_path = tmp_path / "kalshi.parquet"
    output_dir = tmp_path / "out"
    _write_polymarket(polymarket_path, [])
    _write_kalshi(
        kalshi_path,
        [
            {
                "schema_version": "kalshi_market_snapshot.v1",
                "exchange": "kalshi",
                "market_key": "KXMATCH",
                "question": "Match?",
            }
        ],
    )
    existing = _resolution_row(platform="kalshi", market_key="KXMATCH", result="yes")
    existing["winner"] = None
    _write_existing(output_dir, [existing])

    class FakeKalshiResolver:
        def __init__(self, client: Any | None = None) -> None:
            pass

        async def resolve(self, market: KalshiMarketRef, *, snapshot: dict[str, Any]) -> ResolutionRecord:
            market_key = market.ticker
            return _final_record("kalshi", market_key, "yes")

    monkeypatch.setattr(cache_module, "KalshiResolutionResolver", FakeKalshiResolver)

    await cache_module.resolve_market_resolution_cache(
        polymarket_markets_path=polymarket_path,
        kalshi_markets_path=kalshi_path,
        output_dir=output_dir,
        refresh=True,
        gamma_client=FakeGamma(),
        clob_client=FakeClob(),
        kalshi_client=FakeKalshiClient(),
    )

    [row] = pd.read_parquet(output_dir / "market_resolutions.parquet").to_dict("records")
    assert row["resolution_state"] == STATE_FINAL
    assert row["confidence"] == CONFIDENCE_CANONICAL
    assert row["result"] == "yes"
    assert pd.isna(row["error_type"])


@pytest.mark.asyncio
async def test_cache_refresh_accepts_equivalent_zero_scalar_terminals(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    polymarket_path = tmp_path / "polymarket.parquet"
    kalshi_path = tmp_path / "kalshi.parquet"
    output_dir = tmp_path / "out"
    _write_polymarket(polymarket_path, [])
    _write_kalshi(
        kalshi_path,
        [
            {
                "schema_version": "kalshi_market_snapshot.v1",
                "exchange": "kalshi",
                "market_key": "KXZERO",
                "question": "Zero?",
            }
        ],
    )
    existing = _resolution_row(platform="kalshi", market_key="KXZERO", result="0")
    existing["winner"] = None
    existing["result_type"] = RESULT_TYPE_SCALAR
    existing["settlement_value_dollars"] = "0"
    existing["payouts_json"] = [{"outcome": "scalar", "payout": "0"}]
    _write_existing(output_dir, [existing])

    class FakeKalshiResolver:
        def __init__(self, client: Any | None = None) -> None:
            pass

        async def resolve(self, market: KalshiMarketRef, *, snapshot: dict[str, Any]) -> ResolutionRecord:
            market_key = market.ticker
            return ResolutionRecord(
                platform="kalshi",
                market_key=market_key,
                input_identifier=market_key,
                resolution_state=STATE_FINAL,
                result_type=RESULT_TYPE_SCALAR,
                confidence=CONFIDENCE_CANONICAL,
                canonical_source="test_resolver",
                result="0.0",
                settlement_value_dollars="0.0",
                payouts=[Payout(outcome="scalar", payout="0.0")],
                observed_at_utc="2026-01-02T00:00:00+00:00",
            )

    monkeypatch.setattr(cache_module, "KalshiResolutionResolver", FakeKalshiResolver)

    await cache_module.resolve_market_resolution_cache(
        polymarket_markets_path=polymarket_path,
        kalshi_markets_path=kalshi_path,
        output_dir=output_dir,
        refresh=True,
        gamma_client=FakeGamma(),
        clob_client=FakeClob(),
        kalshi_client=FakeKalshiClient(),
    )

    [row] = pd.read_parquet(output_dir / "market_resolutions.parquet").to_dict("records")
    assert row["resolution_state"] == STATE_FINAL
    assert row["confidence"] == CONFIDENCE_CANONICAL
    assert row["settlement_value_dollars"] == "0.0"
    assert pd.isna(row["error_type"])


@pytest.mark.asyncio
@pytest.mark.parametrize("refresh_state", [STATE_FINAL, STATE_DISPUTED, STATE_INCONSISTENT])
async def test_cache_refresh_preserves_existing_cache_conflict(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    refresh_state: str,
) -> None:
    polymarket_path = tmp_path / "polymarket.parquet"
    kalshi_path = tmp_path / "kalshi.parquet"
    output_dir = tmp_path / "out"
    _write_polymarket(polymarket_path, [])
    _write_kalshi(
        kalshi_path,
        [
            {
                "schema_version": "kalshi_market_snapshot.v1",
                "exchange": "kalshi",
                "market_key": "KXCONFLICT",
                "question": "Conflict?",
            }
        ],
    )
    _write_existing(
        output_dir,
        [
            {
                **_resolution_row(
                    platform="kalshi",
                    market_key="KXCONFLICT",
                    state=STATE_INCONSISTENT,
                    confidence=CONFIDENCE_INCONSISTENT,
                ),
                "error_type": "MarketResolutionCacheConflict",
                "error_message": "Existing canonical result yes conflicts with refreshed canonical result no",
                "resolver_version": "market_resolution_resolver.v2",
            }
        ],
    )

    class FakeKalshiResolver:
        def __init__(self, client: Any | None = None) -> None:
            pass

        async def resolve(self, market: KalshiMarketRef, *, snapshot: dict[str, Any]) -> ResolutionRecord:
            market_key = market.ticker
            return replace(
                _final_record("kalshi", market_key, "no"),
                resolution_state=refresh_state,
                confidence=(CONFIDENCE_CANONICAL if refresh_state == STATE_FINAL
                            else CONFIDENCE_INCONSISTENT),
                source_observations=[SourceObservation(
                    source=f"refresh:{refresh_state}", confidence=CONFIDENCE_INCONSISTENT,
                )],
            )

    monkeypatch.setattr(cache_module, "KalshiResolutionResolver", FakeKalshiResolver)

    before = pd.read_parquet(output_dir / "market_resolutions.parquet")
    await cache_module.resolve_market_resolution_cache(
        polymarket_markets_path=polymarket_path,
        kalshi_markets_path=kalshi_path,
        output_dir=output_dir,
        max_markets=0,
        gamma_client=FakeGamma(),
        clob_client=FakeClob(),
        kalshi_client=FakeKalshiClient(),
    )
    pd.testing.assert_frame_equal(
        pd.read_parquet(output_dir / "market_resolutions.parquet"), before,
        check_dtype=False,
    )

    await cache_module.resolve_market_resolution_cache(
        polymarket_markets_path=polymarket_path,
        kalshi_markets_path=kalshi_path,
        output_dir=output_dir,
        refresh=True,
        gamma_client=FakeGamma(),
        clob_client=FakeClob(),
        kalshi_client=FakeKalshiClient(),
    )

    [row] = pd.read_parquet(output_dir / "market_resolutions.parquet").to_dict("records")
    assert row["resolution_state"] == STATE_INCONSISTENT
    assert row["confidence"] == CONFIDENCE_INCONSISTENT
    assert row["error_type"] == "MarketResolutionCacheConflict"
    assert row["resolver_version"] == "market_resolution_resolver.v2"
    assert any(
        item["source"] == f"refresh:{refresh_state}"
        for item in cache_module._decode_observations(row["source_observations_json"])
    )

    # The conflict must survive a disk reload and a subsequent clean final.
    refresh_state = STATE_FINAL
    await cache_module.resolve_market_resolution_cache(
        polymarket_markets_path=polymarket_path,
        kalshi_markets_path=kalshi_path,
        output_dir=output_dir,
        refresh=True,
        gamma_client=FakeGamma(),
        clob_client=FakeClob(),
        kalshi_client=FakeKalshiClient(),
    )
    [reloaded] = pd.read_parquet(output_dir / "market_resolutions.parquet").to_dict("records")
    assert reloaded["error_type"] == "MarketResolutionCacheConflict"
    assert reloaded["resolution_state"] == STATE_INCONSISTENT


@pytest.mark.asyncio
async def test_cache_resolver_failure_isolated_to_market(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    polymarket_path = tmp_path / "polymarket.parquet"
    kalshi_path = tmp_path / "kalshi.parquet"
    output_dir = tmp_path / "out"
    _write_polymarket(polymarket_path, [])
    _write_kalshi(
        kalshi_path,
        [
            {
                "schema_version": "kalshi_market_snapshot.v1",
                "exchange": "kalshi",
                "market_key": "KXFAIL",
                "question": "Fail?",
            },
            {
                "schema_version": "kalshi_market_snapshot.v1",
                "exchange": "kalshi",
                "market_key": "KXOK",
                "question": "Ok?",
            },
        ],
    )

    class FakeKalshiResolver:
        def __init__(self, client: Any | None = None) -> None:
            pass

        async def resolve(self, market: KalshiMarketRef, *, snapshot: dict[str, Any]) -> ResolutionRecord:
            market_key = market.ticker
            if market_key == "KXFAIL":
                raise RuntimeError("SECRET-CACHE-FAILURE-MARKER")
            return _final_record("kalshi", market_key, "yes")

    monkeypatch.setattr(cache_module, "KalshiResolutionResolver", FakeKalshiResolver)

    summary = await cache_module.resolve_market_resolution_cache(
        polymarket_markets_path=polymarket_path,
        kalshi_markets_path=kalshi_path,
        output_dir=output_dir,
        gamma_client=FakeGamma(),
        clob_client=FakeClob(),
        kalshi_client=FakeKalshiClient(),
    )

    written = pd.read_parquet(output_dir / "market_resolutions.parquet").set_index("market_key")
    assert summary["row_count"] == 2
    assert written.loc["KXOK", "resolution_state"] == STATE_FINAL
    assert written.loc["KXFAIL", "resolution_state"] == "unavailable"
    assert written.loc["KXFAIL", "error_type"] == "RuntimeError"
    assert written.loc["KXFAIL", "error_message"] == "kalshi failed (RuntimeError)"
    assert written.loc["KXFAIL", "resolver_version"] == RESOLVER_VERSION


@pytest.mark.asyncio
async def test_cache_inconsistent_record_is_not_collapsed_into_existing_final(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    polymarket_path = tmp_path / "polymarket.parquet"
    kalshi_path = tmp_path / "kalshi.parquet"
    output_dir = tmp_path / "out"
    _write_polymarket(polymarket_path, [])
    _write_kalshi(
        kalshi_path,
        [
            {
                "schema_version": "kalshi_market_snapshot.v1",
                "exchange": "kalshi",
                "market_key": "KXCONFLICT",
                "question": "Conflict?",
            }
        ],
    )
    _write_existing(output_dir, [_resolution_row(platform="kalshi", market_key="KXCONFLICT", result="yes")])

    class FakeKalshiResolver:
        def __init__(self, client: Any | None = None) -> None:
            pass

        async def resolve(self, market: KalshiMarketRef, *, snapshot: dict[str, Any]) -> ResolutionRecord:
            market_key = market.ticker
            return ResolutionRecord(
                platform="kalshi",
                market_key=market_key,
                input_identifier=market_key,
                resolution_state=STATE_INCONSISTENT,
                confidence=CONFIDENCE_UNAVAILABLE,
                error_type="Conflict",
                error_message="conflicting sources",
                observed_at_utc="2026-01-02T00:00:00+00:00",
            )

    monkeypatch.setattr(cache_module, "KalshiResolutionResolver", FakeKalshiResolver)

    await cache_module.resolve_market_resolution_cache(
        polymarket_markets_path=polymarket_path,
        kalshi_markets_path=kalshi_path,
        output_dir=output_dir,
        refresh=True,
        gamma_client=FakeGamma(),
        clob_client=FakeClob(),
        kalshi_client=FakeKalshiClient(),
    )

    [row] = pd.read_parquet(output_dir / "market_resolutions.parquet").to_dict("records")
    assert row["resolution_state"] == STATE_INCONSISTENT
    assert row["error_type"] == "Conflict"


@pytest.mark.asyncio
@pytest.mark.parametrize("concurrency,error", [
    (0, ValueError), (-1, ValueError), (True, TypeError),
    (False, TypeError), (1.5, TypeError), (None, TypeError),
])
async def test_cache_rejects_invalid_concurrency_before_io(tmp_path, monkeypatch, concurrency, error):
    def unexpected_io(*args, **kwargs):
        raise AssertionError("I/O started before validation")

    monkeypatch.setattr(cache_module, "_matches_universe", unexpected_io)
    monkeypatch.setattr(cache_module, "AsyncGammaClient", unexpected_io)
    output = tmp_path / "not-created"
    with pytest.raises(error, match="concurrency"):
        await cache_module.resolve_market_resolution_cache(
            polymarket_markets_path=tmp_path / "missing-pm",
            kalshi_markets_path=tmp_path / "missing-kalshi",
            output_dir=output,
            concurrency=concurrency,
        )
    assert not output.exists()


@pytest.mark.parametrize("concurrency", [None, 1, 0, -1])
def test_resolution_cli_forwards_only_explicit_concurrency(tmp_path, monkeypatch, concurrency):
    from typer.testing import CliRunner
    from pmkt.cli.app import app
    import pmkt.cli.resolution as cli

    calls = []

    async def resolve(**kwargs):
        calls.append(kwargs)
        return {}

    monkeypatch.setattr(cli, "resolve_market_resolution_cache", resolve)
    args = ["resolve-market-resolutions", "--polymarket-markets", str(tmp_path),
            "--kalshi-markets", str(tmp_path), "--output-dir", str(tmp_path)]
    if concurrency is not None:
        args += ["--concurrency", str(concurrency)]
    result = CliRunner().invoke(app, args)
    if concurrency is not None and concurrency <= 0:
        assert result.exit_code != 0
        assert "concurrency must be positive" in result.output
        assert not calls
    else:
        assert result.exit_code == 0, result.output
        assert len(calls) == 1
        assert {k: v for k, v in calls[0].items() if k == "concurrency"} == (
            {} if concurrency is None else {"concurrency": concurrency}
        )
