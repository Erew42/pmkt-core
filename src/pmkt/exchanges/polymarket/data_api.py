from __future__ import annotations

import json
import math
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
import re
from typing import Any, Callable, Generic, Literal, Mapping, Sequence, TypeVar
from uuid import uuid4

import httpx
from pmkt.runtime import OperationExpiry
from aiolimiter import AsyncLimiter

from pmkt.runtime import RequestPolicy
from pmkt._http import HttpClient
from pmkt.config import PmktConfig
from pmkt import __version__
from pmkt.errors import InvalidDataError
from pmkt.exchanges._requests import VenueRequests
from pmkt.exchanges.polymarket._workflow import (
    POLYMARKET_PRICE_HISTORY_DATASET,
    normalize_price_history,
)
from pmkt.records import (
    HistoryQueryWindow,
    PolymarketInstrumentRef,
    PriceHistoryResult,
    RequestObservation,
    ResultProvenance,
)


MAX_OPEN_INTEREST_MARKETS = 20
# Retain conservative activity-service pacing; these are client policy, not venue ceilings.
DEFAULT_DATA_API_MAX_RATE = 10
DEFAULT_DATA_API_PERIOD_SECONDS = 1
# Preserve the activity service's longer request budget rather than shortening
# existing reads in a default cleanup. This is a local service preset, not an SLA.
DATA_API_TIMEOUT_PRESET_S = 30.0
MAX_V2_PAGE_SIZE = 1000
_PRICE_HISTORY_PATH = "/v2/prices-history"
_MAX_PRICE_HISTORY_SPAN_S = 15 * 86_400
_USER_PNL_INTERVALS = ("max", "all", "1m", "1w", "1d", "12h", "6h")
_USER_PNL_FIDELITIES = ("1d", "18h", "12h", "3h", "1h")
_LEADERBOARD_PERIODS = ("day", "week", "month", "all")
_LEADERBOARD_SORTS = ("PNL", "VOLUME")
_PNL_OPTIONAL_FIELDS = (
    "unrealized_pnl", "position_pnl", "wallet_income", "settled_pnl", "economic_pnl",
    "trade_pnl", "fees", "fees_refunded", "fees_paid", "maker_rebate", "taker_rebate",
    "reward_income", "yield_income", "referral_income", "sponsored_income",
    "deposits", "withdrawals", "cashflow_net",
)
_WALLET_RE = re.compile(r"0x[0-9a-fA-F]{40}\Z")
_CONDITION_RE = re.compile(r"0x[0-9a-fA-F]{64}\Z")
_SOURCE_CONDITION_RE = re.compile(r"0x[0-9a-fA-F]{1,64}\Z")
_RowT = TypeVar("_RowT")


def normalize_condition_ids(condition_ids: Sequence[object]) -> tuple[str, ...]:
    requested: list[str] = []
    seen: set[str] = set()
    for value in condition_ids:
        token = str(value).strip()
        if not token or token in seen:
            continue
        seen.add(token)
        requested.append(token)
    if not requested:
        raise ValueError("At least one Polymarket condition ID is required.")
    return tuple(requested)


@dataclass(frozen=True)
class PolymarketOpenInterestBatch:
    requested_keys: tuple[str, ...]
    values: dict[str, Decimal]
    omitted_keys: tuple[str, ...]
    response_keys: tuple[str, ...]

    @property
    def value_coverage_complete(self) -> bool:
        return not self.omitted_keys

    @property
    def coverage_rate(self) -> float:
        return len(self.values) / len(self.requested_keys)


def normalize_polymarket_open_interest(
    requested_condition_ids: Sequence[object],
    payload: object,
) -> PolymarketOpenInterestBatch:
    """Normalize v2 rows or an envelope, retaining support for saved v1 rows.

    Missing conditions stay omitted; a served zero is an observed value.
    Values are priced gross open interest in USD, not outcome-token shares.
    """
    requested = normalize_condition_ids(requested_condition_ids)
    if isinstance(payload, Mapping):
        payload = payload.get("data")
    if not isinstance(payload, list):
        raise TypeError("Polymarket open-interest data must be a list.")

    requested_set = set(requested)
    values: dict[str, Decimal] = {}
    response_keys: list[str] = []
    for row in payload:
        if not isinstance(row, Mapping):
            raise TypeError("Polymarket open-interest rows must be objects.")
        market = str(row.get("condition_id", row.get("market")) or "").strip()
        if not market:
            raise ValueError("Polymarket open-interest row lacks condition_id.")
        if "condition_id" in row and "market" in row and row["market"] != row["condition_id"]:
            raise ValueError("Conflicting Polymarket open-interest condition identifiers.")
        if market not in requested_set:
            raise ValueError(f"Unexpected Polymarket open-interest condition: {market}")
        if market in values:
            raise ValueError(f"Duplicate Polymarket open-interest condition: {market}")
        raw_value = row.get("value")
        if isinstance(raw_value, bool):
            raise ValueError(f"Invalid Polymarket open-interest value for {market}: {raw_value}")
        try:
            value = Decimal(str(raw_value))
        except (InvalidOperation, ValueError) as exc:
            raise ValueError(
                f"Invalid Polymarket open-interest value for {market}: {raw_value}"
            ) from exc
        if not value.is_finite() or value < 0:
            raise ValueError(f"Invalid Polymarket open-interest value for {market}: {raw_value}")
        values[market] = value
        response_keys.append(market)

    omitted = tuple(key for key in requested if key not in values)
    return PolymarketOpenInterestBatch(
        requested_keys=requested,
        values=values,
        omitted_keys=omitted,
        response_keys=tuple(response_keys),
    )


@dataclass(frozen=True)
class PolymarketPosition:
    """One position; status may differ from the query and CLOSED can retain dust."""

    wallet: str
    condition_id: str
    token_id: str
    status: str
    current_size: Decimal
    total_size: Decimal | None
    outcome: str | None
    avg_price: Decimal | None
    current_value: Decimal | None
    realized_pnl: Decimal | None
    unrealized_pnl: Decimal | None
    request_id: str | None = None


@dataclass(frozen=True)
class PolymarketWalletTrade:
    """A wallet-attributed Data API v2 trade (not a CLOB fill)."""

    wallet: str
    condition_id: str
    token_id: str
    side: str
    size: Decimal
    price: Decimal
    timestamp_s: int
    transaction_hash: str
    outcome: str | None
    request_id: str | None = None


@dataclass(frozen=True)
class PolymarketHolder:
    wallet: str
    token_id: str
    outcome_index: int
    amount: Decimal
    avg_price: Decimal | None
    entry_cost_usdc: Decimal | None
    current_price: Decimal | None
    current_value: Decimal | None
    realized_pnl: Decimal | None
    unrealized_pnl: Decimal | None
    total_pnl: Decimal | None
    request_id: str


@dataclass(frozen=True)
class PolymarketHolderGroup:
    token_id: str
    holders: tuple[PolymarketHolder, ...]


@dataclass(frozen=True)
class PolymarketHoldersPage:
    condition_id: str
    balance_basis: str  # NET by default; GROSS when include_pnl=true.
    groups: tuple[PolymarketHolderGroup, ...]
    next_cursor: str | None
    observation: RequestObservation


@dataclass(frozen=True)
class PolymarketMarketTradesPage:
    condition_id: str
    trades: tuple[PolymarketWalletTrade, ...]
    next_cursor: str | None
    observation: RequestObservation
    source_window: str = "fixed_three_years"
    minimum_size_shares: Decimal = Decimal("0.01")


@dataclass(frozen=True)
class PolymarketWalletActivity:
    wallet: str
    condition_id: str
    token_id: str
    event_type: str
    side: str
    size: Decimal
    usdc_size: Decimal
    price: Decimal
    timestamp_s: int
    transaction_hash: str
    outcome: str | None
    request_id: str
    is_combo: bool | None = None


@dataclass(frozen=True)
class PolymarketActivityPage:
    wallet: str
    activities: tuple[PolymarketWalletActivity, ...]
    next_cursor: str | None
    observation: RequestObservation


@dataclass(frozen=True)
class PolymarketParticipant:
    """Position rows split by OPEN/CLOSED query, not by actual zero balance."""

    wallet: str
    current_positions: tuple[PolymarketPosition, ...]
    past_positions: tuple[PolymarketPosition, ...]


@dataclass(frozen=True)
class PolymarketMarketParticipants:
    condition_id: str
    participants: tuple[PolymarketParticipant, ...]
    current_pages: int
    past_pages: int
    current_next_cursor: str | None
    past_next_cursor: str | None
    started_at_utc: datetime
    completed_at_utc: datetime
    provenance: ResultProvenance

    @property
    def complete(self) -> bool:
        """Whether both walks exhausted pagination, not historical coverage."""
        return self.current_next_cursor is None and self.past_next_cursor is None


@dataclass(frozen=True)
class PolymarketWalletHistory:
    wallet: str
    trades: tuple[PolymarketWalletTrade, ...]
    current_positions: tuple[PolymarketPosition, ...]
    past_positions: tuple[PolymarketPosition, ...]
    trade_pages: int
    current_pages: int
    past_pages: int
    trades_next_cursor: str | None
    current_next_cursor: str | None
    past_next_cursor: str | None
    started_at_utc: datetime
    completed_at_utc: datetime
    provenance: ResultProvenance

    @property
    def complete(self) -> bool:
        """Whether all walks exhausted pagination, not historical coverage."""
        return (
            self.trades_next_cursor is None
            and self.current_next_cursor is None
            and self.past_next_cursor is None
        )


@dataclass(frozen=True)
class PolymarketPnlPoint:
    """One cumulative provider P/L point in USDC; None means uncovered, not zero.

    ``source_block`` is the provider's observation block and ``timestamp_s`` its
    chart label. Volume and trade count are maker-attributed canonical fills.
    """

    timestamp_s: int
    source_block: int
    realized_market_pnl: Decimal
    realized_lp_pnl: Decimal
    realized_combo_pnl: Decimal
    realized_pnl: Decimal
    volume_shares: Decimal
    volume_usdc: Decimal
    trade_count: int
    unrealized_pnl: Decimal | None = None
    position_pnl: Decimal | None = None
    wallet_income: Decimal | None = None
    settled_pnl: Decimal | None = None
    economic_pnl: Decimal | None = None
    trade_pnl: Decimal | None = None
    fees: Decimal | None = None
    fees_refunded: Decimal | None = None
    fees_paid: Decimal | None = None
    maker_rebate: Decimal | None = None
    taker_rebate: Decimal | None = None
    reward_income: Decimal | None = None
    yield_income: Decimal | None = None
    referral_income: Decimal | None = None
    sponsored_income: Decimal | None = None
    deposits: Decimal | None = None
    withdrawals: Decimal | None = None
    cashflow_net: Decimal | None = None


@dataclass(frozen=True)
class PolymarketPnlSeries:
    """The provider's current cumulative P/L series for one wallet.

    Histories can be recomputed, so the observation time is the vintage.
    """

    wallet: str
    interval: str
    fidelity: str
    source_fidelity: str
    points: tuple[PolymarketPnlPoint, ...]
    observation: RequestObservation


@dataclass(frozen=True)
class PolymarketUserStats:
    """Profile statistics; ``markets_traded`` counts distinct markets, not trades."""

    wallet: str
    markets_traded: int
    biggest_win_usdc: Decimal
    views: int
    join_date_s: int | None
    all_time_pnl: PolymarketPnlPoint | None
    observation: RequestObservation


def _leaderboard_pnl_basis(time_period: str) -> str:
    return "realized_lifetime" if time_period == "all" else "marked_equity_change_net_of_flows"


@dataclass(frozen=True)
class PolymarketLeaderboardEntry:
    rank: int  # Competition rank: ties share a rank and the next one skips.
    wallet: str
    pnl_usdc: Decimal
    volume_shares: Decimal
    request_id: str


@dataclass(frozen=True)
class PolymarketLeaderboardPage:
    time_period: str
    category: str
    sort_by: str
    entries: tuple[PolymarketLeaderboardEntry, ...]
    next_cursor: str | None
    observation: RequestObservation

    @property
    def pnl_basis(self) -> str:
        return _leaderboard_pnl_basis(self.time_period)


@dataclass(frozen=True)
class PolymarketLeaderboardStanding:
    """One wallet's board standing; a None rank means unranked on that board."""

    wallet: str
    time_period: str
    category: str
    pnl_usdc: Decimal
    volume_shares: Decimal
    rank_pnl: int | None
    rank_volume: int | None
    observation: RequestObservation

    @property
    def pnl_basis(self) -> str:
        return _leaderboard_pnl_basis(self.time_period)


@dataclass(frozen=True)
class _DataPage(Generic[_RowT]):
    rows: tuple[_RowT, ...]
    next_cursor: str | None
    observation: RequestObservation


def _provenance(observations: Sequence[RequestObservation]) -> ResultProvenance:
    return ResultProvenance(
        observations=tuple(observations),
        interpretation_id="polymarket_data_api_wallet_reads.v1",
        package_version=__version__,
        raw_responses=(),
    )


def _identifier(value: str, *, name: str, pattern: re.Pattern[str]) -> str:
    if not isinstance(value, str) or pattern.fullmatch(value) is None:
        raise ValueError(f"{name} must be a 0x-prefixed hexadecimal identifier")
    return value.lower()


def _positive_int(value: int, *, name: str, maximum: int | None = None) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        raise ValueError(f"{name} must be a positive integer")
    if maximum is not None and value > maximum:
        raise ValueError(f"{name} must be at most {maximum}")
    return value


def _text(row: Mapping[str, Any], key: str) -> str:
    value = row.get(key)
    if not isinstance(value, str) or not value.strip():
        raise InvalidDataError(f"Data API v2 row lacks {key}")
    return value


def _optional_text(row: Mapping[str, Any], key: str) -> str | None:
    value = row.get(key)
    if value is None:
        return None
    if not isinstance(value, str):
        raise InvalidDataError(f"Data API v2 {key} must be a string or null")
    return value


def _decimal(row: Mapping[str, Any], key: str, *, required: bool = False) -> Decimal | None:
    value = row.get(key)
    if value is None:
        if required:
            raise InvalidDataError(f"Data API v2 row lacks {key}")
        return None
    if isinstance(value, bool):
        raise InvalidDataError(f"Data API v2 {key} must be numeric")
    try:
        result = Decimal(str(value))
    except (InvalidOperation, ValueError) as exc:
        raise InvalidDataError(f"Data API v2 {key} must be numeric") from exc
    if not result.is_finite():
        raise InvalidDataError(f"Data API v2 {key} must be finite")
    return result


def _required_decimal(row: Mapping[str, Any], key: str) -> Decimal:
    value = _decimal(row, key, required=True)
    assert value is not None
    return value


def _count(row: Mapping[str, Any], key: str) -> int:
    value = row.get(key)
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise InvalidDataError(f"Data API v2 {key} must be a nonnegative integer")
    return value


def _row_identifier(row: Mapping[str, Any], key: str, pattern: re.Pattern[str]) -> str:
    try:
        return _identifier(_text(row, key), name=key, pattern=pattern)
    except ValueError as exc:
        raise InvalidDataError(str(exc)) from exc


def _source_condition_id(
    row: Mapping[str, Any], *, requested: str | None, feed: str,
) -> str:
    value = _text(row, "condition_id")
    if _SOURCE_CONDITION_RE.fullmatch(value) is None:
        raise InvalidDataError("Data API v2 condition_id must be hexadecimal")
    found = value.lower()
    if requested is not None and found != requested:
        raise InvalidDataError(f"Data API v2 {feed} condition differs from the request")
    return found


def _position(
    row: Mapping[str, Any], *, wallet: str | None, condition_id: str | None,
    request_id: str,
) -> PolymarketPosition:
    found_wallet = _row_identifier(row, "proxy_wallet", _WALLET_RE)
    found_condition = _row_identifier(row, "condition_id", _CONDITION_RE)
    if wallet is not None and found_wallet != wallet:
        raise InvalidDataError("Data API v2 position wallet differs from the request")
    if condition_id is not None and found_condition != condition_id:
        raise InvalidDataError("Data API v2 position condition differs from the request")
    current_size = _decimal(row, "current_size", required=True)
    total_size = _decimal(row, "total_size")
    avg_price = _decimal(row, "avg_price")
    assert current_size is not None
    if current_size < 0:
        raise InvalidDataError("Data API v2 current_size must be nonnegative")
    if total_size is not None and total_size < 0:
        raise InvalidDataError("Data API v2 total_size must be nonnegative")
    if avg_price is not None and avg_price < 0:
        raise InvalidDataError("Data API v2 avg_price must be nonnegative")
    return PolymarketPosition(
        wallet=found_wallet,
        condition_id=found_condition,
        token_id=_text(row, "token_id"),
        status=_text(row, "status"),
        current_size=current_size,
        total_size=total_size,
        outcome=_optional_text(row, "outcome"),
        avg_price=avg_price,
        current_value=_decimal(row, "current_value"),
        realized_pnl=_decimal(row, "realized_pnl"),
        unrealized_pnl=_decimal(row, "unrealized_pnl"),
        request_id=request_id,
    )


def _trade(
    row: Mapping[str, Any], *, wallet: str | None, condition_id: str | None,
    request_id: str,
) -> PolymarketWalletTrade:
    found_wallet = _row_identifier(row, "proxy_wallet", _WALLET_RE)
    if wallet is not None and found_wallet != wallet:
        raise InvalidDataError("Data API v2 trade wallet differs from the request")
    found_condition = _source_condition_id(row, requested=condition_id, feed="trade")
    size = _decimal(row, "size", required=True)
    price = _decimal(row, "price", required=True)
    assert size is not None and price is not None
    if size <= 0 or not 0 <= price <= 1:
        raise InvalidDataError("Data API v2 trade size or price is invalid")
    timestamp = row.get("timestamp")
    if isinstance(timestamp, bool) or not isinstance(timestamp, int) or timestamp < 0:
        raise InvalidDataError("Data API v2 trade timestamp must be epoch seconds")
    return PolymarketWalletTrade(
        wallet=found_wallet,
        condition_id=found_condition,
        token_id=_text(row, "token_id"),
        side=_text(row, "side"),
        size=size,
        price=price,
        timestamp_s=timestamp,
        transaction_hash=_text(row, "transaction_hash"),
        outcome=_optional_text(row, "outcome"),
        request_id=request_id,
    )


def _holder(row: Mapping[str, Any], *, token_id: str, request_id: str) -> PolymarketHolder:
    found_token = _text(row, "token_id")
    if found_token != token_id:
        raise InvalidDataError("Data API v2 holder token differs from its group")
    amount = _decimal(row, "amount", required=True)
    assert amount is not None
    if amount < 0:
        raise InvalidDataError("Data API v2 holder amount must be nonnegative")
    outcome_index = row.get("outcome_index")
    if isinstance(outcome_index, bool) or not isinstance(outcome_index, int) or outcome_index < 0:
        raise InvalidDataError("Data API v2 holder outcome_index must be nonnegative integer")
    return PolymarketHolder(
        wallet=_row_identifier(row, "proxy_wallet", _WALLET_RE),
        token_id=found_token,
        outcome_index=outcome_index,
        amount=amount,
        avg_price=_decimal(row, "avg_price"),
        entry_cost_usdc=_decimal(row, "entry_cost_usdc"),
        current_price=_decimal(row, "current_price"),
        current_value=_decimal(row, "current_value"),
        realized_pnl=_decimal(row, "realized_pnl"),
        unrealized_pnl=_decimal(row, "unrealized_pnl"),
        total_pnl=_decimal(row, "total_pnl"),
        request_id=request_id,
    )


def _activity(
    row: Mapping[str, Any], *, wallet: str, condition_id: str | None,
    request_id: str,
) -> PolymarketWalletActivity:
    found_wallet = _row_identifier(row, "proxy_wallet", _WALLET_RE)
    event_type = _text(row, "type")
    # REWARD, YIELD and rebate rows are wallet cash flows with no market.
    found_condition = (
        "" if event_type != "TRADE" and condition_id is None
        and row.get("condition_id") == ""
        else _source_condition_id(row, requested=condition_id, feed="activity")
    )
    if found_wallet != wallet:
        raise InvalidDataError("Data API v2 activity wallet differs from the request")
    timestamp = row.get("timestamp")
    if isinstance(timestamp, bool) or not isinstance(timestamp, int) or timestamp < 0:
        raise InvalidDataError("Data API v2 activity timestamp must be epoch seconds")
    size = _decimal(row, "size", required=True)
    usdc_size = _decimal(row, "usdc_size", required=True)
    price = _decimal(row, "price", required=True)
    assert size is not None and usdc_size is not None and price is not None
    if size < 0 or usdc_size < 0:
        raise InvalidDataError("Data API v2 activity size must be nonnegative")
    token_id = row.get("token_id")
    if not isinstance(token_id, str):
        raise InvalidDataError("Data API v2 activity token_id must be a string")
    side = _optional_text(row, "side") or ""
    if event_type == "TRADE":
        if not token_id or side not in ("BUY", "SELL") or size <= 0 or not 0 <= price <= 1:
            raise InvalidDataError("Data API v2 activity TRADE fields are invalid")
    is_combo = row.get("is_combo")
    if is_combo is not None and not isinstance(is_combo, bool):
        raise InvalidDataError("Data API v2 activity is_combo must be boolean or null")
    return PolymarketWalletActivity(
        wallet=found_wallet,
        condition_id=found_condition,
        token_id=token_id,
        event_type=event_type,
        side=side,
        size=size,
        usdc_size=usdc_size,
        price=price,
        timestamp_s=timestamp,
        transaction_hash=_text(row, "transaction_hash"),
        outcome=_optional_text(row, "outcome"),
        request_id=request_id,
        is_combo=is_combo,
    )


def _pnl_point(row: Mapping[str, Any]) -> PolymarketPnlPoint:
    volume = _required_decimal(row, "volume")
    volume_usdc = _required_decimal(row, "volume_usdc")
    if volume < 0 or volume_usdc < 0:
        raise InvalidDataError("Data API v2 cumulative volume must be nonnegative")
    return PolymarketPnlPoint(
        timestamp_s=_count(row, "timestamp"),
        source_block=_count(row, "source_block"),
        realized_market_pnl=_required_decimal(row, "realized_market_pnl"),
        realized_lp_pnl=_required_decimal(row, "realized_lp_pnl"),
        realized_combo_pnl=_required_decimal(row, "realized_combo_pnl"),
        realized_pnl=_required_decimal(row, "realized_pnl"),
        volume_shares=volume,
        volume_usdc=volume_usdc,
        trade_count=_count(row, "trade_count"),
        **{key: _decimal(row, key) for key in _PNL_OPTIONAL_FIELDS},
    )


def _leaderboard_entry(row: Mapping[str, Any], *, request_id: str) -> PolymarketLeaderboardEntry:
    volume = _required_decimal(row, "volume")
    if volume < 0:
        raise InvalidDataError("Data API v2 leaderboard volume must be nonnegative")
    return PolymarketLeaderboardEntry(
        rank=_count(row, "rank"),
        wallet=_row_identifier(row, "user_id", _WALLET_RE),
        pnl_usdc=_required_decimal(row, "pnl"),
        volume_shares=volume,
        request_id=request_id,
    )


def _standing_rank(row: Mapping[str, Any], key: str) -> int | None:
    # The schema uses null for unranked; the endpoint description uses zero.
    if row.get(key) is None:
        return None
    return _count(row, key) or None


def _page_envelope(
    payload: Any, path: str
) -> tuple[tuple[dict[str, Any], ...], str | None]:
    """Return the rows and next cursor of one validated v2 page."""
    if not isinstance(payload, dict):
        raise InvalidDataError(f"{path} response must be an object")
    rows = payload.get("data")
    pagination = payload.get("pagination")
    if not isinstance(rows, list) or any(not isinstance(row, dict) for row in rows):
        raise InvalidDataError(f"{path} data must be a list of objects")
    if not isinstance(pagination, dict):
        raise InvalidDataError(f"{path} pagination must be an object")
    has_more = pagination.get("has_more")
    next_cursor = pagination.get("next_cursor")
    if not isinstance(has_more, bool):
        raise InvalidDataError(f"{path} pagination.has_more must be boolean")
    if has_more:
        if not isinstance(next_cursor, str) or not next_cursor:
            raise InvalidDataError(f"{path} has_more requires next_cursor")
    elif next_cursor is not None:
        raise InvalidDataError(f"{path} terminal page has next_cursor")
    return tuple(rows), next_cursor


def _utc_history_bounds(start: datetime, end: datetime) -> tuple[datetime, datetime]:
    normalized: list[datetime] = []
    for name, value in (("start", start), ("end", end)):
        if not isinstance(value, datetime):
            raise TypeError(f"{name} must be a datetime")
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError(f"{name} must be timezone-aware")
        normalized.append(value.astimezone(timezone.utc))
    start_utc, end_utc = normalized
    if start_utc >= end_utc:
        raise ValueError("start must precede end after UTC normalization")
    return start_utc, end_utc


class AsyncPolymarketDataClient:
    """Public Polymarket Data API client for activity endpoints."""

    def __init__(
        self,
        base_url: str | None = None,
        transport: httpx.AsyncBaseTransport | None = None,
        limiter: AsyncLimiter | None = None,
        *,
        config: PmktConfig | None = None,
        timeout_s: float | None = None,
        request_policy: RequestPolicy | None = None,
    ) -> None:
        self.base_url = (
            base_url
            if base_url is not None
            else config.polymarket_data_api_url
            if config is not None
            else PmktConfig().polymarket_data_api_url
        )
        self.limiter = limiter if limiter is not None else AsyncLimiter(
            DEFAULT_DATA_API_MAX_RATE,
            DEFAULT_DATA_API_PERIOD_SECONDS,
        )
        self._http = HttpClient(
            base_url=self.base_url,
            transport=transport,
            limiter=self.limiter,
            timeout_s=DATA_API_TIMEOUT_PRESET_S if timeout_s is None else timeout_s,
            request_policy=request_policy,
        )
        self._requests = VenueRequests(self._http, venue="polymarket", service="data")

    async def __aenter__(self) -> "AsyncPolymarketDataClient":
        await self._http.__aenter__()
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        await self.close()

    async def close(self) -> None:
        await self._http.close()

    async def open_interest_page(
        self, condition_ids: Sequence[object], *, expiry: OperationExpiry | None = None
    ) -> list[dict[str, Any]]:
        """Read up to 20 conditions from /v2/oi and return its condition_id rows.

        This aggregate has no cursor. Omitted conditions did not resolve to a
        servable market and must not be filled with invented zero values.
        """
        requested = normalize_condition_ids(condition_ids)
        if len(requested) > MAX_OPEN_INTEREST_MARKETS:
            raise ValueError(
                f"Polymarket /v2/oi accepts at most {MAX_OPEN_INTEREST_MARKETS} conditions per request."
            )
        payload = await self._http.request_json(
            "GET", "/v2/oi", params={"condition": ",".join(requested)}, expiry=expiry
        )
        if not isinstance(payload, dict):
            raise TypeError("Polymarket /v2/oi response must be an object.")
        rows = payload.get("data")
        if not isinstance(rows, list) or any(
            not isinstance(row, dict) for row in rows
        ):
            raise TypeError("Polymarket /v2/oi data must be list[dict].")
        return rows

    async def _v2_request(
        self, path: str, params: dict[str, Any], *, expiry: OperationExpiry | None,
        parse_float: Callable[[str], Any] = Decimal,
    ) -> tuple[Any, RequestObservation]:
        try:
            payload, observation = await self._requests.request_json_observed(
                "GET", path, params=params, expiry=expiry,
                request_id=f"data-api-{uuid4().hex}",
                endpoint_template=path,
                effective_parameters={key: value for key, value in params.items() if value is not None},
                parse_float=parse_float,
            )
        except (json.JSONDecodeError, UnicodeDecodeError) as exc:
            raise InvalidDataError(f"{path} response must be valid JSON") from exc
        if expiry is not None:
            expiry.checkpoint()
        return payload, observation

    async def _v2_object(
        self, path: str, params: dict[str, Any], *, expiry: OperationExpiry | None
    ) -> tuple[dict[str, Any] | None, RequestObservation]:
        """Read an unpaginated envelope; ``data: null`` is the documented miss."""
        payload, observation = await self._v2_request(path, params, expiry=expiry)
        if not isinstance(payload, dict) or "data" not in payload:
            raise InvalidDataError(f"{path} response must be an object with data")
        data = payload["data"]
        if data is not None and not isinstance(data, dict):
            raise InvalidDataError(f"{path} data must be an object or null")
        return data, observation

    async def _v2_page(
        self, path: str, params: dict[str, Any], *, expiry: OperationExpiry | None
    ) -> _DataPage[dict[str, Any]]:
        payload, observation = await self._v2_request(path, params, expiry=expiry)
        rows, next_cursor = _page_envelope(payload, path)
        return _DataPage(rows, next_cursor, observation)

    async def get_price_history(
        self,
        instrument: PolymarketInstrumentRef,
        *,
        start: datetime,
        end: datetime,
        sampling_minutes: int,
        max_points: int = 100_000,
        deadline_s: float = 60.0,
        invalid_rows: Literal["raise", "report"] = "raise",
    ) -> PriceHistoryResult:
        """Read one token's bucketed prices with ``start <= timestamp < end``.

        Timestamps label bucket starts. The venue closes a series with a
        zero-width row: the latest raw tick or, once the market has settled, the
        payout, even when the window ended before settlement. Those rows are
        counted in ``coverage.synthetic_rows`` and never returned as prices.
        Buckets finer than the venue still stores come back empty, not coarser.
        """
        if not isinstance(instrument, PolymarketInstrumentRef):
            raise TypeError("instrument must be a PolymarketInstrumentRef")
        start_utc, end_utc = _utc_history_bounds(start, end)
        _positive_int(sampling_minutes, name="sampling_minutes", maximum=1440)
        _positive_int(max_points, name="max_points")
        if invalid_rows not in ("raise", "report"):
            raise ValueError("invalid_rows must be 'raise' or 'report'")
        expiry = OperationExpiry.bounded(deadline_s)
        bucket = sampling_minutes * 60
        # Windows meet on the bucket grid so that none of them splits a bucket.
        span = _MAX_PRICE_HISTORY_SPAN_S // bucket * bucket
        window_start = math.floor(start_utc.timestamp()) // bucket * bucket
        query_end = math.ceil(end_utc.timestamp())
        pages: list[tuple[HistoryQueryWindow, RequestObservation, dict[str, Any]]] = []
        while window_start < query_end:
            window_end = min(window_start + span, query_end)
            window = HistoryQueryWindow(
                start_utc=datetime.fromtimestamp(window_start, tz=timezone.utc),
                end_utc=datetime.fromtimestamp(window_end, tz=timezone.utc),
                dataset=POLYMARKET_PRICE_HISTORY_DATASET,
                endpoint=_PRICE_HISTORY_PATH,
            )
            cursor: str | None = None
            seen_cursors: set[str] = set()
            while True:
                payload, observation = await self._v2_request(
                    _PRICE_HISTORY_PATH,
                    {"token_id": instrument.token_id, "start": window_start,
                     "end": window_end, "bucket_seconds": bucket, "cursor": cursor},
                    expiry=expiry,
                    parse_float=float,
                )
                _rows, cursor = _page_envelope(payload, _PRICE_HISTORY_PATH)
                pages.append((window, observation, payload))
                if cursor is None:
                    break
                if cursor in seen_cursors:
                    raise InvalidDataError("Data API v2 repeated a prices-history cursor")
                seen_cursors.add(cursor)
            window_start = window_end
        return normalize_price_history(
            pages,
            instrument=instrument,
            requested_start_utc=start_utc,
            requested_end_utc=end_utc,
            sampling_minutes=sampling_minutes,
            max_points=max_points,
            invalid_rows=invalid_rows,
            expiry=expiry,
        )

    async def positions_page(
        self,
        *,
        condition_id: str | None = None,
        wallet: str | None = None,
        status: str = "OPEN",
        page_size: int = 1000,
        cursor: str | None = None,
        expiry: OperationExpiry | None = None,
    ) -> tuple[tuple[PolymarketPosition, ...], str | None]:
        """Read an OPEN or CLOSED query page, preserving each row's own status."""
        page = await self._positions_page(
            condition_id=condition_id, wallet=wallet, status=status,
            page_size=page_size, cursor=cursor, expiry=expiry,
        )
        return page.rows, page.next_cursor

    async def _positions_page(
        self, *, condition_id: str | None, wallet: str | None, status: str,
        page_size: int, cursor: str | None, expiry: OperationExpiry | None,
    ) -> _DataPage[PolymarketPosition]:
        if condition_id is None and wallet is None:
            raise ValueError("condition_id or wallet is required")
        condition = (
            _identifier(condition_id, name="condition_id", pattern=_CONDITION_RE)
            if condition_id is not None else None
        )
        user = (
            _identifier(wallet, name="wallet", pattern=_WALLET_RE)
            if wallet is not None else None
        )
        if status not in ("OPEN", "CLOSED"):
            raise ValueError("status must be OPEN or CLOSED")
        _positive_int(page_size, name="page_size", maximum=MAX_V2_PAGE_SIZE)
        if cursor is not None and (not isinstance(cursor, str) or not cursor):
            raise ValueError("cursor must be a nonempty string or None")
        page = await self._v2_page(
            "/v2/positions",
            {
                "condition": condition,
                "user": user,
                "status": status,
                "limit": page_size,
                "cursor": cursor,
                "filter_type": "TOKENS",
                "filter_amount": 0,
                "include_archived": True if status == "OPEN" else None,
            },
            expiry=expiry,
        )
        positions = tuple(
            _position(
                row, wallet=user, condition_id=condition,
                request_id=page.observation.request_id,
            ) for row in page.rows
        )
        if expiry is not None:
            expiry.checkpoint()
        return _DataPage(positions, page.next_cursor, page.observation)

    async def trades_page(
        self,
        *,
        wallet: str,
        page_size: int = 1000,
        cursor: str | None = None,
        expiry: OperationExpiry | None = None,
    ) -> tuple[tuple[PolymarketWalletTrade, ...], str | None]:
        """Read one wallet trade page, maker and taker fills, from the full-history feed."""
        page = await self._trades_page(
            wallet=wallet, page_size=page_size, cursor=cursor, expiry=expiry,
        )
        return page.rows, page.next_cursor

    async def _trades_page(
        self, *, wallet: str, page_size: int, cursor: str | None,
        expiry: OperationExpiry | None,
    ) -> _DataPage[PolymarketWalletTrade]:
        user = _identifier(wallet, name="wallet", pattern=_WALLET_RE)
        _positive_int(page_size, name="page_size", maximum=MAX_V2_PAGE_SIZE)
        if cursor is not None and (not isinstance(cursor, str) or not cursor):
            raise ValueError("cursor must be a nonempty string or None")
        page = await self._v2_page(
            "/v2/trades",
            {
                "user": user,
                "start": 1,
                "taker_only": False,
                "limit": page_size,
                "cursor": cursor,
            },
            expiry=expiry,
        )
        trades = tuple(
            _trade(row, wallet=user, condition_id=None, request_id=page.observation.request_id)
            for row in page.rows
        )
        if expiry is not None:
            expiry.checkpoint()
        return _DataPage(trades, page.next_cursor, page.observation)

    async def holders_page(
        self,
        *,
        condition_id: str,
        include_pnl: bool = False,
        page_size: int = 100,
        cursor: str | None = None,
        expiry: OperationExpiry | None = None,
    ) -> PolymarketHoldersPage:
        """Read one per-token holder page; amounts are NET or per-side GROSS.

        The cursor walks a current API observation, not a historical holder list.
        """
        condition = _identifier(condition_id, name="condition_id", pattern=_CONDITION_RE)
        if not isinstance(include_pnl, bool):
            raise ValueError("include_pnl must be boolean")
        _positive_int(page_size, name="page_size", maximum=100 if include_pnl else 1000)
        if cursor is not None and (not isinstance(cursor, str) or not cursor):
            raise ValueError("cursor must be a nonempty string or None")
        page = await self._v2_page(
            "/v2/holders",
            {
                "condition": condition,
                "include_pnl": include_pnl,
                "min_balance": 0,
                "limit": page_size,
                "cursor": cursor,
            },
            expiry=expiry,
        )
        groups: list[PolymarketHolderGroup] = []
        for row in page.rows:
            token_id = _text(row, "token_id")
            rows = row.get("holders")
            if not isinstance(rows, list) or any(not isinstance(holder, dict) for holder in rows):
                raise InvalidDataError("Data API v2 holders must be a list of objects")
            groups.append(PolymarketHolderGroup(
                token_id,
                tuple(_holder(holder, token_id=token_id, request_id=page.observation.request_id)
                      for holder in rows),
            ))
        if expiry is not None:
            expiry.checkpoint()
        return PolymarketHoldersPage(
            condition, "GROSS" if include_pnl else "NET", tuple(groups),
            page.next_cursor, page.observation,
        )

    async def market_trades_page(
        self,
        *,
        condition_id: str,
        page_size: int = 1000,
        cursor: str | None = None,
        expiry: OperationExpiry | None = None,
    ) -> PolymarketMarketTradesPage:
        """Read maker-inclusive condition trades in the source's fixed three-year window."""
        condition = _identifier(condition_id, name="condition_id", pattern=_CONDITION_RE)
        _positive_int(page_size, name="page_size", maximum=MAX_V2_PAGE_SIZE)
        if cursor is not None and (not isinstance(cursor, str) or not cursor):
            raise ValueError("cursor must be a nonempty string or None")
        page = await self._v2_page(
            "/v2/trades",
            {
                "condition": condition,
                "taker_only": False,
                "filter_type": "TOKENS",
                "filter_amount": "0.01",
                "limit": page_size,
                "cursor": cursor,
            },
            expiry=expiry,
        )
        trades = tuple(
            _trade(row, wallet=None, condition_id=condition, request_id=page.observation.request_id)
            for row in page.rows
        )
        if expiry is not None:
            expiry.checkpoint()
        return PolymarketMarketTradesPage(
            condition, trades, page.next_cursor, page.observation,
        )

    async def activity_page(
        self,
        *,
        wallet: str,
        condition_id: str | None = None,
        page_size: int = 1000,
        cursor: str | None = None,
        expiry: OperationExpiry | None = None,
    ) -> PolymarketActivityPage:
        """Read full-time-range wallet activity, including TRADE and lifecycle types.

        TRADE rows overlap /v2/trades and must not be added to those fills.
        Unknown activity types are preserved rather than interpreted as balance changes.
        Deposits and withdrawals are excluded from this outcome-token feed.
        """
        user = _identifier(wallet, name="wallet", pattern=_WALLET_RE)
        condition = (
            _identifier(condition_id, name="condition_id", pattern=_SOURCE_CONDITION_RE)
            if condition_id is not None else None
        )
        _positive_int(page_size, name="page_size", maximum=MAX_V2_PAGE_SIZE)
        if cursor is not None and (not isinstance(cursor, str) or not cursor):
            raise ValueError("cursor must be a nonempty string or None")
        page = await self._v2_page(
            "/v2/activity",
            {"user": user, "condition": condition, "start": 1,
             "exclude_deposits_withdrawals": True,
             "limit": page_size, "cursor": cursor},
            expiry=expiry,
        )
        activities = tuple(
            _activity(row, wallet=user, condition_id=condition,
                      request_id=page.observation.request_id)
            for row in page.rows
        )
        if expiry is not None:
            expiry.checkpoint()
        return PolymarketActivityPage(user, activities, page.next_cursor, page.observation)

    async def user_pnl(
        self,
        wallet: str,
        *,
        interval: str = "all",
        fidelity: str = "1d",
        expiry: OperationExpiry | None = None,
    ) -> PolymarketPnlSeries | None:
        """Read the provider's cumulative P/L series, or None for an unknown wallet.

        Points keep source order and are not reconciled with archive trades.
        """
        user = _identifier(wallet, name="wallet", pattern=_WALLET_RE)
        if interval not in _USER_PNL_INTERVALS:
            raise ValueError(f"interval must be one of {_USER_PNL_INTERVALS}")
        if fidelity not in _USER_PNL_FIDELITIES:
            raise ValueError(f"fidelity must be one of {_USER_PNL_FIDELITIES}")
        data, observation = await self._v2_object(
            "/v2/user-pnl", {"user": user, "interval": interval, "fidelity": fidelity},
            expiry=expiry,
        )
        if data is None:
            return None
        if _row_identifier(data, "proxy_wallet", _WALLET_RE) != user:
            raise InvalidDataError("Data API v2 user-pnl wallet differs from the request")
        if data.get("interval") != interval or data.get("fidelity") != fidelity:
            raise InvalidDataError("Data API v2 user-pnl window or grid differs from the request")
        points = data.get("points")
        if not isinstance(points, list) or any(not isinstance(point, dict) for point in points):
            raise InvalidDataError("Data API v2 user-pnl points must be a list of objects")
        return PolymarketPnlSeries(
            user, interval, fidelity, _text(data, "source_fidelity"),
            tuple(_pnl_point(point) for point in points), observation,
        )

    async def user_stats(
        self, wallet: str, *, expiry: OperationExpiry | None = None,
    ) -> PolymarketUserStats | None:
        """Read profile statistics, or None when the wallet is not a known user."""
        user = _identifier(wallet, name="wallet", pattern=_WALLET_RE)
        data, observation = await self._v2_object(
            "/v2/user-stats", {"user": user}, expiry=expiry,
        )
        if data is None:
            return None
        if _row_identifier(data, "proxy_wallet", _WALLET_RE) != user:
            raise InvalidDataError("Data API v2 user-stats wallet differs from the request")
        all_time_pnl = data.get("all_time_pnl")
        if all_time_pnl is not None and not isinstance(all_time_pnl, dict):
            raise InvalidDataError("Data API v2 all_time_pnl must be an object or null")
        return PolymarketUserStats(
            wallet=user,
            markets_traded=_count(data, "trades"),
            biggest_win_usdc=_required_decimal(data, "biggest_win"),
            views=_count(data, "views"),
            join_date_s=None if data.get("join_date") is None else _count(data, "join_date"),
            all_time_pnl=None if all_time_pnl is None else _pnl_point(all_time_pnl),
            observation=observation,
        )

    async def leaderboard_page(
        self,
        *,
        time_period: str = "all",
        category: str = "overall",
        sort_by: str = "PNL",
        page_size: int = 1000,
        cursor: str | None = None,
        expiry: OperationExpiry | None = None,
    ) -> PolymarketLeaderboardPage:
        """Read one ranked board page; ``all`` is realized lifetime P/L.

        Day, week and month boards are marked equity changes net of flows.
        The cursor walks an offset board, so a walk across a refresh can skip
        or repeat rows. It is not an atomic snapshot of every wallet.
        """
        if time_period not in _LEADERBOARD_PERIODS:
            raise ValueError(f"time_period must be one of {_LEADERBOARD_PERIODS}")
        if sort_by not in _LEADERBOARD_SORTS:
            raise ValueError(f"sort_by must be one of {_LEADERBOARD_SORTS}")
        if not isinstance(category, str) or not category.strip():
            raise ValueError("category must be a nonempty string")
        _positive_int(page_size, name="page_size", maximum=MAX_V2_PAGE_SIZE)
        if cursor is not None and (not isinstance(cursor, str) or not cursor):
            raise ValueError("cursor must be a nonempty string or None")
        page = await self._v2_page(
            "/v2/leaderboard",
            {"time_period": time_period, "category": category, "sort_by": sort_by,
             "limit": page_size, "cursor": cursor},
            expiry=expiry,
        )
        entries = tuple(
            _leaderboard_entry(row, request_id=page.observation.request_id)
            for row in page.rows
        )
        return PolymarketLeaderboardPage(
            time_period, category, sort_by, entries, page.next_cursor, page.observation,
        )

    async def leaderboard_standing(
        self,
        wallet: str,
        *,
        time_period: str = "all",
        category: str = "overall",
        expiry: OperationExpiry | None = None,
    ) -> PolymarketLeaderboardStanding | None:
        """Read one wallet's P/L and volume board standing, or None when unknown."""
        user = _identifier(wallet, name="wallet", pattern=_WALLET_RE)
        if time_period not in _LEADERBOARD_PERIODS:
            raise ValueError(f"time_period must be one of {_LEADERBOARD_PERIODS}")
        if not isinstance(category, str) or not category.strip():
            raise ValueError("category must be a nonempty string")
        data, observation = await self._v2_object(
            "/v2/leaderboard",
            {"user": user, "time_period": time_period, "category": category},
            expiry=expiry,
        )
        if data is None:
            return None
        if _row_identifier(data, "user_id", _WALLET_RE) != user:
            raise InvalidDataError("Data API v2 leaderboard standing wallet differs from the request")
        volume = _required_decimal(data, "volume")
        if volume < 0:
            raise InvalidDataError("Data API v2 leaderboard volume must be nonnegative")
        return PolymarketLeaderboardStanding(
            user, time_period, category, _required_decimal(data, "pnl"), volume,
            _standing_rank(data, "rank_pnl"), _standing_rank(data, "rank_volume"),
            observation,
        )

    async def _scan_positions(
        self,
        *,
        condition_id: str | None,
        wallet: str | None,
        status: str,
        page_size: int,
        max_pages: int,
        expiry: OperationExpiry,
        observations: list[RequestObservation],
    ) -> tuple[tuple[PolymarketPosition, ...], int, str | None]:
        rows: list[PolymarketPosition] = []
        seen_cursors: set[str] = set()
        cursor: str | None = None
        for page_count in range(1, max_pages + 1):
            page = await self._positions_page(
                condition_id=condition_id,
                wallet=wallet,
                status=status,
                page_size=page_size,
                cursor=cursor,
                expiry=expiry,
            )
            rows.extend(page.rows)
            observations.append(page.observation)
            next_cursor = page.next_cursor
            if next_cursor is None:
                return tuple(rows), page_count, None
            if next_cursor in seen_cursors:
                raise InvalidDataError("Data API v2 repeated a positions cursor")
            seen_cursors.add(next_cursor)
            cursor = next_cursor
        return tuple(rows), max_pages, cursor

    async def _scan_trades(
        self,
        *,
        wallet: str,
        page_size: int,
        max_pages: int,
        expiry: OperationExpiry,
        observations: list[RequestObservation],
    ) -> tuple[tuple[PolymarketWalletTrade, ...], int, str | None]:
        rows: list[PolymarketWalletTrade] = []
        seen_cursors: set[str] = set()
        cursor: str | None = None
        for page_count in range(1, max_pages + 1):
            page = await self._trades_page(
                wallet=wallet, page_size=page_size, cursor=cursor, expiry=expiry
            )
            rows.extend(page.rows)
            observations.append(page.observation)
            next_cursor = page.next_cursor
            if next_cursor is None:
                return tuple(rows), page_count, None
            if next_cursor in seen_cursors:
                raise InvalidDataError("Data API v2 repeated a trades cursor")
            seen_cursors.add(next_cursor)
            cursor = next_cursor
        return tuple(rows), max_pages, cursor

    async def market_participants(
        self,
        condition_id: str,
        *,
        page_size: int = 1000,
        max_pages_per_status: int = 20,
        deadline_s: float = 120.0,
    ) -> PolymarketMarketParticipants:
        """Read OPEN and CLOSED position queries in one Polymarket condition.

        CLOSED rows can retain positive residual balances; use gross holders
        for a current balance observation. The two walks are not an atomic
        historical snapshot. A retained
        cursor means the corresponding walk stopped at the caller's page cap.
        Caps return partial results, not ResultLimitExceededError; check complete.
        """
        condition = _identifier(condition_id, name="condition_id", pattern=_CONDITION_RE)
        _positive_int(page_size, name="page_size", maximum=MAX_V2_PAGE_SIZE)
        _positive_int(max_pages_per_status, name="max_pages_per_status")
        started = datetime.now(timezone.utc)
        expiry = OperationExpiry.bounded(deadline_s)
        observations: list[RequestObservation] = []
        current, current_pages, current_cursor = await self._scan_positions(
            condition_id=condition, wallet=None, status="OPEN", page_size=page_size,
            max_pages=max_pages_per_status, expiry=expiry, observations=observations,
        )
        past, past_pages, past_cursor = await self._scan_positions(
            condition_id=condition, wallet=None, status="CLOSED", page_size=page_size,
            max_pages=max_pages_per_status, expiry=expiry, observations=observations,
        )
        by_wallet: dict[str, tuple[list[PolymarketPosition], list[PolymarketPosition]]] = {}
        for position in current:
            by_wallet.setdefault(position.wallet, ([], []))[0].append(position)
        for position in past:
            by_wallet.setdefault(position.wallet, ([], []))[1].append(position)
        participants = tuple(
            PolymarketParticipant(wallet, tuple(positions[0]), tuple(positions[1]))
            for wallet, positions in sorted(by_wallet.items())
        )
        expiry.checkpoint()
        return PolymarketMarketParticipants(
            condition, participants, current_pages, past_pages,
            current_cursor, past_cursor, started, datetime.now(timezone.utc),
            _provenance(observations),
        )

    async def wallet_history(
        self,
        wallet: str,
        *,
        page_size: int = 1000,
        max_pages_per_feed: int = 20,
        deadline_s: float = 120.0,
    ) -> PolymarketWalletHistory:
        """Read bounded trade and position feeds, which do not reconcile balances.

        Caps return partial results, not ResultLimitExceededError; check complete
        and resume each unfinished feed with its cursor. Failures still raise.
        """
        user = _identifier(wallet, name="wallet", pattern=_WALLET_RE)
        _positive_int(page_size, name="page_size", maximum=MAX_V2_PAGE_SIZE)
        _positive_int(max_pages_per_feed, name="max_pages_per_feed")
        started = datetime.now(timezone.utc)
        expiry = OperationExpiry.bounded(deadline_s)
        observations: list[RequestObservation] = []
        trades, trade_pages, trades_cursor = await self._scan_trades(
            wallet=user, page_size=page_size, max_pages=max_pages_per_feed,
            expiry=expiry, observations=observations,
        )
        current, current_pages, current_cursor = await self._scan_positions(
            condition_id=None, wallet=user, status="OPEN", page_size=page_size,
            max_pages=max_pages_per_feed, expiry=expiry, observations=observations,
        )
        past, past_pages, past_cursor = await self._scan_positions(
            condition_id=None, wallet=user, status="CLOSED", page_size=page_size,
            max_pages=max_pages_per_feed, expiry=expiry, observations=observations,
        )
        expiry.checkpoint()
        return PolymarketWalletHistory(
            user, trades, current, past, trade_pages, current_pages, past_pages,
            trades_cursor, current_cursor, past_cursor, started, datetime.now(timezone.utc),
            _provenance(observations),
        )


__all__ = [
    "AsyncPolymarketDataClient",
    "DEFAULT_DATA_API_MAX_RATE",
    "DEFAULT_DATA_API_PERIOD_SECONDS",
    "MAX_OPEN_INTEREST_MARKETS",
    "MAX_V2_PAGE_SIZE",
    "PolymarketActivityPage",
    "PolymarketHolder",
    "PolymarketHolderGroup",
    "PolymarketHoldersPage",
    "PolymarketLeaderboardEntry",
    "PolymarketLeaderboardPage",
    "PolymarketLeaderboardStanding",
    "PolymarketMarketParticipants",
    "PolymarketMarketTradesPage",
    "PolymarketOpenInterestBatch",
    "PolymarketParticipant",
    "PolymarketPnlPoint",
    "PolymarketPnlSeries",
    "PolymarketPosition",
    "PolymarketUserStats",
    "PolymarketWalletHistory",
    "PolymarketWalletActivity",
    "PolymarketWalletTrade",
    "normalize_condition_ids",
    "normalize_polymarket_open_interest",
]
