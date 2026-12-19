from __future__ import annotations

from decimal import Decimal
from typing import Any, Literal, Sequence
from urllib.parse import quote
from uuid import uuid4

import httpx
from pmkt.exchanges._requests import VenueRequests
from aiolimiter import AsyncLimiter

from pmkt.runtime import RequestPolicy
from pmkt._http import HttpClient
from pmkt.runtime import OperationExpiry
from pmkt.config import PmktConfig
from pmkt.errors import MarketNotFoundError
from pmkt.exchanges.polymarket._workflow import (
    clob_book_identities,
    normalize_clob_book,
)
from pmkt.models import OrderBook
from pmkt.records import (
    BookSnapshot,
    PolymarketInstrumentRef,
    RequestObservation,
)


# Conservative client pacing retained for CLOB public reads, not a venue quota.
DEFAULT_CLOB_MAX_RATE = 10
DEFAULT_CLOB_PERIOD_SECONDS = 1


class AsyncClobClient:
    """CLOB API client (market data endpoints)."""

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
            else config.clob_api_url
            if config is not None
            else PmktConfig().clob_api_url
        )
        self.transport = transport
        self.limiter = limiter if limiter is not None else AsyncLimiter(
            DEFAULT_CLOB_MAX_RATE, DEFAULT_CLOB_PERIOD_SECONDS
        )
        http_overrides: dict[str, Any] = {}
        if timeout_s is not None:
            http_overrides["timeout_s"] = timeout_s
        self._http = HttpClient(
            base_url=self.base_url,
            transport=self.transport,
            limiter=self.limiter,
            **http_overrides,
            request_policy=request_policy,
            retryable_post_paths={"/books"},
        )
        self._requests = VenueRequests(self._http, venue="polymarket", service="clob")

    async def close(self) -> None:
        await self._http.close()

    def __enter__(self) -> "AsyncClobClient":
        raise RuntimeError("Use 'async with' for AsyncClobClient.")

    async def __aenter__(self) -> "AsyncClobClient":
        await self._http.__aenter__()
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        await self.close()

    async def book(
        self, token_id: str, *, expiry: OperationExpiry | None = None
    ) -> OrderBook:
        data = await self._http.request_json(
            "GET", "/book", params={"token_id": token_id}, expiry=expiry
        )
        if not isinstance(data, dict):
            raise TypeError(f"Expected dict, got {type(data)}")
        return OrderBook(**data)

    async def get_book(
        self,
        instrument: PolymarketInstrumentRef,
        *,
        depth: int | None = None,
        deadline_s: float = 30.0,
    ) -> BookSnapshot:
        """Fetch one strictly validated, normalized CLOB token book."""

        if not isinstance(instrument, PolymarketInstrumentRef):
            raise TypeError("instrument must be a PolymarketInstrumentRef")
        if depth is not None:
            if isinstance(depth, bool) or not isinstance(depth, int):
                raise TypeError("depth must be an int or None")
            if depth <= 0:
                raise ValueError("depth must be positive")
        expiry = OperationExpiry.bounded(deadline_s)
        observations: list[RequestObservation] = []
        try:
            payload, observation = await self._requests.request_json_observed(
                "GET",
                "/book",
                request_id=f"clob-book-{uuid4().hex}",
                endpoint_template="/book",
                effective_parameters={"token_id": instrument.token_id},
                params={"token_id": instrument.token_id},
                expiry=expiry,
                response_identities=lambda value: clob_book_identities(
                    value, instrument=instrument
                ),
                record_observation=observations.append,
                parse_float=Decimal,
            )
        except httpx.HTTPStatusError as exc:
            if exc.response.status_code == 404:
                raise MarketNotFoundError(
                    venue="polymarket",
                    identifier=instrument.token_id,
                    lookup_scope="CLOB current token book",
                ) from exc
            raise
        expiry.checkpoint()
        result = normalize_clob_book(
            payload,
            instrument=instrument,
            depth=depth,
            observation=observation,
            expiry=expiry,
        )
        expiry.checkpoint()
        return result

    async def books(
        self, token_ids: Sequence[str], *, expiry: OperationExpiry | None = None
    ) -> list[OrderBook]:
        payload = [{"token_id": str(token_id)} for token_id in token_ids]
        data = await self._http.request_json(
            "POST", "/books", json=payload, expiry=expiry
        )
        if not isinstance(data, list):
            raise TypeError(f"Expected list, got {type(data)}")
        return [OrderBook(**item) for item in data if isinstance(item, dict)]

    async def clob_market_info(
        self, condition_id: str, *, expiry: OperationExpiry | None = None
    ) -> dict[str, Any]:
        data = await self._http.request_json(
            "GET", f"/markets/{quote(condition_id, safe='')}", expiry=expiry
        )
        if not isinstance(data, dict):
            raise TypeError(f"Expected dict, got {type(data)}")
        return data

    async def price(
        self,
        token_id: str,
        side: Literal["BUY", "SELL"],
        *,
        expiry: OperationExpiry | None = None,
    ) -> dict[str, Any]:
        data = await self._http.request_json(
            "GET", "/price", params={"token_id": token_id, "side": side}, expiry=expiry
        )
        if not isinstance(data, dict):
            raise TypeError(f"Expected dict, got {type(data)}")
        return data

    async def midpoint(
        self, token_id: str, *, expiry: OperationExpiry | None = None
    ) -> dict[str, Any]:
        data = await self._http.request_json(
            "GET", "/midpoint", params={"token_id": token_id}, expiry=expiry
        )
        if not isinstance(data, dict):
            raise TypeError(f"Expected dict, got {type(data)}")
        return data

    async def fee_rate(
        self, token_id: str, *, expiry: OperationExpiry | None = None
    ) -> dict[str, Any]:
        data = await self._http.request_json(
            "GET", f"/fee-rate/{token_id}", params=None, expiry=expiry
        )
        if not isinstance(data, dict):
            raise TypeError(f"Expected dict, got {type(data)}")
        if "base_fee" not in data:
            raise ValueError("Polymarket fee-rate response is missing base_fee")
        return data
