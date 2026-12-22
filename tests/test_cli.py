from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
import re

import pytest

from typer.testing import CliRunner

from pmkt.cli.app import app


PUBLIC_COMMANDS = {
    "collect-books",
    "collect-kalshi-books",
    "compute-features",
    "dataset",
    "ingest-kalshi-markets",
    "ingest-kalshi-historical-markets",
    "ingest-markets",
    "ingest-markets-keyset",
    "inspect-raw-capture",
    "markets",
    "query",
    "record-topbooks",
    "record-market",
    "record-raw-ws",
    "resolve-market-resolutions",
    "schema",
}

PRIVATE_COMMANDS = {
    "alerts",
    "canary-submit",
    "deployment",
    "drift-probe",
    "kill-switch",
    "ledger",
    "live-ladder",
    "match",
    "match-markets",
    "polymarket-auth",
    "runtime-backup",
    "soak",
}


def test_public_cli_registers_only_core_command_families() -> None:
    registered = {command.name for command in app.registered_commands}
    registered.update(group.name for group in app.registered_groups)

    assert PUBLIC_COMMANDS == registered
    assert PRIVATE_COMMANDS.isdisjoint(registered)


@pytest.mark.parametrize("complete", [True, False])
def test_record_market_reads_its_part_of_the_selection(monkeypatch, tmp_path, complete):
    calls = []

    async def record_markets(source, **options):
        calls.append((source.levels, options))
        return complete

    monkeypatch.setattr("pmkt.cli.streaming.record_markets", record_markets)
    selection = tmp_path / "selection.json"
    selection.write_text('{"polymarket": {"include": {"tag": ["politics"]}}, "kalshi": {}}')
    result = CliRunner().invoke(app, [
        "record-market", "--venue", "polymarket", "--out", str(tmp_path), "--recorder", "the-recorder",
        "--selection", str(selection), "--end-utc", "2026-12-23T10:00:00Z",
    ])

    assert result.exit_code == (0 if complete else 1), result.output
    assert calls == [(("tag", "event", "market"), {
        "venue": "polymarket",
        "url": "wss://ws-subscriptions-clob.polymarket.com/ws/market",
        "out": tmp_path,
        "settings": {"include": {"tag": ["politics"]}},
        "command": ["the-recorder"],
        "auth": None,
        "end": datetime(2026, 12, 23, 10, tzinfo=timezone.utc),
    })]


@pytest.mark.parametrize(
    "option,value,problem",
    [
        ("--end-utc", "2026-12-23T10:00:00", "needs a time zone"),
        ("--selection", '{"kalshi": {"include": {"tag": ["politics"]}}}', "unknown selection entry 'tag'"),
        ("--selection", '{"kalshy": {}}', "unknown selection entry 'kalshy'"),
        ("--venue", "kalshi", "requires --header-provider"),
    ],
)
def test_record_market_refuses_wrong_input_before_any_request(monkeypatch, tmp_path, option, value, problem):
    monkeypatch.setenv("COLUMNS", "200")
    monkeypatch.setattr("pmkt._http.HttpClient._request", lambda *_, **__: pytest.fail("no request expected"))
    if option == "--selection":
        path = tmp_path / "selection.json"
        path.write_text(value)
        value = str(path)
    provider = [] if option == "--venue" else ["--header-provider", "test_cli:_NoLogin"]
    result = CliRunner().invoke(app, ["record-market", "--venue", "kalshi", "--out", str(tmp_path), *provider, option, value])
    assert result.exit_code != 0
    # GitHub's runners get coloured output.
    output = re.sub(r"\x1b\[[0-9;]*m", "", result.output)
    assert problem in " ".join(output.split())


class _NoLogin:
    def headers_for_get(self, path):
        raise AssertionError("no login expected")


def test_public_cli_help_is_available() -> None:
    result = CliRunner().invoke(app, ["--help"])

    assert result.exit_code == 0, result.output
    for command in PUBLIC_COMMANDS:
        assert command in result.output


def test_offset_ingest_uses_page_budget_after_short_response(monkeypatch, tmp_path):
    import httpx
    import pandas as pd
    from pmkt.cli import ingest
    from pmkt.exchanges.polymarket.gamma import AsyncGammaClient

    def handler(request):
        offset = int(request.url.params["offset"])
        return httpx.Response(200, json=[
            {"id": str(i), "conditionId": f"0x{i:064x}", "question": f"Market {i}?"}
            for i in range(offset, min(offset + 2, 5))
        ])

    monkeypatch.setattr(ingest, "AsyncGammaClient", lambda **_: AsyncGammaClient(
        transport=httpx.MockTransport(handler)))
    out = tmp_path / "markets.parquet"
    result = CliRunner().invoke(
        app, ["ingest-markets", "--out", str(out), "--pages", "2", "--limit", "3"]
    )

    assert result.exit_code == 0, result.output
    assert pd.read_parquet(out)["market_id"].tolist() == ["0", "1", "2", "3"]


@pytest.mark.parametrize("closed,cap,scenario,complete", [
    (None, None, "normal", True),
    ("any", None, "normal", True),
    ("any", 2, "normal", True),
    ("open", None, "normal", True),
    ("closed", None, "normal", True),
    ("any", 1, "cap_open", False),
    ("any", 2, "cap_closed", False),
    ("any", None, "duplicate", False),
    ("any", None, "failed_closed", False),
    ("any", None, "empty_cursor", True),
])
def test_keyset_closed_partitions(monkeypatch, tmp_path, closed, cap, scenario, complete):
    import json
    import httpx
    import pandas as pd
    import pmkt.cli.ingest as ingest
    from pmkt.exchanges.polymarket.gamma import AsyncGammaClient

    seen = []
    def handler(request):
        status = request.url.params.get("closed")
        assert status in {"true", "false"}
        seen.append(status)
        cursor = None
        if scenario == "failed_closed" and status == "true":
            return httpx.Response(200, json={"markets": "bad"})
        if scenario == "empty_cursor" and status == "false" and not request.url.params.get("after_cursor"):
            return httpx.Response(200, json={"markets": [], "next_cursor": "next"})
        if (scenario == "cap_open" and status == "false") or (scenario == "cap_closed" and status == "true"):
            cursor = "next"
        market_id = "same" if scenario == "duplicate" else status
        return httpx.Response(200, json={"markets": [{
            "id": market_id, "conditionId": "condition-" + market_id,
            "question": "Test?", "closed": status == "true",
            "outcomes": '["Yes", "No"]',
            "clobTokenIds": '["yes", "no"]',
        }], "next_cursor": cursor})

    monkeypatch.setattr(ingest, "AsyncGammaClient", lambda **kw: AsyncGammaClient(
        base_url="https://gamma.example", transport=httpx.MockTransport(handler)))
    out = tmp_path / "markets.parquet"
    manifest = tmp_path / "manifest.json"
    evidence = tmp_path / "evidence.parquet"
    args = ["ingest-markets-keyset", "--out", str(out), "--manifest-out", str(manifest),
            "--contract-evidence-out", str(evidence)]
    if closed is not None:
        args += ["--closed", closed]
    if cap is not None:
        args += ["--max-pages", str(cap)]
    result = CliRunner().invoke(app, args)
    assert (result.exit_code == 0) == (scenario not in {"duplicate", "failed_closed"}), result.exception
    metadata = json.loads(manifest.read_text())
    assert metadata["collection_complete"] is complete
    partitions = metadata["partitions"]
    assert [p["closed"] for p in partitions] == ([False] if closed == "open" else [True] if closed == "closed" else [False, True])
    source = json.loads((tmp_path / "evidence.parquet.bundle" / "source_collection_manifest.json").read_text())
    assert source["partitions"] == partitions
    assert source["collection_complete"] is complete
    if complete:
        expected = {"false"} if closed == "open" else {"true"} if closed == "closed" else {"false", "true"}
        assert set(pd.read_parquet(out)["market_id"]) == expected
        assert all(p["complete"] for p in partitions)
    if scenario == "cap_open":
        assert partitions[0]["continuation_cursor"] == "next"
        assert partitions[1]["stop_reason"] == "not_started"
    if scenario == "cap_closed":
        assert partitions[0]["complete"] is True
        assert partitions[1]["continuation_cursor"] == "next"
    if scenario in {"duplicate", "failed_closed"}:
        assert partitions[1]["stop_reason"] == "error"


@pytest.mark.asyncio
@pytest.mark.parametrize("closed_pages", [0, 1])
async def test_keyset_cancellation_keeps_closed_partition_incomplete(
    monkeypatch, tmp_path, closed_pages
):
    import asyncio
    import json

    import httpx
    import pandas as pd
    import pmkt.cli.ingest as ingest
    from pmkt.exchanges.polymarket.gamma import AsyncGammaClient

    waiting = asyncio.Event()
    closed_calls = 0

    async def handler(request):
        nonlocal closed_calls
        closed = request.url.params["closed"] == "true"
        if closed:
            closed_calls += 1
            if closed_calls > closed_pages:
                waiting.set()
                await asyncio.Event().wait()
        market_id = "closed" if closed else "open"
        return httpx.Response(200, json={
            "markets": [{
                "id": market_id, "conditionId": "condition-" + market_id,
                "question": "Test?", "closed": closed,
                "outcomes": '["Yes", "No"]', "clobTokenIds": '["yes", "no"]',
            }],
            "next_cursor": "next" if closed else None,
        })

    monkeypatch.setattr(ingest, "AsyncGammaClient", lambda **kw: AsyncGammaClient(
        base_url="https://gamma.example", transport=httpx.MockTransport(handler)))
    out = tmp_path / "markets.parquet"
    manifest = tmp_path / "manifest.json"
    evidence = tmp_path / "evidence.parquet"
    task = asyncio.create_task(ingest._ingest_markets_keyset_async(
        out, limit=100, closed=None, max_pages=None,
        manifest_out=manifest, contract_evidence_out=evidence,
    ))
    try:
        await asyncio.wait_for(waiting.wait(), timeout=5)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, timeout=5)
    finally:
        if not task.done():
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    metadata = json.loads(manifest.read_text())
    source = json.loads((tmp_path / "evidence.parquet.bundle"
                         / "source_collection_manifest.json").read_text())
    for document in (metadata, source):
        assert document["collection_complete"] is False
        assert document["stop_reason"] == "cancelled"
        assert document["partitions"][0]["complete"] is True
        assert document["partitions"][1]["complete"] is False
        assert document["partitions"][1]["stop_reason"] == "cancelled"
        assert document["partitions"][1]["page_count"] == closed_pages
    assert set(pd.read_parquet(out)["market_id"]) == (
        {"open", "closed"} if closed_pages else {"open"}
    )


def test_cli_commands_doc_covers_root_inventory() -> None:
    docs = Path("CLI_COMMANDS.md").read_text(encoding="utf-8")
    registered = {command.name for command in app.registered_commands}
    registered.update(group.name for group in app.registered_groups)
    # Groups are documented with their subcommands, e.g. `schema list|show`.
    missing = [
        name
        for name in sorted(str(name) for name in registered)
        if re.search(rf"`{re.escape(name)}[` ]", docs) is None
    ]

    assert missing == []



@pytest.mark.parametrize("explicit", [False, True])
def test_feature_cli_only_forwards_supplied_windows(monkeypatch, tmp_path, explicit):
    import pandas as pd
    from pmkt.cli import features as cli
    calls = []

    def compute(frame, **kwargs):
        calls.append(kwargs)
        return pd.DataFrame()

    monkeypatch.setattr(cli, "read_parquet", lambda path: pd.DataFrame())
    monkeypatch.setattr(cli, "write_parquet", lambda frame, path, **kwargs: path)
    monkeypatch.setattr(cli, "compute_features", compute)
    args = ["compute-features", "--books", str(tmp_path / "unused"), "--out", str(tmp_path / "out")]
    if explicit:
        args += ["--bar-seconds", "0", "--window-seconds", "0"]
    result = CliRunner().invoke(app, args)
    assert result.exit_code == 0, result.output
    assert calls == ([{"bar_seconds": 0, "window_seconds": 0}] if explicit else [{}])
