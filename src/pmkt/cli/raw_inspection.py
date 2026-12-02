"""Offline inspection of sealed raw WebSocket evidence."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Annotated

import typer

from pmkt.streaming.raw_reader import RawCaptureError, _LOSS_EVENTS, inspect_session

# The CLI already exits 2 on usage errors, so recorded gaps use another code.
VERIFIED_WITH_GAPS_EXIT_CODE = 3


def inspect_raw_capture(
    session: Annotated[Path, typer.Argument(help="Raw capture session directory.")],
) -> None:
    """Verify sealed chunks and print counts, gaps and incomplete files as JSON.

    Exit 0: verified, no recorded gaps. Exit 1: verification failed or nothing
    to verify. Exit 3: verified, with missing chunks (including an archived
    prefix), incomplete files, or recorded sequence, queue or disk-pause gaps.
    """
    try:
        report = inspect_session(session)
    except RawCaptureError as exc:
        typer.echo(f"FAILED: {exc}", err=True)
        raise typer.Exit(1) from exc
    typer.echo(json.dumps(report, indent=2, sort_keys=True))
    if not report["sealed_chunk_count"]:
        raise typer.Exit(1)
    if (
        report["chunk_gaps"]
        or report["incomplete_files"]
        or _LOSS_EVENTS.intersection(report["local_event_counts"])
    ):
        raise typer.Exit(VERIFIED_WITH_GAPS_EXIT_CODE)
