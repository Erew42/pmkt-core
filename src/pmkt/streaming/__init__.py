"""Public market feeds and recording."""
from __future__ import annotations

from importlib import import_module
from typing import Any

_EXPORTS = {
    **dict.fromkeys(("FeedPreflightReport", "FeedRecoveryAction", "FeedShardHealth", "LiveFeedSupervisor", "SubscriptionPlanValidation", "SubscriptionPlanValidator"), "supervisor"),
    **dict.fromkeys(("BookFrameObservation", "ManagedBookFeed", "PublicBook", "PublicBookHealth"), "managed_feed"),
    **dict.fromkeys(("RawCaptureReplay", "ReplayGap"), "book_replay"),
    "NonblockingCaptureSink": "raw_capture",
    "RecordingOptions": "recording",
    "capture_raw_ws": "raw_capture",
    "export_recording": "recording_store",
}
__all__ = list(_EXPORTS)


def __getattr__(name: str) -> Any:
    if name not in _EXPORTS:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    value = getattr(import_module(f"pmkt.streaming.{_EXPORTS[name]}"), name)
    globals()[name] = value
    return value
