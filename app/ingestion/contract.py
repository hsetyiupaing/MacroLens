"""Lightweight validation for indexed GRID feed records."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import PurePosixPath, PureWindowsPath
from typing import Literal


Severity = Literal["error", "warning"]
REQUIRED_INDEX_COLUMNS = ("series_id", "file")
ENVELOPE_METADATA_FIELDS = ("id", "correlationId", "occurredAt")


@dataclass(frozen=True, slots=True)
class ContractDiagnostic:
    """A validation finding located in an index row or feed envelope."""

    source: str
    line_number: int
    code: str
    message: str
    severity: Severity
    event_index: int | None = None

    def __str__(self) -> str:
        location = f"{self.source}:{self.line_number}"
        if self.event_index is not None:
            location += f":event[{self.event_index}]"
        return f"{location}: {self.severity}: {self.message} [{self.code}]"


def _diagnostic(
    source: str,
    line_number: int,
    code: str,
    message: str,
    severity: Severity,
    *,
    event_index: int | None = None,
) -> ContractDiagnostic:
    return ContractDiagnostic(
        source=source,
        line_number=line_number,
        code=code,
        message=message,
        severity=severity,
        event_index=event_index,
    )


def validate_index_header(
    fieldnames: Sequence[str] | None,
    *,
    source: str,
) -> tuple[ContractDiagnostic, ...]:
    """Check that a series index exposes the columns needed to select feeds."""
    if fieldnames is None:
        return (
            _diagnostic(
                source,
                1,
                "missing_index_header",
                "series index has no header row",
                "error",
            ),
        )

    missing = sorted(set(REQUIRED_INDEX_COLUMNS) - set(fieldnames))
    if not missing:
        return ()
    return (
        _diagnostic(
            source,
            1,
            "missing_index_columns",
            "series index is missing required columns: " + ", ".join(missing),
            "error",
        ),
    )


def validate_series_row(
    row: Mapping[str, object],
    *,
    source: str,
    line_number: int,
) -> tuple[ContractDiagnostic, ...]:
    """Check required series-index values while leaving other metadata untouched."""
    diagnostics: list[ContractDiagnostic] = []
    series_id = row.get("series_id")
    if not isinstance(series_id, str) or not series_id.strip():
        diagnostics.append(
            _diagnostic(
                source,
                line_number,
                "missing_series_id",
                "series index row must have a non-empty 'series_id'",
                "error",
            )
        )

    feed = row.get("file")
    if not isinstance(feed, str) or not feed.strip():
        diagnostics.append(
            _diagnostic(
                source,
                line_number,
                "missing_feed_path",
                "series index row must have a non-empty 'file' path",
                "error",
            )
        )
    else:
        posix_path = PurePosixPath(feed)
        windows_path = PureWindowsPath(feed)
        if (
            posix_path.is_absolute()
            or windows_path.is_absolute()
            or windows_path.drive
            or "\\" in feed
            or ".." in posix_path.parts
            or ".." in windows_path.parts
        ):
            diagnostics.append(
                _diagnostic(
                    source,
                    line_number,
                    "unsafe_feed_path",
                    "series index feed path must be relative to the data repository",
                    "error",
                )
            )
        elif not feed.endswith(".jsonl.zst"):
            diagnostics.append(
                _diagnostic(
                    source,
                    line_number,
                    "unexpected_feed_format",
                    "series index feed path must identify a .jsonl.zst GRID feed",
                    "error",
                )
            )

    return tuple(diagnostics)


def validate_envelope(
    envelope: object,
    *,
    source: str,
    line_number: int,
    expected_series_id: str | None = None,
) -> tuple[ContractDiagnostic, ...]:
    """Validate one decoded envelope without modifying or filtering its contents."""
    if not isinstance(envelope, Mapping):
        return (
            _diagnostic(
                source,
                line_number,
                "envelope_not_object",
                "envelope must be a JSON object",
                "error",
            ),
        )

    diagnostics: list[ContractDiagnostic] = []
    for field in ENVELOPE_METADATA_FIELDS:
        value = envelope.get(field)
        if not isinstance(value, str) or not value.strip():
            diagnostics.append(
                _diagnostic(
                    source,
                    line_number,
                    f"missing_envelope_{field}",
                    f"envelope field '{field}' is missing or is not a non-empty string",
                    "warning",
                )
            )

    series_id = envelope.get("seriesId")
    if not isinstance(series_id, str) or not series_id.strip():
        diagnostics.append(
            _diagnostic(
                source,
                line_number,
                "missing_envelope_series_id",
                "envelope field 'seriesId' is missing or is not a non-empty string",
                "warning",
            )
        )
    elif expected_series_id is not None and series_id != expected_series_id:
        diagnostics.append(
            _diagnostic(
                source,
                line_number,
                "series_id_mismatch",
                "envelope 'seriesId' does not match the indexed series_id",
                "warning",
            )
        )

    sequence_number = envelope.get("sequenceNumber")
    if type(sequence_number) is not int or sequence_number < 1:
        diagnostics.append(
            _diagnostic(
                source,
                line_number,
                "invalid_sequence_number",
                "envelope 'sequenceNumber' must be a positive integer",
                "warning",
            )
        )

    events = envelope.get("events")
    if "events" not in envelope:
        diagnostics.append(
            _diagnostic(
                source,
                line_number,
                "missing_events",
                "envelope is missing its 'events' list",
                "error",
            )
        )
        return tuple(diagnostics)
    if not isinstance(events, list):
        diagnostics.append(
            _diagnostic(
                source,
                line_number,
                "events_not_list",
                "envelope 'events' must be a list",
                "error",
            )
        )
        return tuple(diagnostics)
    if not events:
        diagnostics.append(
            _diagnostic(
                source,
                line_number,
                "empty_events",
                "envelope 'events' must contain at least one event",
                "error",
            )
        )
        return tuple(diagnostics)

    for event_index, event in enumerate(events, start=1):
        if not isinstance(event, Mapping):
            diagnostics.append(
                _diagnostic(
                    source,
                    line_number,
                    "event_not_object",
                    "event must be a JSON object",
                    "error",
                    event_index=event_index,
                )
            )
            continue
        diagnostics.extend(
            _validate_event(
                event,
                source=source,
                line_number=line_number,
                event_index=event_index,
            )
        )

    return tuple(diagnostics)


def _validate_event(
    event: Mapping[str, object],
    *,
    source: str,
    line_number: int,
    event_index: int,
) -> tuple[ContractDiagnostic, ...]:
    diagnostics: list[ContractDiagnostic] = []
    event_type = event.get("type")
    if not isinstance(event_type, str) or not event_type.strip():
        diagnostics.append(
            _diagnostic(
                source,
                line_number,
                "invalid_event_type",
                "event must have a non-empty string 'type'",
                "error",
                event_index=event_index,
            )
        )
    else:
        actor = event.get("actor")
        target = event.get("target")
        action = event.get("action")
        actor_type = actor.get("type") if isinstance(actor, Mapping) else None
        target_type = target.get("type") if isinstance(target, Mapping) else None

        if isinstance(actor, Mapping) and not _non_empty_string(actor.get("id")):
            diagnostics.append(
                _diagnostic(
                    source,
                    line_number,
                    "missing_actor_id",
                    "event actor has no non-empty string 'id'",
                    "warning",
                    event_index=event_index,
                )
            )
        if isinstance(target, Mapping) and not _non_empty_string(target.get("id")):
            diagnostics.append(
                _diagnostic(
                    source,
                    line_number,
                    "missing_target_id",
                    "event target has no non-empty string 'id'",
                    "warning",
                    event_index=event_index,
                )
            )

        if not all(
            _non_empty_string(value)
            for value in (actor_type, action, target_type)
        ):
            diagnostics.append(
                _diagnostic(
                    source,
                    line_number,
                    "event_type_unverifiable",
                    "event type cannot be checked against actor, action, and target",
                    "warning",
                    event_index=event_index,
                )
            )
        else:
            expected_type = f"{actor_type}-{action}-{target_type}"
            if event_type != expected_type:
                diagnostics.append(
                    _diagnostic(
                        source,
                        line_number,
                        "event_type_mismatch",
                        "event 'type' contradicts actor.type, action, and target.type",
                        "warning",
                        event_index=event_index,
                    )
                )

    if not _non_empty_string(event.get("id")):
        diagnostics.append(
            _diagnostic(
                source,
                line_number,
                "missing_event_id",
                "event has no non-empty string 'id'",
                "warning",
                event_index=event_index,
            )
        )

    if "includesFullState" not in event:
        diagnostics.append(
            _diagnostic(
                source,
                line_number,
                "missing_full_state_flag",
                "event is missing the 'includesFullState' flag",
                "warning",
                event_index=event_index,
            )
        )
    elif not isinstance(event["includesFullState"], bool):
        diagnostics.append(
            _diagnostic(
                source,
                line_number,
                "invalid_full_state_flag",
                "event 'includesFullState' must be a boolean",
                "warning",
                event_index=event_index,
            )
        )
    elif event["includesFullState"] and "seriesState" not in event:
        diagnostics.append(
            _diagnostic(
                source,
                line_number,
                "missing_full_state",
                "event marks a full state but has no 'seriesState' value",
                "warning",
                event_index=event_index,
            )
        )

    return tuple(diagnostics)


def _non_empty_string(value: object) -> bool:
    return isinstance(value, str) and bool(value.strip())