"""Conservative normalization of one indexed GRID feed at a time."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from copy import deepcopy
from dataclasses import dataclass, field, replace
from itertools import chain
from typing import Protocol, cast

from app.ingestion.contract import ContractDiagnostic
from app.ingestion.models import (
    EntityReference,
    JSONValue,
    NormalizedEvent,
    NormalizedGame,
    NormalizedMatch,
    NormalizedSession,
    Player,
    QualityFinding,
    QualitySeverity,
    ResultStatus,
    SessionStatus,
    SourceEventRef,
    StateTransition,
    Team,
    TransitionKind,
)
from app.ingestion.reader import IngestedEnvelope


SESSION_START_TYPE = "grid-started-feed"
SESSION_END_TYPE = "grid-ended-feed"


@dataclass(slots=True)
class _SessionBuilder:
    session_id: str
    series_id: str
    game: str
    ordinal: int
    status: SessionStatus
    events: list[NormalizedEvent] = field(default_factory=list)
    quality: list[QualityFinding] = field(default_factory=list)
    state: dict[str, JSONValue] | None = None
    state_is_full: bool = False
    last_sequence: int | None = None
    last_sequence_line: int | None = None
    envelope_ids: set[str] = field(default_factory=set)
    last_envelope_id_line: int | None = None
    event_ids: set[str] = field(default_factory=set)


def normalize_feed(envelopes: Iterable[IngestedEnvelope]) -> NormalizedMatch:
    """Normalize all envelopes from exactly one indexed feed.

    The input is consumed to its end. If it comes directly from a
    ``GridFeedReader``, callers must still inspect that reader's final status;
    the reader remains authoritative if a later indexed input fails.
    """
    iterator = iter(envelopes)
    try:
        first = next(iterator)
    except StopIteration as error:
        raise ValueError("normalize_feed requires at least one envelope") from error

    source = first.source
    identity = (source.game, source.series_id, source.feed_path, source.index_path)
    inputs = chain((first,), iterator)
    sessions: list[_SessionBuilder] = []
    teams: dict[str, Team] = {}
    players: dict[str, Player] = {}
    match_quality: list[QualityFinding] = []
    current: _SessionBuilder | None = None

    def finding(
        code: str,
        message: str,
        *,
        builder: _SessionBuilder | None = None,
        reference: SourceEventRef | None = None,
        severity: QualitySeverity = QualitySeverity.WARNING,
        diagnostic: ContractDiagnostic | None = None,
    ) -> None:
        item = QualityFinding(
            code=code,
            message=message,
            severity=severity,
            source=reference,
            diagnostic=diagnostic,
        )
        match_quality.append(item)
        if builder is not None:
            builder.quality.append(item)

    def new_session(status: SessionStatus) -> _SessionBuilder:
        ordinal = len(sessions) + 1
        builder = _SessionBuilder(
            session_id=f"{source.game}:{source.series_id}:session-{ordinal}",
            series_id=source.series_id,
            game=source.game,
            ordinal=ordinal,
            status=status,
        )
        sessions.append(builder)
        return builder

    for envelope_record in inputs:
        envelope_source = envelope_record.source
        record_identity = (
            envelope_source.game,
            envelope_source.series_id,
            envelope_source.feed_path,
            envelope_source.index_path,
        )
        if record_identity != identity:
            raise ValueError("normalize_feed input contains more than one indexed feed")

        envelope = envelope_record.envelope
        occurred_at = _optional_string(envelope.get("occurredAt"))
        sequence = _optional_positive_int(envelope.get("sequenceNumber"))
        raw_events = envelope.get("events")
        if not isinstance(raw_events, list):
            finding(
                "events_not_list",
                "envelope events are not a list and could not be normalized",
            )
            continue

        event_builders: dict[int, tuple[_SessionBuilder, SourceEventRef | None]] = {}
        for event_position, raw_event in enumerate(raw_events, start=1):
            if not isinstance(raw_event, Mapping):
                if current is None or current.status is SessionStatus.CLOSED:
                    current = new_session(SessionStatus.INCOMPLETE)
                reference = SourceEventRef(
                    envelope_source, event_position=event_position
                )
                event_builders[event_position] = (current, reference)
                finding(
                    "event_not_object",
                    "event is not an object and was retained only as a quality finding",
                    builder=current,
                    reference=reference,
                )
                continue

            raw = _json_object(raw_event)
            event_type = _optional_string(raw.get("type"))
            is_start = event_type == SESSION_START_TYPE
            is_end = event_type == SESSION_END_TYPE

            if is_start:
                if current is not None and current.status in (
                    SessionStatus.OPEN,
                    SessionStatus.INCOMPLETE,
                ):
                    current.status = SessionStatus.INCOMPLETE
                    finding(
                        "session_restarted_before_end",
                        "a new explicit session start appeared before the previous session ended",
                        builder=current,
                    )
                current = new_session(SessionStatus.OPEN)
            elif current is None or current.status is SessionStatus.CLOSED:
                current = new_session(
                    SessionStatus.CONTRADICTORY
                    if is_end
                    else SessionStatus.INCOMPLETE
                )
                finding(
                    "session_end_without_start"
                    if is_end
                    else "session_start_missing",
                    "feed session end has no matching start marker"
                    if is_end
                    else "events precede a start marker or follow an end marker",
                    builder=current,
                    severity=(
                        QualitySeverity.ERROR
                        if is_end
                        else QualitySeverity.WARNING
                    ),
                )

            reference = SourceEventRef(
                source=envelope_source,
                event_position=event_position,
                event_id=_optional_string(raw.get("id")),
            )
            event_builders[event_position] = (current, reference)
            envelope_id = _optional_string(envelope.get("id"))
            if current.last_envelope_id_line != envelope_source.feed_line_number:
                if envelope_id is not None:
                    if envelope_id in current.envelope_ids:
                        finding(
                            "duplicate_envelope_id",
                            f"envelope ID {envelope_id!r} occurs more than once in this session",
                            builder=current,
                            reference=reference,
                        )
                    current.envelope_ids.add(envelope_id)
                current.last_envelope_id_line = envelope_source.feed_line_number
            _check_sequence(current, sequence, envelope_source.feed_line_number, finding)

            event_id = reference.event_id
            if event_id is not None:
                if event_id in current.event_ids:
                    finding(
                        "duplicate_event_id",
                        f"event ID {event_id!r} occurs more than once in this session",
                        builder=current,
                        reference=reference,
                    )
                current.event_ids.add(event_id)

            actor = _entity_reference(raw.get("actor"), source.game, source.series_id, current.session_id)
            target = _entity_reference(raw.get("target"), source.game, source.series_id, current.session_id)
            action = _optional_string(raw.get("action"))
            transition = _state_transition(
                raw,
                reference,
                current,
                finding,
                is_reversal=bool(action and "!" in action),
            )
            event = NormalizedEvent(
                reference=reference,
                event_type=event_type,
                occurred_at=occurred_at,
                sequence_number=sequence,
                actor=actor,
                target=target,
                action=action,
                raw=raw,
                transition=transition,
            )
            current.events.append(event)
            _collect_entities(actor, teams, players)
            _collect_entities(target, teams, players)

            if is_end:
                if current.status is SessionStatus.OPEN:
                    current.status = SessionStatus.CLOSED
                elif current.status is not SessionStatus.CONTRADICTORY:
                    current.status = SessionStatus.CONTRADICTORY
                    finding(
                        "session_end_without_start",
                        "session end marker has no matching start marker",
                        builder=current,
                        reference=reference,
                        severity=QualitySeverity.ERROR,
                    )

        for diagnostic in envelope_record.diagnostics:
            target_builder: _SessionBuilder | None = None
            reference: SourceEventRef | None = None
            if diagnostic.event_index is not None:
                target_builder, reference = event_builders.get(
                    diagnostic.event_index, (None, None)
                )
            elif event_builders:
                target_builder, _ = event_builders[min(event_builders)]
            severity = (
                QualitySeverity.ERROR
                if diagnostic.severity == "error"
                else QualitySeverity.WARNING
            )
            finding(
                diagnostic.code,
                diagnostic.message,
                builder=target_builder,
                reference=reference,
                severity=severity,
                diagnostic=diagnostic,
            )

    normalized_sessions: list[NormalizedSession] = []
    for builder in sessions:
        linked_events = _link_reversals(builder, finding)
        final_state = deepcopy(builder.state) if builder.state is not None else None
        result_status, result = _qualify_result(builder, final_state, finding)
        game_record = NormalizedGame(
            game_id=builder.session_id,
            session_id=builder.session_id,
            final_state=deepcopy(final_state),
            final_state_is_full=builder.state_is_full,
            result_status=result_status,
            result=deepcopy(result),
        )
        transitions = tuple(
            event.transition for event in linked_events if event.transition is not None
        )
        normalized_sessions.append(
            NormalizedSession(
                session_id=builder.session_id,
                series_id=builder.series_id,
                game=builder.game,
                ordinal=builder.ordinal,
                status=builder.status,
                events=tuple(linked_events),
                games=(game_record,),
                transitions=transitions,
                final_state=final_state,
                final_state_is_full=builder.state_is_full,
                result_status=result_status,
                result=deepcopy(result),
                quality=tuple(builder.quality),
            )
        )

    return NormalizedMatch(
        match_id=f"{source.game}:{source.series_id}",
        series_id=source.series_id,
        game=source.game,
        index_metadata=dict(first.index_metadata),
        sessions=tuple(normalized_sessions),
        teams=tuple(teams.values()),
        players=tuple(players.values()),
        quality=tuple(match_quality),
    )


def _check_sequence(
    builder: _SessionBuilder,
    sequence: int | None,
    line_number: int,
    finding: CallableFinding,
) -> None:
    if sequence is None or builder.last_sequence_line == line_number:
        return
    report = finding
    if builder.last_sequence is not None:
        if sequence == builder.last_sequence:
            report(
                "duplicate_sequence_number",
                f"sequence number {sequence} repeats within a session",
                builder=builder,
            )
        elif sequence < builder.last_sequence:
            report(
                "sequence_reset_without_session_marker",
                f"sequence number decreased from {builder.last_sequence} to {sequence} without a session marker",
                builder=builder,
            )
    builder.last_sequence = sequence
    builder.last_sequence_line = line_number


def _state_transition(
    raw: dict[str, JSONValue],
    reference: SourceEventRef,
    builder: _SessionBuilder,
    finding: CallableFinding,
    *,
    is_reversal: bool,
) -> StateTransition | None:
    has_state = "seriesState" in raw
    has_delta = "seriesStateDelta" in raw
    if not has_state and not has_delta and not is_reversal:
        return None

    report = finding
    before = deepcopy(builder.state) if builder.state is not None else None
    full_state_flag = raw.get("includesFullState")
    includes_full_state = (
        full_state_flag if isinstance(full_state_flag, bool) else None
    )
    update: JSONValue = raw.get("seriesState", raw.get("seriesStateDelta"))
    kind = TransitionKind.REVERSAL if is_reversal else TransitionKind.UNRESOLVED
    applied = False

    if has_state:
        state_update = raw.get("seriesState")
        if not isinstance(state_update, Mapping):
            builder.state_is_full = False
            report(
                "state_not_object",
                "seriesState is not an object and cannot be reconciled safely",
                builder=builder,
                reference=reference,
            )
        elif includes_full_state is True:
            builder.state = _json_object(state_update)
            builder.state_is_full = True
            applied = True
            if not is_reversal:
                kind = TransitionKind.SNAPSHOT
        else:
            merged, safe = _merge_partial_state(builder.state, state_update)
            if safe and merged is not None:
                builder.state = merged
                builder.state_is_full = False
                applied = True
                if not is_reversal:
                    kind = TransitionKind.PARTIAL_STATE
            else:
                builder.state_is_full = False
                report(
                    "partial_state_merge_ambiguous",
                    "partial seriesState could not be merged without guessing replacement or deletion semantics",
                    builder=builder,
                    reference=reference,
                )
        if includes_full_state is None:
            report(
                "state_completeness_unknown",
                "seriesState was treated as partial because includesFullState is not boolean",
                builder=builder,
                reference=reference,
            )
    elif has_delta:
        builder.state_is_full = False
        report(
            "state_delta_not_replayed",
            "seriesStateDelta is retained as evidence because its operation schema is not established",
            builder=builder,
            reference=reference,
        )
        if not is_reversal:
            kind = TransitionKind.DELTA

    if has_state and has_delta:
        report(
            "state_delta_not_replayed",
            "seriesStateDelta is retained but not replayed alongside seriesState",
            builder=builder,
            reference=reference,
        )

    if is_reversal and not has_state and not has_delta:
        builder.state_is_full = False
        report(
            "reversal_state_unresolved",
            "reversal event has no state payload to reconcile",
            builder=builder,
            reference=reference,
        )

    return StateTransition(
        source=reference,
        kind=kind,
        before=before,
        update=deepcopy(update),
        after=deepcopy(builder.state) if applied and builder.state is not None else None,
        includes_full_state=includes_full_state,
        applied=applied,
    )


def _merge_partial_state(
    base: dict[str, JSONValue] | None,
    patch: Mapping[str, object],
) -> tuple[dict[str, JSONValue] | None, bool]:
    if base is None:
        merged: JSONValue = {}
    else:
        merged = deepcopy(base)
    result, safe = _merge_value(merged, patch)
    if not safe or not isinstance(result, dict):
        return None, False
    return result, True


def _merge_value(base: JSONValue, patch: object) -> tuple[JSONValue, bool]:
    if isinstance(patch, Mapping):
        if base is None:
            base = {}
        if not isinstance(base, dict):
            return base, False
        result = deepcopy(base)
        for key, value in patch.items():
            if not isinstance(key, str):
                return base, False
            if key in result:
                merged, safe = _merge_value(result[key], value)
                if not safe:
                    return base, False
                result[key] = merged
            else:
                merged, safe = _merge_value(None, value)
                if not safe:
                    return base, False
                result[key] = merged
        return result, True

    if isinstance(patch, list):
        patch_items = _keyed_items(patch)
        if patch_items is None or not patch_items:
            return base, False
        if isinstance(base, list):
            base_items = _keyed_items(base)
            if base_items is None:
                return base, False
            result = deepcopy(base)
            positions = {
                cast(str, item["id"]): index
                for index, item in enumerate(result)
            }
            for item in patch_items:
                item_id = cast(str, item["id"])
                position = positions.get(item_id)
                if position is None:
                    positions[item_id] = len(result)
                    new_item, safe = _merge_value(None, item)
                    if not safe or not isinstance(new_item, dict):
                        return base, False
                    result.append(new_item)
                    continue
                merged, safe = _merge_value(result[position], item)
                if not safe:
                    return base, False
                if not isinstance(merged, dict):
                    return base, False
                result[position] = merged
            return result, True
        if base is None:
            result = []
            for item in patch_items:
                new_item, safe = _merge_value(None, item)
                if not safe or not isinstance(new_item, dict):
                    return base, False
                result.append(new_item)
            return result, True
        return base, False

    if isinstance(base, (dict, list)):
        return base, False
    return _json_value(patch), True


def _keyed_items(value: list[object]) -> list[dict[str, JSONValue]] | None:
    items: list[dict[str, JSONValue]] = []
    seen: set[str] = set()
    for item in value:
        if not isinstance(item, Mapping):
            return None
        entity_id = item.get("id")
        if not isinstance(entity_id, str) or not entity_id.strip() or entity_id in seen:
            return None
        seen.add(entity_id)
        items.append(_json_object(item))
    return items


def _link_reversals(
    builder: _SessionBuilder,
    finding: CallableFinding,
) -> list[NormalizedEvent]:
    events = list(builder.events)
    reverse_links: dict[str, list[str]] = {}
    report = finding

    for index, reversal in enumerate(events):
        action = reversal.action
        if not action or "!" not in action:
            continue
        base_action = action.replace("!", "", 1)
        candidates = [
            candidate
            for candidate in events[:index]
            if candidate.action == base_action
            and candidate.actor is not None
            and candidate.target is not None
            and reversal.actor is not None
            and reversal.target is not None
            and candidate.actor.entity_id is not None
            and candidate.target.entity_id is not None
            and candidate.actor.entity_id == reversal.actor.entity_id
            and candidate.target.entity_id == reversal.target.entity_id
            and candidate.actor.entity_type == reversal.actor.entity_type
            and candidate.target.entity_type == reversal.target.entity_type
            and (
                reversal.event_type is None
                or candidate.event_type == reversal.event_type.replace("!", "", 1)
            )
            and not reverse_links.get(candidate.reference.stable_id)
        ]
        if len(candidates) == 1:
            candidate = candidates[0]
            reverse_links.setdefault(candidate.reference.stable_id, []).append(
                reversal.reference.stable_id
            )
            transition = reversal.transition
            if transition is not None:
                transition = replace(
                    transition,
                    reversal_of=(candidate.reference.stable_id,),
                )
            events[index] = replace(
                reversal,
                transition=transition,
                reverses=(candidate.reference.stable_id,),
            )
        else:
            report(
                "reversal_ambiguous" if candidates else "reversal_unmatched",
                "reversal matches multiple prior events"
                if candidates
                else "reversal has no unambiguous matching prior event in this session",
                builder=builder,
                reference=reversal.reference,
            )

    return [
        replace(
            event,
            reversed_by=tuple(reverse_links.get(event.reference.stable_id, ())),
        )
        for event in events
    ]


def _qualify_result(
    builder: _SessionBuilder,
    final_state: dict[str, JSONValue] | None,
    finding: CallableFinding,
) -> tuple[ResultStatus, JSONValue]:
    report = finding
    if builder.status is SessionStatus.CONTRADICTORY:
        return ResultStatus.CONTRADICTORY, None
    if builder.status is not SessionStatus.CLOSED:
        return ResultStatus.UNFINISHED, None
    if final_state is None or not builder.state_is_full:
        report(
            "result_requires_full_final_state",
            "session ended without a reconciled full final state",
            builder=builder,
        )
        return ResultStatus.UNKNOWN, None

    validity = final_state.get("session_valid")
    if validity is False:
        return ResultStatus.INVALID, final_state.get("result")
    if validity is not True:
        report(
            "result_validity_unknown",
            "session validity is not explicitly true in the final full state",
            builder=builder,
        )
        return ResultStatus.UNKNOWN, final_state.get("result")

    result = final_state.get("result")
    if result is None:
        report(
            "result_value_unknown",
            "final full state has no non-null explicit 'result' field",
            builder=builder,
        )
        return ResultStatus.UNKNOWN, None
    return ResultStatus.CONFIRMED, deepcopy(result)


def _entity_reference(
    value: object,
    game: str,
    series_id: str,
    session_id: str,
) -> EntityReference | None:
    if not isinstance(value, Mapping):
        return None
    raw = _json_object(value)
    entity_type = _optional_string(raw.get("type"))
    entity_id = _optional_string(raw.get("id"))
    scoped_id = None
    if entity_id is not None:
        scoped_id = f"{game}:{series_id}:{session_id}:{entity_type or 'unknown'}:{entity_id}"
    return EntityReference(
        entity_type=entity_type,
        entity_id=entity_id,
        scoped_id=scoped_id,
        raw=raw,
    )


def _collect_entities(
    reference: EntityReference | None,
    teams: dict[str, Team],
    players: dict[str, Player],
) -> None:
    if reference is None or reference.scoped_id is None:
        return
    state = reference.raw.get("state")
    attributes = _json_object(state) if isinstance(state, Mapping) else {}
    if reference.entity_type == "team":
        teams.setdefault(
            reference.scoped_id,
            Team(reference.scoped_id, reference, attributes),
        )
    elif reference.entity_type == "player":
        players.setdefault(
            reference.scoped_id,
            Player(reference.scoped_id, reference, attributes=attributes),
        )


def _json_object(value: Mapping[object, object]) -> dict[str, JSONValue]:
    return {
        key: _json_value(item)
        for key, item in value.items()
        if isinstance(key, str)
    }


def _json_value(value: object) -> JSONValue:
    if isinstance(value, Mapping):
        return _json_object(cast(Mapping[object, object], value))
    if isinstance(value, list):
        return [_json_value(item) for item in value]
    if isinstance(value, (str, int, float, bool)) or value is None:
        return cast(JSONValue, value)
    return repr(value)


def _optional_string(value: object) -> str | None:
    return value if isinstance(value, str) and value.strip() else None


def _optional_positive_int(value: object) -> int | None:
    return value if type(value) is int and value > 0 else None


class CallableFinding(Protocol):
    """Quality-finding callback used by normalization helpers."""

    def __call__(
        self,
        code: str,
        message: str,
        *,
        builder: _SessionBuilder | None = None,
        reference: SourceEventRef | None = None,
        severity: QualitySeverity = QualitySeverity.WARNING,
        diagnostic: ContractDiagnostic | None = None,
    ) -> None: ...