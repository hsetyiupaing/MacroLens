"""Observed League of Legends objectives and qualified tower timing evidence."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum

from app.ingestion.models import (
    EntityReference,
    NormalizedEvent,
    NormalizedSession,
    QualityFinding,
    QualitySeverity,
    ResultStatus,
    SessionStatus,
    SourceEventRef,
)


class ObjectiveKind(str, Enum):
    DRAGON = "dragon"
    BARON = "baron"
    VOID_GRUB = "void_grub"
    RIFT_HERALD = "rift_herald"
    TOWER = "tower"
    FORTIFIER = "fortifier"
    BASE = "base"


_EVENT_KINDS = {
    "player-completed-slayDragon": ObjectiveKind.DRAGON,
    "player-completed-slayBaron": ObjectiveKind.BARON,
    "player-completed-slayVoidGrub": ObjectiveKind.VOID_GRUB,
    "player-completed-slayRiftHerald": ObjectiveKind.RIFT_HERALD,
    "player-destroyed-tower": ObjectiveKind.TOWER,
    "player-destroyed-fortifier": ObjectiveKind.FORTIFIER,
    "player-destroyed-base": ObjectiveKind.BASE,
}
_OBJECTIVE_KINDS = {
    ObjectiveKind.DRAGON,
    ObjectiveKind.BARON,
    ObjectiveKind.VOID_GRUB,
    ObjectiveKind.RIFT_HERALD,
}
_GAME_START = "series-started-game"
_GAME_END = "series-ended-game"
_GAME_MARKERS = {_GAME_START, _GAME_END}
_SESSION_BLOCKING_CODES = {
    "duplicate_envelope_id",
    "duplicate_event_id",
    "duplicate_sequence_number",
    "event_type_mismatch",
    "event_type_unverifiable",
    "invalid_event_type",
    "reversal_ambiguous",
    "reversal_unmatched",
    "sequence_reset_without_session_marker",
}


@dataclass(frozen=True, slots=True)
class ObjectiveEventEvidence:
    """One supported, observed objective or structure event in feed order."""

    kind: ObjectiveKind
    event_type: str
    source: SourceEventRef
    occurred_at: str | None
    player_id: str | None
    target_id: str | None
    game_id: str | None = None


@dataclass(frozen=True, slots=True)
class ObjectiveCount:
    """Observed occurrences of one supported category; never a match total."""

    kind: ObjectiveKind
    count: int
    events: tuple[SourceEventRef, ...]


@dataclass(frozen=True, slots=True)
class PlayerObjectiveSummary:
    """Observed events grouped by a session-scoped player identity."""

    player_id: str
    counts: tuple[ObjectiveCount, ...]
    events: tuple[SourceEventRef, ...]


@dataclass(frozen=True, slots=True)
class ObjectiveTowerRelationship:
    """An observed temporal relationship, not a causal or strategic claim."""

    game_id: str
    objective_kind: ObjectiveKind
    objective_event: SourceEventRef
    tower_event: SourceEventRef
    objective_before_tower: bool
    seconds_between: float


@dataclass(frozen=True, slots=True)
class ObjectiveSessionAnalysis:
    session_id: str
    events: tuple[ObjectiveEventEvidence, ...]
    counts: tuple[ObjectiveCount, ...]
    players: tuple[PlayerObjectiveSummary, ...]
    tower_relationships: tuple[ObjectiveTowerRelationship, ...]
    excluded_reversal_events: tuple[SourceEventRef, ...]
    quality: tuple[QualityFinding, ...]


@dataclass(slots=True)
class _GameContext:
    game_id: str
    start: NormalizedEvent
    end: NormalizedEvent | None = None
    timeline: list[NormalizedEvent] = field(default_factory=list)
    valid: bool = True


def analyze_objectives(session: NormalizedSession) -> ObjectiveSessionAnalysis:
    """Analyze documented objective and structure events in one LoL session.

    Counts are observed event counts only. Tower relationships require an
    explicitly bounded game and strictly increasing, parseable event times.
    """
    if session.game.casefold() != "lol":
        raise ValueError("objective analysis currently supports League of Legends sessions only")

    findings = list(session.quality)
    blocked_session = (
        session.status is not SessionStatus.CLOSED
        or session.result_status is not ResultStatus.CONFIRMED
        or any(
            item.severity is QualitySeverity.ERROR
            or item.code in _SESSION_BLOCKING_CODES
            for item in session.quality
        )
    )
    if session.status is not SessionStatus.CLOSED:
        findings.append(_finding("objective_session_not_closed", "session is not explicitly closed"))
    if session.result_status is not ResultStatus.CONFIRMED:
        findings.append(
            _finding(
                "objective_session_validity_unconfirmed",
                "session validity and result are not both explicitly confirmed",
            )
        )

    contexts, event_contexts = _find_game_contexts(session.events, findings)
    evidence: list[ObjectiveEventEvidence] = []
    excluded_reversals: list[SourceEventRef] = []
    reversal_game_ids: set[str] = set()
    duplicate_ids = _duplicate_event_ids(session.events)
    for context in contexts:
        if any(
            marker is not None and marker.reference.event_id in duplicate_ids
            for marker in (context.start, context.end)
        ):
            context.valid = False
            findings.append(
                _finding(
                    "objective_duplicate_event_id",
                    "game boundary event ID is duplicated within the session",
                    context.start.reference,
                )
            )

    for event in session.events:
        event_type = _base_event_type(event)
        if event_type in _GAME_MARKERS and _is_reversal(event):
            if event.target is not None and event.target.scoped_id is not None:
                reversal_game_ids.add(event.target.scoped_id)
            findings.append(
                _finding(
                    "objective_game_boundary_reversal",
                    "reversed game boundary is retained as quality evidence; game comparisons are suppressed",
                    event.reference,
                )
            )
            if event.reference.event_id in duplicate_ids:
                findings.append(
                    _finding(
                        "objective_duplicate_event_id",
                        "game marker event ID is duplicated within the session",
                        event.reference,
                    )
                )
            continue

        kind = _EVENT_KINDS.get(event_type or "")
        if kind is None:
            if _looks_like_unsupported_objective(event_type):
                findings.append(
                    _finding(
                        "objective_event_type_unsupported",
                        "objective-like event label is not in the supported documented label set",
                        event.reference,
                    )
                )
            continue

        context = event_contexts.get(event.reference.stable_id)
        if _is_reversal(event) or event.reversed_by:
            if event.reference not in excluded_reversals:
                excluded_reversals.append(event.reference)
            if context is not None:
                context.valid = False
            for reversed_id in event.reverses:
                reversed_context = event_contexts.get(reversed_id)
                if reversed_context is not None:
                    reversed_context.valid = False
            findings.append(
                _finding(
                    "objective_reversal_excluded",
                    "reversal evidence is retained but excluded from observed positive counts and game comparisons",
                    event.reference,
                )
            )
            continue

        if not _has_consistent_event_type(event):
            if context is not None:
                context.valid = False
            findings.append(
                _finding(
                    "objective_event_identity_invalid",
                    "objective or structure label contradicts its actor, action, or target identity",
                    event.reference,
                )
            )
            continue

        if event.reference.event_id in duplicate_ids:
            if context is not None:
                context.valid = False
            findings.append(
                _finding(
                    "objective_duplicate_event_id",
                    "event ID is duplicated within the session; this event is not counted",
                    event.reference,
                )
            )
            continue

        if event.event_type is None:
            continue
        if context is None:
            findings.append(
                _finding(
                    "objective_event_outside_game_markers",
                    "event is observed in the session but cannot be assigned to an explicitly bounded game",
                    event.reference,
                )
            )

        evidence.append(
            ObjectiveEventEvidence(
                kind=kind,
                event_type=event_type or "",
                source=event.reference,
                occurred_at=event.occurred_at,
                player_id=_player_id(event.actor),
                target_id=event.target.scoped_id if event.target is not None else None,
                game_id=context.game_id if context is not None else None,
            )
        )
        if event.actor is None or event.actor.scoped_id is None:
            findings.append(
                _finding(
                    "objective_player_identity_missing",
                    "event is counted as observed evidence but cannot be assigned to a player summary",
                    event.reference,
                )
            )

    for context in contexts:
        if context.game_id in reversal_game_ids:
            context.valid = False
            findings.append(
                _finding(
                    "objective_game_start_reversed",
                    "game boundary has reversal evidence; objective/tower relationships are suppressed",
                    context.start.reference,
                )
            )

    # A normalized quality finding can point at an event before its type has
    # been classified; keep any such ambiguity from producing relationships.
    if any(item.code in _SESSION_BLOCKING_CODES for item in session.quality):
        for context in contexts:
            context.valid = False

    timestamps: dict[str, datetime] = {}
    for context in contexts:
        if context.end is None:
            context.valid = False
            continue
        previous: datetime | None = None
        for event in context.timeline:
            timestamp = _parse_timestamp(event.occurred_at)
            if timestamp is None:
                context.valid = False
                findings.append(
                    _finding(
                        "objective_timestamp_missing_or_invalid",
                        "game boundary or objective/tower event lacks a parseable timezone-aware timestamp",
                        event.reference,
                    )
                )
                continue
            timestamps[event.reference.stable_id] = timestamp
            if previous is not None and timestamp <= previous:
                context.valid = False
                findings.append(
                    _finding(
                        "objective_timestamp_not_strictly_increasing",
                        "game boundary and objective/tower timestamps are tied or out of feed order",
                        event.reference,
                    )
                )
            previous = timestamp

    if blocked_session:
        findings.append(
            _finding(
                "objective_comparisons_suppressed",
                "session validity, completeness, or quality does not support objective/tower comparisons",
            )
        )

    evidence_by_ref = {item.source.stable_id: item for item in evidence}
    relationships: list[ObjectiveTowerRelationship] = []
    if not blocked_session:
        for context in contexts:
            if not context.valid or context.end is None:
                continue
            game_evidence = [
                evidence_by_ref[event.reference.stable_id]
                for event in context.timeline
                if event.reference.stable_id in evidence_by_ref
            ]
            objectives = [item for item in game_evidence if item.kind in _OBJECTIVE_KINDS]
            towers = [item for item in game_evidence if item.kind is ObjectiveKind.TOWER]
            for objective in objectives:
                for tower in towers:
                    objective_time = timestamps.get(objective.source.stable_id)
                    tower_time = timestamps.get(tower.source.stable_id)
                    if objective_time is None or tower_time is None:
                        continue
                    delta = abs((tower_time - objective_time).total_seconds())
                    relationships.append(
                        ObjectiveTowerRelationship(
                            game_id=context.game_id,
                            objective_kind=objective.kind,
                            objective_event=objective.source,
                            tower_event=tower.source,
                            objective_before_tower=objective_time < tower_time,
                            seconds_between=delta,
                        )
                    )

    events = tuple(
        sorted(
            evidence,
            key=lambda item: (
                item.source.source.feed_line_number,
                item.source.event_position,
                item.source.stable_id,
            ),
        )
    )
    counts = _counts(events)
    players = _player_summaries(events)
    return ObjectiveSessionAnalysis(
        session_id=session.session_id,
        events=events,
        counts=counts,
        players=players,
        tower_relationships=tuple(relationships),
        excluded_reversal_events=tuple(excluded_reversals),
        quality=tuple(findings),
    )


def _find_game_contexts(
    events: tuple[NormalizedEvent, ...],
    findings: list[QualityFinding],
) -> tuple[list[_GameContext], dict[str, _GameContext]]:
    contexts: list[_GameContext] = []
    event_contexts: dict[str, _GameContext] = {}
    current: _GameContext | None = None

    for event in events:
        event_type = _base_event_type(event)
        if event_type not in _GAME_MARKERS:
            if current is not None and (
                event_type in _EVENT_KINDS or _looks_like_unsupported_objective(event_type)
            ):
                current.timeline.append(event)
                event_contexts[event.reference.stable_id] = current
            continue

        if _is_reversal(event) or event.reverses or event.reversed_by:
            continue

        if not _has_valid_game_marker(event, event_type):
            if current is not None:
                current.valid = False
            findings.append(
                _finding(
                    "objective_game_marker_invalid",
                    "game boundary does not have a consistent series-to-game identity",
                    event.reference,
                )
            )
            continue

        game_id = event.target.scoped_id if event.target is not None else None
        if game_id is None:
            continue
        if event_type == _GAME_START:
            if current is not None:
                current.valid = False
                contexts.append(current)
                findings.append(
                    _finding(
                        "objective_game_start_nested",
                        "a game start appeared before the previous game had an end marker",
                        event.reference,
                    )
                )
            current = _GameContext(
                game_id=game_id,
                start=event,
                timeline=[event],
                valid=current is None,
            )
            event_contexts[event.reference.stable_id] = current
            continue

        if current is None or current.game_id != game_id:
            if current is not None:
                current.valid = False
                contexts.append(current)
                current = None
            findings.append(
                _finding(
                    "objective_game_end_unmatched",
                    "game end marker has no matching open game start",
                    event.reference,
                )
            )
            continue

        current.end = event
        current.timeline.append(event)
        event_contexts[event.reference.stable_id] = current
        contexts.append(current)
        current = None

    if current is not None:
        current.valid = False
        contexts.append(current)
        findings.append(
            _finding(
                "objective_game_end_missing",
                "game start marker has no matching game end marker",
                current.start.reference,
            )
        )

    game_id_counts: dict[str, int] = {}
    for context in contexts:
        game_id_counts[context.game_id] = game_id_counts.get(context.game_id, 0) + 1
    for context in contexts:
        if game_id_counts[context.game_id] > 1:
            context.valid = False
            findings.append(
                _finding(
                    "objective_game_id_ambiguous",
                    "game ID is used by multiple marker intervals in this session",
                    context.start.reference,
                )
            )

    return contexts, event_contexts


def _has_valid_game_marker(event: NormalizedEvent, event_type: str) -> bool:
    return bool(
        event.event_type is not None
        and event.actor is not None
        and event.actor.entity_type == "series"
        and event.actor.scoped_id is not None
        and event.action == ("started" if event_type == _GAME_START else "ended")
        and event.target is not None
        and event.target.entity_type == "game"
        and event.target.scoped_id is not None
        and _has_consistent_event_type(event)
    )


def _counts(events: tuple[ObjectiveEventEvidence, ...]) -> tuple[ObjectiveCount, ...]:
    grouped: dict[ObjectiveKind, list[SourceEventRef]] = {}
    for event in events:
        grouped.setdefault(event.kind, []).append(event.source)
    return tuple(
        ObjectiveCount(kind, len(references), tuple(references))
        for kind, references in sorted(grouped.items(), key=lambda item: item[0].value)
    )


def _player_summaries(
    events: tuple[ObjectiveEventEvidence, ...],
) -> tuple[PlayerObjectiveSummary, ...]:
    grouped: dict[str, list[ObjectiveEventEvidence]] = {}
    for event in events:
        if event.player_id is not None:
            grouped.setdefault(event.player_id, []).append(event)
    return tuple(
        PlayerObjectiveSummary(
            player_id=player_id,
            counts=_counts(tuple(player_events)),
            events=tuple(item.source for item in player_events),
        )
        for player_id, player_events in sorted(grouped.items())
    )


def _duplicate_event_ids(events: tuple[NormalizedEvent, ...]) -> set[str]:
    counts: dict[str, int] = {}
    for event in events:
        event_id = event.reference.event_id
        if event_id is not None:
            counts[event_id] = counts.get(event_id, 0) + 1
    return {event_id for event_id, count in counts.items() if count > 1}


def _base_event_type(event: NormalizedEvent) -> str | None:
    if event.event_type is None:
        return None
    return event.event_type.replace("!", "", 1)


def _is_reversal(event: NormalizedEvent) -> bool:
    return bool(event.action and "!" in event.action) or bool(
        event.event_type and "!" in event.event_type
    )


def _has_consistent_event_type(event: NormalizedEvent) -> bool:
    if event.event_type is None or event.actor is None or event.target is None:
        return False
    if event.actor.entity_type is None or event.target.entity_type is None or event.action is None:
        return False
    expected = f"{event.actor.entity_type}-{event.action}-{event.target.entity_type}"
    return expected.replace("!", "", 1) == _base_event_type(event)


def _looks_like_unsupported_objective(event_type: str | None) -> bool:
    return bool(
        event_type
        and (
            event_type.startswith("player-completed-slay")
            or event_type.startswith("player-destroyed-")
        )
    )


def _player_id(entity: EntityReference | None) -> str | None:
    if entity is None or entity.entity_type != "player":
        return None
    return entity.scoped_id


def _parse_timestamp(value: str | None) -> datetime | None:
    if value is None:
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.utcoffset() is None:
        return None
    return parsed.astimezone(timezone.utc)


def _finding(
    code: str,
    message: str,
    source: SourceEventRef | None = None,
) -> QualityFinding:
    return QualityFinding(
        code=code,
        message=message,
        severity=QualitySeverity.WARNING,
        source=source,
    )