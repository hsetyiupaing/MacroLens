"""Conservative combat metrics for normalized League of Legends sessions."""

from __future__ import annotations

from dataclasses import dataclass, field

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


KILL_EVENT = "player-killed-player"
MULTIKILL_EVENT = "player-multikilled-player"
ABILITY_USE_EVENT = "player-used-ability"
_SESSION_MARKERS = {"grid-started-feed", "grid-ended-feed"}
_BLOCKING_QUALITY_CODES = {
    "duplicate_envelope_id",
    "duplicate_event_id",
    "duplicate_sequence_number",
    "event_not_object",
    "event_type_mismatch",
    "event_type_unverifiable",
    "invalid_event_type",
    "sequence_reset_without_session_marker",
}


@dataclass(frozen=True, slots=True)
class CombatTotals:
    """Counts are ``None`` unless the normalized session is safe to total."""

    kills: int | None
    deaths: int | None
    multikills: int | None
    ability_uses: int | None


@dataclass(frozen=True, slots=True)
class PlayerCombatSummary:
    """Observed supported combat events for one session-scoped player."""

    player_id: str
    kills: int = 0
    deaths: int = 0
    multikills: int = 0
    ability_uses: int = 0
    kill_events: tuple[SourceEventRef, ...] = ()
    death_events: tuple[SourceEventRef, ...] = ()
    multikill_events: tuple[SourceEventRef, ...] = ()
    ability_use_events: tuple[SourceEventRef, ...] = ()


@dataclass(frozen=True, slots=True)
class AbilityCombatSummary:
    """Observed casts of one session-scoped ability by one player."""

    player_id: str
    ability_id: str
    casts: int
    events: tuple[SourceEventRef, ...]


@dataclass(frozen=True, slots=True)
class CombatSessionAnalysis:
    session_id: str
    kill_events: tuple[SourceEventRef, ...]
    death_events: tuple[SourceEventRef, ...]
    multikill_events: tuple[SourceEventRef, ...]
    ability_use_events: tuple[SourceEventRef, ...]
    players: tuple[PlayerCombatSummary, ...]
    abilities: tuple[AbilityCombatSummary, ...]
    totals: CombatTotals
    excluded_reversal_events: tuple[SourceEventRef, ...]
    quality: tuple[QualityFinding, ...]


@dataclass(slots=True)
class _PlayerCounts:
    kills: list[SourceEventRef] = field(default_factory=list)
    deaths: list[SourceEventRef] = field(default_factory=list)
    multikills: list[SourceEventRef] = field(default_factory=list)
    ability_uses: list[SourceEventRef] = field(default_factory=list)


def analyze_combat(session: NormalizedSession) -> CombatSessionAnalysis:
    """Summarize supported kill, multikill, and ability events for one session.

    Counts are observed event counts, not inferred kill streaks or game-level
    statistics. ``totals`` is populated only for a closed, explicitly valid
    session without ambiguous or unsupported event evidence.
    """
    if session.game.casefold() != "lol":
        raise ValueError("combat analysis currently supports League of Legends sessions only")

    findings = list(session.quality)
    blocked = (
        session.status is not SessionStatus.CLOSED
        or session.result_status is not ResultStatus.CONFIRMED
        or any(
            item.severity is QualitySeverity.ERROR
            or item.code in _BLOCKING_QUALITY_CODES
            for item in session.quality
        )
    )
    if session.status is not SessionStatus.CLOSED:
        findings.append(_finding("combat_session_not_closed", "session is not explicitly closed"))
    if session.result_status is not ResultStatus.CONFIRMED:
        findings.append(
            _finding(
                "combat_session_validity_unconfirmed",
                "session validity and result are not both explicitly confirmed",
            )
        )

    duplicate_ids = _duplicate_event_ids(session.events)
    players: dict[str, _PlayerCounts] = {}
    ability_events: dict[tuple[str, str], list[SourceEventRef]] = {}
    kills: list[SourceEventRef] = []
    deaths: list[SourceEventRef] = []
    multikills: list[SourceEventRef] = []
    ability_uses: list[SourceEventRef] = []
    excluded_reversals: list[SourceEventRef] = []

    for event in session.events:
        event_type = _base_event_type(event)
        if _is_reversed_game_start(event):
            blocked = True
            excluded_reversals.append(event.reference)
            findings.append(
                _finding(
                    "combat_game_start_rollback",
                    "a reversed game-start marker may roll back combat events; normalized events cannot be assigned safely to games",
                    event.reference,
                )
            )
            continue

        if event_type in _SESSION_MARKERS:
            continue

        if (
            event.action in {"started", "ended"}
            and event.target is not None
            and event.target.entity_type == "game"
        ):
            continue

        if event_type not in {KILL_EVENT, MULTIKILL_EVENT, ABILITY_USE_EVENT}:
            blocked = True
            findings.append(
                _finding(
                    "combat_event_type_unsupported",
                    "event type is not covered by the supported combat metrics; completeness cannot be established",
                    event.reference,
                )
            )
            continue

        if _is_reversal(event):
            blocked = True
            if event.reference not in excluded_reversals:
                excluded_reversals.append(event.reference)
            findings.append(
                _finding(
                    "combat_reversal_excluded",
                    "reversal events are not counted as positive combat actions",
                    event.reference,
                )
            )
            continue

        if event.reference.event_id in duplicate_ids:
            blocked = True
            findings.append(
                _finding(
                    "combat_duplicate_event_id",
                    "event ID is duplicated within the session; this event is not counted",
                    event.reference,
                )
            )
            continue

        if event.reversed_by:
            blocked = True
            excluded_reversals.append(event.reference)
            findings.append(
                _finding(
                    "combat_reversed_event_excluded",
                    "event has an unambiguous reversal and is not counted",
                    event.reference,
                )
            )
            continue

        if not _has_consistent_event_type(event):
            blocked = True
            findings.append(
                _finding(
                    "combat_event_identity_invalid",
                    "event type contradicts its actor, action, or target identity",
                    event.reference,
                )
            )
            continue

        actor_id = _player_id(event.actor)
        target_type = "ability" if event_type == ABILITY_USE_EVENT else "player"
        target_id = _entity_id(event.target, target_type)
        if actor_id is None or target_id is None:
            blocked = True
            findings.append(
                _finding(
                    "combat_event_identity_missing",
                    "supported combat event lacks the required scoped player or ability identity",
                    event.reference,
                )
            )
            continue

        actor = players.setdefault(actor_id, _PlayerCounts())
        if event_type == KILL_EVENT:
            target = players.setdefault(target_id, _PlayerCounts())
            kills.append(event.reference)
            deaths.append(event.reference)
            actor.kills.append(event.reference)
            target.deaths.append(event.reference)
        elif event_type == MULTIKILL_EVENT:
            multikills.append(event.reference)
            actor.multikills.append(event.reference)
        else:
            ability_uses.append(event.reference)
            actor.ability_uses.append(event.reference)
            ability_events.setdefault((actor_id, target_id), []).append(event.reference)

    player_summaries = tuple(
        PlayerCombatSummary(
            player_id=player_id,
            kills=len(counts.kills),
            deaths=len(counts.deaths),
            multikills=len(counts.multikills),
            ability_uses=len(counts.ability_uses),
            kill_events=tuple(counts.kills),
            death_events=tuple(counts.deaths),
            multikill_events=tuple(counts.multikills),
            ability_use_events=tuple(counts.ability_uses),
        )
        for player_id, counts in sorted(players.items())
    )
    ability_summaries = tuple(
        AbilityCombatSummary(
            player_id=player_id,
            ability_id=ability_id,
            casts=len(references),
            events=tuple(references),
        )
        for (player_id, ability_id), references in sorted(ability_events.items())
    )
    totals = CombatTotals(
        kills=len(kills) if not blocked else None,
        deaths=len(deaths) if not blocked else None,
        multikills=len(multikills) if not blocked else None,
        ability_uses=len(ability_uses) if not blocked else None,
    )
    return CombatSessionAnalysis(
        session_id=session.session_id,
        kill_events=tuple(kills),
        death_events=tuple(deaths),
        multikill_events=tuple(multikills),
        ability_use_events=tuple(ability_uses),
        players=player_summaries,
        abilities=ability_summaries,
        totals=totals,
        excluded_reversal_events=tuple(excluded_reversals),
        quality=tuple(findings),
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


def _player_id(entity: EntityReference | None) -> str | None:
    if entity is None:
        return None
    if entity.entity_type != "player":
        return None
    return entity.scoped_id


def _entity_id(entity: EntityReference | None, entity_type: str) -> str | None:
    if entity is None:
        return None
    if entity.entity_type != entity_type:
        return None
    return entity.scoped_id


def _is_reversed_game_start(event: NormalizedEvent) -> bool:
    return bool(
        event.action
        and event.action.replace("!", "", 1) == "started"
        and event.target is not None
        and event.target.entity_type == "game"
        and (event.reversed_by or event.reverses)
    )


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