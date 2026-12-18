"""Typed records produced by GRID feed normalization."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import TypeAlias

from app.ingestion.contract import ContractDiagnostic
from app.ingestion.reader import FeedSource


JSONScalar: TypeAlias = str | int | float | bool | None
JSONValue: TypeAlias = JSONScalar | list["JSONValue"] | dict[str, "JSONValue"]


class QualitySeverity(str, Enum):
    INFO = "info"
    WARNING = "warning"
    ERROR = "error"


class SessionStatus(str, Enum):
    UNKNOWN = "unknown"
    OPEN = "open"
    CLOSED = "closed"
    INCOMPLETE = "incomplete"
    CONTRADICTORY = "contradictory"


class ResultStatus(str, Enum):
    UNKNOWN = "unknown"
    CONFIRMED = "confirmed"
    UNFINISHED = "unfinished"
    INVALID = "invalid"
    CONTRADICTORY = "contradictory"


class TransitionKind(str, Enum):
    SNAPSHOT = "snapshot"
    PARTIAL_STATE = "partial_state"
    DELTA = "delta"
    REVERSAL = "reversal"
    UNRESOLVED = "unresolved"


@dataclass(frozen=True, slots=True)
class SourceEventRef:
    """Stable event locator derived from feed provenance, even without source IDs."""

    source: FeedSource
    event_position: int
    event_id: str | None = None

    @property
    def stable_id(self) -> str:
        """Return a source-scoped event key that does not depend on GRID IDs."""
        source = self.source
        return (
            f"{source.game}:{source.series_id}:{source.feed_path}:"
            f"{source.feed_line_number}:{self.event_position}"
        )


@dataclass(frozen=True, slots=True)
class QualityFinding:
    code: str
    message: str
    severity: QualitySeverity
    source: SourceEventRef | None = None
    diagnostic: ContractDiagnostic | None = None


@dataclass(frozen=True, slots=True)
class EntityReference:
    """An optional, title-scoped entity identity with its unmodified payload."""

    entity_type: str | None
    entity_id: str | None
    scoped_id: str | None
    raw: dict[str, JSONValue]


@dataclass(frozen=True, slots=True)
class Team:
    team_id: str
    reference: EntityReference
    attributes: dict[str, JSONValue] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class Player:
    player_id: str
    reference: EntityReference
    team_id: str | None = None
    attributes: dict[str, JSONValue] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class StateTransition:
    source: SourceEventRef
    kind: TransitionKind
    before: dict[str, JSONValue] | None = None
    update: JSONValue = None
    after: dict[str, JSONValue] | None = None
    includes_full_state: bool | None = None
    reversal_of: tuple[str, ...] = ()
    applied: bool = False


@dataclass(frozen=True, slots=True)
class NormalizedEvent:
    reference: SourceEventRef
    event_type: str | None
    occurred_at: str | None
    sequence_number: int | None
    actor: EntityReference | None
    target: EntityReference | None
    action: str | None
    raw: dict[str, JSONValue]
    transition: StateTransition | None = None
    reverses: tuple[str, ...] = ()
    reversed_by: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class NormalizedGame:
    game_id: str
    session_id: str
    metadata: dict[str, JSONValue] = field(default_factory=dict)
    final_state: dict[str, JSONValue] | None = None
    final_state_is_full: bool = False
    result_status: ResultStatus = ResultStatus.UNKNOWN
    result: JSONValue = None


@dataclass(frozen=True, slots=True)
class NormalizedSession:
    session_id: str
    series_id: str
    game: str
    ordinal: int
    status: SessionStatus
    events: tuple[NormalizedEvent, ...] = ()
    games: tuple[NormalizedGame, ...] = ()
    transitions: tuple[StateTransition, ...] = ()
    final_state: dict[str, JSONValue] | None = None
    final_state_is_full: bool = False
    result_status: ResultStatus = ResultStatus.UNKNOWN
    result: JSONValue = None
    quality: tuple[QualityFinding, ...] = ()


@dataclass(frozen=True, slots=True)
class NormalizedMatch:
    """One indexed series feed normalized into its observed sessions."""

    match_id: str
    series_id: str
    game: str
    index_metadata: dict[str, str | None]
    sessions: tuple[NormalizedSession, ...] = ()
    teams: tuple[Team, ...] = ()
    players: tuple[Player, ...] = ()
    quality: tuple[QualityFinding, ...] = ()