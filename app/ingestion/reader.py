"""Indexed, streaming reader for GRID Zstandard JSONL feeds."""

from __future__ import annotations

import csv
import json
from collections.abc import Generator, Iterator, Mapping
from dataclasses import dataclass, field
from enum import Enum
from pathlib import Path

from app.errors import MacroLensError
from app.ingestion.contract import (
    ContractDiagnostic,
    validate_envelope,
    validate_index_header,
    validate_series_row,
)

try:
    from compression import zstd
except ImportError:  # Python 3.13 and older
    try:
        import zstandard as zstd
    except ImportError:  # pragma: no cover - depends on the active interpreter
        zstd = None


GAMES = ("val", "lol")


class ScanStatus(str, Enum):
    """Lifecycle states for one single-use scan."""

    NOT_STARTED = "not_started"
    SCANNING = "scanning"
    COMPLETE = "complete"
    PARTIAL = "partial"
    FAILED = "failed"
    CANCELLED = "cancelled"


class FeedReadError(MacroLensError):
    """A series index or feed could not be read as a complete input."""

    def __init__(
        self,
        source: str | Path,
        message: str,
        *,
        line_number: int | None = None,
        diagnostics: tuple[ContractDiagnostic, ...] = (),
    ) -> None:
        self.source = str(source)
        self.message = message
        self.line_number = line_number
        self.diagnostics = diagnostics
        super().__init__(str(self))

    def __str__(self) -> str:
        location = self.source
        if self.line_number is not None:
            location += f":{self.line_number}"
        return f"{location}: {self.message}"


@dataclass(frozen=True, slots=True)
class FeedSource:
    """Index and feed location for one decoded envelope."""

    game: str
    series_id: str
    index_path: Path
    index_line_number: int
    feed_path: Path
    feed_line_number: int


@dataclass(frozen=True, slots=True)
class IngestedEnvelope:
    """An unchanged decoded envelope with index metadata and source evidence."""

    source: FeedSource
    index_metadata: Mapping[str, str | None]
    envelope: Mapping[str, object]
    diagnostics: tuple[ContractDiagnostic, ...] = ()


@dataclass(slots=True)
class GridFeedReader:
    """Read indexed GRID feeds one envelope at a time.

    Each instance is single-use. Callers must exhaust the iterator or close the
    reader and inspect ``status`` to distinguish a complete scan from a partial,
    failed, or cancelled one.
    """

    data_dir: str | Path
    games: tuple[str, ...] = GAMES
    allow_sparse: bool = False
    status: ScanStatus = field(default=ScanStatus.NOT_STARTED, init=False)
    envelopes_yielded: int = field(default=0, init=False)
    missing_games: list[str] = field(default_factory=list, init=False)
    diagnostics: list[ContractDiagnostic] = field(default_factory=list, init=False)
    error: FeedReadError | None = field(default=None, init=False)
    _root: Path = field(init=False, repr=False)
    _started: bool = field(default=False, init=False, repr=False)
    _iterator: Generator[IngestedEnvelope, None, None] | None = field(
        default=None, init=False, repr=False
    )

    def __post_init__(self) -> None:
        self._root = Path(self.data_dir).expanduser().resolve()
        if not self.games or len(set(self.games)) != len(self.games):
            raise ValueError("games must contain unique supported game names")
        unsupported = set(self.games) - set(GAMES)
        if unsupported:
            raise ValueError(f"unsupported game indexes: {', '.join(sorted(unsupported))}")

    def __iter__(self) -> Iterator[IngestedEnvelope]:
        return self.iter_envelopes()

    def iter_envelopes(self) -> Iterator[IngestedEnvelope]:
        """Return the one scan iterator; a reader cannot be restarted."""
        if self._started:
            raise RuntimeError("GridFeedReader scans are single-use")
        self._started = True
        self.status = ScanStatus.SCANNING
        self._iterator = self._scan()
        return self._iterator

    def close(self) -> None:
        """Close an unfinished scan and mark it cancelled."""
        if self.status is not ScanStatus.SCANNING:
            return
        if self._iterator is not None:
            self._iterator.close()
        if self.status is ScanStatus.SCANNING:
            self.status = ScanStatus.CANCELLED

    def __enter__(self) -> GridFeedReader:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def _scan(self) -> Iterator[IngestedEnvelope]:
        try:
            if not self._root.is_dir():
                raise FeedReadError(self._root, "data repository is not a directory")

            for game in self.games:
                index_candidate = self._root / game / "series.csv"
                index_path = self._resolve_inside_root(index_candidate)
                if not index_path.is_file():
                    if (
                        self.allow_sparse
                        and not index_candidate.exists()
                        and not index_candidate.is_symlink()
                    ):
                        self.missing_games.append(game)
                        continue
                    raise FeedReadError(index_path, "series index is missing or not a file")
                yield from self._read_index(game, index_path)

            self.status = (
                ScanStatus.PARTIAL if self.missing_games else ScanStatus.COMPLETE
            )
        except FeedReadError as error:
            self.error = error
            self.status = ScanStatus.FAILED
            raise
        except Exception as error:
            scan_error = FeedReadError(self._root, f"scan failed ({error})")
            self.error = scan_error
            self.status = ScanStatus.FAILED
            raise scan_error from error
        except GeneratorExit:
            self.status = ScanStatus.CANCELLED
            raise
        finally:
            if self.status is ScanStatus.SCANNING:
                self.status = ScanStatus.CANCELLED

    def _read_index(self, game: str, index_path: Path) -> Iterator[IngestedEnvelope]:
        reader: csv.DictReader[str] | None = None
        try:
            with index_path.open("r", newline="", encoding="utf-8") as index_file:
                reader = csv.DictReader(index_file, strict=True)
                header_diagnostics = validate_index_header(
                    reader.fieldnames, source=str(index_path)
                )
                self._raise_contract_errors(header_diagnostics, index_path, 1)
                if reader.fieldnames is not None and len(set(reader.fieldnames)) != len(
                    reader.fieldnames
                ):
                    raise FeedReadError(index_path, "series index has duplicate columns", line_number=1)

                for row in reader:
                    line_number = reader.line_num
                    if row is None or None in row:
                        raise FeedReadError(
                            index_path,
                            "series index row has more values than its header",
                            line_number=line_number,
                        )
                    metadata = dict(row)
                    row_diagnostics = validate_series_row(
                        metadata, source=str(index_path), line_number=line_number
                    )
                    self._raise_contract_errors(
                        row_diagnostics, index_path, line_number
                    )
                    series_id = metadata["series_id"]
                    relative_feed = metadata["file"]
                    assert isinstance(series_id, str)
                    assert isinstance(relative_feed, str)
                    try:
                        feed_path = self._resolve_inside_root(self._root / relative_feed)
                    except FeedReadError as error:
                        raise FeedReadError(
                            index_path,
                            error.message,
                            line_number=line_number,
                        ) from error
                    if not feed_path.is_file():
                        raise FeedReadError(
                            index_path,
                            f"indexed feed is missing or not a file: {relative_feed}",
                            line_number=line_number,
                        )
                    yield from self._read_feed(
                        game,
                        series_id,
                        index_path,
                        line_number,
                        feed_path,
                        metadata,
                    )
        except FeedReadError:
            raise
        except (csv.Error, OSError, UnicodeError) as error:
            line_number = max(reader.line_num if reader is not None else 1, 1)
            raise FeedReadError(
                index_path,
                f"could not read series index ({error})",
                line_number=line_number,
            ) from error

    def _read_feed(
        self,
        game: str,
        series_id: str,
        index_path: Path,
        index_line_number: int,
        feed_path: Path,
        metadata: Mapping[str, str | None],
    ) -> Iterator[IngestedEnvelope]:
        if zstd is None:
            raise FeedReadError(
                feed_path,
                "Zstandard support is unavailable; use Python 3.14+ or install zstandard",
                line_number=1,
            )

        line_number = 0
        try:
            with zstd.open(feed_path, "rt", encoding="utf-8") as feed:
                for line_number, line in enumerate(feed, start=1):
                    try:
                        envelope = json.loads(line)
                    except json.JSONDecodeError as error:
                        raise FeedReadError(
                            feed_path,
                            f"invalid JSON ({error.msg})",
                            line_number=line_number,
                        ) from error

                    envelope_diagnostics = validate_envelope(
                        envelope,
                        source=str(feed_path),
                        line_number=line_number,
                        expected_series_id=series_id,
                    )
                    self._raise_contract_errors(
                        envelope_diagnostics, feed_path, line_number
                    )
                    warnings = tuple(
                        item
                        for item in envelope_diagnostics
                        if item.severity == "warning"
                    )
                    source = FeedSource(
                        game=game,
                        series_id=series_id,
                        index_path=index_path,
                        index_line_number=index_line_number,
                        feed_path=feed_path,
                        feed_line_number=line_number,
                    )
                    self.envelopes_yielded += 1
                    yield IngestedEnvelope(
                        source=source,
                        index_metadata=dict(metadata),
                        envelope=envelope,
                        diagnostics=warnings,
                    )
        except FeedReadError:
            raise
        except Exception as error:
            raise FeedReadError(
                feed_path,
                f"could not read compressed feed ({error})",
                line_number=max(line_number + 1, 1),
            ) from error

    def _resolve_inside_root(self, path: Path) -> Path:
        resolved = path.resolve()
        if not resolved.is_relative_to(self._root):
            raise FeedReadError(path, "resolved input path escapes the data repository")
        return resolved

    def _raise_contract_errors(
        self,
        diagnostics: tuple[ContractDiagnostic, ...],
        source: Path,
        line_number: int,
    ) -> None:
        self.diagnostics.extend(diagnostics)
        errors = tuple(item for item in diagnostics if item.severity == "error")
        if errors:
            raise FeedReadError(
                source,
                "; ".join(item.message for item in errors),
                line_number=line_number,
                diagnostics=errors,
            )