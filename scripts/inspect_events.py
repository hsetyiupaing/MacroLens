#!/usr/bin/env python3
"""Count GRID event types by game without extracting the compressed feeds."""

from __future__ import annotations

import argparse
import csv
import json
import os
import sys
from collections import Counter
from dataclasses import dataclass, field
from pathlib import Path
from typing import TextIO

try:
    from compression import zstd
except ImportError:  # Python 3.13 and older
    try:
        import zstandard as zstd
    except ImportError:  # pragma: no cover - depends on the active interpreter
        zstd = None


GAMES = ("val", "lol")
DATA_REPOSITORY = "stl-hackathon-2026-grid-starter"


class ScanError(Exception):
    """An index or feed could not be scanned completely."""


@dataclass
class GameCounts:
    series_count: int = 0
    envelope_count: int = 0
    event_types: Counter[str] = field(default_factory=Counter)


def resolve_data_dir(
    explicit_path: str | Path | None = None,
    *,
    project_root: Path | None = None,
    environ: dict[str, str] | None = None,
) -> Path:
    """Resolve an explicit path, STL_DATA_DIR, or either conventional clone path."""
    if explicit_path is not None:
        return Path(explicit_path).expanduser().resolve()

    environment = os.environ if environ is None else environ
    environment_path = environment.get("STL_DATA_DIR")
    if environment_path:
        return Path(environment_path).expanduser().resolve()

    root = Path(__file__).resolve().parents[1] if project_root is None else project_root
    local_clone = root / DATA_REPOSITORY
    sibling_clone = root.parent / DATA_REPOSITORY
    if local_clone.is_dir():
        return local_clone.resolve()
    return sibling_clone.resolve()


def _read_feed(feed_path: Path) -> tuple[Counter[str], int]:
    if zstd is None:
        raise ScanError(
            "Zstandard support is unavailable; use Python 3.14+ or install zstandard"
        )

    counts: Counter[str] = Counter()
    envelope_count = 0
    line_number = 0
    try:
        with zstd.open(feed_path, "rt", encoding="utf-8") as feed:
            for line_number, line in enumerate(feed, start=1):
                try:
                    envelope = json.loads(line)
                except json.JSONDecodeError as error:
                    raise ScanError(
                        f"{feed_path}:{line_number}: invalid JSON ({error.msg})"
                    ) from error

                if not isinstance(envelope, dict):
                    raise ScanError(
                        f"{feed_path}:{line_number}: envelope must be a JSON object"
                    )
                events = envelope.get("events")
                if not isinstance(events, list):
                    raise ScanError(
                        f"{feed_path}:{line_number}: envelope 'events' must be a list"
                    )

                for event_number, event in enumerate(events, start=1):
                    if not isinstance(event, dict):
                        raise ScanError(
                            f"{feed_path}:{line_number}: event {event_number} must be a JSON object"
                        )
                    event_type = event.get("type")
                    if not isinstance(event_type, str) or not event_type.strip():
                        raise ScanError(
                            f"{feed_path}:{line_number}: event {event_number} has no valid 'type'"
                        )
                    counts[event_type] += 1

                envelope_count += 1
    except ScanError:
        raise
    except Exception as error:
        location = f"{feed_path}:{max(line_number, 1)}"
        raise ScanError(f"{location}: could not read compressed feed ({error})") from error

    return counts, envelope_count


def _read_index(index_path: Path, data_root: Path) -> list[tuple[int, Path]]:
    entries: list[tuple[int, Path]] = []
    try:
        with index_path.open(newline="", encoding="utf-8") as index_file:
            reader = csv.DictReader(index_file)
            if not reader.fieldnames or not {"series_id", "file"}.issubset(
                reader.fieldnames
            ):
                raise ScanError(
                    f"{index_path}: CSV must have 'series_id' and 'file' columns"
                )

            for row in reader:
                row_number = reader.line_num
                series_id = (row.get("series_id") or "").strip()
                relative_feed = (row.get("file") or "").strip()
                if not series_id or not relative_feed:
                    raise ScanError(
                        f"{index_path}:{row_number}: row must include 'series_id' and 'file'"
                    )

                relative_path = Path(relative_feed)
                if relative_path.is_absolute():
                    raise ScanError(
                        f"{index_path}:{row_number}: feed path must be relative to the data directory"
                    )
                feed_path = (data_root / relative_path).resolve()
                if not feed_path.is_relative_to(data_root):
                    raise ScanError(
                        f"{index_path}:{row_number}: feed path escapes the data directory"
                    )
                if not relative_feed.endswith(".jsonl.zst"):
                    raise ScanError(
                        f"{index_path}:{row_number}: expected an indexed .jsonl.zst GRID feed"
                    )
                if not feed_path.is_file():
                    raise ScanError(
                        f"{index_path}:{row_number}: missing GRID feed for series {series_id}: {feed_path}"
                    )
                entries.append((row_number, feed_path))
    except ScanError:
        raise
    except (OSError, csv.Error, UnicodeError) as error:
        raise ScanError(f"{index_path}: could not read series index ({error})") from error
    return entries


def analyze_data(
    data_root: str | Path, game: str = "all"
) -> tuple[dict[str, GameCounts], tuple[str, ...]]:
    """Scan available game indexes and return their event type frequencies."""
    root = Path(data_root).expanduser().resolve()
    if not root.is_dir():
        raise ScanError(f"data directory does not exist: {root}")
    if game not in (*GAMES, "all"):
        raise ScanError(f"unsupported game selection: {game}")

    selected_games = GAMES if game == "all" else (game,)
    results: dict[str, GameCounts] = {}
    unavailable: list[str] = []

    for selected_game in selected_games:
        index_path = root / selected_game / "series.csv"
        if not index_path.is_file():
            if game != "all":
                raise ScanError(f"series index not found: {index_path}")
            unavailable.append(selected_game)
            continue

        game_counts = GameCounts()
        for _, feed_path in _read_index(index_path, root):
            feed_counts, envelope_count = _read_feed(feed_path)
            game_counts.event_types.update(feed_counts)
            game_counts.envelope_count += envelope_count
            game_counts.series_count += 1
        results[selected_game] = game_counts

    if not results:
        raise ScanError(
            f"no {', '.join(selected_games)} series.csv index found under {root}"
        )
    return results, tuple(unavailable)


def _print_results(
    results: dict[str, GameCounts], unavailable: tuple[str, ...], output: TextIO
) -> None:
    if unavailable:
        print(
            "No series index found for "
            + ", ".join(unavailable)
            + "; those games were not scanned (sparse checkout).",
            file=output,
        )

    print("GRID event type counts", file=output)
    for game, summary in results.items():
        event_count = sum(summary.event_types.values())
        print(
            f"\n{game.upper()}: {summary.series_count} series, "
            f"{summary.envelope_count} envelopes, {event_count} events",
            file=output,
        )
        if not summary.event_types:
            print("  (no events found)", file=output)
            continue
        for event_type, count in sorted(
            summary.event_types.items(), key=lambda item: (-item[1], item[0])
        ):
            print(f"  {count:>10}  {event_type}", file=output)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Count GRID event types by game without extracting feed files."
    )
    parser.add_argument(
        "--data-dir",
        type=Path,
        help="GRID starter repository path (overrides STL_DATA_DIR and defaults)",
    )
    parser.add_argument(
        "--game",
        choices=("all", *GAMES),
        default="all",
        help="scan both games or only one (useful for sparse checkouts; default: all)",
    )
    args = parser.parse_args(argv)

    try:
        data_root = resolve_data_dir(args.data_dir)
        results, unavailable = analyze_data(data_root, args.game)
    except ScanError as error:
        print(f"error: {error}", file=sys.stderr)
        return 1

    _print_results(results, unavailable, sys.stdout)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())