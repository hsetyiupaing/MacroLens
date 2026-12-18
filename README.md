# MacroLens

The repository includes `scripts/inspect_events.py`, a utility that scans the
GRID series indexes and counts event types in the corresponding compressed
feeds. It streams the feeds line by line, does not modify source files, and does
not leave decompressed copies behind.

The GRID data is proprietary. Keep its repository outside this project when
possible, and never commit GRID data, decompressed feeds, or extracts. The
scanner prefers a clone named `stl-hackathon-2026-grid-starter` in this project
root when present; otherwise it uses the sibling location
`../stl-hackathon-2026-grid-starter` recommended by the data repository. Set
`STL_DATA_DIR` or pass `--data-dir` to select another location. An explicit
`--data-dir` takes precedence over the environment variable.

```bash
python scripts/inspect_events.py
python scripts/inspect_events.py --game lol
python scripts/inspect_events.py --data-dir /path/to/stl-hackathon-2026-grid-starter --game val
```

By default, the script scans the indexes for both games. A sparse checkout that
contains only one game is scanned for the available index, and the missing game
is reported; use `--game val` or `--game lol` to request a specific index.
Counts are displayed separately for VALORANT and League of Legends, ordered by
frequency. If an index or referenced feed is malformed or missing, the script
reports the file and line when available, exits with a nonzero status, and does
not print partial counts as a completed scan.

The full dataset can take time to scan because every indexed feed is read.
Python 3.14+ includes the required Zstandard reader; on earlier versions install
the `zstandard` package:

```bash
python -m pip install zstandard
```

## Development setup

Install the project and its development test dependency in an isolated virtual
environment, then run the test suite:

```bash
python -m venv .venv
. .venv/bin/activate
python -m pip install -e ".[dev]"
python -m pytest
```

The install includes `zstandard` automatically on Python versions before 3.14;
Python 3.14 uses its standard-library Zstandard support. The `app` package keeps
ingestion (`app/ingestion`) and analysis (`app/analysis`) separate. Put shared
settings in `app/config.py` and derive component-specific exceptions from
`MacroLensError` in `app/errors.py`. Annotate public interfaces, use module
loggers (`logging.getLogger(__name__)`) instead of printing from application
code, and keep tests deterministic with synthetic or otherwise authorized
fixtures. Never add GRID source feeds or extracts to tests, documentation, or
version control; this workspace keeps the local GRID clone and common feed or
extract formats ignored.

## GRID feed contract discovery

The Phase 1 contract and its evidence limits are documented in
[`docs/architecture/grid-feed-contract.md`](docs/architecture/grid-feed-contract.md).
`app/ingestion/contract.py` provides lightweight validation for index headers,
series rows, and decoded envelopes. Phase 2's
`app/ingestion/reader.py` uses those checks while streaming the indexed feeds;
neither component normalizes matches or replays feed state. Contract and reader
tests use invented synthetic values only.

## Phase 2 streaming ingestion

`GridFeedReader` reads `val/series.csv` and `lol/series.csv` (or only the
requested `games`) and yields one `IngestedEnvelope` at a time. Each record
retains the decoded envelope, index metadata, game and series identifiers, the
index row and feed line, and any contract warnings. Unknown envelope and event
fields are preserved.

```python
from app.ingestion.reader import GridFeedReader, ScanStatus

scan = GridFeedReader("/path/to/stl-hackathon-2026-grid-starter", games=("lol",))
envelope_count = sum(1 for _ in scan)
if scan.status is not ScanStatus.COMPLETE:
    raise RuntimeError(f"scan did not complete: {scan.status.value}")
```

Scans are one-shot and must be exhausted or explicitly closed. Missing requested
indexes are errors by default; `allow_sparse=True` permits a checkout with
missing indexes and ends with `PARTIAL`. Malformed indexes, feeds, or
structurally invalid envelopes raise `FeedReadError` and set status to `FAILED`;
records yielded before a later error do not make the scan complete. Closing an
unfinished scan sets status to `CANCELLED`. The reader streams data without
modifying source files or writing decompressed copies. This remains an
ingestion layer; normalized records are described below.

## Phase 3 normalized models and data quality

`app/ingestion/models.py` defines normalized match, session, game, team, player,
event, state-transition, and quality records. `normalize_feed()` in
`app/ingestion/normalize.py` consumes envelopes for exactly one indexed feed
and returns a `NormalizedMatch`, retaining event payloads, reader warnings,
index/feed locations, and 1-based positions within each envelope. It rejects
mixed-feed input. When used with `GridFeedReader`, exhaust each feed group and
check the reader's final status; a late reader error remains authoritative.

```python
from itertools import groupby

from app.ingestion.normalize import normalize_feed
from app.ingestion.reader import GridFeedReader, ScanStatus

scan = GridFeedReader("/path/to/stl-hackathon-2026-grid-starter", games=("lol",))
for _, feed_envelopes in groupby(
    scan,
    key=lambda item: (
        item.source.game,
        item.source.series_id,
        item.source.feed_path,
    ),
):
    normalized_match = normalize_feed(feed_envelopes)
    # Consume or write this one normalized feed before proceeding.

if scan.status is not ScanStatus.COMPLETE:
    raise RuntimeError(f"scan did not complete: {scan.status.value}")
```

Sessions are split only at the explicit `grid-started-feed` and
`grid-ended-feed` markers; sequence resets alone are quality findings, not
session boundaries. Full `seriesState` snapshots replace prior state. Partial
object updates and ID-keyed object lists are merged conservatively; ambiguous
arrays and undocumented `seriesStateDelta` operations are retained as evidence
but not replayed. Events with `!` in their action are represented as reversals
and linked only when a unique prior event matches; ambiguous or unmatched
reversals remain visible in quality findings.

Results are not inferred from incomplete or contradictory sessions. A result is
confirmed only for a closed session with a reconciled full final state, an
explicitly true `session_valid`, and a non-null `result` value in that state.
The normalizer does not join `meta/games.csv`, so validity or outcomes absent
from the feed state remain unknown. Unknown event types and payload fields are
preserved, and event-type contradictions are reported rather than rewritten.

Normalization currently returns all normalized records for one feed in memory.
Process feeds one at a time and avoid retaining a collection of large normalized
matches; the reader itself remains streaming, but the normalized result is not
a bounded-memory sink.

## Phase 4 combat analysis

`analyze_combat(session)` in `app/analysis/combat.py` returns one
`CombatSessionAnalysis` for a normalized League of Legends session. It exposes
observed event references, session-scoped player and ability summaries,
quality findings, and optional confirmed totals.

| Metric | Definition |
|---|---|
| Kill / death | One `player-killed-player` event contributes one kill to its actor and one death to its target. |
| Multikill | One `player-multikilled-player` announcement; it does not add another kill. |
| Ability use | One `player-used-ability` event per actor and target ability. |

The per-event references preserve the feed path, line, and 1-based position in
the envelope. Player and ability identities retain the normalized
title/series/session scope. No kill streaks, team attribution, game-level
aggregation, or ability-supplement joins are inferred.

```python
from app.analysis.combat import analyze_combat

for session in normalized_match.sessions:
    combat = analyze_combat(session)
    print(combat.kill_events, combat.players)
    if combat.totals.kills is None:
        print("Combat totals are unavailable; inspect combat.quality")
```

The event labels above are the exact labels currently handled by the analysis;
the Phase 1 feed contract does not establish their complete frequency or
semantics across the dataset. Other event types are retained as quality caveats
and prevent claiming complete totals. Totals are populated only when the
normalized session is closed and its validity/result are explicitly confirmed,
with no duplicated IDs, malformed or misidentified supported events, event-type
contradictions, sequence anomalies, or unresolved reversals. Reversed supported
events are excluded; game-start rollbacks also withhold totals because events
cannot reliably be assigned to games. Observed counts remain useful evidence
but do not establish coverage of the real match. When analyzing reader output,
exhaust the scan and inspect its final `ScanStatus`; normalized results do not
override reader completeness.

## Phase 5 objective analysis

`analyze_objectives(session)` in `app/analysis/objectives.py` returns one
`ObjectiveSessionAnalysis` for a normalized League of Legends session. It
preserves objective and structure observations in feed order, with source
references, session-scoped player IDs, observed counts, player breakdowns,
quality findings, and any qualified tower relationships.

The supported event labels are the starter README's documented labels:

| Kind | Event label |
|---|---|
| Dragon | `player-completed-slayDragon` |
| Baron | `player-completed-slayBaron` |
| Void Grub | `player-completed-slayVoidGrub` |
| Rift Herald | `player-completed-slayRiftHerald` |
| Tower | `player-destroyed-tower` |
| Fortifier | `player-destroyed-fortifier` |
| Base | `player-destroyed-base` |

Only these exact labels are counted. The starter documentation does not
establish drake subtype labels, and unknown objective-like labels are reported
as unsupported rather than reclassified. Counts contain observed event types
only; absent categories are not emitted as zero and do not mean the objective
did not occur. Partial state is not used to invent missing events or team
ownership.

```python
from app.analysis.objectives import analyze_objectives

for session in normalized_match.sessions:
    objectives = analyze_objectives(session)
    for count in objectives.counts:
        print(count.kind.value, count.count, count.events)
```

Tower relationships pair observed Dragon, Baron, Void Grub, or Rift Herald
events with tower destructions only within an explicitly bounded
`series-started-game` / `series-ended-game` interval. Each pair reports which
event came first and the elapsed seconds; it is an observed temporal
association, not a causal or strategic conclusion. The analyzer uses envelope
`occurredAt` timestamps, which the starter documents as shared by events in
one envelope, so missing or invalid timestamps, ties, or out-of-order times
suppress comparisons. Invalid or incomplete sessions, ambiguous boundaries,
duplicates, contradictory identities, and reversed contexts also suppress
comparisons. Observations remain separate from this gated comparison output.

No team attribution, cross-match patterns, outcome inference, unverified drake
subtypes, or claim of complete objective coverage is produced. When analyzing
reader output, exhaust the scan and inspect its final `ScanStatus`; normalized
session quality does not override reader completeness.