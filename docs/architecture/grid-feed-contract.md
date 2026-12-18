# GRID Feed Contract — Phase 1

This document records the source-grounded contract for GRID League of Legends
series indexes and event feeds. It supports the [project objectives](objectives.md),
the [target architecture](architecture.md), and the [delivery roadmap](project-plan.md).
It describes Phase 1 discovery and its lightweight validation helpers; it is not
a streaming ingestion implementation or a normalized application data model.

## Evidence and limits

The contract is based on the local GRID starter's `README.md` sections
“series.csv columns,” “The GRID event format,” “Metadata: teams, players,
tournaments,” and “Data caveats,” plus its `AGENTS.md` data-contract notes. One
complete LoL feed selected through `lol/series.csv` was streamed read-only. The
sample contained 2,413 envelopes; only key names and structural summaries from
the first three and final envelopes were examined. No source rows, identifiers,
event payloads, or decompressed files were copied into this project.

In those inspected positions, the envelope key set matched the documented six
fields. The event keys included `id`, `type`, `actor`, `action`, `target`, and
`includesFullState`; `seriesState` and `seriesStateDelta` appeared in some of
the first three events but were absent from the first and final events. Each
inspected envelope contained one event. This is evidence that state fields can
be absent from individual events, not a claim about their frequency across the
dataset. This sample was not used to catalog event types.

The starter documentation is the contract authority. A single feed sample is a
sanity check, not a census of all records or proof that every field is always
present. Optionality and anomalies not specified by the source documentation
remain open until tested against additional authorized samples.

## Indexed series metadata

`lol/series.csv` selects the feed files; do not discover series by scanning the
directory. The source documents these columns:

| Column | Meaning and handling |
|---|---|
| `series_id` | GRID series identifier, represented as a string and matched to the feed's `seriesId`. |
| `event` | Competition/event label. |
| `stage` | Stage within the event. |
| `scheduled_start` | Scheduled UTC start; this is not the actual feed start time. |
| `teams` | Team names as recorded in the index. |
| `file` | Feed path relative to the data repository root; the LoL event feed is Zstandard-compressed JSON Lines. |

Metadata columns beyond `series_id` and `file` are retained by callers but are
not needed to select a feed. The repository's `meta/` CSV tables provide
lookups for tournaments, teams, players, characters, games, and rosters. Join
metadata IDs with the title/game namespace; IDs are not globally unique across
titles. Game and roster metadata includes session context, and game metadata's
`session_valid` reflects GRID's validity flag.

The validator in `app/ingestion/contract.py` checks the required header and row
values, rejects absolute or parent-traversing paths, and expects a `.jsonl.zst`
feed path. It does not open files, resolve paths against a data directory, or
validate optional index metadata.

## Compressed feed and envelope

Each indexed event file is a standard Zstandard-compressed UTF-8 JSON Lines
stream. One JSON envelope occupies each line, and each envelope contains one or
more events that occurred at the same moment.

| Envelope field | Documented meaning | Validation policy |
|---|---|---|
| `id` | Envelope ID. | Missing or non-string value is a warning. |
| `correlationId` | Correlation ID. | Missing or non-string value is a warning. |
| `occurredAt` | UTC timestamp with millisecond precision. | Must be a non-empty string for warning-free validation; timestamp parsing is not implemented. |
| `seriesId` | GRID series identifier. | Missing value is a warning; mismatch with the index row's ID is a warning. |
| `sequenceNumber` | Feed order within one session; restarts in a new session. | Must be a positive integer for warning-free validation; ordering is not checked by the stateless helper. |
| `events` | Non-empty array of event objects. | Missing, non-array, or empty values are errors. |

The validator attaches the source path and 1-based line number to every
diagnostic. It does not enforce sequence monotonicity because sequence numbers
are scoped to sessions and can legitimately restart.

## Event shape and semantics

The source documentation lists these event fields:

| Event field | Meaning and handling |
|---|---|
| `id` | Event ID; joins to other authorized data where documented. Missing or non-string values are warnings, not grounds for dropping an event. |
| `type` | Event label in `{actor.type}-{action}-{target.type}` form. A missing or empty label is an error; an unknown but non-empty label is retained without an allowlist check. |
| `actor`, `target` | Entity objects with a `type` and string `id`; entity state may also be present. Missing IDs are warnings when the corresponding object exists. |
| `action` | Action component used to construct `type`. |
| `seriesState` | State after the event. It is complete only when `includesFullState` is `true`; otherwise it may contain only fields touched by the event. |
| `seriesStateDelta` | State changes associated with the event. |
| `includesFullState` | Boolean indicating whether `seriesState` is a complete snapshot. A missing/non-boolean flag is a warning; `true` without a `seriesState` key is also a warning. |

When `actor.type`, `action`, and `target.type` are available as non-empty
strings, the validator checks the documented `type` invariant. A contradiction
is a warning with the event's 1-based position, not a rewritten or discarded
event. If a component is absent or malformed, the invariant is reported as
unverifiable. Unknown event fields and event types remain untouched for forward
compatibility.

Partial state must never be treated as deletion: a missing field in a partial
`seriesState` does not mean the field was removed. Removals use explicit
reversal events, whose action includes `!` (for example, an undone purchase).
Reversal matching and state replay are not implemented in Phase 1; downstream
analysis must not count a reversal as an additional positive action.

## Sessions, outcomes, and metadata

A feed session begins at `grid-started-feed` and ends at `grid-ended-feed`.
Most files contain one session, but the starter documents three files with two
sessions. Sequence numbers restart within a new session; session identity must
therefore be included in any later event ordering or game key.

For outcomes, use the last full state in each feed session or the corresponding
`meta/games.csv` row. Check `session_valid` before treating a result as valid;
unfinished or invalid sessions must not silently become confirmed outcomes.
The exact handling of a session with no full final state remains a downstream
data-quality decision.

## Validator behavior and non-goals

`validate_index_header`, `validate_series_row`, and `validate_envelope` return
immutable `ContractDiagnostic` values with `error` or `warning` severity and
stable codes. Structural errors identify inputs that cannot be safely
interpreted (for example, a non-object envelope or malformed `events` list).
Warnings retain usable records while calling out missing metadata, IDs, state
flags, or contradictions. Event diagnostics include the source line and
one-based event position. The functions inspect but do not mutate their input.

This is not a feed decoder, cross-record sequence checker, session assembler,
state replayer, schema migration layer, normalized match model, or result
analytics implementation. It does not make claims about positioning or vision
beyond fields explicitly supported by the source data. Those responsibilities
belong to later roadmap phases and must be guided by the documented
[objectives](objectives.md).

## Data-use constraints

The starter data is proprietary and licensed for the hackathon project during
the hackathon period only. Keep the local data repository outside version
control; do not add source files, copied metadata, extracts, or reconstructable
derived datasets to this project. Contract tests use invented synthetic values
only. Follow the starter repository's `LICENSE.md` and data-use instructions.