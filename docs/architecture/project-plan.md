# MacroLens: Project Plan

This document turns the [target architecture](architecture.md) and
[project objectives](objectives.md) into an ordered, testable delivery roadmap.
It describes planned work, not a claim that the target platform is already
implemented. Phases may be delivered incrementally, but each phase's completion
criteria should be met before dependent work treats its outputs as reliable.

## Current Baseline

- `scripts/inspect_events.py` reads `val/series.csv` and `lol/series.csv` and
  streams indexed compressed feeds to count event types. It is an inventory
  utility, not a normalized ingestion service or analytics platform.
- `tests/unit/test_inspect_events.py` covers the scanner with synthetic
  compressed feeds, including counts, sparse indexes, malformed input, path
  selection, and source-file preservation.
- `app/ingestion/reader.py` now streams indexed envelopes with contract
  diagnostics, provenance, and explicit scan-completeness status; its synthetic
  tests cover local reader behavior, not a full licensed-data scan.
- `app/` now contains ingestion and analysis package boundaries plus shared
  configuration and error homes. `main.py` remains a sample greeting script;
  neither it nor the current packages implement the target API or the complete
  MacroLens platform.
- The README's old root-level scanner path has been corrected to
  `scripts/inspect_events.py`.
- The architecture and objectives documents describe intended components and
  scope. Phases 3, 4, and 5 now supply normalized match/session/state
  representations, conservative per-session combat summaries, and observed
  objective evidence with qualified game/tower timing relationships. Economy,
  macro analysis, report workflow, FastAPI service, and React dashboard are not
  asserted here as complete.

## Delivery Roadmap

### Phase 0 — Foundations and delivery conventions

**Prerequisites:** Review the objectives, target architecture, repository
baseline, and applicable GRID data-use terms.

**Deliverables:**

- Establish a maintainable Python project layout and configuration for the
  ingestion and analysis packages without selecting a persistence technology
  prematurely.
- Define shared conventions for types, errors, logging, configuration, and
  deterministic tests.
- Keep licensed GRID data local and out of version control; use synthetic or
  otherwise authorized fixtures for automated tests.

**Completion criteria:** The application package can be imported and its test
suite run through the documented project workflow; configuration and errors
have a documented home; a repository check confirms that test fixtures and
committed documentation contain no GRID source feeds or extracts.

**Status:** Foundation files and the documented import/test workflow are in
place, and local docs/tests content and ignore-rule checks passed. A
tracked/staged-content audit remains unverified because this workspace has no
Git metadata.

### Phase 1 — GRID feed contract discovery

**Prerequisites:** Phase 0 conventions and access to an authorized local GRID
checkout; the existing event-count script can help identify event-type
frequency but does not define the complete data contract.

**Deliverables:**

- Inspect the indexed series metadata and representative feed structures for
  the supported game, documenting envelope fields, event fields, identifiers,
  time/session markers, and available match, team, player, and game metadata.
- Record which event types and fields are observed, optional, unknown, or
  inconsistently populated; distinguish verified source behavior from
  assumptions.
- Specify how unsupported event types and missing or contradictory fields are
  retained, rejected, or reported, with provenance back to the source feed and
  line/event where practical.
- Define authorized synthetic fixtures and contract tests without copying
  proprietary source records into the repository.

**Completion criteria:** A reviewed contract describes the index and envelope
shapes, known optionality and uncertainty, and source-reference strategy; tests
exercise representative valid and invalid shapes using authorized synthetic
fixtures; unresolved assumptions are explicit rather than silently encoded.

**Status:** Complete for the documented LoL feed contract. The starter schema
documentation and one indexed local feed sample informed
[`grid-feed-contract.md`](grid-feed-contract.md); lightweight validators and
11 synthetic contract tests cover index and envelope shapes, diagnostics,
unknown fields/types, state flags, and source locations. No source records were
copied. Broader field-optionalities and cross-record/session behavior remain
explicitly limited or deferred; the Phase 2 reader consumes this contract but
does not infer those deferred semantics.

### Phase 2 — Indexed, streaming feed ingestion

**Prerequisites:** Phase 1 identifies the supported index and compressed-feed
formats and their contract.

**Deliverables:**

- Build reusable ingestion components that select feeds through the supported
  series indexes, open compressed JSONL feeds as streams, and parse one envelope
  at a time.
- Preserve source files: do not modify GRID data or create persistent
  decompressed copies. Report failures with feed and record location when
  available, and distinguish a complete scan from a partial failure.
- Keep event type and payload information available to later normalization,
  including unrecognized types for safe forward compatibility.
- Add unit and integration coverage for multiple indexes/feeds, malformed
  compression or JSON, missing files, sparse checkouts, and source preservation.

**Completion criteria:** Contract fixtures can be ingested deterministically;
invalid or missing indexed inputs fail visibly rather than yielding
misrepresented complete results; a large synthetic feed is processed
incrementally without retaining the whole decompressed feed in memory or on
disk; source bytes remain unchanged.

**Status:** Complete for indexed streaming and reader lifecycle behavior.
`app/ingestion/reader.py` streams the supported game indexes, validates rows
and envelopes, retains unknown data and warning diagnostics, attaches index and
feed provenance, prevents resolved paths from escaping the data root, and
distinguishes complete, sparse-partial, failed, and cancelled scans. Eleven
synthetic integration tests cover multiple indexes and feeds, malformed input,
late failure, sparse checkouts, symlinks, source preservation, and bounded
memory on a generated feed. No full licensed-data scan was run. Phase 3 adds
normalized models and conservative session/state handling; full state-delta
replay and analytics remain out of scope for this reader phase.

### Phase 3 — Normalized models and data quality

**Prerequisites:** Phases 1 and 2 provide a documented source contract and
reliable parsed envelopes.

**Deliverables:**

- Define normalized match, game, team, player, and event representations with
  stable identifiers, source provenance, timestamps/session context where
  available, and explicit optional/unknown values.
- Add validation and quality reporting for malformed, incomplete, duplicate,
  out-of-order, or contradictory records without discarding useful evidence
  silently.
- Model partial states and explicit reversals as state transitions, and
  represent feed sessions and invalid results so downstream analysis can
  distinguish confirmed outcomes from unfinished or unusable records.
- Test normalization and validation for valid data, missing fields, unknown
  event types, partial sequences, reversals, session boundaries, and invalid
  results using synthetic fixtures.

**Completion criteria:** Contract fixtures normalize reproducibly with
source-event references intact; quality issues are observable and do not
silently become facts; tests demonstrate that partial, reversed, session-bound,
and invalid-result cases are represented distinctly so dependent analytics can
exclude or qualify them appropriately.

**Status:** Complete for one-feed normalized models and conservative quality
reporting. `app/ingestion/models.py` defines scoped event references, session
and result states, entities, transitions, and findings. `normalize_feed()` in
`app/ingestion/normalize.py` preserves raw event payloads and provenance,
assembles sessions only from explicit start/end markers, reports duplicate IDs
and sequence anomalies, and applies full snapshots plus safe object/ID-keyed
partial updates. Unrecognized types and undocumented delta operations remain
available as evidence; deltas are not replayed. Reversal links are created only
for a unique prior event with matching action and actor/target identities.

The normalizer does not load `meta/games.csv`; a result remains unknown unless
the final full feed state explicitly supplies `session_valid: true` and a
non-null `result`. Incomplete or contradictory sessions, invalid flags,
ambiguous state updates, and uncertain reversals are not promoted to confirmed
outcomes. Seventeen synthetic tests cover normalization and compressed-reader
integration. Each returned `NormalizedMatch` contains the normalized contents
of one feed in memory, so callers should process feeds individually; no full
licensed-data scan was run. Later analysis phases consume these normalized
records without changing Phase 3's state-replay limitations; persistence and
full `seriesStateDelta` replay remain out of scope.

### Phase 4 — Combat analysis

**Prerequisites:** Phase 3 supplies normalized events, scoped participants,
session context, and quality status. The contract does not catalog combat event
semantics; the supported labels below are an explicit, limited analysis
allowlist rather than a claim about all available combat data.

**Deliverables:**

- Implement supported kill/death, multikill, and ability-use metrics, retaining
  event references and clear definitions for each metric.
- Separate confirmed counts from metrics that cannot be computed because of
  incomplete, reversed, or invalid event sequences.
- Test calculations, boundaries, event ordering, duplicates, unknown events,
  and excluded or qualified records with synthetic matches.

**Completion criteria:** Metrics are deterministic for the same normalized
input, definitions and exclusions are documented, and tests show that every
reported result can be traced to its contributing events or carries an explicit
data-quality caveat.

**Status:** Complete for deterministic, per-session observed counts of the
exact `player-killed-player`, `player-multikilled-player`, and
`player-used-ability` labels in `app/analysis/combat.py`. A kill event counts
once for its actor and once for its target's deaths; a multikill announcement
does not add another kill; an ability event counts once for its scoped player
and ability. Summaries retain source event references and session-scoped player
breakdowns; they do not infer streaks, team attribution, or game-level totals.

`CombatTotals` is populated only for closed sessions with an explicitly
confirmed normalized result and no relevant quality blockers. Unsupported
event types, duplicated IDs, malformed or misidentified combat events,
contradictory types, sequence anomalies, and unresolved reversals leave totals
unavailable; unambiguously reversed combat events are excluded. A reversed game
start also withholds totals because the normalizer cannot reliably assign
events to games. The Phase 1 contract does not establish a complete event-type
census or verify these labels' semantics across all feeds, so observed counts
are evidence, not proof of complete match coverage. Seventeen synthetic tests
exercise event counting, provenance, session separation, reversal and rollback
handling, invalid identities, duplicates, unknown events, and ordering. The
caller must still inspect the reader's final scan status.

### Phase 5 — Objective analysis

**Prerequisites:** Phase 3 supplies normalized event provenance, session
quality, and scoped identities. The starter README documents a limited set of
LoL objective and structure labels, but neither it nor Phase 1 establishes a
complete event census or verifies every label's semantics across feeds.

**Deliverables:**

- Count only the documented `player-completed-slayDragon`,
  `player-completed-slayBaron`, `player-completed-slayVoidGrub`,
  `player-completed-slayRiftHerald`, `player-destroyed-tower`,
  `player-destroyed-fortifier`, and `player-destroyed-base` labels, retaining
  source event references and session-scoped player breakdowns.
- Compare observed Dragon, Baron, Void Grub, or Rift Herald events with tower
  destructions only within unambiguous explicit game start/end markers and when
  envelope timestamps are parseable and strictly increasing.
- Test missing and unsupported labels, partial state, multiple games, timestamp
  ties/order, invalid sessions, duplicates, contradictions, and reversals with
  synthetic normalized feeds.

**Completion criteria:** Each objective metric has a documented event basis and
quality policy; tests verify ordering and partial-state behavior, and reports do
not treat unavailable events as evidence that an objective did not occur.

**Status:** Complete for observed counts of the seven exact labels in
`app/analysis/objectives.py`. The API returns event evidence in feed order,
observed category counts, scoped player summaries, quality findings, and
qualified same-game objective/tower temporal associations. Comparisons are
withheld for invalid or incomplete sessions, ambiguous marker pairs, duplicate
or contradictory evidence, reversals, and missing, tied, or out-of-order event
times; partial state is not replayed to infer objectives. Unknown objective-like
labels remain unsupported, absent categories are not reported as zero, and no
team ownership, cross-match pattern, outcome inference, or causal relationship
is claimed. Twelve synthetic tests (including five timestamp subtests) cover
the supported labels, provenance, multiple games, and suppression cases. The
caller must still inspect the reader's final scan status; no licensed-data scan
was run.

### Phase 6 — Economy analysis

**Prerequisites:** Phase 3 validates player, item, event-time, and game context;
Phase 1 confirms which purchase, sale, and economic fields are present.

**Deliverables:**

- Implement only supported item purchase/sale and progression measures, with
  explicit handling for missing values, repeated events, and reversals.
- Investigate correlations with outcomes only after invalid and unfinished
  results are excluded or explicitly qualified; describe these as associations,
  not causal effects.
- Test progression ordering, incomplete inventories, invalid-result handling,
  and reproducibility on synthetic data.

**Completion criteria:** Documented economy measures reproduce from normalized
events, tests cover incomplete and contradictory sequences, and any outcome
comparison states its population and limitations without claiming causation.

### Phase 7 — Macro gameplay analysis

**Prerequisites:** Phase 3 provides reliable timing and match state; Phases 5
and 6 provide objective and economy outputs, and Phase 4 provides combat
context where relevant. Individual indicators may be prototyped earlier, but
cross-domain conclusions depend on these inputs.

**Deliverables:**

- Define observable indicators for tower/plate progression, objective
  sequencing, and map-pressure proxies that are supported by the feed contract.
- Combine domain metrics into interpretable team and match patterns, preserving
  evidence references, cohort definitions, and data-quality caveats.
- Test indicator derivation, aggregation, reproducibility, and cases where
  missing or invalid data must prevent a conclusion.

**Completion criteria:** Each macro finding has a documented method, input
population, and event evidence; tests demonstrate stable results and correct
qualification for incomplete data. No position- or vision-based claim is made
unless a verified data source supports it.

### Phase 8 — Scouting and report assembly

**Prerequisites:** Phases 3–7 provide normalized data and the analysis results
needed by the selected report; reports can be built incrementally around
completed analyses.

**Deliverables:**

- Define report structures for match-level summaries and team/opponent
  comparisons, including metric definitions, scope, caveats, and links to
  supporting match events.
- Assemble findings without hiding missing coverage, invalid matches, or
  differences in the underlying sample; make report generation deterministic
  for fixed inputs and filters.
- Test report contents, evidence links, filters, empty results, and mixed-quality
  match sets.

**Completion criteria:** A report consumer can reproduce how each finding was
derived and navigate to its supporting events; tests verify scope and caveats
survive assembly, and comparisons do not silently mix incompatible or
insufficient samples.

### Phase 9 — FastAPI service

**Prerequisites:** Phase 8 defines the initial report contract; the service may
expose a narrow vertical slice before every analysis is complete, provided the
API clearly identifies available capabilities.

**Deliverables:**

- Implement FastAPI endpoints for supported match/team queries and report
  requests using explicit request/response schemas and validation.
- Map invalid filters, unavailable data, and analysis failures to documented
  responses; keep source paths and licensed feed contents out of public API
  responses.
- Add endpoint tests for success, validation, empty/missing data, failure
  handling, and evidence references; document API behavior for the dashboard.

**Completion criteria:** The service contract is documented and exercised by
automated tests; valid requests return the defined report shape, invalid or
unsupported requests fail clearly, and responses preserve report provenance
without exposing GRID source records.

### Phase 10 — React and TypeScript dashboard

**Prerequisites:** Phase 9 provides a stable API contract for at least one
supported report workflow; UI work can proceed incrementally against that
contract.

**Deliverables:**

- Build dashboard views for selecting supported matches/teams, reviewing
  reports and comparisons, and inspecting the evidence and caveats behind
  findings.
- Represent loading, empty, partial, unavailable, and error states clearly;
  avoid presenting unsupported analysis as available.
- Add component or interaction tests for filters, report rendering, evidence
  navigation, and incomplete/error states; verify keyboard-accessible controls
  and readable visualizations.

**Completion criteria:** Users can complete the supported report workflow and
inspect its traceable evidence; UI tests cover normal and non-success states,
and displayed values and caveats agree with the API response.

### Phase 11 — Integrated validation and release readiness

**Prerequisites:** At least one end-to-end vertical slice exists across
ingestion, normalization, analysis, reporting, API, and dashboard. Other
analytics can remain explicitly marked as unavailable until their phases are
complete.

**Deliverables:**

- Run an end-to-end workflow using authorized local GRID data where permitted
  and synthetic contract fixtures in automated CI; do not copy licensed feeds
  or extracts into test artifacts or documentation.
- Validate the objectives' success criteria: reliable supported-feed
  processing, event extraction and validation, reproducible metrics,
  meaningful and interpretable macro patterns, accessible presentation, and
  traceable underlying events.
- Exercise malformed, incomplete, reversed, session-bound, sparse, and invalid
  records across the pipeline; verify errors and caveats reach the report and
  interface.
- Profile representative large-feed processing and report generation, then
  address demonstrated bottlenecks without sacrificing streaming or
  reproducibility. Keep persistence choices open until measured requirements
  justify one.

**Completion criteria:** Automated unit, contract, API, UI, and end-to-end
checks pass for supported workflows; each objective success criterion has
documented evidence or an explicit remaining gap; a permitted local-data run
does not modify source feeds; performance constraints and known limitations are
recorded before release.

## Cross-Cutting Risks and Constraints

- **Large compressed feeds:** Process incrementally, avoid unnecessary
  decompressed copies, and measure representative workload costs before
  optimizing or selecting storage.
- **Licensed, local-only data:** Follow GRID terms; keep source data and
  derivatives out of version control and public reports, and use only
  authorized synthetic fixtures in the repository.
- **Incomplete or contradictory records:** Preserve quality metadata and
  provenance; partial states, explicit reversals, feed sessions, and invalid
  results must be resolved or qualified before drawing conclusions.
- **Reproducible evidence:** Version metric definitions and retain references to
  source events and report filters so results can be independently checked.
- **Scope limits:** Do not claim player positioning or vision control without
  supporting data; real-time intervention, automated gameplay, guaranteed
  predictions, and replacing human analysts remain out of scope.
- **Unchosen implementation details:** The roadmap does not prescribe a
  database, persistence model, deployment platform, or fixed performance
  threshold; choose these only when verified requirements and measurements
  support the decision.