---
sessionId: session-261217-224221-xodd
---

# Requirements

### Goal
Implement Phase 3 normalized match models and observable data quality on top of the existing indexed GRID reader, without adding analytics or persistence.

### Scope
- Add typed ingestion models and per-feed normalization with provenance, cautious state reconciliation, explicit reversal evidence, and quality findings.
- Add synthetic unit and reader-integration tests, and document the API, assumptions, limits, and Phase 3 status.
- Do not add analytics, persistence, full-dataset scans, or source-feed-derived artifacts.

# Technical Design

### Baseline
`app/ingestion/reader.py` streams indexed feeds and yields decoded envelopes with source/index provenance and contract diagnostics. Phase 1 contract validation is in `app/ingestion/contract.py`; Phase 2 ingestion is complete. There are not yet normalized match models or state/reversal semantics.

### Implementation design
- Define typed series/session/match/team/player/game/event/state-transition and quality representations that preserve unknown values and reader provenance.
- Normalize one indexed feed at a time; scope identities to title, series, and session; detect anomalies without guessing session boundaries from sequence resets alone.
- Reconcile snapshots and safe partial updates, retain reversal evidence, link only unambiguous reversals, and gate outcomes conservatively on final state and session markers.
- Keep reader scan status authoritative; callers must exhaust the reader and inspect its completion state.

### File structure
- Add `app/ingestion/models.py`, `app/ingestion/normalize.py`, and `tests/unit/test_normalize.py`.
- Update `README.md` and `docs/architecture/project-plan.md` with Phase 3 status and limitations.

# Validation

### Validation
- Cover synthetic sessions, identity/timestamp gaps, unknown events, malformed and contradictory input, sequence anomalies, provenance, state merges, reversals, and outcome gating.
- Run targeted and full pytest suites and validate documentation links, status, and data-artifact safety.

# Delivery Steps

### ✓ Step 1: Document the baseline and data-processing roadmap
The project plan describes the current baseline and the steps needed to produce reliable normalized match data.

- Create `docs/architecture/project-plan.md` with links to the objectives and target architecture.
- Record existing script and test coverage without presenting target services as implemented.
- Define ordered foundations, feed ingestion, normalization, and data-quality phases with dependencies, deliverables, and completion criteria.

### ✓ Step 2: Document the analytics and product roadmap
The project plan maps normalized data to the target analytics, reports, API, and dashboard.

- Define combat, objective, economy, and macro analysis phases with traceable evidence and appropriate prerequisites.
- Describe reporting, FastAPI, React/TypeScript, and integrated validation phases with concrete completion criteria.
- Document licensing, data-quality, scope, and performance risks; check links and consistency with both architecture documents.

### ✓ Step 3: Discover the GRID feed contract
Establish and test a source-grounded contract for indexed League of Legends GRID feeds without implementing streaming ingestion.

- Review starter-provided schema/reference documentation and a single authorized local feed sample.
- Add lightweight shape validation, synthetic tests, and contract documentation with uncertainties explicit.
- Update the project roadmap and README to describe Phase 1 accurately; verify the suite and documentation/data-safety checks.

### ✓ Step 4: Define normalized ingestion models
Create typed normalized records and quality representations that retain feed provenance and unknown values.

### ✓ Step 5: Normalize feed sessions and state
Build the per-feed normalizer with cautious session detection, safe state reconciliation, explicit reversals, and conservative outcomes.

### ✓ Step 6: Verify normalization behavior
Add synthetic unit and compressed-reader integration tests for expected, incomplete, anomalous, and ambiguous inputs.

### ✓ Step 7: Document Phase 3
Update the README and project roadmap with the normalization API, semantics, limitations, and verified completion status.

# Current Work: Phase 5 Objective Analysis

### Goal
Implement Phase 5 objective analysis over normalized LoL sessions with traceable observations and cautious objective/tower timing comparisons.

### Scope
- Add documented Dragon, Baron, Rift Herald, Void Grub, tower, fortifier, and base labels; observed acquisition counts, player breakdowns, ordering, and qualified same-game tower relationships.
- Exclude team attribution, unverified drake subtypes, cross-match patterns, outcome inference, and licensed-data scans.

### Technical Design
- Use the starter README's exact documented event labels, source event references, session-scoped player identities, and normalized reversal links.
- Require unambiguous explicit game start/end markers and parseable, strictly ordered event times for objective/tower comparisons; suppress comparisons for invalid, incomplete, duplicate, contradictory, or reversed contexts.
- Report observed counts only; partial state cannot fill missing events or identify team ownership, and unknown labels prevent completeness claims.

### Delivery Steps

### ✓ Step 8: Implement objective analysis
Add deterministic typed per-session objective evidence, counts, ordering, and conservatively qualified game/tower relationships.

### ✓ Step 9: Verify objective analysis
Add synthetic normalization integration tests for supported labels, provenance, boundaries, ordering, data quality, reversals, and negative cases; run targeted and full suites.

### ✓ Step 10: Document Phase 5
Update the README and project roadmap with event definitions, assumptions, limitations, and verified Phase 5 status; check links and consistency.