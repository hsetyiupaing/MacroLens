# MacroLens — Target Architecture

This document describes the **proposed target architecture** for MacroLens, based
on the [project objectives](objectives.md). It is a design reference, not a claim
that every component shown is already implemented. The persistence strategy is
intentionally unspecified; the normalized match model may be processed in
memory or persisted later if implementation needs justify it.

## 1. Architecture Overview

The system reads GRID match feeds, validates and normalizes their events, runs
focused analyses, and presents traceable reports through an API and dashboard.
The GRID repository is an external, read-only input; the application does not
modify or redistribute its source data.

```mermaid
flowchart LR
    GRID["GRID dataset<br/>Compressed League of Legends feeds"]
    INGEST["Python ingestion<br/>Stream and parse envelopes"]
    VALIDATE["Validation and normalization<br/>Handle malformed or incomplete records"]
    MODEL["Normalized match model<br/>Matches, teams, players, games, events"]

    subgraph ANALYTICS["Analysis services"]
        COMBAT["Combat analysis"]
        OBJECTIVES["Objective analysis"]
        ECONOMY["Economy analysis"]
        MACRO["Macro gameplay analysis"]
        COMBAT --> MACRO
        OBJECTIVES --> MACRO
        ECONOMY --> MACRO
    end

    REPORTS["Scouting and reporting<br/>Metrics, patterns, explanations, event evidence"]
    API["FastAPI backend<br/>Analysis and report endpoints"]
    UI["React + TypeScript dashboard"]
    USERS["Analysts, coaches, players,<br/>and esports researchers"]

    GRID -->|"Indexed compressed feeds"| INGEST
    INGEST -->|"Parsed envelopes and events"| VALIDATE
    VALIDATE -->|"Validated normalized records"| MODEL
    MODEL --> COMBAT
    MODEL --> OBJECTIVES
    MODEL --> ECONOMY
    MODEL --> REPORTS
    COMBAT --> REPORTS
    OBJECTIVES --> REPORTS
    ECONOMY --> REPORTS
    MACRO --> REPORTS
    REPORTS -->|"Results with traceable evidence"| API
    API -->|"Reports and insights"| UI
    UI -->|"Filters and analysis requests"| API
    USERS --> UI
```

The normalized match model is the shared boundary between ingestion and
analytics. Analysis output should explain how a metric or pattern was derived
and retain references to supporting match events where those events provide
evidence. The model and report data are logical components here; no database or
storage technology is prescribed.

## 2. Data-Flow Diagram

### Context view

```mermaid
flowchart LR
    USER["MacroLens user<br/>Analyst, coach, player, researcher"]
    GRID["External GRID dataset<br/>Read-only compressed match feeds"]
    SYSTEM(["MacroLens analysis platform"])

    GRID -->|"Match envelopes and events"| SYSTEM
    USER -->|"Match, team, and analysis queries"| SYSTEM
    SYSTEM -->|"Reports, metrics, comparisons,<br/>and event evidence"| USER
```

### Processing view

```mermaid
flowchart TD
    SOURCE["GRID series index and compressed feeds"]
    P1(("1. Select and stream feeds"))
    P2(("2. Parse, validate, and normalize"))
    D1[("Normalized match model<br/>Logical processing data")]
    P3(("3. Calculate analysis results"))
    P4(("4. Build traceable reports"))
    API["FastAPI service"]
    DASH["React dashboard"]
    USER["Analyst, coach, player,<br/>or researcher"]

    SOURCE -->|"Selected compressed feed"| P1
    P1 -->|"JSON envelopes and events"| P2
    P2 -->|"Validated match, game, team,<br/>player, and event records"| D1
    D1 -->|"Normalized records"| P3
    P3 -->|"Combat, objective, economy,<br/>and macro findings"| P4
    D1 -->|"Supporting event references"| P4
    P4 -->|"Report and evidence"| API
    DASH -->|"Query and filter"| API
    API -->|"Requested analysis result"| DASH
    USER --> DASH
```

The normalized match model is shown as a logical data store for clarity, not as
a decision to persist data. Processing must account for malformed or incomplete
records, and analysis should only assert conclusions supported by available
feed data.

## 3. Use-Case Diagram

This flowchart represents use cases and their actor relationships using
standard Mermaid syntax.

```mermaid
flowchart LR
    subgraph BOUNDARY["MacroLens platform"]
        direction TB
        UC1(["Inspect a match report"])
        UC2(["Analyze combat patterns"])
        UC3(["Analyze objective control"])
        UC4(["Review economy and item progression"])
        UC5(["Explore macro patterns"])
        UC6(["Scout and compare teams"])
        UC7(["Trace findings to match events"])

        UC1 --> UC2
        UC1 --> UC3
        UC1 --> UC4
        UC1 --> UC5
        UC1 --> UC7
        UC6 --> UC1
    end

    ANALYST["Analyst / researcher"]
    COACH["Coach"]
    PLAYER["Player"]

    ANALYST --> UC1
    ANALYST --> UC5
    ANALYST --> UC6
    COACH --> UC1
    COACH --> UC6
    PLAYER --> UC1
    PLAYER --> UC2
    PLAYER --> UC3
```

Team comparison and scouting are supported by the same match-level reports and
analysis results. The intended product is analytical and explanatory: it does
not intervene in live games or promise match-outcome predictions.

## 4. Example Analysis Interaction

The sequence below illustrates a user requesting a team-level macro report. It
describes the intended request flow; endpoint names and persistence behavior
remain implementation decisions.

```mermaid
sequenceDiagram
    actor User as Analyst or coach
    participant UI as React dashboard
    participant API as FastAPI backend
    participant Analysis as Analysis services
    participant Model as Normalized match model
    participant Ingest as GRID ingestion
    participant GRID as GRID dataset (read-only)

    User->>UI: Select team, matches, and report filters
    UI->>API: Request macro/scouting report
    API->>Analysis: Validate request and run analysis
    Analysis->>Model: Request normalized match records
    alt Required match data is available
        Model-->>Analysis: Match events and metadata
    else Match data has not been prepared
        Analysis->>Ingest: Request selected feed processing
        Ingest->>GRID: Stream indexed compressed feed
        GRID-->>Ingest: Envelopes and events
        Ingest->>Ingest: Parse, validate, and normalize
        Ingest-->>Model: Provide normalized match records
        Model-->>Analysis: Match events and metadata
    end
    Analysis->>Analysis: Calculate findings and link evidence
    Analysis-->>API: Report, metrics, caveats, and event references
    API-->>UI: Return requested report
    UI-->>User: Display findings and supporting evidence
```

## 5. Design Constraints

- Treat GRID feeds as licensed, external source data and read them without
  modifying them.
- Keep ingestion, normalization, analysis, API, and presentation concerns
  modular so each layer can be tested independently.
- Handle incomplete or malformed records safely and communicate limitations in
  resulting reports.
- Keep analytical conclusions interpretable and traceable to supporting data.
- Do not infer player positioning or vision control without data that supports
  those claims; real-time intervention and guaranteed predictions are outside
  the stated project scope.