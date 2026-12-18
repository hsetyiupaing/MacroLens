# MacroLens — Project Objectives

## 1. Project Overview

**MacroLens** is a League of Legends match-analysis and scouting platform built around GRID esports match data.

The project aims to transform raw professional match events into meaningful strategic insights, helping users understand how professional teams approach macro gameplay, objective control, map pressure, team fights, and strategic decision-making.

Rather than focusing primarily on conventional statistics such as KDA, MacroLens emphasizes the strategic context behind match outcomes.

## 2. Problem Statement

Traditional match statistics provide information about what happened during a game but often fail to explain the strategic decisions that influenced its outcome.

For example:

- Why did a team secure an objective?
- How did a team establish control before Baron?
- Which team created greater map pressure?
- How did an early tower advantage influence subsequent objectives?
- What strategic patterns distinguish successful teams?

MacroLens aims to extract and analyze available GRID event data to answer these questions.

## 3. Primary Objectives

### 3.1 GRID Data Processing

- Read compressed GRID match feeds.
- Parse match envelopes and individual events.
- Normalize event representations.
- Extract relevant match, team, player, and objective information.
- Validate processed data and handle incomplete records.

### 3.2 Combat Analysis

- Analyze kills and deaths.
- Identify multikill events.
- Examine ability usage.
- Analyze combat patterns where the available data permits.

### 3.3 Objective Analysis

- Analyze Dragon, Baron, Rift Herald, Void Grub, and other available objectives.
- Examine objective acquisition patterns.
- Study the relationship between objectives and tower destruction.
- Identify recurring objective-control patterns.

### 3.4 Economy Analysis

- Examine item purchases and sales.
- Track item progression.
- Investigate available economic indicators.
- Analyze correlations between item progression and match outcomes.

### 3.5 Macro Gameplay Analysis

- Examine tower and turret plate progression.
- Analyze objective sequencing.
- Investigate map-pressure indicators.
- Identify strategic patterns across teams and matches.
- Generate interpretable macro-level insights.

### 3.6 Scouting and Reporting

- Provide match-level analytical reports.
- Support team and opponent scouting.
- Present strategic patterns in an understandable format.
- Help users compare teams and their gameplay tendencies.

## 4. Target Users

- League of Legends esports analysts.
- Competitive team coaches.
- Professional and amateur players.
- Esports researchers.
- People interested in understanding professional League of Legends macro gameplay.

## 5. Technology Stack

| Component | Technology |
|---|---|
| Backend | Python |
| API | FastAPI |
| Data processing | Python, Zstandard |
| Frontend | React, TypeScript |
| Testing | pytest |
| Data source | STL GRID Hackathon dataset |

Additional technologies may be introduced when justified by implementation requirements.

## 6. Project Scope

### In Scope

- Professional League of Legends match analysis.
- GRID event extraction and normalization.
- Statistical and strategic analysis.
- Team and opponent scouting.
- Analytical reporting and visualization.

### Out of Scope

- Real-time game intervention.
- Automated gameplay or scripting.
- Guaranteed predictions of match outcomes.
- Claims about player positioning or vision control without supporting data.
- Replacing professional human analysts.

## 7. Development Principles

1. Data-driven development: Implement features based on verified dataset capabilities.
2. Modularity: Separate ingestion, analytics, business logic, and API layers.
3. Testability: Develop independently testable components.
4. Interpretability: Explain how analytical conclusions are produced.
5. Reliability: Handle incomplete and malformed match data safely.
6. Extensibility: Allow additional analytics modules without redesigning the entire system.

## 8. Expected Deliverables

1. GRID data ingestion engine.
2. Normalized match-event representation.
3. Combat analytics module.
4. Objective analytics module.
5. Economy analytics module.
6. Macro-analysis engine.
7. FastAPI backend.
8. React-based analytical dashboard.
9. Automated tests and technical documentation.

## 9. Project Success Criteria

MacroLens will be considered successful when it can:

- Reliably process supported GRID match feeds.
- Extract and validate relevant match events.
- Generate reproducible analytical metrics.
- Identify meaningful macro-level patterns.
- Present findings through an accessible interface.
- Demonstrate its analytical conclusions using traceable underlying match events.