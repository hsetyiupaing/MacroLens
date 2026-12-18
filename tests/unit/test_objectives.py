import unittest
from dataclasses import replace
from pathlib import Path

from app.analysis.objectives import ObjectiveKind, analyze_objectives
from app.ingestion.contract import validate_envelope
from app.ingestion.models import ResultStatus, SessionStatus
from app.ingestion.normalize import normalize_feed
from app.ingestion.reader import FeedSource, IngestedEnvelope


SERIES_ID = "synthetic-objectives-series"
DATA_ROOT = Path("/synthetic/grid-data")
VALID_STATE = {"session_valid": True, "result": {"winner": "team-1"}}


def event(
    event_id,
    actor_type,
    actor_id,
    action,
    target_type,
    target_id,
    **fields,
):
    result = {
        "id": event_id,
        "type": f"{actor_type}-{action}-{target_type}",
        "actor": {"type": actor_type, "id": actor_id},
        "action": action,
        "target": {"type": target_type, "id": target_id},
        "includesFullState": False,
    }
    result.update(fields)
    return result


def feed_start(event_id="feed-start"):
    return event(event_id, "grid", "grid", "started", "feed", "feed")


def feed_end(event_id="feed-end", state=None):
    return event(
        event_id,
        "grid",
        "grid",
        "ended",
        "feed",
        "feed",
        includesFullState=True,
        seriesState=VALID_STATE if state is None else state,
    )


def game_start(game_id="game-1", event_id=None):
    return event(
        event_id or f"{game_id}-start",
        "series",
        SERIES_ID,
        "started",
        "game",
        game_id,
    )


def game_end(game_id="game-1", event_id=None):
    return event(
        event_id or f"{game_id}-end",
        "series",
        SERIES_ID,
        "ended",
        "game",
        game_id,
    )


def objective(kind, event_id, player_id="player-1", **fields):
    details = {
        "dragon": ("completed", "slayDragon"),
        "baron": ("completed", "slayBaron"),
        "void_grub": ("completed", "slayVoidGrub"),
        "rift_herald": ("completed", "slayRiftHerald"),
        "tower": ("destroyed", "tower"),
        "fortifier": ("destroyed", "fortifier"),
        "base": ("destroyed", "base"),
    }
    action, target_type = details[kind]
    return event(
        event_id,
        "player",
        player_id,
        action,
        target_type,
        f"{kind}-target-{event_id}",
        **fields,
    )


def normalized_session(groups, timestamps=None):
    records = []
    if timestamps is None:
        timestamps = [f"2025-01-01T00:00:{second:02d}.000Z" for second in range(len(groups))]
    for line, (events, timestamp) in enumerate(zip(groups, timestamps), start=1):
        feed_path = DATA_ROOT / "lol" / "synthetic.jsonl.zst"
        source = FeedSource(
            game="lol",
            series_id=SERIES_ID,
            index_path=DATA_ROOT / "lol" / "series.csv",
            index_line_number=2,
            feed_path=feed_path,
            feed_line_number=line,
        )
        envelope = {
            "id": f"envelope-{line}",
            "correlationId": f"correlation-{line}",
            "occurredAt": timestamp,
            "seriesId": SERIES_ID,
            "sequenceNumber": line,
            "events": events,
        }
        records.append(
            IngestedEnvelope(
                source=source,
                index_metadata={"event": "Synthetic event", "stage": None},
                envelope=envelope,
                diagnostics=validate_envelope(
                    envelope,
                    source=str(feed_path),
                    line_number=line,
                    expected_series_id=SERIES_ID,
                ),
            )
        )
    match = normalize_feed(records)
    session = match.sessions[0]
    assert session.result_status is ResultStatus.CONFIRMED
    return session


def complete_game(game_events, game_id="game-1"):
    return [
        [feed_start()],
        [game_start(game_id)],
        *[[item] for item in game_events],
        [game_end(game_id)],
        [feed_end(state=VALID_STATE)],
    ]


class ObjectiveAnalysisTests(unittest.TestCase):
    def test_counts_documented_labels_and_retains_player_and_source_provenance(self):
        events = [
            objective("dragon", "dragon"),
            objective("baron", "baron", player_id="player-2"),
            objective("void_grub", "void-grub"),
            objective("rift_herald", "rift-herald"),
            objective("tower", "tower"),
            objective("fortifier", "fortifier"),
            objective("base", "base"),
        ]
        session = normalized_session(complete_game(events))

        result = analyze_objectives(session)

        self.assertEqual(
            {item.kind: item.count for item in result.counts},
            {
                ObjectiveKind.DRAGON: 1,
                ObjectiveKind.BARON: 1,
                ObjectiveKind.VOID_GRUB: 1,
                ObjectiveKind.RIFT_HERALD: 1,
                ObjectiveKind.TOWER: 1,
                ObjectiveKind.FORTIFIER: 1,
                ObjectiveKind.BASE: 1,
            },
        )
        self.assertEqual([item.source.event_id for item in result.events], [
            "dragon", "baron", "void-grub", "rift-herald", "tower", "fortifier", "base"
        ])
        self.assertEqual(result.events[0].source.source.feed_line_number, 3)
        self.assertEqual(result.events[0].source.event_position, 1)
        self.assertTrue(result.events[0].player_id.startswith("lol:synthetic-objectives-series:"))
        self.assertEqual({player.player_id for player in result.players}, {
            result.events[0].player_id,
            next(item.player_id for item in result.events if item.source.event_id == "baron"),
        })
        self.assertEqual(
            sum(item.count for player in result.players for item in player.counts),
            len(events),
        )

    def test_compares_objectives_to_towers_only_within_their_explicit_games(self):
        groups = [
            [feed_start()],
            [game_start("game-1")],
            [objective("dragon", "game-1-dragon")],
            [objective("tower", "game-1-tower")],
            [game_end("game-1")],
            [game_start("game-2")],
            [objective("tower", "game-2-tower")],
            [objective("baron", "game-2-baron")],
            [game_end("game-2")],
            [feed_end()],
        ]

        result = analyze_objectives(normalized_session(groups))

        self.assertEqual(len(result.tower_relationships), 2)
        first, second = result.tower_relationships
        self.assertNotEqual(first.game_id, second.game_id)
        self.assertTrue(first.objective_before_tower)
        self.assertEqual(first.seconds_between, 1.0)
        self.assertFalse(second.objective_before_tower)
        self.assertEqual(second.seconds_between, 1.0)
        self.assertEqual(first.objective_event.event_id, "game-1-dragon")
        self.assertEqual(first.tower_event.event_id, "game-1-tower")

    def test_does_not_infer_events_from_partial_state_or_count_unknown_drake_labels(self):
        unknown = objective("dragon", "unknown-drake")
        unknown["target"]["type"] = "slayInfernalDragon"
        unknown["type"] = "player-completed-slayInfernalDragon"
        partial = objective(
            "dragon",
            "visible-dragon",
            seriesState={"games": [{"id": "game-1", "objectives": ["baron"]}]},
        )
        result = analyze_objectives(
            normalized_session(complete_game([unknown, partial]))
        )

        self.assertEqual([item.source.event_id for item in result.events], ["visible-dragon"])
        self.assertEqual(result.counts[0].kind, ObjectiveKind.DRAGON)
        self.assertEqual(result.counts[0].count, 1)
        self.assertIn("objective_event_type_unsupported", {item.code for item in result.quality})

    def test_observation_without_game_markers_is_counted_but_not_compared(self):
        groups = [
            [feed_start()],
            [objective("dragon", "dragon")],
            [objective("tower", "tower")],
            [feed_end()],
        ]

        result = analyze_objectives(normalized_session(groups))

        self.assertEqual(len(result.events), 2)
        self.assertTrue(all(item.game_id is None for item in result.events))
        self.assertEqual(result.tower_relationships, ())
        self.assertIn("objective_event_outside_game_markers", {item.code for item in result.quality})

    def test_missing_malformed_tied_and_out_of_order_timestamps_suppress_comparisons(self):
        prefix = [[feed_start()], [game_start()]]
        suffix = [[game_end()], [feed_end()]]
        cases = (
            (
                [*prefix, [objective("dragon", "dragon")], [objective("tower", "tower")], *suffix],
                [
                    "2025-01-01T00:00:00Z",
                    "2025-01-01T00:00:01Z",
                    "not-a-timestamp",
                    "2025-01-01T00:00:03Z",
                    "2025-01-01T00:00:04Z",
                    "2025-01-01T00:00:05Z",
                ],
                "objective_timestamp_missing_or_invalid",
            ),
            (
                [*prefix, [objective("dragon", "dragon")], [objective("tower", "tower")], *suffix],
                [f"2025-01-01T00:00:{second:02d}Z" for second in (0, 1, 2, 2, 4, 5)],
                "objective_timestamp_not_strictly_increasing",
            ),
            (
                [*prefix, [objective("dragon", "dragon")], [objective("tower", "tower")], *suffix],
                [f"2025-01-01T00:00:{second:02d}Z" for second in (0, 1, 4, 3, 5, 6)],
                "objective_timestamp_not_strictly_increasing",
            ),
        )
        for groups, timestamps, quality_code in cases:
            with self.subTest(quality_code=quality_code, timestamps=timestamps):
                result = analyze_objectives(normalized_session(groups, timestamps))
                self.assertEqual(result.tower_relationships, ())
                self.assertIn(quality_code, {item.code for item in result.quality})

    def test_missing_game_end_marker_suppresses_relationships(self):
        groups = [
            [feed_start()],
            [game_start()],
            [objective("dragon", "dragon")],
            [objective("tower", "tower")],
            [feed_end()],
        ]

        result = analyze_objectives(normalized_session(groups))

        self.assertEqual(result.tower_relationships, ())
        self.assertIn("objective_game_end_missing", {item.code for item in result.quality})

    def test_invalid_or_incomplete_sessions_suppress_relationships(self):
        groups = complete_game([objective("dragon", "dragon"), objective("tower", "tower")])
        complete = normalized_session(groups)

        for session in (
            replace(complete, status=SessionStatus.INCOMPLETE),
            replace(complete, result_status=ResultStatus.INVALID),
        ):
            with self.subTest(status=session.status, result=session.result_status):
                result = analyze_objectives(session)
                self.assertEqual(result.tower_relationships, ())

    def test_duplicate_event_ids_withhold_counts_for_ambiguous_events_and_relationships(self):
        groups = complete_game(
            [objective("dragon", "duplicate"), objective("tower", "duplicate")]
        )

        result = analyze_objectives(normalized_session(groups))

        self.assertEqual(result.events, ())
        self.assertEqual(result.tower_relationships, ())
        self.assertIn("objective_duplicate_event_id", {item.code for item in result.quality})

    def test_matched_objective_reversal_is_excluded_and_suppresses_game_comparison(self):
        dragon = objective("dragon", "dragon")
        reversal = event(
            "dragon-reversal",
            "player",
            "player-1",
            "!completed",
            "slayDragon",
            dragon["target"]["id"],
        )
        result = analyze_objectives(
            normalized_session(
                complete_game([dragon, reversal, objective("tower", "tower")])
            )
        )

        self.assertEqual([item.source.event_id for item in result.events], ["tower"])
        self.assertEqual(result.tower_relationships, ())
        self.assertIn("dragon-reversal", {
            item.event_id for item in result.excluded_reversal_events
        })
        self.assertIn("objective_reversal_excluded", {item.code for item in result.quality})

    def test_reversed_game_start_is_not_treated_as_a_valid_game_boundary(self):
        start = game_start()
        reversal = event(
            "game-start-reversal",
            "series",
            SERIES_ID,
            "!started",
            "game",
            "game-1",
        )
        result = analyze_objectives(
            normalized_session(
                [
                    [feed_start()],
                    [start],
                    [reversal],
                    [objective("dragon", "dragon")],
                    [objective("tower", "tower")],
                    [game_end()],
                    [feed_end()],
                ]
            )
        )

        self.assertEqual(result.tower_relationships, ())
        self.assertTrue(all(item.game_id is None for item in result.events))
        self.assertIn("objective_game_boundary_reversal", {item.code for item in result.quality})

    def test_contradictory_supported_label_is_not_counted(self):
        malformed = objective("dragon", "malformed")
        malformed["actor"]["type"] = "team"
        result = analyze_objectives(
            normalized_session(complete_game([malformed, objective("tower", "tower")]))
        )

        self.assertEqual([item.source.event_id for item in result.events], ["tower"])
        self.assertEqual(result.tower_relationships, ())
        self.assertIn("objective_event_identity_invalid", {item.code for item in result.quality})

    def test_non_lol_sessions_are_rejected(self):
        session = replace(normalized_session([[feed_start()], [feed_end()]]), game="val")

        with self.assertRaises(ValueError):
            analyze_objectives(session)


if __name__ == "__main__":
    unittest.main()