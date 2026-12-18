import unittest
from dataclasses import replace
from pathlib import Path

from app.analysis.combat import analyze_combat
from app.ingestion.contract import validate_envelope
from app.ingestion.models import ResultStatus, SessionStatus
from app.ingestion.normalize import normalize_feed
from app.ingestion.reader import FeedSource, IngestedEnvelope


SERIES_ID = "synthetic-combat-series"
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


def feed_end(event_id="feed-end"):
    return event(
        event_id,
        "grid",
        "grid",
        "ended",
        "feed",
        "feed",
        includesFullState=True,
        seriesState=VALID_STATE,
    )


def kill(event_id="kill", killer="player-1", victim="player-2", action="killed"):
    return event(event_id, "player", killer, action, "player", victim)


def confirmed_session(groups, sequences=None):
    records = []
    sequences = sequences or list(range(1, len(groups) + 1))
    for line, (events, sequence) in enumerate(zip(groups, sequences), start=1):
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
            "occurredAt": f"2025-01-01T00:00:{line:02d}.000Z",
            "seriesId": SERIES_ID,
            "sequenceNumber": sequence,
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
    assert match.sessions[0].result_status is ResultStatus.CONFIRMED
    return match


class CombatAnalysisTests(unittest.TestCase):
    def test_counts_supported_events_once_and_preserves_player_and_ability_evidence(self):
        match = confirmed_session(
            [[
                feed_start(),
                kill(),
                event(
                    "multi",
                    "player",
                    "player-1",
                    "multikilled",
                    "player",
                    "player-2",
                ),
                event("cast", "player", "player-1", "used", "ability", "ability-q"),
                feed_end(),
            ]]
        )

        analysis = analyze_combat(match.sessions[0])

        self.assertEqual((1, 1, 1, 1), (
            analysis.totals.kills,
            analysis.totals.deaths,
            analysis.totals.multikills,
            analysis.totals.ability_uses,
        ))
        killer = next(player for player in analysis.players if player.player_id.endswith("player:player-1"))
        victim = next(player for player in analysis.players if player.player_id.endswith("player:player-2"))
        self.assertEqual((1, 0, 1, 1), (killer.kills, killer.deaths, killer.multikills, killer.ability_uses))
        self.assertEqual((0, 1), (victim.kills, victim.deaths))
        self.assertTrue(analysis.abilities[0].ability_id.endswith(":ability:ability-q"))
        self.assertEqual(4, analysis.abilities[0].events[0].event_position)
        self.assertEqual(1, analysis.kill_events[0].source.feed_line_number)
        self.assertEqual(2, analysis.kill_events[0].event_position)

    def test_multikill_announcement_is_not_an_additional_kill(self):
        match = confirmed_session(
            [[feed_start(), kill(), event("multi", "player", "player-1", "multikilled", "player", "player-2"), feed_end()]]
        )

        analysis = analyze_combat(match.sessions[0])

        self.assertEqual(1, len(analysis.kill_events))
        self.assertEqual(1, len(analysis.death_events))
        self.assertEqual(1, len(analysis.multikill_events))
        self.assertEqual(1, analysis.totals.kills)

    def test_each_ability_cast_is_counted_and_grouped_by_player_and_ability(self):
        match = confirmed_session(
            [[
                feed_start(),
                event("cast-1", "player", "player-1", "used", "ability", "ability-q"),
                event("cast-2", "player", "player-1", "used", "ability", "ability-q"),
                feed_end(),
            ]]
        )

        analysis = analyze_combat(match.sessions[0])

        self.assertEqual(2, analysis.totals.ability_uses)
        self.assertEqual(2, analysis.abilities[0].casts)
        self.assertEqual((2, 3), tuple(item.event_position for item in analysis.abilities[0].events))

    def test_confirmed_session_without_combat_events_has_zero_totals(self):
        match = confirmed_session([[feed_start(), feed_end()]])

        analysis = analyze_combat(match.sessions[0])

        self.assertEqual((0, 0, 0, 0), (
            analysis.totals.kills,
            analysis.totals.deaths,
            analysis.totals.multikills,
            analysis.totals.ability_uses,
        ))
        self.assertEqual((), analysis.players)

    def test_same_normalized_session_produces_deterministic_analysis(self):
        match = confirmed_session([[feed_start(), kill(), feed_end()]])

        first = analyze_combat(match.sessions[0])
        second = analyze_combat(match.sessions[0])

        self.assertEqual(first, second)

    def test_matched_reversal_excludes_original_and_reversal_from_observed_counts(self):
        match = confirmed_session([[feed_start(), kill(), kill("undo-kill", action="killed!"), feed_end()]])

        analysis = analyze_combat(match.sessions[0])

        self.assertEqual((), analysis.kill_events)
        self.assertEqual((), analysis.death_events)
        self.assertIsNone(analysis.totals.kills)
        self.assertEqual(2, len(analysis.excluded_reversal_events))
        self.assertIn("combat_reversed_event_excluded", {item.code for item in analysis.quality})

    def test_ambiguous_reversal_preserves_observations_but_withholds_totals(self):
        match = confirmed_session(
            [[feed_start(), kill("first-kill"), kill("second-kill"), kill("undo-kill", action="killed!"), feed_end()]]
        )

        analysis = analyze_combat(match.sessions[0])

        self.assertEqual(2, len(analysis.kill_events))
        self.assertIsNone(analysis.totals.kills)
        self.assertIn("reversal_ambiguous", {item.code for item in analysis.quality})

    def test_unmatched_reversal_is_not_counted_and_withholds_totals(self):
        match = confirmed_session([[feed_start(), kill("undo-kill", action="killed!"), feed_end()]])

        analysis = analyze_combat(match.sessions[0])

        self.assertEqual((), analysis.kill_events)
        self.assertIsNone(analysis.totals.kills)
        self.assertIn("reversal_unmatched", {item.code for item in analysis.quality})

    def test_duplicate_event_ids_are_not_counted(self):
        match = confirmed_session([[feed_start(), kill("same-id"), kill("same-id"), feed_end()]])

        analysis = analyze_combat(match.sessions[0])

        self.assertEqual((), analysis.kill_events)
        self.assertIsNone(analysis.totals.kills)
        self.assertGreaterEqual(
            sum(item.code == "combat_duplicate_event_id" for item in analysis.quality),
            2,
        )

    def test_misidentified_combat_event_is_reported_without_counting(self):
        malformed = kill("missing-actor-id", killer=None)
        match = confirmed_session([[feed_start(), malformed, feed_end()]])

        analysis = analyze_combat(match.sessions[0])

        self.assertEqual((), analysis.kill_events)
        self.assertIsNone(analysis.totals.kills)
        finding = next(item for item in analysis.quality if item.code == "combat_event_identity_missing")
        self.assertEqual(2, finding.source.event_position)

    def test_contradictory_event_type_is_not_counted(self):
        malformed = kill("contradictory-type")
        malformed["type"] = "player-used-ability"
        match = confirmed_session([[feed_start(), malformed, feed_end()]])

        analysis = analyze_combat(match.sessions[0])

        self.assertEqual((), analysis.kill_events)
        self.assertIsNone(analysis.totals.kills)
        self.assertIn("event_type_mismatch", {item.code for item in analysis.quality})

    def test_incomplete_session_retains_observed_events_but_withholds_totals(self):
        match = confirmed_session([[feed_start(), kill(), feed_end()]])
        session = replace(
            match.sessions[0],
            status=SessionStatus.INCOMPLETE,
            result_status=ResultStatus.UNFINISHED,
        )

        analysis = analyze_combat(session)

        self.assertEqual(1, len(analysis.kill_events))
        self.assertIsNone(analysis.totals.kills)
        self.assertIn("combat_session_not_closed", {item.code for item in analysis.quality})

    def test_unknown_event_type_is_preserved_as_a_caveat_not_a_combat_metric(self):
        match = confirmed_session(
            [[feed_start(), kill(), event("future", "player", "player-1", "future-action", "map", "map-1"), feed_end()]]
        )

        analysis = analyze_combat(match.sessions[0])

        self.assertEqual(1, len(analysis.kill_events))
        self.assertIsNone(analysis.totals.kills)
        finding = next(item for item in analysis.quality if item.code == "combat_event_type_unsupported")
        self.assertEqual(3, finding.source.event_position)

    def test_out_of_order_sequence_preserves_events_but_withholds_totals(self):
        match = confirmed_session(
            [[feed_start()], [kill()], [event("multi", "player", "player-1", "multikilled", "player", "player-2")], [feed_end()]],
            sequences=[1, 3, 2, 4],
        )

        analysis = analyze_combat(match.sessions[0])

        self.assertEqual(1, len(analysis.kill_events))
        self.assertEqual(1, len(analysis.multikill_events))
        self.assertIsNone(analysis.totals.kills)
        self.assertIn("sequence_reset_without_session_marker", {item.code for item in analysis.quality})

    def test_reversed_game_start_blocks_session_totals(self):
        game_start = event("game-start", "grid", "grid", "started", "game", "game-1")
        game_start_reversal = event("game-start-undo", "grid", "grid", "started!", "game", "game-1")
        match = confirmed_session([[feed_start(), game_start, game_start_reversal, kill(), feed_end()]])

        analysis = analyze_combat(match.sessions[0])

        self.assertEqual(1, len(analysis.kill_events))
        self.assertIsNone(analysis.totals.kills)
        self.assertIn("combat_game_start_rollback", {item.code for item in analysis.quality})

    def test_sessions_are_analyzed_separately_and_invalid_sessions_have_no_totals(self):
        events = [
            feed_start("start-1"),
            kill("kill-1"),
            feed_end("end-1"),
            feed_start("start-2"),
            kill("kill-2"),
            event(
                "end-2",
                "grid",
                "grid",
                "ended",
                "feed",
                "feed",
                includesFullState=True,
                seriesState={"session_valid": False, "result": {"winner": "team-1"}},
            ),
        ]
        match = confirmed_session([events])

        analyses = tuple(analyze_combat(session) for session in match.sessions)

        self.assertEqual(2, len(analyses))
        self.assertEqual((1, 1), tuple(len(item.kill_events) for item in analyses))
        self.assertEqual(1, analyses[0].totals.kills)
        self.assertIsNone(analyses[1].totals.kills)

    def test_non_lol_session_is_rejected(self):
        match = confirmed_session([[feed_start(), feed_end()]])
        session = match.sessions[0]
        session = replace(session, game="val")

        with self.assertRaisesRegex(ValueError, "League of Legends"):
            analyze_combat(session)


if __name__ == "__main__":
    unittest.main()