import csv
import json
import tempfile
import unittest
from pathlib import Path

from app.ingestion.contract import validate_envelope
from app.ingestion.models import ResultStatus, SessionStatus, TransitionKind
from app.ingestion.normalize import normalize_feed
from app.ingestion.reader import FeedSource, GridFeedReader, IngestedEnvelope, ScanStatus
from app.ingestion import reader as reader_module


SERIES_ID = "synthetic-series"
DATA_ROOT = Path("/synthetic/grid-data")


def make_event(
    *,
    event_id="synthetic-event",
    actor_type="player",
    actor_id="synthetic-player",
    action="acted",
    target_type="item",
    target_id="synthetic-item",
    **fields,
):
    event = {
        "id": event_id,
        "type": f"{actor_type}-{action}-{target_type}",
        "actor": {"type": actor_type, "id": actor_id},
        "action": action,
        "target": {"type": target_type, "id": target_id},
        "includesFullState": False,
    }
    event.update(fields)
    return event


def start_event(event_id="start"):
    return make_event(
        event_id=event_id,
        actor_type="grid",
        actor_id="grid",
        action="started",
        target_type="feed",
        target_id="feed",
    )


def end_event(event_id="end"):
    return make_event(
        event_id=event_id,
        actor_type="grid",
        actor_id="grid",
        action="ended",
        target_type="feed",
        target_id="feed",
    )


def state_event(state, *, full=False, event_id="state", **fields):
    return make_event(
        event_id=event_id,
        actor_type="grid",
        actor_id="grid",
        action="updated",
        target_type="state",
        target_id="series",
        includesFullState=full,
        seriesState=state,
        **fields,
    )


def make_record(
    events,
    *,
    line=1,
    sequence=1,
    game="lol",
    series_id=SERIES_ID,
    feed_path=None,
    index_path=None,
    envelope_overrides=None,
):
    feed_path = feed_path or DATA_ROOT / game / "events.jsonl.zst"
    index_path = index_path or DATA_ROOT / game / "series.csv"
    source = FeedSource(
        game=game,
        series_id=series_id,
        index_path=index_path,
        index_line_number=2,
        feed_path=feed_path,
        feed_line_number=line,
    )
    envelope = {
        "id": f"envelope-{line}",
        "correlationId": f"correlation-{line}",
        "occurredAt": f"2025-01-01T00:00:{line:02d}.000Z",
        "seriesId": series_id,
        "sequenceNumber": sequence,
        "events": events,
    }
    if envelope_overrides:
        envelope.update(envelope_overrides)
    diagnostics = tuple(
        item
        for item in validate_envelope(
            envelope,
            source=str(feed_path),
            line_number=line,
            expected_series_id=series_id,
        )
        if item.severity == "warning"
    )
    return IngestedEnvelope(
        source=source,
        index_metadata={"event": "Synthetic event", "stage": None},
        envelope=envelope,
        diagnostics=diagnostics,
    )


class NormalizeFeedTests(unittest.TestCase):
    def test_normalizes_explicit_session_and_source_event_references(self):
        records = [
            make_record([start_event()], line=1, sequence=1),
            make_record(
                [
                    make_event(
                        event_id="player-action",
                        actor_id="player-1",
                        target_type="player",
                        target_id="player-2",
                    ),
                    make_event(
                        event_id="team-action",
                        actor_type="team",
                        actor_id="team-1",
                        target_type="objective",
                        target_id="dragon-1",
                    ),
                ],
                line=2,
                sequence=2,
            ),
            make_record([end_event()], line=3, sequence=3),
        ]

        match = normalize_feed(records)

        self.assertEqual("lol:synthetic-series", match.match_id)
        self.assertEqual("Synthetic event", match.index_metadata["event"])
        self.assertEqual(1, len(match.sessions))
        session = match.sessions[0]
        self.assertEqual(SessionStatus.CLOSED, session.status)
        self.assertEqual(4, len(session.events))
        reference = session.events[1].reference
        self.assertEqual(2, reference.source.feed_line_number)
        self.assertEqual(1, reference.event_position)
        self.assertEqual("player-action", reference.event_id)
        self.assertIn(":2:1", reference.stable_id)
        self.assertEqual(1, len(match.teams))
        self.assertEqual(2, len(match.players))

    def test_unknown_types_and_missing_identifiers_are_preserved_with_quality(self):
        event = make_event(
            event_id=None,
            action="future-action",
            target_type="unknown-target",
            target_id=None,
            future_payload={"preserve": [1, "two"]},
        )
        record = make_record(
            [event],
            envelope_overrides={"id": None, "occurredAt": None},
        )

        match = normalize_feed([record])
        normalized = match.sessions[0].events[0]
        codes = {item.code for item in match.quality}

        self.assertEqual("player-future-action-unknown-target", normalized.event_type)
        self.assertIsNone(normalized.reference.event_id)
        self.assertEqual({"preserve": [1, "two"]}, normalized.raw["future_payload"])
        self.assertTrue(any(code.startswith("missing_envelope_") for code in codes))

    def test_contradictory_event_type_is_retained_and_reported(self):
        event = make_event(event_id="contradictory-type")
        event["type"] = "unexpected-type"

        match = normalize_feed([make_record([event])])

        self.assertEqual("unexpected-type", match.sessions[0].events[0].event_type)
        self.assertIn("event_type_mismatch", {item.code for item in match.quality})

    def test_non_object_event_is_reported_at_its_source_position(self):
        record = make_record(["malformed-event"])

        match = normalize_feed([record])

        finding = next(item for item in match.quality if item.code == "event_not_object")
        self.assertEqual(1, finding.source.event_position)
        self.assertEqual(1, finding.source.source.feed_line_number)
        self.assertEqual(SessionStatus.INCOMPLETE, match.sessions[0].status)

    def test_sequence_reset_is_reported_without_creating_a_session(self):
        records = [
            make_record([make_event(event_id="first")], line=1, sequence=5),
            make_record([make_event(event_id="second")], line=2, sequence=1),
        ]

        match = normalize_feed(records)

        self.assertEqual(1, len(match.sessions))
        self.assertIn(
            "sequence_reset_without_session_marker",
            {item.code for item in match.quality},
        )

    def test_duplicate_event_ids_and_duplicate_sequences_are_visible(self):
        records = [
            make_record(
                [make_event(event_id="duplicate")],
                line=1,
                sequence=2,
                envelope_overrides={"id": "duplicate-envelope"},
            ),
            make_record(
                [make_event(event_id="duplicate")],
                line=2,
                sequence=2,
                envelope_overrides={"id": "duplicate-envelope"},
            ),
        ]

        match = normalize_feed(records)
        codes = {item.code for item in match.quality}

        self.assertIn("duplicate_event_id", codes)
        self.assertIn("duplicate_envelope_id", codes)
        self.assertIn("duplicate_sequence_number", codes)

    def test_explicit_session_markers_allow_sequence_restart(self):
        records = [
            make_record([start_event("start-1")], line=1, sequence=1),
            make_record([end_event("end-1")], line=2, sequence=2),
            make_record([start_event("start-2")], line=3, sequence=1),
            make_record([end_event("end-2")], line=4, sequence=2),
        ]

        match = normalize_feed(records)

        self.assertEqual(2, len(match.sessions))
        self.assertTrue(
            all(session.status is SessionStatus.CLOSED for session in match.sessions)
        )
        self.assertNotIn(
            "sequence_reset_without_session_marker",
            {item.code for item in match.quality},
        )

    def test_full_snapshot_and_id_keyed_partial_updates_merge_safely(self):
        records = [
            make_record([start_event()], line=1, sequence=1),
            make_record(
                [
                    state_event(
                        {
                            "session_valid": True,
                            "result": "blue",
                            "score": 0,
                            "players": [
                                {"id": "player-1", "gold": 100, "items": ["sword"]}
                            ],
                        },
                        full=True,
                    )
                ],
                line=2,
                sequence=2,
            ),
            make_record(
                [
                    state_event(
                        {
                            "score": 1,
                            "players": [
                                {"id": "player-1", "gold": 200},
                                {"id": "player-2", "gold": 50},
                            ],
                        },
                        event_id="partial",
                    )
                ],
                line=3,
                sequence=3,
            ),
            make_record([end_event()], line=4, sequence=4),
        ]

        session = normalize_feed(records).sessions[0]

        self.assertEqual(1, session.final_state["score"])
        self.assertEqual(
            ["sword"], session.final_state["players"][0]["items"]
        )
        self.assertEqual(200, session.final_state["players"][0]["gold"])
        self.assertEqual("player-2", session.final_state["players"][1]["id"])
        self.assertFalse(session.final_state_is_full)
        self.assertEqual(ResultStatus.UNKNOWN, session.result_status)
        self.assertEqual(TransitionKind.PARTIAL_STATE, session.events[2].transition.kind)

    def test_unsafe_partial_list_is_not_applied_and_qualifies_result(self):
        records = [
            make_record([start_event()], line=1, sequence=1),
            make_record(
                [state_event({"players": [{"id": "p1", "gold": 100}]}, full=True)],
                line=2,
                sequence=2,
            ),
            make_record(
                [state_event({"players": ["unknown-list-shape"]}, event_id="bad-partial")],
                line=3,
                sequence=3,
            ),
            make_record([end_event()], line=4, sequence=4),
        ]

        session = normalize_feed(records).sessions[0]

        self.assertEqual([{"id": "p1", "gold": 100}], session.final_state["players"])
        self.assertFalse(session.final_state_is_full)
        self.assertFalse(session.events[2].transition.applied)
        self.assertEqual(TransitionKind.UNRESOLVED, session.events[2].transition.kind)
        self.assertIn(
            "partial_state_merge_ambiguous",
            {item.code for item in session.quality},
        )

    def test_unreplayed_delta_invalidates_full_state_result_eligibility(self):
        records = [
            make_record([start_event()], line=1, sequence=1),
            make_record(
                [
                    state_event(
                        {"session_valid": True, "result": "blue"}, full=True
                    )
                ],
                line=2,
                sequence=2,
            ),
            make_record(
                [
                    make_event(
                        event_id="delta",
                        seriesStateDelta={"operation": "synthetic-only"},
                    )
                ],
                line=3,
                sequence=3,
            ),
            make_record([end_event()], line=4, sequence=4),
        ]

        session = normalize_feed(records).sessions[0]

        self.assertEqual(TransitionKind.DELTA, session.events[2].transition.kind)
        self.assertFalse(session.events[2].transition.applied)
        self.assertFalse(session.final_state_is_full)
        self.assertEqual(ResultStatus.UNKNOWN, session.result_status)
        self.assertIn("state_delta_not_replayed", {item.code for item in session.quality})

    def test_reversal_links_only_a_unique_prior_candidate(self):
        positive = make_event(
            event_id="purchase",
            action="purchased",
            target_type="item",
            actor_id="player-1",
            target_id="item-1",
        )
        reversal = make_event(
            event_id="undo-purchase",
            action="!purchased",
            target_type="item",
            actor_id="player-1",
            target_id="item-1",
        )
        records = [make_record([positive, reversal])]
        session = normalize_feed(records).sessions[0]

        self.assertEqual(
            (session.events[0].reference.stable_id,), session.events[1].reverses
        )
        self.assertEqual(
            (session.events[1].reference.stable_id,), session.events[0].reversed_by
        )
        self.assertEqual(TransitionKind.REVERSAL, session.events[1].transition.kind)

    def test_ambiguous_reversal_is_retained_without_a_speculative_link(self):
        records = [
            make_record(
                [
                    make_event(event_id="purchase-1", action="purchased"),
                    make_event(event_id="purchase-2", action="purchased"),
                    make_event(event_id="reversal", action="!purchased"),
                ]
            )
        ]

        session = normalize_feed(records).sessions[0]

        self.assertEqual((), session.events[2].reverses)
        self.assertIn("reversal_ambiguous", {item.code for item in session.quality})

    def test_result_requires_closed_session_full_state_validity_and_result(self):
        valid_records = [
            make_record([start_event()], line=1, sequence=1),
            make_record(
                [
                    state_event(
                        {"session_valid": True, "result": "blue"}, full=True
                    )
                ],
                line=2,
                sequence=2,
            ),
            make_record([end_event()], line=3, sequence=3),
        ]
        invalid_records = [
            make_record([start_event()], line=1, sequence=1),
            make_record(
                [
                    state_event(
                        {"session_valid": False, "result": "blue"}, full=True
                    )
                ],
                line=2,
                sequence=2,
            ),
            make_record([end_event()], line=3, sequence=3),
        ]

        valid = normalize_feed(valid_records).sessions[0]
        invalid = normalize_feed(invalid_records).sessions[0]

        self.assertEqual(ResultStatus.CONFIRMED, valid.result_status)
        self.assertEqual("blue", valid.result)
        self.assertEqual(ResultStatus.INVALID, invalid.result_status)

    def test_reversal_prevents_a_prior_snapshot_from_confirming_result(self):
        records = [
            make_record([start_event()], line=1, sequence=1),
            make_record(
                [
                    state_event(
                        {"session_valid": True, "result": "blue"}, full=True
                    )
                ],
                line=2,
                sequence=2,
            ),
            make_record(
                [make_event(event_id="purchase", action="purchased")],
                line=3,
                sequence=3,
            ),
            make_record(
                [make_event(event_id="reversal", action="!purchased")],
                line=4,
                sequence=4,
            ),
            make_record([end_event()], line=5, sequence=5),
        ]

        session = normalize_feed(records).sessions[0]

        self.assertEqual("purchase", session.events[2].reference.event_id)
        self.assertEqual(
            (session.events[2].reference.stable_id,), session.events[3].reverses
        )
        self.assertEqual(ResultStatus.UNKNOWN, session.result_status)

    def test_unmatched_end_and_unmarked_session_remain_distinct(self):
        unmatched_end = normalize_feed([make_record([end_event()])]).sessions[0]
        unmarked = normalize_feed([make_record([make_event()])]).sessions[0]

        self.assertEqual(SessionStatus.CONTRADICTORY, unmatched_end.status)
        self.assertEqual(ResultStatus.CONTRADICTORY, unmatched_end.result_status)
        self.assertEqual(SessionStatus.INCOMPLETE, unmarked.status)
        self.assertEqual(ResultStatus.UNFINISHED, unmarked.result_status)

    def test_explicit_start_does_not_erase_prior_contradictory_session(self):
        sessions = normalize_feed(
            [
                make_record([end_event()], line=1, sequence=1),
                make_record([start_event()], line=2, sequence=1),
                make_record([end_event()], line=3, sequence=2),
            ]
        ).sessions

        self.assertEqual(SessionStatus.CONTRADICTORY, sessions[0].status)
        self.assertEqual(SessionStatus.CLOSED, sessions[1].status)

    def test_normalizer_rejects_mixed_feed_input_and_empty_input(self):
        first = make_record([make_event()])
        other_feed = make_record(
            [make_event()],
            feed_path=DATA_ROOT / "lol" / "other.jsonl.zst",
        )

        with self.assertRaisesRegex(ValueError, "at least one envelope"):
            normalize_feed([])
        with self.assertRaisesRegex(ValueError, "more than one indexed feed"):
            normalize_feed([first, other_feed])

    def test_normalizes_synthetic_compressed_indexed_feed(self):
        if reader_module.zstd is None:
            self.skipTest("Zstandard support is not installed")
        with tempfile.TemporaryDirectory() as temporary_directory:
            root = Path(temporary_directory)
            feed_path = root / "lol" / "events.jsonl.zst"
            feed_path.parent.mkdir(parents=True)
            envelopes = [
                {
                    "id": f"envelope-{sequence}",
                    "correlationId": f"correlation-{sequence}",
                    "occurredAt": f"2025-01-01T00:00:0{sequence}.000Z",
                    "seriesId": SERIES_ID,
                    "sequenceNumber": sequence,
                    "events": [event],
                }
                for sequence, event in enumerate(
                    [
                        start_event(),
                        state_event(
                            {"session_valid": True, "result": "blue"}, full=True
                        ),
                        end_event(),
                    ],
                    start=1,
                )
            ]
            with reader_module.zstd.open(feed_path, "wt", encoding="utf-8") as feed:
                for envelope in envelopes:
                    feed.write(json.dumps(envelope) + "\n")
            index_path = root / "lol" / "series.csv"
            with index_path.open("w", newline="", encoding="utf-8") as index_file:
                writer = csv.DictWriter(
                    index_file, fieldnames=("series_id", "file", "event")
                )
                writer.writeheader()
                writer.writerow(
                    {
                        "series_id": SERIES_ID,
                        "file": "lol/events.jsonl.zst",
                        "event": "Synthetic",
                    }
                )

            reader = GridFeedReader(root, games=("lol",))
            normalized = normalize_feed(reader)

            self.assertEqual(ScanStatus.COMPLETE, reader.status)
            self.assertEqual(ResultStatus.CONFIRMED, normalized.sessions[0].result_status)
            self.assertEqual(feed_path, normalized.sessions[0].events[0].reference.source.feed_path)


if __name__ == "__main__":
    unittest.main()