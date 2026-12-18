import unittest

from app.ingestion.contract import validate_envelope, validate_index_header, validate_series_row


def make_event(event_type="player-killed-player", **overrides):
    event = {
        "id": "synthetic-event-id",
        "type": event_type,
        "actor": {"type": "player", "id": "synthetic-actor-id"},
        "action": "killed",
        "target": {"type": "player", "id": "synthetic-target-id"},
        "includesFullState": False,
    }
    event.update(overrides)
    return event


def make_envelope(events=None, **overrides):
    envelope = {
        "id": "synthetic-envelope-id",
        "correlationId": "synthetic-correlation-id",
        "occurredAt": "2025-01-01T00:00:00.000Z",
        "seriesId": "synthetic-series-id",
        "sequenceNumber": 1,
        "events": [make_event()] if events is None else events,
    }
    envelope.update(overrides)
    return envelope


class FeedContractTests(unittest.TestCase):
    def test_index_header_requires_series_id_and_file(self):
        diagnostics = validate_index_header(
            ["series_id", "event"], source="lol/series.csv"
        )

        self.assertEqual(1, len(diagnostics))
        self.assertEqual("missing_index_columns", diagnostics[0].code)
        self.assertIn("lol/series.csv:1", str(diagnostics[0]))
        self.assertIn("file", diagnostics[0].message)

    def test_series_row_accepts_relative_feed_and_unknown_metadata(self):
        diagnostics = validate_series_row(
            {
                "series_id": "synthetic-series-id",
                "file": "lol/events_synthetic_grid.jsonl.zst",
                "future_column": "retained by caller",
            },
            source="lol/series.csv",
            line_number=2,
        )

        self.assertEqual((), diagnostics)

    def test_series_row_reports_missing_identifier_and_unsafe_feed_path(self):
        diagnostics = validate_series_row(
            {"series_id": "", "file": "../outside/events.jsonl.zst"},
            source="lol/series.csv",
            line_number=7,
        )

        self.assertEqual(
            {"missing_series_id", "unsafe_feed_path"},
            {diagnostic.code for diagnostic in diagnostics},
        )
        self.assertTrue(all("lol/series.csv:7" in str(item) for item in diagnostics))

    def test_valid_multi_event_envelope_accepts_unknown_types_without_mutation(self):
        envelope = make_envelope(
            [
                make_event(),
                make_event(
                    "player-teleported-player",
                    action="teleported",
                    future_payload={"preserve": True},
                ),
            ],
            future_envelope_field={"preserve": True},
        )
        original = {
            **envelope,
            "events": [dict(event) for event in envelope["events"]],
        }

        diagnostics = validate_envelope(
            envelope,
            source="lol/events_synthetic_grid.jsonl.zst",
            line_number=12,
            expected_series_id="synthetic-series-id",
        )

        self.assertEqual((), diagnostics)
        self.assertEqual(original, envelope)

    def test_envelope_must_be_an_object_with_an_events_list(self):
        not_object = validate_envelope(
            [], source="feed.jsonl.zst", line_number=3
        )
        missing_events = validate_envelope(
            {"seriesId": "synthetic-series-id"},
            source="feed.jsonl.zst",
            line_number=4,
        )
        malformed_events = validate_envelope(
            make_envelope(events="not-a-list"),
            source="feed.jsonl.zst",
            line_number=5,
        )

        self.assertEqual("envelope_not_object", not_object[0].code)
        missing_events_issue = next(
            item for item in missing_events if item.code == "missing_events"
        )
        self.assertEqual("error", missing_events_issue.severity)
        self.assertEqual("events_not_list", malformed_events[0].code)
        self.assertIn("feed.jsonl.zst:5", str(malformed_events[0]))

    def test_malformed_event_reports_one_based_event_location(self):
        diagnostics = validate_envelope(
            make_envelope([make_event(), {"action": "unknown"}]),
            source="feed.jsonl.zst",
            line_number=19,
        )

        event_type_error = next(
            item for item in diagnostics if item.code == "invalid_event_type"
        )
        self.assertEqual(2, event_type_error.event_index)
        self.assertIn("feed.jsonl.zst:19:event[2]", str(event_type_error))

    def test_missing_state_on_partial_event_is_not_a_contract_error(self):
        diagnostics = validate_envelope(
            make_envelope([make_event(includesFullState=False)]),
            source="feed.jsonl.zst",
            line_number=1,
        )

        self.assertNotIn("missing_full_state", {item.code for item in diagnostics})

    def test_full_state_flag_without_snapshot_is_reported_at_event(self):
        diagnostics = validate_envelope(
            make_envelope([make_event(includesFullState=True)]),
            source="feed.jsonl.zst",
            line_number=21,
        )

        full_state_issue = next(
            item for item in diagnostics if item.code == "missing_full_state"
        )
        self.assertEqual("warning", full_state_issue.severity)
        self.assertEqual(1, full_state_issue.event_index)
        self.assertIn("feed.jsonl.zst:21:event[1]", str(full_state_issue))

    def test_series_and_event_type_contradictions_are_reported(self):
        envelope = make_envelope(
            [make_event("player-killed-team")],
            seriesId="different-series-id",
        )

        diagnostics = validate_envelope(
            envelope,
            source="feed.jsonl.zst",
            line_number=22,
            expected_series_id="synthetic-series-id",
        )

        by_code = {item.code: item for item in diagnostics}
        self.assertEqual("warning", by_code["series_id_mismatch"].severity)
        self.assertEqual("warning", by_code["event_type_mismatch"].severity)
        self.assertIsNone(by_code["series_id_mismatch"].event_index)
        self.assertEqual(1, by_code["event_type_mismatch"].event_index)

    def test_missing_actor_identifier_is_reported_without_discarding_event(self):
        diagnostics = validate_envelope(
            make_envelope([make_event(actor={"type": "player"})]),
            source="feed.jsonl.zst",
            line_number=23,
        )

        self.assertIn("missing_actor_id", {item.code for item in diagnostics})
        self.assertNotIn("invalid_event_type", {item.code for item in diagnostics})

    def test_sequence_number_can_restart_between_feed_sessions(self):
        first_session = make_envelope(sequenceNumber=1)
        next_session = make_envelope(sequenceNumber=1)

        self.assertEqual(
            (),
            validate_envelope(first_session, source="feed.jsonl.zst", line_number=1),
        )
        self.assertEqual(
            (),
            validate_envelope(next_session, source="feed.jsonl.zst", line_number=2),
        )


if __name__ == "__main__":
    unittest.main()