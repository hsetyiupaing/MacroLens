import csv
import json
import tempfile
import tracemalloc
import unittest
from pathlib import Path

from app.ingestion import reader as reader_module
from app.ingestion.reader import FeedReadError, GridFeedReader, ScanStatus


def make_event(**overrides):
    event = {
        "id": "synthetic-event-id",
        "type": "player-killed-player",
        "actor": {"type": "player", "id": "synthetic-actor-id"},
        "action": "killed",
        "target": {"type": "player", "id": "synthetic-target-id"},
        "includesFullState": False,
    }
    event.update(overrides)
    return event


def make_envelope(series_id="synthetic-series-id", **overrides):
    envelope = {
        "id": "synthetic-envelope-id",
        "correlationId": "synthetic-correlation-id",
        "occurredAt": "2025-01-01T00:00:00.000Z",
        "seriesId": series_id,
        "sequenceNumber": 1,
        "events": [make_event()],
    }
    envelope.update(overrides)
    return envelope


class FeedReaderTests(unittest.TestCase):
    def setUp(self):
        if reader_module.zstd is None:
            self.skipTest("Zstandard support is not installed")
        self.temporary_directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary_directory.cleanup)
        self.root = Path(self.temporary_directory.name) / "data"
        self.root.mkdir()

    def write_feed(self, relative_path, envelopes):
        path = self.root / relative_path
        path.parent.mkdir(parents=True, exist_ok=True)
        with reader_module.zstd.open(path, "wt", encoding="utf-8") as feed:
            for envelope in envelopes:
                feed.write(json.dumps(envelope) + "\n")
        return path

    def write_index(self, game, rows, columns=("series_id", "file", "event")):
        path = self.root / game / "series.csv"
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("w", newline="", encoding="utf-8") as index_file:
            writer = csv.DictWriter(index_file, fieldnames=columns)
            writer.writeheader()
            writer.writerows(rows)
        return path

    def test_reads_multiple_indexes_and_feeds_with_provenance(self):
        val_feed = self.write_feed(
            "val/events_1_grid.jsonl.zst",
            [make_envelope("val-series"), make_envelope("val-series")],
        )
        lol_feed = self.write_feed(
            "lol/events_2_grid.jsonl.zst", [make_envelope("lol-series")]
        )
        val_index = self.write_index(
            "val",
            [{"series_id": "val-series", "file": "val/events_1_grid.jsonl.zst", "event": "Synthetic VAL"}],
        )
        lol_index = self.write_index(
            "lol",
            [{"series_id": "lol-series", "file": "lol/events_2_grid.jsonl.zst", "event": "Synthetic LoL"}],
        )
        val_bytes = val_feed.read_bytes()
        lol_bytes = lol_feed.read_bytes()

        scan = GridFeedReader(self.root)
        records = list(scan)

        self.assertEqual(ScanStatus.COMPLETE, scan.status)
        self.assertEqual(3, scan.envelopes_yielded)
        self.assertEqual(
            [("val", 2, val_index), ("val", 2, val_index), ("lol", 2, lol_index)],
            [
                (record.source.game, record.source.index_line_number, record.source.index_path)
                for record in records
            ],
        )
        self.assertEqual(1, records[0].source.feed_line_number)
        self.assertEqual("Synthetic VAL", records[0].index_metadata["event"])
        self.assertEqual("val-series", records[0].envelope["seriesId"])
        self.assertEqual(val_bytes, val_feed.read_bytes())
        self.assertEqual(lol_bytes, lol_feed.read_bytes())
        self.assertFalse(list(self.root.rglob("*.jsonl")))

    def test_preserves_unknown_payload_and_attaches_contract_warnings(self):
        envelope = make_envelope(
            "indexed-series",
            correlationId="",
            future_field={"preserve": True},
            events=[make_event(future_payload={"preserve": True})],
        )
        self.write_feed("lol/events_1_grid.jsonl.zst", [envelope])
        self.write_index(
            "lol", [{"series_id": "indexed-series", "file": "lol/events_1_grid.jsonl.zst"}]
        )

        scan = GridFeedReader(self.root, games=("lol",))
        records = iter(scan)
        record = next(records)
        self.assertEqual(envelope, record.envelope)
        self.assertEqual({"preserve": True}, record.envelope["future_field"])
        self.assertIn("missing_envelope_correlationId", {d.code for d in record.diagnostics})
        self.assertEqual(record.diagnostics, tuple(scan.diagnostics))
        self.assertEqual(ScanStatus.SCANNING, scan.status)
        list(records)
        self.assertEqual(ScanStatus.COMPLETE, scan.status)

    def test_structural_contract_error_fails_scan_with_feed_location(self):
        feed_path = self.write_feed(
            "lol/events_1_grid.jsonl.zst", [make_envelope("indexed-series", events=[])]
        )
        self.write_index(
            "lol", [{"series_id": "indexed-series", "file": "lol/events_1_grid.jsonl.zst"}]
        )
        scan = GridFeedReader(self.root, games=("lol",))

        with self.assertRaisesRegex(FeedReadError, rf"{feed_path}:1:.*at least one event"):
            list(scan)

        self.assertEqual(ScanStatus.FAILED, scan.status)
        self.assertEqual("empty_events", scan.error.diagnostics[0].code)

    def test_yields_records_before_later_json_failure_and_marks_failed(self):
        feed_path = self.root / "lol/events_1_grid.jsonl.zst"
        feed_path.parent.mkdir(parents=True)
        with reader_module.zstd.open(feed_path, "wt", encoding="utf-8") as feed:
            feed.write(json.dumps(make_envelope("indexed-series")) + "\n")
            feed.write("not-json\n")
        self.write_index(
            "lol", [{"series_id": "indexed-series", "file": "lol/events_1_grid.jsonl.zst"}]
        )
        scan = GridFeedReader(self.root, games=("lol",))
        records = scan.iter_envelopes()

        self.assertEqual(1, next(records).source.feed_line_number)
        with self.assertRaisesRegex(FeedReadError, rf"{feed_path}:2: invalid JSON"):
            next(records)
        self.assertEqual(1, scan.envelopes_yielded)
        self.assertEqual(ScanStatus.FAILED, scan.status)

    def test_missing_index_fails_by_default_and_sparse_mode_is_partial(self):
        self.write_feed("lol/events_1_grid.jsonl.zst", [make_envelope("lol-series")])
        self.write_index(
            "lol", [{"series_id": "lol-series", "file": "lol/events_1_grid.jsonl.zst"}]
        )

        strict_scan = GridFeedReader(self.root)
        with self.assertRaisesRegex(FeedReadError, "val/series.csv.*missing"):
            list(strict_scan)
        self.assertEqual(ScanStatus.FAILED, strict_scan.status)

        sparse_scan = GridFeedReader(self.root, allow_sparse=True)
        records = list(sparse_scan)
        self.assertEqual(1, len(records))
        self.assertEqual(["val"], sparse_scan.missing_games)
        self.assertEqual(ScanStatus.PARTIAL, sparse_scan.status)

    def test_missing_referenced_feed_reports_index_row(self):
        index_path = self.write_index(
            "lol", [{"series_id": "missing-series", "file": "lol/missing.jsonl.zst"}]
        )
        scan = GridFeedReader(self.root, games=("lol",))

        with self.assertRaisesRegex(FeedReadError, rf"{index_path}:2:.*missing.jsonl.zst"):
            list(scan)
        self.assertEqual(ScanStatus.FAILED, scan.status)

    def test_malformed_csv_json_and_compression_fail_visibly(self):
        index_path = self.root / "lol/series.csv"
        index_path.parent.mkdir(parents=True)
        index_path.write_text('series_id,file\n"unterminated,path\n', encoding="utf-8")
        malformed_csv_scan = GridFeedReader(self.root, games=("lol",))
        with self.assertRaises(FeedReadError):
            list(malformed_csv_scan)
        self.assertEqual(ScanStatus.FAILED, malformed_csv_scan.status)

        index_path.write_text(
            "series_id,file\nsynthetic,lol/events.jsonl.zst\n", encoding="utf-8"
        )
        feed_path = self.root / "lol/events.jsonl.zst"
        feed_path.write_bytes(b"not a zstandard stream")
        malformed_zstd_scan = GridFeedReader(self.root, games=("lol",))
        with self.assertRaisesRegex(FeedReadError, rf"{feed_path}:1"):
            list(malformed_zstd_scan)
        self.assertEqual(ScanStatus.FAILED, malformed_zstd_scan.status)

    def test_unsafe_resolved_feed_symlink_is_rejected(self):
        outside = self.root.parent / "outside.jsonl.zst"
        outside.write_bytes(b"synthetic")
        feed_path = self.root / "lol/events.jsonl.zst"
        feed_path.parent.mkdir(parents=True)
        try:
            feed_path.symlink_to(outside)
        except (NotImplementedError, OSError) as error:
            self.skipTest(f"symlinks are unavailable: {error}")
        index_path = self.write_index(
            "lol", [{"series_id": "synthetic", "file": "lol/events.jsonl.zst"}]
        )
        scan = GridFeedReader(self.root, games=("lol",))

        with self.assertRaisesRegex(FeedReadError, rf"{index_path}:2:.*escapes"):
            list(scan)
        self.assertEqual(ScanStatus.FAILED, scan.status)

    def test_broken_index_symlink_is_not_treated_as_sparse(self):
        index_candidate = self.root / "val/series.csv"
        index_candidate.parent.mkdir(parents=True)
        try:
            index_candidate.symlink_to(self.root / "val/missing.csv")
        except (NotImplementedError, OSError) as error:
            self.skipTest(f"symlinks are unavailable: {error}")
        self.write_feed("lol/events.jsonl.zst", [make_envelope("lol-series")])
        self.write_index(
            "lol", [{"series_id": "lol-series", "file": "lol/events.jsonl.zst"}]
        )
        scan = GridFeedReader(self.root, allow_sparse=True)

        with self.assertRaisesRegex(FeedReadError, "val/missing.csv.*not a file"):
            list(scan)
        self.assertEqual(ScanStatus.FAILED, scan.status)
        self.assertEqual([], scan.missing_games)

    def test_close_marks_early_termination_cancelled_and_reader_is_one_shot(self):
        self.write_feed(
            "lol/events.jsonl.zst",
            [make_envelope("synthetic") for _ in range(2)],
        )
        self.write_index(
            "lol", [{"series_id": "synthetic", "file": "lol/events.jsonl.zst"}]
        )
        scan = GridFeedReader(self.root, games=("lol",))
        iterator = scan.iter_envelopes()
        next(iterator)
        scan.close()

        self.assertEqual(ScanStatus.CANCELLED, scan.status)
        with self.assertRaises(RuntimeError):
            scan.iter_envelopes()

    def test_large_compressed_feed_is_processed_incrementally(self):
        feed_path = self.root / "lol/events_large.jsonl.zst"
        feed_path.parent.mkdir(parents=True)
        record_count = 3_000
        payload = "x" * 4_096
        uncompressed_bytes = 0
        with reader_module.zstd.open(feed_path, "wt", encoding="utf-8") as feed:
            for number in range(record_count):
                envelope = make_envelope(
                    "large-series",
                    sequenceNumber=number + 1,
                    events=[make_event(future_payload=payload)],
                )
                line = json.dumps(envelope) + "\n"
                uncompressed_bytes += len(line.encode("utf-8"))
                feed.write(line)
        compressed_before = feed_path.read_bytes()
        self.write_index(
            "lol", [{"series_id": "large-series", "file": "lol/events_large.jsonl.zst"}]
        )
        scan = GridFeedReader(self.root, games=("lol",))

        tracemalloc.start()
        count = 0
        for record in scan:
            count += 1
            del record
        _, peak_bytes = tracemalloc.get_traced_memory()
        tracemalloc.stop()

        self.assertEqual(record_count, count)
        self.assertLess(peak_bytes, uncompressed_bytes // 3)
        self.assertEqual(ScanStatus.COMPLETE, scan.status)
        self.assertEqual(compressed_before, feed_path.read_bytes())
        self.assertFalse(list(self.root.rglob("*.jsonl")))

if __name__ == "__main__":
    unittest.main()