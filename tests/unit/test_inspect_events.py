import csv
import io
import json
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest.mock import patch

import inspect_events


class InspectEventsTests(unittest.TestCase):
    def setUp(self):
        if inspect_events.zstd is None:
            self.skipTest("Zstandard support is not installed")
        self.temporary_directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary_directory.cleanup)
        self.data_root = Path(self.temporary_directory.name)

    def write_feed(self, relative_path, envelopes):
        feed_path = self.data_root / relative_path
        feed_path.parent.mkdir(parents=True, exist_ok=True)
        with inspect_events.zstd.open(feed_path, "wt", encoding="utf-8") as feed:
            for envelope in envelopes:
                feed.write(json.dumps(envelope) + "\n")
        return feed_path

    def write_index(self, game, rows):
        game_dir = self.data_root / game
        game_dir.mkdir(parents=True, exist_ok=True)
        index_path = game_dir / "series.csv"
        with index_path.open("w", newline="", encoding="utf-8") as index_file:
            writer = csv.DictWriter(index_file, fieldnames=("series_id", "file"))
            writer.writeheader()
            writer.writerows(rows)
        return index_path

    def test_counts_event_types_across_games_and_preserves_feeds(self):
        val_path = self.write_feed(
            "val/events_1_grid.jsonl.zst",
            [
                {"events": [{"type": "player-killed-player"}, {"type": "team-won-round"}]},
                {"events": [{"type": "player-killed-player"}]},
            ],
        )
        lol_path = self.write_feed(
            "lol/events_2_grid.jsonl.zst",
            [{"events": [{"type": "player-killed-player"}, {"type": "team-won-game"}]}],
        )
        val_bytes = val_path.read_bytes()
        lol_bytes = lol_path.read_bytes()
        self.write_index("val", [{"series_id": "1", "file": "val/events_1_grid.jsonl.zst"}])
        self.write_index("lol", [{"series_id": "2", "file": "lol/events_2_grid.jsonl.zst"}])

        results, unavailable = inspect_events.analyze_data(self.data_root)

        self.assertEqual((), unavailable)
        self.assertEqual(1, results["val"].series_count)
        self.assertEqual(2, results["val"].envelope_count)
        self.assertEqual(
            {"player-killed-player": 2, "team-won-round": 1},
            dict(results["val"].event_types),
        )
        self.assertEqual(
            {"player-killed-player": 1, "team-won-game": 1},
            dict(results["lol"].event_types),
        )
        self.assertEqual(val_bytes, val_path.read_bytes())
        self.assertEqual(lol_bytes, lol_path.read_bytes())
        self.assertFalse(list(self.data_root.rglob("*.jsonl")))

    def test_game_filter_scans_only_requested_index(self):
        self.write_feed("lol/events_2_grid.jsonl.zst", [{"events": [{"type": "x-y-z"}]}])
        self.write_index("lol", [{"series_id": "2", "file": "lol/events_2_grid.jsonl.zst"}])

        results, unavailable = inspect_events.analyze_data(self.data_root, "lol")

        self.assertEqual(("lol",), tuple(results))
        self.assertEqual((), unavailable)

    def test_all_games_reports_missing_sparse_index(self):
        self.write_feed("lol/events_2_grid.jsonl.zst", [{"events": [{"type": "x-y-z"}]}])
        self.write_index("lol", [{"series_id": "2", "file": "lol/events_2_grid.jsonl.zst"}])

        results, unavailable = inspect_events.analyze_data(self.data_root)

        self.assertEqual(("val",), unavailable)
        self.assertIn("lol", results)

    def test_missing_referenced_feed_reports_index_row(self):
        index_path = self.write_index(
            "lol", [{"series_id": "99", "file": "lol/missing.jsonl.zst"}]
        )

        with self.assertRaisesRegex(
            inspect_events.ScanError, rf"{index_path}:2: missing GRID feed"
        ):
            inspect_events.analyze_data(self.data_root, "lol")

    def test_malformed_feed_reports_feed_line(self):
        feed_path = self.data_root / "lol/events_2_grid.jsonl.zst"
        feed_path.parent.mkdir(parents=True)
        with inspect_events.zstd.open(feed_path, "wt", encoding="utf-8") as feed:
            feed.write('{"events": []}\nnot-json\n')
        self.write_index("lol", [{"series_id": "2", "file": "lol/events_2_grid.jsonl.zst"}])

        with self.assertRaisesRegex(
            inspect_events.ScanError, rf"{feed_path}:2: invalid JSON"
        ):
            inspect_events.analyze_data(self.data_root, "lol")

    def test_bad_index_header_is_rejected(self):
        index_path = self.data_root / "lol/series.csv"
        index_path.parent.mkdir(parents=True)
        index_path.write_text("id,path\n1,feed.zst\n", encoding="utf-8")

        with self.assertRaisesRegex(
            inspect_events.ScanError, "'series_id' and 'file' columns"
        ):
            inspect_events.analyze_data(self.data_root, "lol")

    def test_resolve_data_dir_precedence_and_defaults(self):
        project_root = self.data_root / "project"
        local_clone = project_root / inspect_events.DATA_REPOSITORY
        sibling_clone = project_root.parent / inspect_events.DATA_REPOSITORY
        local_clone.mkdir(parents=True)
        sibling_clone.mkdir()
        explicit = self.data_root / "explicit"
        explicit.mkdir()

        self.assertEqual(
            explicit.resolve(),
            inspect_events.resolve_data_dir(
                explicit,
                project_root=project_root,
                environ={"STL_DATA_DIR": str(sibling_clone)},
            ),
        )
        self.assertEqual(
            sibling_clone.resolve(),
            inspect_events.resolve_data_dir(
                project_root=project_root, environ={"STL_DATA_DIR": str(sibling_clone)}
            ),
        )
        self.assertEqual(
            local_clone.resolve(),
            inspect_events.resolve_data_dir(project_root=project_root, environ={}),
        )

        fallback_sibling = self.data_root / "without-local" / inspect_events.DATA_REPOSITORY
        fallback_sibling.mkdir(parents=True)
        project_without_local = fallback_sibling.parent / "project"
        self.assertEqual(
            fallback_sibling.resolve(),
            inspect_events.resolve_data_dir(
                project_root=project_without_local, environ={}
            ),
        )

    def test_default_data_dir_falls_back_to_sibling_of_project_root(self):
        project_root = self.data_root / "project"
        scripts_dir = project_root / "scripts"
        scripts_dir.mkdir(parents=True)
        sibling_clone = project_root.parent / inspect_events.DATA_REPOSITORY
        sibling_clone.mkdir()

        with patch.object(
            inspect_events, "__file__", str(scripts_dir / "inspect_events.py")
        ):
            resolved = inspect_events.resolve_data_dir(environ={})

        self.assertEqual(sibling_clone.resolve(), resolved)

    def test_main_prints_counts_after_successful_scan(self):
        self.write_feed("lol/events_2_grid.jsonl.zst", [{"events": [{"type": "x-y-z"}]}])
        self.write_index("lol", [{"series_id": "2", "file": "lol/events_2_grid.jsonl.zst"}])
        output = io.StringIO()

        with patch.object(inspect_events, "resolve_data_dir", return_value=self.data_root):
            with redirect_stdout(output):
                status = inspect_events.main(["--game", "lol"])

        self.assertEqual(0, status)
        self.assertIn("1  x-y-z", output.getvalue())


if __name__ == "__main__":
    unittest.main()