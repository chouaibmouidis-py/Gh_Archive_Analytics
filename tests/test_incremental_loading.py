"""Exercise the real dbt project against isolated, tiny Bronze partitions."""

import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest

import duckdb


PROJECT_ROOT = Path(__file__).resolve().parents[1]


class IncrementalLoadingTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory(prefix="gh-archive-test-")
        self.addCleanup(self.directory.cleanup)
        self.root = Path(self.directory.name)
        self.analytics = self.root / "analytics"
        shutil.copytree(
            PROJECT_ROOT / "analytics",
            self.analytics,
            ignore=shutil.ignore_patterns("target", "logs", ".user.yml", "dbt_packages"),
        )
        (self.analytics / "profiles.yml").write_text(
            "gh_archive:\n  target: test\n  outputs:\n    test:\n"
            "      type: duckdb\n      path: ../data/warehouse.duckdb\n"
            "      threads: 1\n      settings:\n        memory_limit: '256MB'\n",
            encoding="utf-8",
        )
        self.database = self.root / "data" / "warehouse.duckdb"
        self.dbt = os.environ.get("DBT_BINARY") or shutil.which("dbt")
        if not self.dbt:
            self.fail("Install the dbt Fusion runtime, or set DBT_BINARY to its path")

    def add_event(self, partition, event_id, *, event_day=None, repo_name="org/repo"):
        directory = self.root / "data" / "bronze" / "events" / f"date={partition}"
        directory.mkdir(parents=True, exist_ok=True)
        path = directory / f"event-{event_id}.parquet"
        with duckdb.connect() as connection:
            connection.execute(
                "CREATE TABLE event AS SELECT ?::VARCHAR AS id, 'PushEvent' AS type, "
                "?::TIMESTAMP AS created_at, ?::JSON AS actor, ?::JSON AS repo, "
                "NULL::JSON AS org, true AS public, ?::VARCHAR AS _source_file, "
                "TIMESTAMP '2026-12-05 12:00:00' AS _ingested_at",
                [
                    event_id,
                    f"{event_day or partition} 12:00:00",
                    json.dumps({"id": 1, "login": "actor"}),
                    json.dumps({"id": 2, "name": repo_name}),
                    path.name,
                ],
            )
            connection.sql("SELECT * FROM event").write_parquet(str(path))

    def build(self, *, variables=None, full_refresh=False, success=True):
        command = [self.dbt, "build", "--profiles-dir", "."]
        if variables is not None:
            command.extend(["--vars", json.dumps(variables)])
        if full_refresh:
            command.append("--full-refresh")
        result = subprocess.run(
            command,
            cwd=self.analytics,
            env={**os.environ, "DBT_SEND_ANONYMOUS_USAGE_STATS": "false"},
            capture_output=True,
            text=True,
            timeout=90,
        )
        if success:
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        else:
            self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
        return result

    def event_ids(self):
        with duckdb.connect(str(self.database), read_only=True) as connection:
            ids = connection.execute(
                "SELECT event_id FROM int_events_deduplicated ORDER BY event_id"
            ).fetchall()
            intermediate_count = connection.execute(
                "SELECT count(*) FROM int_events_deduplicated"
            ).fetchone()[0]
            mart_count = connection.execute(
                "SELECT coalesce(sum(total_events), 0) FROM fct_repo_daily_activity"
            ).fetchone()[0]
            self.assertEqual(mart_count, intermediate_count)
        return [row[0] for row in ids]

    def test_first_build_loads_all_available_partitions_and_is_idempotent(self):
        for day, event_id in [("2024-01-15", "1"), ("2024-01-16", "2"), ("2024-01-17", "3")]:
            self.add_event(day, event_id)
        self.build()
        self.assertEqual(self.event_ids(), ["1", "2", "3"])
        self.build()
        self.assertEqual(self.event_ids(), ["1", "2", "3"])

    def test_late_partition_inside_default_window_is_loaded(self):
        self.add_event("2024-01-15", "1")
        self.build()
        self.add_event("2024-01-18", "2")
        self.build()
        self.add_event("2024-01-15", "3")
        self.build()
        self.assertEqual(self.event_ids(), ["1", "2", "3"])

    def test_explicit_backfill_recovers_partition_outside_window(self):
        self.add_event("2024-01-15", "1")
        self.build()
        self.add_event("2024-01-25", "2")
        self.build()
        self.add_event("2024-01-10", "3")
        self.build()
        self.assertEqual(self.event_ids(), ["1", "2"])
        self.build(variables={"gh_archive_reprocess_from": "2024-01-10"})
        self.assertEqual(self.event_ids(), ["1", "2", "3"])
        self.build(variables={"gh_archive_reprocess_from": "2024-01-10"})
        self.assertEqual(self.event_ids(), ["1", "2", "3"])

    def test_empty_existing_target_recovers_all_partitions(self):
        self.add_event("2024-01-15", "1")
        self.build()
        with duckdb.connect(str(self.database)) as connection:
            connection.execute("DELETE FROM int_events_deduplicated")
        self.add_event("2024-01-17", "2")
        self.build()
        self.assertEqual(self.event_ids(), ["1", "2"])

    def test_full_refresh_loads_history_without_date_restriction(self):
        self.add_event("2024-01-15", "1")
        self.build()
        self.add_event("2024-01-01", "2")
        self.add_event("2024-02-01", "3")
        self.build(full_refresh=True)
        self.assertEqual(self.event_ids(), ["1", "2", "3"])

    def test_watermark_uses_partition_date_not_event_date(self):
        self.add_event("2024-01-15", "1", event_day="2024-02-01")
        self.build()
        self.add_event("2024-01-16", "2")
        self.build()
        self.assertEqual(self.event_ids(), ["1", "2"])

    def test_custom_window_includes_older_partition(self):
        self.add_event("2024-01-15", "1")
        self.build()
        self.add_event("2024-01-25", "2")
        self.build()
        self.add_event("2024-01-10", "3")
        self.build(variables={"gh_archive_lookback_days": 15})
        self.assertEqual(self.event_ids(), ["1", "2", "3"])

    def test_reread_updates_an_existing_event_without_duplicate(self):
        self.add_event("2024-01-15", "1", repo_name="org/old-name")
        self.build()
        self.add_event("2024-01-15", "1", repo_name="org/new-name")
        self.build()
        self.assertEqual(self.event_ids(), ["1"])
        with duckdb.connect(str(self.database), read_only=True) as connection:
            self.assertEqual(
                connection.execute("SELECT repo_name FROM int_events_deduplicated").fetchall(),
                [("org/new-name",)],
            )
            self.assertEqual(
                connection.execute("SELECT repo_name FROM dim_repo").fetchall(),
                [("org/new-name",)],
            )

    def test_invalid_lookback_is_rejected(self):
        self.add_event("2024-01-15", "1")
        for value in [-1, True, 1.5, "3"]:
            with self.subTest(value=value):
                result = self.build(
                    variables={"gh_archive_lookback_days": value}, success=False
                )
                self.assertIn(
                    "gh_archive_lookback_days must be a non-negative integer",
                    result.stdout + result.stderr,
                )


if __name__ == "__main__":
    unittest.main()
