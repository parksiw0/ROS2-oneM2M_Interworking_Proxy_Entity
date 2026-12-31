"""Storage invariants shared by SQLite and an optional isolated PostgreSQL cluster."""

from __future__ import annotations

import os
import random
import tempfile
import threading
import unittest
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest.mock import patch

from ipe.core.vocab import CLASS_OBSERVE_BULK as BULK
from ipe.core.vocab import CLASS_OBSERVE_LATEST as LATEST
from ipe.core.vocab import CLASS_TERMINAL as TERMINAL
from ipe.runtime.state import StatePersistence


class StorageTests(unittest.TestCase):
    backend = "sqlite"

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.options = {"path": str(Path(self.temp.name) / "state.db")}
        if self.backend == "postgresql":
            self.options = {
                "backend": self.backend,
                "dsn": os.environ["IPE_TEST_POSTGRES_DSN"],
                "schema": "ipe_test_" + uuid.uuid4().hex,
            }
        self.state = StatePersistence(**self.options, max_spool_entries=80, max_spool_mb=1)

    def tearDown(self):
        self.state.close()
        if self.backend == "postgresql":
            import psycopg
            from psycopg import sql

            with psycopg.connect(self.options["dsn"], autocommit=True) as connection:
                connection.execute(
                    sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(self.options["schema"]))
                )
        self.temp.cleanup()

    def assert_totals(self):
        with self.state._conn() as connection:
            actual = {
                row[0]: row[1:]
                for row in connection.execute(
                    "SELECT class, COUNT(*), SUM(nbytes) FROM spool GROUP BY class"
                ).fetchall()
            }
            cached = {
                row[0]: row[1:]
                for row in connection.execute(
                    "SELECT class, entries, nbytes FROM spool_stats WHERE entries > 0"
                ).fetchall()
            }
        self.assertEqual(actual, cached)
        self.assertEqual(
            {key: value[0] for key, value in actual.items()}, self.state.spool_counts()
        )

    def test_insert_coalesce_eviction_delete_and_missing_ids(self):
        rng = random.Random(47)
        for _ in range(300):
            lane = rng.choice([BULK, LATEST, TERMINAL])
            self.state.spool_put(lane, str(rng.randrange(12)), "한글" * rng.randrange(1, 100), 0)
            if rng.random() < 0.25:
                rows = self.state.spool_list(limit=200)
                chosen = [row["id"] for row in rows if rng.random() < 0.15]
                self.assertEqual(self.state.spool_delete([*chosen, *chosen, -1]), len(chosen))
            self.assert_totals()
        self.assertLessEqual(sum(self.state.spool_counts().values()), 80)

    def test_receipt_names_all_evictions_but_not_coalescing_as_loss(self):
        self.state.max_spool_entries = 2
        first = self.state.spool_enqueue(LATEST, "a", "first", 0)
        replacement = self.state.spool_enqueue(LATEST, "a", "second", 0)
        self.assertEqual(replacement.removed_ids, (first.row_id,))
        self.assertEqual(replacement.evicted, 0)
        self.state.spool_put(BULK, "b", "other", 0)
        last = self.state.spool_enqueue(BULK, "c", "last", 0)
        self.assertEqual(last.removed_ids, (replacement.row_id,))
        self.assertEqual(last.evicted, 1)
        self.assert_totals()

    def test_byte_limit_and_single_oversize_row(self):
        self.state.spool_put(BULK, "a", "a" * 700000, 0)
        self.assertEqual(self.state.spool_put(TERMINAL, "b", "b" * 700000, 0), 1)
        self.assertEqual(self.state.spool_put(BULK, "c", "c" * 1200000, 0), 1)
        self.assertEqual(len(self.state.spool_list()), 1)
        self.assert_totals()

    def test_failure_rolls_back_payload_and_counters(self):
        self.state.spool_put(BULK, "a", "previous", 0)
        before = self.state.spool_list()
        with (
            patch.object(self.state, "_trim_spool", side_effect=RuntimeError("injected")),
            self.assertRaises(RuntimeError),
        ):
            self.state.spool_put(LATEST, "b", "failed", 0)
        self.assertEqual(before, self.state.spool_list())
        self.assert_totals()

    def test_restart_migrates_legacy_rows_and_rebuilds_counters(self):
        self.state.spool_put(BULK, "a", "retained", 0)
        with self.state._tx() as connection:
            connection.execute("DROP TABLE spool_stats")
        self.state.close()
        self.state = StatePersistence(**self.options)
        self.assertEqual(len(self.state.spool_list()), 1)
        self.assert_totals()
        self.state.spool_put(TERMINAL, "b", "new", 1)
        self.assert_totals()

    def test_concurrent_producers_and_deleters(self):
        barrier = threading.Barrier(4)

        def produce(index):
            barrier.wait(timeout=5)
            for item in range(60):
                receipt = self.state.spool_enqueue(BULK, str(index), str(item), item)
                if item % 2:
                    self.state.spool_delete([receipt.row_id])

        with ThreadPoolExecutor(max_workers=4) as executor:
            list(executor.map(produce, range(4)))
        self.assert_totals()
        self.assertLessEqual(sum(self.state.spool_counts().values()), 80)


@unittest.skipUnless(os.environ.get("IPE_TEST_POSTGRES_DSN"), "isolated PostgreSQL DSN not set")
class PostgreSQLStorageTests(StorageTests):
    backend = "postgresql"


class ComplexityTests(unittest.TestCase):
    def test_sql_work_does_not_scan_pending_payloads(self):
        instructions = []
        for size in (100, 1000, 10000):
            state = StatePersistence(max_spool_entries=20000)
            self.addCleanup(state.close)
            # Seed once, then use startup reconciliation to construct counters.
            with state._tx() as connection:
                connection.executemany(
                    "INSERT INTO spool(class,key,payload,nbytes,ts) VALUES(?,?,?,?,?)",
                    [(BULK, "a", "{}", 2, 0)] * size,
                )
                state._create_schema(connection)
            steps = [0]

            def count(steps=steps):
                steps[0] += 1
                return 0

            with state._conn() as connection:
                connection.set_progress_handler(count, 1)
            state.spool_put(BULK, "b", "{}", 0)
            self.assertEqual(state.spool_counts(), {BULK: size + 1})
            with state._conn() as connection:
                connection.set_progress_handler(None, 0)
            instructions.append(steps[0])
        # B-tree maintenance may vary; a 100x backlog must not cause linear SQL work.
        self.assertLess(max(instructions), min(instructions) * 2, instructions)


if __name__ == "__main__":
    unittest.main()
