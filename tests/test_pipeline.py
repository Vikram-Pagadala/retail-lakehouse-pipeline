import sqlite3
import tempfile
import unittest
from pathlib import Path

from pipeline import generate_demo, ingest, report, write_changes


class PipelineTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.path = Path(self.temp.name)
        self.db = self.path / "retail.db"
        generate_demo(self.path)

    def tearDown(self):
        self.temp.cleanup()

    def test_incremental_retry_and_correction(self):
        first = self.path / "batch1.csv"
        second = self.path / "batch2.csv"
        self.assertEqual(ingest(self.db, first), {"inserted": 3, "watermark": 3})
        self.assertEqual(ingest(self.db, second), {"inserted": 2, "watermark": 5})
        expected = report(self.db)
        self.assertEqual(sum(r["orders"] for r in expected), 4)
        self.assertEqual(sum(r["revenue_cents"] for r in expected), 10800)
        self.assertFalse(any(r["order_date"] == "2026-01-01" and r["category"] == "books" for r in expected))
        self.assertEqual(ingest(self.db, second), {"inserted": 0, "watermark": 5})
        self.assertEqual(ingest(self.db, first), {"inserted": 0, "watermark": 5})
        self.assertEqual(report(self.db), expected)

    def test_report_filters_and_boundaries(self):
        ingest(self.db, self.path / "batch1.csv")
        rows = report(self.db)
        self.assertEqual([(r["order_date"], r["category"]) for r in rows], [
            ("2026-01-01", "books"), ("2026-01-01", "home"), ("2026-01-02", "books"),
        ])
        self.assertEqual(report(self.db, start="2026-01-02"), rows[2:])
        self.assertEqual(report(self.db, end="2026-01-02"), rows[:2])
        self.assertEqual(report(self.db, category="books"), [rows[0], rows[2]])
        self.assertEqual(
            report(self.db, start="2026-01-01", end="2026-01-02", category="books"), rows[:1]
        )
        self.assertEqual(report(self.db, start="2026-01-02", end="2026-01-02"), [])
        self.assertEqual(report(self.db, category="Books"), [])

    def test_report_category_is_literal(self):
        category = "Kids' books, 50%_off"
        path = self.path / "categories.csv"
        write_changes(path, [(1, "A", "2026-01-01", category, 1, 100),
                             (2, "B", "2026-01-01", "Kids' books, 50Xoff", 1, 200)])
        ingest(self.db, path)
        self.assertEqual([r["revenue_cents"] for r in report(self.db, category=category)], [100])

    def test_report_rejects_invalid_ranges_before_opening_database(self):
        for filters in ({"start": "2026-02-29"}, {"end": "20260103"},
                        {"start": "2026-01-02", "end": "2026-01-01"}):
            with self.subTest(filters=filters), self.assertRaises(ValueError):
                report(self.db, **filters)
        self.assertFalse(self.db.exists())

    def test_malformed_batch_leaves_checkpoint_and_gold_unchanged(self):
        ingest(self.db, self.path / "batch1.csv")
        before = report(self.db)
        bad = self.path / "bad.csv"
        write_changes(bad, [(4, "R001", "2026-01-02", "home", 1, 1200),
                            (5, "R004", "not-a-date", "books", 4, 900)])
        with self.assertRaises(ValueError):
            ingest(self.db, bad)
        self.assertEqual(report(self.db), before)
        self.assertEqual(ingest(self.db, self.path / "batch2.csv")["inserted"], 2)

    def test_mutated_replay_rejected(self):
        ingest(self.db, self.path / "batch1.csv")
        bad = self.path / "bad.csv"
        write_changes(bad, [(1, "R001", "2026-01-01", "books", 2, 999)])
        with self.assertRaisesRegex(ValueError, "late or modified"):
            ingest(self.db, bad)

    def test_database_write_failure_rolls_back_every_layer(self):
        ingest(self.db, self.path / "batch1.csv")
        before = report(self.db)
        with sqlite3.connect(self.db) as conn:
            conn.execute("CREATE TRIGGER break_gold BEFORE INSERT ON gold BEGIN SELECT RAISE(ABORT,'test failure'); END")
        with self.assertRaises(sqlite3.IntegrityError):
            ingest(self.db, self.path / "batch2.csv")
        self.assertEqual(report(self.db), before)
        with sqlite3.connect(self.db) as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM bronze").fetchone()[0], 3)
            self.assertEqual(conn.execute("SELECT watermark FROM checkpoint").fetchone()[0], 3)
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM silver").fetchone()[0], 3)
            conn.execute("DROP TRIGGER break_gold")
        self.assertEqual(ingest(self.db, self.path / "batch2.csv"), {"inserted": 2, "watermark": 5})

    def test_unseen_late_change_id_rejected_without_side_effects(self):
        from contextlib import closing

        gap_batch = self.path / "gap.csv"
        write_changes(
            gap_batch,
            [
                (1, "R001", "2026-01-01", "books", 1, 1000),
                (2, "R002", "2026-01-01", "home", 1, 2000),
                (5, "R003", "2026-01-02", "books", 1, 1500),
            ],
        )
        self.assertEqual(ingest(self.db, gap_batch), {"inserted": 3, "watermark": 5})
        before_report = report(self.db)
        with closing(sqlite3.connect(self.db)) as conn:
            before_state = (
                conn.execute("SELECT * FROM bronze ORDER BY change_id").fetchall(),
                conn.execute("SELECT * FROM silver ORDER BY order_id").fetchall(),
                conn.execute("SELECT * FROM gold ORDER BY order_date, category").fetchall(),
                conn.execute("SELECT watermark FROM checkpoint").fetchone()[0],
            )

        late_unseen = self.path / "late_unseen.csv"
        write_changes(late_unseen, [(3, "R004", "2026-01-01", "toys", 1, 500)])
        with self.assertRaisesRegex(ValueError, "late or modified"):
            ingest(self.db, late_unseen)

        self.assertEqual(report(self.db), before_report)
        with closing(sqlite3.connect(self.db)) as conn:
            after_state = (
                conn.execute("SELECT * FROM bronze ORDER BY change_id").fetchall(),
                conn.execute("SELECT * FROM silver ORDER BY order_id").fetchall(),
                conn.execute("SELECT * FROM gold ORDER BY order_date, category").fetchall(),
                conn.execute("SELECT watermark FROM checkpoint").fetchone()[0],
            )
        self.assertEqual(after_state, before_state)


if __name__ == "__main__":
    unittest.main()
