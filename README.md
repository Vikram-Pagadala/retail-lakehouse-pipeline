# Retail Lakehouse Pipeline

An incremental, three-layer retail data pipeline with a runnable local implementation. Learn how immutable change events, upserts, transactional checkpoints, and analytics modeling fit together without needing a cloud subscription or external dataset.

## Architecture

```mermaid
flowchart LR
    A["Synthetic CSV change feed"] --> B["Bronze · immutable events"]
    B --> C["Silver · current order state"]
    C --> D["Gold · daily category metrics"]
    B --- E["Watermark · last committed change_id"]
    C --- E
    D --- E
```

All layers and the watermark are updated within one SQLite transaction. This is a local demonstration of medallion design concepts, not a deployment on Microsoft Fabric.

## Quick start

Requires Python 3.10+; no third-party packages or credentials are needed.

```bash
python pipeline.py generate --output demo
python pipeline.py ingest --db demo/retail.db --source demo/batch1.csv
python pipeline.py ingest --db demo/retail.db --source demo/batch2.csv
python pipeline.py ingest --db demo/retail.db --source demo/batch2.csv
python pipeline.py report --db demo/retail.db
python -m unittest discover -s tests -v
```

The first ingestion inserts three events and advances the checkpoint to 3. The second inserts two events and advances it to 5; replaying the second batch inserts zero events. The resulting gold table summarizes four current orders. Monetary values are stored as integer cents to avoid floating-point rounding.

## Filter a report

```bash
python pipeline.py report --db demo/retail.db --start 2026-01-02 --end 2026-01-03 --category books
```

This returns the January 2 books row (2 orders, 5 units, 4700 cents).
Each option is independent. `--start` is inclusive and `--end` is exclusive;
use `YYYY-MM-DD` for both. Equal dates return `[]`, and a reversed range is an
error. `--category` matches the exact, case-sensitive name. Without filters the
report still lists all rows in date and category order.

## Replay and recovery

All four scenarios below are self-contained and runnable from a fresh clone using synthetic CSV inputs:

1. **First ingest (`batch1.csv`):**
   ```bash
   python pipeline.py generate --output demo
   python pipeline.py ingest --db demo/retail.db --source demo/batch1.csv
   ```
   Expected result: `{"inserted": 3, "watermark": 3}` — inserts `change_id` `1..3` into `bronze`, updates `silver` and `gold`, and commits `watermark = 3` in one transaction.

2. **Exact replay (`batch1.csv` again):**
   ```bash
   python pipeline.py ingest --db demo/retail.db --source demo/batch1.csv
   ```
   Expected result: `{"inserted": 0, "watermark": 3}` — every row matches `bronze` verbatim, so the retry is idempotent with zero duplicate writes.

3. **Changed replay (`change_id = 1` with modified fields):**
   ```bash
   python -c "from pathlib import Path; from pipeline import write_changes; write_changes(Path('demo/bad_mutated.csv'), [(1, 'R001', '2026-01-01', 'books', 2, 999)])"
   python pipeline.py ingest --db demo/retail.db --source demo/bad_mutated.csv
   ```
   Expected CLI error (exit code `1`): `Error: late or modified change_id 1; replay immutable source changes only` — rejected before mutating `bronze`, `silver`, `gold`, or `checkpoint`.

4. **Unseen late ID (`1, 2, 5` committed in a fresh DB, then `change_id = 3` arrives):**
   ```bash
   python -c "from pathlib import Path; from pipeline import write_changes; write_changes(Path('demo/gap.csv'), [(1, 'R001', '2026-01-01', 'books', 1, 1000), (2, 'R002', '2026-01-01', 'home', 1, 2000), (5, 'R003', '2026-01-02', 'books', 1, 1500)]); write_changes(Path('demo/late_unseen.csv'), [(3, 'R004', '2026-01-01', 'toys', 1, 500)])"
   python pipeline.py ingest --db demo/gap_retail.db --source demo/gap.csv
   python pipeline.py ingest --db demo/gap_retail.db --source demo/late_unseen.csv
   ```
   Expected CLI error (exit code `1`): `Error: late or modified change_id 3; replay immutable source changes only` — any unseen `change_id <= watermark` is rejected to preserve monotonic sequence ordering.

**Transaction rollback and why deleting `checkpoint` is unsafe:**
Every `ingest` wraps `bronze`, `silver`, `gold`, and `checkpoint` inside a single `BEGIN IMMEDIATE` SQLite transaction. If any write fails mid-batch, SQLite rolls back all four tables together so you can fix the input and safely re-run `ingest`. Never delete or reset the `checkpoint` row manually to force reprocessing: `bronze` is append-only and `silver`/`gold` already reflect committed events, so resetting `watermark` without rebuilding from `bronze` breaks idempotency guarantees and risks inconsistent state.

## Data contract

The feed contains one row per order version:

| Field | Meaning |
|---|---|
| change_id | Positive immutable source sequence, unique globally |
| order_id | Stable business key |
| order_date | ISO calendar date (YYYY-MM-DD) |
| category | Nonempty category |
| quantity | Positive whole number |
| unit_price_cents | Nonnegative integer cents |

New batches must arrive in source sequence order with no late changes below an existing checkpoint. Rows may be unordered inside a batch. Exact retries are safe; changed or previously unseen older IDs are rejected. Invalid input is rejected before database writes, rather than silently dropped. An updated order version replaces the previous silver row and gold is recomputed, so corrections moving an order to another date or category do not leave stale aggregates.

## Design choices and limitations

- Bronze retains every accepted order version; silver keeps latest state.
- Gold aggregates current order counts, units, and integer-cent revenue by date and category.
- The watermark is based on a monotonic source sequence, not a business timestamp.
- SQLite serializes writers through `BEGIN IMMEDIATE`; checkpoint writes share the data transaction. A failed transaction can be retried.
- Demo-only simplifications: CSV snapshots fit memory, gold is fully rebuilt per new batch, and no deletes/tombstones, distributed execution, or orchestrator are implemented. At production scale, use a durable log offset, partition-targeted merges, transactional storage, replay procedures, and monitoring.
- The supplied datasets are generated synthetic records; no proprietary or personal data is used.

Tests cover incremental ingestion, retries, correction handling, malformed input, mutated replay rejection, and failure rollback.

## Contributing

Fork the repository and follow [CONTRIBUTING.md](CONTRIBUTING.md). Ideas: support tombstone events, introduce a gold partition refresh strategy, or add a richer schema validator.

Licensed under [MIT](LICENSE).
