# Retail Lakehouse Pipeline: first-time guide

[Project overview](README.md) · [Contributing](CONTRIBUTING.md)

## What you will learn

This is a runnable, local retail change-data pipeline. You will generate two sample batches, simulate a correction to an existing order, retry a batch, and see an analytics-ready result. It demonstrates incremental ingestion, event history, business-key upserts, watermark checkpoints, transactional consistency, and aggregation in SQLite.

| Topic | What to explore |
| --- | --- |
| Data contract | Exact CSV column names, order versions, quantities, integer-cent amounts |
| Bronze | Every accepted immutable source event |
| Silver | Current order state, keyed by `order_id` |
| Gold | Order count, unit count and revenue by date/category |
| Recoverability | Watermark, exact replay, validation, rollback |

You need Python 3.10+ and Git (or download the repository ZIP from GitHub). No Python dependencies, cloud account, external service, database setup, or employer data are required.

## 1. Open the project

```sh
git clone https://github.com/Vikram-Pagadala/retail-lakehouse-pipeline.git
cd retail-lakehouse-pipeline
python --version
python pipeline.py --help
```

On systems where Python 3 is called `python3`, substitute that command. Run all examples from the repository root in your own checkout. Use a new output folder for each experiment so no existing database or CSV is overwritten.

## 2. Generate sample source events

```sh
python pipeline.py generate --output practice
```

Open `practice/batch1.csv` and `practice/batch2.csv`. Batch 1 contains change IDs 1–3 and three orders. Batch 2 contains a fourth order and a correction to R001, which changes both its business date and category. A change ID uniquely identifies an immutable source event; an order ID identifies the business entity.

## 3. Ingest the batches and simulate a retry

```sh
python pipeline.py ingest --db practice/retail.db --source practice/batch1.csv
python pipeline.py ingest --db practice/retail.db --source practice/batch2.csv
python pipeline.py ingest --db practice/retail.db --source practice/batch2.csv
```

Expected values (formatted as one line here for comparison):

| Execution | insert count | watermark |
| --- | ---: | ---: |
| First batch | 3 | 3 |
| Second batch | 2 | 5 |
| Exact replay of second batch | 0 | 5 |

The checkpoint advances only with committed new changes. Replaying immutable events doesn't double-count revenue. A changed or previously unseen event below the checkpoint is rejected.

## 4. Read the Gold result

```sh
python pipeline.py report --db practice/retail.db
```

The CLI returns JSON. The expected sample result is:

| Date | Category | Orders | Units | Revenue (cents) |
| --- | --- | ---: | ---: | ---: |
| 2026-01-01 | home | 1 | 1 | 2500 |
| 2026-01-02 | books | 2 | 5 | 4700 |
| 2026-01-02 | home | 1 | 3 | 3600 |

Total: four current orders, nine units and 10,800 cents. Note that the original R001 books record is retained as history in Bronze, but Gold uses its corrected Silver state rather than summing all Bronze events.

## 5. Explore the implementation

Open [pipeline.py](pipeline.py). Follow `generate_demo` for sample creation, `read_changes` for input checks, `ingest` for the transaction and checkpoint, and `report` for the Gold query.

If you want to inspect layers independently without writing anything, run this from the same folder:

```sh
python -c "import sqlite3; c=sqlite3.connect('file:practice/retail.db?mode=ro',uri=True); print('Bronze:',c.execute('SELECT COUNT(*) FROM bronze').fetchone()[0]); print('Silver:',c.execute('SELECT COUNT(*) FROM silver').fetchone()[0]); print('Watermark:',c.execute('SELECT watermark FROM checkpoint').fetchone()[0]); c.close()"
```

Expected: Bronze 5, Silver 4, Watermark 5.

## 6. Learn by testing and extending

```sh
python -m unittest discover -s tests -v
```

Trace the incremental retry and correction tests, malformed input, mutated replay rejection and rollback simulation in [tests/test_pipeline.py](tests/test_pipeline.py). For exercises, work on disposable copies of the sample batches: consider a new change ID with an updated quantity, or an invalid quantity to inspect error handling. Compare the Gold output before and after.

This implementation is a local reference, not Microsoft Fabric or a cloud deployment. It loads sample CSV changes into memory, refreshes the small Gold table after committed changes, and does not implement tombstones/deletes, distributed processing, cloud orchestration or real-time monitoring. Those are opportunities for learning and contribution, not current functionality.
