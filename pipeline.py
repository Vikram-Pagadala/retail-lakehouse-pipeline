"""Incremental retail ingestion with SQLite bronze, silver and gold layers."""
import argparse
import csv
import json
import sqlite3
from datetime import date
from pathlib import Path
from typing import Iterable

SCHEMA = """
CREATE TABLE IF NOT EXISTS checkpoint (id INTEGER PRIMARY KEY CHECK(id=1), watermark INTEGER NOT NULL);
INSERT OR IGNORE INTO checkpoint VALUES(1,0);
CREATE TABLE IF NOT EXISTS bronze (change_id INTEGER PRIMARY KEY, order_id TEXT NOT NULL,
    order_date TEXT NOT NULL, category TEXT NOT NULL, quantity INTEGER NOT NULL,
    unit_price_cents INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS silver (order_id TEXT PRIMARY KEY, change_id INTEGER NOT NULL,
    order_date TEXT NOT NULL, category TEXT NOT NULL, quantity INTEGER NOT NULL,
    unit_price_cents INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS gold (order_date TEXT NOT NULL, category TEXT NOT NULL,
    orders INTEGER NOT NULL, units INTEGER NOT NULL, revenue_cents INTEGER NOT NULL,
    PRIMARY KEY (order_date,category));
"""
FIELDS = ("change_id", "order_id", "order_date", "category", "quantity", "unit_price_cents")


def read_changes(path: Path) -> list[tuple]:
    changes = []
    seen = set()
    with path.open(newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        if tuple(reader.fieldnames or []) != FIELDS:
            raise ValueError("CSV header must be: " + ",".join(FIELDS))
        for line, row in enumerate(reader, 2):
            try:
                if None in row or any(row[k] is None for k in FIELDS):
                    raise ValueError("wrong number of columns")
                seq, qty, cents = (int(row[k]) for k in ("change_id", "quantity", "unit_price_cents"))
                order, category, day = (row[k].strip() for k in ("order_id", "category", "order_date"))
                if not order or not category or seq <= 0 or qty <= 0 or cents < 0:
                    raise ValueError("invalid id, category or amount")
                if date.fromisoformat(day).isoformat() != day:
                    raise ValueError("date must use YYYY-MM-DD")
                if seq in seen:
                    raise ValueError("duplicate change_id in input")
                seen.add(seq)
                changes.append((seq, order, day, category, qty, cents))
            except (ValueError, TypeError) as exc:
                raise ValueError(f"line {line}: {exc}") from exc
    return sorted(changes)


def ingest(db: Path, source: Path) -> dict:
    """Commit bronze, silver, gold and checkpoint together, or roll back all."""
    changes = read_changes(source)
    conn = sqlite3.connect(db)
    try:
        conn.executescript(SCHEMA)  # one-time schema initialization
        with conn:
            conn.execute("BEGIN IMMEDIATE")
            watermark = conn.execute("SELECT watermark FROM checkpoint WHERE id=1").fetchone()[0]
            new = []
            for row in changes:
                if row[0] <= watermark:
                    prior = conn.execute(
                        "SELECT change_id,order_id,order_date,category,quantity,unit_price_cents "
                        "FROM bronze WHERE change_id=?", (row[0],)
                    ).fetchone()
                    if prior != row:
                        raise ValueError(f"late or modified change_id {row[0]}; replay immutable source changes only")
                else:
                    new.append(row)
            if new:
                conn.executemany("INSERT INTO bronze VALUES(?,?,?,?,?,?)", new)
                conn.executemany("""
                    INSERT INTO silver(order_id,change_id,order_date,category,quantity,unit_price_cents)
                    VALUES(?,?,?,?,?,?)
                    ON CONFLICT(order_id) DO UPDATE SET change_id=excluded.change_id,
                        order_date=excluded.order_date,category=excluded.category,quantity=excluded.quantity,
                        unit_price_cents=excluded.unit_price_cents
                    WHERE excluded.change_id > silver.change_id
                """, [(r[1], r[0], *r[2:]) for r in new])
                # Full gold refresh is appropriate for this deliberately small local demo.
                conn.execute("DELETE FROM gold")
                conn.execute("""
                    INSERT INTO gold
                    SELECT order_date,category,COUNT(*),SUM(quantity),SUM(quantity*unit_price_cents)
                    FROM silver GROUP BY order_date,category
                """)
                watermark = new[-1][0]
                conn.execute("UPDATE checkpoint SET watermark=? WHERE id=1", (watermark,))
        return {"inserted": len(new), "watermark": watermark}
    finally:
        conn.close()


def write_changes(path: Path, rows: Iterable[tuple]) -> None:
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(FIELDS)
        writer.writerows(rows)


def generate_demo(output: Path) -> None:
    output.mkdir(parents=True, exist_ok=True)
    write_changes(output / "batch1.csv", [
        (1, "R001", "2026-01-01", "books", 2, 1200),
        (2, "R002", "2026-01-01", "home", 1, 2500),
        (3, "R003", "2026-01-02", "books", 1, 1100),
    ])
    # Correction to R001 (including category/date movement), plus new orders.
    write_changes(output / "batch2.csv", [
        (4, "R001", "2026-01-02", "home", 3, 1200),
        (5, "R004", "2026-01-02", "books", 4, 900),
    ])


def report(db: Path, *, start: str | None = None, end: str | None = None,
           category: str | None = None) -> list[dict]:
    """Return daily totals for [start, end), optionally restricted to one category."""
    for flag, value in (("--start", start), ("--end", end)):
        if value is not None:
            try:
                parsed = date.fromisoformat(value)
            except ValueError:
                raise ValueError(f"{flag} must be a valid date in YYYY-MM-DD format") from None
            if parsed.isoformat() != value:
                raise ValueError(f"{flag} must use YYYY-MM-DD")
    if start is not None and end is not None and start > end:
        raise ValueError("--start must not be later than --end")

    filters = []
    params = []
    for clause, value in (("order_date >= ?", start), ("order_date < ?", end),
                          ("category = ?", category)):
        if value is not None:
            filters.append(clause)
            params.append(value)
    query = "SELECT * FROM gold"
    if filters:
        query += " WHERE " + " AND ".join(filters)
    query += " ORDER BY order_date,category"

    conn = sqlite3.connect(db)
    conn.row_factory = sqlite3.Row
    try:
        return [dict(row) for row in conn.execute(query, params)]
    finally:
        conn.close()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    g = sub.add_parser("generate", help="generate synthetic change batches")
    g.add_argument("--output", type=Path, required=True)
    i = sub.add_parser("ingest", help="ingest ordered immutable CDC batches")
    i.add_argument("--db", type=Path, required=True)
    i.add_argument("--source", type=Path, required=True)
    r = sub.add_parser("report", help="print gold rows as JSON")
    r.add_argument("--db", type=Path, required=True)
    r.add_argument("--start", help="include orders on or after this date (YYYY-MM-DD)")
    r.add_argument("--end", help="include orders before this date (YYYY-MM-DD)")
    r.add_argument("--category", help="match the category exactly")
    args = parser.parse_args()
    try:
        if args.command == "generate":
            generate_demo(args.output)
        elif args.command == "ingest":
            print(json.dumps(ingest(args.db, args.source), indent=2))
        else:
            rows = report(args.db, start=args.start, end=args.end, category=args.category)
            print(json.dumps(rows, indent=2))
    except (OSError, sqlite3.Error, ValueError) as exc:
        parser.exit(1, f"Error: {exc}\n")


if __name__ == "__main__":
    main()
