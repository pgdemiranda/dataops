import argparse
from collections import Counter
import os

from dotenv import load_dotenv
import duckdb
from pyiceberg.catalog import load_catalog

load_dotenv()

CATALOG_URI = os.environ["ICEBERG_CATALOG_URI"]
WAREHOUSE = os.environ["ICEBERG_WAREHOUSE"]
S3_ENDPOINT = os.environ["S3_ENDPOINT"]
S3_REGION = os.environ["S3_REGION"]
S3_KEY = os.environ["SILO_ROOT_USER"]
S3_SECRET = os.environ["SILO_ROOT_PASSWORD"]

TABLES = [
    ("bronze.customers", [("__lsn", "ascending")]),
    ("bronze.orders", [("__lsn", "ascending")]),
    ("silver.customers", [("customer_id", "ascending")]),
    ("silver.orders", [("order_date", "ascending"), ("order_id",
    "ascending")]),
    ("gold.daily_revenue", [("order_date", "ascending")]),
]


def get_catalog():
    return load_catalog(
        "lakekeeper",
        **{
            "type": "rest",
            "uri": CATALOG_URI,
            "warehouse": WAREHOUSE,
            "py-io-impl": "pyiceberg.io.pyarrow.PyArrowFileIO",
            "s3.endpoint": S3_ENDPOINT,
            "s3.region": S3_REGION,
            "s3.access-key-id": S3_KEY,
            "s3.secret-access-key": S3_SECRET,
            "s3.path-style-access": "true",
        },
    )


def inspect_table(table, target_mb: int) -> dict:
    entries = [
        e for e in table.inspect.entries().to_pylist() if e["status"] != 2
    ]
    data_e = [e for e in entries if e["data_file"]["content"] == 0]
    del_e = [e for e in entries if e["data_file"]["content"] != 0]

    min_data_seq = min((e["sequence_number"] for e in data_e), default=0)
    active_del = [e for e in del_e if e["sequence_number"] >= min_data_seq]

    total_bytes = sum(e["data_file"]["file_size_in_bytes"] for e in data_e)
    small_limit = target_mb * 1024 * 1024
    part_counts = Counter(
        str(e["data_file"]["partition"])
        for e in data_e
        if e["data_file"]["file_size_in_bytes"] < small_limit
    )
    has_small = any(cnt > 1 for cnt in part_counts.values())

    return {
        "snapshots": len(table.metadata.snapshots),
        "data_files": len(data_e),
        "delete_files": len(active_del),
        "total_kb": round(total_bytes / 1024, 2),
        "needs_compaction": len(active_del) > 0 or has_small,
    }


def snapshots_to_expire(table, retain_last: int) -> list[int]:
    protected = {ref.snapshot_id for ref in table.metadata.refs.values()}
    ordered = sorted(table.metadata.snapshots, key=lambda s: s.timestamp_ms)
    keep = protected | {s.snapshot_id for s in ordered[-retain_last:]}
    return [s.snapshot_id for s in ordered if s.snapshot_id not in keep]


def run_benchmark(partition_date: str) -> None:
    host = S3_ENDPOINT.removeprefix("http://").removeprefix("https://")
    con = duckdb.connect(":memory:")
    con.execute("INSTALL iceberg; LOAD iceberg;")
    con.execute(
        f"""
        CREATE SECRET silo (
            TYPE s3, KEY_ID '{S3_KEY}', SECRET '{S3_SECRET}',
            REGION '{S3_REGION}', ENDPOINT '{host}',
            URL_STYLE 'path', USE_SSL false
        );
        ATTACH '{WAREHOUSE}' AS lk (
            TYPE iceberg, AUTHORIZATION_TYPE none, ENDPOINT '{CATALOG_URI}'
        );
        """
    )
    sql = (
        "SELECT order_id, status, amount FROM lk.silver.orders "
        f"WHERE order_date = DATE '{partition_date}'"
    )
    print(f"\n=== EXPLAIN ANALYZE (silver.orders / {partition_date}) ===")
    for _, plan in con.execute(f"EXPLAIN ANALYZE {sql}").fetchall():
        print(plan)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--retain-last", type=int, default=2)
    parser.add_argument("--target-mb", type=int, default=64)
    parser.add_argument("--benchmark", action="store_true")
    parser.add_argument("--benchmark-date", default="2026-12-16")
    args = parser.parse_args()

    catalog = get_catalog()
    mode = "DRY-RUN" if args.dry_run else "APPLY"
    print(f"=== Iceberg Maintenance ({mode}) ===")

    for table_id, sort_cols in TABLES:
        table = catalog.load_table(table_id)
        before = inspect_table(table, args.target_mb)
        exp_ids = snapshots_to_expire(table, args.retain_last)

        print(
            f"\n[{table_id}] snapshots={before['snapshots']} "
            f"data_files={before['data_files']} "
            f"delete_files={before['delete_files']} "
            f"size_kb={before['total_kb']}"
        )

        if before["needs_compaction"]:
            if args.dry_run:
                print("  plan: compact + sort")
            else:
                arrow_tbl = table.scan().to_arrow()
                if sort_cols and arrow_tbl.num_rows > 0:
                    arrow_tbl = arrow_tbl.sort_by(sort_cols)
                table.overwrite(arrow_tbl)
                table.refresh()
                print(f"  compacted: {arrow_tbl.num_rows} rows")
        else:
            print("  compaction: skip (already optimal)")

        exp_ids = snapshots_to_expire(table, args.retain_last)
        if exp_ids:
            if args.dry_run:
                print(f"  plan: expire {len(exp_ids)} snapshot(s)")
            else:
                (
                    table.maintenance
                    .expire_snapshots()
                    .by_ids(exp_ids)
                    .commit()
                )
                table.refresh()
                print(f"  expired: {len(exp_ids)} snapshot(s)")
        else:
            print("  expiration: skip")

        if not args.dry_run:
            after = inspect_table(table, args.target_mb)
            print(
                f"  after: snapshots={after['snapshots']} "
                f"data_files={after['data_files']} "
                f"delete_files={after['delete_files']} "
                f"size_kb={after['total_kb']}"
            )

    if args.benchmark:
        run_benchmark(args.benchmark_date)


if __name__ == "__main__":
    main()
