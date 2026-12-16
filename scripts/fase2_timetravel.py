from datetime import UTC, datetime
import json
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


def get_duckdb():
    host_endpoint = S3_ENDPOINT.removeprefix("http://").removeprefix("https://")
    con = duckdb.connect()
    con.execute("INSTALL iceberg; LOAD iceberg;")
    con.execute(
        f"""
        CREATE SECRET silo (
            TYPE s3,
            KEY_ID '{S3_KEY}',
            SECRET '{S3_SECRET}',
            REGION '{S3_REGION}',
            ENDPOINT '{host_endpoint}',
            URL_STYLE 'path',
            USE_SSL false
        );
        ATTACH '{WAREHOUSE}' AS lk (
            TYPE iceberg,
            AUTHORIZATION_TYPE none,
            ENDPOINT '{CATALOG_URI}'
        );
        """
    )
    return con


def main() -> None:
    catalog = get_catalog()
    orders = catalog.load_table("bronze.orders")
    snapshots = sorted(orders.metadata.snapshots, key=lambda s: s.timestamp_ms)

    print("=== schema bronze.orders ===")
    for field in orders.schema().fields:
        print(f"  {field.name}: {field.field_type}")

    print("\n=== snapshots bronze.orders ===")
    for i, s in enumerate(snapshots, start=1):
        ts = datetime.fromtimestamp(s.timestamp_ms / 1000, tz=UTC).isoformat()
        summary = dict(s.summary.additional_properties) if s.summary else {}
        print(
            json.dumps(
                {
                    "seq": i,
                    "snapshot_id": s.snapshot_id,
                    "timestamp_utc": ts,
                    "added_records": summary.get("added-records"),
                    "total_records": summary.get("total-records"),
                }
            )
        )

    first_snap = snapshots[0]
    last_snap = snapshots[-1]

    print("\n=== pyiceberg time travel ===")
    first_rows = orders.scan(snapshot_id=first_snap.snapshot_id).to_arrow().num_rows
    last_rows = orders.scan(snapshot_id=last_snap.snapshot_id).to_arrow().num_rows
    print(f"snapshot_1 ({first_snap.snapshot_id}): {first_rows} rows")
    print(f"snapshot_N ({last_snap.snapshot_id}): {last_rows} rows")

    con = get_duckdb()

    print("\n=== duckdb time travel: AT (VERSION => snapshot_1) ===")
    rows_v1 = con.execute(
        f"""
        SELECT __op, count(*) AS events
        FROM lk.bronze.orders AT (VERSION => {first_snap.snapshot_id})
        GROUP BY 1
        ORDER BY 1
        """
    ).fetchall()
    print(rows_v1)

    if len(snapshots) >= 2:
        mid_snap = snapshots[1]
        mid_ts = datetime.fromtimestamp(
            (mid_snap.timestamp_ms + 1000) / 1000, tz=UTC
        ).strftime("%Y-%m-%d %H:%M:%S+00")
        print(f"\n=== duckdb time travel: AT (TIMESTAMP => '{mid_ts}') ===")
        rows_ts = con.execute(
            f"""
            SELECT __op, count(*) AS events
            FROM lk.bronze.orders AT (TIMESTAMP => TIMESTAMPTZ '{mid_ts}')
            GROUP BY 1
            ORDER BY 1
            """
        ).fetchall()
        print(rows_ts)

    print("\n=== duckdb current: distribuicao por operacao CDC ===")
    rows_now = con.execute(
        """
        SELECT __op, __deleted, count(*) AS events
        FROM lk.bronze.orders
        GROUP BY 1, 2
        ORDER BY 1, 2
        """
    ).fetchall()
    for r in rows_now:
        print(r)

    print("\n=== trilha CDC de pedidos alterados ou removidos ===")
    trail = con.execute(
        """
        SELECT order_id, status, amount, __op, __deleted, __lsn
        FROM lk.bronze.orders
        WHERE order_id IN (
            SELECT order_id FROM lk.bronze.orders WHERE __op IN ('u', 'd')
        )
        ORDER BY order_id, __lsn
        LIMIT 15
        """
    ).fetchall()
    for r in trail:
        print(r)


if __name__ == "__main__":
    main()
