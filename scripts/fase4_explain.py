import json
import os
from pathlib import Path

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
    con = duckdb.connect(":memory:")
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
    orders = catalog.load_table("silver.orders")

    print("=== partition spec & files (silver.orders) ===")
    print("partition_spec:", orders.spec())
    for row in orders.inspect.files().to_pylist():
        print(
            json.dumps(
                {
                    "content": row["content"],
                    "partition": row["partition"],
                    "record_count": row["record_count"],
                    "file_path": row["file_path"],
                },
                default=str,
            )
        )

    compiled_merge = Path("transform/target/run/lakehouse/models/silver/orders.sql")
    if compiled_merge.exists():
        print("\n=== SQL compilado pelo dbt (MERGE INTO) ===")
        print(compiled_merge.read_text().strip())

    con = get_duckdb()

    print("\n=== gold.daily_revenue ===")
    con.sql("SELECT * FROM lk.gold.daily_revenue ORDER BY order_date, customer_tier").show()
    latest_date = con.execute("SELECT max(order_date) FROM lk.silver.orders").fetchone()[0]
    query_pruned = (
        f"SELECT order_id, status, amount FROM lk.silver.orders "
        f"WHERE order_date = DATE '{latest_date}'"
    )

    print(f"\n=== EXPLAIN (filtro na particao order_date = {latest_date}) ===")
    for _, plan in con.execute(f"EXPLAIN {query_pruned}").fetchall():
        print(plan)

    print(f"\n=== EXPLAIN ANALYZE (order_date = {latest_date}) ===")
    for _, plan in con.execute(f"EXPLAIN ANALYZE {query_pruned}").fetchall():
        print(plan)


if __name__ == "__main__":
    main()
