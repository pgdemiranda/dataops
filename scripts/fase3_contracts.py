import argparse
import os
import sys

from dotenv import load_dotenv
import duckdb
from soda.scan import Scan

load_dotenv()

CATALOG_URI = os.environ["ICEBERG_CATALOG_URI"]
WAREHOUSE = os.environ["ICEBERG_WAREHOUSE"]
S3_ENDPOINT = os.environ["S3_ENDPOINT"]
S3_REGION = os.environ["S3_REGION"]
S3_KEY = os.environ["SILO_ROOT_USER"]
S3_SECRET = os.environ["SILO_ROOT_PASSWORD"]


def build_duckdb(orders_snapshot: int | None) -> duckdb.DuckDBPyConnection:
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

    orders_source = (
        f"lk.bronze.orders AT (VERSION => {orders_snapshot})"
        if orders_snapshot is not None
        else "lk.bronze.orders"
    )
    con.execute(f"CREATE VIEW bronze_orders AS SELECT * FROM {orders_source};")
    con.execute("CREATE VIEW bronze_customers AS SELECT * FROM lk.bronze.customers;")
    return con


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--contract", default="contracts/bronze.yml")
    parser.add_argument("--orders-snapshot", type=int, default=None)
    parser.add_argument("--verbose", action="store_true")
    args = parser.parse_args()

    con = build_duckdb(args.orders_snapshot)

    scan = Scan()
    scan.set_data_source_name("duckdb")
    scan.add_duckdb_connection(con)
    scan.add_sodacl_yaml_file(args.contract)
    scan.set_scan_definition_name("bronze_data_contract")
    exit_code = scan.execute()

    if args.verbose or scan.has_error_logs():
        print(scan.get_logs_text())

    results = scan.get_scan_results()
    for check in results.get("checks", []):
        outcome = (check.get("outcome") or "unknown").upper()
        table = check.get("table", "")
        name = check.get("name", "")
        diagnostics = check.get("diagnostics") or {}
        value = diagnostics.get("value")
        detail = f" (value={value})" if value is not None else ""
        print(f"[{outcome}] {table}: {name}{detail}")

    print(f"\nexit_code={exit_code}")
    sys.exit(exit_code)


if __name__ == "__main__":
    main()
