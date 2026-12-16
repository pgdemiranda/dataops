from datetime import UTC, datetime
import gzip
import json
import os

from dotenv import load_dotenv
import duckdb
import pyarrow as pa
from pyiceberg.catalog import load_catalog
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import DayTransform
from pyiceberg.types import DoubleType, LongType, NestedField, TimestamptzType

load_dotenv()

CATALOG_URI = os.environ["ICEBERG_CATALOG_URI"]
WAREHOUSE = os.environ["ICEBERG_WAREHOUSE"]
S3_ENDPOINT = os.environ["S3_ENDPOINT"]
S3_REGION = os.environ["S3_REGION"]
S3_KEY = os.environ["SILO_ROOT_USER"]
S3_SECRET = os.environ["SILO_ROOT_PASSWORD"]

SCHEMA = Schema(
    NestedField(1, "event_id", LongType(), required=True),
    NestedField(2, "user_id", LongType(), required=True),
    NestedField(3, "amount", DoubleType(), required=True),
    NestedField(4, "event_ts", TimestamptzType(), required=True),
)

ARROW_SCHEMA = pa.schema(
    [
        pa.field("event_id", pa.int64(), nullable=False),
        pa.field("user_id", pa.int64(), nullable=False),
        pa.field("amount", pa.float64(), nullable=False),
        pa.field("event_ts", pa.timestamp("us", tz="UTC"), nullable=False),
    ]
)

PARTITION_SPEC = PartitionSpec(
    PartitionField(source_id=4, field_id=1000, transform=DayTransform(), name="event_day")
)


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


def inspect_metadata(table):
    with table.io.new_input(table.metadata_location).open() as f:
        raw = f.read()
    if raw[:2] == b"\x1f\x8b":
        raw = gzip.decompress(raw)
    meta = json.loads(raw)

    summary = {
        "metadata_location": table.metadata_location,
        "format_version": meta["format-version"],
        "table_uuid": meta["table-uuid"],
        "current_snapshot_id": meta.get("current-snapshot-id"),
        "snapshots": [
            {
                "snapshot_id": s["snapshot-id"],
                "parent_snapshot_id": s.get("parent-snapshot-id"),
                "manifest_list": s["manifest-list"],
                "summary": s.get("summary"),
            }
            for s in meta.get("snapshots", [])
        ],
        "metadata_log_count": len(meta.get("metadata-log", [])),
    }
    print("=== metadata.json ===")
    print(json.dumps(summary, indent=2))

    print("\n=== manifests ===")
    for row in table.inspect.manifests().to_pylist():
        print(
            json.dumps(
                {
                    "path": row["path"],
                    "added_snapshot_id": row["added_snapshot_id"],
                    "added_data_files_count": row["added_data_files_count"],
                    "partition_spec_id": row["partition_spec_id"],
                    "partition_summaries": row["partition_summaries"],
                }
            )
        )

    print("\n=== data files ===")
    for row in table.inspect.files().to_pylist():
        print(
            json.dumps(
                {
                    "file_path": row["file_path"],
                    "record_count": row["record_count"],
                    "file_size_in_bytes": row["file_size_in_bytes"],
                    "partition": row["partition"],
                },
                default=str,
            )
        )


def query_with_duckdb():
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
    rows = con.execute(
        """
        SELECT
            date_trunc('day', event_ts) AS day,
            count(*) AS events,
            round(sum(amount), 2) AS total_amount
        FROM lk.bronze.events
        GROUP BY 1
        ORDER BY 1
        """
    ).fetchall()
    print("\n=== duckdb query ===")
    for row in rows:
        print(row)


def main():
    catalog = get_catalog()
    catalog.create_namespace_if_not_exists("bronze")

    table_id = "bronze.events"
    if catalog.table_exists(table_id):
        catalog.drop_table(table_id)

    table = catalog.create_table(
        identifier=table_id,
        schema=SCHEMA,
        partition_spec=PARTITION_SPEC,
    )

    batch_1 = pa.table(
        {
            "event_id": [1, 2],
            "user_id": [101, 102],
            "amount": [49.90, 120.00],
            "event_ts": [
                datetime(2026, 12, 15, 10, 0, tzinfo=UTC),
                datetime(2026, 12, 15, 14, 30, tzinfo=UTC),
            ],
        },
        schema=ARROW_SCHEMA,
    )
    table.append(batch_1)

    batch_2 = pa.table(
        {
            "event_id": [3],
            "user_id": [101],
            "amount": [75.50],
            "event_ts": [datetime(2026, 12, 16, 9, 15, tzinfo=UTC)],
        },
        schema=ARROW_SCHEMA,
    )
    table.append(batch_2)

    table.refresh()
    inspect_metadata(table)
    query_with_duckdb()


if __name__ == "__main__":
    main()
