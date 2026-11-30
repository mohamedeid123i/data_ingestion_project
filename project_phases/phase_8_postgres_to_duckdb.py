import argparse
from datetime import datetime, timezone
from pathlib import Path

import dlt
from dlt.sources.sql_database import sql_database
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL


PROJECT_ROOT = Path(__file__).resolve().parent.parent
PIPELINES_DIR = PROJECT_ROOT / "project_phases" / ".dlt" / "pipelines"

SOURCE_SCHEMA = "ecommerce"
DATASET_NAME = "ecommerce_data"
TABLE_NAMES = ["customers", "products", "orders", "order_items"]
INITIAL_CURSOR = datetime(1970, 1, 1, tzinfo=timezone.utc)

PRIMARY_KEYS = {
    "customers": "customer_id",
    "products": "product_id",
    "orders": "order_id",
    "order_items": "order_item_id",
}

FOREIGN_KEYS = [
    ("orders", "customer_id", "customers", "customer_id"),
    ("order_items", "order_id", "orders", "order_id"),
    ("order_items", "product_id", "products", "product_id"),
]


def parse_timestamp(value: str) -> datetime:
    """Convert a CLI ISO timestamp into a timezone-aware datetime."""
    normalized_value = value.strip().replace("Z", "+00:00")
    parsed_value = datetime.fromisoformat(normalized_value)
    if parsed_value.tzinfo is None:
        parsed_value = parsed_value.replace(tzinfo=timezone.utc)
    return parsed_value


def build_pipeline() -> dlt.Pipeline:
    return dlt.pipeline(
        pipeline_name="phase_8_postgres_to_postgres",
        destination="postgres",
        dataset_name=DATASET_NAME,
        pipelines_dir=str(PIPELINES_DIR),
    )


def build_source_engine():
    return build_engine("sources.sql_database.credentials")


def build_destination_engine():
    return build_engine("destination.postgres.credentials")


def build_engine(credentials_path: str):
    credentials = dlt.secrets.get(credentials_path)
    connection_url = URL.create(
        drivername=credentials["drivername"],
        username=credentials["username"],
        password=credentials["password"],
        host=credentials["host"],
        port=int(credentials["port"]),
        database=credentials["database"],
    )
    return create_engine(connection_url)


def load_ecommerce(
    mode: str,
    start: str | None = None,
    end: str | None = None,
) -> None:
    if mode == "full":
        table_names = TABLE_NAMES
    else:
        # We use orders for the first incremental/backfill exercise.
        table_names = ["orders"]

    source = sql_database(
        schema=SOURCE_SCHEMA,
        table_names=table_names,
    )

    if mode == "full":
        load_info = build_pipeline().run(source, write_disposition="replace")
    else:
        if mode == "incremental":
            incremental = dlt.sources.incremental(
                "updated_at",
                initial_value=INITIAL_CURSOR,
                row_order="asc",
            )
        elif mode == "backfill":
            if not start or not end:
                raise ValueError(
                    "Backfill requires both --start and --end timestamps."
                )
            incremental = dlt.sources.incremental(
                "updated_at",
                initial_value=parse_timestamp(start),
                end_value=parse_timestamp(end),
                row_order="asc",
            )
        else:
            raise ValueError(f"Unsupported mode: {mode}")

        source.resources["orders"].apply_hints(
            primary_key="order_id",
            write_disposition="merge",
            incremental=incremental,
        )
        load_info = build_pipeline().run(source)

    if load_info.has_failed_jobs:
        load_info.raise_on_failed_jobs()

    print(f"{mode.capitalize()} load completed.")
    print(load_info)


def check(condition: bool, message: str, failures: list[str]) -> None:
    status = "PASS" if condition else "FAIL"
    print(f"[{status}] {message}")
    if not condition:
        failures.append(message)


def verify_ecommerce() -> None:
    failures: list[str] = []
    source_engine = build_source_engine()
    destination_engine = build_destination_engine()

    try:
        with source_engine.connect() as source_connection:
            source_counts = {
                table_name: source_connection.execute(
                    text(f'SELECT COUNT(*) FROM "{SOURCE_SCHEMA}"."{table_name}"')
                ).scalar_one()
                for table_name in TABLE_NAMES
            }

        with destination_engine.connect() as destination:
            destination_tables = {
                table_name
                for (table_name,) in destination.exec_driver_sql(
                    f"""
                    SELECT table_name
                    FROM information_schema.tables
                    WHERE table_schema = '{DATASET_NAME}'
                      AND table_type = 'BASE TABLE'
                    """,
                ).fetchall()
            }

            print(f"\nChecks for dataset '{DATASET_NAME}':")

            for table_name in TABLE_NAMES:
                qualified_table = f'"{DATASET_NAME}"."{table_name}"'
                primary_key = PRIMARY_KEYS[table_name]

                check(
                    table_name in destination_tables,
                    f"table exists: {table_name}",
                    failures,
                )
                if table_name not in destination_tables:
                    continue

                destination_count = destination.exec_driver_sql(
                    f"SELECT COUNT(*) FROM {qualified_table}"
                ).fetchone()[0]
                check(
                    source_counts[table_name] == destination_count,
                    f"{table_name} count matches: "
                    f"source={source_counts[table_name]}, "
                    f"destination={destination_count}",
                    failures,
                )

                primary_key_nulls = destination.exec_driver_sql(
                    f'SELECT COUNT(*) FROM {qualified_table} '
                    f'WHERE "{primary_key}" IS NULL'
                ).fetchone()[0]
                check(
                    primary_key_nulls == 0,
                    f"{table_name}.{primary_key} has no NULLs",
                    failures,
                )

                duplicate_primary_keys = destination.exec_driver_sql(
                    f"""
                    SELECT COUNT(*)
                    FROM (
                        SELECT "{primary_key}"
                        FROM {qualified_table}
                        GROUP BY "{primary_key}"
                        HAVING COUNT(*) > 1
                    ) AS duplicate_keys
                    """
                ).fetchone()[0]
                check(
                    duplicate_primary_keys == 0,
                    f"{table_name}.{primary_key} has no duplicates",
                    failures,
                )

            print("\nRelationship checks:")
            for child_table, child_key, parent_table, parent_key in FOREIGN_KEYS:
                child = f'"{DATASET_NAME}"."{child_table}"'
                parent = f'"{DATASET_NAME}"."{parent_table}"'

                null_count = destination.exec_driver_sql(
                    f'SELECT COUNT(*) FROM {child} '
                    f'WHERE "{child_key}" IS NULL'
                ).fetchone()[0]
                check(
                    null_count == 0,
                    f"{child_table}.{child_key} has no NULLs",
                    failures,
                )

                orphan_count = destination.exec_driver_sql(
                    f"""
                    SELECT COUNT(*)
                    FROM {child} AS child
                    LEFT JOIN {parent} AS parent
                        ON child."{child_key}" = parent."{parent_key}"
                    WHERE child."{child_key}" IS NOT NULL
                      AND parent."{parent_key}" IS NULL
                    """
                ).fetchone()[0]
                check(
                    orphan_count == 0,
                    f"relationship {child_table}.{child_key} -> "
                    f"{parent_table}.{parent_key} has no orphans",
                    failures,
                )

            amount_mismatches = destination.exec_driver_sql(
                f"""
                SELECT COUNT(*)
                FROM (
                    SELECT orders.order_id
                    FROM "{DATASET_NAME}"."orders" AS orders
                    LEFT JOIN "{DATASET_NAME}"."order_items" AS items
                        ON items.order_id = orders.order_id
                    GROUP BY orders.order_id, orders.total_amount
                    HAVING COALESCE(SUM(items.line_amount), 0)
                           <> orders.total_amount
                ) AS mismatched_orders
                """
            ).fetchone()[0]
            check(
                amount_mismatches == 0,
                "order totals match the sum of order item amounts",
                failures,
            )

        if failures:
            print(f"\nVerification failed: {len(failures)} check(s).")
            raise AssertionError("Data quality checks failed.")

        print("\nVerification passed.")
    finally:
        source_engine.dispose()
        destination_engine.dispose()
        

def main() -> None:
    parser = argparse.ArgumentParser(
        description="Phase 8 PostgreSQL to PostgreSQL pipeline"
    )
    parser.add_argument(
        "mode",
        choices=["full", "incremental", "backfill"],
        help="full, incremental, or backfill",
    )
    parser.add_argument(
        "--start",
        help="Backfill start, for example 2025-01-01T00:00:00Z",
    )
    parser.add_argument(
        "--end",
        help="Backfill end, for example 2025-01-06T00:00:00Z",
    )
    args = parser.parse_args()

    load_ecommerce(args.mode, args.start, args.end)
    verify_ecommerce()



if __name__ == "__main__":
    main()
