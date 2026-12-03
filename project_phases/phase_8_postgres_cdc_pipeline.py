"""PostgreSQL logical-replication CDC pipeline.

The generated ``pg_replication`` verified source must be initialized first:

    dlt init pg_replication postgres

The source is the PostgreSQL database configured under ``sources.pg_replication``.
The destination is the PostgreSQL database configured under
``destination.postgres``.
"""

import argparse
from pathlib import Path

import dlt
from pg_replication import (
    init_replication,
    replication_resource,
    replication_slot_exists,
)
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL


PROJECT_ROOT = Path(__file__).resolve().parent.parent
PIPELINES_DIR = PROJECT_ROOT / "project_phases" / ".dlt" / "pipelines"

SOURCE_SCHEMA = "ecommerce"
TARGET_SCHEMA = "ecommerce_cdc_data"
TABLE_NAMES = ["customers", "products", "orders", "order_items"]
SLOT_NAME = "phase_8_ecommerce_cdc_slot"
PUBLICATION_NAME = "phase_8_ecommerce_cdc_publication"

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


def build_pipeline() -> dlt.Pipeline:
    return dlt.pipeline(
        pipeline_name="phase_8_postgres_cdc",
        destination="postgres",
        dataset_name=TARGET_SCHEMA,
        pipelines_dir=str(PIPELINES_DIR),
    )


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


def load_initial_snapshot() -> None:
    if replication_slot_exists(SLOT_NAME):
        raise RuntimeError(
            f"Replication slot '{SLOT_NAME}' already exists. "
            "Use 'replicate' instead of running the initial snapshot again."
        )

    snapshot = init_replication(
        slot_name=SLOT_NAME,
        pub_name=PUBLICATION_NAME,
        schema_name=SOURCE_SCHEMA,
        table_names=TABLE_NAMES,
        initial_snapshot="direct",
        backend="sqlalchemy",
    )

    pipeline = build_pipeline()
    print("Running CDC initial snapshot...")
    print(pipeline.run(snapshot))

    # Capture changes committed while the initial snapshot was running.
    print("Reading changes committed after the initial snapshot...")
    print(
        pipeline.run(
            replication_resource(
                SLOT_NAME,
                PUBLICATION_NAME,
                backend="sqlalchemy",
            )
        )
    )


def replicate_changes() -> None:
    if not replication_slot_exists(SLOT_NAME):
        raise RuntimeError(
            f"Replication slot '{SLOT_NAME}' does not exist. "
            "Run the 'initial' command first."
        )

    pipeline = build_pipeline()
    print("Running CDC replication...")
    print(
        pipeline.run(
            replication_resource(
                SLOT_NAME,
                PUBLICATION_NAME,
                backend="sqlalchemy",
            )
        )
    )


def check(condition: bool, message: str, failures: list[str]) -> None:
    status = "PASS" if condition else "FAIL"
    print(f"[{status}] {message}")
    if not condition:
        failures.append(message)


def verify_target() -> None:
    source_engine = build_engine("sources.sql_database.credentials")
    target_engine = build_engine("destination.postgres.credentials")
    failures: list[str] = []

    try:
        with source_engine.connect() as source:
            source_counts = {
                table: source.execute(
                    text(f'SELECT COUNT(*) FROM "{SOURCE_SCHEMA}"."{table}"')
                ).scalar_one()
                for table in TABLE_NAMES
            }

        with target_engine.connect() as target:
            target_tables = {
                row[0]
                for row in target.execute(
                    text(
                        """
                        SELECT table_name
                        FROM information_schema.tables
                        WHERE table_schema = :schema
                          AND table_type = 'BASE TABLE'
                        """
                    ),
                    {"schema": TARGET_SCHEMA},
                ).fetchall()
            }

            print(f"\nCDC checks for target schema '{TARGET_SCHEMA}':")

            for table in TABLE_NAMES:
                qualified = f'"{TARGET_SCHEMA}"."{table}"'
                primary_key = PRIMARY_KEYS[table]
                check(table in target_tables, f"table exists: {table}", failures)
                if table not in target_tables:
                    continue

                target_count = target.execute(
                    text(f"SELECT COUNT(*) FROM {qualified}")
                ).scalar_one()
                check(
                    source_counts[table] == target_count,
                    f"{table} count matches source={source_counts[table]} "
                    f"target={target_count}",
                    failures,
                )

                null_count = target.execute(
                    text(
                        f'SELECT COUNT(*) FROM {qualified} '
                        f'WHERE "{primary_key}" IS NULL'
                    )
                ).scalar_one()
                check(
                    null_count == 0,
                    f"{table}.{primary_key} has no NULLs",
                    failures,
                )

                duplicate_count = target.execute(
                    text(
                        f"""
                        SELECT COUNT(*)
                        FROM (
                            SELECT "{primary_key}"
                            FROM {qualified}
                            GROUP BY "{primary_key}"
                            HAVING COUNT(*) > 1
                        ) AS duplicate_keys
                        """
                    )
                ).scalar_one()
                check(
                    duplicate_count == 0,
                    f"{table}.{primary_key} has no duplicates",
                    failures,
                )

            for child_table, child_key, parent_table, parent_key in FOREIGN_KEYS:
                child = f'"{TARGET_SCHEMA}"."{child_table}"'
                parent = f'"{TARGET_SCHEMA}"."{parent_table}"'
                orphan_count = target.execute(
                    text(
                        f"""
                        SELECT COUNT(*)
                        FROM {child} AS child
                        LEFT JOIN {parent} AS parent
                            ON child."{child_key}" = parent."{parent_key}"
                        WHERE child."{child_key}" IS NULL
                           OR parent."{parent_key}" IS NULL
                        """
                    )
                ).scalar_one()
                check(
                    orphan_count == 0,
                    f"relationship {child_table}.{child_key} -> "
                    f"{parent_table}.{parent_key} has no missing parents",
                    failures,
                )

        if failures:
            raise AssertionError(
                f"CDC verification failed: {len(failures)} check(s)."
            )
        print("CDC verification passed.")
    finally:
        source_engine.dispose()
        target_engine.dispose()


def main() -> None:
    parser = argparse.ArgumentParser(description="Phase 8 PostgreSQL CDC pipeline")
    parser.add_argument("mode", choices=["initial", "replicate"])
    args = parser.parse_args()

    if args.mode == "initial":
        load_initial_snapshot()
    else:
        replicate_changes()

    verify_target()


if __name__ == "__main__":
    main()
