
from pathlib import Path

import pyarrow as pa
import pyarrow.dataset as ds

from src.loading.clickhouse_client import get_clickhouse_client


PROJECT_ROOT = Path(__file__).resolve().parents[2]

PARQUET_ROOT = PROJECT_ROOT / "data/processed/star_schema"
DDL_FILE = PROJECT_ROOT / "sql/clickhouse/01_create_tables.sql"

BATCH_SIZE = 50_000

TABLES = {
    "dim_customers": {
        "columns": ["customer_id"],
        "expected_rows": 5_942,
    },
    "dim_products": {
        "columns": ["stock_code", "product_description"],
        "expected_rows": 5_305,
    },
    "dim_country": {
        "columns": ["country"],
        "expected_rows": 43,
    },
    "dim_date": {
        "columns": [
            "date_key",
            "date",
            "year",
            "quarter",
            "month",
            "month_name",
            "day",
            "day_of_week",
            "day_name",
            "is_weekend",
        ],
        "expected_rows": 604,
    },
    "fact_transactions": {
        "columns": [
            "fact_line_id",
            "invoice_id",
            "stock_code",
            "customer_id",
            "country",
            "date_key",
            "invoice_date",
            "invoice_timestamp",
            "quantity",
            "unit_price",
            "line_amount",
            "source_description",
            "record_type",
            "is_cancelled_invoice",
            "is_negative_quantity",
            "is_zero_price",
            "is_negative_price",
            "is_missing_customer_id",
            "is_missing_description",
            "invoice_year",
            "invoice_month",
            "invoice_day",
            "invoice_hour",
            "invoice_weekday",
            "is_weekend",
            "source_sheet",
            "source_row",
        ],
        "expected_rows": 1_044_848,
    },
}


def create_tables(client):
    sql = DDL_FILE.read_text(encoding="utf-8")

    statements = [
        statement.strip()
        for statement in sql.split(";")
        if statement.strip()
    ]

    for statement in statements:
        client.command(statement)

    print("ClickHouse tables created or already exist.")


def truncate_tables(client):
    # Clear all tables before a full reload.
    # Dimensions are cleared before the fact table.
    for table_name in TABLES:
        client.command(f"TRUNCATE TABLE {table_name}")

    print("Existing table data truncated.")


def load_parquet_table(client, table_name, config):
    parquet_path = PARQUET_ROOT / table_name

    if not parquet_path.exists():
        raise FileNotFoundError(
            f"Parquet directory not found: {parquet_path}"
        )

    dataset = ds.dataset(str(parquet_path), format="parquet")
    columns = config["columns"]

    loaded_rows = 0

    for batch in dataset.to_batches(
        columns=columns,
        batch_size=BATCH_SIZE,
    ):
        arrow_table = pa.Table.from_batches([batch])

        client.insert_arrow(
            table_name,
            arrow_table,
        )

        loaded_rows += batch.num_rows

        print(
            f"{table_name}: "
            f"{loaded_rows:,} rows loaded",
            end="\r",
        )

    print()

    actual_rows = client.query(
        f"SELECT count() FROM {table_name}"
    ).result_rows[0][0]

    expected_rows = config["expected_rows"]

    if actual_rows != expected_rows:
        raise ValueError(
            f"{table_name}: expected {expected_rows:,} rows, "
            f"found {actual_rows:,}"
        )

    print(
        f"{table_name}: {actual_rows:,} rows — validated"
    )



def validate_unique_key(client, table_name, key):
    query = f"""
        SELECT count()
        FROM (
            SELECT {key}
            FROM {table_name}
            GROUP BY {key}
            HAVING count() > 1
        )
    """

    duplicates = client.query(query).result_rows[0][0]

    if duplicates:
        raise ValueError(
            f"{table_name}: {duplicates:,} duplicate keys in {key}"
        )

    print(f"{table_name}.{key}: unique — validated")



def validate_foreign_key(
    client,
    fact_key,
    dimension_table,
    dimension_key,
    allow_null=False,
):
    null_condition = (
        f"AND {fact_key} IS NOT NULL"
        if allow_null
        else ""
    )

    query = f"""
        SELECT count()
        FROM fact_transactions
        WHERE {fact_key} NOT IN (
            SELECT {dimension_key}
            FROM {dimension_table}
        )
        {null_condition}
    """

    unmatched = client.query(query).result_rows[0][0]

    if unmatched:
        raise ValueError(
            f"fact_transactions -> {dimension_table}: "
            f"{unmatched:,} unmatched keys"
        )

    print(
        f"fact_transactions.{fact_key} -> "
        f"{dimension_table}.{dimension_key}: validated"
    )



def validate_star_schema(client):
    print("\nChecking unique keys...")

    validate_unique_key(
        client, "fact_transactions", "fact_line_id"
    )
    validate_unique_key(
        client, "dim_customers", "customer_id"
    )
    validate_unique_key(
        client, "dim_products", "stock_code"
    )
    validate_unique_key(
        client, "dim_country", "country"
    )
    validate_unique_key(
        client, "dim_date", "date_key"
    )

    print("\nChecking foreign keys...")

    validate_foreign_key(
        client,
        "customer_id",
        "dim_customers",
        "customer_id",
        allow_null=True,
    )
    validate_foreign_key(
        client,
        "stock_code",
        "dim_products",
        "stock_code",
    )
    validate_foreign_key(
        client,
        "country",
        "dim_country",
        "country",
    )
    validate_foreign_key(
        client,
        "date_key",
        "dim_date",
        "date_key",
    )

    print("\nAll Star Schema integrity checks passed.")


def main():
    client = get_clickhouse_client()

    try:
        print("Creating ClickHouse tables...")
        create_tables(client)

        print("\nStarting full reload...")
        truncate_tables(client)

        for table_name, config in TABLES.items():
            print(f"\nLoading {table_name}...")
            load_parquet_table(
                client,
                table_name,
                config,
            )

        print("\nValidating Star Schema...")
        validate_star_schema(client)

        print("\nSUCCESS: All Star Schema tables loaded.")

    finally:
        client.close()


if __name__ == "__main__":
    main()
