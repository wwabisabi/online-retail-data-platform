
from pathlib import Path

from src.loading.clickhouse_client import get_clickhouse_client


PROJECT_ROOT = Path(__file__).resolve().parents[2]
SQL_FILE = PROJECT_ROOT / "sql/clickhouse/marts/01_sales_marts.sql"


EXPECTED_VIEWS = [
    "mart_daily_sales",
    "mart_monthly_sales",
    "mart_product_sales",
    "mart_customer_activity",
    "mart_customer_metrics",
    "mart_country_sales",
    "mart_cancellations",
    "mart_top_products",
    "mart_data_quality",
]


def execute_sql_file(client):
    sql = SQL_FILE.read_text(encoding="utf-8")

    statements = [
        statement.strip()
        for statement in sql.split(";")
        if statement.strip()
    ]

    print("Creating analytical views...")

    for index, statement in enumerate(statements, start=1):
        client.command(statement)
        print(f"Executed statement {index}/{len(statements)}")

    print(f"\nExecuted {len(statements)} SQL statements.")


def validate_views(client):
    print("\nValidating analytical views...")

    for view_name in EXPECTED_VIEWS:
        result = client.query(
            f"SELECT count() FROM {view_name}"
        )

        row_count = result.result_rows[0][0]

        print(f"{view_name}: {row_count:,} rows")


def show_monthly_sales(client):
    print("\n=== MONTHLY SALES ===")

    result = client.query("""
        SELECT *
        FROM mart_monthly_sales
        ORDER BY sales_month
        LIMIT 10
    """)

    for row in result.result_rows:
        print(row)


def show_top_products(client):
    print("\n=== TOP 10 PRODUCTS BY UNITS SOLD ===")

    result = client.query("""
        SELECT
            stock_code,
            product_description,
            units_sold,
            sales_amount,
            units_sold_rank,
            sales_amount_rank
        FROM mart_top_products
        ORDER BY units_sold_rank, stock_code
        LIMIT 10
    """)

    for row in result.result_rows:
        print(row)


def show_cancellations(client):
    print("\n=== CANCELLATIONS SUMMARY ===")

    result = client.query("""
        SELECT
            sum(cancelled_lines),
            uniqExact(country),
            sum(cancelled_invoice_count),
            sum(net_cancelled_units),
            sum(gross_cancelled_units),
            sum(net_cancellation_amount),
            sum(gross_cancellation_amount)
        FROM mart_cancellations
    """)

    for row in result.result_rows:
        print(row)


def show_data_quality(client):
    print("\n=== DATA QUALITY SUMMARY ===")

    result = client.query("""
        SELECT *
        FROM mart_data_quality
        ORDER BY total_rows DESC
    """)

    for row in result.result_rows:
        print(row)


def main():
    client = get_clickhouse_client()

    try:
        execute_sql_file(client)
        validate_views(client)

        show_monthly_sales(client)
        show_top_products(client)
        show_cancellations(client)
        show_data_quality(client)

        print("\nSUCCESS: Analytical views created and queried.")

    finally:
        client.close()


if __name__ == "__main__":
    main()
