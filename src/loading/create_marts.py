
from pathlib import Path

from src.loading.clickhouse_client import get_clickhouse_client


PROJECT_ROOT = Path(__file__).resolve().parents[2]
SQL_FILE = PROJECT_ROOT / "sql/clickhouse/marts/01_sales_marts.sql"

EXPECTED_VIEWS = [
    "mart_daily_sales",
    "mart_monthly_sales",
    "mart_product_sales",
    "mart_customer_sales",
    "mart_country_sales",
    "mart_cancellations",
    "mart_data_quality",
]


def main():
    client = get_clickhouse_client()

    try:
        sql = SQL_FILE.read_text(encoding="utf-8")

        statements = [
            statement.strip()
            for statement in sql.split(";")
            if statement.strip()
        ]

        print("Creating analytical views...")

        for statement in statements:
            client.command(statement)

        print(f"\nCreated {len(statements)} SQL views.")

        print("\nValidating views...")

        for view_name in EXPECTED_VIEWS:
            result = client.query(
                f"SELECT count() FROM {view_name}"
            ).result_rows[0][0]

            print(f"{view_name}: {result:,} rows")

        print("\nMonthly sales preview:")
        result = client.query("""
            SELECT *
            FROM mart_monthly_sales
            ORDER BY sales_month
            LIMIT 10
        """)

        for row in result.result_rows:
            print(row)

        print("\nTop 10 products by sales:")
        result = client.query("""
            SELECT
                stock_code,
                product_description,
                units_sold,
                sales_amount
            FROM mart_product_sales
            ORDER BY sales_amount DESC
            LIMIT 10
        """)

        for row in result.result_rows:
            print(row)

        print("\nData quality summary:")
        result = client.query("""
            SELECT *
            FROM mart_data_quality
            ORDER BY total_rows DESC
        """)

        for row in result.result_rows:
            print(row)

        print("\nSUCCESS: Analytical views created and queried.")

    finally:
        client.close()


if __name__ == "__main__":
    main()
