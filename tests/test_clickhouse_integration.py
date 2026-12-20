
import pytest

from src.loading.clickhouse_client import get_clickhouse_client


EXPECTED_TABLES = {
    "dim_customers": 5_942,
    "dim_products": 5_304,
    "dim_country": 43,
    "dim_date": 604,
    "fact_transactions": 1_044_848,
}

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


@pytest.fixture(scope="module")
def clickhouse():
    client = get_clickhouse_client()

    try:
        client.query("SELECT 1")
        yield client
    finally:
        client.close()


@pytest.mark.parametrize(
    "table_name, expected_rows",
    EXPECTED_TABLES.items(),
)
def test_table_row_counts(clickhouse, table_name, expected_rows):
    actual_rows = clickhouse.query(
        f"SELECT count() FROM {table_name}"
    ).result_rows[0][0]

    assert actual_rows == expected_rows


@pytest.mark.parametrize(
    "table_name, key",
    [
        ("fact_transactions", "fact_line_id"),
        ("dim_customers", "customer_id"),
        ("dim_products", "stock_code"),
        ("dim_country", "country"),
        ("dim_date", "date_key"),
    ],
)
def test_table_keys_are_unique(clickhouse, table_name, key):
    duplicates = clickhouse.query(
        f"""
        SELECT count()
        FROM (
            SELECT {key}
            FROM {table_name}
            GROUP BY {key}
            HAVING count() > 1
        )
        """
    ).result_rows[0][0]

    assert duplicates == 0


@pytest.mark.parametrize(
    "fact_key, dimension, dimension_key, allow_null",
    [
        ("customer_id", "dim_customers", "customer_id", True),
        ("stock_code", "dim_products", "stock_code", False),
        ("country", "dim_country", "country", False),
        ("date_key", "dim_date", "date_key", False),
    ],
)
def test_foreign_keys_are_valid(
    clickhouse,
    fact_key,
    dimension,
    dimension_key,
    allow_null,
):
    null_condition = (
        f"AND {fact_key} IS NOT NULL"
        if allow_null
        else ""
    )

    unmatched = clickhouse.query(
        f"""
        SELECT count()
        FROM fact_transactions
        WHERE {fact_key} NOT IN (
            SELECT {dimension_key}
            FROM {dimension}
        )
        {null_condition}
        """
    ).result_rows[0][0]

    assert unmatched == 0


@pytest.mark.parametrize("view_name", EXPECTED_VIEWS)
def test_mart_views_exist_and_are_queryable(clickhouse, view_name):
    result = clickhouse.query(
        f"SELECT count() FROM {view_name}"
    )

    assert result.result_rows[0][0] >= 0


def test_all_expected_views_are_registered(clickhouse):
    result = clickhouse.query(
        """
        SELECT name
        FROM system.tables
        WHERE database = currentDatabase()
          AND engine = 'View'
        """
    )

    actual_views = {row[0] for row in result.result_rows}

    assert set(EXPECTED_VIEWS).issubset(actual_views)
