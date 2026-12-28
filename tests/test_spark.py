from datetime import date, datetime, timezone
from decimal import Decimal

import pytest
from pyspark.sql import Row, SparkSession

from spark.pipeline import latest, parse_row, reconcile, schema
from services.common import token_for


@pytest.fixture(scope="module")
def spark():
    session = SparkSession.builder.master("local[2]").appName("commerce-tests").config(
        "spark.sql.shuffle.partitions", "2"
    ).config("spark.ui.enabled", "false").getOrCreate()
    session.conf.set("spark.sql.session.timeZone", "UTC")
    yield session
    session.stop()


DAY = date(2026, 12, 1)
T1 = datetime(2026, 12, 1, 6, tzinfo=timezone.utc)
T2 = datetime(2026, 12, 1, 9, tzinfo=timezone.utc)
T3 = datetime(2026, 12, 1, 18, tzinfo=timezone.utc)
TOKEN = token_for("CUST-000000", b"fixture")
META = {"source_run_id": "fixture", "source_revision": 0, "record_hash": "a"}


def money(value):
    return Decimal(value).quantize(Decimal("0.0001"))


def order(number, at, updated, status="completed", currency="USD"):
    return dict(order_id=f"ORD-20261201-{number}", order_date=DAY, order_total=money(40),
                order_status=status, customer_token=TOKEN, currency=currency,
                created_at=at, updated_at=updated, **META)


def test_latest_order_and_point_in_time_enrichment(spark):
    orders = latest(spark.createDataFrame([
        order(1, T1, T1), order(1, T1, T2, "refunded"), order(2, T3, T3, currency="EUR"),
    ], schema("orders")), "orders")
    items = spark.createDataFrame([
        dict(order_id=f"ORD-20261201-{n}", order_date=DAY, item_id="I1", product_id="P01",
             quantity=2, unit_price=money(price), updated_at=T1, **META)
        for n, price in [(1, 20), (3, 15)]
    ], schema("items"))
    customers = spark.createDataFrame([
        dict(customer_token=TOKEN, effective_at=at, region=region, segment="retail",
             marketing_consent="N", loyalty_tier="gold", **META)
        for at, region in [(T1, "US"), (T2, "UK")]
    ], schema("customers"))
    products = spark.createDataFrame([
        dict(product_id="P01", effective_at=T1, product_name="Fixture", category="Home",
             list_price=money(20), **META)
    ], schema("products"))
    fx = spark.createDataFrame([dict(currency="USD", rate_date=DAY, rate_to_usd=Decimal("1.0"), **META)], schema("fx"))
    facts, lines = reconcile(orders, items, customers, products, fx, TOKEN, "local-demo")
    observed = {row.order_id[-1]: row for row in facts.collect()}
    assert observed["1"].order_status == "refunded"
    assert observed["1"].reconciliation == "matched"
    assert observed["1"].region_at_order == "US"
    assert observed["2"].region_at_order == "UK"
    assert observed["2"].revenue_usd is None
    assert observed["2"].reconciliation == "items_pending"
    assert observed["3"].reconciliation == "order_pending"
    assert {row.product_category for row in lines.collect()} == {"Home"}


def test_malformed_rows_are_classified_without_copying_the_payload():
    path = "gs://raw/item-fixture.csv"
    files = {path: {"run_id": "local", "columns": ["order_id", "item_id", "product_id", "quantity", "unit_price", "updated_at"],
                    "date": str(DAY)}}
    rules = {"format": "csv", "required": files[path]["columns"], "dq": {}}
    broken = parse_row(Row(path=path, value='ORD-20261201-00001,"broken'), "items", files, rules, b"k", set())
    good = parse_row(Row(path=path, value="ORD-20261201-00001,I1,P01,2,1.25,2026-12-01T06:00:00Z"),
                     "items", files, rules, b"k", set())
    assert broken == {"reason": "MALFORMED_VALUE", "path": path, "source_run_id": "local"}
    assert good["quantity"] == 2 and good["unit_price"] == money("1.25")
