from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pytest
import yaml

from services.common import LocalStore
from services.generator import Generator
from services.orders import HardLimit, OrderFiles, create_app
from services.privacy import filter_csv
from services.warehouse import partition_coverage, valid_file


def test_source_pagination_and_invalid_token(tmp_path):
    store = LocalStore(tmp_path)
    day = date(2026, 12, 1)
    fixture = Generator(store, store, day, order_count=600, customers=20, products=5)
    fixture.history(day, day + timedelta(days=2))
    api = create_app(OrderFiles(store), "fixture", HardLimit(), {"on": False}).test_client()
    url = "/v1/orders?updated_after=2026-12-01T00:00:00Z&updated_before=2026-12-02T00:00:00Z&page_size=5"
    assert api.get(url).status_code == 401
    headers = {"Authorization": "Bearer fixture"}
    first = api.get(url, headers=headers).get_json()
    second = api.get(url + "&page_token=" + first["next_page_token"], headers=headers).get_json()
    assert first["next_page_token"]
    assert len(first["data"]) == len(second["data"]) == 5
    assert {row["order_id"] for row in first["data"]}.isdisjoint(row["order_id"] for row in second["data"])


def test_schema_drift_and_marker_validation(tmp_path):
    store = LocalStore(tmp_path)
    day = date(2026, 12, 1)
    fixture = Generator(store, store, day, order_count=600, customers=20, products=5)
    fixture.history(day, day + timedelta(days=1))
    customers = fixture.write_file("customers", day, drift="additive")
    items = fixture.write_file("items", day, drift="breaking")
    contracts = Path("contracts")
    assert "loyalty_tier" in valid_file(yaml.safe_load((contracts / "customers.yaml").read_text()),
                                      customers, store.get(customers["path"]))
    with pytest.raises(ValueError, match=r"items .*missing=\['unit_price'\].*unexpected=\['price'\]"):
        valid_file(yaml.safe_load((contracts / "items.yaml").read_text()), items, store.get(items["path"]))
    with pytest.raises(ValueError, match="checksum mismatch"):
        valid_file(yaml.safe_load((contracts / "customers.yaml").read_text()), customers, b"wrong")


def test_coverage_requires_all_intervals():
    day = date(2026, 12, 1)
    beginning = datetime(2026, 12, 1, tzinfo=timezone.utc)
    ranges = [(beginning + timedelta(hours=i), beginning + timedelta(hours=i+1)) for i in range(24)]
    assert partition_coverage(ranges, day)
    assert not partition_coverage(ranges[:5] + ranges[6:], day)
    assert partition_coverage([(beginning, beginning + timedelta(days=4))], day)


def test_privacy_removes_a_malformed_line_when_its_leading_order_key_survives():
    blob = b'order_id,item_id\nORD-20261201-00001,"broken\nORD-20261201-00002,1\n'
    replacement, count = filter_csv(blob, "CUST-REMOVE", {"ORD-20261201-00001"})
    assert count == 1
    assert replacement == b"order_id,item_id\nORD-20261201-00002,1\n"
