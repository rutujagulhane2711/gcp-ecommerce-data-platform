from datetime import datetime, timedelta, timezone
from email.utils import format_datetime

import pytest
import requests

from services.common import LocalStore, json_bytes
from services.extractor import OrdersClient, extract, logical_windows, retry_after
from services.orders import HardLimit


START = "2026-12-01T00:00:00Z"
END = "2026-12-02T00:00:00Z"


class FakeOrders:
    def page(self, params, capture):
        current = int(params.get("page_token", "0"))
        payload = {"data": [{"order_id": f"ORD-20261201-{current:05d}"}],
                   "next_page_token": str(current + 1) if current < 74 else None}
        capture(0, 200, json_bytes(payload))
        return payload


def test_kill_after_page_50_rerun_matches_clean(tmp_path):
    store = LocalStore(tmp_path / "interrupted")
    with pytest.raises(SystemExit):
        extract(FakeOrders(), store, START, END, "terminated", kill_after=50)
    assert len([key for key in store.names("orders/") if "/rows/" in key]) == 50
    assert not any(key.endswith("_SUCCESS.json") for key in store.names("orders/"))
    recovered = extract(FakeOrders(), store, START, END, "recovered")
    clean_store = LocalStore(tmp_path / "clean")
    clean = extract(FakeOrders(), clean_store, START, END, "clean")

    def rows(manifest, repo):
        return [repo.get(page["path"]) for page in manifest["pages"]]

    assert len(set(rows(recovered, store))) == recovered["row_count"] == 75
    assert rows(recovered, store) == rows(clean, clean_store)
    assert extract(FakeOrders(), store, START, END, "again") == recovered


def test_bounded_retry_after_and_backoff():
    now = datetime(2026, 12, 1, tzinfo=timezone.utc)
    replies = iter([(429, "3"), (503, ""), (429, format_datetime(now, usegmt=True)), (200, "")])

    class Session:
        def get(self, *args, **kwargs):
            status, header = next(replies)
            response = requests.Response()
            response.status_code = status
            response.headers["Retry-After"] = header
            response._content = b'{"data": [], "next_page_token": null}'
            return response

    sleeps, paced = [], []
    client = OrdersClient("https://orders.example", "fixture", lambda: paced.append(1), "test",
                          session=Session(), sleep=sleeps.append, random_fraction=lambda: 1, now=lambda: now)
    assert client.page({})["data"] == []
    assert sleeps == [3, 1, 2]
    assert len(paced) == 4


@pytest.mark.parametrize("status,expected", [(401, requests.HTTPError), (503, RuntimeError)])
def test_fails_cleanly_on_auth_and_retry_exhaustion(status, expected):
    calls = []

    class Session:
        def get(self, *args, **kwargs):
            calls.append(status)
            response = requests.Response()
            response.status_code = status
            return response

    client = OrdersClient("https://orders.example", "fixture", lambda: None, "test",
                          session=Session(), sleep=lambda _: None, attempts=3)
    with pytest.raises(expected):
        client.page({})
    assert len(calls) == (1 if status == 401 else 3)


def test_windows_are_nonoverlapping_and_exclusive():
    windows = list(logical_windows("2026-12-01T00:15:00+05:30", "2026-12-01T02:20:00+05:30"))
    assert len(windows) == 3
    assert windows[0][0] == "2026-11-30T18:45:00.000000Z"
    assert windows[0][1] == windows[1][0]
    assert windows[-1][-1] == "2026-11-30T20:50:00.000000Z"


def test_hard_limit_is_a_sliding_second():
    clock = [0.0]
    limiter = HardLimit(now=lambda: clock[0])
    assert all(limiter("token") for _ in range(5))
    clock[0] = 0.99
    assert not limiter("token")
    clock[0] = 1.01
    assert limiter("token")


def test_retry_after_http_date():
    now = datetime(2026, 12, 1, tzinfo=timezone.utc)
    future = format_datetime(now + timedelta(seconds=15), usegmt=True)
    past = format_datetime(now - timedelta(seconds=15), usegmt=True)
    assert retry_after(future, lambda: now) == 15
    assert retry_after(past, lambda: now) == 0
    assert retry_after("invalid", lambda: now) == 0
