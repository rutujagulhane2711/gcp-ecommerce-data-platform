"""Pull a half-open logical window and commit it only after its last page."""
import argparse
import hashlib
import json
import os
import random
import time
from datetime import datetime, timedelta
from email.utils import parsedate_to_datetime
from uuid import uuid4

import requests

from services.common import ObjectStore, UTC, cloud_gates, iso, log, timestamp

RETRYABLE = {408, 429, 500, 502, 503, 504}


def logical_windows(start, end, hours=1):
    if hours < 1:
        raise ValueError("Window size must be at least one hour")
    after, before = timestamp(start), timestamp(end)
    if after >= before:
        raise ValueError("Start must precede end")
    while after < before:
        next_boundary = min(after + timedelta(hours=hours), before)
        yield iso(after), iso(next_boundary)
        after = next_boundary


def retry_after(value, now):
    if not value:
        return 0
    try:
        return max(0, float(value))
    except ValueError:
        try:
            return max(0, (parsedate_to_datetime(value).timestamp() - now()).total_seconds())
        except (TypeError, ValueError, OverflowError):
            return 0


class SharedPacer:
    """Reserve a slot per bearer token across processes and parallel Airflow runs."""

    def __init__(self, database, key, interval=0.230):
        self.db = database
        self.ref = database.collection("client_rate").document(key)
        self.interval = interval

    def __call__(self):
        from google.cloud import firestore

        @firestore.transactional
        def reserve(transaction):
            state = self.ref.get(transaction=transaction).to_dict() or {}
            now = time.time()
            when = max(now, state.get("next", now))
            transaction.set(self.ref, {"next": when + self.interval})
            return when

        time.sleep(max(0, reserve(self.db.transaction()) - time.time()))


class OrdersClient:
    def __init__(self, url, bearer, pace, run_id, *, session=None, sleep=time.sleep,
                 random_fraction=random.random, now=lambda: datetime.now(UTC),
                 auth=lambda: {}, attempts=7):
        self.url = url.rstrip("/") + "/v1/orders"
        self.headers = {"Authorization": f"Bearer {bearer}", "X-Run-Id": run_id}
        self.session = session or requests.Session()
        self.pace = pace
        self.sleep = sleep
        self.random = random_fraction
        self.now = now
        self.auth = auth
        self.attempts = attempts
        self.run_id = run_id

    def page(self, params, on_response=lambda attempt, status, data: None):
        for attempt in range(self.attempts):
            self.pace()
            status = 0
            retry_wait = 0
            try:
                response = self.session.get(
                    self.url, headers={**self.headers, **self.auth(), "X-Request-Attempt": str(attempt)}, params=params, timeout=(5, 35)
                )
                status = response.status_code
                body = response.content
                on_response(attempt, status, body)
                if status == 200:
                    payload = json.loads(body)
                    if not isinstance(payload["data"], list) or not (
                        payload["next_page_token"] is None or isinstance(payload["next_page_token"], str)
                    ):
                        raise ValueError("Response does not meet the orders contract")
                    return payload
                if status not in RETRYABLE:
                    response.raise_for_status()
                    raise ValueError(f"Unexpected HTTP status {status}")
                retry_wait = retry_after(response.headers.get("Retry-After"), self.now)
            except (requests.Timeout, requests.ConnectionError):
                pass
            if attempt + 1 == self.attempts:
                raise RuntimeError(f"Orders API retry budget exhausted (last status {status})")
            if retry_wait > 60:
                raise RuntimeError("Retry-After exceeds run retry budget")
            delay = max(retry_wait, min(16, 0.5 * 2 ** attempt) * (0.5 + self.random() / 2))
            log("extract_retry", self.run_id, status=status, attempt=attempt + 1, delay=delay)
            self.sleep(delay)
        raise AssertionError("Unreachable")


def extract(client, store, start, end, run_id, page_size=500, kill_after=0, refresh=False):
    start, end = iso(timestamp(start)), iso(timestamp(end))
    if start >= end:
        raise ValueError("Invalid half-open window")
    key = f"orders/windows/{start[:10]}/{hashlib.sha256((start + end).encode()).hexdigest()[:24]}"
    marker = f"{key}/_SUCCESS.json"
    if not refresh and store.exists(marker):
        return store.read_json(marker)
    attempt = f"{key}/attempts/{uuid4().hex}"
    params = {"updated_after": start, "updated_before": end, "page_size": page_size}
    pages = []
    seen = set()
    while True:
        page_no = len(pages) + 1
        response_path = f"{attempt}/responses/{page_no:05d}.json"
        def archive(request_attempt, status, data):
            if status == 200:
                store.put(response_path, data, create=True)
            else:
                store.put(f"{attempt}/failures/{page_no:05d}-{request_attempt}-{status}.json",
                          data, create=True)

        payload = client.page(params, archive)
        # Keep exact successful response bytes, and materialize the page as Spark-readable NDJSON.
        row_path = f"{attempt}/rows/{page_no:05d}.jsonl"
        rows = payload["data"]
        store.put(row_path, b"".join(json.dumps(row, separators=(",", ":")).encode() + b"\n"
                                    for row in rows), create=True)
        pages.append({"path": row_path, "response": response_path, "rows": len(rows)})
        log("extract_page", run_id, page=page_no, rows=len(rows))
        if kill_after and page_no == kill_after:
            log("extract_terminated", run_id, severity="ERROR", page=page_no)
            raise SystemExit(137)
        cursor = payload["next_page_token"]
        if not cursor:
            break
        if cursor in seen or page_no >= 100_000:
            raise ValueError("Pagination cursor loop or page count exceeded")
        seen.add(cursor)
        params["page_token"] = cursor
    manifest = {
        "run_id": run_id, "start": start, "end": end, "pages": pages, "attempt": attempt,
        "row_count": sum(page["rows"] for page in pages),
        "published_at": iso(datetime.now(UTC)),
    }
    store.write_json(f"{attempt}/manifest.json", manifest, create=True)
    if refresh:
        # Refresh is for late-arriving upstream records. Old committed attempts remain auditable.
        store.write_json(marker, manifest)
    elif not store.write_json(marker, manifest, create=True):
        return store.read_json(marker)
    log("extract_committed", run_id, window_start=start, window_end=end, pages=len(pages),
        rows=manifest["row_count"])
    return manifest


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--start", required=True)
    parser.add_argument("--end", required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--page-size", type=int, default=500)
    parser.add_argument("--kill-after", type=int, default=0)
    parser.add_argument("--refresh", action="store_true")
    args = parser.parse_args()
    from google.auth.transport.requests import Request
    from google.oauth2 import id_token

    url = os.environ["ORDERS_URL"]
    secret = os.environ["ORDERS_TOKEN"]
    from google.cloud import firestore

    database = cloud_gates()
    credential = id_token.fetch_id_token(Request(), url)
    window = (iso(timestamp(args.start)), iso(timestamp(args.end)))
    lock_key = hashlib.sha256("".join(window).encode()).hexdigest()
    lock = database.collection("extract_locks").document(lock_key)
    holder = uuid4().hex

    @firestore.transactional
    def claim(transaction):
        snapshot = lock.get(transaction=transaction).to_dict() or {}
        now = datetime.now(UTC)
        if snapshot.get("expires_at", now) > now:
            return False
        transaction.set(lock, {"holder": holder, "expires_at": now + timedelta(minutes=41)})
        return True

    if not claim(database.transaction()):
        log("window_busy", args.run_id, start=window[0], end=window[1])
        raise SystemExit("Another extraction owns this window")

    client = OrdersClient(url, secret,
                          SharedPacer(database, hashlib.sha256(secret.encode()).hexdigest()),
                          args.run_id,
                          auth=lambda: {"X-Serverless-Authorization": f"Bearer {credential}"})
    try:
        extract(client, ObjectStore(os.environ["RAW_BUCKET"]), args.start, args.end, args.run_id,
                args.page_size, args.kill_after, args.refresh)
    except (Exception, SystemExit) as error:
        log("extract_failed", args.run_id, severity="ERROR", kind=type(error).__name__)
        raise
    finally:
        @firestore.transactional
        def unlock(transaction):
            if (lock.get(transaction=transaction).to_dict() or {}).get("holder") == holder:
                transaction.delete(lock)
        unlock(database.transaction())


if __name__ == "__main__":
    main()
