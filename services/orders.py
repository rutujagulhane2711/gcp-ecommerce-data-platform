"""The private simulated upstream, with generation-pinned pagination."""
import base64
import gzip
import hashlib
import hmac
import json
import os
import random
import time
from datetime import datetime, timedelta
from functools import lru_cache
from threading import Lock

from flask import Flask, jsonify, request

from services.common import ObjectStore, UTC, blocked_tokens, cloud_gates, iso, json_bytes, log, timestamp, token_for


class HardLimit:
    def __init__(self, database=None, now=time.time, capacity=5):
        self.database = database
        self.now = now
        self.capacity = capacity
        self.local = {}
        self.lock = Lock()

    def __call__(self, key):
        def next_state(previous):
            now = self.now()
            recent = [start for start in previous if now - start < 1]
            if len(recent) >= self.capacity:
                return False, recent
            return True, recent + [now]

        if self.database is None:
            with self.lock:
                ok, self.local[key] = next_state(self.local.get(key, []))
                return ok

        from google.cloud import firestore

        ref = self.database.collection("server_rate").document(key)

        @firestore.transactional
        def permit(transaction):
            state = ref.get(transaction=transaction).to_dict() or {}
            ok, starts = next_state(state.get("starts", []))
            if ok:
                transaction.set(ref, {"starts": starts})
            return ok

        return permit(self.database.transaction())


def encode_cursor(payload, key):
    body = json_bytes(payload)
    mac = hmac.new(key, body, hashlib.sha256).digest()
    return base64.urlsafe_b64encode(mac + body).decode().rstrip("=")


def decode_cursor(value, key):
    raw = base64.urlsafe_b64decode(value + "=" * (-len(value) % 4))
    body = raw[32:]
    if not hmac.compare_digest(raw[:32], hmac.new(key, body, hashlib.sha256).digest()):
        raise ValueError("Invalid page token")
    return json.loads(body)


class OrderFiles:
    def __init__(self, source):
        self.source = source

    def snapshot(self, start, end):
        day = start.date()
        files = []
        while day <= (end - timedelta(microseconds=1)).date():
            prefix = f"source/orders/date={day}/"
            if isinstance(self.source, ObjectStore):
                files.extend([blob.name, str(blob.generation)]
                             for blob in self.source.bucket.list_blobs(prefix=prefix)
                             if blob.name.endswith(".jsonl.gz"))
            else:
                files.extend([key, "local"] for key in self.source.names(prefix)
                             if key.endswith(".jsonl.gz"))
            day += timedelta(days=1)
        return sorted(files)

    @lru_cache(maxsize=8)
    def records(self, files, start, end):
        result = []
        for path, generation in files:
            if isinstance(self.source, ObjectStore):
                data = self.source.bucket.blob(path, generation=int(generation)).download_as_bytes()
            else:
                data = self.source.get(path)
            for line in gzip.decompress(data).splitlines():
                order = json.loads(line)
                if start <= iso(timestamp(order["updated_at"])) < end:
                    result.append(order)
        return sorted(result, key=lambda order: (order["updated_at"], order["order_id"],
                                                 json.dumps(order, sort_keys=True)))


def create_app(source, bearer, limiter, chaos=None, sleepy=time.sleep, blocked=lambda: set(), token_key=None):
    app = Flask(__name__)
    options = chaos or {}
    key = bearer.encode()
    key_id = hashlib.sha256(key).hexdigest()
    last_window = {}  # Local cache only. Signed cursor pins source object generations.
    window_lock = Lock()

    @app.get("/health")
    def health():
        return {"status": "ok"}

    @app.get("/v1/orders")
    def orders():
        run_id = request.headers.get("X-Run-Id", "external")[:120]

        def response(status, kind, headers=None):
            log("orders_request", run_id, status=status, kind=kind)
            return jsonify(error=kind), status, headers or {}

        if not hmac.compare_digest(request.headers.get("Authorization", "").encode(), b"Bearer " + key):
            return response(401, "unauthorized")
        if not limiter(key_id):
            return response(429, "hard_rate_limit", {"Retry-After": "1"})
        raw_token = request.args.get("page_token")
        try:
            start = timestamp(request.args["updated_after"])
            end = timestamp(request.args["updated_before"])
            size = int(request.args.get("page_size", "500"))
            if not (1 <= size <= 500 and start < end and end - start <= timedelta(days=14))                     or any(value.tzinfo is None for value in (start, end)):
                raise ValueError("Invalid window or page size")
            condition = [iso(start), iso(end), size]
            if raw_token:
                cursor = decode_cursor(raw_token, key)
                if cursor["bounds"] != condition or cursor["expires"] < time.time():
                    raise ValueError("Cursor no longer represents this window")
                files = cursor["files"]
                offset = cursor["offset"]
            else:
                cache_key = tuple(condition)
                with window_lock:
                    cached = last_window.get(cache_key)
                    if cached and cached[0] > time.monotonic():
                        files = cached[1]
                    else:
                        files = source.snapshot(start, end)
                        if len(last_window) >= 64:
                            last_window.clear()
                        last_window[cache_key] = (time.monotonic() + 4, files)
                offset = 0
        except (KeyError, ValueError, UnicodeError):
            return response(400, "invalid_window_or_page_token")
        rng = random.Random(f"{options.get('seed', 19)}:{run_id}:{offset}:{request.headers.get('X-Request-Attempt', '0')}")
        end_chaos = options.get("until")
        enabled = options.get("on", True) and (not end_chaos or datetime.now(UTC) < timestamp(end_chaos))
        if enabled:
            prob = rng.random()
            if prob < options.get("rate429", 0.10):
                return response(429, "simulated_429", {"Retry-After": "1"})
            if prob < options.get("rate429", 0.10) + options.get("rate5xx", 0.03):
                return response(rng.choice([500, 503]), "simulated_server_error")
            if rng.random() < options.get("slow", 0.002):
                sleepy(32)
        try:
            rows = source.records(tuple(tuple(entry) for entry in files), *condition[:2])
        except Exception as error:
            from google.api_core.exceptions import NotFound
            if isinstance(error, NotFound):
                return response(409, "source_snapshot_changed_restart_window")
            raise
        revoked = blocked()
        if revoked and token_key:
            rows = [row for row in rows if token_for(row["customer_id"], token_key) not in revoked]
        data = rows[offset:offset + size]
        next_offset = offset + size
        if data and offset and size > 1 and enabled:
            duplicate = random.Random(f"{options.get('seed', 19)}:{condition}:{offset}").random()
            if duplicate < options.get("duplicate", 0.04):
                data = [rows[offset - 1]] + data[:size - 1]
                next_offset -= 1
        next_page = None
        if next_offset < len(rows):
            next_page = encode_cursor(
                {"bounds": condition, "files": files, "offset": next_offset,
                 "expires": int(time.time()) + 7200}, key
            )
        log("orders_request", run_id, status=200, rows=len(data))
        return jsonify(data=data, next_page_token=next_page)

    return app


def cloud_app():
    database = cloud_gates()
    return create_app(
        OrderFiles(ObjectStore(os.environ["SOURCE_BUCKET"])), os.environ["ORDERS_TOKEN"],
        HardLimit(database),
        {"on": os.getenv("CHAOS_ON", "true") == "true", "seed": int(os.getenv("CHAOS_SEED", "19")),
         "rate429": float(os.getenv("CHAOS_429", "0.10")),
         "rate5xx": float(os.getenv("CHAOS_5XX", "0.03")),
         "slow": float(os.getenv("CHAOS_SLOW", "0.002")),
         "duplicate": float(os.getenv("CHAOS_DUPLICATE", "0.04")), "until": os.getenv("CHAOS_UNTIL")},
        blocked=lambda: blocked_tokens(database), token_key=os.environ["TOKEN_KEY"].encode(),
    )
