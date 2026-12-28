"""Deterministic synthetic source history, file drops, and demo mutations."""
import argparse
import csv
import gzip
import hashlib
import io
import os
import random
from datetime import date, datetime, time, timedelta
from decimal import Decimal

from services.common import (ObjectStore, UTC, blocked_tokens, cloud_gates, iso, json_bytes, log,
                             timestamp, token_for)

CURRENCIES = ("USD", "EUR", "GBP", "INR")
REGIONS = ("US", "UK", "EU", "IN")
SEGMENTS = ("retail", "premium", "business")
STATUSES = ("completed", "completed", "completed", "placed", "cancelled")
COLUMNS = {
    "items": ["order_id", "item_id", "product_id", "quantity", "unit_price", "updated_at"],
    "customers": ["customer_id", "name", "email", "phone", "address", "region", "segment",
                  "marketing_consent", "updated_at"],
    "products": ["product_id", "product_name", "category", "list_price", "updated_at"],
}


def midnight(day):
    return datetime.combine(day, time.min, UTC)


def make_order(day, number, total, customer_count, live_hour=None):
    key = day.strftime("%Y%m%d")
    index = f"{number:05d}" if live_hour is None else f"L{live_hour:02d}{number:04d}"
    created = midnight(day) + timedelta(
        seconds=(number * 86380 / total if live_hour is None else live_hour * 3600 + number * 3590 / total)
    )
    day_seed = day.toordinal()
    status = STATUSES[(number + day_seed) % len(STATUSES)]
    customer = 0 if number % 20 == 0 else 1 + ((number * 79_019 + day_seed * 1297) % customer_count)
    return {"order_id": f"ORD-{key}-{index}", "customer_id": f"CUST-{customer:06d}",
            "order_status": status, "order_total": (1500 + (number * 313 + day_seed * 19) % 95000) / 100,
            "currency": CURRENCIES[(number + day_seed) % 4], "created_at": iso(created),
            "updated_at": iso(created + timedelta(seconds=5))}


def source_path(day, name):
    return f"source/orders/date={day}/{name}.jsonl.gz"


class Generator:
    def __init__(self, source, raw, base_date, *, order_count=1_000_000, customers=200_000,
                 products=5_000, blocked=frozenset(), token_key=b"local-fixture", seed=19):
        self.source = source
        self.raw = raw
        self.base_date = base_date
        self.order_count = order_count
        self.customers = customers
        self.products = products
        self.blocked = blocked
        self.key = token_key
        self.seed = seed
        self.demo_region = None
        self.demo_consent = 'Y'

    def keep(self, customer):
        return not self.blocked or token_for(customer, self.key) not in self.blocked

    def history_rows(self, day):
        offset = (day - self.base_date).days
        if not 0 <= offset < 60:
            return
        count = self.order_count // 60 + (offset < self.order_count % 60)
        for number in range(count):
            row = make_order(day, number, count, self.customers)
            if self.keep(row["customer_id"]):
                yield row

    def write_orders(self, day, batch, rows):
        path = source_path(day, batch)
        return self.source.put(path, gzip.compress(b"".join(json_bytes(row) + b"\n" for row in rows),
                                                  mtime=0), create=True)

    def history(self, start, end):
        for ordinal in range(start.toordinal(), end.toordinal()):
            day = date.fromordinal(ordinal)
            if not self.source.exists(source_path(day, "baseline")):
                self.write_orders(day, "baseline", self.history_rows(day))

    def live(self, start, end, number=300):
        cursor = start
        while cursor < end:
            hour = cursor.hour
            records = [make_order(cursor.date(), index, number, self.customers, hour)
                       for index in range(number)]
            old = cursor.date() - timedelta(days=20)
            baseline = list(self.history_rows(old))
            if baseline:
                for row in baseline[hour * 47:hour * 47 + 8]:
                    transition = {"completed": "refunded", "placed": "cancelled"}.get(row["order_status"])
                    if transition:
                        records.append(dict(row, order_status=transition,
                                            updated_at=iso(cursor + timedelta(minutes=20))))
            else:
                previous = cursor - timedelta(days=20)
                path = source_path(previous.date(), f"hour-{hour:02d}")
                if self.source.exists(path):
                    historical = gzip.decompress(self.source.get(path)).splitlines()
                    for raw in historical[:8]:
                        import json
                        row = json.loads(raw)
                        transition = {"completed": "refunded", "placed": "cancelled"}.get(row["order_status"])
                        if transition and timestamp(row["created_at"]).date() == old:
                            records.append(dict(row, order_status=transition,
                                                updated_at=iso(cursor + timedelta(minutes=20))))
            self.write_orders(cursor.date(), f"hour-{hour:02d}",
                              (row for row in records if self.keep(row["customer_id"])))
            cursor += timedelta(hours=1)

    def order_rows_for_items(self, day):
        import json

        seen = {}
        for path in self.source.names(f"source/orders/date={day}/"):
            if path.endswith(".jsonl.gz"):
                for line in gzip.decompress(self.source.get(path)).splitlines():
                    row = json.loads(line)
                    if timestamp(row["created_at"]).date() == day and self.keep(row["customer_id"]):
                        seen[row["order_id"]] = row
        return seen.values()

    def item_rows(self, day, revision):
        for i, order in enumerate(self.order_rows_for_items(day)):
            cents = int(Decimal(str(order["order_total"])) * 100)
            created = timestamp(order["created_at"])
            effective = created if revision == 0 else midnight(day + timedelta(days=5))
            if order["order_id"].endswith("-U1"):
                yield [order["order_id"], "I1", "PDEMO", 1, f"{cents // 100}.{cents % 100:02}", iso(effective)]
                continue
            first = cents // 2
            if revision and i % 50 == 0:
                first += 9
            for line, value in enumerate((first, cents - cents // 2), start=1):
                yield [order["order_id"], f"I{line}", f"P{1 + (i * 19 + line * 13) % self.products:05}",
                       1, f"{value // 100}.{value % 100:02}", iso(effective)]

    def customer_rows(self, day, additive):
        day_n = max(0, (day - self.base_date).days)
        for number in range(self.customers + 1):
            customer = f"CUST-{number:06d}"
            if not self.keep(customer):
                continue
            effective_changes = (day_n + (number * 17 % 200)) // 200
            consented = (number + effective_changes) % 4 != 0
            row = [customer, f"Synthetic Customer {number}", f"customer-{number}@example.invalid",
                   f"+1-202-555-01{number % 100:02d}", f"{number} Synthetic Example Avenue",
                   REGIONS[(number + effective_changes) % 4], SEGMENTS[number % 3],
                   "Y" if consented else "N", iso(midnight(day))]
            yield row + (["gold" if number % 5 == 0 else "standard"] if additive else [])
        if self.demo_region and self.keep("CUST-DEMO"):
            demo = ["CUST-DEMO", "Synthetic Demo Customer", "demo@example.invalid", "+1-202-555-0100",
                    "1 Synthetic Example Avenue", self.demo_region, "retail", self.demo_consent, iso(midnight(day))]
            yield demo + (["gold"] if additive else [])

    def product_rows(self, day):
        weeks = (day - self.base_date).days // 7
        for number in range(1, self.products + 1):
            shift = (number + weeks) // 19
            yield [f"P{number:05}", f"Synthetic Product {number}",
                   ("Home", "Office", "Sports")[(number + shift) % 3],
                   f"{10 + number % 300 + shift}.00", iso(midnight(day))]
        if self.demo_region:
            yield ["PDEMO", "Synthetic demo product", "Home", "25.00", iso(midnight(day))]

    def write_file(self, kind, day, revision=0, malformed=0, drift="none", run_id="source", items_ready=True):
        prefix = f"landing/{kind}/date={day}/rev={revision:03}"
        marker = f"{prefix}/_SUCCESS.json"
        if self.raw.exists(marker):
            return self.raw.read_json(marker)
        if kind == "items" and not items_ready:
            return None
        if kind == "fx":
            rates = dict(zip(CURRENCIES, ("1.00", "1.075", "1.269", "0.012")))
            data = b"".join(json_bytes({"rate_date": str(day), "currency": c, "rate_to_usd": rate}) + b"\n"
                            for c, rate in rates.items())
            columns, count, extension = ["rate_date", "currency", "rate_to_usd"], len(rates), "jsonl"
        else:
            columns = COLUMNS[kind].copy()
            if kind == "customers":
                additive = drift == "additive"
                rows = self.customer_rows(day, additive)
                if additive:
                    columns.append("loyalty_tier")
            elif kind == "items":
                rows = self.item_rows(day, revision)
                if drift == "breaking":
                    columns[columns.index("unit_price")] = "price"
            else:
                rows = self.product_rows(day)
            stream = io.StringIO(newline="")
            writer = csv.writer(stream, lineterminator="\n")
            writer.writerow(columns)
            rng = random.Random(f"{self.seed}:{day}:{revision}")
            count = 0
            for count, row in enumerate(rows, start=1):
                if kind == "items" and rng.random() < malformed:
                    if count % 3 == 0:
                        stream.write('BROKEN,"unfinished\n')
                        continue
                    if count % 3 == 1:
                        row[3] = "NaN"
                    else:
                        row = row[:3]
                writer.writerow(row)
            data, extension = stream.getvalue().encode(), "csv"
        path = f"{prefix}/data.{extension}"
        self.raw.put(path, data, create=True)
        # If a duplicate invocation reserved the object first, attest the object actually stored.
        data = self.raw.get(path)
        count = len(data.splitlines()) - (extension == "csv")
        result = {"source": kind, "date": str(day), "revision": revision, "columns": columns,
                  "path": path, "row_count": count, "sha256": hashlib.sha256(data).hexdigest(),
                  "run_id": run_id, "published_at": iso(datetime.now(UTC))}
        self.raw.write_json(marker, result, create=True)
        log("file_ready", run_id, source=kind, date=str(day), rows=count, revision=revision)
        return self.raw.read_json(marker)

    def tick(self, now, run_id):
        day = now.date() - timedelta(days=1)
        if now.hour >= 2:
            # Attempt the weekly catalog throughout Sunday to recover missed ticks.
            if now.weekday() == 6:
                self.write_file("products", now.date(), run_id=run_id)
            self.write_file("customers", day, drift=os.getenv("CUSTOMER_DRIFT", "none"), run_id=run_id)
            if os.getenv("MISSING_FX_DATE") != str(day):
                self.write_file("fx", day, run_id=run_id)
            rng = random.Random(f"{self.seed}:{day}")
            forced = os.getenv("LATE_DATE") == str(day)
            late_hours = int(os.getenv("LATE_HOURS", "5")) if forced else (
                rng.randint(1, 6) if rng.random() < float(os.getenv("LATE_RATE", "0.10")) else 0
            )
            self.write_file("items", day, malformed=float(os.getenv("MALFORMED_RATE", "0.0005")),
                            drift=os.getenv("ITEM_DRIFT", "none"), run_id=run_id,
                            items_ready=now.hour >= 2 + late_hours)
            corrected = day - timedelta(days=int(os.getenv("CORRECTION_LOOKBACK", "4")))
            if 1 <= (day - corrected).days <= 7 and self.raw.exists(
                f"landing/items/date={corrected}/rev=000/_SUCCESS.json"
            ):
                self.write_file("items", corrected, revision=1, run_id=run_id)

    def inject_order(self, order_id, customer_id, event_time, status):
        day = datetime.strptime(order_id.split("-")[1], "%Y%m%d").date()
        matches = [row for row in self.order_rows_for_items(day) if row["order_id"] == order_id]
        if matches:
            row = dict(matches[0], order_status=status, updated_at=iso(event_time))
        else:
            row = {"order_id": order_id, "customer_id": customer_id, "currency": "USD", "order_total": 25,
                   "order_status": status, "created_at": iso(midnight(day)), "updated_at": iso(event_time)}
        if self.keep(row["customer_id"]):
            self.write_orders(event_time.date(), f"demo-{order_id}-{event_time.strftime('%H%M%S')}", [row])


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=["tick", "history", "live", "file", "inject", "demo-pages"])
    parser.add_argument("--start")
    parser.add_argument("--end")
    parser.add_argument("--date", type=date.fromisoformat)
    parser.add_argument("--at")
    parser.add_argument("--source", choices=["customers", "products", "items", "fx"])
    parser.add_argument("--revision", type=int, default=0)
    parser.add_argument("--malformed", type=float, default=0)
    parser.add_argument("--drift", choices=["none", "additive", "breaking"], default="none")
    parser.add_argument("--run-id", default=os.getenv("CLOUD_RUN_EXECUTION", "source"))
    parser.add_argument("--order-id")
    parser.add_argument("--customer-id", default="CUST-DEMO")
    parser.add_argument("--status", choices=set(STATUSES) | {"refunded"}, default="completed")
    parser.add_argument("--historical-files", action="store_true")
    parser.add_argument("--demo-region", choices=REGIONS)
    parser.add_argument("--demo-consent", choices=["Y", "N"], default="Y")
    args = parser.parse_args()
    base = date.fromisoformat(os.environ["HISTORY_START"])
    generator = Generator(ObjectStore(os.environ["SOURCE_BUCKET"]), ObjectStore(os.environ["RAW_BUCKET"]), base,
                          blocked=blocked_tokens(cloud_gates()), token_key=os.environ["TOKEN_KEY"].encode(),
                          seed=int(os.getenv("CHAOS_SEED", "19")))
    generator.demo_region = args.demo_region
    generator.demo_consent = args.demo_consent
    if args.mode == "history":
        first = date.fromisoformat(args.start) if args.start else base
        last = date.fromisoformat(args.end) if args.end else base + timedelta(days=60)
        generator.history(first, last)
        if args.historical_files:
            generator.write_file("customers", first, run_id=args.run_id)
            generator.write_file("products", first, run_id=args.run_id)
            for index in range((last - first).days):
                day = first + timedelta(days=index)
                if day.weekday() == 6 and day != first:
                    generator.write_file("products", day, run_id=args.run_id)
                generator.write_file("items", day, run_id=args.run_id, malformed=0.0005)
                generator.write_file("fx", day, run_id=args.run_id)
    elif args.mode == "live":
        generator.live(timestamp(args.start), timestamp(args.end))
    elif args.mode == "file":
        generator.write_file(args.source, args.date, args.revision, args.malformed, args.drift, args.run_id)
    elif args.mode == "inject":
        generator.inject_order(args.order_id, args.customer_id, timestamp(args.at), args.status)
    elif args.mode == "demo-pages":
        start = timestamp(args.at)
        rows = (dict(make_order(start.date(), n, 37500, generator.customers),
                     order_id=f"ORD-{start.strftime('%Y%m%d')}-X{n:05d}",
                     created_at=iso(start), updated_at=iso(start + timedelta(microseconds=n)))
                for n in range(37500))
        generator.write_orders(start.date(), "demo-pages", rows)
    else:
        generator.tick(timestamp(args.at) if args.at else datetime.now(UTC), args.run_id)


if __name__ == "__main__":
    main()
