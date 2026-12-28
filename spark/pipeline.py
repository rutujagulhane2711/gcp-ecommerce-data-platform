"""Explicit raw parsing, deterministic CDC, temporal joins and reconciliation."""
import csv
import hashlib
import json
from datetime import date, datetime
from decimal import Decimal, InvalidOperation

from pyspark.sql import Window, functions as F, types as T

from services.common import CUSTOMER, ORDER_DAY, PRODUCT, timestamp, token_for

MONEY = T.DecimalType(22, 4)
RATE = T.DecimalType(16, 8)
STR, INT, TIME, DAY = T.StringType(), T.LongType(), T.TimestampType(), T.DateType()

FIELDS = {
    "orders": {"order_id": STR, "customer_token": STR, "order_status": STR, "order_total": MONEY,
               "currency": STR, "created_at": TIME, "updated_at": TIME, "order_date": DAY},
    "items": {"order_id": STR, "item_id": STR, "product_id": STR, "quantity": INT, "unit_price": MONEY,
              "updated_at": TIME, "order_date": DAY},
    "customers": {"customer_token": STR, "region": STR, "segment": STR, "marketing_consent": STR,
                  "loyalty_tier": STR, "effective_at": TIME},
    "products": {"product_id": STR, "product_name": STR, "category": STR, "list_price": MONEY,
                 "effective_at": TIME},
    "fx": {"rate_date": DAY, "currency": STR, "rate_to_usd": RATE},
    "people": {"customer_token": STR, "customer_id": STR, "name": STR, "email": STR, "phone": STR,
               "address": STR, "effective_at": TIME},
    "fact_orders": {"order_id": STR, "order_date": DAY, "customer_token": STR, "order_status": STR,
                    "currency": STR, "order_total": MONEY, "revenue_usd": MONEY, "item_total": MONEY,
                    "reconciliation": STR, "region_at_order": STR, "segment_at_order": STR,
                    "created_at": TIME, "order_source_run": STR, "fx_source_run": STR,
                    "customer_source_run": STR, "run_id": STR},
    "fact_items": {"order_id": STR, "item_id": STR, "order_date": DAY, "product_id": STR,
                   "customer_token": STR, "order_status": STR, "quantity": INT, "line_total": MONEY,
                   "line_usd": MONEY, "product_category": STR, "item_source_run": STR,
                   "product_source_run": STR, "run_id": STR},
}

KEYS = {
    "orders": ("order_id",), "items": ("order_id", "item_id"), "customers": ("customer_token", "effective_at"),
    "products": ("product_id", "effective_at"), "fx": ("rate_date", "currency"), "people": ("customer_token",),
}
META = {"source_run_id": STR, "source_revision": INT, "record_hash": STR}
PII = ("customer_id", "name", "email", "phone", "address")
HOT_CUSTOMER = "CUST-000000"


def schema(name, parsed=False):
    fields = dict(FIELDS[name])
    if name in KEYS:
        fields.update(META)
    if name == "customers" and parsed:
        fields.update({column: STR for column in PII})
    if parsed:
        fields["reason"] = STR
        fields["path"] = STR
    return T.StructType([T.StructField(field, kind) for field, kind in fields.items()])


class InvalidRow(ValueError):
    pass


def amount(value, scale=4):
    try:
        result = Decimal(str(value))
        if not result.is_finite() or result < 0 or result >= Decimal("1e12"):
            raise InvalidRow("BAD_AMOUNT")
        quantized = result.quantize(Decimal(10) ** -scale)
        if quantized != result:
            raise InvalidRow("BAD_PRECISION")
        return quantized
    except (InvalidOperation, TypeError):
        raise InvalidRow("BAD_AMOUNT") from None


def date_from_order(order_id):
    match = ORDER_DAY.fullmatch(order_id)
    if not match:
        raise InvalidRow("BAD_ORDER_ID")
    return datetime.strptime(match[1], "%Y%m%d").date()


def normalize(kind, row, key, rules):
    if kind == "orders":
        order_day = date_from_order(row["order_id"])
        if not CUSTOMER.fullmatch(row["customer_id"]):
            raise InvalidRow("BAD_CUSTOMER_ID")
        if row["order_status"] not in rules["statuses"] or row["currency"] not in rules["currencies"]:
            raise InvalidRow("BAD_ENUM")
        created, updated = timestamp(row["created_at"]), timestamp(row["updated_at"])
        if created > updated or created.date() != order_day:
            raise InvalidRow("BAD_ORDER_TIME")
        return dict(order_id=row["order_id"], customer_token=token_for(row["customer_id"], key),
                    order_status=row["order_status"], currency=row["currency"], order_total=amount(row["order_total"]),
                    order_date=order_day, created_at=created, updated_at=updated)
    if kind == "items":
        quantity = int(row["quantity"])
        if not 1 <= quantity <= 1_000_000 or not row["item_id"] or not PRODUCT.fullmatch(row["product_id"]):
            raise InvalidRow("BAD_ITEM_KEY_OR_QUANTITY")
        return dict(order_id=row["order_id"], item_id=row["item_id"], product_id=row["product_id"], quantity=quantity,
                    unit_price=amount(row["unit_price"]), updated_at=timestamp(row["updated_at"]),
                    order_date=date_from_order(row["order_id"]))
    if kind == "customers":
        if not CUSTOMER.fullmatch(row["customer_id"]) or row["marketing_consent"] not in rules["consent"]:
            raise InvalidRow("BAD_CUSTOMER_KEY_OR_CONSENT")
        if not all(row[field] for field in (*PII, "region", "segment")) or "@" not in row["email"]:
            raise InvalidRow("BAD_CUSTOMER_FIELD")
        return {**{field: row[field] for field in (*PII, "region", "segment", "marketing_consent")},
                "customer_token": token_for(row["customer_id"], key), "loyalty_tier": row.get("loyalty_tier") or None,
                "effective_at": timestamp(row["updated_at"])}
    if kind == "products":
        if not PRODUCT.fullmatch(row["product_id"]) or not row["product_name"] or not row["category"]:
            raise InvalidRow("BAD_PRODUCT")
        return dict(product_id=row["product_id"], product_name=row["product_name"], category=row["category"],
                    list_price=amount(row["list_price"]), effective_at=timestamp(row["updated_at"]))
    value = amount(row["rate_to_usd"], 8)
    if row["currency"] not in rules["currencies"] or value <= 0 or (row["currency"] == "USD" and value != 1):
        raise InvalidRow("BAD_FX")
    return dict(rate_date=date.fromisoformat(row["rate_date"]), currency=row["currency"], rate_to_usd=value)


def parse_row(record, kind, files, contract, key, tombstones):
    meta = files[record.path]
    try:
        if contract["format"] == "csv":
            values = next(csv.reader([record.value], strict=True))
            if values == meta["columns"]:
                return None
            if len(values) != len(meta["columns"]):
                raise InvalidRow("BAD_COLUMN_COUNT")
            raw = dict(zip(meta["columns"], values))
        else:
            raw = json.loads(record.value)
        if not isinstance(raw, dict) or any(raw.get(field) is None for field in contract["required"]):
            raise InvalidRow("MISSING_REQUIRED_FIELD")
        row = normalize(kind, raw, key, contract["dq"])
        if row.get("customer_token") in tombstones:
            return None
        if kind == "items" and row["order_date"].isoformat() != meta["date"]:
            raise InvalidRow("WRONG_ITEM_PARTITION")
        if kind == "fx" and row["rate_date"].isoformat() != meta["date"]:
            raise InvalidRow("WRONG_FX_PARTITION")
        stable = json.dumps({name: value for name, value in row.items() if name not in PII},
                            sort_keys=True, default=str)
        return dict(row, source_run_id=meta["run_id"], source_revision=meta.get("revision", 0),
                    record_hash=hashlib.sha256(stable.encode()).hexdigest(), reason=None, path=record.path)
    except InvalidRow as error:
        reason = str(error)
    except (ValueError, TypeError, KeyError, csv.Error, StopIteration, AttributeError):
        reason = "MALFORMED_VALUE"
    return dict(reason=reason, path=record.path, source_run_id=meta["run_id"])


def latest(frame, kind):
    newest = {
        "orders": ["updated_at"], "items": ["updated_at"], "people": ["effective_at"],
    }.get(kind, [])
    ordering = [F.col(name).desc() for name in [*newest, "source_revision", "record_hash", "source_run_id"]]
    return (frame.withColumn("_rank", F.row_number().over(Window.partitionBy(*KEYS[kind]).orderBy(*ordering)))
            .where("_rank = 1").drop("_rank"))


def temporal(history, key):
    return history.withColumn("valid_to", F.lead("effective_at").over(
        Window.partitionBy(key).orderBy("effective_at")
    ))


def as_of(frame, history, key, time_column, fields, hot=None, small=False):
    def merge(left, right, broadcast=False):
        left = left.alias("l")
        right = (F.broadcast(right) if broadcast else right).alias("r")
        match = ((F.col(f"l.{key}") == F.col(f"r.{key}"))
                 & (F.col(f"l.{time_column}") >= F.col("r.start_at"))
                 & ((F.col(f"l.{time_column}") < F.col("r.valid_to")) | F.col("r.valid_to").isNull()))
        return left.join(right, match, "left").select("l.*", *(
            F.col(f"r.{field}").alias(alias) for field, alias in fields.items()
        ))

    field_window = Window.partitionBy(key).orderBy("effective_at")
    history = temporal(history, key).withColumn(
        "start_at", F.when(F.row_number().over(field_window) == 1, F.to_timestamp(F.lit("1900-01-01")))
        .otherwise(F.col("effective_at"))
    )
    if hot is None:
        return merge(frame, history, small)
    hot_in = F.col(key).eqNullSafe(F.lit(hot))
    hot_rows = merge(frame.where(hot_in), history.where(hot_in), True)
    return merge(frame.where(~hot_in), history.where(~hot_in)).unionByName(hot_rows)


def reconcile(orders, items, customers, products, fx, hot, run_id):
    """Both facts use the same as-of customer attributes and FX day."""
    orders = as_of(orders, customers, "customer_token", "created_at",
                   {"region": "region_at_order", "segment": "segment_at_order",
                    "source_run_id": "customer_source_run"}, hot=hot).fillna(
        {"region_at_order": "UNKNOWN", "segment_at_order": "UNKNOWN"}
    )
    fx = fx.select(F.col("rate_date").alias("order_date"), "currency", "rate_to_usd",
                   F.col("source_run_id").alias("fx_source_run"))
    orders = orders.join(F.broadcast(fx), ["order_date", "currency"], "left")
    items = items.withColumn("line_total", (F.col("quantity") * F.col("unit_price")).cast(MONEY))
    totals = items.groupBy("order_date", "order_id").agg(
        F.sum("line_total").cast(MONEY).alias("item_total")
    )
    order_fields = orders.select("order_date", "order_id", "customer_token", "order_status",
                                 "order_total", "currency", "created_at", "rate_to_usd",
                                 F.col("source_run_id").alias("order_source_run"), "fx_source_run",
                                 "region_at_order", "segment_at_order", "customer_source_run")
    fact_orders = order_fields.join(totals, ["order_date", "order_id"], "full").withColumn(
        "reconciliation", F.when(F.col("order_source_run").isNull(), "order_pending")
        .when(F.col("item_total").isNull(), "items_pending")
        .when(F.abs(F.col("item_total") - F.col("order_total")) <= F.lit(Decimal("0.01")), "matched")
        .otherwise("mismatch")
    ).withColumn("revenue_usd", (F.col("order_total") * F.col("rate_to_usd")).cast(MONEY)).withColumn(
        "run_id", F.lit(run_id)
    ).select(*FIELDS["fact_orders"])
    enriched = items.join(order_fields.select("order_date", "order_id", "created_at", "order_status",
                                              "customer_token", "rate_to_usd"), ["order_date", "order_id"], "left")
    enriched = enriched.withColumn("as_of", F.coalesce("created_at", F.to_timestamp("order_date")))
    enriched = as_of(enriched, products, "product_id", "as_of",
                     {"category": "product_category", "source_run_id": "product_source_run"}, small=True)
    fact_items = enriched.withColumn("line_usd", (F.col("line_total") * F.col("rate_to_usd")).cast(MONEY)).withColumn(
        "item_source_run", F.col("source_run_id")
    ).withColumn("run_id", F.lit(run_id)).select(*FIELDS["fact_items"])
    return fact_orders, fact_items


def read_changes(spark, plan, key, tombstones):
    frames, invalid, quality = {}, [], {}
    for name in ("orders", "items", "customers", "products", "fx"):
        inputs = {file["uri"]: file for file in plan["files"].get(name, [])}
        if inputs:
            contract = plan["contracts"][name]
            raw = spark.read.text(list(inputs)).select(F.input_file_name().alias("path"), "value")
            parsed = spark.createDataFrame(
                raw.rdd.map(lambda row: parse_row(row, name, inputs, contract, key, tombstones))
                .filter(lambda row: row is not None), schema(name, parsed=True)
            ).persist()
            counts = {row.reason: row["count"] for row in parsed.groupBy("reason").count().collect()}
            total = sum(counts.values())
            bad = total - counts.get(None, 0)
            maximum = min(float(contract["dq"]["maximum_bad_fraction"]), plan.get("max_bad_fraction", 0.01))
            quality[name] = dict(rows=total, bad=bad, passed=(not total or bad / total <= maximum))
            invalid.append(parsed.where(F.col("reason").isNotNull())
                           .select(F.lit(name).alias("source"), "reason", "path", "source_run_id"))
            clean = parsed.where(F.col("reason").isNull())
        else:
            clean = spark.createDataFrame([], schema(name, parsed=True))
        if name == "customers":
            frames["people"] = latest(clean.select(*schema("people").fieldNames()), "people")
        frames[name] = latest(clean.select(*schema(name).fieldNames()), name)
    return frames, invalid, quality
