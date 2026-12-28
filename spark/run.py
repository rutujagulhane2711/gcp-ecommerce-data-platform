"""Dataproc Serverless entry point. Staged outputs are immutable per attempt."""
import sys
from datetime import date

from pyspark.sql import SparkSession, functions as F

from services.common import ObjectStore, blocked_tokens, cloud_gates, log, token_for
from spark.pipeline import HOT_CUSTOMER, latest, read_changes, reconcile, schema


def prior(spark, project, name, dates=None):
    reader = spark.read.format("bigquery").option("table", f"{project}.curated.{name}")
    columns = schema(name).fieldNames()
    if dates and name in {"orders", "items", "fx"}:
        field = "rate_date" if name == "fx" else "order_date"
        literals = ",".join(f"DATE '{day}'" for day in sorted(dates))
        reader = reader.option("filter", f"{field} IN ({literals})")
    return reader.load().select(*columns)


def write_delta(frame, uri, partition=None):
    writer = frame.write.mode("overwrite").option("maxRecordsPerFile", 300_000)
    if partition:
        frame = frame.withColumn("_date", F.col(partition))
        writer = frame.repartition(16, "_date").write.mode("overwrite").option("maxRecordsPerFile", 300_000)
        writer = writer.partitionBy("_date")
    writer.parquet(uri)


def process(spark, plan, key, barred, marker_store, prior_frame=prior):
    run_id = plan["run_id"]
    project = plan["project"]
    root = plan["output"]
    raw_root = plan["vault_output"]
    frames, invalid, quality = read_changes(spark, plan, key, barred)
    if invalid:
        quarantined = invalid[0]
        for group in invalid[1:]:
            quarantined = quarantined.unionByName(group)
        quarantined.where("reason IS NOT NULL").withColumn("run_id", F.lit(run_id)).write.mode(
            "overwrite"
        ).parquet(f"{root}/quarantine")
    for name, counts in quality.items():
        log("spark_quality", run_id, source=name, **counts)
    if any(not counts["passed"] for counts in quality.values()):
        marker_store.write_json(plan["result"], {"passed": False, "quality": quality})
        return False

    def read_prior(name, dates=None):
        frame = prior_frame(spark, project, name, dates)
        if barred and "customer_token" in frame.columns:
            frame = frame.where(~F.col("customer_token").isin(sorted(barred)))
        return frame

    order_dates = {str(row.order_date) for row in frames["orders"].select("order_date").distinct().collect()}
    item_dates = {file["date"] for file in plan["files"].get("items", [])}
    fx_dates = {file["date"] for file in plan["files"].get("fx", [])}
    dates = order_dates | item_dates | fx_dates | set(plan["status_dates"])
    customers = latest(read_prior("customers").unionByName(frames["customers"]), "customers").persist()
    products = latest(read_prior("products").unionByName(frames["products"]), "products").persist()

    # A dimension correction can fix historical inferred members or change an old classification.
    for name, key_column, traits, table in [
        ("customers", "customer_token", ["region", "segment", "marketing_consent", "loyalty_tier"], "orders"),
        ("products", "product_id", ["product_name", "category", "list_price"], "items"),
    ]:
        if plan["files"].get(name):
            from pyspark.sql import Window
            old = read_prior(name)
            ranking = Window.partitionBy(key_column).orderBy(F.desc("effective_at"), F.desc("source_revision"))
            old = old.withColumn("_row", F.row_number().over(ranking)).where("_row = 1").drop("_row").alias("old")
            new = frames[name].alias("new")
            changed = F.col("old.effective_at").isNull() | (F.col("new.effective_at") < F.col("old.effective_at"))
            for trait in traits:
                changed = changed | ~F.col(f"new.{trait}").eqNullSafe(F.col(f"old.{trait}"))
            keys = new.join(old, key_column, "left").where(changed).select(key_column).distinct()
            days = read_prior(table).join(keys, key_column, "left_semi").select("order_date").distinct().collect()
            dates.update(str(row.order_date) for row in days)

    if dates:
        def limited(frame, date_column):
            return frame.where(F.col(date_column).isin([date.fromisoformat(day) for day in sorted(dates)]))

        orders = latest(limited(read_prior("orders", dates), "order_date").unionByName(frames["orders"]), "orders")
        items = limited(read_prior("items", dates), "order_date")
        if item_dates:
            items = items.where(~F.col("order_date").isin([date.fromisoformat(day) for day in item_dates]))
        items = latest(items.unionByName(frames["items"]), "items")
        fx = latest(limited(read_prior("fx", dates), "rate_date").unionByName(frames["fx"]), "fx")
        facts = reconcile(orders, items, customers, products, fx, token_for(HOT_CUSTOMER, key), run_id)
    else:
        facts = tuple(spark.createDataFrame([], schema(name)) for name in ("fact_orders", "fact_items"))

    destinations = {}
    for name, frame in {**frames, **dict(zip(("fact_orders", "fact_items"), facts))}.items():
        uri = f"{raw_root}/{name}" if name == "people" else f"{root}/{name}"
        partition = {"orders": "order_date", "items": "order_date", "fact_orders": "order_date",
                     "fact_items": "order_date", "fx": "rate_date"}.get(name)
        write_delta(frame.select(*schema(name).fieldNames()), uri, partition)
        destinations[name] = uri
    marker_store.write_json(plan["result"], {
        "passed": True, "quality": quality, "paths": destinations, "affected_dates": sorted(dates),
        "item_dates": sorted(item_dates),
    })
    log("spark_ready", run_id, dates=len(dates), rows=sum(count["rows"] for count in quality.values()),
        quarantined=sum(count["bad"] for count in quality.values()))
    return True


def main():
    from google.cloud import secretmanager
    controls = ObjectStore(sys.argv[1])
    plan = controls.read_json(sys.argv[2])
    secret = secretmanager.SecretManagerServiceClient().access_secret_version(
        request={"name": plan["secret_version"]}
    ).payload.data
    spark = SparkSession.builder.appName(f"commerce-{plan['run_id']}").getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    try:
        if not process(spark, plan, secret, blocked_tokens(cloud_gates()), controls):
            raise SystemExit("Spark quality gate failed")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
