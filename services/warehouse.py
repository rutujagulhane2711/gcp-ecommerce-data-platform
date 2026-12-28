"""Readiness planning and transactional BigQuery publication for Airflow."""
import csv
import hashlib
import json
import os
from collections import defaultdict
from datetime import date, datetime, time, timedelta
from pathlib import Path

import yaml
from google.cloud import bigquery, storage

from services.common import ObjectStore, UTC, cloud_gates, iso, log, timestamp

ROOT = Path(__file__).resolve().parents[1]
FILE_KINDS = ("customers", "items", "fx", "products")
CATALOG = json.loads((ROOT / "sql/catalog.json").read_text())


def valid_file(contract, marker, data):
    source = marker["source"]
    if hashlib.sha256(data).hexdigest() != marker["sha256"]:
        raise ValueError(f"{source} {marker['date']} checksum mismatch")
    if contract["format"] == "csv":
        lines = data.decode().splitlines()
        header = next(csv.reader(lines[:1], strict=True), [])
        count = len(lines) - 1
    else:
        lines = data.splitlines()
        header = marker["columns"]
        if lines:
            first = json.loads(lines[0])
            if isinstance(first, dict):
                header = list(first)
        count = len(lines)
    missing = sorted(set(contract["required"]) - set(header))
    extras = sorted(set(header) - set(contract["required"]) - set(contract["optional"]))
    if missing or extras or len(header) != len(set(header)):
        raise ValueError(f"{source} {marker['date']} schema drift, missing={missing}, unexpected={extras}")
    if count != marker["row_count"]:
        raise ValueError(f"{source} {marker['date']} row count mismatch")
    return header


def file_markers(raw):
    files = defaultdict(dict)
    for key in raw.names("landing/"):
        if not key.endswith("/_SUCCESS.json"):
            continue
        _, kind, day, revision, _ = key.split("/")
        if kind not in FILE_KINDS:
            continue
        business_date, value = day.removeprefix("date="), int(revision.removeprefix("rev="))
        if kind == "customers" and not raw.exists(f"{key.rsplit('/', 1)[0]}/data.csv"):
            continue
        current = files[kind].get(business_date)
        if current is None or value > current[0]:
            files[kind][business_date] = (value, key)
    return files


def partition_coverage(ranges, day):
    start = datetime.combine(day, time.min, UTC)
    right = start + timedelta(days=1)
    coverage = start
    for begin, end in ranges:
        if begin >= right:
            break
        if begin <= coverage and end > coverage:
            coverage = min(right, end)
        if coverage == right:
            return True
    return False


def warehouse_lock(database=None):
    return (database or cloud_gates()).collection("locks").document("warehouse_writer")


def acquire_writer(run_id):
    from google.api_core.exceptions import AlreadyExists

    lock = warehouse_lock()
    try:
        lock.create({"run_id": run_id, "claimed_at": iso(datetime.now(UTC))})
        return True
    except AlreadyExists:
        return (lock.get().to_dict() or {}).get("run_id") == run_id


def release_writer(run_id):
    from google.cloud import firestore

    database = cloud_gates()
    ref = warehouse_lock(database)

    @firestore.transactional
    def release(transaction):
        if (ref.get(transaction=transaction).to_dict() or {}).get("run_id") == run_id:
            transaction.delete(ref)

    release(database.transaction())


def key_for(gcs_key, identity):
    return f"{gcs_key}#{identity}"


def location():
    return os.environ["GCP_REGION"]


def client(project):
    publisher = os.getenv("WAREHOUSE_SA")
    credentials = None
    if publisher:
        import google.auth
        from google.auth import impersonated_credentials

        scopes = ["https://www.googleapis.com/auth/cloud-platform"]
        source, _ = google.auth.default(scopes=scopes)
        credentials = impersonated_credentials.Credentials(
            source_credentials=source, target_principal=publisher, target_scopes=scopes, lifetime=1800
        )
    return bigquery.Client(project=project, location=location(), credentials=credentials)


def scalar(name, kind, value):
    return bigquery.ScalarQueryParameter(name, kind, value)


def array(name, kind, value):
    return bigquery.ArrayQueryParameter(name, kind, value)


def send_query(bq, statement, params=(), *, job_id=None):
    config = bigquery.QueryJobConfig(
        query_parameters=list(params), labels={"component": "commerce"},
        maximum_bytes_billed=int(os.getenv("BQ_MAX_BYTES", "53687091200")),
    )
    return bq.query(statement, job_id=job_id, job_config=config).result()


def prepare_plan(run_id, conf=None, now=None):
    conf = conf or {}
    project = os.environ["GCP_PROJECT"]
    controls = ObjectStore(os.environ["CONTROL_BUCKET"])
    bucket = os.environ["RAW_BUCKET"]
    raw = ObjectStore(bucket)
    bq = client(project)
    if not acquire_writer(run_id):
        log("writer_busy", run_id)
        return None
    now = timestamp(conf["demo_now"]) if conf.get("demo_now") else (now or datetime.now(UTC))
    if conf.get("demo_now"):
        log("demo_clock", run_id, simulated_utc=iso(now))
    compiled = {name: yaml.safe_load((ROOT / "contracts" / f"{name}.yaml").read_text())
                for name in ("orders", *FILE_KINDS)}
    committed = {row.input_key for row in send_query(bq, f"SELECT input_key FROM `{project}.ops.ingest_commits`")}
    existing = {str(row.business_date): row.signature for row in send_query(bq,
        f"SELECT business_date, signature FROM `{project}.ops.partition_status` WHERE dataset='daily_sales'")}
    start = date.fromisoformat(conf["start"]) if conf.get("start") else None
    end = date.fromisoformat(conf["end"]) if conf.get("end") else None
    if (start and not end) or (end and not start) or (start and end <= start):
        raise ValueError("Raw replay requires an exclusive end after its start")
    selected, identities, readiness = defaultdict(list), [], {}
    markers = file_markers(raw)
    ranges = []
    for path in raw.names("orders/windows/"):
        if not path.endswith("/_SUCCESS.json"):
            continue
        manifest = raw.read_json(path)
        identity = key_for(path, manifest["attempt"])
        left, right = timestamp(manifest["start"]), timestamp(manifest["end"])
        ranges.append((left, right))
        requested = start and left.date() < end + timedelta(days=31) and right.date() >= start
        if identity not in committed or requested:
            selected["orders"].extend({"uri": f"gs://{bucket}/{page['path']}", "run_id": manifest["run_id"],
                                        "rows": page["rows"]} for page in manifest["pages"])
            identities.append(identity)
    ranges.sort()
    for kind, descriptors in markers.items():
        for day, (_, path) in descriptors.items():
            business_date = date.fromisoformat(day)
            if kind == "customers" and start and business_date < start:
                requested = False  # Older observations already reside in tokenized history.
            else:
                requested = bool(start and start <= business_date < end)
            marker = raw.read_json(path)
            identity = key_for(path, marker["sha256"])
            if identity not in committed or requested:
                try:
                    header = valid_file(compiled[kind], marker, raw.get(marker["path"]))
                except ValueError as error:
                    log("quality_alert", run_id, severity="ERROR", source=kind, date=day, detail=str(error))
                    raise
                selected[kind].append({**marker, "columns": header, "uri": f"gs://{bucket}/{marker['path']}",
                                       "rows": marker["row_count"]})
                identities.append(identity)

    cutoff_days = {now.date() - timedelta(days=1), now.date()}
    cutoff_days.update(date.fromisoformat(day) for dates in markers.values() for day in dates)
    cutoff_days.update(date.fromisoformat(day) for day in existing)
    if start:
        cutoff_days.update(start + timedelta(days=i) for i in range((end - start).days))
    max_end = max((right for _, right in ranges), default=None)
    for day in cutoff_days:
        d = str(day)
        items_ready = markers["items"].get(d)
        fx_ready = markers["fx"].get(d)
        customers_ready = markers["customers"].get(d)
        # Expired raw snapshots remain represented by a previously accepted daily contract.
        if not customers_ready:
            prefix = f"landing/customers/date={d}/"
            customers_ready = next((key for key in committed if key.startswith(prefix)), None)
        coverage = partition_coverage(ranges, day)
        cutoff = datetime.combine(day + timedelta(days=1), time(6), UTC)
        after_cutoff = now >= cutoff
        file_state = [items_ready, fx_ready, bool(customers_ready), coverage, after_cutoff]
        signature = hashlib.sha256(json.dumps(file_state, sort_keys=True).encode()).hexdigest()
        day_end = datetime.combine(day + timedelta(days=1), time.min, UTC)
        day_start = day_end - timedelta(days=1)
        day_watermark = max((min(right, day_end) for left, right in ranges
                             if right > day_start and left < day_end), default=None)
        readiness[d] = {"date": d, "files_ready": all(file_state[:-1]), "signature": signature,
                        "watermark": iso(day_watermark) if day_watermark else None}
    dates_to_check = sorted(day for day, info in readiness.items()
                            if existing.get(day) != info["signature"])
    if not selected and not dates_to_check:
        return None
    marker = f"plans/{run_id}/plan.json"
    settings = {
        "run_id": run_id, "project": project, "files": selected, "contracts": compiled,
        "input_keys": identities, "readiness": readiness, "status_dates": dates_to_check,
        "output": f"gs://{os.environ['PROCESSED_BUCKET']}/runs/{run_id}",
        "vault_output": f"gs://{bucket}/vault_runs/{run_id}",
        "result": f"plans/{run_id}/result.json", "published_at": iso(now),
        "source_lag_minutes": int((now - max_end).total_seconds() / 60) if max_end else 1440,
        "secret_version": f"projects/{project}/secrets/token-key/versions/latest",
        "max_bad_fraction": float(os.getenv("DQ_MAX_BAD", "0.01")),
    }
    controls.write_json(marker, settings)
    log("publish_planned", run_id, source_manifests=len(identities), readiness_changes=len(dates_to_check))
    return marker


def fields_for(table):
    return [field["name"] for field in CATALOG[table]["schema"]]


def physical_name(name):
    return "vault.people" if name == "people" else f"curated.{name}"


def stage_delta(bq, gcs, project, run_id, name, uri):
    table = physical_name(name)
    dataset = "vault" if name == "people" else "staging"
    destination = f"{project}.{dataset}.{name}_{run_id}"
    parts = uri.removeprefix("gs://").split("/", 1)
    paths = [f"gs://{parts[0]}/{blob.name}" for blob in gcs.list_blobs(parts[0], prefix=parts[1] + "/")
             if blob.name.endswith(".parquet")]
    template = [bigquery.SchemaField.from_api_repr(field) for field in CATALOG[table]["schema"]]
    target = bigquery.Table(destination, schema=template)
    target.expires = datetime.now(UTC) + timedelta(days=1)
    bq.create_table(target, exists_ok=True)
    if paths:
        options = bigquery.LoadJobConfig(
            schema=template, source_format=bigquery.SourceFormat.PARQUET, write_disposition="WRITE_TRUNCATE"
        )
        bq.load_table_from_uri(paths, destination, job_config=options).result()
    else:
        send_query(bq, f"TRUNCATE TABLE `{destination}`")
    return f"`{destination}`"


def merge_sql(project, name, source, keys, versions=(), cleanup=False):
    table = physical_name(name)
    columns = fields_for(table)
    joins = " AND ".join(f"t.{column} = s.{column}" for column in keys)
    updates = ", ".join(f"{column} = s.{column}" for column in columns if column not in keys)
    target_list = ", ".join(columns)
    source_list = ", ".join(f"s.{column}" for column in columns)
    predicate = ""
    if versions:
        disjunction = []
        for index, column in enumerate(versions):
            tied = " AND ".join(f"s.{key} = t.{key}" for key in versions[:index])
            disjunction.append(f"({tied + ' AND ' if tied else ''}s.{column} > t.{column})")
        predicate = " AND (" + " OR ".join(disjunction) + ")"
    delete = "\nWHEN NOT MATCHED BY SOURCE AND t.order_date IN UNNEST(@affected_dates) THEN DELETE" if cleanup else ""
    return (f"MERGE `{project}.{table}` t USING {source} s ON {joins}\n"
            f"WHEN MATCHED{predicate} THEN UPDATE SET {updates}\n"
            f"WHEN NOT MATCHED THEN INSERT ({target_list}) VALUES ({source_list}){delete};")


def publish_plan(run_id):
    project = os.environ["GCP_PROJECT"]
    control = ObjectStore(os.environ["CONTROL_BUCKET"])
    plan = control.read_json(f"plans/{run_id}/plan.json")
    result = control.read_json(plan["result"])
    if not result["passed"]:
        raise ValueError("Spark quality check failed")
    bq = client(project)
    if list(send_query(bq, f"SELECT 1 FROM `{project}.ops.pipeline_runs` WHERE run_id=@run_id",
                       [scalar("run_id", "STRING", run_id)])):
        return
    gcs = storage.Client(project=project)
    sources = {name: stage_delta(bq, gcs, project, run_id, name, uri)
               for name, uri in result["paths"].items()}
    keys = {"orders": ("order_id",), "items": ("order_id", "item_id"), "customers": ("customer_token", "effective_at"),
            "products": ("product_id", "effective_at"), "fx": ("rate_date", "currency"), "people": ("customer_token",),
            "fact_orders": ("order_date", "order_id"), "fact_items": ("order_date", "order_id", "item_id")}
    precedence = {"orders": ("updated_at", "record_hash"), "people": ("effective_at", "source_revision", "record_hash")}
    base_merges = "\n".join(merge_sql(project, name, sources[name], keys[name],
                                      precedence.get(name, ("source_revision", "record_hash")))
                            for name in keys if not name.startswith("fact_"))
    fact_merges = "\n".join(merge_sql(project, name, sources[name], keys[name], cleanup=True)
                            for name in ("fact_orders", "fact_items"))
    checks = result["quality"]
    rows = sum(count["rows"] for count in checks.values())
    quarantined = sum(count["bad"] for count in checks.values())
    expected = sum(file["rows"] for entries in plan["files"].values() for file in entries)
    volume_bad = expected > 100 and abs(expected - rows) / expected > 0.05
    utc_now = timestamp(plan["published_at"])
    dates = result["affected_dates"]
    readiness = [plan["readiness"].get(day, {"date": day, "files_ready": False, "watermark": None,
                                            "signature": "untracked"}) for day in dates]
    sql = (ROOT / "sql/publish.sql").read_text().format(
        project=project, base_merges=base_merges, fact_merges=fact_merges,
        fact_orders=sources["fact_orders"], fact_items=sources["fact_items"],
    )
    params = [
        scalar("run_id", "STRING", run_id), scalar("run_date", "DATE", utc_now.date()),
        scalar("published_at", "TIMESTAMP", utc_now), scalar("source_lag_minutes", "INT64", plan["source_lag_minutes"]),
        scalar("volume_bad", "BOOL", volume_bad), scalar("rows", "INT64", rows),
        scalar("quarantined", "INT64", quarantined),
        array("input_keys", "STRING", plan["input_keys"]), array("affected_dates", "DATE", [date.fromisoformat(d) for d in dates]),
        array("item_dates", "DATE", [date.fromisoformat(d) for d in result["item_dates"]]),
        array("readiness", "STRING", [json.dumps(entry) for entry in readiness]),
    ]
    try:
        send_query(bq, sql, params)
    except Exception:
        log("quality_alert", run_id, severity="ERROR", stage="warehouse")
        raise
    log("pipeline_published", run_id, rows=rows, quarantined=quarantined, dates=len(dates))
