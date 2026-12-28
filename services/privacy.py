"""Erasure for a paused and drained assessment project."""
import argparse
import csv
import gzip
import hashlib
import io
import json
import os
from uuid import uuid4

from google.cloud import bigquery, storage

from services.common import cloud_gates, json_bytes, log, token_for
from services.warehouse import acquire_writer, release_writer, send_query, scalar, array


def order_matches(row, customer_id):
    return row.get("customer_id") == customer_id


def filter_csv(blob, customer_id, orders):
    lines = blob.decode().splitlines(keepends=True)
    if not lines:
        return blob, 0
    fields = next(csv.reader(lines[:1], strict=True))
    candidates = {"customer_id": {customer_id}, "order_id": orders}
    candidates = {fields.index(name): values for name, values in candidates.items() if name in fields}
    kept = [lines[0]]
    removed = 0
    for line in lines[1:]:
        try:
            values = next(csv.reader([line], strict=True))
        except csv.Error:
            # Source line is single-line CSV. The leading key remains recoverable for malformed rows.
            values = [line.split(",", 1)[0].strip('"')]
        if any(index < len(values) and values[index] in banned for index, banned in candidates.items()):
            removed += 1
        else:
            kept.append(line)
    return "".join(kept).encode(), removed


def filter_parquet(blob, customer_id, token, orders):
    import pyarrow as pa
    import pyarrow.compute as pc
    import pyarrow.parquet as pq

    table = pq.read_table(io.BytesIO(blob))
    masks = [pc.is_in(table[name], value_set=pa.array(sorted(values), type=table[name].type))
             for name, values in (("customer_id", {customer_id}), ("customer_token", {token}), ("order_id", orders))
             if name in table.column_names and values]
    if not masks:
        return blob, 0
    mask = masks[0]
    for other in masks[1:]:
        mask = pc.or_(mask, other)
    kept = table.filter(pc.invert(pc.fill_null(mask, False)))
    removed = table.num_rows - kept.num_rows
    if not removed:
        return blob, 0
    result = io.BytesIO()
    pq.write_table(kept, result)
    return result.getvalue(), removed


def erase(customer_id, project, run_id):
    bq = bigquery.Client(project=project, location=os.environ["GCP_REGION"])
    gcs = storage.Client(project=project)
    token = token_for(customer_id, os.environ["TOKEN_KEY"].encode())
    gates = cloud_gates()
    # Set a keyed tombstone before erasing storage. The generator, Spark and API apply it.
    gates.collection("privacy_tombstones").document(token).set({"request_ref": run_id})
    args = [scalar("customer_id", "STRING", customer_id), scalar("token", "STRING", token)]
    current = list(send_query(bq, f"""
        SELECT order_id, order_date FROM `{project}.curated.orders` WHERE customer_token=@token
    """, args))
    orders = {row.order_id for row in current}
    affected_dates = sorted({row.order_date for row in current})
    source = gcs.bucket(os.environ["SOURCE_BUCKET"])
    raw = gcs.bucket(os.environ["RAW_BUCKET"])
    processed = gcs.bucket(os.environ["PROCESSED_BUCKET"])
    modified = {"source": 0, "raw": 0, "processed": 0, "staging": 0, "curated": 0,
                "vault": 0, "quarantine": 0, "marts": 0}
    for bucket, prefix, layer in [(source, "source/orders/", "source"),
                                  (raw, "orders/windows/", "raw")]:
        pages_touched = {}
        manifests = []
        for blob in gcs.list_blobs(bucket, prefix=prefix):
            if blob.name.endswith("_SUCCESS.json") or blob.name.endswith("/manifest.json"):
                manifests.append(blob)
                continue
            if blob.name.endswith(".jsonl.gz") or blob.name.endswith(".jsonl"):
                body = blob.download_as_bytes()
                zipped = blob.name.endswith(".gz")
                rows = [json.loads(line) for line in (gzip.decompress(body) if zipped else body).splitlines()]
                deleted = [row for row in rows if order_matches(row, customer_id)]
                if not deleted:
                    continue
                orders.update(row["order_id"] for row in deleted)
                kept = [row for row in rows if not order_matches(row, customer_id)]
                result = b"".join(json_bytes(row) + b"\n" for row in kept)
                blob.upload_from_string(gzip.compress(result, mtime=0) if zipped else result,
                                        if_generation_match=blob.generation)
                pages_touched[blob.name] = len(kept)
                modified[layer] += len(deleted)
            elif "/responses/" in blob.name and blob.name.endswith(".json"):
                response = json.loads(blob.download_as_bytes())
                original = response.get("data", [])
                deleted = [row for row in original if order_matches(row, customer_id)]
                if deleted:
                    orders.update(row["order_id"] for row in deleted)
                    response["data"] = [row for row in original if not order_matches(row, customer_id)]
                    blob.upload_from_string(json_bytes(response), if_generation_match=blob.generation)
                    modified[layer] += len(deleted)
        for blob in manifests:
            data = json.loads(blob.download_as_bytes())
            if any(page["path"] in pages_touched for page in data["pages"]):
                for page in data["pages"]:
                    if page["path"] in pages_touched:
                        page["rows"] = pages_touched[page["path"]]
                data["row_count"] = sum(page["rows"] for page in data["pages"])
                blob.upload_from_string(json_bytes(data), if_generation_match=blob.generation)
    for blob in gcs.list_blobs(raw, prefix="landing/"):
        if not blob.name.endswith(".csv") or "/products/" in blob.name:
            continue
        content, removed = filter_csv(blob.download_as_bytes(), customer_id, orders)
        if removed:
            blob.upload_from_string(content, if_generation_match=blob.generation)
            marker = raw.blob(blob.name.rsplit("/", 1)[0] + "/_SUCCESS.json")
            if marker.exists():
                marker.reload()
                metadata = json.loads(marker.download_as_bytes())
                metadata["row_count"] = len(content.splitlines()) - 1
                metadata["sha256"] = hashlib.sha256(content).hexdigest()
                marker.upload_from_string(json_bytes(metadata), if_generation_match=marker.generation)
            modified["raw"] += removed
    for bucket, prefix, layer in [(raw, "vault_runs/", "vault"), (processed, "runs/", "processed")]:
        for blob in gcs.list_blobs(bucket, prefix=prefix):
            if not blob.name.endswith(".parquet") or "/quarantine/" in blob.name:
                continue
            data, removed = filter_parquet(blob.download_as_bytes(), customer_id, token, orders)
            if removed:
                blob.upload_from_string(data, if_generation_match=blob.generation)
                modified[layer] += removed

    args.append(array("orders", "STRING", sorted(orders)))
    for dataset in ("staging", "curated", "vault"):
        for listed in bq.list_tables(f"{project}.{dataset}"):
            if listed.table_type != "TABLE":
                continue
            table = bq.get_table(listed.reference)
            cols = {field.name for field in table.schema}
            predicates = []
            for column, condition in (("customer_token", "customer_token=@token"),
                                      ("customer_id", "customer_id=@customer_id"),
                                      ("order_id", "order_id IN UNNEST(@orders)")):
                if column in cols:
                    predicates.append(condition)
            if not predicates:
                continue
            qualified = f"`{project}.{dataset}.{table.table_id}`"
            clause = " OR ".join(predicates)
            before = next(iter(send_query(bq, f"SELECT COUNT(*) AS n FROM {qualified} WHERE {clause}", args))).n
            command = f"DELETE FROM {qualified} WHERE {clause}"
            if table.table_id == "lookup_audit":
                command = f"UPDATE {qualified} SET customer_token=NULL WHERE customer_token=@token"
            send_query(bq, command, args)
            remaining = next(iter(send_query(bq, f"SELECT COUNT(*) AS n FROM {qualified} WHERE {clause}", args))).n
            if remaining:
                raise RuntimeError(f"Erasure verification failed for {dataset}.{table.table_id}")
            modified[dataset] += before
    if affected_dates:
        send_query(bq, f"""UPDATE `{project}.ops.partition_status` s
            SET row_count = (SELECT COUNT(*) FROM `{project}.curated.fact_orders` f
                             WHERE f.order_date=s.business_date AND f.order_status IS NOT NULL),
                last_refresh = CURRENT_TIMESTAMP()
            WHERE s.business_date IN UNNEST(@dates)""", [array("dates", "DATE", affected_dates)])
    # Marts are authorized views. All underlying customer/order matches must already be zero.
    for layer, removed in modified.items():
        send_query(bq, f"""INSERT INTO `{project}.ops.deletion_evidence`
            SELECT @run_id, @layer, CURRENT_TIMESTAMP(), @removed, TRUE""", [
            scalar("run_id", "STRING", run_id), scalar("layer", "STRING", layer),
            scalar("removed", "INT64", removed),
        ])
    log("privacy_erased", run_id, layers=modified)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--customer-id", required=True)
    parser.add_argument("--confirm-drained", required=True, choices=["yes"])
    parser.add_argument("--request-ref", default=uuid4().hex)
    args = parser.parse_args()
    if not acquire_writer(args.request_ref):
        raise RuntimeError("Publication still holds the warehouse writer lease")
    try:
        erase(args.customer_id, os.environ["GCP_PROJECT"], args.request_ref)
    except Exception as error:
        log("privacy_failure", args.request_ref, severity="ERROR", error=type(error).__name__)
        raise
    finally:
        release_writer(args.request_ref)


if __name__ == "__main__":
    main()
