"""Shared storage, source timestamp and logging conventions."""
import hashlib
import hmac
import json
import os
import re
from datetime import datetime, timezone
from pathlib import Path


UTC = timezone.utc
ORDER_DAY = re.compile(r"^ORD-(\d{8})-[A-Z0-9]+$")
CUSTOMER = re.compile(r"^CUST-[A-Z0-9]+$")
PRODUCT = re.compile(r"^P[A-Z0-9]+$")


def timestamp(value):
    dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)  # Source CSV contract specifies UTC.
    return dt.astimezone(UTC)


def iso(dt):
    return dt.astimezone(UTC).isoformat(timespec="microseconds").replace("+00:00", "Z")


def json_bytes(obj):
    return json.dumps(obj, sort_keys=True, separators=(",", ":")).encode()


def token_for(customer_id, key):
    return hmac.new(key, customer_id.encode(), hashlib.sha256).hexdigest()


def log(event, run_id=None, severity="INFO", **fields):
    entry = dict(severity=severity, event=event, run_id=run_id, **fields)
    print(json.dumps(entry), flush=True)
    if os.getenv("STRUCTURED_LOG_API") == "true":
        try:
            from google.cloud import logging as cloud_logging
            cloud_logging.Client(project=os.environ["GCP_PROJECT"]).logger("commerce").log_struct(
                entry, severity=severity
            )
        except Exception as error:
            print(json.dumps({"event": "monitoring_delivery_failed", "run_id": run_id,
                              "error": type(error).__name__}), flush=True)


class ObjectStore:
    def __init__(self, bucket):
        from google.cloud import storage

        self.bucket = storage.Client().bucket(bucket)

    def get(self, path):
        return self.bucket.blob(path).download_as_bytes()

    def exists(self, path):
        return self.bucket.blob(path).exists()

    def put(self, path, data, create=False):
        from google.api_core.exceptions import PreconditionFailed

        blob = self.bucket.blob(path)
        try:
            blob.upload_from_string(data, if_generation_match=0 if create else None)
        except PreconditionFailed:
            if create:
                return False
            raise
        return True

    def names(self, prefix):
        return sorted(blob.name for blob in self.bucket.list_blobs(prefix=prefix))

    def read_json(self, path):
        return json.loads(self.get(path))

    def write_json(self, path, data, create=False):
        return self.put(path, json_bytes(data), create=create)


class LocalStore:
    """Atomic local fixture for the same create-if-absent commit protocol."""

    def __init__(self, root):
        self.root = Path(root)

    def get(self, path):
        return (self.root / path).read_bytes()

    def exists(self, path):
        return (self.root / path).is_file()

    def put(self, path, data, create=False):
        from uuid import uuid4

        target = self.root / path
        target.parent.mkdir(parents=True, exist_ok=True)
        temporary = target.with_name("." + uuid4().hex)
        temporary.write_bytes(data)
        try:
            if create:
                os.link(temporary, target)
            else:
                os.replace(temporary, target)
        except FileExistsError:
            return False
        finally:
            temporary.unlink(missing_ok=True)
        return True

    def names(self, prefix):
        return sorted(str(path.relative_to(self.root)) for path in self.root.rglob("*")
                      if path.is_file() and str(path.relative_to(self.root)).startswith(prefix))

    def read_json(self, path):
        return json.loads(self.get(path))

    def write_json(self, path, data, create=False):
        return self.put(path, json_bytes(data), create=create)


def cloud_gates():
    from google.cloud import firestore

    return firestore.Client(database=os.getenv("FIRESTORE_DATABASE", "commerce-control"))


def blocked_tokens(db):
    return {doc.id for doc in db.collection("privacy_tombstones").stream()}
