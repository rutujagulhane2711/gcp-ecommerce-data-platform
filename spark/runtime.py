"""Driver-only Google API access through the attached identity and metadata server."""
import base64
import json
import os
from functools import lru_cache
from urllib.parse import quote, urlencode
from urllib.request import Request, urlopen

from services.common import json_bytes


@lru_cache(maxsize=1)
def access_token():
    request = Request(
        "http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/token",
        headers={"Metadata-Flavor": "Google"},
    )
    with urlopen(request, timeout=10) as response:
        return json.load(response)["access_token"]


def api(url, body=None):
    request = Request(url, data=body, headers={
        "Authorization": f"Bearer {access_token()}",
        "Content-Type": "application/json",
    })
    with urlopen(request, timeout=60) as response:
        return json.load(response)


class DriverStore:
    def __init__(self, bucket):
        self.bucket = bucket

    def read_json(self, path):
        return api(f"https://storage.googleapis.com/storage/v1/b/{self.bucket}/o/{quote(path, safe='')}?alt=media")

    def write_json(self, path, data):
        query = urlencode({"uploadType": "media", "name": path})
        api(f"https://storage.googleapis.com/upload/storage/v1/b/{self.bucket}/o?{query}", json_bytes(data))


def load_key(name):
    result = api(f"https://secretmanager.googleapis.com/v1/{name}:access")
    return base64.b64decode(result["payload"]["data"])


def barred_customers(project):
    database = os.getenv("FIRESTORE_DATABASE", "commerce-control")
    root = f"https://firestore.googleapis.com/v1/projects/{project}/databases/{database}/documents/privacy_tombstones"
    token, identifiers = "", set()
    while True:
        query = urlencode({"pageSize": 200, "pageToken": token}) if token else "pageSize=200"
        result = api(f"{root}?{query}")
        identifiers.update(doc["name"].rsplit("/", 1)[-1] for doc in result.get("documents", []))
        token = result.get("nextPageToken")
        if not token:
            return identifiers
