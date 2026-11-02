"""One-shot catalog setup for the secure profile (idempotent).

Creates the warehouse bucket, bootstraps Lakekeeper, and registers a warehouse with STS credential vending, so that
Trino receives short-lived credentials scoped to one table instead of holding a storage key. The storage key is handed
to the catalog here and nowhere else.
"""
import json
import os
import sys
import time
import urllib.error
import urllib.request

import boto3
from botocore.config import Config

LK = os.environ["LAKEKEEPER_URL"].rstrip("/")
WAREHOUSE = os.environ["SECURE_WAREHOUSE"]
BUCKET = os.environ["SECURE_BUCKET"]
KEY, SECRET = os.environ["MINIO_ROOT_USER"], os.environ["MINIO_ROOT_PASSWORD"]


def call(method, path, body=None):
    data = json.dumps(body).encode() if body is not None else None
    request = urllib.request.Request(LK + path, data=data, method=method, headers={"content-type": "application/json"})
    with urllib.request.urlopen(request, timeout=20) as response:
        raw = response.read()
        return json.loads(raw) if raw else {}


def wait_for(what, probe, seconds=120):
    deadline = time.monotonic() + seconds
    while True:
        try:
            return probe()
        except Exception as error:
            if time.monotonic() >= deadline:
                sys.exit(f"{what} did not become ready: {error}")
            time.sleep(2)


def main():
    s3 = boto3.client("s3", endpoint_url="http://minio:9000", aws_access_key_id=KEY, aws_secret_access_key=SECRET,
                      region_name="us-east-1", config=Config(s3={"addressing_style": "path"}))
    wait_for("object storage", lambda: s3.list_buckets())
    if BUCKET not in {b["Name"] for b in s3.list_buckets()["Buckets"]}:
        s3.create_bucket(Bucket=BUCKET)
    wait_for("Lakekeeper", lambda: urllib.request.urlopen(LK + "/health", timeout=5).read())
    try:
        call("POST", "/management/v1/bootstrap", {"accept-terms-of-use": True})
    except urllib.error.HTTPError:
        pass  # already bootstrapped
    if any(w["name"] == WAREHOUSE for w in call("GET", "/management/v1/warehouse")["warehouses"]):
        print(f"warehouse {WAREHOUSE} exists")
        return
    created = call("POST", "/management/v1/warehouse", {
        "warehouse-name": WAREHOUSE,
        "storage-profile": {"type": "s3", "bucket": BUCKET, "endpoint": "http://minio:9000/", "region": "us-east-1",
                            "path-style-access": True, "flavor": "s3-compat", "sts-enabled": True,
                            "sts-token-validity-seconds": 3600},
        "storage-credential": {"type": "s3", "credential-type": "access-key",
                               "aws-access-key-id": KEY, "aws-secret-access-key": SECRET}})
    print("created warehouse", WAREHOUSE, created.get("warehouse-id"))


if __name__ == "__main__":
    main()
