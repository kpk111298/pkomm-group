"""
The landing zone: where the dealer system's files are delivered, and where the
loader picks them up.

Two versions of the same small interface:

- S3Store talks to anything with the S3 API through boto3: AWS S3, Cloudflare R2,
  MinIO, or a local test server. Only the endpoint and credentials change.
- LocalStore keeps the same keys as files in a folder. Used when no bucket is
  set, and handy on a laptop.

Which one you get is a setting, not code:

    PKOMM_LANDING_BUCKET     bucket name. Not set means a local folder.
    PKOMM_LANDING_ENDPOINT   S3 endpoint. Leave out for AWS. For R2:
                             https://<account_id>.r2.cloudflarestorage.com
    AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY, AWS_DEFAULT_REGION
                             read by boto3 the usual way. Never in code.

Keys look the same everywhere:
    dms/reference/employees.csv
    dms/business_date=2026-11-10/sales_transactions.csv
    dms/business_date=2026-11-10/_control.json
"""

from __future__ import annotations

import os
import shutil


class LocalStore:
    def __init__(self, root: str):
        self.root = os.path.abspath(root)
        os.makedirs(self.root, exist_ok=True)

    @property
    def uri(self) -> str:
        return f"file://{self.root}"

    def _path(self, key: str) -> str:
        path = os.path.abspath(os.path.join(self.root, key))
        if not path.startswith(self.root + os.sep):
            raise ValueError(f"Key leaves the landing zone: {key}")
        return path

    def put(self, key: str, data: bytes) -> None:
        path = self._path(key)
        os.makedirs(os.path.dirname(path), exist_ok=True)
        # Write to a temp name, then rename, so a reader never sees half a file
        tmp = path + ".part"
        with open(tmp, "wb") as f:
            f.write(data)
        os.replace(tmp, path)

    def get(self, key: str) -> bytes:
        with open(self._path(key), "rb") as f:
            return f.read()

    def exists(self, key: str) -> bool:
        return os.path.isfile(self._path(key))

    def list(self, prefix: str = "") -> list:
        keys = []
        for folder, _, files in os.walk(self.root):
            for name in files:
                if name.endswith(".part"):
                    continue
                key = os.path.relpath(os.path.join(folder, name), self.root).replace(os.sep, "/")
                if key.startswith(prefix):
                    keys.append(key)
        return sorted(keys)

    def delete(self, key: str) -> None:
        os.remove(self._path(key))

    def clear(self) -> None:
        shutil.rmtree(self.root, ignore_errors=True)
        os.makedirs(self.root, exist_ok=True)


class S3Store:
    def __init__(self, bucket: str, endpoint_url: str | None = None, client=None):
        import boto3

        self.bucket = bucket
        self.endpoint_url = endpoint_url or None
        self.client = client or boto3.client("s3", endpoint_url=self.endpoint_url)

    @property
    def uri(self) -> str:
        return f"s3://{self.bucket}"

    def put(self, key: str, data: bytes) -> None:
        # An S3 PUT is atomic: readers see the old object or the new one, never half
        self.client.put_object(Bucket=self.bucket, Key=key, Body=data)

    def get(self, key: str) -> bytes:
        return self.client.get_object(Bucket=self.bucket, Key=key)["Body"].read()

    def exists(self, key: str) -> bool:
        from botocore.exceptions import ClientError

        try:
            self.client.head_object(Bucket=self.bucket, Key=key)
            return True
        except ClientError as e:
            if e.response["Error"]["Code"] in ("404", "NoSuchKey", "NotFound"):
                return False
            raise

    def list(self, prefix: str = "") -> list:
        keys = []
        for page in self.client.get_paginator("list_objects_v2").paginate(Bucket=self.bucket, Prefix=prefix):
            keys.extend(o["Key"] for o in page.get("Contents", []))
        return sorted(keys)

    def delete(self, key: str) -> None:
        self.client.delete_object(Bucket=self.bucket, Key=key)


def from_env(default_root: str):
    """S3 when PKOMM_LANDING_BUCKET is set, otherwise a local folder."""
    bucket = os.environ.get("PKOMM_LANDING_BUCKET", "").strip()
    if bucket:
        return S3Store(bucket, os.environ.get("PKOMM_LANDING_ENDPOINT", "").strip() or None)
    return LocalStore(os.environ.get("PKOMM_LANDING_DIR", default_root))
