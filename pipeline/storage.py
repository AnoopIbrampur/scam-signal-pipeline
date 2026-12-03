"""A tiny object-store interface, with an S3 implementation and an in-memory one for tests.

The pipeline only ever needs five operations. Keeping the interface this small means the
same landing code runs against AWS S3, the local SeaweedFS (S3 API), or a dict in a unit test.
"""

from __future__ import annotations

import os
from typing import Protocol

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError


class ObjectStore(Protocol):
    def put(self, key: str, data: bytes) -> None: ...
    def get(self, key: str) -> bytes: ...
    def exists(self, key: str) -> bool: ...
    def list(self, prefix: str) -> list[str]: ...
    def delete(self, keys: list[str]) -> None: ...


class S3Store:
    """One bucket on S3 or anything that speaks the S3 API.

    Connection settings come from the standard env vars (AWS_ACCESS_KEY_ID, ...). Locally,
    S3_ENDPOINT_URL points at SeaweedFS; leave it unset and the same code talks to real AWS.
    """

    def __init__(self, bucket: str, endpoint_url: str | None = None) -> None:
        self.bucket = bucket
        self.client = boto3.client(
            "s3",
            endpoint_url=endpoint_url or os.getenv("S3_ENDPOINT_URL") or None,
            # Path-style URLs (http://host/bucket/key) work with local S3 clones;
            # AWS also accepts them.
            config=Config(s3={"addressing_style": "path"}, retries={"mode": "standard"}),
        )

    def ensure_bucket(self) -> None:
        try:
            self.client.head_bucket(Bucket=self.bucket)
        except ClientError:
            self.client.create_bucket(Bucket=self.bucket)

    def put(self, key: str, data: bytes) -> None:
        self.client.put_object(Bucket=self.bucket, Key=key, Body=data)

    def get(self, key: str) -> bytes:
        return self.client.get_object(Bucket=self.bucket, Key=key)["Body"].read()

    def exists(self, key: str) -> bool:
        try:
            self.client.head_object(Bucket=self.bucket, Key=key)
            return True
        except ClientError as exc:
            if exc.response["Error"]["Code"] in ("404", "NoSuchKey", "NotFound"):
                return False
            raise

    def list(self, prefix: str) -> list[str]:
        keys: list[str] = []
        for page in self.client.get_paginator("list_objects_v2").paginate(
            Bucket=self.bucket, Prefix=prefix
        ):
            keys += [obj["Key"] for obj in page.get("Contents", [])]
        return keys

    def delete(self, keys: list[str]) -> None:
        for i in range(0, len(keys), 1000):  # S3 deletes at most 1000 keys per call
            batch = [{"Key": k} for k in keys[i : i + 1000]]
            self.client.delete_objects(Bucket=self.bucket, Delete={"Objects": batch})


class MemoryStore:
    """Dict-backed store for unit tests. Same behaviour, no network."""

    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}

    def put(self, key: str, data: bytes) -> None:
        self.objects[key] = data

    def get(self, key: str) -> bytes:
        return self.objects[key]

    def exists(self, key: str) -> bool:
        return key in self.objects

    def list(self, prefix: str) -> list[str]:
        return sorted(k for k in self.objects if k.startswith(prefix))

    def delete(self, keys: list[str]) -> None:
        for k in keys:
            self.objects.pop(k, None)
