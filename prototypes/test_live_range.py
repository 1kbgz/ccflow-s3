"""Opt-in anonymous S3 reads against a small public NOAA text object."""

import os
from contextlib import closing
from hashlib import sha256
from io import BytesIO

import pytest
from ranged_transfer import read_range

from ccflow_s3.base import S3Client, S3ClientCredentials


@pytest.mark.live
@pytest.mark.skipif(os.environ.get("CCFLOW_RUN_LIVE") != "1", reason="requires public S3 access")
def test_public_range_matches_direct_get():
    client = S3Client(region_name="us-east-1", credentials=S3ClientCredentials(mode="anonymous")).client
    target = {"Bucket": "noaa-ghcn-pds", "Key": "readme.txt"}
    response = client.get_object(**target)
    with closing(response["Body"]) as body:
        assert 128 < response["ContentLength"] < 1024 * 1024
        data = body.read()
    manifest = {**target, "version": response.get("VersionId"), "etag": response["ETag"], "size": len(data), "sha256": sha256(data).hexdigest()}
    for start, stop in [(16, 128), (0, len(data))]:
        output = BytesIO()
        read_range(client, manifest, start, stop, output)
        assert output.getvalue() == data[start:stop]
