"""Throwaway S3 transfer experiment. The executable check uses moto[s3]."""

from contextlib import closing
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory, TemporaryFile

from boto3.s3.transfer import TransferConfig

from ccflow_s3.base import S3ArtifactStore, S3Client

PART = 5 * 1024 * 1024


def upload(store, key, path):
    """Hash and transfer the same private snapshot even if the input path changes."""
    target = {"Bucket": store.bucket, "Key": store.object_key(key)}
    config = TransferConfig(multipart_threshold=PART, multipart_chunksize=PART, use_threads=False)
    checksum = sha256()
    with path.open("rb") as source, TemporaryFile() as snapshot:
        while chunk := source.read(65536):
            checksum.update(chunk)
            snapshot.write(chunk)
        size = snapshot.tell()
        snapshot.seek(0)
        digest = checksum.hexdigest()
        client = store.client.client
        client.upload_fileobj(**target, Fileobj=snapshot, ExtraArgs={"Metadata": {"sha256": digest}}, Config=config)
    head = client.head_object(**target)
    if head["Metadata"].get("sha256") != digest or head["ContentLength"] != size:
        raise RuntimeError("Object changed during publication")
    return {**target, "version": head.get("VersionId"), "etag": head["ETag"], "size": head["ContentLength"], "sha256": digest}


def read_range(client, manifest, start, stop, sink):
    """Stream [start, stop) from the exact object identified by the manifest."""
    if not 0 <= start < stop <= manifest["size"]:
        raise ValueError("Range outside the object")
    pin = {"IfMatch": manifest["etag"]}
    if manifest["version"]:
        pin["VersionId"] = manifest["version"]
    span = f"{start}-{stop - 1}"
    response = client.get_object(Bucket=manifest["Bucket"], Key=manifest["Key"], Range=f"bytes={span}", **pin)
    with closing(response["Body"]) as body:
        if response.get("ContentRange") != f"bytes {span}/{manifest['size']}":
            raise RuntimeError("Server returned the wrong range")
        checksum = sha256() if start == 0 and stop == manifest["size"] else None
        for chunk in body.iter_chunks(chunk_size=65536):
            if checksum is not None:
                checksum.update(chunk)
            sink.write(chunk)
        if checksum is not None and checksum.hexdigest() != manifest["sha256"]:
            raise RuntimeError("Full object checksum mismatch")


if __name__ == "__main__":
    from io import BytesIO
    from unittest.mock import PropertyMock, patch

    from botocore.exceptions import ClientError
    from moto import mock_aws

    with mock_aws(), TemporaryDirectory() as directory:
        store = S3ArtifactStore(client=S3Client(region_name="us-east-1"), bucket="transfer-test", prefix="raw")
        client = store.client.client
        client.create_bucket(Bucket=store.bucket)
        path = Path(directory) / "input"
        path.write_bytes(b"a" * PART + b"xyz")
        for versioned in (False, True):
            if versioned:
                client.put_bucket_versioning(Bucket=store.bucket, VersioningConfiguration={"Status": "Enabled"})
            manifest = upload(store, "input", path)
            assert manifest["etag"].endswith('-2"')
            with TemporaryFile() as full_object:
                read_range(client, manifest, 0, manifest["size"], full_object)
                assert full_object.tell() == PART + 3
            output = BytesIO()
            read_range(client, manifest, PART - 1, PART + 2, output)
            assert output.getvalue() == b"axy"
            store.write("input", b"replacement")
            if versioned:
                read_range(client, manifest, 0, 1, output)
                assert output.getvalue() == b"axya"
            else:
                try:
                    read_range(client, manifest, 0, 1, output)
                except ClientError as error:
                    assert error.response["ResponseMetadata"]["HTTPStatusCode"] == 412
                else:
                    raise AssertionError("Stale ETag accepted")

        def replace_source():
            path.write_bytes(b"after!")
            return client

        path.write_bytes(b"before")
        with patch.object(S3Client, "client", new_callable=PropertyMock, side_effect=replace_source):
            snapshot = upload(store, "snapshot", path)
        full = BytesIO()
        read_range(client, snapshot, 0, snapshot["size"], full)
        assert sha256(full.getvalue()).hexdigest() == snapshot["sha256"]
        assert full.getvalue() == b"before"
        try:
            read_range(client, {**snapshot, "sha256": "0" * 64}, 0, snapshot["size"], BytesIO())
        except RuntimeError as error:
            assert "checksum" in str(error)
        else:
            raise AssertionError("Wrong digest accepted")
        print("Moto: multipart, cross-part range, version pin, stale ETag rejection and snapshot integrity verified")
