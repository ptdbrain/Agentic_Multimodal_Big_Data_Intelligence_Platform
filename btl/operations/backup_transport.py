"""Transfer complete Sentinel recovery bundles to an independent S3 bucket."""

from contextlib import contextmanager
import hashlib
import io
import json
import os
from pathlib import Path, PurePosixPath
import re
import shutil
import tempfile

from minio.error import S3Error

from operations.backup import REQUIRED_ROLES, verify_backup


CHUNK_SIZE = 1024 * 1024
MAX_MANIFEST_SIZE = 64 * CHUNK_SIZE
BACKUP_ID = re.compile(r"[0-9]{8}T[0-9]{6}-[0-9a-f]{12}")
SHA256 = re.compile(r"[0-9a-f]{64}")
COMPONENT_NAME = re.compile(r"[A-Za-z0-9_-]+")


def _relative(value):
    path = PurePosixPath(value)
    if (
        value != path.as_posix() or path.is_absolute() or not path.parts
        or ".." in path.parts or "\\" in value or not value.isprintable()
    ):
        raise ValueError("Unsafe recovery path")
    return value


def _inventory(raw, backup_id):
    manifest = json.loads(raw)
    if (
        manifest["backup_id"] != backup_id
        or manifest["schema_version"] != 1
        or manifest["status"] != "complete"
        or not REQUIRED_ROLES.issubset({row["role"] for row in manifest["components"]})
    ):
        raise ValueError("Unsupported or incomplete backup manifest")
    files, directories, names = {}, {"payload"}, set()
    for component in manifest["components"]:
        name = component["name"]
        if not COMPONENT_NAME.fullmatch(name) or name in names:
            raise ValueError("Invalid component name")
        names.add(name)
        base = "payload/" + name
        directories.add(base)
        for relative in component.get("directories", []):
            if not _relative(relative).startswith(base + "/"):
                raise ValueError("Invalid component directory path")
            directories.add(relative)
        for entry in component["files"]:
            relative = _relative(entry["path"])
            if (
                not relative.startswith(base + "/") or relative in files
                or type(entry["size"]) is not int or entry["size"] < 0
                or not SHA256.fullmatch(entry["sha256"])
            ):
                raise ValueError("Invalid component file path or digest")
            files[relative] = (entry["size"], entry["sha256"])

    for relative in tuple(directories) + tuple(files):
        directories.update(str(path) for path in PurePosixPath(relative).parents if path.parts)
    if directories.intersection(files):
        raise ValueError("Recovery path conflicts with a directory")
    return files, directories


def _bounded_manifest(stream):
    data = bytearray()
    while chunk := stream.read(CHUNK_SIZE):
        data.extend(chunk)
        if len(data) > MAX_MANIFEST_SIZE:
            raise ValueError("Backup manifest exceeds transfer limit")
    return bytes(data)


class BackupTransport:
    def __init__(self, client, bucket, prefix):
        self.client = client
        self.bucket = bucket
        self.prefix = _relative(prefix)

    def _base(self, backup_id, digest):
        if not BACKUP_ID.fullmatch(backup_id) or not SHA256.fullmatch(digest):
            raise ValueError("Invalid backup ID or manifest SHA-256")
        return f"{self.prefix}/{backup_id}/{digest}"

    @contextmanager
    def _object(self, key):
        try:
            response = self.client.get_object(self.bucket, key)
        except S3Error as error:
            if error.code not in {"NoSuchKey", "NoSuchObject"}:
                raise
            yield None
            return
        try:
            yield response
        finally:
            response.close()
            response.release_conn()

    def _remote_manifest(self, base):
        with self._object(f"{base}/manifest.json") as response:
            return None if response is None else _bounded_manifest(response)

    def _check_payload(self, key, expected, output=None):
        size, digest = expected
        actual_size, actual_hash = 0, hashlib.sha256()
        with self._object(key) as response:
            if response is None:
                return False
            while chunk := response.read(CHUNK_SIZE):
                actual_size += len(chunk)
                if actual_size > size:
                    return False
                actual_hash.update(chunk)
                if output is not None:
                    output.write(chunk)
        return actual_size == size and actual_hash.hexdigest() == digest

    def upload(self, source):
        source = Path(source)
        verified = verify_backup(source)
        with (source / "manifest.json").open("rb") as stream:
            manifest = _bounded_manifest(stream)
        if json.loads(manifest) != verified:
            raise ValueError("Backup manifest changed during verification")
        backup_id = verified["backup_id"]
        digest = hashlib.sha256(manifest).hexdigest()
        base = self._base(backup_id, digest)
        files, _ = _inventory(manifest, backup_id)
        remote = self._remote_manifest(base)
        if remote is not None and remote != manifest:
            raise ValueError("Remote manifest checksum mismatch")

        for relative, expected in files.items():
            key = f"{base}/{relative}"
            if self._check_payload(key, expected):
                continue
            if remote is not None:
                raise ValueError("Completed remote backup payload checksum mismatch")
            self.client.fput_object(self.bucket, key, str(source / relative))
            if not self._check_payload(key, expected):
                raise ValueError("Uploaded backup payload checksum mismatch")

        if remote is None:
            self.client.put_object(
                self.bucket, f"{base}/manifest.json", io.BytesIO(manifest), len(manifest),
                content_type="application/json",
            )
            if self._remote_manifest(base) != manifest:
                raise ValueError("Published backup manifest checksum mismatch")
        return self._receipt(backup_id, digest, base, files)

    def download(self, backup_id, digest, destination):
        destination = Path(destination)
        if os.path.lexists(destination):
            raise FileExistsError("Recovery destination already exists")
        base = self._base(backup_id, digest)
        manifest = self._remote_manifest(base)
        if manifest is None:
            raise FileNotFoundError("Complete remote backup manifest not found")
        if hashlib.sha256(manifest).hexdigest() != digest:
            raise ValueError("Remote manifest checksum mismatch")
        files, directories = _inventory(manifest, backup_id)

        with tempfile.TemporaryDirectory(prefix=".download-backup-", dir=destination.parent) as folder:
            stage = Path(folder)
            for relative in sorted(directories):
                (stage / relative).mkdir(parents=True, exist_ok=True)
            for relative, expected in files.items():
                with (stage / relative).open("xb") as output:
                    if not self._check_payload(f"{base}/{relative}", expected, output):
                        raise ValueError("Remote backup payload checksum mismatch")
                    output.flush()
                    os.fsync(output.fileno())
            with (stage / "manifest.json").open("xb") as stream:
                stream.write(manifest)
                stream.flush()
                os.fsync(stream.fileno())
            verify_backup(stage)

            destination.mkdir(mode=0o700)
            try:
                (stage / "payload").rename(destination / "payload")
                os.link(stage / "manifest.json", destination / "manifest.json")
            except BaseException:
                shutil.rmtree(destination)
                raise
        return {
            **self._receipt(backup_id, digest, base, files),
            "destination": str(destination.absolute()),
        }

    def _receipt(self, backup_id, digest, base, files):
        return {
            "backup_id": backup_id,
            "manifest_sha256": digest,
            "object_prefix": f"s3://{self.bucket}/{base}",
            "files_verified": len(files),
            "payload_bytes": sum(size for size, _ in files.values()),
        }
