"""Off-host backup publication and recovery verification."""

from contextlib import contextmanager
import hashlib
import io
import json

from minio.error import S3Error
import pytest

from operations.backup import REQUIRED_ROLES, create_backup, restore_plan, restore_apply, restore_verify


pytestmark = pytest.mark.unit


@contextmanager
def stopped():
    yield {"writers_stopped": True, "drained": True, "lease_count": 0}


class Response(io.BytesIO):
    def release_conn(self):
        pass


class MemoryS3:
    def __init__(self):
        self.objects = {}
        self.writes = []
        self.stop_on = None

    def get_object(self, bucket, key):
        if key not in self.objects:
            raise S3Error(None, "NoSuchKey", "", key, None, None, bucket, key)
        return Response(self.objects[key])

    def fput_object(self, bucket, key, file_path):
        from pathlib import Path

        data = Path(file_path).read_bytes()
        self.put_object(bucket, key, io.BytesIO(data), len(data))

    def put_object(self, bucket, key, stream, size, **kwargs):
        if self.stop_on and key.endswith(self.stop_on):
            raise OSError("interrupted upload")
        self.objects[key] = stream.read(size)
        self.writes.append(key)


@pytest.fixture
def bundle(tmp_path):
    components = []
    for role in sorted(REQUIRED_ROLES):
        root = tmp_path / ("source_" + role)
        root.mkdir()
        (root / "empty").mkdir()
        (root / "record").write_text(role)
        components.append({"name": role, "kind": "directory", "role": role, "path": str(root)})
    return create_backup(tmp_path / "backups", components, stopped)


def test_partial_upload_resumes_and_manifest_is_published_last(bundle, tmp_path):
    from operations.backup_transport import BackupTransport

    remote = MemoryS3()
    transport = BackupTransport(remote, "bucket", "nightly/warehouse")
    remote.stop_on = "lake/record"
    with pytest.raises(OSError):
        transport.upload(bundle)
    assert len(remote.objects) > 0
    assert not any(key.endswith("manifest.json") for key in remote.objects)
    with pytest.raises(FileNotFoundError):
        transport.download(
            bundle.name.removeprefix("backup-"), hashlib.sha256((bundle / "manifest.json").read_bytes()).hexdigest(),
            tmp_path / "incomplete",
        )
    first_key = remote.writes[0]
    remote.stop_on = None
    uploaded = transport.upload(bundle)
    assert remote.writes[-1].endswith("manifest.json")
    assert remote.writes.count(first_key) == 1
    assert transport.upload(bundle) == uploaded

    path = tmp_path / "downloaded"
    transport.download(uploaded["backup_id"], uploaded["manifest_sha256"], path)
    targets = {name: {"path": str(tmp_path / "restore" / name)} for name in REQUIRED_ROLES}
    assert restore_apply(path, restore_plan(path, targets), stopped)["verified"]
    assert restore_verify(path, targets)["verified"]
    assert (tmp_path / "restore" / "warehouse" / "empty").is_dir()
    with pytest.raises(FileExistsError):
        transport.download(uploaded["backup_id"], uploaded["manifest_sha256"], path)
    assert (path / "payload/warehouse/record").read_text() == "warehouse"


def test_completed_remote_payload_corruption_is_rejected(bundle, tmp_path):
    from operations.backup_transport import BackupTransport

    remote = MemoryS3()
    transport = BackupTransport(remote, "bucket", "nightly")
    reported = transport.upload(bundle)
    victim = next(key for key in remote.objects if key.endswith("lake/record"))
    remote.objects[victim] = b"bad"
    target = tmp_path / "corrupt"
    with pytest.raises(ValueError, match="checksum"):
        transport.download(reported["backup_id"], reported["manifest_sha256"], target)
    assert not target.exists()
    with pytest.raises(ValueError, match="checksum"):
        transport.upload(bundle)
    assert remote.objects[victim] == b"bad"


def test_remote_manifest_traversal_rejected_before_payload_fetch(tmp_path):
    from operations.backup_transport import BackupTransport

    remote = MemoryS3()
    transport = BackupTransport(remote, "bucket", "nightly")
    backup_id = "20261126T125447-5078b0008ded"
    raw = json.dumps(
        {"backup_id": backup_id, "schema_version": 1, "status": "complete", "components": [
            {"role": role, "name": role, "files": [
                {"path": "payload/" + role + "/../../../outside", "size": 0, "sha256": "0" * 64}
            ]} for role in sorted(REQUIRED_ROLES)
        ]}
    ).encode()
    digest = hashlib.sha256(raw).hexdigest()
    remote.objects[f"nightly/{backup_id}/{digest}/manifest.json"] = raw
    with pytest.raises(ValueError, match="path"):
        transport.download(backup_id, digest, tmp_path / "download")
    assert not (tmp_path / "outside").exists()
