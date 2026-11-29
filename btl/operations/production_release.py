"""Promote or restore a Compose dashboard using locally available image digests."""

from dataclasses import dataclass
import fcntl
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile

IMAGE_ID = re.compile(r"sha256:[0-9a-f]{64}")
REVISION = re.compile(r"[0-9a-f]{40}")


class ReleaseError(RuntimeError):
    """The dashboard release could not be verified or applied."""


@dataclass(frozen=True)
class Release:
    previous_image: str
    current_image: str


def docker_command(*args: str) -> str:
    return subprocess.check_output(("docker", *args), stderr=subprocess.DEVNULL, text=True)


def _write_override(path: Path, image: str) -> None:
    override = {"services": {"dashboard": {"image": image}}}
    with tempfile.NamedTemporaryFile(mode="w", dir=path.parent, delete=False) as stream:
        pending = Path(stream.name)
        json.dump(override, stream)
        stream.write("\n")
        stream.flush()
        os.fsync(stream.fileno())
    try:
        os.replace(pending, path)
    finally:
        pending.unlink(missing_ok=True)


def _healthy_image(docker, compose: tuple[str, ...]) -> str:
    ids = docker(*compose, "ps", "-q", "dashboard").split()
    if len(ids) != 1:
        raise ReleaseError("One running dashboard with a health check is required")
    details, = json.loads(docker("inspect", ids[0]))
    image = details["Image"]
    if not IMAGE_ID.fullmatch(image) or details["State"].get("Health", {}).get("Status") != "healthy":
        raise ReleaseError("Dashboard must be healthy and run an immutable image")
    return image


def promote(
    compose: tuple[str, ...],
    override: Path,
    candidate: str,
    revision: str,
    timeout: int,
    *,
    docker=docker_command,
) -> Release:
    """Gate a dashboard-only release and persist the exact previous image on failure."""

    if not IMAGE_ID.fullmatch(candidate) or not REVISION.fullmatch(revision) or timeout < 1:
        raise ReleaseError("Provide a local image ID, full Git revision and positive wait timeout")
    override = override.resolve()
    with override.with_suffix(override.suffix + ".lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        details, = json.loads(docker("image", "inspect", candidate))
        labels = details["Config"].get("Labels") or {}
        if details["Id"] != candidate or labels.get("org.opencontainers.image.revision") != revision:
            raise ReleaseError("Image identity or Git revision mismatch")
        merged = (*compose, "-f", str(override))
        previous = _healthy_image(docker, merged if override.is_file() else compose)
        if previous == candidate:
            _write_override(override, candidate)
            return Release(previous, candidate)

        def activate(image: str) -> None:
            _write_override(override, image)
            docker(
                *merged, "up", "-d", "--no-build", "--pull", "never", "--no-deps", "--wait",
                "--wait-timeout", str(timeout), "dashboard",
            )
            if _healthy_image(docker, merged) != image:
                raise ReleaseError("Running dashboard image differs from the release override")

        try:
            activate(candidate)
        except (OSError, subprocess.CalledProcessError, ReleaseError, KeyboardInterrupt):
            try:
                activate(previous)
            except (OSError, subprocess.CalledProcessError, ReleaseError) as recovery:
                raise ReleaseError("Dashboard release and rollback failed. Inspect the recovery override.") from recovery
            raise ReleaseError("Dashboard release failed. The previous dashboard restored successfully.") from None
        return Release(previous, candidate)
