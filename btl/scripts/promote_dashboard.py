"""Deploy a locally present dashboard image and restore the previous image on failed health checks."""

import argparse
from dataclasses import asdict
import json
from pathlib import Path
import subprocess
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from operations.production_release import ReleaseError, promote


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--project", required=True)
    parser.add_argument("--env-file", type=Path, required=True)
    parser.add_argument("--compose-file", type=Path, action="append", required=True)
    parser.add_argument("--override", type=Path, required=True)
    parser.add_argument("--image-id", required=True)
    parser.add_argument("--revision", required=True)
    parser.add_argument("--timeout", type=int, default=90)
    args = parser.parse_args()

    if args.override.resolve() in {path.resolve() for path in args.compose_file}:
        parser.error("Pass the release override separately from the base Compose files")

    compose = ("compose", "-p", args.project, "--env-file", str(args.env_file))
    for file in args.compose_file:
        compose += ("-f", str(file.resolve()))
    try:
        receipt = promote(compose, args.override, args.image_id, args.revision, args.timeout)
    except ReleaseError as error:
        parser.exit(1, f"{error}\n")
    except (OSError, subprocess.CalledProcessError, ValueError, KeyError):
        parser.exit(1, "Unable to inspect or update the dashboard release. Check Docker and Compose state.\n")
    print(json.dumps(asdict(receipt)))


if __name__ == "__main__":
    main()
