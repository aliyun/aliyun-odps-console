"""Describe a MaxC wheel for the CLI-first Bench."""

import argparse
import hashlib
import json
import re
from email import policy
from email.parser import BytesParser
from pathlib import Path
from urllib.parse import urlsplit
from zipfile import BadZipFile, ZipFile

WHEEL_NAME = re.compile(r"maxc_cli-([0-9][a-zA-Z0-9_.+!]*)-py3-none-any\.whl")


def read_release(wheel: Path, source_sha: str) -> dict:
    name = WHEEL_NAME.fullmatch(wheel.name)
    if not name or not re.fullmatch(r"[0-9a-f]{40}", source_sha):
        raise ValueError("Expected a MaxC wheel and a full Git commit SHA")
    version = name[1]
    with wheel.open("rb") as stream:
        with ZipFile(stream) as archive:
            entry = archive.getinfo(f"maxc_cli-{version}.dist-info/METADATA")
            if entry.file_size > 128 * 1024:
                raise ValueError("Wheel package metadata exceeds 128 KiB")
            metadata = BytesParser(policy=policy.default).parsebytes(archive.read(entry))
            if metadata.get_all("Name") != ["maxc-cli"] or metadata.get_all("Version") != [version]:
                raise ValueError("Wheel package metadata disagrees with the wheel filename")
        stream.seek(0)
        digest = hashlib.sha256()
        length = 0
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
            length += len(chunk)
    return {
        "sourceSha": source_sha,
        "filename": wheel.name,
        "version": version,
        "bytes": length,
        "sha256": digest.hexdigest(),
    }


def wheel_pin(release: dict, source: str) -> str:
    url = urlsplit(source)
    parts = url.path.removeprefix("/").split("/")
    if (
        url.scheme != "https"
        or not url.hostname
        or url.username is not None
        or "?" in source
        or "#" in source
        or not re.fullmatch(r"[a-zA-Z0-9_./+-]+", url.path)
        or any(part in ("", ".", "..") for part in parts)
        or parts[-1] != release["filename"]
        or re.search(r"[\s\x00-\x1f\x7f]", source)
    ):
        raise ValueError("Expected an HTTPS download URL for the exact wheel, without credentials")
    return f"{release['sha256']} {release['bytes']} {source}"


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    parser.add_argument("--source-sha", required=True)
    parser.add_argument("--download-url", help="Print BENCH_MAXC_WHEEL_PIN for this wheel URL.")
    args = parser.parse_args()
    try:
        release = read_release(args.wheel, args.source_sha)
        print(wheel_pin(release, args.download_url) if args.download_url is not None else json.dumps(release))
    except (BadZipFile, KeyError, OSError, ValueError) as error:
        parser.exit(2, f"Could not describe the MaxC wheel: {error}\n")


if __name__ == "__main__":
    main()
